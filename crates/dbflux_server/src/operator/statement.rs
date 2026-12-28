//! Statements: rating, the profile's rules, execution and the audit row each
//! one writes (S5, C11).

use std::sync::Arc;

use dbflux_core::observability::types::EventOutcome;
use dbflux_core::{
    Connection, ConnectionProfile, DangerousQueryKind, EnvironmentDecision,
    ExecutionClassification, QueryRequest, ReadOnlyEnforcement, classify_query_for_language,
};
use dbflux_ipc::daemon_socket::{MAX_RETAINED_ROWS, StatementConfirmation, error_code};
use dbflux_ipc::daemon_socket::{OperatorReply, OperatorResponse};
use dbflux_ipc::driver_protocol::{QueryRequestDto, QueryResultSetsDto};

use super::confirmation::{ConfirmationGate, ConfirmationOutcome, statement_digest};
use super::policy::{classification_rank, environment_decision_text, refuse_unenforceable_read};
use super::sessions::{OperatorSession, SessionInFlight, end_failed_hop};
use super::tasks::run_after_cancellable_stage;
use super::{
    Answered, ChannelError, ClientFeatures, ConnectionIdentity, MAX_RETURNED_ROWS, OperatorServer,
    audit, lock_or_recover,
};

/// How a statement is rated: its classification and what the environment
/// rules decided for it.
pub(super) struct Rating {
    pub(super) classification: ExecutionClassification,
    pub(super) environment: EnvironmentDecision,
}

impl Rating {
    pub(super) fn environment_text(&self) -> &'static str {
        environment_decision_text(&self.environment)
    }
}

/// What a request puts in front of the gate besides its classification: the
/// text the driver will read, if any, and a danger its structure shows without
/// reading text (a row write that names no row, a `deleteMany` with no filter).
pub(super) struct GateSubject<'a> {
    pub(super) text: Option<&'a str>,
    pub(super) structural_danger: Option<DangerousQueryKind>,
    /// Whether a read of this request needs a driver that enforces read-only
    /// execution, because the daemon runs it as a statement.
    pub(super) enforce_read_only: bool,
}

/// A statement that passed every check and holds its connection: the next
/// step hands it to the driver.
struct ReadyStatement {
    connection: Arc<dyn Connection>,
    request: QueryRequestDto,
}

/// What the cancellable stage of a statement leaves for the dispatch stage.
struct Prepared {
    _in_flight: SessionInFlight,
    session: Arc<OperatorSession>,
    features: ClientFeatures,
    profile: ConnectionProfile,
    rating: Rating,
    confirmation: ConfirmationOutcome,
    ready: Result<ReadyStatement, ChannelError>,
}

impl OperatorServer {
    /// Runs one statement.
    ///
    /// Everything up to the driver call — session lookup, rating, the rules
    /// and the lazy connection setup — can be aborted with the connection, and
    /// an abandoned request executes nothing and writes no row, as any other
    /// aborted request. The statement's hand-off to the driver, the driver
    /// call and the audit row of its outcome are one unit that runs to its
    /// end, because a statement that commits must still write its row.
    pub(super) async fn execute_statement(
        &self,
        identity: ConnectionIdentity,
        id: u64,
        session_id: &str,
        request: QueryRequestDto,
        features: ClientFeatures,
        confirmation: Option<StatementConfirmation>,
    ) -> Answered {
        let prepare = async {
            let session = self.session_of(identity.connection_id, session_id)?;
            // The session's next statement is starting: the rows it kept for
            // the last one go, whatever becomes of this one.
            lock_or_recover(&session.cursors).clear();
            let in_flight = SessionInFlight::enter(&session);
            let profile = self.profile_of_session(&session).await?;

            // The rules are checked before anything is sent anywhere: the
            // profile's read-only flag and its environment rules (S5), never
            // the MCP approval queue.
            let mut rating = self.rate_statement(&profile, &request.sql).await;
            let mut gate =
                ConfirmationGate::new(features, statement_digest(&profile, &request), confirmation);
            let ready = self
                .prepare_rated_statement(&session, &profile, &mut rating, &mut gate, request)
                .await;
            Ok(Prepared {
                _in_flight: in_flight,
                session,
                features,
                profile,
                rating,
                confirmation: gate.outcome,
                ready,
            })
        };
        let server = self.clone_shallow();
        let dispatched = run_after_cancellable_stage(
            prepare,
            move |prepared: Result<Prepared, ChannelError>| async move {
                match prepared {
                    Ok(prepared) => server.dispatch_statement(identity, id, prepared).await,
                    Err(failure) => failure.into_response_for(id, features).into(),
                }
            },
        )
        .await;
        dispatched.unwrap_or_else(|error| {
            OperatorResponse::error(id, error_code::INTERNAL, error.to_string()).into()
        })
    }

    /// The uninterruptible stage: the driver call and the audit row.
    async fn dispatch_statement(
        &self,
        identity: ConnectionIdentity,
        id: u64,
        prepared: Prepared,
    ) -> Answered {
        let Prepared {
            _in_flight,
            session,
            features,
            profile,
            rating,
            confirmation,
            ready,
        } = prepared;
        let page_size = ready
            .as_ref()
            .ok()
            .map(|ready| page_size_of(&ready.request));
        let outcome = match ready {
            Ok(ready) => run_query(
                ready.connection,
                ready.request,
                rating.classification,
                features.result_paging,
            )
            .await
            .map_err(|failure| end_failed_hop(&session).unwrap_or(failure)),
            Err(failure) => Err(failure),
        };

        let classification = format!("{:?}", rating.classification);
        let environment = rating.environment_text();
        match outcome {
            Ok(mut results) => {
                let page = page_size
                    .filter(|_| features.result_paging)
                    .map(|page_size| self.page_first_results(&session, &mut results, page_size));
                let audit_unavailable = self
                    .record_statement(
                        identity.uid,
                        &profile,
                        audit::StatementOutcome {
                            classification: &classification,
                            environment,
                            confirmation: confirmation.label(),
                            outcome: EventOutcome::Success,
                            error_code: None,
                            error_message: None,
                            driver_request: None,
                        },
                    )
                    .await;
                Answered {
                    response: OperatorResponse {
                        id,
                        reply: OperatorReply::StatementExecuted {
                            results,
                            classification,
                            environment: environment.to_string(),
                            page,
                        },
                    },
                    audit_unavailable,
                }
            }
            Err(failure) => {
                // The audit row never carries a driver's failure text for an
                // execution failure: `statement_event` replaces it.
                let audit_unavailable = self
                    .record_statement(
                        identity.uid,
                        &profile,
                        audit::StatementOutcome {
                            classification: &classification,
                            environment,
                            confirmation: confirmation.label(),
                            outcome: EventOutcome::Failure,
                            error_code: Some(failure.code),
                            error_message: Some(&failure.message),
                            driver_request: None,
                        },
                    )
                    .await;
                Answered {
                    response: failure.into_response_for(id, features),
                    audit_unavailable,
                }
            }
        }
    }

    /// The shared heuristic's rating and the environment's decision for it.
    async fn rate_statement(&self, profile: &ConnectionProfile, sql: &str) -> Rating {
        let query_language = self.query_language_of(profile);
        let classification = classify_query_for_language(&query_language, sql);
        let environment = self
            .state
            .environment_decision(&profile.id.to_string(), classification)
            .await;
        Rating {
            classification,
            environment,
        }
    }

    /// Checks the rules, opens the connection and re-rates at the driver's
    /// own rating. Nothing here reaches the driver's `execute`.
    async fn prepare_rated_statement(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        rating: &mut Rating,
        gate: &mut ConfirmationGate,
        request: QueryRequestDto,
    ) -> Result<ReadyStatement, ChannelError> {
        let subject = GateSubject {
            text: Some(&request.sql),
            structural_danger: None,
            enforce_read_only: true,
        };
        let connection = self
            .gate_request(session, profile, rating, gate, &subject)
            .await?;
        Ok(ReadyStatement {
            connection,
            request,
        })
    }

    /// The one gate every request that reaches a connection passes: the
    /// profile's rules at the request's rating, the typed confirmation, the
    /// connection's opening and the driver's own rating of the text.
    ///
    /// The requirements are known at two points — from the shared heuristic
    /// before the connection opens, and from the driver's own rating after —
    /// and the gate decides at both, so a request that needs a confirmation is
    /// refused before any connection is made whenever the shared heuristic can
    /// already tell. Nothing here reaches the driver.
    pub(super) async fn gate_request(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        rating: &mut Rating,
        gate: &mut ConfirmationGate,
        subject: &GateSubject<'_>,
    ) -> Result<Arc<dyn Connection>, ChannelError> {
        let dangerous = subject
            .text
            .and_then(|text| self.dangerous_before_connect(profile, text))
            .or(subject.structural_danger);
        let reasons = self
            .profile_requirement(
                profile,
                rating.classification,
                &rating.environment,
                dangerous,
            )
            .await?;

        // Refusals no confirmation changes come before one is asked for.
        if subject.enforce_read_only
            && let Some(driver) = self.state.driver_registry.get(&profile.driver_id())
        {
            refuse_unenforceable_read(
                &profile.driver_id(),
                rating.classification,
                driver.metadata().enforces_read_only(),
            )?;
        }
        self.require_confirmation(session, profile, gate, &reasons)?;

        // The connection opens here, on first use, so a refusal above never
        // touches an unreachable database.
        let connection = self.ensure_connection(session, profile).await?;

        // A driver-owned language service can rate a statement above the
        // shared heuristic. The rules are checked again at that rating, with
        // a fresh environment decision for it: a classifier that raises a
        // `Write` to `Destructive` must meet the destructive rules, not the
        // ones the lower rating passed.
        if let Some(text) = subject.text {
            let raised = connection
                .language_service()
                .classify_execution(text)
                .filter(|raised| {
                    classification_rank(*raised) > classification_rank(rating.classification)
                });
            if let Some(raised) = raised {
                rating.classification = raised;
                rating.environment = self
                    .state
                    .environment_decision(&profile.id.to_string(), raised)
                    .await;
            }
        }
        // The driver's own dangerous-query detection, through the same seam
        // the desktop and the headless gate use, is the last word: a
        // dialect the shared heuristic cannot read is judged here.
        let dangerous = subject
            .text
            .and_then(|text| connection.language_service().detect_dangerous(text))
            .or(subject.structural_danger);
        let reasons = self
            .profile_requirement(
                profile,
                rating.classification,
                &rating.environment,
                dangerous,
            )
            .await?;
        self.require_confirmation(session, profile, gate, &reasons)?;

        Ok(connection)
    }

    pub(super) async fn record_statement(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        outcome: audit::StatementOutcome<'_>,
    ) -> Option<String> {
        // The statement ran, so the reply cannot say it did not: it carries its
        // result and, when the row is missing, the notice that says so (C11).
        audit::write_after_effect(
            &self.state,
            audit::statement_event(uid, profile, outcome),
            "the statement",
        )
        .await
    }

    /// The dangerous-query heuristic the shared SQL service runs, for a
    /// profile whose language is SQL: it needs no connection, so a dangerous
    /// statement is refused before one is made. Other languages are judged
    /// by their driver's service once connected.
    pub(super) fn dangerous_before_connect(
        &self,
        profile: &ConnectionProfile,
        sql: &str,
    ) -> Option<DangerousQueryKind> {
        match self.query_language_of(profile) {
            dbflux_core::QueryLanguage::Sql => dbflux_core::detect_dangerous_query(sql),
            _ => None,
        }
    }

    pub(super) fn query_language_of(
        &self,
        profile: &ConnectionProfile,
    ) -> dbflux_core::QueryLanguage {
        self.state
            .driver_registry
            .get(&profile.driver_id())
            .map(|driver| driver.metadata().query_language.clone())
            // A profile whose driver is missing fails to connect with the
            // available-driver list; until then its statements classify as
            // the shared SQL heuristic, which no relational driver is worse
            // than.
            .unwrap_or(dbflux_core::QueryLanguage::Sql)
    }
}

/// The rows one page of this statement's result may hold: its `limit`, within
/// one page.
pub(super) fn page_size_of(request: &QueryRequestDto) -> u32 {
    request
        .limit
        .map_or(MAX_RETURNED_ROWS, |limit| limit.clamp(1, MAX_RETURNED_ROWS))
}

/// Runs the statement on the blocking pool, under the enforcement its
/// classification calls for.
///
/// A client that pages gets the driver asked for as many rows as the daemon
/// keeps of a result, and the first page is cut from them; one that does not
/// gets the driver asked for one page, as it always was.
pub(super) async fn run_query(
    connection: Arc<dyn Connection>,
    request: QueryRequestDto,
    classification: ExecutionClassification,
    paging: bool,
) -> Result<QueryResultSetsDto, ChannelError> {
    run_query_with_handle(connection, request, classification, paging, false)
        .await
        .map(|(results, _handle)| results)
}

/// [`run_query`], optionally through the driver's handle-returning execution,
/// so the statement can be cancelled by the handle the reply names.
pub(super) async fn run_query_with_handle(
    connection: Arc<dyn Connection>,
    request: QueryRequestDto,
    classification: ExecutionClassification,
    paging: bool,
    with_handle: bool,
) -> Result<(QueryResultSetsDto, Option<uuid::Uuid>), ChannelError> {
    let is_mutation =
        classification_rank(classification) > classification_rank(ExecutionClassification::Read);
    let mut query = QueryRequest::from(request);
    query.confirmed_ceiling = Some(classification);
    query.read_only = if is_mutation {
        ReadOnlyEnforcement::None
    } else {
        // A statement the rules let run as a read runs where every write is
        // refused before it reaches storage; a driver that cannot enforce
        // that says so instead of running it unguarded.
        ReadOnlyEnforcement::Required
    };
    if paging {
        query.limit = Some(MAX_RETAINED_ROWS);
    } else if query.limit.is_none_or(|limit| limit > MAX_RETURNED_ROWS) {
        query.limit = Some(MAX_RETURNED_ROWS);
    }

    let outcome = tokio::task::spawn_blocking(move || {
        if with_handle {
            connection
                .execute_with_handle(&query)
                .map(|(handle, result)| (Some(handle.id), result))
        } else {
            connection.execute(&query).map(|result| (None, result))
        }
        .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| error.to_string())
    .flatten();

    match outcome {
        Ok((handle, result)) => Ok((QueryResultSetsDto::from(&result), handle)),
        Err(message) => Err(ChannelError::new(error_code::EXECUTION_FAILED, message)),
    }
}
