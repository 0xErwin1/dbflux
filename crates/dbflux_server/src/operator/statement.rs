//! Statements: rating, the profile's rules, execution and the audit row each
//! one writes (S5, C11).

use std::sync::Arc;

use dbflux_core::observability::types::EventOutcome;
use dbflux_core::{
    Connection, ConnectionProfile, DangerousQueryKind, EnvironmentDecision,
    ExecutionClassification, QueryRequest, ReadOnlyEnforcement, classify_query_for_language,
};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{OperatorReply, OperatorResponse};
use dbflux_ipc::driver_protocol::{QueryRequestDto, QueryResultSetsDto};

use super::policy::{classification_rank, environment_decision_text, refuse_unenforceable_read};
use super::sessions::SessionInFlight;
use super::{ChannelError, ConnectionIdentity, MAX_RETURNED_ROWS, OperatorServer, audit};

/// How a statement is rated: its classification and what the environment
/// rules decided for it.
struct Rating {
    classification: ExecutionClassification,
    environment: EnvironmentDecision,
}

impl Rating {
    fn environment_text(&self) -> &'static str {
        environment_decision_text(&self.environment)
    }
}

impl OperatorServer {
    pub(super) async fn execute_statement(
        &self,
        identity: ConnectionIdentity,
        id: u64,
        session_id: &str,
        request: QueryRequestDto,
    ) -> OperatorResponse {
        let session = match self.session_of(identity.connection_id, session_id) {
            Ok(session) => session,
            Err(failure) => {
                return OperatorResponse::error(id, failure.code, failure.message);
            }
        };
        let _in_flight = SessionInFlight::enter(&session);
        let profile = match self.profile_of_session(&session).await {
            Ok(profile) => profile,
            Err(failure) => {
                return OperatorResponse::error(id, failure.code, failure.message);
            }
        };

        // The rules are checked before anything is sent anywhere: the
        // profile's read-only flag and its environment rules (S5), never the
        // MCP approval queue.
        let mut rating = self.rate_statement(&profile, &request.sql).await;
        let outcome = self
            .run_rated_statement(&session, &profile, &mut rating, request)
            .await;

        let classification = format!("{:?}", rating.classification);
        let environment = rating.environment_text();
        match outcome {
            Ok(results) => {
                self.record_statement(
                    identity.uid,
                    &profile,
                    audit::StatementOutcome {
                        classification: &classification,
                        environment,
                        outcome: EventOutcome::Success,
                        error_code: None,
                        error_message: None,
                    },
                )
                .await;
                OperatorResponse {
                    id,
                    reply: OperatorReply::StatementExecuted {
                        results,
                        classification,
                        environment: environment.to_string(),
                    },
                }
            }
            Err(failure) => {
                // The audit row never carries a driver's failure text for an
                // execution failure: `statement_event` replaces it.
                self.record_statement(
                    identity.uid,
                    &profile,
                    audit::StatementOutcome {
                        classification: &classification,
                        environment,
                        outcome: EventOutcome::Failure,
                        error_code: Some(failure.code),
                        error_message: Some(&failure.message),
                    },
                )
                .await;
                OperatorResponse::error(id, failure.code, failure.message)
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

    /// Checks the rules, opens the connection, re-rates at the driver's own
    /// rating and runs the statement.
    async fn run_rated_statement(
        &self,
        session: &super::sessions::OperatorSession,
        profile: &ConnectionProfile,
        rating: &mut Rating,
        request: QueryRequestDto,
    ) -> Result<QueryResultSetsDto, ChannelError> {
        let dangerous = self.dangerous_before_connect(profile, &request.sql);
        self.check_profile_rules(
            profile,
            rating.classification,
            &rating.environment,
            dangerous,
        )
        .await?;

        if let Some(driver) = self.state.driver_registry.get(&profile.driver_id()) {
            refuse_unenforceable_read(
                &profile.driver_id(),
                rating.classification,
                driver.metadata().enforces_read_only(),
            )?;
        }

        // The connection opens here, on first use, so a refusal above never
        // touches an unreachable database.
        let connection = self.ensure_connection(session, profile).await?;

        // A driver-owned language service can rate a statement above the
        // shared heuristic. The rules are checked again at that rating, with
        // a fresh environment decision for it: a classifier that raises a
        // `Write` to `Destructive` must meet the destructive rules, not the
        // ones the lower rating passed.
        let raised = connection
            .language_service()
            .classify_execution(&request.sql)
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
        // The driver's own dangerous-query detection, through the same seam
        // the desktop and the headless gate use, is the last word: a
        // dialect the shared heuristic cannot read is judged here.
        let dangerous = connection.language_service().detect_dangerous(&request.sql);
        self.check_profile_rules(
            profile,
            rating.classification,
            &rating.environment,
            dangerous,
        )
        .await?;

        run_query(connection, request, rating.classification).await
    }

    pub(super) async fn record_statement(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        outcome: audit::StatementOutcome<'_>,
    ) {
        audit::write(
            &self.state,
            audit::statement_event(uid, profile, outcome),
            "unable to record the operator statement",
        )
        .await;
    }

    /// The dangerous-query heuristic the shared SQL service runs, for a
    /// profile whose language is SQL: it needs no connection, so a dangerous
    /// statement is refused before one is made. Other languages are judged
    /// by their driver's service once connected.
    fn dangerous_before_connect(
        &self,
        profile: &ConnectionProfile,
        sql: &str,
    ) -> Option<DangerousQueryKind> {
        match self.query_language_of(profile) {
            dbflux_core::QueryLanguage::Sql => dbflux_core::detect_dangerous_query(sql),
            _ => None,
        }
    }

    fn query_language_of(&self, profile: &ConnectionProfile) -> dbflux_core::QueryLanguage {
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

/// Runs the statement on the blocking pool, under the enforcement its
/// classification calls for.
async fn run_query(
    connection: Arc<dyn Connection>,
    request: QueryRequestDto,
    classification: ExecutionClassification,
) -> Result<QueryResultSetsDto, ChannelError> {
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
    if query.limit.is_none_or(|limit| limit > MAX_RETURNED_ROWS) {
        query.limit = Some(MAX_RETURNED_ROWS);
    }

    let outcome = tokio::task::spawn_blocking(move || {
        connection
            .execute(&query)
            .map_err(|error| error.to_string())
    })
    .await
    .map_err(|error| error.to_string())
    .flatten();

    match outcome {
        Ok(result) => Ok(QueryResultSetsDto::from(&result)),
        Err(message) => Err(ChannelError::new(error_code::EXECUTION_FAILED, message)),
    }
}
