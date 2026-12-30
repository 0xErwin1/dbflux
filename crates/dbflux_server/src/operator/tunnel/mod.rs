//! The driver tunnel: one request of the driver protocol, served on an
//! operator session's connection (T9b3).
//!
//! A linked machine carries the whole `Connection` surface a local connection
//! has — statements, schema, browsing, row and document edits, key-value
//! operations, root sections — by carrying the driver protocol's own request
//! and response types. What the channel adds is the policy, and it is applied
//! to every request:
//!
//! - the daemon classifies each request itself ([`classify`]); no class, no
//!   flag and no "this is only a read" ever comes from the client, and a
//!   request kind the daemon was not taught to classify does not compile;
//! - a read or a metadata call meets the profile's rules at its class; anything
//!   that can change data meets the same read-only, environment,
//!   dangerous-statement and typed-confirmation rules as `execute_statement`,
//!   through the one gate both use ([`OperatorServer::gate_request`]);
//! - a request that can be refused for a confirmation is challenged with a
//!   token bound to that exact request (every field of it, and the profile),
//!   and is audited like a statement, with what the confirmation did;
//! - the driver protocol's handshake and session lifecycle open nothing: the
//!   operator session is the only session, so a tunnelled `Hello` or
//!   `OpenSession` only describes it and a tunnelled `CloseSession` is refused;
//! - a read runs as the desktop runs it: a statement, and a read that carries
//!   raw SQL (a browse or count filter, an explained query), is asked to run
//!   where the database refuses writes only on a read-only connection whose
//!   driver can; the enforcement is the daemon's to set and is not on the
//!   wire;
//! - results that are rows are paged like a statement's, never chunked: the
//!   driver protocol's `QueryChunk` has no place on this channel.

mod call;
mod classify;
mod object_store;
mod outcome;
mod secret_store;
mod transfer;

use std::sync::Arc;

use dbflux_core::{
    Connection, ConnectionProfile, DbDriver, ExecutionClassification, QueryHandle,
    ReadOnlyEnforcement,
};
use dbflux_ipc::daemon_socket::{
    MAX_PAGE_ROWS, OperatorReply, OperatorResponse, PageInfo, StatementConfirmation, error_code,
};
use dbflux_ipc::driver_protocol::{
    DriverCapability, DriverHelloResponse, DriverRequestBody, DriverResponseBody,
    DriverRpcErrorCode, QueryRequestDto,
};
use dbflux_ipc::{
    ObjectStoreRequest, ProtocolVersion, RpcApiFamily, driver_rpc_supported_versions,
    negotiate_highest_mutual_version,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(super) use classify::is_control;
use classify::{Rated, Refusal, ResultShape, Verdict, classify};
#[cfg(test)]
use outcome::records_request_row;
pub(super) use secret_store::in_region;

use super::confirmation::{ConfirmationGate, ConfirmationOutcome, statement_digest};
use super::sessions::{OperatorSession, SessionInFlight, end_failed_hop};
use super::statement::{GateSubject, Rating, page_size_of, run_query_with_handle};
use super::tasks::run_after_cancellable_stage;
use super::{
    Answered, ChannelError, ClientFeatures, ConnectionIdentity, OperatorServer, audit,
    lock_or_recover,
};

/// Feeds what is written to the hasher.
struct Hashed<'a>(&'a mut Sha256);

impl std::io::Write for Hashed<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The identity of one request: the profile and every field of the request,
/// so any change to what would run is another request. A tunnelled statement
/// has the identity `execute_statement` gives the same statement.
fn request_digest(profile: &ConnectionProfile, body: &DriverRequestBody) -> [u8; 32] {
    match body {
        DriverRequestBody::Execute { request }
        | DriverRequestBody::ExecuteWithHandle { request } => statement_digest(profile, request),
        // It can carry a value, so it is hashed as it is encoded and no
        // copy of it is made.
        other @ DriverRequestBody::SecretStore(_) => {
            let mut hasher = Sha256::new();
            hasher.update(profile.id.as_bytes());
            hasher.update(b"driver_request\0");
            if serde_json::to_writer(Hashed(&mut hasher), other).is_err() {
                hasher.update(b"unencodable");
            }
            hasher.finalize().into()
        }
        other => {
            let mut hasher = Sha256::new();
            hasher.update(profile.id.as_bytes());
            hasher.update(b"driver_request\0");
            // A request that cannot serialize cannot be confirmed either: it
            // hashes as empty and matches nothing it was not issued for.
            hasher.update(serde_json::to_vec(other).unwrap_or_default());
            hasher.finalize().into()
        }
    }
}

/// What a request will do once it passed everything before the connection
/// call.
enum Ready {
    Hello {
        driver: Arc<dyn DbDriver>,
        version: ProtocolVersion,
    },
    Open {
        connection: Arc<dyn Connection>,
        session_id: String,
    },
    Statement {
        connection: Arc<dyn Connection>,
        request: QueryRequestDto,
        classification: ExecutionClassification,
        with_handle: bool,
        read_only: ReadOnlyEnforcement,
    },
    /// Object content: a step of a transfer of the session.
    Transfer {
        connection: Arc<dyn Connection>,
        request: ObjectStoreRequest,
        session_id: String,
        /// Why the profile no longer allows the commit this request asks.
        refused: Option<String>,
    },
    Call {
        connection: Arc<dyn Connection>,
        body: DriverRequestBody,
        shape: ResultShape,
        /// What the raw SQL the request carries runs under.
        read_only: ReadOnlyEnforcement,
    },
}

/// What the audit row of a request says, and whether there is one.
struct AuditPlan {
    kind: &'static str,
    audited: bool,
    /// A tunnelled statement is a statement of the audit log; every other
    /// request is a driver request.
    statement: bool,
    classification: String,
    environment: &'static str,
    target: Option<audit::AuditTarget>,
    /// The row is written when the transfer this request begins ends; this
    /// request writes one only when it is refused or fails.
    ends_with_transfer: bool,
    /// Set for a value read and a secret write, whose row is the desktop's.
    store_event: Option<secret_store::StoreEvent>,
    /// Whether the request is one of a connection's secret stores.
    store_request: bool,
}

/// The fixed text of a blocking driver call that panicked or could not join.
pub(super) const BLOCKING_CALL_FAILED: &str = "the driver call failed";

pub(super) fn blocking_call_error() -> ChannelError {
    ChannelError::new(error_code::INTERNAL, BLOCKING_CALL_FAILED)
}

impl AuditPlan {
    fn unrated(kind: &'static str, audited: bool) -> Self {
        Self {
            kind,
            audited,
            statement: false,
            classification: "unclassified".to_string(),
            environment: "n/a",
            target: None,
            ends_with_transfer: false,
            store_event: None,
            store_request: false,
        }
    }

    fn metadata(kind: &'static str) -> Self {
        Self {
            kind,
            audited: false,
            statement: false,
            classification: format!("{:?}", ExecutionClassification::Metadata),
            environment: "allow",
            target: None,
            ends_with_transfer: false,
            store_event: None,
            store_request: false,
        }
    }
}

/// A request's way through the cancellable stage: what it will do, or why it
/// will not.
struct Planned {
    ready: Result<Ready, ChannelError>,
    audit: AuditPlan,
}

impl Planned {
    fn refused(error: ChannelError, audit: AuditPlan) -> Self {
        Self {
            ready: Err(error),
            audit,
        }
    }
}

/// What the uninterruptible stage receives.
struct Prepared {
    _in_flight: SessionInFlight,
    session: Arc<OperatorSession>,
    features: ClientFeatures,
    profile: ConnectionProfile,
    planned: Planned,
    confirmation: ConfirmationOutcome,
}

/// What a request answered.
struct Answer {
    body: DriverResponseBody,
    page: Option<PageInfo>,
}

impl OperatorServer {
    /// Serves one tunnelled request that is not a control request.
    ///
    /// Everything up to the connection call — the session, the rating, the
    /// rules, the confirmation, the connection's opening — can be aborted with
    /// the connection and executes nothing; the call and the audit row of its
    /// outcome are one unit that runs to its end, as for a statement.
    pub(super) async fn execute_driver_request(
        &self,
        identity: ConnectionIdentity,
        id: u64,
        session_id: &str,
        body: DriverRequestBody,
        features: ClientFeatures,
        confirmation: Option<StatementConfirmation>,
    ) -> Answered {
        let prepare = async {
            let session = self.session_of(identity.connection_id, session_id)?;
            let profile = self.profile_of_session(&session).await?;
            let language = self.query_language_of(&profile);
            let verdict = classify(&body, &language, self.offline_language_service(&profile));
            let starts_a_result = matches!(
                &verdict,
                Verdict::Run(rated) if rated.shape != ResultShape::None
            );
            let in_flight = SessionInFlight::enter(&session);
            let mut gate =
                ConfirmationGate::new(features, request_digest(&profile, &body), confirmation);
            let planned = self
                .plan_request(&session, &profile, &mut gate, session_id, body, verdict)
                .await;
            if starts_a_result && planned.ready.is_ok() {
                // The session's next result is starting: the rows it kept for
                // the last one go. A request the gate refused starts nothing,
                // so it leaves them where they are.
                lock_or_recover(&session.cursors).clear();
            }
            Ok(Prepared {
                _in_flight: in_flight,
                session,
                features,
                profile,
                planned,
                confirmation: gate.outcome,
            })
        };
        let server = self.clone_shallow();
        let dispatched = run_after_cancellable_stage(
            prepare,
            move |prepared: Result<Prepared, ChannelError>| async move {
                match prepared {
                    Ok(prepared) => server.dispatch_driver_request(identity, id, prepared).await,
                    Err(failure) => failure.into_response_for(id, features).into(),
                }
            },
        )
        .await;
        dispatched.unwrap_or_else(|error| {
            OperatorResponse::error(id, error_code::INTERNAL, error.to_string()).into()
        })
    }

    async fn plan_request(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        gate: &mut ConfirmationGate,
        session_id: &str,
        body: DriverRequestBody,
        verdict: Verdict,
    ) -> Planned {
        match verdict {
            Verdict::Refuse(Refusal {
                error,
                kind,
                audited,
            }) => Planned::refused(error, AuditPlan::unrated(kind, audited)),
            Verdict::Hello(client_versions) => {
                let ready = self.hello_of(profile, &client_versions);
                Planned {
                    ready,
                    audit: AuditPlan::metadata("hello"),
                }
            }
            Verdict::OpenSession { region } => {
                let ready =
                    self.open_connection_of(session, profile, region)
                        .await
                        .map(|connection| Ready::Open {
                            connection,
                            session_id: session_id.to_string(),
                        });
                Planned {
                    ready,
                    audit: AuditPlan::metadata("open_session"),
                }
            }
            Verdict::Run(rated) => {
                self.plan_run(session, profile, gate, session_id, body, rated)
                    .await
            }
            Verdict::RootSectionAction {
                section_id,
                item_id,
                action_id,
            } => {
                let kind = "execute_root_section_action";
                match self
                    .root_action_class(session, profile, &section_id, &action_id)
                    .await
                {
                    Ok(class) => {
                        let mut rated = Rated::for_root_action(class, kind);
                        rated.audited = true;
                        rated.target = Some(audit::AuditTarget {
                            resource: format!("{section_id}/{item_id}"),
                            details: serde_json::json!({
                                "section_id": section_id,
                                "item_id": item_id,
                                "action_id": action_id,
                            }),
                        });
                        self.plan_run(session, profile, gate, session_id, body, rated)
                            .await
                    }
                    Err(error) => Planned::refused(error, AuditPlan::unrated(kind, true)),
                }
            }
        }
    }

    /// The session's connection, in `region` when the request names one. A
    /// session reaches one region, chosen before it connects.
    async fn open_connection_of(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        region: Option<String>,
    ) -> Result<Arc<dyn Connection>, ChannelError> {
        if let Some(region) = region {
            let refused = |reason: &str| ChannelError::new(error_code::INVALID_REQUEST, reason);
            if !secret_store::is_region_name(&region) {
                return Err(refused("that is not the name of a region"));
            }
            let saved = super::connect::saved_region(&self.state, &self.store, profile).await?;
            if let Some(saved) = saved.as_deref()
                && secret_store::partition_of(saved) != secret_store::partition_of(&region)
            {
                return Err(refused(
                    "that region is in another partition than the profile's own",
                ));
            }
            let driver = self.state.driver_registry.get(&profile.driver_id());
            if in_region(driver.map(AsRef::as_ref), profile, &region).is_none() {
                return Err(refused(
                    "the driver of this profile does not switch regions",
                ));
            }
            let slot = session.connection.lock().await;
            if slot.is_some() || session.region.set(region).is_err() {
                return Err(refused(
                    "this session already reaches a region; open another one",
                ));
            }
        }
        self.ensure_connection(session, profile).await
    }

    /// The driver that answers a tunnelled hello, and the protocol version to
    /// answer with: the highest both sides know, so a desktop older than this
    /// machine keeps connecting.
    fn hello_of(
        &self,
        profile: &ConnectionProfile,
        client_versions: &[ProtocolVersion],
    ) -> Result<Ready, ChannelError> {
        let driver = self
            .state
            .driver_registry
            .get(&profile.driver_id())
            .ok_or_else(|| self.driver_missing(profile))?;
        let version = negotiate_highest_mutual_version(
            RpcApiFamily::DriverRpc,
            driver_rpc_supported_versions(),
            client_versions,
        )
        .ok_or_else(|| {
            ChannelError::new(
                error_code::INVALID_REQUEST,
                "this machine and the client speak no driver protocol version in common",
            )
        })?;

        Ok(Ready::Hello {
            driver: Arc::clone(driver),
            version,
        })
    }

    fn driver_missing(&self, profile: &ConnectionProfile) -> ChannelError {
        let available: Vec<String> = self.state.driver_registry.keys().cloned().collect();
        ChannelError::new(
            error_code::DRIVER_UNAVAILABLE,
            format!(
                "the driver '{}' is not available on this daemon; available drivers: {}",
                profile.driver_id(),
                available.join(", ")
            ),
        )
    }

    /// The classification the driver declares for a root section action. An
    /// action the driver does not declare cannot be rated, so it is refused
    /// instead of guessed at.
    async fn root_action_class(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        section_id: &str,
        action_id: &str,
    ) -> Result<ExecutionClassification, ChannelError> {
        let unclassifiable =
            |message: String| ChannelError::new(error_code::UNCLASSIFIABLE_REQUEST, message);
        let connection = self.ensure_connection(session, profile).await?;
        let sections = tokio::task::spawn_blocking(move || {
            connection
                .root_section_source()
                .map(|source| source.sections().map_err(Box::new))
        })
        .await
        .map_err(|_| blocking_call_error())?;
        let sections = match sections {
            Some(Ok(sections)) => sections,
            Some(Err(error)) => {
                return Err(unclassifiable(format!(
                    "the driver's root sections could not be read, so the action cannot be \
                     rated: {error}"
                )));
            }
            None => {
                return Err(unclassifiable(
                    "the driver declares no root sections, so the action cannot be rated"
                        .to_string(),
                ));
            }
        };
        sections
            .iter()
            .find(|section| section.id == section_id)
            .and_then(|section| section.item_action(action_id))
            .map(|action| action.classification)
            .ok_or_else(|| {
                unclassifiable(format!(
                    "the driver declares no action '{action_id}' in the root section \
                     '{section_id}', so the request cannot be rated"
                ))
            })
    }

    /// Runs a rated request through the gate.
    async fn plan_run(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
        gate: &mut ConfirmationGate,
        session_id: &str,
        body: DriverRequestBody,
        rated: Rated,
    ) -> Planned {
        let profile_id = profile.id.to_string();
        let environment = self
            .state
            .environment_decision(&profile_id, rated.class)
            .await;
        let mut rating = Rating {
            classification: rated.class,
            environment,
        };
        let store_request = matches!(&body, DriverRequestBody::SecretStore(_));
        let (target, store_event) = match &body {
            DriverRequestBody::SecretStore(request) => (
                Some(secret_store::target(
                    request,
                    session.region.get().map(String::as_str),
                )),
                secret_store::event_of(request),
            ),
            _ => (rated.target.clone(), None),
        };
        let ends_with_transfer = matches!(
            &body,
            DriverRequestBody::ObjectStore(
                ObjectStoreRequest::ReadBegin { .. } | ObjectStoreRequest::WriteBegin { .. }
            )
        );
        let audit_for = |rating: &Rating| AuditPlan {
            target: target.clone(),
            kind: rated.kind,
            audited: rated.audited,
            statement: matches!(rated.shape, ResultShape::Statement { .. }),
            classification: format!("{:?}", rating.classification),
            environment: rating.environment_text(),
            ends_with_transfer,
            store_event: None,
            store_request,
        };

        // Raw text that reads like a change meets the rules of a change
        // below; text that reads like a read runs as the operator's own read.
        let read_only = if rated.raw_text {
            self.read_enforcement(profile, rated.class).await
        } else {
            ReadOnlyEnforcement::None
        };

        let subject = GateSubject {
            text: rated.text.as_deref(),
            structural_danger: rated.structural_danger,
            mode: rated.mode.as_deref(),
            rated_once_connected: rated.text.is_some()
                && !rated.raw_text
                && self.rated_once_connected(profile),
        };
        let gated = self
            .gate_request(session, profile, &mut rating, gate, &subject)
            .await;
        let mut audit = audit_for(&rating);
        audit.store_event = store_event;
        // Only a statement takes it, and asking costs reads of the store.
        let statement_read_only = if matches!(rated.shape, ResultShape::Statement { .. }) {
            self.read_enforcement(profile, rating.classification).await
        } else {
            ReadOnlyEnforcement::None
        };
        let refused = match &body {
            DriverRequestBody::ObjectStore(ObjectStoreRequest::WriteCommit { .. }) => {
                self.write_refusal(profile).await
            }
            _ => None,
        };
        let ready = gated.and_then(|connection| match (rated.shape, body) {
            (
                ResultShape::Statement { with_handle },
                DriverRequestBody::Execute { request }
                | DriverRequestBody::ExecuteWithHandle { request },
            ) => Ok(Ready::Statement {
                connection,
                request,
                classification: rating.classification,
                with_handle,
                read_only: statement_read_only,
            }),
            (ResultShape::Statement { .. }, _) => Err(ChannelError::new(
                error_code::INTERNAL,
                "a statement shape without a statement",
            )),
            (_, DriverRequestBody::ObjectStore(request)) if request.is_content() => {
                Ok(Ready::Transfer {
                    connection,
                    request,
                    session_id: session_id.to_string(),
                    refused,
                })
            }
            (shape, body) => Ok(Ready::Call {
                connection,
                body,
                shape,
                read_only,
            }),
        });
        Planned { ready, audit }
    }

    /// The uninterruptible stage: the connection call and the audit row.
    async fn dispatch_driver_request(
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
            planned,
            confirmation,
        } = prepared;
        let Planned { ready, mut audit } = planned;
        // Once the connection call starts the store may have changed data.
        let reached_store = audit.store_request && ready.is_ok();
        let mut transfer_notice = None;
        let mut transfer_recorded = false;
        let outcome = match ready {
            Ok(Ready::Transfer {
                connection,
                request,
                session_id,
                refused,
            }) => {
                let row = transfer::TransferRow::new(identity.uid, &profile, &audit, confirmation);
                let (outcome, notice, recorded) = self
                    .run_transfer(&session, session_id, connection, request, row, refused)
                    .await;
                transfer_notice = notice;
                transfer_recorded = recorded;
                outcome
            }
            Ok(ready) => self.run_ready(&session, features, ready).await,
            Err(failure) => Err(failure),
        };
        transfer::name_deleted_count(audit.target.as_mut(), &outcome);
        if let (Some(event), Ok(answer)) = (audit.store_event.as_mut(), &outcome) {
            event.note_answer(&answer.body);
        }

        // A request that failed because its tunnel died says so. One that only
        // waits to be confirmed keeps its challenge, and the dead tunnel goes
        // now, so the confirmed request opens another.
        let failed = !matches!(
            &outcome,
            Ok(Answer { body, .. }) if !matches!(body, DriverResponseBody::Error(_))
                && secret_store::failure_of(body).is_none_or(|(_, refused)| refused)
        );
        let outcome = match (failed.then(|| end_failed_hop(&session)).flatten(), outcome) {
            (Some(_), Err(challenge)) if challenge.confirmation.is_some() => Err(challenge),
            (Some(failure), _) => Err(failure),
            (None, outcome) => outcome,
        };
        let changes = audit
            .store_event
            .as_ref()
            .is_some_and(secret_store::StoreEvent::changes);
        let audit_unavailable = self
            .record_outcome(
                identity.uid,
                &profile,
                &audit,
                confirmation,
                &outcome::Finish {
                    outcome: &outcome,
                    reached_store,
                    changes,
                    transfer_notice,
                    transfer_recorded,
                },
            )
            .await;
        let outcome = secret_store::unknown_outcome(outcome, reached_store, changes);

        let response = match outcome {
            Ok(Answer { body, page }) => OperatorResponse {
                id,
                reply: OperatorReply::DriverResponse {
                    body: Box::new(body),
                    classification: audit.classification,
                    environment: audit.environment.to_string(),
                    page,
                },
            },
            Err(failure) => failure.into_response_for(id, features),
        };
        Answered {
            response,
            audit_unavailable,
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    async fn run_ready(
        &self,
        session: &OperatorSession,
        features: ClientFeatures,
        ready: Ready,
    ) -> Result<Answer, ChannelError> {
        match ready {
            Ready::Transfer { .. } => Err(ChannelError::new(
                error_code::INTERNAL,
                "a transfer is served by the dispatch itself",
            )),
            Ready::Hello { driver, version } => Ok(Answer {
                body: DriverResponseBody::Hello(DriverHelloResponse {
                    server_name: "dbflux-server".to_string(),
                    server_version: env!("CARGO_PKG_VERSION").to_string(),
                    selected_version: version,
                    capabilities: vec![
                        DriverCapability::Cancellation,
                        DriverCapability::SchemaIntrospection,
                        DriverCapability::MultiDatabase,
                    ],
                    driver_kind: driver.kind(),
                    driver_metadata: driver.metadata().clone(),
                    form_definition: driver.form_definition().clone(),
                    settings_schema: driver
                        .settings_schema()
                        .map(|schema| schema.as_ref().clone()),
                }),
                page: None,
            }),
            Ready::Open {
                connection,
                session_id,
            } => {
                let session_id = Uuid::parse_str(&session_id).map_err(|_| {
                    ChannelError::new(error_code::INTERNAL, "a corrupted operator session id")
                })?;
                Ok(Answer {
                    body: DriverResponseBody::SessionOpened {
                        session_id,
                        kind: connection.kind(),
                        metadata: connection.metadata().clone(),
                        schema_loading_strategy: connection.schema_loading_strategy(),
                        schema_features: connection.schema_features(),
                        code_gen_capabilities: connection.code_gen_capabilities(),
                    },
                    page: None,
                })
            }
            Ready::Statement {
                connection,
                request,
                classification,
                with_handle,
                read_only,
            } => {
                let page_size = page_size_of(&request);
                let outcome = run_query_with_handle(
                    connection,
                    request,
                    classification,
                    read_only,
                    features.result_paging,
                    with_handle,
                )
                .await;
                match outcome {
                    Ok((results, handle)) => {
                        let body = match handle {
                            Some(handle_id) if with_handle => {
                                DriverResponseBody::ExecuteWithHandleResultSets {
                                    handle_id,
                                    results,
                                }
                            }
                            _ => DriverResponseBody::ExecuteResultSets { results },
                        };
                        Ok(self.paged(session, features, body, page_size))
                    }
                    // A statement's failure is the driver's, in the driver
                    // protocol's shape.
                    Err(failure) if failure.code == error_code::EXECUTION_FAILED => Ok(Answer {
                        body: DriverResponseBody::Error(
                            dbflux_ipc::driver_protocol::DriverRpcError {
                                code: DriverRpcErrorCode::Driver,
                                message: failure.message,
                                retriable: false,
                            },
                        ),
                        page: None,
                    }),
                    Err(failure) => Err(failure),
                }
            }
            Ready::Call {
                connection,
                body,
                shape,
                read_only,
            } => {
                let held = match &body {
                    DriverRequestBody::ObjectStore(request) => {
                        match self.transfers.reserve(request) {
                            Ok(reservation) => reservation,
                            Err(error) => {
                                let body = call::db_error_response(&error);
                                return Ok(Answer { body, page: None });
                            }
                        }
                    }
                    _ => None,
                };
                let body = tokio::task::spawn_blocking(move || {
                    // Given back when the store call has returned, not when
                    // this request stops waiting for it.
                    let _held = held;
                    call::call(connection.as_ref(), body, read_only)
                })
                .await
                .map_err(|_| blocking_call_error())?;
                match shape {
                    ResultShape::Browse => Ok(self.paged(session, features, body, MAX_PAGE_ROWS)),
                    ResultShape::None | ResultShape::Statement { .. } => {
                        Ok(Answer { body, page: None })
                    }
                }
            }
        }
    }

    /// Cuts the rows of a result-set body into their first page when the
    /// client declared paging, keeping the rest behind a cursor.
    fn paged(
        &self,
        session: &OperatorSession,
        features: ClientFeatures,
        mut body: DriverResponseBody,
        page_size: u32,
    ) -> Answer {
        let page = match &mut body {
            DriverResponseBody::ExecuteResultSets { results }
            | DriverResponseBody::ExecuteWithHandleResultSets { results, .. }
            | DriverResponseBody::BrowseResultSets { results }
                if features.result_paging =>
            {
                Some(self.page_first_results(session, results, page_size))
            }
            _ => None,
        };
        Answer { body, page }
    }

    /// Serves one control request: the session's own cancel family. It never
    /// waits behind the work it stops.
    pub(super) async fn driver_control(
        &self,
        connection_id: u64,
        session_id: &str,
        body: DriverRequestBody,
    ) -> Result<OperatorReply, ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        let answered = match body {
            DriverRequestBody::CancelActive => {
                let outcome = self.cancel_statement(connection_id, session_id).await?;
                match outcome.strip_prefix("unsupported: ") {
                    Some(reason) => {
                        DriverResponseBody::Error(dbflux_ipc::driver_protocol::DriverRpcError {
                            code: DriverRpcErrorCode::UnsupportedMethod,
                            message: reason.to_string(),
                            retriable: false,
                        })
                    }
                    None => DriverResponseBody::Cancelled,
                }
            }
            DriverRequestBody::Cancel { handle_id } => {
                let handle = QueryHandle { id: handle_id };
                self.with_open_connection(
                    &session,
                    DriverResponseBody::Cancelled,
                    move |connection| match connection.cancel(&handle) {
                        Ok(()) => DriverResponseBody::Cancelled,
                        Err(error) => call::db_error_response(&error),
                    },
                )
                .await?
            }
            DriverRequestBody::CleanupAfterCancel => {
                self.with_open_connection(
                    &session,
                    DriverResponseBody::CleanupComplete,
                    |connection| match connection.cleanup_after_cancel() {
                        Ok(()) => DriverResponseBody::CleanupComplete,
                        Err(error) => call::db_error_response(&error),
                    },
                )
                .await?
            }
            _ => {
                return Err(ChannelError::new(
                    error_code::INTERNAL,
                    "this request is not a control request",
                ));
            }
        };
        Ok(OperatorReply::DriverResponse {
            body: Box::new(answered),
            classification: format!("{:?}", ExecutionClassification::Metadata),
            environment: "allow".to_string(),
            page: None,
        })
    }

    /// Runs `call` on the session's connection if it is open and not being
    /// opened; a session with no connection has nothing to stop, which is
    /// `nothing_to_do`.
    async fn with_open_connection(
        &self,
        session: &OperatorSession,
        nothing_to_do: DriverResponseBody,
        call: impl FnOnce(Arc<dyn Connection>) -> DriverResponseBody + Send + 'static,
    ) -> Result<DriverResponseBody, ChannelError> {
        let open = match session.connection.try_lock() {
            Ok(slot) => slot.as_ref().map(Arc::clone),
            Err(_) => None,
        };
        let Some(connection) = open else {
            return Ok(nothing_to_do);
        };
        tokio::task::spawn_blocking(move || call(connection))
            .await
            .map_err(|_| blocking_call_error())
    }
}

#[cfg(test)]
mod tests;
