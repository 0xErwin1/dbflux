//! Reading frames and answering them: the connection's dispatch loop and the
//! inline operations (statements run as their own tasks so a cancel can reach
//! them).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use dbflux_ipc::daemon_socket::error_code;
use dbflux_ipc::daemon_socket::{
    Handshake, OPERATOR_PROTOCOL_VERSION, OperatorOp, OperatorReply, OperatorRequest,
    OperatorResponse,
};
use tokio::io::AsyncRead;

use super::events::EventWriterGuard;
use super::governance::PendingDecision;
use super::limits::{
    CANCEL_BURST, CANCELS_PER_SECOND, REQUEST_BURST, REQUESTS_PER_SECOND, RequestKind, retry_millis,
};
use super::tasks::StatementTasks;
use super::transport::FrameReader;
use super::{
    Answered, ChannelError, ClientFeatures, ConnectionEnding, ConnectionIdentity,
    MAX_OUTSTANDING_STATEMENTS, OperatorServer, SharedWriter, lock_or_recover, send,
    send_answered_releasing_admission,
};

/// What one connection's statements need from it: where replies go, which
/// registry holds the statement tasks, and whose they are.
#[derive(Clone, Copy)]
pub(super) struct ConnectionRefs<'a> {
    pub(super) writer: &'a SharedWriter,
    pub(super) statements: &'a StatementTasks,
    dispatch_ended: &'a Arc<AtomicBool>,
    pub(super) identity: ConnectionIdentity,
    pub(super) features: ClientFeatures,
}

/// The refusal of a request whose uid has no token left for it.
fn rate_limited_reply(id: u64, uid: u32, kind: RequestKind, wait: Duration) -> OperatorResponse {
    let (what, per_second, burst) = match kind {
        RequestKind::Ordinary => ("requests", REQUESTS_PER_SECOND, REQUEST_BURST),
        RequestKind::Cancel => ("cancels", CANCELS_PER_SECOND, CANCEL_BURST),
    };
    OperatorResponse::error(
        id,
        error_code::RATE_LIMITED,
        format!(
            "uid {uid} is sending {what} faster than {per_second} per second (after a burst of \
             {burst}); the request was not run, retry in {} ms",
            retry_millis(wait)
        ),
    )
}

/// How a frame's reading ended: the request to serve, or the end of the
/// connection.
enum Frame {
    Request(Box<OperatorRequest>),
    End,
}

/// What an `agent_session` frame asks the dispatch loop to do next.
enum SwitchStep {
    Continue,
    End(ConnectionEnding),
}

/// Whether the request may run or was refused by the request rate.
enum Admission {
    Proceed,
    Continue,
    End,
}

impl OperatorServer {
    /// Reads frames and answers them until the connection ends.
    pub(super) async fn dispatch_loop<R: AsyncRead + Unpin>(
        &self,
        reader: &mut FrameReader<R>,
        writer: &SharedWriter,
        mut handshake: Handshake,
        statements: &StatementTasks,
        dispatch_ended: &Arc<AtomicBool>,
        identity: ConnectionIdentity,
    ) -> ConnectionEnding {
        let mut features = ClientFeatures::default();
        let mut event_writer: Option<EventWriterGuard> = None;
        loop {
            let request = match self
                .next_request(reader, writer, &mut handshake, dispatch_ended, identity)
                .await
            {
                Frame::Request(request) => *request,
                Frame::End => return ConnectionEnding::Closed,
            };

            let id = request.id;
            match self.admit_request(id, &request.op, writer, identity).await {
                Admission::Proceed => {}
                Admission::Continue => continue,
                Admission::End => return ConnectionEnding::Closed,
            }
            let keep_going = match request.op {
                OperatorOp::Hello {
                    protocol_version,
                    client_name,
                    capabilities,
                } => {
                    features = ClientFeatures::declared(&capabilities);
                    let subscription =
                        if features.push_events && protocol_version == OPERATOR_PROTOCOL_VERSION {
                            Some(
                                self.register_events(identity.connection_id, features.profile_edit)
                                    .await,
                            )
                        } else {
                            None
                        };
                    let answered = answer_hello(
                        writer,
                        &handshake,
                        id,
                        protocol_version,
                        &client_name,
                        identity.connection_id,
                        HelloAbout {
                            server_id: self.server_id.map(|server_id| server_id.to_string()),
                            egress_mode: self.egress_mode,
                            capabilities: self.advertised_capabilities(),
                        },
                    )
                    .await;
                    if answered && let Some(subscription) = subscription {
                        event_writer = Some(Self::event_writer_guard(
                            subscription,
                            writer,
                            dispatch_ended,
                        ));
                    }
                    answered
                }
                OperatorOp::AgentSession { client } => {
                    let connection = ConnectionRefs {
                        writer,
                        statements,
                        dispatch_ended,
                        identity,
                        features,
                    };
                    match self
                        .agent_session_op(&connection, id, client, &mut event_writer)
                        .await
                    {
                        SwitchStep::Continue => true,
                        SwitchStep::End(ending) => return ending,
                    }
                }
                op @ (OperatorOp::ExecuteStatement { .. }
                | OperatorOp::DriverRequest { .. }
                | OperatorOp::StartSsoLogin { .. }
                | OperatorOp::TestProfile { .. }
                | OperatorOp::BrowseSchema { .. }
                | OperatorOp::ListDatabases { .. }
                | OperatorOp::SchemaForDatabase { .. }
                | OperatorOp::TableDetails { .. }) => {
                    let connection = ConnectionRefs {
                        writer,
                        statements,
                        dispatch_ended,
                        identity,
                        features,
                    };
                    self.serve_off_the_loop(&connection, id, op).await
                }
                op => {
                    let response = self.handle(identity, features, id, op).await;
                    send(writer, response).await
                }
            };
            if !keep_going {
                return ConnectionEnding::Closed;
            }
        }
    }

    async fn admit_request(
        &self,
        id: u64,
        op: &OperatorOp,
        writer: &SharedWriter,
        identity: ConnectionIdentity,
    ) -> Admission {
        if matches!(op, OperatorOp::Hello { .. }) {
            return Admission::Proceed;
        }
        let kind = RequestKind::of(op);
        if let Err(wait) = self.take_request_token(identity.uid, kind) {
            let limited = rate_limited_reply(id, identity.uid, kind, wait);
            return if send(writer, limited).await {
                Admission::Continue
            } else {
                Admission::End
            };
        }
        Admission::Proceed
    }

    /// Answers one `agent_session` frame or accepts the switch. Returns what
    /// the dispatch loop does next.
    async fn agent_session_op(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        client: String,
        event_writer: &mut Option<EventWriterGuard>,
    ) -> SwitchStep {
        let identity = connection.identity;
        let features = connection.features;
        let writer = connection.writer;
        if !features.agent_session {
            self.record_agent_session_capability_refusal(identity, &client)
                .await;
            let refusal = ChannelError::new(
                error_code::NOT_SUPPORTED,
                "this connection did not declare the agent_session capability in its hello, so \
                 the daemon does not serve an agent session on it",
            );
            if !send(writer, refusal.into_response_for(id, features)).await {
                return SwitchStep::End(ConnectionEnding::Closed);
            }
            return SwitchStep::Continue;
        }
        match self
            .begin_agent_session(identity, &client, connection.statements)
            .await
        {
            Ok(slot) => {
                self.events.close_subscription(identity.connection_id);
                if let Some(mut writer_task) = event_writer.take() {
                    writer_task.finish().await;
                }
                connection.statements.wait_all().await;
                let reply = OperatorResponse {
                    id,
                    reply: OperatorReply::AgentSessionStarted {
                        client: client.clone(),
                    },
                };
                if send(writer, reply).await {
                    SwitchStep::End(ConnectionEnding::Switched { client, slot })
                } else {
                    SwitchStep::End(ConnectionEnding::Closed)
                }
            }
            Err((failure, close)) => {
                let sent = send(writer, failure.into_response_for(id, features)).await;
                if close || !sent {
                    SwitchStep::End(ConnectionEnding::Closed)
                } else {
                    SwitchStep::Continue
                }
            }
        }
    }

    /// Serves the operations whose work runs beside the dispatch loop. `false`
    /// ends the connection.
    async fn serve_off_the_loop(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        op: OperatorOp,
    ) -> bool {
        match op {
            OperatorOp::ExecuteStatement {
                session_id,
                request,
                confirmation,
            } => {
                self.spawn_statement(connection, id, session_id, *request, confirmation)
                    .await;
                true
            }
            OperatorOp::DriverRequest {
                session_id,
                body,
                confirmation,
            } => {
                self.serve_driver_request(connection, id, session_id, *body, confirmation)
                    .await
            }
            OperatorOp::StartSsoLogin { auth_profile } => {
                self.serve_sso_login_start(connection, id, auth_profile)
                    .await
            }
            OperatorOp::TestProfile {
                test_id,
                stored,
                settings,
            } => {
                self.serve_profile_test(connection, id, test_id, stored, *settings)
                    .await
            }
            OperatorOp::BrowseSchema { ref session_id }
            | OperatorOp::ListDatabases { ref session_id }
            | OperatorOp::SchemaForDatabase { ref session_id, .. }
            | OperatorOp::TableDetails { ref session_id, .. }
                if self
                    .may_wait_on_auth(connection.identity.connection_id, session_id)
                    .await =>
            {
                let (identity, features) = (connection.identity, connection.features);
                self.spawn_admitted(connection, id, move |server| async move {
                    server.handle(identity, features, id, op).await.into()
                })
                .await;
                true
            }
            op => {
                let response = self
                    .handle(connection.identity, connection.features, id, op)
                    .await;
                send(connection.writer, response).await
            }
        }
    }

    /// Takes one request token for `uid`; `Err` is how long until it has one.
    fn take_request_token(&self, uid: u32, kind: RequestKind) -> Result<(), Duration> {
        let mut rates = lock_or_recover(&self.request_rates);
        if rates.try_take(uid, kind, Instant::now()) {
            Ok(())
        } else {
            Err(rates.retry_after(uid, kind))
        }
    }

    /// Answers a tunnelled request: refused for a client that did not declare
    /// the tunnel, answered at once when it only controls the session's own
    /// work, and admitted as a task of its own otherwise, so a cancel that
    /// arrives while it runs is read and acted on instead of queued behind it.
    async fn serve_driver_request(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        session_id: String,
        body: dbflux_ipc::driver_protocol::DriverRequestBody,
        confirmation: Option<dbflux_ipc::daemon_socket::StatementConfirmation>,
    ) -> bool {
        if !connection.features.driver_tunnel {
            return send(
                connection.writer,
                OperatorResponse::error(
                    id,
                    error_code::NOT_SUPPORTED,
                    "this connection did not declare the driver_tunnel capability in its hello, \
                     so the daemon does not serve driver requests on it",
                ),
            )
            .await;
        }
        if super::tunnel::is_control(&body) {
            let response = match self
                .driver_control(connection.identity.connection_id, &session_id, body)
                .await
            {
                Ok(reply) => OperatorResponse { id, reply },
                Err(failure) => failure.into_response(id),
            };
            return send(connection.writer, response).await;
        }
        let identity = connection.identity;
        let features = connection.features;
        self.spawn_admitted(connection, id, move |server| async move {
            server
                .execute_driver_request(identity, id, &session_id, body, features, confirmation)
                .await
        })
        .await;
        true
    }

    /// Admits a connection test and runs it as its own task, so a cancel of
    /// it is read.
    async fn serve_profile_test(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        test_id: String,
        stored: bool,
        settings: dbflux_ipc::daemon_socket::ProfileUpdate,
    ) -> bool {
        let identity = connection.identity;
        let features = connection.features;
        let admitted = if features.connection_form {
            self.begin_test(identity, &test_id)
        } else {
            Err(ChannelError::new(
                error_code::NOT_SUPPORTED,
                "this connection did not declare the connection_form capability in its hello, \
                 so the daemon does not test connections on it",
            ))
        };
        let running = match admitted {
            Ok(running) => running,
            Err(refusal) => return send(connection.writer, refusal.into_response(id)).await,
        };
        self.spawn_admitted(connection, id, move |server| async move {
            let outcome = server
                .test_profile(identity.uid, features, running, stored, settings)
                .await;
            match outcome {
                Ok(rtt_ms) => OperatorResponse {
                    id,
                    reply: OperatorReply::ProfileTested { test_id, rtt_ms },
                },
                Err(failure) => failure.into_response_for(id, features),
            }
            .into()
        })
        .await;
        true
    }

    /// Admits one statement and runs it as its own task, so a cancel that
    /// arrives while it runs is read and acted on instead of queued behind
    /// it.
    async fn spawn_statement(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        session_id: String,
        request: dbflux_ipc::driver_protocol::QueryRequestDto,
        confirmation: Option<dbflux_ipc::daemon_socket::StatementConfirmation>,
    ) {
        let identity = connection.identity;
        let features = connection.features;
        self.spawn_admitted(connection, id, move |server| async move {
            server
                .execute_statement(identity, id, &session_id, request, features, confirmation)
                .await
        })
        .await;
    }

    /// Admits one piece of work that answers request `id` and runs it as a
    /// task of its own.
    ///
    /// The admission limit is checked before the task is spawned, so a
    /// connection cannot pile up work against a slow database (C11); the
    /// refusal is a reply like any other and the reader keeps going, so a
    /// cancel behind the pile is still read.
    async fn spawn_admitted<F, Fut>(&self, connection: &ConnectionRefs<'_>, id: u64, work: F)
    where
        F: FnOnce(Arc<OperatorServer>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Answered> + Send + 'static,
    {
        let ConnectionRefs {
            writer,
            statements,
            dispatch_ended,
            ..
        } = *connection;
        let Some(admission) = statements.try_admit() else {
            send(
                writer,
                OperatorResponse::error(
                    id,
                    error_code::TOO_MANY_STATEMENTS,
                    format!(
                        "this connection already has {MAX_OUTSTANDING_STATEMENTS} statements \
                         in flight; cancel or wait for one before sending another"
                    ),
                ),
            )
            .await;
            return;
        };
        let server = Arc::new(self.clone_shallow());
        let writer = Arc::clone(writer);
        let dispatch_ended = Arc::clone(dispatch_ended);
        let task = tokio::spawn(async move {
            // Only the driver call and its audit row outlive this wrapper;
            // everything before the hand-off stops with the connection. The
            // connection's end sends the driver's own cancel first.
            let answered = work(server).await;
            // The admission stays held while this task waits for the writer,
            // keeping pending replies bounded, and is released right before
            // writing so a switch after the reply is not refused as busy.
            if !send_answered_releasing_admission(&writer, answered, admission).await {
                // The reply could not be written; a later request must not
                // run on a connection whose replies are already unreliable.
                dispatch_ended.store(true, Ordering::Relaxed);
            }
        });
        statements.remember(task);
    }

    async fn handle(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        id: u64,
        op: OperatorOp,
    ) -> OperatorResponse {
        let result = match op {
            OperatorOp::Hello { .. }
            | OperatorOp::ExecuteStatement { .. }
            | OperatorOp::DriverRequest { .. }
            | OperatorOp::StartSsoLogin { .. }
            | OperatorOp::TestProfile { .. } => Err(ChannelError::new(
                error_code::INTERNAL,
                "this operation is not dispatched here",
            )),
            OperatorOp::CancelSsoLogin { auth_profile } => {
                self.cancel_sso_login(identity, features, auth_profile)
            }
            OperatorOp::ListProfiles
            | OperatorOp::OpenSession { .. }
            | OperatorOp::BrowseSchema { .. }
            | OperatorOp::ListDatabases { .. }
            | OperatorOp::SchemaForDatabase { .. }
            | OperatorOp::TableDetails { .. }
            | OperatorOp::FetchPage { .. }
            | OperatorOp::CancelStatement { .. }
            | OperatorOp::CloseSession { .. } => self.handle_session_op(identity, op).await,
            OperatorOp::ProfileImpact { .. }
            | OperatorOp::RemoveProfile { .. }
            | OperatorOp::ReplaceSecret { .. }
            | OperatorOp::ReadProfile { .. }
            | OperatorOp::UpdateProfile { .. }
            | OperatorOp::CancelProfileTest { .. }
            | OperatorOp::ListDrivers => self.handle_profile_admin_op(identity, features, op).await,
            op => self.handle_governance_op(identity.uid, features, op).await,
        };
        match result {
            Ok(reply) => OperatorResponse { id, reply },
            Err(failure) => failure.into_response_for(id, features),
        }
    }

    async fn handle_session_op(
        &self,
        identity: ConnectionIdentity,
        op: OperatorOp,
    ) -> Result<OperatorReply, ChannelError> {
        let connection_id = identity.connection_id;
        match op {
            OperatorOp::ListProfiles => Ok(OperatorReply::Profiles {
                profiles: self.list_profiles().await,
            }),
            OperatorOp::OpenSession { profile_id } => {
                let session_id = self.open_session(identity, &profile_id).await?;
                Ok(OperatorReply::SessionOpened { session_id })
            }
            OperatorOp::BrowseSchema { session_id } => {
                let schema = self.browse_schema(connection_id, &session_id).await?;
                Ok(OperatorReply::Schema { schema })
            }
            OperatorOp::ListDatabases { session_id } => {
                let databases = self.list_databases(connection_id, &session_id).await?;
                Ok(OperatorReply::Databases { databases })
            }
            OperatorOp::SchemaForDatabase {
                session_id,
                database,
            } => {
                let schema = self
                    .schema_for_database(connection_id, &session_id, database)
                    .await?;
                Ok(OperatorReply::DatabaseSchema { schema })
            }
            OperatorOp::TableDetails {
                session_id,
                database,
                schema,
                table,
            } => {
                let table = self
                    .table_details(connection_id, &session_id, database, schema, table)
                    .await?;
                Ok(OperatorReply::TableDetails { table })
            }
            OperatorOp::FetchPage { session_id, cursor } => {
                let (rows, page) = self.fetch_page(connection_id, &session_id, &cursor)?;
                Ok(OperatorReply::PageFetched { rows, page })
            }
            OperatorOp::CancelStatement { session_id } => {
                let outcome = self.cancel_statement(connection_id, &session_id).await?;
                Ok(OperatorReply::StatementCancelled {
                    session_id,
                    outcome,
                })
            }
            OperatorOp::CloseSession { session_id } => {
                self.close_session(connection_id, &session_id).await?;
                Ok(OperatorReply::SessionClosed { session_id })
            }
            _ => Err(ChannelError::new(
                error_code::INTERNAL,
                "this operation is not a session operation",
            )),
        }
    }

    async fn handle_governance_op(
        &self,
        uid: u32,
        features: ClientFeatures,
        op: OperatorOp,
    ) -> Result<OperatorReply, ChannelError> {
        match op {
            OperatorOp::CopyProfile {
                profile,
                secrets,
                bastion_host_key,
                ssh_tunnel_profile,
                proxy_profile,
                auth_profile,
            } => {
                let inline = super::profile_copy::InlineFrames {
                    ssh_tunnel_profile,
                    proxy_profile,
                    declared: features.copy_inline_access,
                    managed_access: features.copy_managed_access,
                };
                let auth = super::copy_auth::AuthFrame {
                    profile: auth_profile,
                    declared: features.copy_auth_profile,
                };
                let copied = self
                    .copy_profile(uid, profile, secrets, bastion_host_key, inline, auth)
                    .await?;
                Ok(match copied.auth {
                    None => OperatorReply::ProfileCopied {
                        profile_id: copied.profile_id,
                        warning: copied.warning,
                    },
                    Some(auth) => OperatorReply::ProfileCopiedWithAuth {
                        profile_id: copied.profile_id,
                        warning: copied.warning,
                        auth_profile_name: auth.name,
                        auth_profile_added: auth.added,
                    },
                })
            }
            OperatorOp::ListPendingApprovals => Ok(OperatorReply::PendingApprovals {
                pending: self.list_pending_approvals().await?,
            }),
            OperatorOp::ApproveExecution { pending_id } => {
                let status = self
                    .decide_execution(uid, &pending_id, PendingDecision::Approve)
                    .await?;
                Ok(OperatorReply::ExecutionDecided { pending_id, status })
            }
            OperatorOp::RejectExecution { pending_id, reason } => {
                let decision = PendingDecision::Reject {
                    reason: reason.as_deref().map(str::to_string),
                };
                let status = self.decide_execution(uid, &pending_id, decision).await?;
                Ok(OperatorReply::ExecutionDecided { pending_id, status })
            }
            OperatorOp::ReadAudit { limit } => Ok(OperatorReply::AuditEvents {
                events: self.read_audit(limit).await?,
            }),
            OperatorOp::UnlockStore { passphrase } => {
                self.unlock_store(uid, passphrase).await?;
                Ok(OperatorReply::StoreUnlocked)
            }
            OperatorOp::GetPendingApproval { pending_id } => {
                if !features.approval_detail {
                    return Err(ChannelError::new(
                        error_code::NOT_SUPPORTED,
                        "this connection did not declare the approval_detail capability in its \
                         hello, so the daemon does not serve the detail of a pending execution \
                         on it",
                    ));
                }
                let detail = self.pending_approval_detail(uid, &pending_id).await?;
                Ok(OperatorReply::PendingApprovalDetail {
                    detail: Box::new(detail),
                })
            }
            OperatorOp::StoreStatus => {
                if !features.store_status {
                    return Err(ChannelError::new(
                        error_code::NOT_SUPPORTED,
                        "this connection did not declare the store_status capability in its \
                         hello, so the daemon does not serve the store's status on it",
                    ));
                }
                Ok(self.store_status().await)
            }
            _ => Err(ChannelError::new(
                error_code::INTERNAL,
                "this operation is not a governance operation",
            )),
        }
    }
}

impl OperatorServer {
    /// Reads the next frame, parses it and checks it against the handshake. A
    /// frame that breaks the protocol is audited, answered and ends the
    /// connection.
    async fn next_request<R: AsyncRead + Unpin>(
        &self,
        reader: &mut FrameReader<R>,
        writer: &SharedWriter,
        handshake: &mut Handshake,
        dispatch_ended: &AtomicBool,
        identity: ConnectionIdentity,
    ) -> Frame {
        let connection_id = identity.connection_id;
        let frame = match reader.read_frame().await {
            Ok(Some(frame)) => frame,
            Ok(None) => return Frame::End,
            Err(error) => {
                log::info!(
                    "operator connection {connection_id} ended on a transport error: {error}"
                );
                return Frame::End;
            }
        };
        if dispatch_ended.load(Ordering::Relaxed) {
            return Frame::End;
        }

        let request: OperatorRequest = match serde_json::from_slice(frame.as_slice()) {
            Ok(request) => request,
            Err(error) => {
                let message = format!("the frame is not a valid operator request: {error}");
                // The parser's text can quote the frame, which is the peer's.
                self.record_violation(identity, "invalid_frame", "the frame did not parse")
                    .await;
                send(
                    writer,
                    OperatorResponse::error(0, error_code::PROTOCOL_VIOLATION, message),
                )
                .await;
                return Frame::End;
            }
        };

        if let Err(violation) = handshake.accept(&request) {
            self.record_violation(identity, violation.reason(), &violation.to_string())
                .await;
            send(
                writer,
                OperatorResponse::error(
                    request.id,
                    error_code::PROTOCOL_VIOLATION,
                    violation.to_string(),
                ),
            )
            .await;
            return Frame::End;
        }
        Frame::Request(Box::new(request))
    }
}

/// A peer-supplied name as one printable log token: control characters (a
/// newline that forges a log line) become `?`, and the length is capped.
pub(super) fn sanitize_for_log(text: &str) -> String {
    text.chars()
        .take(64)
        .map(|character| {
            if character.is_control() {
                '?'
            } else {
                character
            }
        })
        .collect()
}

/// What the daemon says about itself in a hello.
struct HelloAbout {
    server_id: Option<String>,
    egress_mode: dbflux_core::DaemonEgressMode,
    capabilities: Vec<dbflux_ipc::daemon_socket::OperatorCapability>,
}

/// Answers the hello, or refuses a version this daemon does not speak.
/// `false` ends the connection.
async fn answer_hello(
    writer: &SharedWriter,
    handshake: &Handshake,
    id: u64,
    protocol_version: u32,
    client_name: &str,
    connection_id: u64,
    about: HelloAbout,
) -> bool {
    if protocol_version != OPERATOR_PROTOCOL_VERSION {
        send(
            writer,
            OperatorResponse::error(
                id,
                error_code::VERSION_MISMATCH,
                format!(
                    "this daemon speaks operator protocol v{OPERATOR_PROTOCOL_VERSION}; it \
                     refuses v{protocol_version} instead of downgrading"
                ),
            ),
        )
        .await;
        return false;
    }
    log::info!(
        "operator connection {connection_id}: '{}' settled on protocol v{protocol_version}",
        sanitize_for_log(client_name)
    );
    send(
        writer,
        OperatorResponse {
            id,
            reply: OperatorReply::Hello {
                protocol_version: OPERATOR_PROTOCOL_VERSION,
                server_version: env!("CARGO_PKG_VERSION").to_string(),
                session_nonce: handshake.nonce().to_string(),
                capabilities: about.capabilities,
                server_id: about.server_id,
                egress_mode: Some(about.egress_mode.as_str().to_string()),
            },
        },
    )
    .await
}
