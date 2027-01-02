//! An in-process operator server for tests.
//!
//! It runs the daemon's own [`Handshake`] state machine, so a client that
//! mishandles the nonce or the sequence is refused here exactly as the real
//! daemon would refuse it, and every refusal is recorded for the test to read.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, Handshake, HandshakeViolation, OPERATOR_PROTOCOL_VERSION, OperatorCapability,
    OperatorOp, OperatorReply, OperatorRequest, OperatorResponse, WithAuditNotice, error_code,
};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, DuplexStream};

/// What the fake agent engine sends in the same write as its answer to
/// `agent_session`; after it, every byte is echoed.
pub(crate) const AGENT_GREETING: &str = "{\"greeting\":true}\n";

/// The id the fake server hands out in its hello.
pub(crate) const FAKE_SERVER_ID: &str = "3f2b8c1e-5a4d-4e6f-9b7a-1c2d3e4f5a6b";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Script {
    /// Answers every request.
    Normal,
    /// Pushes an event with the hello reply.
    EventAfterHello,
    /// Answers the hello with another protocol version.
    WrongVersion(u32),
    /// Answers the hello with an error reply.
    RefuseHello,
    /// Closes the connection right after the hello.
    DropAfterHello,
    /// Answers the hello, then sends a line that is not JSON.
    GarbageAfterHello,
    /// Answers the hello, then replies to a request id nobody sent.
    UnknownReply,
    /// Never answers the hello.
    Silent,
    /// Answers the hello with a nonce that is not a printable token.
    BadNonce,
    /// Collects two requests, then answers them in reverse order.
    ReverseTwo,
    /// Answers the hello, then never answers anything else.
    DeafAfterHello,
    /// Answers the hello at once and the first request after it only after
    /// this long.
    SlowFirstReply(std::time::Duration),
    /// Answers every request, advertising only these capabilities in the
    /// hello reply: a daemon that predates a feature.
    Capabilities(Vec<OperatorCapability>),
    /// Answers a profile listing with the frame a real server wrote, byte for
    /// byte except for the correlation id, instead of one built from this
    /// build's own types.
    CapturedProfiles,
    /// Answers a statement with a result whose rows hold NaN and both
    /// infinities, as a query over `'NaN'::float8` returns.
    NonFiniteRows,
    /// Pushes an event before and another after the reply to a profile
    /// listing (sequences 1 and 2), and an event this build does not know
    /// between them.
    EventsAroundReplies,
    /// Pushes an event with sequence 5 and then another with sequence 5.
    EventsOutOfOrder,
    /// Answers every request after the hello with the daemon's
    /// `audit_unavailable` notice next to the reply, as a daemon whose audit
    /// store cannot be written does.
    AuditUnavailable(String),
    /// Pushes, before the reply to a profile listing, a sign-in result whose
    /// audit row the daemon could not write.
    UnauditedSignIn(String),
    /// Does not trust the client of an `agent_session`.
    RefuseAgent,
    /// Answers an `agent_session` as if it were another client's.
    WrongAgent,
}

#[derive(Default)]
pub(crate) struct ServerLog {
    requests: Mutex<Vec<OperatorRequest>>,
    violations: Mutex<Vec<HandshakeViolation>>,
}

impl ServerLog {
    fn requests_guard(&self) -> MutexGuard<'_, Vec<OperatorRequest>> {
        self.requests.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn violations_guard(&self) -> MutexGuard<'_, Vec<HandshakeViolation>> {
        self.violations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn requests(&self) -> Vec<OperatorRequest> {
        self.requests_guard().clone()
    }

    pub(crate) fn violations(&self) -> Vec<HandshakeViolation> {
        self.violations_guard().clone()
    }
}

/// Starts a fake server and returns the client's end of the pipe.
pub(crate) fn spawn(script: Script) -> (DuplexStream, Arc<ServerLog>) {
    let (client_end, log, _task) = spawn_abortable(script);
    (client_end, log)
}

/// Like [`spawn`], and also returns the server's task: aborting it drops the
/// server's end, which the client sees as the connection ending.
pub(crate) fn spawn_abortable(
    script: Script,
) -> (DuplexStream, Arc<ServerLog>, tokio::task::JoinHandle<()>) {
    let (client_end, server_end) = tokio::io::duplex(1024 * 1024);
    let log = Arc::new(ServerLog::default());
    let task = tokio::spawn(serve(server_end, script, log.clone()));
    (client_end, log, task)
}

async fn serve(stream: DuplexStream, script: Script, log: Arc<ServerLog>) {
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    let mut handshake = Handshake::new("fake-nonce-1".to_string());
    let mut held: Vec<OperatorResponse> = Vec::new();
    let mut slowed = false;

    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(request) = serde_json::from_str::<OperatorRequest>(&line) else {
            break;
        };
        log.requests_guard().push(request.clone());

        if let Err(violation) = handshake.accept(&request) {
            log.violations_guard().push(violation);
            let refusal =
                OperatorResponse::error(request.id, error_code::PROTOCOL_VIOLATION, "violation");
            write_response(&mut writer, &refusal).await;
            break;
        }

        let Some(response) = answer(&script, &request) else {
            continue;
        };

        if script == Script::ReverseTwo && !matches!(request.op, OperatorOp::Hello { .. }) {
            held.push(response);
            if held.len() == 2 {
                while let Some(response) = held.pop() {
                    write_response(&mut writer, &response).await;
                }
            }
            continue;
        }

        if let Script::SlowFirstReply(delay) = &script
            && !slowed
            && !matches!(request.op, OperatorOp::Hello { .. })
        {
            slowed = true;
            tokio::time::sleep(*delay).await;
        }

        if script == Script::EventsAroundReplies && matches!(request.op, OperatorOp::ListProfiles) {
            write_raw(&mut writer, &event_line(1, "approval_pending")).await;
            write_raw(&mut writer, &event_line(2, "a_future_event")).await;
            write_response(&mut writer, &response).await;
            write_raw(&mut writer, &event_line(3, "approval_expired")).await;
            continue;
        }

        if script == Script::EventsOutOfOrder && matches!(request.op, OperatorOp::ListProfiles) {
            write_raw(&mut writer, &event_line(5, "approval_pending")).await;
            write_raw(&mut writer, &event_line(5, "approval_pending")).await;
            continue;
        }

        if let Script::UnauditedSignIn(notice) = &script
            && matches!(request.op, OperatorOp::ListProfiles)
        {
            write_raw(&mut writer, &unaudited_sign_in_line(notice)).await;
        }

        if script == Script::CapturedProfiles && matches!(request.op, OperatorOp::ListProfiles) {
            write_raw(&mut writer, &captured_profiles_frame(request.id)).await;
            continue;
        }

        if let Script::AuditUnavailable(notice) = &script
            && !matches!(request.op, OperatorOp::Hello { .. })
        {
            let marked = WithAuditNotice {
                response,
                audit_unavailable: Some(notice.clone()),
            };
            if let Ok(mut bytes) = serde_json::to_vec(&marked) {
                bytes.push(b'\n');
                write_raw(&mut writer, &bytes).await;
            }
            continue;
        }

        if matches!(response.reply, OperatorReply::AgentSessionStarted { .. }) {
            start_agent(&mut writer, &response).await;
            echo(lines.into_inner(), writer).await;
            return;
        }

        write_response(&mut writer, &response).await;
        match (&script, &request.op) {
            (Script::GarbageAfterHello, OperatorOp::Hello { .. }) => {
                write_raw(&mut writer, b"this is not json\n").await;
            }
            (Script::UnknownReply, OperatorOp::Hello { .. }) => {
                let stray = OperatorResponse {
                    id: 999,
                    reply: OperatorReply::StoreUnlocked,
                };
                write_response(&mut writer, &stray).await;
            }
            // No await yields here: the event is there when the reply is read.
            (Script::EventAfterHello, OperatorOp::Hello { .. }) => {
                write_raw(&mut writer, &event_line(1, "approval_pending")).await;
            }
            (Script::DropAfterHello, OperatorOp::Hello { .. }) => break,
            _ => {}
        }
    }
}

/// Writes the answer and the greeting at once, so the client reads them
/// together.
async fn start_agent(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    response: &OperatorResponse,
) {
    let Ok(mut bytes) = serde_json::to_vec(response) else {
        return;
    };
    bytes.push(b'\n');
    bytes.extend_from_slice(AGENT_GREETING.as_bytes());
    write_raw(writer, &bytes).await;
}

async fn echo(
    mut reader: impl tokio::io::AsyncBufRead + Unpin,
    mut writer: impl tokio::io::AsyncWrite + Unpin,
) {
    if tokio::io::copy_buf(&mut reader, &mut writer).await.is_err() {
        log::debug!("the fake server's client went away");
    }
}

fn unaudited_sign_in_line(notice: &str) -> Vec<u8> {
    let event = serde_json::json!({
        "type": "event",
        "sequence": 1,
        "lost": 0,
        "event": "sso_login_finished",
        "login_id": "login",
        "outcome": {"result": "signed_in"},
        "audit_unavailable": notice,
    });
    format!("{event}\n").into_bytes()
}

/// One event frame as the daemon writes it, `kind` naming the event.
fn event_line(sequence: u64, kind: &str) -> Vec<u8> {
    let approval = serde_json::json!({
        "pending_id": format!("pending-{sequence}"),
        "actor_id": "an-agent",
        "connection_id": "11111111-1111-1111-1111-111111111111",
        "tool_id": "update_records",
        "classification": "Write",
        "status": "pending",
        "created_at_epoch_ms": 1_700_000_000_000_i64,
    });
    let mut line = serde_json::json!({
        "type": "event",
        "sequence": sequence,
        "lost": 0,
        "event": kind,
        "approval": approval,
    })
    .to_string();
    line.push('\n');
    line.into_bytes()
}

/// The `list_profiles` reply a real server wrote, addressed to `id`.
fn captured_profiles_frame(id: u64) -> Vec<u8> {
    const CAPTURED: &str = include_str!("../tests/fixtures/list_profiles_frame.json");

    let mut frame = CAPTURED
        .trim()
        .replacen("\"id\":2,", &format!("\"id\":{id},"), 1);
    frame.push('\n');
    frame.into_bytes()
}

fn answer(script: &Script, request: &OperatorRequest) -> Option<OperatorResponse> {
    let reply = match (&request.op, script) {
        (_, Script::Silent) => return None,
        (op, Script::DeafAfterHello) if !matches!(op, OperatorOp::Hello { .. }) => return None,
        (OperatorOp::Hello { .. }, Script::RefuseHello) => OperatorReply::Error {
            code: error_code::VERSION_MISMATCH.to_string(),
            message: "no".to_string(),
            confirmation: None,
            file_kind: None,
        },
        (OperatorOp::Hello { .. }, script) => OperatorReply::Hello {
            protocol_version: match script {
                Script::WrongVersion(version) => *version,
                _ => OPERATOR_PROTOCOL_VERSION,
            },
            server_version: "9.9.9-test".to_string(),
            session_nonce: match script {
                Script::BadNonce => "bad\u{1b}[31mnonce".to_string(),
                _ => "fake-nonce-1".to_string(),
            },
            capabilities: match script {
                Script::Capabilities(capabilities) => capabilities.clone(),
                _ => ALL_CAPABILITIES.to_vec(),
            },
            server_id: Some(FAKE_SERVER_ID.to_string()),
            egress_mode: Some("relaxed".to_string()),
        },
        (OperatorOp::ExecuteStatement { .. }, Script::NonFiniteRows) => {
            let result = dbflux_core::QueryResult::table(
                vec![dbflux_core::ColumnMeta {
                    name: "x".to_string(),
                    type_name: "float8".to_string(),
                    kind: dbflux_core::ColumnKind::Float,
                    nullable: true,
                    is_primary_key: false,
                }],
                vec![vec![
                    dbflux_core::Value::Float(f64::NAN),
                    dbflux_core::Value::Float(f64::INFINITY),
                    dbflux_core::Value::Float(f64::NEG_INFINITY),
                ]],
                Some(1),
                std::time::Duration::ZERO,
            );
            OperatorReply::StatementExecuted {
                results: dbflux_ipc::driver_protocol::QueryResultSetsDto::from(&result),
                classification: "Read".to_string(),
                environment: "allow".to_string(),
                page: None,
            }
        }
        (OperatorOp::ListDatabases { .. }, _) => OperatorReply::Databases {
            databases: Vec::new(),
        },
        (OperatorOp::DriverRequest { .. }, _) => OperatorReply::DriverResponse {
            body: Box::new(dbflux_ipc::driver_protocol::DriverResponseBody::Pong),
            classification: "Metadata".to_string(),
            environment: "allow".to_string(),
            page: None,
        },
        (OperatorOp::AgentSession { .. }, Script::RefuseAgent) => OperatorReply::Error {
            code: error_code::UNTRUSTED_CLIENT.to_string(),
            message: "not trusted".to_string(),
            confirmation: None,
            file_kind: None,
        },
        (OperatorOp::AgentSession { client }, script) => OperatorReply::AgentSessionStarted {
            client: match script {
                Script::WrongAgent => "someone-else".to_string(),
                _ => client.clone(),
            },
        },
        (OperatorOp::ListProfiles, _) => OperatorReply::Profiles {
            profiles: Vec::new(),
        },
        (OperatorOp::StoreStatus, _) => OperatorReply::StoreStatus {
            state: dbflux_ipc::daemon_socket::StoreState::Locked,
            started_at_epoch_ms: 1_000,
            unavailable_profiles: 3,
            agent_calls_refused: 2,
        },
        (OperatorOp::ListPendingApprovals, _) => OperatorReply::PendingApprovals {
            pending: Vec::new(),
        },
        _ => OperatorReply::Error {
            code: error_code::INTERNAL.to_string(),
            message: "the fake server does not implement this".to_string(),
            confirmation: None,
            file_kind: None,
        },
    };
    Some(OperatorResponse {
        id: request.id,
        reply,
    })
}

async fn write_response(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    response: &OperatorResponse,
) {
    let Ok(mut bytes) = serde_json::to_vec(response) else {
        return;
    };
    bytes.push(b'\n');
    write_raw(writer, &bytes).await;
}

async fn write_raw(writer: &mut (impl tokio::io::AsyncWrite + Unpin), bytes: &[u8]) {
    if writer.write_all(bytes).await.is_err() {
        log::debug!("the fake server's client went away");
    }
    if writer.flush().await.is_err() {
        log::debug!("the fake server's client went away");
    }
}
