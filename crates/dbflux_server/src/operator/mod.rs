//! The operator channel: the daemon's second socket, serving the desktop
//! (T6, S3, S5, C11).
//!
//! The agent socket serves MCP tools to peers the identity map knows. This
//! socket serves the operator: the desktop GUI's link to a machine, over SSH,
//! through the stdio bridge T7 builds. The two share the daemon's one
//! `dbflux.db` and its governance stack, and differ in who they trust and
//! what rules apply:
//!
//! - Identity is still only the kernel-attested uid (C2'). The socket admits
//!   exactly the configured operator uid, and every audit row the channel
//!   writes names it.
//! - Statements follow the *profile's* rules — its read-only flag and its
//!   environment rules — and never the MCP approval queue (S5): approvals are
//!   for agents, and the operator decides them here instead.
//! - The caps the agent socket has apply here too (C11): a per-uid connection
//!   cap, an idle deadline, a frame byte cap, and a bounded refusal audit.
//!
//! The protocol itself is one JSON object per line, versioned by the hello,
//! replay-protected by a session nonce and a monotonic sequence
//! ([`dbflux_ipc::daemon_socket::operator_protocol`]). A session opens lazily:
//! it is a cursor for statements against one remote profile, and the database
//! connection opens on first use, so an unreachable database is reported by
//! the statement that reached for it, never by the call that created the
//! cursor.
//!
//! The module is split by responsibility: [`server`] owns the registries and
//! the accept loop, `dispatch` reads frames and answers them, `sessions` and
//! `statement` serve the operator's cursors and statements under `policy`'s
//! rules, `profile_copy` and `copy` take profiles in, `governance` and
//! `unlock` serve approvals and the store's lock, and `tasks`, `shutdown` and
//! `refusals` bound and stop all of it.

mod agent_session;
mod approval_detail;
mod audit;
mod carry;
mod confirmation;
mod connect;
mod copy;
mod copy_auth;
mod dispatch;
mod events;
mod governance;
mod inline_access;
mod limits;
mod listing;
mod paging;
mod policy;
mod profile_admin;
mod profile_copy;
mod refusals;
mod schema;
mod server;
pub(crate) mod server_identity;
mod sessions;
mod shutdown;
mod sso_login;
mod statement;
mod store_status;
mod tasks;
mod transport;
mod tunnel;
mod unlock;

#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use dbflux_ipc::daemon_socket::OperatorResponse;
use dbflux_mcp_server::daemon::IdleTimeout;
use tokio::io::WriteHalf;
use tokio::net::UnixStream;

pub(crate) use copy::SSH_SECRET_ENTRY;
pub(crate) use inline_access::PROXY_SECRET_ENTRY;
pub use limits::{
    CANCEL_BURST, CANCELS_PER_SECOND, MAX_SESSIONS_PER_CONNECTION, MAX_SESSIONS_PER_UID,
    REQUEST_BURST, REQUESTS_PER_SECOND,
};
pub use profile_admin::AgentSessions;
pub use server::OperatorServer;
pub use unlock::UNLOCK_FREE_ATTEMPTS;

/// How many rows one statement returns to a client that did not declare
/// result paging; a larger request is clamped. A paging client's `limit` is
/// its page size, clamped to the same number.
const MAX_RETURNED_ROWS: u32 = dbflux_ipc::daemon_socket::MAX_PAGE_ROWS;

/// How many statements one connection may have in flight before the next is
/// refused with a busy reply: a slow database must not turn one connection
/// into an unbounded pile of tasks, each of them scanning the registry on
/// arrival (C11).
const MAX_OUTSTANDING_STATEMENTS: usize = 32;

/// How long one transient accept failure waits before trying again; a
/// resource exhaustion that lasts must not spin the accept loop.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// The writer half every response goes through, shared by the inline handlers
/// and the statement tasks.
type SharedWriter = Arc<tokio::sync::Mutex<IdleTimeout<WriteHalf<UnixStream>>>>;

/// How a protocol connection ended: cleanly, or by becoming an MCP stream.
pub(super) enum ConnectionEnding {
    Closed,
    Switched {
        client: String,
        slot: dbflux_mcp_server::daemon::ConnectionSlot,
    },
}

/// What one protocol connection is: the operator it serves and its own id,
/// handed to the helpers the connection's dispatch loop runs.
#[derive(Debug, Clone, Copy)]
struct ConnectionIdentity {
    uid: u32,
    connection_id: u64,
}

/// What one connection's client declared in its hello, for the features that
/// change the shape of a reply. A feature is on for a connection only when the
/// client declared it: a client that predates it gets the replies it always
/// got.
#[derive(Debug, Clone, Copy, Default)]
struct ClientFeatures {
    result_paging: bool,
    typed_confirmation: bool,
    driver_tunnel: bool,
    copy_inline_access: bool,
    store_status: bool,
    push_events: bool,
    approval_detail: bool,
    profile_admin: bool,
    copy_auth_profile: bool,
    sso_login: bool,
    login_required: bool,
    copy_managed_access: bool,
    profile_edit: bool,
    connection_form: bool,
    agent_session: bool,
}

impl ClientFeatures {
    fn declared(capabilities: &[dbflux_ipc::daemon_socket::OperatorCapability]) -> Self {
        use dbflux_ipc::daemon_socket::OperatorCapability;
        Self {
            result_paging: capabilities.contains(&OperatorCapability::ResultPaging),
            typed_confirmation: capabilities.contains(&OperatorCapability::TypedConfirmation),
            driver_tunnel: capabilities.contains(&OperatorCapability::DriverTunnel),
            copy_inline_access: capabilities.contains(&OperatorCapability::CopyInlineAccess),
            store_status: capabilities.contains(&OperatorCapability::StoreStatus),
            push_events: capabilities.contains(&OperatorCapability::PushEvents),
            approval_detail: capabilities.contains(&OperatorCapability::ApprovalDetail),
            profile_admin: capabilities.contains(&OperatorCapability::ProfileAdmin),
            copy_auth_profile: capabilities.contains(&OperatorCapability::CopyAuthProfile),
            sso_login: capabilities.contains(&OperatorCapability::SsoLogin),
            login_required: capabilities.contains(&OperatorCapability::LoginRequired),
            copy_managed_access: capabilities.contains(&OperatorCapability::CopyManagedAccess),
            profile_edit: capabilities.contains(&OperatorCapability::ProfileEdit),
            connection_form: capabilities.contains(&OperatorCapability::ConnectionForm),
            agent_session: capabilities.contains(&OperatorCapability::AgentSession),
        }
    }
}

/// One refusal the channel answers with: a code and a message.
struct ChannelError {
    code: &'static str,
    message: String,
    /// The challenge that lets the operator answer this refusal, when it can
    /// be answered.
    confirmation: Option<Box<dbflux_ipc::daemon_socket::ConfirmationChallenge>>,
    /// How many unlock attempts are left and how long to wait, on a refused
    /// unlock.
    unlock_hints: Option<Box<UnlockHints>>,
    /// The file of a copied connection the refusal is about.
    file_kind: Option<dbflux_core::CarriedFileKind>,
    /// The auth profile a `login_required` refusal is about.
    auth_profile: Option<String>,
}

/// What a refused unlock tells a client that declared `store_status`.
#[derive(Debug, Clone, Copy)]
struct UnlockHints {
    attempts_left: u32,
    retry_after_ms: u64,
}

impl ChannelError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            confirmation: None,
            unlock_hints: None,
            file_kind: None,
            auth_profile: None,
        }
    }

    fn login_required(auth_profile: String, message: impl Into<String>) -> Self {
        Self {
            auth_profile: Some(auth_profile),
            ..Self::new(
                dbflux_ipc::daemon_socket::error_code::LOGIN_REQUIRED,
                message,
            )
        }
    }

    fn with_file_kind(mut self, file_kind: Option<dbflux_core::CarriedFileKind>) -> Self {
        self.file_kind = file_kind;
        self
    }

    fn with_unlock_hints(mut self, attempts_left: u32, retry_after_ms: u64) -> Self {
        self.unlock_hints = Some(Box::new(UnlockHints {
            attempts_left,
            retry_after_ms,
        }));
        self
    }

    fn with_challenge(
        mut self,
        challenge: Option<dbflux_ipc::daemon_socket::ConfirmationChallenge>,
    ) -> Self {
        self.confirmation = challenge.map(Box::new);
        self
    }

    /// The reply that carries this refusal for request `id`, to a client with
    /// `features`: a refused unlock reaches one that declared `store_status`
    /// with its hints, a missing login reaches one that declared
    /// `login_required` with the auth profile, and every other client gets an
    /// `error` with the refusal's code.
    fn into_response_for(self, id: u64, features: ClientFeatures) -> OperatorResponse {
        if features.login_required
            && let Some(auth_profile) = self.auth_profile
        {
            return OperatorResponse::login_required(id, self.message, auth_profile);
        }
        match self.unlock_hints {
            Some(hints) if features.store_status => OperatorResponse::unlock_refused(
                id,
                self.code,
                self.message,
                hints.attempts_left,
                hints.retry_after_ms,
            ),
            _ => self.into_response(id),
        }
    }

    /// The reply that carries this refusal for request `id`.
    fn into_response(self, id: u64) -> OperatorResponse {
        match self.confirmation {
            Some(challenge) => {
                OperatorResponse::error_with_confirmation(id, self.code, self.message, *challenge)
            }
            None => match self.file_kind {
                Some(file_kind) => {
                    OperatorResponse::file_error(id, self.code, self.message, file_kind)
                }
                None => OperatorResponse::error(id, self.code, self.message),
            },
        }
    }
}

/// Writes one response. `false` means the write failed and the connection
/// must stop dispatching: a peer that cannot take replies cannot match them
/// to its requests either, so later state-changing requests must not run.
async fn send(writer: &SharedWriter, response: OperatorResponse) -> bool {
    let mut guard = writer.lock().await;
    match transport::write_frame(&mut *guard, &response).await {
        Ok(()) => true,
        Err(error) => {
            log::info!("the operator connection no longer takes responses: {error}");
            false
        }
    }
}

/// A response, and the notice that the action it reports ran but could not be
/// audited (C11). The notice goes on the wire next to the result, as
/// `audit_unavailable` (see [`dbflux_ipc::daemon_socket::WithAuditNotice`]).
pub(super) struct Answered {
    pub(super) response: OperatorResponse,
    pub(super) audit_unavailable: Option<String>,
}

impl From<OperatorResponse> for Answered {
    fn from(response: OperatorResponse) -> Self {
        Self {
            response,
            audit_unavailable: None,
        }
    }
}

/// [`send`] for an admitted task: keeps the admission until the writer lock
/// is held, so waiting replies stay bounded, then releases it before writing
/// so a switch right after the reply is not refused as busy.
async fn send_releasing_admission(
    writer: &SharedWriter,
    response: OperatorResponse,
    admission: tasks::StatementAdmission,
) -> bool {
    let mut guard = writer.lock().await;
    drop(admission);
    match transport::write_frame(&mut *guard, &response).await {
        Ok(()) => true,
        Err(error) => {
            log::info!("the operator connection no longer takes responses: {error}");
            false
        }
    }
}

/// [`send_answered`] for an admitted task, releasing its admission only once
/// the writer lock is held.
async fn send_answered_releasing_admission(
    writer: &SharedWriter,
    answered: Answered,
    admission: tasks::StatementAdmission,
) -> bool {
    let mut guard = writer.lock().await;
    drop(admission);
    match transport::write_noticed_frame(
        &mut *guard,
        &answered.response,
        answered.audit_unavailable.as_deref(),
    )
    .await
    {
        Ok(()) => true,
        Err(error) => {
            log::info!("the operator connection no longer takes responses: {error}");
            false
        }
    }
}

/// 128 random bits as hex: a session nonce, a result cursor.
fn random_token() -> Option<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).ok()?;
    Some(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn session_nonce() -> Option<String> {
    random_token()
}

fn fresh_connection_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

fn lock_or_recover<T>(lock: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    match lock.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}
