//! The agent socket: MCP served to a peer the kernel identified (C2', C3, C11).
//!
//! These tests drive the real daemon accept loop over a real filesystem socket in
//! a short `/tmp` directory, the way `dbflux-server daemon --dev-bind` does, and
//! speak the real MCP protocol to it. Identity is the kernel's: the test process
//! uid is mapped to one client id, and nothing else can become that client.
//!
//! What is observable is what an operator would see: the protocol answer, the
//! audit rows in the daemon's own audit store, and whether a socket was accepted
//! or closed without a frame.

#![expect(
    clippy::expect_used,
    reason = "daemon socket harness: a failed bind, connect or handshake means the test cannot \
              run, and aborting is the intended signal"
)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dbflux_audit::AuditEventDto;
use dbflux_ipc::daemon_socket::{
    DaemonListener, DaemonSocketOptions, PeerPolicy, SocketDirectoryPolicy, UidIdentityMap,
    bind_daemon_listener, current_uid, verify_socket_directory,
};
use dbflux_mcp_server::daemon::{DaemonLimits, DaemonServer};
use rmcp::RoleClient;
use rmcp::model::ClientInfo;
use rmcp::service::RunningService;

use super::*;

/// The name the socket activation unit gives the agent socket.
const AGENT_SOCKET: &str = "agent";

/// Short scratch paths: `sun_path` is 108 bytes, so these tests must not depend
/// on how long `TMPDIR` happens to be.
fn scratch_path() -> PathBuf {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
    PathBuf::from("/tmp").join(format!("dbxa-{}-{sequence}", std::process::id()))
}

struct ScratchDirectory {
    path: PathBuf,
}

impl ScratchDirectory {
    fn create() -> Self {
        let path = scratch_path();
        if path.exists() {
            fs::remove_dir_all(&path).expect("remove leftover scratch directory");
        }
        fs::create_dir(&path).expect("create scratch directory");
        fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o711))
            .expect("the socket directory mode of C10'");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for ScratchDirectory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!(
                "failed to remove scratch directory {}: {error}",
                self.path.display()
            );
        }
    }
}

/// A daemon serving the agent socket to this test process.
struct DaemonFixture {
    scratch: ScratchDirectory,
    socket_path: PathBuf,
    runtime: Arc<RwLock<McpRuntime>>,
    server: DaemonServer,
    accept_loop: tokio::task::JoinHandle<()>,
}

impl DaemonFixture {
    /// Binds the agent socket as `--dev-bind` does and starts the accept loop
    /// with `identities` deciding who may connect.
    async fn start(limits: DaemonLimits, identities: UidIdentityMap) -> Self {
        let scratch = ScratchDirectory::create();
        let uid = current_uid();
        let directory = verify_socket_directory(scratch.path(), &SocketDirectoryPolicy::new([uid]))
            .expect("the scratch directory must pass the socket directory check");
        let listener: DaemonListener =
            bind_daemon_listener(&directory, &DaemonSocketOptions::new(AGENT_SOCKET, uid))
                .await
                .expect("bind the agent socket");
        let socket_path = listener.socket_path().to_path_buf();

        let state = build_state(ALLOW_ALL_ROLE, None);
        let runtime = state.runtime.clone();
        let policy = PeerPolicy::from_identity_map(&identities);
        let server = DaemonServer::new(state, limits);
        let accepted_by = server.clone();

        let accept_loop = tokio::spawn(async move {
            if let Err(error) = server.accept_peers(&listener, &policy, &identities).await {
                eprintln!("the agent accept loop stopped: {error}");
            }
        });

        Self {
            scratch,
            socket_path,
            runtime,
            server: accepted_by,
            accept_loop,
        }
    }

    fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Stops the daemon the way its owner does: the accept loop is dropped, then
    /// `shutdown` writes what the refusal allowance still holds and drains the
    /// audit queue, so what the audit log shows afterwards is what the stop wrote.
    async fn stop_accepting(&self) {
        self.accept_loop.abort();
        self.server.shutdown(Duration::from_secs(10)).await;
    }

    fn scratch(&self) -> &ScratchDirectory {
        &self.scratch
    }

    /// Connects a real MCP client that announces `client_info`.
    async fn connect(&self, client_info: ClientInfo) -> RunningService<RoleClient, ClientInfo> {
        let stream = tokio::net::UnixStream::connect(self.socket_path())
            .await
            .expect("connect to the agent socket");
        let (read, write) = tokio::io::split(stream);
        rmcp::serve_client(client_info, (read, write))
            .await
            .expect("complete the MCP handshake over the agent socket")
    }

    /// Every audit row the daemon has recorded so far.
    /// Waits for the daemon's refusal rows to reach the audit log.
    ///
    /// The daemon writes them off the accept loop, so a row lands a moment after
    /// the peer is closed; polling keeps the assertion independent of that
    /// scheduling instead of relying on a fixed delay.
    async fn wait_for_refusals(&self, expected: usize) -> Vec<AuditEventDto> {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let events = self.audit_events().await;
            let count = events
                .iter()
                .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
                .count();
            if count >= expected || std::time::Instant::now() >= deadline {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits for a row with `error_code` to reach the audit log: the daemon writes
    /// its refusal rows off the accept loop, a moment after the peer is closed.
    async fn wait_for_error_code(&self, error_code: &str) -> Vec<AuditEventDto> {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let events = self.audit_events().await;
            if events
                .iter()
                .any(|event| event.error_code.as_deref() == Some(error_code))
                || std::time::Instant::now() >= deadline
            {
                return events;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn audit_events(&self) -> Vec<AuditEventDto> {
        self.runtime
            .read()
            .await
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("read the daemon audit log")
    }
}

fn identities_for(uid: u32, client_id: &str) -> UidIdentityMap {
    UidIdentityMap::new([(uid, client_id)]).expect("one uid, one client id")
}

/// A client that identifies itself as someone else in the handshake.
fn client_info(name: &str) -> ClientInfo {
    let mut info = ClientInfo::default();
    info.client_info.name = name.to_string();
    info
}

/// Whether a connection to the daemon socket is closed without any MCP answer.
///
/// The peer sends one byte first: the daemon takes a connection slot only once
/// its peer has spoken, so a silent connection is not yet counted against any cap
/// or idle timeout. The byte is a space, the start of a frame that never ends.
async fn is_closed_without_an_answer(socket_path: &Path) -> bool {
    is_closed_within(socket_path, Duration::from_secs(5)).await
}

/// [`is_closed_without_an_answer`] with the deadline the closure must meet.
async fn is_closed_within(socket_path: &Path, deadline: Duration) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .expect("connect to the agent socket");
    if stream.write_all(b" ").await.is_err() {
        // The daemon had already closed the connection, which is the answer.
        return true;
    }
    let read = tokio::time::timeout(deadline, async {
        let mut buffer = [0u8; 64];
        stream.read(&mut buffer).await
    })
    .await
    .expect("a refused peer is closed instead of left hanging");

    matches!(read, Ok(0) | Err(_))
}

// --- authorized peers -------------------------------------------------------

#[tokio::test]
async fn an_authorized_peer_completes_the_handshake_and_lists_tools() {
    let uid = current_uid();
    let fixture = DaemonFixture::start(
        DaemonLimits::new(4, Duration::from_secs(30)),
        identities_for(uid, AGENT),
    )
    .await;

    let client = fixture.connect(client_info("an-agent-on-the-vps")).await;
    let tools = client
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list over the agent socket");
    assert!(
        tools.len() >= 30,
        "the agent socket serves the whole tool catalog, got {}",
        tools.len()
    );

    let info = client
        .peer_info()
        .expect("the handshake negotiated server info")
        .clone();
    assert!(
        info.capabilities.tools.is_some(),
        "the daemon must advertise the tools capability"
    );

    client.cancel().await.ok();

    // A second peer still gets served: the loop does not stop after one agent.
    let second = fixture.connect(client_info("another-agent")).await;
    let tools = second
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list on the second connection");
    assert!(!tools.is_empty());
    second.cancel().await.ok();
}

#[tokio::test]
async fn the_client_id_comes_from_the_uid_and_never_from_the_client() {
    let uid = current_uid();
    let fixture = DaemonFixture::start(
        DaemonLimits::new(4, Duration::from_secs(30)),
        identities_for(uid, AGENT),
    )
    .await;

    // The handshake names a client the daemon has never trusted. If that name
    // became the identity, governance would deny every tool call.
    let client = fixture.connect(client_info("untrusted-client")).await;

    let result = client
        .peer()
        .call_tool(
            rmcp::model::CallToolRequestParams::new("list_connections")
                .with_arguments(serde_json::Map::new()),
        )
        .await
        .expect("a tool call from an authorized peer must reach the server");
    assert_eq!(result.is_error, Some(false), "{result:?}");

    let events = fixture.audit_events().await;
    let actors: Vec<&str> = events
        .iter()
        .filter(|event| event.action.as_deref() == Some("mcp_authorize"))
        .map(|event| event.actor_id.as_str())
        .collect();
    assert!(
        actors.iter().all(|actor| *actor == AGENT),
        "every authorization binds to the uid's client id, got {actors:?}"
    );
    assert!(
        !actors.is_empty(),
        "the tool call must have been authorized and audited"
    );
    assert!(
        !events
            .iter()
            .any(|event| event.actor_id == "untrusted-client"),
        "the client-supplied name must never become an actor in the audit log"
    );

    client.cancel().await.ok();
}

// --- refusals ---------------------------------------------------------------

#[tokio::test]
async fn a_peer_outside_the_identity_map_is_refused_and_the_loop_keeps_serving() {
    let uid = current_uid();
    // A map that does not contain this process: the kernel-attested uid is not
    // one the daemon may serve.
    let fixture = DaemonFixture::start(
        DaemonLimits::new(4, Duration::from_secs(30)),
        identities_for(if uid == 0 { 1 } else { 0 }, "somebody-else"),
    )
    .await;

    assert!(
        is_closed_without_an_answer(fixture.socket_path()).await,
        "a peer outside the identity map must be closed without a frame"
    );
    let after_first = fixture.wait_for_refusals(1).await;
    let refusals: Vec<_> = after_first
        .iter()
        .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
        .collect();
    assert_eq!(
        refusals.len(),
        1,
        "the refusal must be audited exactly once: {after_first:?}"
    );
    assert_eq!(refusals[0].outcome.as_deref(), Some("failure"));
    assert_eq!(
        refusals[0].actor_id,
        format!("agent-uid-{uid}"),
        "the refusal names the kernel-attested uid"
    );

    // The loop survives a refusal: the next peer is refused the same way instead
    // of the process falling over.
    assert!(
        is_closed_without_an_answer(fixture.socket_path()).await,
        "the accept loop must keep serving after a refusal"
    );
    let after_second = fixture.wait_for_refusals(2).await;
    assert_eq!(
        after_second
            .iter()
            .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
            .count(),
        2
    );

    assert_eq!(
        fixture.scratch().path().join("agent.sock"),
        fixture.socket_path(),
        "the daemon keeps its socket where socket activation put it"
    );
}

/// A reconnect loop cannot grow the audit log without bound: within one window a
/// uid gets a fixed allowance of refusal rows, and the rest are only counted.
#[tokio::test]
async fn refusals_are_audited_at_most_the_window_allowance() {
    let uid = current_uid();
    let refusing = if uid == 0 { 1 } else { 0 };
    let fixture = DaemonFixture::start(
        DaemonLimits::new(8, Duration::from_secs(30)),
        identities_for(refusing, "somebody-else"),
    )
    .await;

    for attempt in 1..=8 {
        assert!(
            is_closed_without_an_answer(fixture.socket_path()).await,
            "attempt {attempt} is refused"
        );
    }

    let allowance = wait_for_refusal_rows(&fixture, 5).await;
    // The three refusals past the allowance are counted, not written. Their count
    // is reported when the allowance is flushed, so waiting for exactly that total
    // proves the daemon handled all eight attempts, and the rows written by then
    // are the whole story.
    let suppressed = wait_for_suppressed_total(&fixture, 3).await;
    let per_peer_rows = per_peer_refusal_rows(&fixture).await;
    assert_eq!(
        allowance, 5,
        "the window allowance bounds the rows a reconnect loop writes"
    );
    assert_eq!(
        suppressed, 3,
        "the remaining refusals are suppressed, not written"
    );
    assert_eq!(per_peer_rows, 5, "no sixth per-peer row was written");
}

/// The refusal rows that report one refused peer, not an aggregate.
async fn per_peer_refusal_rows(fixture: &DaemonFixture) -> usize {
    fixture
        .audit_events()
        .await
        .iter()
        .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
        .filter(|event| {
            event
                .summary
                .as_deref()
                .is_some_and(|summary| !summary.starts_with("Suppressed"))
        })
        .count()
}

/// The refusals the aggregated rows say were suppressed, from the audit log only.
async fn suppressed_total(fixture: &DaemonFixture) -> usize {
    fixture
        .audit_events()
        .await
        .iter()
        .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
        .filter_map(|event| event.summary.as_deref())
        .filter_map(|summary| summary.strip_prefix("Suppressed "))
        .filter_map(|rest| rest.split_whitespace().next())
        .filter_map(|count| count.parse::<usize>().ok())
        .sum()
}

/// Flushes the refusal allowance explicitly until the aggregated rows add up to
/// `expected` suppressed refusals, or the deadline passes, and returns the total.
/// The shutdown path has its own test; this one is about the allowance.
async fn wait_for_suppressed_total(fixture: &DaemonFixture, expected: usize) -> usize {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        fixture.server.flush_refusals(fixture.socket_path()).await;
        let total = suppressed_total(fixture).await;
        if total >= expected || tokio::time::Instant::now() >= deadline {
            return total;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The refusal rows written so far.
async fn refusal_rows(fixture: &DaemonFixture) -> usize {
    fixture
        .audit_events()
        .await
        .iter()
        .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
        .count()
}

/// Waits until at least `expected` refusal rows exist, or the daemon has stopped
/// writing them at `expected`.
async fn wait_for_refusal_rows(fixture: &DaemonFixture, expected: usize) -> usize {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows = refusal_rows(fixture).await;
        if rows >= expected || tokio::time::Instant::now() >= deadline {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The counts a reconnect loop pushed past the allowance are not lost when the
/// loop stops: one aggregated row says how many, and over which window.
#[tokio::test]
async fn stopping_the_accept_loop_reports_the_refusals_it_suppressed() {
    let uid = current_uid();
    let refusing = if uid == 0 { 1 } else { 0 };
    let fixture = DaemonFixture::start(
        DaemonLimits::new(8, Duration::from_secs(30)),
        identities_for(refusing, "somebody-else"),
    )
    .await;

    for _ in 0..8 {
        assert!(is_closed_without_an_answer(fixture.socket_path()).await);
    }
    // Nothing flushes the allowance but the stop itself.
    fixture.stop_accepting().await;
    assert_eq!(
        refusal_rows(&fixture).await,
        5 + 1,
        "the allowance wrote five rows and the stop wrote the aggregate"
    );
    assert_eq!(
        suppressed_total(&fixture).await,
        3,
        "the three refusals past the allowance reach the log"
    );

    let summaries: Vec<String> = fixture
        .audit_events()
        .await
        .iter()
        .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
        .filter_map(|event| event.summary.clone())
        .collect();
    let flushed: Vec<&String> = summaries
        .iter()
        .filter(|summary| summary.contains("Suppressed"))
        .collect();
    assert_eq!(
        flushed.len(),
        1,
        "the three refusals past the allowance are reported once: {summaries:?}"
    );
    assert!(flushed[0].contains("Suppressed 3"), "{}", flushed[0]);
    assert!(
        flushed[0].matches("T").count() >= 2,
        "the row carries the window's start and end: {}",
        flushed[0]
    );
    assert!(
        !flushed[0].contains("the last audit window"),
        "{}",
        flushed[0]
    );
}

// --- limits (C11) -----------------------------------------------------------

#[tokio::test]
async fn the_per_uid_cap_refuses_the_connection_above_it() {
    let uid = current_uid();
    let fixture = DaemonFixture::start(
        DaemonLimits::new(1, Duration::from_secs(30)),
        identities_for(uid, AGENT),
    )
    .await;

    let first = fixture.connect(client_info("first")).await;
    assert!(
        !first
            .peer()
            .list_all_tools()
            .await
            .expect("tools/list")
            .is_empty()
    );

    // One connection per uid is allowed, so the second is refused while the first
    // is alive.
    assert!(
        is_closed_without_an_answer(fixture.socket_path()).await,
        "the connection above the per-uid cap must be closed"
    );
    let events = fixture.wait_for_error_code("per_uid_connection_cap").await;
    assert!(
        events
            .iter()
            .any(|event| event.error_code.as_deref() == Some("per_uid_connection_cap")),
        "the capped connection must be audited: {events:?}"
    );

    // The live connection is untouched by the refusal.
    assert!(
        !first
            .peer()
            .list_all_tools()
            .await
            .expect("tools/list")
            .is_empty()
    );

    // Releasing the slot lets the next peer in.
    first.cancel().await.ok();
    let allowed_again = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(client) = tokio::time::timeout(
                Duration::from_secs(1),
                fixture.connect(client_info("after-the-cap")),
            )
            .await
            {
                return client;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a closed connection must return its slot");
    allowed_again.cancel().await.ok();
}

#[tokio::test]
async fn an_idle_connection_is_closed_after_the_idle_timeout() {
    let uid = current_uid();

    // The same silent peer stays connected when the timeout is generous, so the
    // closure below is the idle timeout and not the server giving up on every
    // silent connection.
    let patient = DaemonFixture::start(
        DaemonLimits::new(4, Duration::from_secs(30)),
        identities_for(uid, AGENT),
    )
    .await;
    assert!(
        stays_open_for(patient.socket_path(), Duration::from_millis(600)).await,
        "a connection inside its idle timeout must stay open"
    );

    let impatient = DaemonFixture::start(
        DaemonLimits::new(4, Duration::from_millis(200)),
        identities_for(uid, AGENT),
    )
    .await;
    // Far below the five-second first-byte wait the daemon gives a peer that has
    // not spoken, and well above the 200 ms timeout: only the idle timeout can
    // close this connection inside it.
    assert!(
        is_closed_within(impatient.socket_path(), Duration::from_secs(2)).await,
        "a silent connection past the idle timeout must be closed"
    );
}

/// Whether a connection that sends nothing is still open after `duration`.
async fn stays_open_for(socket_path: &Path, duration: Duration) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::UnixStream::connect(socket_path)
        .await
        .expect("connect to the agent socket");
    // Speak first, so the connection is a served one and the idle timeout applies.
    stream
        .write_all(b" ")
        .await
        .expect("send the first byte of a frame that never ends");

    tokio::time::timeout(duration, async {
        let mut buffer = [0u8; 64];
        stream.read(&mut buffer).await
    })
    .await
    .is_err()
}
