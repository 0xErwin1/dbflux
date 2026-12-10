//! The daemon as an operator runs it: `dbflux-server daemon` (C2', C3, C10).
//!
//! These tests start the real binary, with its own `dbflux.db` and its own agent
//! socket, and talk to it as an agent does. What they observe is what an operator
//! can check afterwards: the MCP protocol over the socket, the rows in the
//! daemon's own audit table, and a refused connection that is closed without a
//! frame.
//!
//! The socket is bound with `--dev-bind`, the documented development path: the
//! tests run unprivileged, so they cannot reproduce systemd's root-owned socket
//! activation, but they exercise everything after it.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "daemon acceptance harness: a failed temp directory, database seed or daemon start \
              means the test cannot run, and aborting is the intended signal"
)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use dbflux_audit::AuditEventDto;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::governance_settings::TrustedClientDto as StorageTrustedClient;
use rmcp::RoleClient;
use rmcp::model::ClientInfo;
use rmcp::service::RunningService;

/// The trusted client this test's uid stands for.
const AGENT_CLIENT_ID: &str = "test-agent";

/// One daemon process with its own data directory, socket directory and
/// configuration.
struct DaemonProcess {
    directory: tempfile::TempDir,
    child: Child,
}

impl DaemonProcess {
    /// Starts `dbflux-server daemon --dev-bind` for `agents` (`uid`, client id),
    /// with `seed` run against its fresh `dbflux.db` first.
    fn start(agents: &[(u32, &str)], seed: impl FnOnce(&StorageRuntime)) -> Self {
        let directory = tempfile::tempdir().expect("create the daemon directory");
        let data_home = directory.path().join("data");
        let sockets = directory.path().join("sockets");
        std::fs::create_dir_all(&sockets).expect("create the socket directory");
        std::fs::set_permissions(
            &sockets,
            std::os::unix::fs::PermissionsExt::from_mode(0o711),
        )
        .expect("the socket directory mode of C10'");

        // The daemon opens dbflux.db itself; seeding it here is what an operator
        // does before starting it, through the same public storage API.
        std::fs::create_dir_all(data_home.join("dbflux")).expect("create the data directory");
        let runtime = StorageRuntime::for_path(daemon_database_path(&data_home))
            .expect("open the daemon database");
        seed(&runtime);

        let operator_uid = other_uid(current_uid());
        let config = directory.path().join("daemon.toml");
        let mut body = format!(
            "operator_uid = {operator_uid}\n\n[limits]\nmax_connections_per_uid = 4\n\
             idle_timeout_seconds = 60\n\n"
        );
        for (uid, client_id) in agents {
            body.push_str(&format!(
                "[[agents]]\nuid = {uid}\nclient_id = \"{client_id}\"\n"
            ));
        }
        std::fs::write(&config, body).expect("write the daemon configuration");

        let stderr = directory.path().join("daemon.stderr");
        let child = Command::new(env!("CARGO_BIN_EXE_dbflux-server"))
            .arg("daemon")
            .arg("--config")
            .arg(&config)
            .arg("--dev-bind")
            .arg(&sockets)
            .env("XDG_DATA_HOME", &data_home)
            .env("XDG_CONFIG_HOME", directory.path().join("config"))
            .env("XDG_STATE_HOME", directory.path().join("state"))
            .env("XDG_CACHE_HOME", directory.path().join("cache"))
            .env_remove("WAYLAND_DISPLAY")
            .stdout(Stdio::null())
            .stderr(Stdio::from(
                std::fs::File::create(&stderr).expect("create the daemon log"),
            ))
            .spawn()
            .expect("start the daemon");

        let process = Self { directory, child };
        process.wait_for_socket();

        let log = std::fs::read_to_string(&stderr).unwrap_or_default();
        assert!(
            log.is_empty() || !log.contains("dbflux-server:"),
            "the daemon must start without an error: {log}"
        );

        process
    }

    fn socket_path(&self) -> PathBuf {
        self.directory.path().join("sockets").join("agent.sock")
    }

    fn database_path(&self) -> PathBuf {
        daemon_database_path(&self.directory.path().join("data"))
    }

    fn wait_for_socket(&self) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if self.socket_path().exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let log = self.stderr_log();
        panic!(
            "the daemon did not bind {} within 15s: {log}",
            self.socket_path().display()
        );
    }

    fn stderr_log(&self) -> String {
        std::fs::read_to_string(self.directory.path().join("daemon.stderr")).unwrap_or_default()
    }

    /// Every audit row in the daemon's own database.
    fn audit_events(&self) -> Vec<AuditEventDto> {
        let path = self.database_path();
        let audit = dbflux_audit::AuditService::new_sqlite(&path).expect("open the daemon audit");
        audit
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("read the daemon audit log")
    }

    async fn connect(
        &self,
        client_info: ClientInfo,
    ) -> Result<RunningService<RoleClient, ClientInfo>, String> {
        let stream = tokio::net::UnixStream::connect(self.socket_path())
            .await
            .map_err(|error| format!("connect to the agent socket: {error}"))?;
        let (read, write) = tokio::io::split(stream);
        rmcp::serve_client(client_info, (read, write))
            .await
            .map_err(|error| format!("complete the MCP handshake: {error}"))
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        let _stopped = self.child.kill();
        let _status = self.child.wait();
    }
}

fn current_uid() -> u32 {
    dbflux_ipc::daemon_socket::current_uid()
}

fn other_uid(uid: u32) -> u32 {
    if uid == u32::MAX { uid - 1 } else { uid + 1 }
}

/// The database the daemon opens under an isolated `XDG_DATA_HOME`.
fn daemon_database_path(data_home: &Path) -> PathBuf {
    data_home
        .join("dbflux")
        .join(dbflux_core::ReleaseChannel::current().db_file_name())
}

fn client_info(name: &str) -> ClientInfo {
    let mut info = ClientInfo::default();
    info.client_info.name = name.to_string();
    info
}

fn seed_trusted_client(runtime: &StorageRuntime) {
    runtime
        .governance_settings()
        .replace_trusted_clients(&[StorageTrustedClient {
            id: "trusted-client-1".to_string(),
            governance_id: 1,
            client_id: AGENT_CLIENT_ID.to_string(),
            name: "Daemon acceptance agent".to_string(),
            issuer: None,
            active: 1,
        }])
        .expect("register the trusted client the daemon serves");
}

/// The trusted client the daemon's own database knows, as the daemon reads it.
fn trusted_clients(runtime: &StorageRuntime) -> Vec<String> {
    runtime
        .governance_settings()
        .get_trusted_clients()
        .expect("read the trusted clients")
        .into_iter()
        .map(|client| client.client_id)
        .collect()
}

#[tokio::test]
async fn a_dev_bound_daemon_serves_the_mcp_handshake_and_the_tool_catalog() {
    let uid = current_uid();
    let daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    let client = daemon
        .connect(client_info("an-agent-that-reaches-the-vps"))
        .await
        .expect("an authorized peer completes the MCP handshake");

    let tools = client
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list over the agent socket");
    assert!(
        tools.len() >= 30,
        "the daemon serves the whole tool catalog, got {}",
        tools.len()
    );

    let info = client
        .peer_info()
        .expect("the handshake negotiated server info")
        .clone();
    assert!(
        info.capabilities.tools.is_some(),
        "the daemon advertises the tools capability"
    );

    // The daemon's own database is what an operator inspects afterwards, and the
    // trusted client they registered is still the one it serves.
    let runtime = StorageRuntime::for_path(daemon.database_path())
        .expect("open the daemon database as an operator would");
    assert_eq!(trusted_clients(&runtime), vec![AGENT_CLIENT_ID.to_string()]);

    client.cancel().await.ok();
}

#[tokio::test]
async fn a_peer_the_configuration_does_not_map_is_refused_and_audited_in_the_daemons_database() {
    let uid = current_uid();
    // The map names another uid, so this test process is not an agent the daemon
    // may serve. That uid is not the operator uid, which the daemon refuses
    // independently.
    let daemon = DaemonProcess::start(
        &[(other_uid(other_uid(uid)), "somebody-else")],
        |_runtime| {},
    );
    let socket_path = daemon.socket_path();

    for attempt in 1..=2 {
        assert!(
            closed_without_an_answer(&socket_path).await,
            "attempt {attempt}: a peer outside the map is closed without a frame"
        );

        let refusals = wait_for_refusals(&daemon, attempt).await;
        assert_eq!(
            refusals.len(),
            attempt,
            "each refusal is one audit row in the daemon's own dbflux.db: {}",
            daemon.stderr_log()
        );
        assert_eq!(
            refusals[0].actor_id,
            format!("agent-uid-{uid}"),
            "the audit row names the kernel-attested uid, not anything the peer said"
        );
        assert_eq!(refusals[0].outcome.as_deref(), Some("failure"));
    }
}

/// The refusal rows the daemon has written so far, once it has written `expected`
/// of them.
///
/// A refused peer is dropped before the audit row is written, so the client can
/// see the close first; the row lands a moment later in the daemon's own database.
async fn wait_for_refusals(daemon: &DaemonProcess, expected: usize) -> Vec<AuditEventDto> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let refusals: Vec<AuditEventDto> = daemon
            .audit_events()
            .into_iter()
            .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
            .collect();
        if refusals.len() >= expected || Instant::now() >= deadline {
            return refusals;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn closed_without_an_answer(socket_path: &Path) -> bool {
    let Ok(stream) = tokio::net::UnixStream::connect(socket_path).await else {
        return true;
    };
    let read = tokio::time::timeout(Duration::from_secs(10), async {
        use tokio::io::AsyncReadExt;
        let mut stream = stream;
        let mut buffer = [0u8; 64];
        stream.read(&mut buffer).await
    })
    .await
    .expect("a refused peer is closed instead of left hanging");

    matches!(read, Ok(0) | Err(_))
}
