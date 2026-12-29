#![cfg(unix)]
//! The harness the daemon acceptance tests share: one real `dbflux-server daemon`.
//!
//! These tests start the real binary, with its own `dbflux.db` and its own agent
//! socket, and talk to it as an agent or an operator does. What they observe is
//! what an operator can check afterwards: the MCP protocol over the socket, the
//! rows in the daemon's own audit table, and a refused connection that is closed
//! without a frame.
//!
//! The socket is bound with `--dev-bind`, the documented development path: the
//! tests run unprivileged, so they cannot reproduce systemd's root-owned socket
//! activation, but they exercise everything after it.

#![allow(
    dead_code,
    reason = "each integration test binary uses the part of the harness it needs"
)]
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "the harness's helpers abort when a temp directory, socket or daemon start cannot \
              happen: the test cannot run, and aborting is the intended signal"
)]

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use dbflux_audit::AuditEventDto;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::governance_settings::TrustedClientDto as StorageTrustedClient;
use rmcp::RoleClient;
use rmcp::model::ClientInfo;
use rmcp::service::RunningService;

/// The trusted client the daemon's database knows in these tests.
pub(crate) const AGENT_CLIENT_ID: &str = "test-agent";

/// The server binary with a session bus that does not exist: the daemon probes
/// the keyring at startup, and a test must not reach the keyring of whoever runs
/// it. This covers the Linux Secret Service only, not macOS or Windows.
pub(crate) fn server_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_dbflux-server"));
    command.env(
        "DBUS_SESSION_BUS_ADDRESS",
        "unix:path=/nonexistent/no-session-bus",
    );
    command
}

/// Spawns the daemon of the fixture directory `directory`.
///
/// The daemon reads and writes `~/.aws`: it gets a home of its own, and none of
/// the runner's AWS or proxy variables. `environment` adds back what a test
/// wants.
fn spawn_daemon(directory: &Path, environment: &[(String, String)]) -> Child {
    let home = directory.join("home");
    std::fs::create_dir_all(&home).expect("create the daemon's home");
    let stderr = directory.join("daemon.stderr");
    let mut command = server_command();
    for (name, _) in std::env::vars_os() {
        let upper = name.to_string_lossy().to_uppercase();
        if upper.starts_with("AWS_") || upper.ends_with("_PROXY") {
            command.env_remove(&name);
        }
    }
    command
        .arg("daemon")
        .arg("--config")
        .arg(directory.join("daemon.toml"))
        .arg("--dev-bind")
        .arg(directory.join("sockets"))
        .env_remove("CREDENTIALS_DIRECTORY")
        .env("HOME", &home)
        .env("XDG_DATA_HOME", directory.join("data"))
        .env("XDG_CONFIG_HOME", directory.join("config"))
        .env("XDG_STATE_HOME", directory.join("state"))
        .env("XDG_CACHE_HOME", directory.join("cache"))
        .env_remove("WAYLAND_DISPLAY");
    for (name, value) in environment {
        command.env(name, value);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(
            std::fs::File::create(&stderr).expect("create the daemon log"),
        ))
        .spawn()
        .expect("start the daemon")
}

/// One daemon process with its own data directory, socket directory and
/// configuration.
pub(crate) struct DaemonProcess {
    directory: tempfile::TempDir,
    child: Child,
    /// The daemon's piped stdout, where the one readiness line lands. Held
    /// for the process's life so the daemon's write never meets a closed
    /// pipe; `wait_until_ready` is the only reader.
    stdout: Option<ChildStdout>,
}

impl DaemonProcess {
    /// Starts `dbflux-server daemon --dev-bind` for `agents` (`uid`, client id),
    /// with `seed` run against its fresh `dbflux.db` first, and returns only
    /// once the agent socket is bound and the log shows a clean start: a
    /// caller connects immediately after this returns.
    pub(crate) fn start(agents: &[(u32, &str)], seed: impl FnOnce(&StorageRuntime)) -> Self {
        Self::start_serving(agents, seed, &[], "")
    }

    /// Starts the daemon with extra environment variables and extra
    /// configuration lines, for the tests that change where the daemon reads its
    /// secrets from (the store's path, the unit's credentials directory).
    ///
    /// The process is *not* expected to come up: a startup refusal is one of the
    /// outcomes these tests observe, so the happy-path assertion that the daemon
    /// started cleanly lives in `start` only.
    pub(crate) fn start_configured(
        agents: &[(u32, &str)],
        seed: impl FnOnce(&StorageRuntime),
        environment: &[(String, String)],
        extra_config: &str,
    ) -> Self {
        Self::start_with(
            agents,
            other_uid(current_uid()),
            seed,
            environment,
            extra_config,
        )
    }

    /// Starts the daemon naming `operator_uid` as the operator, which the
    /// operator socket's tests need: in a development run the caller is both
    /// the daemon and the operator, and the agents are other uids.
    pub(crate) fn start_with(
        agents: &[(u32, &str)],
        operator_uid: u32,
        seed: impl FnOnce(&StorageRuntime),
        environment: &[(String, String)],
        extra_config: &str,
    ) -> Self {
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

        let operator_uid_value = operator_uid;
        let config = directory.path().join("daemon.toml");
        // Top-level keys (the store path) must precede the first table header,
        // or TOML would read them as keys of that table.
        let mut body = format!(
            "operator_uid = {operator_uid_value}\n{extra_config}\n[limits]\nmax_connections_per_uid = 4\n\
             idle_timeout_seconds = 60\n\n"
        );
        for (uid, client_id) in agents {
            body.push_str(&format!(
                "[[agents]]\nuid = {uid}\nclient_id = \"{client_id}\"\n"
            ));
        }
        std::fs::write(&config, body).expect("write the daemon configuration");

        let mut child = spawn_daemon(directory.path(), environment);
        let stdout = child.stdout.take();

        Self {
            directory,
            child,
            stdout,
        }
    }

    /// Stops the daemon and starts it again on the same data, sockets and
    /// configuration, and returns once it is ready.
    pub(crate) fn restart(&mut self) {
        self.send_sigterm();
        self.wait_for_exit();
        self.child = spawn_daemon(self.directory.path(), &[]);
        self.stdout = self.child.stdout.take();
        self.wait_until_ready();
    }

    /// Starts the daemon expecting it to serve, and asserts it came up
    /// cleanly: the daemon's own readiness line — which it writes only once
    /// every startup validation has passed — must arrive, and a child that
    /// exits before it is an early, named failure.
    pub(crate) fn start_serving(
        agents: &[(u32, &str)],
        seed: impl FnOnce(&StorageRuntime),
        environment: &[(String, String)],
        extra_config: &str,
    ) -> Self {
        let mut process = Self::start_configured(agents, seed, environment, extra_config);
        process.wait_until_ready();

        let log = std::fs::read_to_string(process.stderr_log_path()).unwrap_or_default();
        assert!(
            log.is_empty() || !log.contains("dbflux-server:"),
            "the daemon must start without an error: {log}"
        );

        process
    }

    /// Waits for the daemon's readiness line on stdout, failing early with
    /// the log when the child exits first. The sockets bind before the
    /// startup validations run, so their existence alone cannot say the
    /// daemon will serve.
    pub(crate) fn wait_until_ready(&mut self) {
        let stdout = self.stdout.take().expect("the daemon's stdout was piped");
        let (ready_sender, ready_seen) = std::sync::mpsc::channel::<String>();
        let mut reader = BufReader::new(stdout);
        let _reading = std::thread::spawn(move || {
            // One line is all the daemon writes; EOF after it ends the read.
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => {}
                Ok(_) => {
                    let _sent = ready_sender.send(line);
                }
            }
        });

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Ok(line) = ready_seen.recv_timeout(Duration::from_millis(20)) {
                assert!(
                    line.contains("dbflux-server: serving"),
                    "the daemon's first stdout line is its readiness line: {line}"
                );
                // The reader thread ends at the daemon's EOF; its handle is
                // left to finish on its own.
                return;
            }
            if Instant::now() >= deadline {
                let log = self.stderr_log();
                panic!("the daemon did not become ready within 15s: {log}");
            }
            if let Some(status) = self.child.try_wait().expect("poll the daemon") {
                let log = self.stderr_log();
                panic!("the daemon exited before it was ready ({status}): {log}");
            }
        }
    }

    pub(crate) fn socket_path(&self) -> PathBuf {
        self.directory.path().join("sockets").join("agent.sock")
    }

    /// The operator socket's path in the same development directory.
    pub(crate) fn operator_socket_path(&self) -> PathBuf {
        self.directory.path().join("sockets").join("operator.sock")
    }

    /// Waits until the operator socket is bound with its final mode: the
    /// path appears before the permissions the listener applies to it, so
    /// existence alone can observe a socket that is not yet the socket the
    /// daemon serves.
    pub(crate) fn wait_for_operator_socket(&self) {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if operator_socket_has_final_mode(&self.operator_socket_path()) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let log = self.stderr_log();
        panic!(
            "the daemon did not bind {} within 15s: {log}",
            self.operator_socket_path().display()
        );
    }

    pub(crate) fn database_path(&self) -> PathBuf {
        daemon_database_path(&self.directory.path().join("data"))
    }

    pub(crate) fn wait_for_socket(&self) {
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

    pub(crate) fn stderr_log(&self) -> String {
        std::fs::read_to_string(self.stderr_log_path()).unwrap_or_default()
    }

    /// The path of the daemon's redirected stderr, for callers that need the
    /// file itself.
    pub(crate) fn stderr_log_path(&self) -> PathBuf {
        self.directory.path().join("daemon.stderr")
    }

    /// Every audit row in the daemon's own database.
    pub(crate) fn audit_events(&self) -> Vec<AuditEventDto> {
        let path = self.database_path();
        let audit = dbflux_audit::AuditService::new_sqlite(&path).expect("open the daemon audit");
        audit
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("read the daemon audit log")
    }

    /// The refusal rows the daemon has written so far, once it has written
    /// `expected` of them.
    ///
    /// A refused peer is dropped before the audit row is written, so the client
    /// can see the close first; the row lands a moment later in the daemon's own
    /// database.
    pub(crate) fn wait_for_refusals(&self, expected: usize) -> Vec<AuditEventDto> {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let refusals: Vec<AuditEventDto> = self
                .audit_events()
                .into_iter()
                .filter(|event| event.error_code.as_deref() == Some("peer_not_authorized"))
                .filter(|event| !is_suppressed_aggregate(event))
                .collect();
            if refusals.len() >= expected || Instant::now() >= deadline {
                return refusals;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The aggregated rows that report refusals the audit allowance suppressed.
    pub(crate) fn suppressed_refusal_aggregates(&self) -> Vec<AuditEventDto> {
        self.audit_events()
            .into_iter()
            .filter(is_suppressed_aggregate)
            .collect()
    }

    /// Connects to the agent socket, which a refused peer is closed on before any
    /// frame is read. The daemon judges the per-uid cap only once a peer has sent
    /// its first byte, so the helper sends one: a silent peer is closed for
    /// silence instead, which is logged but not audited.
    pub(crate) fn refuse_once(&self) {
        let mut stream = std::os::unix::net::UnixStream::connect(self.socket_path())
            .expect("connect to the agent socket");
        // A peer refused at accept (the cap, an unauthorized uid) can already be
        // closed by the time its first byte is written; that is the refusal.
        match stream.write_all(b" ") {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                ) => {}
            Err(error) => {
                panic!("send the first byte that makes the daemon judge the cap: {error}")
            }
        }
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("a refused peer is closed instead of left hanging");

        let mut buffer = [0u8; 64];
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => {}
            Ok(read) => {
                panic!("a refused peer must be closed without an answer, read {read} bytes")
            }
        }
    }

    /// A peer that holds one of its uid's connection slots and then stays
    /// silent for as long as it is alive: the daemon cannot close it before its
    /// idle timeout, so only a stop ends it.
    ///
    /// The slot is taken when the daemon reads the first byte, which happens
    /// asynchronously. The helper therefore completes an MCP `initialize` and
    /// returns only once the reply proves the slot is held.
    pub(crate) fn idle_connection(&self) -> std::os::unix::net::UnixStream {
        const INITIALIZE_REQUEST: &str = concat!(
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","#,
            r#""capabilities":{},"clientInfo":{"name":"idle-connection","version":"0"}}}"#,
            "\n"
        );

        let mut stream = std::os::unix::net::UnixStream::connect(self.socket_path())
            .expect("an agent that connects and then stays silent");
        stream
            .write_all(INITIALIZE_REQUEST.as_bytes())
            .expect("send the initialize that takes the connection slot");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("bound the wait for the initialize reply");

        let mut reply = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            match stream.read(&mut byte) {
                Ok(1) if byte[0] == b'\n' => break,
                Ok(1) => reply.push(byte[0]),
                Ok(_) => panic!("the daemon closed an idle peer's connection before answering"),
                Err(error) => panic!("the daemon did not answer the initialize in time: {error}"),
            }
        }
        assert!(
            String::from_utf8_lossy(&reply).contains("\"result\""),
            "the initialize was answered: {}",
            String::from_utf8_lossy(&reply)
        );
        stream
            .set_read_timeout(None)
            .expect("an idle peer waits without a read timeout");
        stream
    }

    /// The process id, for the signals a test sends and the checks that follow.
    pub(crate) fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Sends one signal to the daemon this test started.
    pub(crate) fn send_signal(&self, signal: libc::c_int) {
        #[expect(
            unsafe_code,
            reason = "libc FFI: `kill` takes the pid this process started and a signal number, \
                      and its result is checked"
        )]
        let status = unsafe { libc::kill(self.pid() as libc::pid_t, signal) };
        assert_eq!(
            status,
            0,
            "sending signal {signal} to the daemon failed: {}",
            std::io::Error::last_os_error()
        );
    }

    /// Sends SIGTERM, the signal a systemd unit stops the daemon with.
    pub(crate) fn send_sigterm(&self) {
        self.send_signal(libc::SIGTERM);
    }

    /// Sends SIGINT, what an operator's terminal sends.
    pub(crate) fn send_sigint(&self) {
        self.send_signal(libc::SIGINT);
    }

    /// Whether the daemon process still exists. A signalled process that was
    /// reaped by [`Self::wait_for_exit`] is gone.
    pub(crate) fn is_running(&self) -> bool {
        #[expect(
            unsafe_code,
            reason = "libc FFI: `kill` with signal 0 only checks whether the pid exists"
        )]
        let status = unsafe { libc::kill(self.pid() as libc::pid_t, 0) };
        status == 0
    }

    /// Waits for the daemon to exit on its own and returns its status.
    pub(crate) fn wait_for_exit(&mut self) -> ExitStatus {
        self.wait_for_exit_within(Duration::from_secs(30))
    }

    /// Waits for the daemon to exit within `bound` and returns its status.
    pub(crate) fn wait_for_exit_within(&mut self, bound: Duration) -> ExitStatus {
        let deadline = Instant::now() + bound;
        loop {
            match self.child.try_wait().expect("poll the daemon") {
                Some(status) => return status,
                None if Instant::now() >= deadline => {
                    let log = self.stderr_log();
                    panic!("the daemon did not exit within {bound:?}: {log}");
                }
                None => std::thread::sleep(Duration::from_millis(20)),
            }
        }
    }

    pub(crate) async fn connect(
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

fn is_suppressed_aggregate(event: &AuditEventDto) -> bool {
    event.summary.as_deref().is_some_and(|summary| {
        summary.contains("Suppressed") && summary.contains("refusals from uid")
    })
}

/// Whether the operator socket carries its final 0660 mode, group-writable
/// and nothing more, the state the listener leaves it in.
fn operator_socket_has_final_mode(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o777 == 0o660
}

pub(crate) fn current_uid() -> u32 {
    dbflux_ipc::daemon_socket::current_uid()
}

pub(crate) fn other_uid(uid: u32) -> u32 {
    if uid == u32::MAX { uid - 1 } else { uid + 1 }
}

/// The database the daemon opens under an isolated `XDG_DATA_HOME`.
pub(crate) fn daemon_database_path(data_home: &Path) -> PathBuf {
    data_home
        .join("dbflux")
        .join(dbflux_core::ReleaseChannel::current().db_file_name())
}

pub(crate) fn client_info(name: &str) -> ClientInfo {
    let mut info = ClientInfo::default();
    info.client_info.name = name.to_string();
    info
}

pub(crate) fn seed_trusted_client(runtime: &StorageRuntime) {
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

/// The trusted clients the daemon's own database knows, as the daemon reads them.
pub(crate) fn trusted_clients(runtime: &StorageRuntime) -> Vec<String> {
    runtime
        .governance_settings()
        .get_trusted_clients()
        .expect("read the trusted clients")
        .into_iter()
        .map(|client| client.client_id)
        .collect()
}

/// The forwarder binary, from the same target directory as the daemon's.
///
/// Cargo sets `CARGO_BIN_EXE_<name>` only for the binaries of the package a test
/// belongs to, so the forwarder is looked up beside the daemon's binary. Both are
/// built by `cargo nextest run -p dbflux_agent -p dbflux_server` and by any
/// workspace-wide run.
///
/// A run of this package alone does not build the forwarder, so a test that needs
/// it skips with the reason instead of failing on what the target directory
/// happens to hold. Any workspace-wide run builds both, which is where CI
/// exercises this path.
pub(crate) fn forwarder_binary() -> Option<PathBuf> {
    let daemon = PathBuf::from(env!("CARGO_BIN_EXE_dbflux-server"));
    let forwarder = daemon.with_file_name("dbflux-agent");
    if forwarder.exists() {
        return Some(forwarder);
    }
    // A single-package run does not build the forwarder; CI always builds the
    // workspace, so a missing binary there means the coverage would silently
    // disappear and the run must fail instead.
    let reason = format!(
        "the forwarder binary is missing at {}; build both packages \
         (cargo build -p dbflux_agent -p dbflux_server)",
        forwarder.display()
    );
    assert!(std::env::var_os("CI").is_none(), "{reason}");
    eprintln!("skipped: {reason}");
    None
}
