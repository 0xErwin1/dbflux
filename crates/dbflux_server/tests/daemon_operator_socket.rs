#![cfg(unix)]
//! The operator channel as the desktop's bridge runs it (T6, C2', C4, C5,
//! C9', C11).
//!
//! These tests start the real binary, with its own `dbflux.db`, its own agent
//! and operator sockets, and speak the channel's actual protocol over the
//! socket: JSON lines, a hello, a sequence. What they observe is what an
//! operator can check afterwards — the responses on the wire, the rows in the
//! daemon's own audit table, the store file, and the daemon's database.

// The protocol client and the fixture helpers abort when a socket, a store
// or a seeded profile cannot be prepared: the test cannot run, and aborting
// is the intended signal.
#![expect(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "the client and fixture helpers abort when the socket, the store or \
              the database cannot be prepared, and a helper that cannot read a \
              frame has nothing better to do than fail the test"
)]

mod support;

#[cfg(all(
    feature = "mssql",
    feature = "influxdb",
    feature = "cloudwatch",
    feature = "s3",
    feature = "aws_secrets"
))]
#[path = "daemon_operator_socket/drivers.rs"]
mod drivers;

use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use dbflux_approval::PendingExecutionStore;
use dbflux_audit::AuditEventDto;
use dbflux_storage::StorageRuntime;
use dbflux_storage::repositories::connection_driver_configs::ConnectionDriverConfigDto;
use dbflux_storage::repositories::connection_profile_value_refs::ConnectionProfileValueRefDto;
use dbflux_storage::repositories::connection_profiles::ConnectionProfileDto;
use secrecy::ExposeSecret;
use serde_json::{Value, json};
use support::{DaemonProcess, current_uid, other_uid};

/// The passphrase the operator unlocks the store with.
const PASSPHRASE: &[u8] = b"the operator passphrase";

/// A secret value planted where a leak would be visible: if any frame ever
/// carries it, the assertion on the raw line catches it.
const PLANTED_SECRET: &str = "do-not-leak-this-secret-value";

// ---------------------------------------------------------------------------
// The protocol client the tests speak with
// ---------------------------------------------------------------------------

struct OperatorClient {
    stream: std::os::unix::net::UnixStream,
    next_id: u64,
    next_sequence: u64,
    /// The session nonce the hello issued; every numbered frame carries it.
    session_nonce: String,
}

impl OperatorClient {
    /// Connects and completes the hello, returning the hello's answer. The
    /// hello declares no capability: the client of a build that predates them.
    fn connect(path: &Path) -> (Self, Value) {
        Self::connect_declaring(path, &[])
    }

    /// [`Self::connect`] with a hello that declares `capabilities`.
    fn connect_declaring(path: &Path, capabilities: &[&str]) -> (Self, Value) {
        let mut client = Self {
            stream: std::os::unix::net::UnixStream::connect(path)
                .expect("connect to the operator socket"),
            next_id: 1,
            next_sequence: 1,
            session_nonce: String::new(),
        };
        client
            .stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("set the read timeout");
        client
            .stream
            .set_write_timeout(Some(Duration::from_secs(30)))
            .expect("set the write timeout");
        let hello = client.hello(capabilities);
        client.session_nonce = hello
            .get("session_nonce")
            .and_then(Value::as_str)
            .expect("the hello answers a session nonce")
            .to_string();
        (client, hello)
    }

    fn send_raw(&mut self, line: &str) {
        self.stream
            .write_all(line.as_bytes())
            .expect("write the frame");
        self.stream.write_all(b"\n").expect("finish the frame");
    }

    /// Reads one line, or `None` when the daemon closed the connection.
    fn read_line(&mut self) -> Option<String> {
        let mut line = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            match self.stream.read(&mut byte) {
                Ok(0) => {
                    return if line.is_empty() {
                        None
                    } else {
                        Some(String::from_utf8_lossy(&line).into_owned())
                    };
                }
                Ok(_) => {
                    if byte[0] == b'\n' {
                        return Some(String::from_utf8_lossy(&line).into_owned());
                    }
                    line.push(byte[0]);
                }
                Err(error) => panic!("reading a response failed: {error}"),
            }
        }
    }

    fn hello(&mut self, capabilities: &[&str]) -> Value {
        self.send_raw(
            &json!({
                "id": 0,
                "op": "hello",
                "protocol_version": 2,
                "client_name": "the test bridge",
                "capabilities": capabilities,
            })
            .to_string(),
        );
        let raw = self.read_line().expect("the hello is answered");
        let value: Value = serde_json::from_str(&raw).expect("the answer is one JSON object");
        assert_eq!(value.get("type"), Some(&json!("hello")), "{raw}");
        value
    }

    /// Sends one numbered request and returns `(the parsed answer, the raw
    /// line)`.
    fn request(&mut self, op: Value) -> (Value, String) {
        let id = self.next_id;
        self.next_id += 1;
        self.frame(op, id, self.next_sequence);
        self.next_sequence += 1;
        self.read_answer(id)
    }

    /// Sends one frame with explicit id and sequence, for the protocol tests.
    fn frame(&mut self, mut op: Value, id: u64, sequence: u64) {
        let object = op
            .as_object_mut()
            .expect("an operator request is a JSON object");
        object.insert("id".to_string(), json!(id));
        object.insert("sequence".to_string(), json!(sequence));
        object.insert("session_nonce".to_string(), json!(self.session_nonce));
        self.send_raw(&op.to_string());
    }

    fn read_answer(&mut self, id: u64) -> (Value, String) {
        let raw = self.read_line().expect("the request is answered");
        let value: Value = serde_json::from_str(&raw).expect("the answer is one JSON object");
        assert_eq!(
            value.get("id"),
            Some(&json!(id)),
            "the answer carries the id: {raw}"
        );
        (value, raw)
    }

    /// Opens a session and returns its id.
    fn open_session(&mut self, profile_id: &str) -> String {
        let (answer, raw) = self.request(json!({
            "op": "open_session",
            "profile_id": profile_id,
        }));
        assert_eq!(answer.get("type"), Some(&json!("session_opened")), "{raw}");
        answer
            .get("session_id")
            .and_then(Value::as_str)
            .expect("the session id")
            .to_string()
    }

    /// Executes a statement and returns `(the answer, the raw line)`.
    fn execute(&mut self, session_id: &str, sql: &str) -> (Value, String) {
        self.request(json!({
            "op": "execute_statement",
            "session_id": session_id,
            "request": {
                "sql": sql,
                "params": [],
                "limit": 100,
                "offset": null,
                "statement_timeout_ms": null,
                "database": null,
                "execution_context": null,
            },
        }))
    }
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// The agents an operator test maps: a uid that is neither the daemon's nor
/// the operator's, so the configuration's separation checks pass while every
/// operator test connects as the calling user.
fn unmapped_agents() -> Vec<(u32, &'static str)> {
    vec![(
        other_uid(current_uid()),
        "an-agent-that-is-not-the-operator",
    )]
}

/// Starts the daemon serving the operator socket to the calling user.
fn start_operator(seed: impl FnOnce(&StorageRuntime), extra_config: &str) -> DaemonProcess {
    let mut process =
        DaemonProcess::start_with(&unmapped_agents(), current_uid(), seed, &[], extra_config);
    // The readiness line comes after every startup validation; the operator
    // socket's wait also confirms its final mode.
    process.wait_until_ready();
    process.wait_for_operator_socket();
    let log = std::fs::read_to_string(process.stderr_log_path()).unwrap_or_default();
    assert!(
        log.is_empty() || !log.contains("dbflux-server:"),
        "the daemon must start without an error: {log}"
    );
    process
}

/// Connects once the daemon has a free slot for the uid, and returns how many
/// attempts that took. A peer at the cap is dropped before its hello is
/// answered, so an unanswered hello means "no slot yet".
fn connect_once_a_slot_is_free(path: &Path) -> usize {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut attempts = 0;
    loop {
        attempts += 1;
        if let Ok(mut stream) = std::os::unix::net::UnixStream::connect(path) {
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("set the read timeout");
            let hello = concat!(
                r#"{"id":0,"op":"hello","protocol_version":2,"#,
                r#""client_name":"the slot probe","capabilities":[]}"#,
                "\n"
            );
            let mut answer = Vec::new();
            let answered = stream.write_all(hello.as_bytes()).is_ok()
                && std::io::BufRead::read_until(
                    &mut std::io::BufReader::new(&mut stream),
                    b'\n',
                    &mut answer,
                )
                .is_ok_and(|read| read > 0);
            if answered {
                return attempts;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no connection slot freed within 10 s"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A PostgreSQL profile that points at `host:port`, which the caller picks:
/// 127.0.0.1:1 is the nothing-listens default, and a silent local listener
/// is how a test holds statements in flight.
///
/// The uuid is the caller's so a store entry can be bound to the same profile
/// before the daemon ever starts.
fn seed_postgres_profile_at(
    runtime: &StorageRuntime,
    profile_uuid: uuid::Uuid,
    name: &str,
    address: (&str, u16),
    rules: ProfileRules,
    secret_entry: Option<&str>,
) -> String {
    let (host, port) = address;
    let ProfileRules {
        read_only,
        environment,
        environment_rule_override,
    } = rules;
    let id = profile_uuid.to_string();
    let mut profile_record = ConnectionProfileDto::new(profile_uuid, name.to_string());
    profile_record.driver_id = Some("postgres".to_string());
    profile_record.read_only = read_only;
    profile_record.environment = environment.map(str::to_string);
    profile_record.environment_rule_override = environment_rule_override.map(str::to_string);
    let profile_repository = runtime.connection_profiles();
    profile_repository
        .upsert(&profile_record)
        .expect("insert the profile");

    let mut config = ConnectionDriverConfigDto::new(id.clone(), "Postgres".to_string());
    config.host = Some(host.to_string());
    config.port = Some(port as i32);
    config.user = Some("nobody".to_string());
    config.database_name = Some("none".to_string());
    // The daemon serves only verified TLS (C1'), so a profile that is meant
    // to reach the dial — a refused port, a silent listener — carries the one
    // mode the strict gate lets through.
    config.ssl_mode = "verify-full".to_string();
    profile_repository
        .driver_configs()
        .upsert(&config)
        .expect("insert the driver config");

    if let Some(entry_name) = secret_entry {
        profile_repository
            .value_refs()
            .upsert(&ConnectionProfileValueRefDto {
                id: uuid::Uuid::new_v4().to_string(),
                profile_id: id.clone(),
                ref_key: "password".to_string(),
                ref_kind: "secret".to_string(),
                ref_value: String::new(),
                ref_provider: Some("store".to_string()),
                ref_json_key: None,
                literal_value: None,
                env_key: None,
                secret_locator: Some(format!("{id}/{entry_name}")),
                param_name: None,
                auth_field: None,
            })
            .expect("insert the store ref");
    }

    id
}

/// A PostgreSQL profile that points at 127.0.0.1:1, where nothing listens:
/// once its password resolves, the connection fails at the TCP attempt, which
/// is the observable difference between a locked store and an unlocked one.
fn seed_profile(
    runtime: &StorageRuntime,
    profile_uuid: uuid::Uuid,
    name: &str,
    read_only: bool,
    environment: Option<&'static str>,
    environment_rule_override: Option<&'static str>,
    secret_entry: Option<&str>,
) -> String {
    seed_postgres_profile_at(
        runtime,
        profile_uuid,
        name,
        ("127.0.0.1", 1),
        ProfileRules {
            read_only,
            environment,
            environment_rule_override,
        },
        secret_entry,
    )
}

/// The rules a seeded profile carries.
struct ProfileRules {
    read_only: bool,
    environment: Option<&'static str>,
    environment_rule_override: Option<&'static str>,
}

/// A PostgreSQL profile whose connection reaches through an inline SSH tunnel
/// that authenticates with a password: the tunnel's password must come from
/// the store's `ssh_secret` entry, so a locked store must surface before the
/// dial.
fn seed_password_tunnel_profile(
    runtime: &StorageRuntime,
    profile_uuid: uuid::Uuid,
    name: &str,
) -> String {
    let id = profile_uuid.to_string();
    let mut profile_record = ConnectionProfileDto::new(profile_uuid, name.to_string());
    profile_record.driver_id = Some("postgres".to_string());
    let profile_repository = runtime.connection_profiles();
    profile_repository
        .upsert(&profile_record)
        .expect("insert the profile");

    let mut config = ConnectionDriverConfigDto::new(id.clone(), "Postgres".to_string());
    config.host = Some("127.0.0.1".to_string());
    config.port = Some(1);
    config.user = Some("nobody".to_string());
    config.database_name = Some("none".to_string());
    config.ssh_tunnel_host = Some("bastion.invalid".to_string());
    config.ssh_tunnel_port = Some(22);
    config.ssh_tunnel_user = Some("op".to_string());
    config.ssh_tunnel_auth_method = "password".to_string();
    profile_repository
        .driver_configs()
        .upsert(&config)
        .expect("insert the tunnelled driver config");

    id
}

/// Initializes an empty store with weak test KDF parameters, returning its
/// path.
fn empty_store_file(directory: &Path) -> PathBuf {
    let path = directory.join("store.db");
    dbflux_server::store::Store::init(
        &path,
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
        &dbflux_server::store::Argon2Params::new(8, 1, 1),
    )
    .expect("initialize the store");
    path
}

/// Seeds one pending execution an agent requested, returning its id.
fn seed_pending(runtime: &StorageRuntime, tool_id: &str) -> String {
    let store = runtime
        .pending_executions()
        .expect("open the pending store");
    let plan = dbflux_approval::ExecutionPlan {
        connection_id: "11111111-1111-1111-1111-111111111111".to_string(),
        actor_id: "an-agent".to_string(),
        tool_id: tool_id.to_string(),
        classification: dbflux_core::ExecutionClassification::Write,
        payload: json!({"query": format!("delete from t where tool = '{tool_id}'")}),
    };
    // No expiry: the row must stay decidable however long the daemon runs.
    // (The parameter is an absolute epoch-ms deadline, not a duration.)
    let pending = store
        .create_pending(&plan, None)
        .expect("seed the pending execution");
    pending.id.to_string()
}

/// Polls the daemon's audit until `expected` rows match `predicate`.
fn wait_for_audit(
    daemon: &DaemonProcess,
    expected: usize,
    predicate: impl Fn(&AuditEventDto) -> bool,
) -> Vec<AuditEventDto> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let found: Vec<AuditEventDto> = daemon
            .audit_events()
            .into_iter()
            .filter(|event| predicate(event))
            .collect();
        if found.len() >= expected || Instant::now() >= deadline {
            return found;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The desktop's profile as the copy sends it: a plain PostgreSQL connection
/// with a pre-connect hook, which the daemon must strip.
fn desktop_profile() -> dbflux_core::ConnectionProfile {
    use dbflux_core::{
        ConnectionHook, ConnectionHooks, DbConfig, HookExecutionMode, HookFailureMode, HookKind,
    };
    use std::collections::HashMap;

    let mut profile = dbflux_core::ConnectionProfile::new(
        "from the desktop",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "127.0.0.1".to_string(),
            port: 1,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.hooks = Some(ConnectionHooks {
        pre_connect: vec![ConnectionHook {
            enabled: true,
            kind: HookKind::Command {
                command: "echo".to_string(),
                args: vec!["never-run-on-the-server".to_string()],
            },
            cwd: None,
            env: HashMap::new(),
            inherit_env: true,
            env_denylist: Vec::new(),
            timeout_ms: None,
            execution_mode: HookExecutionMode::default(),
            ready_signal: None,
            on_failure: HookFailureMode::default(),
        }],
        ..ConnectionHooks::default()
    });
    profile
}

// ---------------------------------------------------------------------------
// The socket and the handshake
// ---------------------------------------------------------------------------

#[test]
fn a_dev_bound_daemon_binds_the_operator_socket_beside_the_agent_one() {
    let daemon = start_operator(|_| {}, "");

    let operator = daemon.operator_socket_path();
    assert!(operator.exists(), "the operator socket is bound");
    assert!(daemon.socket_path().exists(), "the agent socket stays");
    let mode = std::fs::metadata(&operator)
        .expect("read the operator socket's metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o660, "C10': the operator socket is 0660");
}

#[test]
fn an_operator_uid_that_is_an_agent_uid_refuses_the_daemon_start() {
    let uid = current_uid();
    let mut daemon =
        DaemonProcess::start_with(&[(uid, "agent-that-is-the-operator")], uid, |_| {}, &[], "");

    let status = daemon.wait_for_exit();
    assert!(!status.success(), "the uid collapse must refuse the start");
    let log = daemon.stderr_log();
    assert!(
        log.contains("operator uid"),
        "the refusal names the collapse: {log}"
    );
    assert!(
        !daemon.operator_socket_path().exists(),
        "a refused start binds no operator socket"
    );
}

#[test]
fn a_daemon_without_agents_serves_the_operator_and_refuses_every_agent() {
    let mut daemon = DaemonProcess::start_with(&[], current_uid(), |_| {}, &[], "");
    daemon.wait_until_ready();
    daemon.wait_for_operator_socket();

    let (_client, hello) = OperatorClient::connect(&daemon.operator_socket_path());
    assert_eq!(hello["type"], "hello", "{hello}");

    daemon.refuse_once();
    assert_eq!(daemon.wait_for_refusals(1).len(), 1);
}

#[test]
fn a_hello_negotiates_the_protocol_and_answers_a_nonce_and_capabilities() {
    let daemon = start_operator(|_| {}, "");
    let (_client, hello) = OperatorClient::connect(&daemon.operator_socket_path());

    assert_eq!(hello["protocol_version"], json!(2), "no downgrade");
    let nonce = hello["session_nonce"].as_str().expect("the nonce");
    assert_eq!(nonce.len(), 32, "sixteen bytes as hex: {nonce}");
    let capabilities = hello["capabilities"].as_array().expect("capabilities");
    for expected in ["sessions", "copy_profile", "approvals", "audit", "unlock"] {
        assert!(
            capabilities.iter().any(|capability| capability == expected),
            "the daemon advertises {expected}: {hello}"
        );
    }
}

#[test]
fn an_agent_session_turns_the_bound_operator_socket_into_an_mcp_stream() {
    let daemon = start_operator(support::seed_trusted_client, "");
    let (mut client, hello) = OperatorClient::connect_declaring(
        &daemon.operator_socket_path(),
        &["sessions", "agent_session"],
    );
    let capabilities = hello["capabilities"].as_array().expect("capabilities");
    assert!(
        capabilities.contains(&json!("agent_session")),
        "the daemon advertises agent_session: {hello}"
    );

    let (answer, raw) = client.request(json!({"op": "agent_session", "client": "test-agent"}));
    assert_eq!(answer["type"], "agent_session_started", "{raw}");
    assert_eq!(answer["client"], "test-agent", "{raw}");

    client.send_raw(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"socket-link","version":"0"}}}"#,
    );
    let raw = client.read_line().expect("initialize is answered");
    let initialized: Value = serde_json::from_str(&raw).expect("one JSON frame");
    assert!(initialized.get("result").is_some(), "{raw}");
    client.send_raw(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#);
    client.send_raw(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#);
    let raw = client.read_line().expect("tools/list is answered");
    let listed: Value = serde_json::from_str(&raw).expect("one JSON frame");
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(names.contains(&"list_connections"), "{names:?}");
    assert!(!names.contains(&"approve_execution"), "{names:?}");
    assert!(!names.contains(&"reject_execution"), "{names:?}");
    drop(client);

    let rows = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_agent_session")
    });
    assert_eq!(rows.len(), 1, "the switch is audited once");
    assert_eq!(rows[0].outcome.as_deref(), Some("success"), "{rows:?}");
    assert!(
        rows[0]
            .details_json
            .as_deref()
            .is_some_and(|details| details.contains("\"client\":\"test-agent\"")),
        "{rows:?}"
    );
}

#[test]
fn a_hello_with_an_unknown_version_is_refused_without_downgrading() {
    let daemon = start_operator(|_| {}, "");
    let mut client = OperatorClient {
        stream: std::os::unix::net::UnixStream::connect(daemon.operator_socket_path())
            .expect("connect"),
        next_id: 1,
        next_sequence: 1,
        session_nonce: String::new(),
    };

    client.send_raw(
        r#"{"id":0,"op":"hello","protocol_version":99,"client_name":"from the future","capabilities":[]}"#,
    );
    let (answer, raw) = client.read_answer(0);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "version_mismatch", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("refuses"),
        "the refusal says it does not downgrade: {raw}"
    );
    assert!(
        client.read_line().is_none(),
        "the connection closes after the refusal"
    );
}

#[test]
fn a_replayed_frame_is_refused_and_the_connection_closes() {
    let daemon = start_operator(|_| {}, "");
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    client.frame(json!({"op": "list_profiles"}), 1, 1);
    let (answer, raw) = client.read_answer(1);
    assert_eq!(answer["type"], "profiles", "{raw}");

    // The same sequence again is a replay (C11).
    client.frame(json!({"op": "list_profiles"}), 2, 1);
    let (answer, raw) = client.read_answer(2);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "protocol_violation", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("replayed"),
        "the refusal names the replay: {raw}"
    );
    assert!(
        client.read_line().is_none(),
        "a replayed frame closes the connection"
    );
}

#[test]
fn a_frame_replayed_from_another_connection_is_refused() {
    let daemon = start_operator(|_| {}, "");
    let (_first, first_hello) = OperatorClient::connect(&daemon.operator_socket_path());
    let replayed_nonce = first_hello["session_nonce"]
        .as_str()
        .expect("the nonce")
        .to_string();
    let (mut second, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // A request captured from the first connection, replayed on the second
    // where its sequence is valid again: only the session nonce can refuse
    // it (C11).
    second.send_raw(&format!(
        "{{\"id\":1,\"sequence\":1,\"session_nonce\":\"{replayed_nonce}\",\"op\":\"list_profiles\"}}"
    ));
    let (answer, raw) = second.read_answer(1);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "protocol_violation", "{raw}");
    assert!(
        second.read_line().is_none(),
        "a frame from another session closes the connection"
    );
}

#[test]
fn an_out_of_order_sequence_is_refused_and_the_connection_closes() {
    let daemon = start_operator(|_| {}, "");
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    client.frame(json!({"op": "list_profiles"}), 1, 1);
    let (answer, _) = client.read_answer(1);
    assert_eq!(answer["type"], "profiles");

    // Skipping a number is out of order (C11).
    client.frame(json!({"op": "list_profiles"}), 2, 3);
    let (answer, raw) = client.read_answer(2);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "protocol_violation", "{raw}");
    assert!(
        client.read_line().is_none(),
        "an out-of-order frame closes the connection"
    );
}

#[test]
fn an_oversized_frame_closes_the_connection_without_an_answer() {
    let daemon = start_operator(|_| {}, "");
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // One byte past the 16 MiB cap, never finishing the line: the frame cap
    // refuses it and the connection ends (C11). No newline follows: an
    // unread byte after the refusal would turn the close into a reset.
    let oversized = "a".repeat(16 * 1024 * 1024 + 1);
    match client.stream.write_all(oversized.as_bytes()) {
        Ok(()) => {}
        // The daemon may refuse the frame while the payload is still being
        // written; only a disconnect is an acceptable failure.
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
            ) => {}
        Err(error) => panic!("writing the oversized payload failed unexpectedly: {error}"),
    }

    match client.read_line() {
        None => {}
        Some(line) => panic!("no frame may answer an oversized one: {line}"),
    }
}

#[test]
fn an_unauthorized_uid_cannot_connect_and_the_refusal_is_audited_once() {
    // The configuration names another uid as the operator, so this test
    // process — the daemon's own user — is not admitted. The agents are a
    // third uid: the operator and an agent must never collapse into one.
    let daemon = {
        let process = DaemonProcess::start_with(
            &[(
                other_uid(other_uid(current_uid())),
                "an-agent-that-is-not-the-operator",
            )],
            other_uid(current_uid()),
            |_| {},
            &[],
            "",
        );
        process.wait_for_socket();
        process.wait_for_operator_socket();
        process
    };

    let stream =
        std::os::unix::net::UnixStream::connect(daemon.operator_socket_path()).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("the read timeout");
    let mut stream = stream;
    let mut buffer = [0u8; 64];
    match stream.read(&mut buffer) {
        Ok(0) => {}
        // A refused peer is closed, never left hanging: a timeout here means
        // the refusal was recorded but the peer was kept open.
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
            ) => {}
        Err(error) => panic!("a refused peer is closed, not left hanging: {error}"),
        Ok(read) => panic!("a refused peer is closed without an answer, read {read} bytes"),
    }

    let uid = current_uid();
    // A second refused connection is the marker: the accept loop handles
    // connections in order, so once its row exists the first connection's
    // refusal has been fully written, and a duplicate of it would show as a
    // third row.
    let second = std::os::unix::net::UnixStream::connect(daemon.operator_socket_path())
        .expect("connect again");
    second
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("the read timeout");
    let mut second = second;
    let _closed = second.read(&mut buffer);
    let refusals = wait_for_audit(&daemon, 2, |event| {
        event.error_code.as_deref() == Some("operator_peer_not_authorized")
    });
    assert_eq!(
        refusals.len(),
        2,
        "two refused connections are exactly two audit rows, never a duplicate"
    );
    assert_eq!(
        refusals[0].actor_id,
        format!("operator-uid-{uid}"),
        "the row names the kernel-attested uid: {}",
        daemon.stderr_log()
    );
}

// ---------------------------------------------------------------------------
// Listing profiles
// ---------------------------------------------------------------------------

#[test]
fn list_profiles_reports_the_profile_facts_and_never_a_secret_value() {
    let daemon = start_operator(
        |runtime| {
            seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "store-backed",
                false,
                None,
                None,
                Some("password"),
            );
            seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "read-only",
                true,
                None,
                None,
                None,
            );
            seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "production",
                false,
                Some("production"),
                Some("read_only"),
                None,
            );
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({"op": "list_profiles"}));

    assert_eq!(answer["type"], "profiles", "{raw}");
    let profiles = answer["profiles"].as_array().expect("the profiles");
    assert_eq!(profiles.len(), 3, "{raw}");
    for profile in profiles {
        assert!(profile["id"].is_string(), "{raw}");
        assert!(profile["name"].is_string(), "{raw}");
        assert!(profile["driver"].is_string(), "{raw}");
        assert!(profile["read_only"].is_boolean(), "{raw}");
        assert!(profile["secret_source"].is_string(), "{raw}");
    }
    let find = |name: &str| {
        profiles
            .iter()
            .find(|profile| profile["name"] == json!(name))
            .unwrap_or_else(|| panic!("profile '{name}' is listed: {raw}"))
    };
    assert_eq!(find("store-backed")["secret_source"], "store");
    assert_eq!(find("store-backed")["read_only"], json!(false));
    assert_eq!(find("read-only")["read_only"], json!(true));
    assert_eq!(find("read-only")["secret_source"], "none");
    assert_eq!(find("production")["environment"], json!("production"));

    // The assertion the whole operation exists for: the secret value never
    // appears on the wire, in any field of any profile.
    assert!(
        !raw.contains("password"),
        "no field is named after a secret it does not carry: {raw}"
    );
}

// ---------------------------------------------------------------------------
// Statements follow the profile's rules (S5)
// ---------------------------------------------------------------------------

#[test]
fn a_statement_follows_the_read_only_and_environment_rules_and_is_audited() {
    let mut profile_ids = Vec::new();
    let daemon = start_operator(
        |runtime| {
            profile_ids.push(seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "read-only",
                true,
                None,
                None,
                None,
            ));
            profile_ids.push(seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "env-guarded",
                false,
                None,
                Some("read_only"),
                None,
            ));
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let uid = current_uid();

    // A mutation on a read-only profile is refused before anything connects.
    let session = client.open_session(&profile_ids[0]);
    let (answer, raw) = client.execute(&session, "DELETE FROM users");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "read_only", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("read-only"),
        "the refusal names the rule: {raw}"
    );

    // A read on the same profile is not: read-only blocks mutations, not
    // queries, and this refusal is the connection's, not the rules'.
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "connect_failed", "{raw}");

    // A mutation the environment rules refuse is refused with its own code.
    let session = client.open_session(&profile_ids[1]);
    let (answer, raw) = client.execute(&session, "DELETE FROM users");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "environment_refused", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("environment"),
        "the refusal names the rule: {raw}"
    );

    // Every one of them is audited, naming the operator uid (C11).
    let statements = wait_for_audit(&daemon, 3, |event| {
        event.action.as_deref() == Some("operator_execute_statement")
    });
    assert_eq!(statements.len(), 3, "each executed statement is one row");
    for event in &statements {
        assert_eq!(
            event.actor_id,
            format!("operator-uid-{uid}"),
            "the row names the operator uid"
        );
        assert_eq!(event.outcome.as_deref(), Some("failure"));
    }
    let codes: Vec<&str> = statements
        .iter()
        .filter_map(|event| event.error_code.as_deref())
        .collect();
    assert!(codes.contains(&"read_only"), "{codes:?}");
    assert!(codes.contains(&"environment_refused"), "{codes:?}");
    assert!(codes.contains(&"connect_failed"), "{codes:?}");
}

// ---------------------------------------------------------------------------
// Statements honour what the headless gate honours (F1)
// ---------------------------------------------------------------------------

/// The profiles a rule test runs against, with the connections the silent
/// one has accepted.
struct RuleFixture {
    daemon: DaemonProcess,
    /// Points at a silent listener: a statement that is not refused shows up
    /// as a connection the listener accepted, and then hangs.
    silent_profile_id: String,
    /// Points at a port nothing listens on: a statement that is not refused
    /// fails at the TCP attempt, quickly.
    dead_profile_id: String,
    accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl RuleFixture {
    fn accepted(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::Relaxed)
    }
}

fn start_with_rule(environment_rule_override: Option<&'static str>) -> RuleFixture {
    let (port, accepted) = silent_tcp_listener();
    let mut silent_profile_id = String::new();
    let mut dead_profile_id = String::new();
    let rules = || ProfileRules {
        read_only: false,
        environment: None,
        environment_rule_override,
    };
    let daemon = start_operator(
        |runtime| {
            silent_profile_id = seed_postgres_profile_at(
                runtime,
                uuid::Uuid::new_v4(),
                "silent",
                ("127.0.0.1", port),
                rules(),
                None,
            );
            dead_profile_id = seed_postgres_profile_at(
                runtime,
                uuid::Uuid::new_v4(),
                "dead",
                ("127.0.0.1", 1),
                rules(),
                None,
            );
        },
        "",
    );
    RuleFixture {
        daemon,
        silent_profile_id,
        dead_profile_id,
        accepted,
    }
}

#[test]
fn an_environment_that_needs_a_typed_confirmation_or_approval_refuses_before_dialing() {
    for (rule, decision) in [
        ("typed_confirmation", "confirm_typed"),
        ("require_approval", "require_approval"),
    ] {
        let fixture = start_with_rule(Some(rule));
        let (mut client, _) = OperatorClient::connect(&fixture.daemon.operator_socket_path());
        let silent = client.open_session(&fixture.silent_profile_id);

        let (answer, raw) = client.execute(&silent, "UPDATE users SET active = false WHERE id = 1");
        assert_eq!(answer["type"], "error", "{rule}: {raw}");
        assert_eq!(answer["code"], "confirmation_required", "{rule}: {raw}");
        assert!(
            answer["message"]
                .as_str()
                .expect("the message")
                .contains("confirmation"),
            "{rule}: the refusal says a confirmation is missing: {raw}"
        );
        assert_eq!(
            fixture.accepted(),
            0,
            "{rule}: the refusal comes before any connection is dialed"
        );

        // A read is not gated by the environment rule: it goes on to dial.
        let dead = client.open_session(&fixture.dead_profile_id);
        let (answer, raw) = client.execute(&dead, "SELECT 1");
        assert_eq!(answer["code"], "connect_failed", "{rule}: {raw}");

        let refused = wait_for_audit(&fixture.daemon, 1, |event| {
            event.error_code.as_deref() == Some("confirmation_required")
        });
        assert_eq!(refused.len(), 1, "{rule}: the refusal is one audit row");
        assert!(
            refused[0]
                .summary
                .as_deref()
                .is_some_and(|summary| summary.contains(decision)),
            "{rule}: the row names the environment decision: {:?}",
            refused[0].summary
        );
    }
}

#[test]
fn a_dangerous_statement_is_refused_before_dialing_on_an_unguarded_profile() {
    let fixture = start_with_rule(None);
    let (mut client, _) = OperatorClient::connect(&fixture.daemon.operator_socket_path());
    let silent = client.open_session(&fixture.silent_profile_id);

    for sql in [
        "DELETE FROM users",
        "UPDATE users SET active = false",
        "TRUNCATE users",
    ] {
        let (answer, raw) = client.execute(&silent, sql);
        assert_eq!(answer["type"], "error", "{sql}: {raw}");
        assert_eq!(answer["code"], "confirmation_required", "{sql}: {raw}");
    }
    assert_eq!(
        fixture.accepted(),
        0,
        "no dangerous statement dialed the database"
    );

    // The same statement with its guard, and a plain read, are not dangerous:
    // they go on to dial.
    let dead = client.open_session(&fixture.dead_profile_id);
    for sql in ["DELETE FROM users WHERE id = 1", "SELECT 1"] {
        let (answer, raw) = client.execute(&dead, sql);
        assert_eq!(answer["code"], "connect_failed", "{sql}: {raw}");
    }
}

// ---------------------------------------------------------------------------
// Strict egress on every profile the daemon serves (C1', F3)
// ---------------------------------------------------------------------------

/// Starts a daemon with an unlocked, empty store, so a copy can be written.
fn start_with_unlocked_store(
    seed: impl FnOnce(&StorageRuntime),
    scratch: &Path,
) -> (DaemonProcess, OperatorClient) {
    let store_path = empty_store_file(scratch);
    let daemon = start_operator(
        seed,
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");
    (daemon, client)
}

/// Copies `profile` and returns the answer.
fn copy(client: &mut OperatorClient, profile: &dbflux_core::ConnectionProfile) -> (Value, String) {
    client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(profile).expect("serialize the profile"),
        "secrets": [],
        "bastion_host_key": null,
    }))
}

/// A plain PostgreSQL profile for the desktop to send, with `ssl_mode`.
fn desktop_postgres(ssl_mode: Option<&str>) -> dbflux_core::ConnectionProfile {
    let mut profile = desktop_profile();
    profile.hooks = None;
    if let dbflux_core::DbConfig::Postgres { ssl_mode: mode, .. } = &mut profile.config {
        *mode = ssl_mode.map(str::to_string);
    }
    profile
}

#[test]
fn a_copied_postgres_profile_without_an_ssl_mode_is_refused_by_the_strict_gate() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());

    let (answer, raw) = copy(&mut client, &desktop_postgres(None));
    assert_eq!(answer["type"], "profile_copied", "{raw}");
    let session = client.open_session(answer["profile_id"].as_str().expect("the new id"));

    // The profile never said how to verify the server: the driver's default
    // is `prefer`, which the strict gate refuses, naming it.
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["code"], "connect_failed", "{raw}");
    let message = answer["message"].as_str().expect("the message");
    assert!(message.contains("verify-full"), "{raw}");
    assert!(
        message.contains("'prefer'"),
        "the refusal names the mode: {raw}"
    );
    drop(daemon);
}

#[test]
fn a_copied_postgres_profile_that_verifies_the_server_reaches_the_dial() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());

    let (answer, raw) = copy(&mut client, &desktop_postgres(Some("verify-full")));
    assert_eq!(answer["type"], "profile_copied", "{raw}");
    let session = client.open_session(answer["profile_id"].as_str().expect("the new id"));

    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["code"], "connect_failed", "{raw}");
    let message = answer["message"].as_str().expect("the message");
    assert!(
        !message.contains("verify-full"),
        "verify-full passes the gate and fails at the dial instead: {raw}"
    );
    assert!(
        message.contains("Connection refused at 127.0.0.1:1"),
        "the attempt reached TCP, where nothing listens: {raw}"
    );
    drop(daemon);
}

/// A MongoDB profile: a driver the daemon has no strict TLS gate for.
fn desktop_mongodb() -> dbflux_core::ConnectionProfile {
    dbflux_core::ConnectionProfile::new("docs", dbflux_core::DbConfig::default_mongodb())
}

#[test]
fn a_copied_profile_of_a_driver_without_a_strict_gate_is_refused_naming_the_driver() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());

    let (answer, raw) = copy(&mut client, &desktop_mongodb());
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "driver_unavailable", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("'mongodb'"),
        "the refusal names the driver: {raw}"
    );

    let refused = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_copy_profile")
            && event.error_code.as_deref() == Some("driver_unavailable")
    });
    assert_eq!(refused.len(), 1, "the refused copy is audited");
}

#[test]
fn a_daemon_started_relaxed_admits_a_copied_mongodb_profile_and_a_strict_one_refuses_it() {
    for (mode, expected) in [("strict", "error"), ("relaxed", "profile_copied")] {
        let scratch = tempfile::tempdir().expect("the store's directory");
        let store_path = empty_store_file(scratch.path());
        let daemon = start_operator(
            |_| {},
            &format!(
                "store_path = \"{}\"\negress = \"{mode}\"\n",
                store_path.display()
            ),
        );
        let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
        let (answer, raw) = client.request(json!({
            "op": "unlock_store",
            "passphrase": String::from_utf8_lossy(PASSPHRASE),
        }));
        assert_eq!(answer["type"], "store_unlocked", "{raw}");

        let (answer, raw) = copy(&mut client, &desktop_mongodb());

        assert_eq!(answer["type"], expected, "{mode}: {raw}");
    }
}

// The exception key is the PostgreSQL driver's own constant.
#[cfg(feature = "postgres")]
#[test]
fn a_copied_profile_through_a_bastion_loopback_with_the_exception_flag_is_served() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());

    let mut profile = dbflux_core::ConnectionProfile::new(
        "docs",
        dbflux_core::DbConfig::MongoDB {
            use_uri: false,
            uri: None,
            host: "127.0.0.1".to_string(),
            port: 27017,
            user: None,
            database: None,
            auth_database: None,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: Some(dbflux_core::SshTunnelConfig {
                host: "bastion.example.com".to_string(),
                port: 22,
                user: "op".to_string(),
                auth_method: dbflux_core::SshAuthMethod::PrivateKey { key_path: None },
                ssh_config_host: None,
            }),
            ssh_tunnel_profile_id: None,
        },
    );

    // Without the explicit flag the shape alone is not enough.
    let (answer, raw) = copy(&mut client, &profile);
    assert_eq!(answer["code"], "driver_unavailable", "{raw}");

    profile.connection_settings = Some(dbflux_core::FormValues::from([(
        dbflux_driver_postgres::driver::TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    )]));
    let (answer, raw) = copy(&mut client, &profile);
    assert_eq!(answer["type"], "profile_copied", "{raw}");
    drop(daemon);
}

#[test]
fn a_loaded_profile_of_a_driver_without_a_strict_gate_refuses_its_session() {
    let mut profile_id = String::new();
    let daemon = start_operator(
        |runtime| {
            let uuid = uuid::Uuid::new_v4();
            profile_id = uuid.to_string();
            let mut record = ConnectionProfileDto::new(uuid, "cache".to_string());
            record.driver_id = Some("mongodb".to_string());
            let repository = runtime.connection_profiles();
            repository.upsert(&record).expect("insert the profile");
            let mut config =
                ConnectionDriverConfigDto::new(profile_id.clone(), "MongoDB".to_string());
            config.host = Some("docs.example.com".to_string());
            config.port = Some(27017);
            repository
                .driver_configs()
                .upsert(&config)
                .expect("insert the driver config");
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({
        "op": "open_session",
        "profile_id": profile_id,
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "driver_unavailable", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("'mongodb'"),
        "the refusal names the driver: {raw}"
    );
}

// ---------------------------------------------------------------------------
// Sessions and requests are bounded (C11, F10)
// ---------------------------------------------------------------------------

fn open_session_answer(client: &mut OperatorClient, profile_id: &str) -> (Value, String) {
    client.request(json!({"op": "open_session", "profile_id": profile_id}))
}

#[test]
fn a_connection_and_a_uid_cannot_hold_sessions_without_limit() {
    use dbflux_server::operator::{MAX_SESSIONS_PER_CONNECTION, MAX_SESSIONS_PER_UID};

    let mut profile_id = String::new();
    let daemon = start_operator(
        |runtime| {
            profile_id = seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "cursor",
                false,
                None,
                None,
                None,
            );
        },
        "",
    );

    // One connection holds its allowance, and the next open is refused.
    let (mut first, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let mut held = Vec::new();
    for _ in 0..MAX_SESSIONS_PER_CONNECTION {
        held.push(first.open_session(&profile_id));
    }
    let (answer, raw) = open_session_answer(&mut first, &profile_id);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "too_many_sessions", "{raw}");

    // Closing one frees one: the cap counts what is open, not what was opened.
    let (answer, raw) = first.request(json!({"op": "close_session", "session_id": held[0]}));
    assert_eq!(answer["type"], "session_closed", "{raw}");
    held[0] = first.open_session(&profile_id);

    // Another connection of the same uid takes the rest of the uid's
    // allowance, and then the uid is out of sessions on every connection.
    let (mut second, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let remaining = MAX_SESSIONS_PER_UID - MAX_SESSIONS_PER_CONNECTION;
    assert!(
        remaining <= MAX_SESSIONS_PER_CONNECTION,
        "the second connection can hold what is left of the uid's allowance"
    );
    for _ in 0..remaining {
        second.open_session(&profile_id);
    }
    let (mut third, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let (answer, raw) = open_session_answer(&mut third, &profile_id);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "too_many_sessions", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("uid"),
        "the refusal names the uid's cap: {raw}"
    );

    // A closed session frees the uid's allowance for any of its connections.
    let (answer, raw) = first.request(json!({"op": "close_session", "session_id": held[1]}));
    assert_eq!(answer["type"], "session_closed", "{raw}");
    third.open_session(&profile_id);
}

#[test]
fn a_uid_that_sends_requests_faster_than_the_rate_limit_is_answered_rate_limited() {
    use dbflux_server::operator::REQUEST_BURST;

    let daemon = start_operator(|_| {}, "");
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // Far more requests than the burst, pipelined: the daemon reads them
    // faster than the bucket refills.
    let total = u64::from(REQUEST_BURST) + 200;
    for number in 1..=total {
        client.frame(json!({"op": "list_profiles"}), number + 1, number);
    }
    let mut served = 0u64;
    let mut limited = 0u64;
    for number in 1..=total {
        let (answer, raw) = client.read_answer(number + 1);
        match answer["type"].as_str() {
            Some("profiles") => served += 1,
            Some("error") => {
                assert_eq!(answer["code"], "rate_limited", "{raw}");
                limited += 1;
            }
            other => panic!("unexpected answer {other:?}: {raw}"),
        }
    }
    assert!(
        served >= u64::from(REQUEST_BURST),
        "the burst is served: {served}"
    );
    assert!(
        limited >= 1,
        "requests past the burst are limited: {limited}"
    );

    // The refusal is a reply, not a disconnect: the connection still works
    // once the bucket has refilled a token. The frames above were numbered by
    // hand, so the client's counters continue after them.
    client.next_id = total + 2;
    client.next_sequence = total + 1;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (answer, raw) = client.request(json!({"op": "list_profiles"}));
        if answer["type"] == "profiles" {
            break;
        }
        assert_eq!(answer["code"], "rate_limited", "{raw}");
        assert!(Instant::now() < deadline, "the bucket refills");
    }
}

// ---------------------------------------------------------------------------
// Copying a profile (C5, C1, M7)
// ---------------------------------------------------------------------------

#[test]
fn a_copy_strips_hooks_and_binds_the_secret_to_the_new_id() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let daemon = start_operator(
        |_| {},
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // The store must be unlocked before a copy can write into it.
    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");

    let desktop = desktop_profile();
    let source_id = desktop.id.to_string();
    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(&desktop).expect("serialize the desktop profile"),
        "secrets": [
            {"field": "password", "value": PLANTED_SECRET},
        ],
        "bastion_host_key": null,
    }));
    assert_eq!(answer["type"], "profile_copied", "{raw}");
    let new_id = answer["profile_id"]
        .as_str()
        .expect("the new id")
        .to_string();
    assert_ne!(new_id, source_id, "the copy is a new profile");

    // The daemon's database carries the profile with a store ref and no
    // hooks (M7).
    let profile_repository =
        dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
            &daemon.database_path(),
        )
        .expect("open the daemon's profile repository");
    let value_references = profile_repository
        .value_refs()
        .get_for_profile(&new_id)
        .expect("read the new profile's refs");
    assert_eq!(
        value_references.len(),
        1,
        "exactly the password ref: {value_references:?}"
    );
    assert_eq!(value_references[0].ref_key, "password");
    assert_eq!(value_references[0].ref_provider.as_deref(), Some("store"));
    assert_eq!(
        value_references[0].secret_locator.as_deref(),
        Some(format!("{new_id}/password").as_str()),
        "the locator binds the secret to the new id"
    );
    let hooks = profile_repository
        .hooks()
        .get_for_profile(&new_id)
        .expect("read the new profile's hooks");
    assert!(
        hooks.is_empty(),
        "the desktop's hooks never migrate (M7): {hooks:?}"
    );

    // The secret lives in the store, bound to the new id and not the old one.
    let store = dbflux_server::store::Store::unlock(
        &store_path,
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the store as the operator does");
    assert_eq!(
        store
            .get(&new_id, "password")
            .expect("the secret is bound to the new id")
            .expose_secret(),
        PLANTED_SECRET
    );
    match store.get(&source_id, "password") {
        Err(dbflux_server::store::StoreError::NotFound { .. }) => {}
        other => panic!("the secret must not open under the old name: {other:?}"),
    }

    // And the live daemon lists the copy.
    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert!(
        answer["profiles"]
            .as_array()
            .expect("the profiles")
            .iter()
            .any(|profile| profile["id"] == json!(new_id)),
        "the daemon serves the copy: {raw}"
    );
}

#[test]
fn a_copy_refuses_a_forbidden_reference_naming_the_source() {
    let daemon = start_operator(|_| {}, "");
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    for (field, value_ref, named) in [
        (
            "password",
            dbflux_core::ValueRef::env("DB_PASSWORD"),
            "environment variable 'DB_PASSWORD'",
        ),
        (
            "password",
            dbflux_core::ValueRef::dotenv("/home/op/.env", "DB_PASSWORD"),
            "dotenv file '/home/op/.env'",
        ),
        (
            "password",
            dbflux_core::ValueRef::file("/home/op/secret", None),
            "file '/home/op/secret'",
        ),
    ] {
        let mut desktop = desktop_profile();
        desktop.value_refs.insert(field.to_string(), value_ref);

        let (answer, raw) = client.request(json!({
            "op": "copy_profile",
            "profile": serde_json::to_value(&desktop).expect("serialize"),
            "secrets": [],
            "bastion_host_key": null,
        }));
        assert_eq!(answer["type"], "error", "{raw}");
        assert_eq!(answer["code"], "forbidden_reference", "{raw}");
        let message = answer["message"].as_str().expect("the message");
        assert!(
            message.contains(field),
            "the refusal names the field: {raw}"
        );
        assert!(
            message.contains(named),
            "the refusal names the source: {raw}"
        );
    }

    // Nothing was copied.
    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert_eq!(
        answer["profiles"].as_array().expect("the profiles").len(),
        0,
        "a refused copy stores nothing: {raw}"
    );
}

#[test]
fn a_copy_with_a_locked_store_is_refused_without_touching_the_profile_database() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let daemon = start_operator(
        |_| {},
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_profile()).expect("serialize"),
        "secrets": [{"field": "password", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "secrets_locked", "{raw}");

    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert_eq!(
        answer["profiles"].as_array().expect("the profiles").len(),
        0,
        "a locked store refuses the copy before any profile is saved: {raw}"
    );
}

// ---------------------------------------------------------------------------
// Approvals reach the approval service and the audit names the operator
// ---------------------------------------------------------------------------

#[test]
fn approve_and_reject_reach_the_approval_service_and_land_in_audit() {
    let mut pending_ids = Vec::new();
    let daemon = start_operator(
        |runtime| {
            pending_ids.push(seed_pending(runtime, "delete_records"));
            pending_ids.push(seed_pending(runtime, "drop_table"));
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let uid = current_uid();

    let (answer, raw) = client.request(json!({
        "op": "approve_execution",
        "pending_id": pending_ids[0],
    }));
    assert_eq!(answer["type"], "execution_decided", "{raw}");
    assert_eq!(answer["status"], "approved", "{raw}");

    let (answer, raw) = client.request(json!({
        "op": "reject_execution",
        "pending_id": pending_ids[1],
        "reason": "not today",
    }));
    assert_eq!(answer["type"], "execution_decided", "{raw}");
    assert_eq!(answer["status"], "rejected", "{raw}");

    // The decisions reached the approval service the agents wait on.
    let store = dbflux_storage::StorageRuntime::for_path(daemon.database_path())
        .expect("open the daemon's storage")
        .pending_executions()
        .expect("open the pending store");
    let approved = store
        .get_execution(pending_ids[0].parse().expect("the uuid"))
        .expect("read the decision")
        .expect("the pending execution exists");
    assert!(
        matches!(approved.status, dbflux_approval::PendingStatus::Approved),
        "{:?}",
        approved.status
    );
    let rejected = store
        .get_execution(pending_ids[1].parse().expect("the uuid"))
        .expect("read the decision")
        .expect("the pending execution exists");
    assert!(
        matches!(rejected.status, dbflux_approval::PendingStatus::Rejected),
        "{:?}",
        rejected.status
    );

    // And the audit names the operator uid as the approver (C11).
    let decisions = wait_for_audit(&daemon, 2, |event| {
        matches!(
            event.action.as_deref(),
            Some("mcp_approve_execution") | Some("mcp_reject_execution")
        )
    });
    assert_eq!(decisions.len(), 2);
    for event in &decisions {
        assert_eq!(
            event.actor_id,
            format!("operator-uid-{uid}"),
            "the decision names the operator uid"
        );
    }
}

#[test]
fn list_pending_approvals_reports_what_agents_queued() {
    let mut pending_id = String::new();
    let daemon = start_operator(
        |runtime| {
            pending_id = seed_pending(runtime, "delete_records");
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({"op": "list_pending_approvals"}));
    assert_eq!(answer["type"], "pending_approvals", "{raw}");
    let pending = answer["pending"].as_array().expect("the pending list");
    assert_eq!(pending.len(), 1, "{raw}");
    assert_eq!(pending[0]["pending_id"], json!(pending_id), "{raw}");
    assert_eq!(pending[0]["actor_id"], "an-agent", "{raw}");
    assert_eq!(pending[0]["tool_id"], "delete_records", "{raw}");
    assert_eq!(pending[0]["status"], "pending", "{raw}");
}

#[test]
fn approving_an_unknown_pending_id_is_refused() {
    let daemon = start_operator(|_| {}, "");
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({
        "op": "approve_execution",
        "pending_id": "11111111-1111-1111-1111-111111111111",
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "pending_not_found", "{raw}");
}

// ---------------------------------------------------------------------------
// Reading the audit
// ---------------------------------------------------------------------------

#[test]
fn read_audit_returns_recent_events_newest_first() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let daemon = start_operator(
        |runtime| {
            seed_pending(runtime, "delete_records");
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // Make one audited thing happen: a refused unlock.
    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": "a wrong passphrase",
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "wrong_passphrase", "{raw}");

    let (answer, raw) = client.request(json!({"op": "read_audit", "limit": 10}));
    assert_eq!(answer["type"], "audit_events", "{raw}");
    let events = answer["events"].as_array().expect("the events");
    assert!(!events.is_empty(), "{raw}");
    let unlock = events
        .iter()
        .find(|event| event["action"] == "operator_store_unlock_refused")
        .unwrap_or_else(|| panic!("the refused unlock is in the audit: {raw}"));
    assert_eq!(
        unlock["actor_id"],
        json!(format!("operator-uid-{}", current_uid())),
        "{raw}"
    );
}

// ---------------------------------------------------------------------------
// Unlocking the store (C9')
// ---------------------------------------------------------------------------

#[test]
fn unlock_with_the_right_passphrase_unlocks_and_the_next_resolve_works() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let profile_uuid = uuid::Uuid::new_v4();
    let profile_id = profile_uuid.to_string();
    let store_path = store_file_with_entry(scratch.path(), &profile_id, "password", PLANTED_SECRET);
    let daemon = start_operator(
        |runtime| {
            seed_profile(
                runtime,
                profile_uuid,
                "store-backed",
                false,
                None,
                None,
                Some("password"),
            );
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    // The store exists and holds the profile's password, but no credential
    // unlocked it at startup: the daemon is locked.
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let session = client.open_session(&profile_id);

    // Locked: the statement fails at the store, before any connection.
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "secrets_locked", "{raw}");

    // Unlock with the right passphrase.
    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");

    // The next resolve works: the statement now fails at the TCP attempt to
    // 127.0.0.1:1, which is the observable difference (C9').
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "connect_failed", "{raw}");
    assert!(
        !answer["message"]
            .as_str()
            .expect("the message")
            .contains("secrets_locked"),
        "the store no longer refuses: {raw}"
    );

    let uid = current_uid();
    let unlocked = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_store_unlocked")
    });
    assert_eq!(unlocked.len(), 1);
    assert_eq!(unlocked[0].actor_id, format!("operator-uid-{uid}"));
}

#[test]
fn a_wrong_passphrase_is_refused_counted_and_audited() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let profile_uuid = uuid::Uuid::new_v4();
    let profile_id = profile_uuid.to_string();
    let store_path = store_file_with_entry(scratch.path(), &profile_id, "password", PLANTED_SECRET);
    let daemon = start_operator(
        |runtime| {
            seed_profile(
                runtime,
                profile_uuid,
                "store-backed",
                false,
                None,
                None,
                Some("password"),
            );
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    for expected in [1, 2] {
        let (answer, raw) = client.request(json!({
            "op": "unlock_store",
            "passphrase": "a wrong passphrase",
        }));
        assert_eq!(answer["type"], "error", "{raw}");
        assert_eq!(answer["code"], "wrong_passphrase", "{raw}");
        assert!(
            answer["message"]
                .as_str()
                .expect("the message")
                .contains(&format!("refusal {expected}")),
            "the refusal is counted: {raw}"
        );
    }

    // The store stays locked and the audit carries both refusals (C9', C11).
    let session = client.open_session(&profile_id);
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["code"], "secrets_locked", "{raw}");

    let uid = current_uid();
    let refusals = wait_for_audit(&daemon, 2, |event| {
        event.action.as_deref() == Some("operator_store_unlock_refused")
    });
    assert_eq!(refusals.len(), 2);
    for event in &refusals {
        assert_eq!(event.actor_id, format!("operator-uid-{uid}"));
    }
}

/// A daemon whose store holds one entry and starts locked, with a profile
/// that needs it.
fn start_with_locked_store(scratch: &Path) -> (DaemonProcess, String) {
    let profile_uuid = uuid::Uuid::new_v4();
    let profile_id = profile_uuid.to_string();
    let store_path = store_file_with_entry(scratch, &profile_id, "password", PLANTED_SECRET);
    let daemon = start_operator(
        |runtime| {
            seed_profile(
                runtime,
                profile_uuid,
                "store-backed",
                false,
                None,
                None,
                Some("password"),
            );
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    (daemon, profile_id)
}

fn unlock(client: &mut OperatorClient, passphrase: &str) -> (Value, String) {
    client.request(json!({"op": "unlock_store", "passphrase": passphrase}))
}

#[test]
fn repeated_wrong_passphrases_throttle_the_next_attempt_even_with_the_right_one() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, profile_id) = start_with_locked_store(scratch.path());
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    for _ in 0..dbflux_server::operator::UNLOCK_FREE_ATTEMPTS {
        let (answer, raw) = unlock(&mut client, "a wrong passphrase");
        assert_eq!(answer["code"], "wrong_passphrase", "{raw}");
    }

    // The next attempt is not even checked: backoff, not a verdict.
    let (answer, raw) = unlock(&mut client, &String::from_utf8_lossy(PASSPHRASE));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "unlock_throttled", "{raw}");

    // The store stays locked, and the throttled attempt is audited.
    let session = client.open_session(&profile_id);
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["code"], "secrets_locked", "{raw}");
    let throttled = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_store_unlock_throttled")
    });
    assert_eq!(throttled.len(), 1, "the throttled attempt is one audit row");
}

#[test]
fn an_unlock_on_an_unlocked_store_verifies_the_passphrase_and_is_audited() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, _) = start_with_locked_store(scratch.path());
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = unlock(&mut client, &String::from_utf8_lossy(PASSPHRASE));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");

    // Already unlocked: a wrong passphrase is still wrong.
    let (answer, raw) = unlock(&mut client, "not the passphrase");
    assert_eq!(answer["code"], "wrong_passphrase", "{raw}");
    let refused = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_store_unlock_refused")
    });
    assert_eq!(refused.len(), 1, "the refused check is audited");

    // And the right one is verified and audited as such.
    let (answer, raw) = unlock(&mut client, &String::from_utf8_lossy(PASSPHRASE));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");
    let verified = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_store_unlock_verified")
    });
    assert_eq!(verified.len(), 1, "the verification is audited");
}

/// Makes every audit row with `action` fail to be written, the way a full or
/// broken audit table would.
fn block_audit_rows(daemon: &DaemonProcess, action: &str) {
    dbflux_storage::test_support::execute_batch_at(
        &daemon.database_path(),
        &format!(
            "CREATE TRIGGER block_{action} BEFORE INSERT ON aud_audit_events \
             WHEN NEW.action = '{action}' \
             BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;"
        ),
    )
    .expect("block the audit rows");
}

fn unblock_audit_rows(daemon: &DaemonProcess, action: &str) {
    dbflux_storage::test_support::execute_batch_at(
        &daemon.database_path(),
        &format!("DROP TRIGGER block_{action};"),
    )
    .expect("unblock the audit rows");
}

#[test]
fn an_unlock_whose_audit_row_cannot_be_written_fails_and_leaves_the_store_locked() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, profile_id) = start_with_locked_store(scratch.path());
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    block_audit_rows(&daemon, "operator_store_unlocked");

    let (answer, raw) = unlock(&mut client, &String::from_utf8_lossy(PASSPHRASE));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "audit_unavailable", "{raw}");

    // Nothing was unlocked: the action did not stand without its row.
    let session = client.open_session(&profile_id);
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["code"], "secrets_locked", "{raw}");

    // Once the audit works again the same unlock goes through.
    unblock_audit_rows(&daemon, "operator_store_unlocked");
    let (answer, raw) = unlock(&mut client, &String::from_utf8_lossy(PASSPHRASE));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");
}

#[test]
fn a_copy_refused_for_a_locked_or_missing_store_is_audited_like_any_other_refusal() {
    // Locked: the store exists and nothing unlocked it.
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let daemon = start_operator(
        |_| {},
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let (answer, raw) = copy(&mut client, &desktop_postgres(Some("verify-full")));
    assert_eq!(answer["code"], "secrets_locked", "{raw}");
    let refused = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_copy_profile")
            && event.error_code.as_deref() == Some("secrets_locked")
    });
    assert_eq!(refused.len(), 1, "the locked refusal is one audit row");

    // Missing: there is no store file at all.
    let nowhere = tempfile::tempdir().expect("an empty directory for the missing store");
    let missing = start_operator(
        |_| {},
        &format!(
            "store_path = \"{}\"\n",
            nowhere.path().join("store.db").display()
        ),
    );
    let (mut client, _) = OperatorClient::connect(&missing.operator_socket_path());
    let (answer, raw) = copy(&mut client, &desktop_postgres(Some("verify-full")));
    assert_eq!(answer["code"], "store_not_initialized", "{raw}");
    let refused = wait_for_audit(&missing, 1, |event| {
        event.action.as_deref() == Some("operator_copy_profile")
            && event.error_code.as_deref() == Some("store_not_initialized")
    });
    assert_eq!(
        refused.len(),
        1,
        "the missing-store refusal is one audit row"
    );
}

#[test]
fn a_copy_whose_store_directory_cannot_sync_is_kept_audited_and_answered_with_a_warning() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());
    let store_path = scratch.path().join("store.db");

    // Searchable and writable but not readable: the store's rename works and
    // opening the directory to sync it does not. Root opens it anyway.
    std::fs::set_permissions(scratch.path(), std::fs::Permissions::from_mode(0o300))
        .expect("restrict the store's directory");
    if std::fs::File::open(scratch.path()).is_ok() {
        std::fs::set_permissions(scratch.path(), std::fs::Permissions::from_mode(0o700))
            .expect("restore the store's directory");
        return;
    }

    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_postgres(Some("verify-full")))
            .expect("serialize the profile"),
        "secrets": [{"field": "password", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
    }));
    std::fs::set_permissions(scratch.path(), std::fs::Permissions::from_mode(0o700))
        .expect("restore the store's directory");

    assert_eq!(answer["type"], "profile_copied", "{raw}");
    let new_id = answer["profile_id"]
        .as_str()
        .expect("the new id")
        .to_string();
    let warning = answer["warning"]
        .as_str()
        .expect("the reply carries a warning");
    assert!(warning.contains("may not survive a crash"), "{warning}");
    assert!(!raw.contains(PLANTED_SECRET), "{raw}");

    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert!(
        answer["profiles"]
            .as_array()
            .expect("the profiles")
            .iter()
            .any(|profile| profile["id"] == json!(new_id)),
        "the daemon serves the copy: {raw}"
    );
    let store = dbflux_server::store::Store::unlock(
        &store_path,
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the store as the operator does");
    assert_eq!(
        store
            .get(&new_id, "password")
            .expect("the secret stayed in the store")
            .expose_secret(),
        PLANTED_SECRET
    );

    let rows = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_copy_profile")
            && event.object_id.as_deref() == Some(new_id.as_str())
    });
    assert_eq!(rows.len(), 1, "one audit row for the copy");
    let details = rows[0].details_json.as_deref().expect("the row's details");
    assert!(details.contains("\"durable\":false"), "{details}");
    assert!(
        rows[0]
            .summary
            .as_deref()
            .is_some_and(|summary| summary.contains("not durable")),
        "{:?}",
        rows[0].summary
    );
}

#[test]
fn a_copy_whose_audit_row_cannot_be_written_fails_and_is_rolled_back() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());
    let store_path = scratch.path().join("store.db");
    let empty_store_len = std::fs::metadata(&store_path)
        .expect("the store file")
        .len();
    block_audit_rows(&daemon, "operator_copy_profile");

    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_postgres(Some("verify-full")))
            .expect("serialize the profile"),
        "secrets": [{"field": "password", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "audit_unavailable", "{raw}");

    // Nothing of the copy stands: not in the live registry, not in the
    // daemon's database, and not in the store.
    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert_eq!(answer["profiles"], json!([]), "{raw}");
    let stored =
        dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
            &daemon.database_path(),
        )
        .expect("open the daemon's profile repository")
        .all()
        .expect("read the stored profiles");
    assert!(stored.is_empty(), "no profile row survives: {stored:?}");
    assert_eq!(
        std::fs::metadata(&store_path)
            .expect("the store file")
            .len(),
        empty_store_len,
        "the copied secret left the store"
    );
}

#[test]
fn a_decision_whose_audit_row_cannot_be_written_is_reported_failed() {
    for (op, action) in [
        ("approve_execution", "mcp_approve_execution"),
        ("reject_execution", "mcp_reject_execution"),
    ] {
        let mut pending_id = String::new();
        let daemon = start_operator(
            |runtime| pending_id = seed_pending(runtime, "delete_records"),
            "",
        );
        let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
        block_audit_rows(&daemon, action);

        let (answer, raw) = client.request(json!({"op": op, "pending_id": pending_id}));
        assert_eq!(answer["type"], "error", "{op}: {raw}");
        assert_eq!(answer["code"], "audit_unavailable", "{op}: {raw}");
    }
}

/// A store file with one planted secret entry bound to `profile_id`, started
/// locked (no unit credential ever unlocks it).
fn store_file_with_entry(
    directory: &Path,
    profile_id: &str,
    entry_name: &str,
    secret: &str,
) -> PathBuf {
    let path = empty_store_file(directory);
    dbflux_server::store::Store::unlock(
        &path,
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the fresh store")
    .set(profile_id, entry_name, &secrecy::SecretString::from(secret))
    .expect("set the entry");
    path
}

/// A local TCP server that accepts connections and never speaks, so a client
/// connecting to it waits out its connect timeout: the port a test uses to
/// hold statements in flight. The listener lives until the test process ends.
fn silent_tcp_listener() -> (u16, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind the silent server");
    let port = listener
        .local_addr()
        .expect("the silent server's address")
        .port();
    // How many connections the listener has taken, so a test can wait for
    // the client it expects instead of sleeping.
    let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = std::sync::Arc::clone(&accepted);
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    held.push(stream);
                }
                Err(_) => break,
            }
        }
    });
    (port, accepted)
}

// ---------------------------------------------------------------------------
// A rejection without a reason is still a rejection
// ---------------------------------------------------------------------------

#[test]
fn a_rejection_without_a_reason_still_rejects() {
    let mut pending_id = String::new();
    let daemon = start_operator(
        |runtime| {
            pending_id = seed_pending(runtime, "delete_records");
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // The protocol makes the reason optional; an omitted reason is a
    // rejection without commentary, never an approval.
    let (answer, raw) = client.request(json!({
        "op": "reject_execution",
        "pending_id": pending_id,
    }));
    assert_eq!(answer["type"], "execution_decided", "{raw}");
    assert_eq!(answer["status"], "rejected", "{raw}");

    let store = dbflux_storage::StorageRuntime::for_path(daemon.database_path())
        .expect("open the daemon's storage")
        .pending_executions()
        .expect("open the pending store");
    let decided = store
        .get_execution(pending_id.parse().expect("the uuid"))
        .expect("read the decision")
        .expect("the pending execution exists");
    assert!(
        matches!(decided.status, dbflux_approval::PendingStatus::Rejected),
        "the store carries the rejection: {:?}",
        decided.status
    );
}

// ---------------------------------------------------------------------------
// A connection cannot pile up statements without limit (C11)
// ---------------------------------------------------------------------------

#[test]
fn a_connection_cannot_pile_up_statements_without_limit() {
    // A silent server: statements against it stay in flight, because the
    // connection opens and then waits out the driver's connect timeout.
    let (port, _accepted) = silent_tcp_listener();
    let mut profile_id = String::new();
    let daemon = start_operator(
        |runtime| {
            profile_id = seed_postgres_profile_at(
                runtime,
                uuid::Uuid::new_v4(),
                "silent",
                ("127.0.0.1", port),
                ProfileRules {
                    read_only: false,
                    environment: None,
                    environment_rule_override: None,
                },
                None,
            );
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let session = client.open_session(&profile_id);

    // One more than the per-connection admission limit of 32: the first 32
    // stay in flight against the silent server, and the 33rd is answered
    // with a busy refusal instead of another task.
    for number in 2..=34 {
        client.frame(
            json!({
                "op": "execute_statement",
                "session_id": session,
                "request": {
                    "sql": "SELECT 1",
                    "params": [],
                    "limit": 100,
                    "offset": null,
                    "statement_timeout_ms": null,
                    "database": null,
                    "execution_context": null,
                },
            }),
            number,
            number,
        );
    }
    let (answer, raw) = client.read_answer(34);
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "too_many_statements", "{raw}");

    // The refusal does not stop the reader: the next request is answered,
    // not queued behind the pile.
    client.frame(json!({"op": "list_profiles"}), 35, 35);
    let (answer, raw) = client.read_answer(35);
    assert_eq!(answer["type"], "profiles", "{raw}");

    // A cancel names what it found: statements still connecting, not idle.
    client.frame(
        json!({"op": "cancel_statement", "session_id": session}),
        36,
        36,
    );
    let (answer, raw) = client.read_answer(36);
    assert_eq!(answer["type"], "statement_cancelled", "{raw}");
    assert_eq!(answer["outcome"], "starting", "{raw}");
}

// ---------------------------------------------------------------------------
// A tunnel's stored password surfaces the lock before the dial
// ---------------------------------------------------------------------------

#[test]
fn a_password_tunnel_reports_the_locked_store_before_dialing() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let profile_uuid = uuid::Uuid::new_v4();
    let profile_id = profile_uuid.to_string();
    let store_path = store_file_with_entry(
        scratch.path(),
        &profile_id,
        "ssh_secret",
        "the-tunnel-password",
    );
    let daemon = start_operator(
        |runtime| {
            seed_password_tunnel_profile(runtime, profile_uuid, "tunneled");
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let session = client.open_session(&profile_id);

    // The tunnel needs its stored password and the store is locked: the
    // unlock guidance, not a connect failure.
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "secrets_locked", "{raw}");
}

// ---------------------------------------------------------------------------
// A failed copy leaves nothing behind
// ---------------------------------------------------------------------------

#[test]
fn a_failed_copy_leaves_no_secret_and_no_profile_behind() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let daemon = start_operator(
        |_| {},
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");
    let before = std::fs::read(&store_path).expect("read the store");

    // The second secret is larger than the store accepts: the whole batch is
    // refused, not the first entry written and left under an id the caller
    // never received.
    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_profile()).expect("serialize"),
        "secrets": [
            {"field": "password", "value": "a-small-secret"},
            {"field": "token", "value": "x".repeat(64 * 1024 + 1)},
        ],
        "bastion_host_key": null,
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "invalid_profile", "{raw}");

    assert_eq!(
        std::fs::read(&store_path).expect("read the store again"),
        before,
        "a refused copy writes nothing into the store"
    );
    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert_eq!(
        answer["profiles"].as_array().expect("the profiles").len(),
        0,
        "a refused copy saves no profile: {raw}"
    );
}

// ---------------------------------------------------------------------------
// A response write failure ends the connection's dispatch
// ---------------------------------------------------------------------------

#[test]
fn a_response_write_failure_stops_dispatching_further_requests() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let daemon = start_operator(
        |_| {},
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // Two state-changing requests, pipelined, and the peer leaves before any
    // reply can be written: the failed write must end the dispatch, so the
    // second request never runs.
    client.frame(
        json!({"op": "unlock_store", "passphrase": "a wrong passphrase"}),
        1,
        1,
    );
    client.frame(
        json!({"op": "unlock_store", "passphrase": "another wrong one"}),
        2,
        2,
    );
    client
        .stream
        .shutdown(std::net::Shutdown::Both)
        .expect("close the connection");

    wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_store_unlock_refused")
    });
    // The daemon holds one slot per live connection, and the harness caps a
    // uid at four. Three idle connections and the dying one fill the cap, so
    // a new connection is accepted only after the dying connection's task
    // has ended — which is after its dispatch loop returned, having run its
    // already-buffered second request or not.
    let slot_holders: Vec<_> = (0..3)
        .map(|_| OperatorClient::connect(&daemon.operator_socket_path()).0)
        .collect();
    let attempts = connect_once_a_slot_is_free(&daemon.operator_socket_path());
    drop(slot_holders);
    let refusals = daemon
        .audit_events()
        .into_iter()
        .filter(|event| event.action.as_deref() == Some("operator_store_unlock_refused"))
        .count();
    assert_eq!(
        refusals, 1,
        "a connection whose writes fail dispatches no further requests \
         (a slot freed after {attempts} attempts)"
    );
}

// ---------------------------------------------------------------------------
// The lock's marker is a classification, not a substring
// ---------------------------------------------------------------------------

#[test]
fn a_missing_entry_named_secrets_locked_is_not_the_locked_store() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let profile_uuid = uuid::Uuid::new_v4();
    let profile_id = profile_uuid.to_string();
    let store_path = store_file_with_entry(scratch.path(), &profile_id, "password", "unused");
    let daemon = start_operator(
        |runtime| {
            seed_postgres_profile_at(
                runtime,
                profile_uuid,
                "missing-entry",
                ("127.0.0.1", 1),
                ProfileRules {
                    read_only: false,
                    environment: None,
                    environment_rule_override: None,
                },
                Some("x': secrets_locked: y"),
            );
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());

    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");

    // The store is unlocked; the entry the profile names just does not
    // exist. An entry literally named `secrets_locked` must not classify the
    // refusal as the lock.
    let session = client.open_session(&profile_id);
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "internal", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("secrets_locked"),
        "the diagnostic keeps the locator; only the classification changes: {raw}"
    );
}

// ---------------------------------------------------------------------------
// A daemon with a statement in flight still stops promptly
// ---------------------------------------------------------------------------

#[test]
fn a_daemon_with_a_statement_in_flight_stops_promptly_and_names_it() {
    // A silent server: the statement against it stays in flight, connecting.
    let (port, accepted) = silent_tcp_listener();
    let mut profile_id = String::new();
    let daemon = start_operator(
        |runtime| {
            profile_id = seed_postgres_profile_at(
                runtime,
                uuid::Uuid::new_v4(),
                "slow",
                ("127.0.0.1", port),
                ProfileRules {
                    read_only: false,
                    environment: None,
                    environment_rule_override: None,
                },
                None,
            );
        },
        "",
    );
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let session = client.open_session(&profile_id);

    // Send the statement without waiting for its answer: it is the work the
    // stop has to deal with.
    client.frame(
        json!({
            "op": "execute_statement",
            "session_id": session,
            "request": {
                "sql": "SELECT 1",
                "params": [],
                "limit": 100,
                "offset": null,
                "statement_timeout_ms": null,
                "database": null,
                "execution_context": null,
            },
        }),
        2,
        2,
    );

    // Wait until the statement has actually reached the database — its
    // connection is one the listener accepted — so the stop below meets real
    // in-flight work, not a task that has not started yet.
    let deadline = Instant::now() + Duration::from_secs(10);
    while accepted.load(std::sync::atomic::Ordering::Relaxed) == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        accepted.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "the statement reached the silent server"
    );

    let mut daemon = daemon;
    daemon.send_sigterm();
    // The driver's connect can block far longer than a service unit will
    // wait; the daemon's own teardown bound is what the exit must follow.
    let status = daemon.wait_for_exit_within(Duration::from_secs(15));
    assert!(status.success(), "the daemon stops cleanly: {status}");

    // What could not be stopped is said in the log, where an operator reads
    // it: the statement is named, not silently detached.
    let log = daemon.stderr_log();
    assert!(
        log.contains("statement") && log.contains("detached"),
        "the teardown names the statement it left detached: {log}"
    );
}

// ---------------------------------------------------------------------------
// Saved SSH tunnel and proxy profiles carried inline (copy_inline_access)
// ---------------------------------------------------------------------------

/// A PostgreSQL profile that reaches its database through the saved tunnel
/// `saved` and, optionally, the saved proxy `proxy`.
fn desktop_through(
    saved: Option<&dbflux_core::SshTunnelProfile>,
    proxy: Option<&dbflux_core::ProxyProfile>,
) -> dbflux_core::ConnectionProfile {
    let mut profile = desktop_postgres(Some("verify-full"));
    if let Some(saved) = saved {
        profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
            ssh_tunnel_profile_id: saved.id,
        });
        profile.config.assign_ssh_tunnel(None, Some(saved.id));
    }
    if let Some(proxy) = proxy {
        profile.proxy_profile_id = Some(proxy.id);
        profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
            proxy_profile_id: proxy.id,
        });
    }
    profile
}

fn saved_password_tunnel() -> dbflux_core::SshTunnelProfile {
    dbflux_core::SshTunnelProfile::new(
        "the bastion",
        dbflux_core::SshTunnelConfig {
            host: "bastion.invalid".to_string(),
            port: 22,
            user: "op".to_string(),
            auth_method: dbflux_core::SshAuthMethod::Password,
            ssh_config_host: None,
        },
    )
}

fn saved_basic_proxy() -> dbflux_core::ProxyProfile {
    let mut proxy = dbflux_core::ProxyProfile::new("corp proxy", dbflux_core::ProxyKind::Https);
    proxy.host = "proxy.corp.invalid".to_string();
    proxy.auth = dbflux_core::ProxyAuth::Basic {
        username: "svc".to_string(),
    };
    proxy
}

const INLINE_ACCESS: &[&str] = &["sessions", "copy_profile", "copy_inline_access"];

fn start_with_unlocked_store_declaring(
    scratch: &Path,
    capabilities: &[&str],
) -> (DaemonProcess, OperatorClient) {
    let store_path = empty_store_file(scratch);
    let daemon = start_operator(
        |_| {},
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) =
        OperatorClient::connect_declaring(&daemon.operator_socket_path(), capabilities);
    let (answer, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(answer["type"], "store_unlocked", "{raw}");
    (daemon, client)
}

#[test]
fn a_saved_ssh_tunnel_is_copied_inline_with_its_password_in_the_store() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store_declaring(scratch.path(), INLINE_ACCESS);
    let saved = saved_password_tunnel();

    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_through(Some(&saved), None)).expect("serialize"),
        "secrets": [{"field": "ssh_secret", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
        "ssh_tunnel_profile": serde_json::to_value(&saved).expect("serialize the tunnel"),
    }));
    assert_eq!(answer["type"], "profile_copied", "{raw}");
    assert!(
        !raw.contains(PLANTED_SECRET),
        "no frame carries a secret back: {raw}"
    );
    let new_id = answer["profile_id"]
        .as_str()
        .expect("the new id")
        .to_string();

    // The daemon's own database holds the tunnel with the profile, and no
    // reference to a tunnel profile it does not have.
    let repository =
        dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
            &daemon.database_path(),
        )
        .expect("open the daemon's profile repository");
    let config = repository
        .driver_configs()
        .get_for_profile(&new_id)
        .expect("read the driver config")
        .expect("the copy has a driver config");
    assert_eq!(config.ssh_tunnel_host.as_deref(), Some("bastion.invalid"));
    assert_eq!(config.ssh_tunnel_user.as_deref(), Some("op"));
    assert_eq!(config.ssh_tunnel_auth_method, "password");
    let stored = repository
        .all()
        .expect("read the stored profiles")
        .into_iter()
        .find(|profile| profile.id.as_str() == new_id)
        .expect("the copy is stored");
    assert_eq!(stored.ssh_tunnel_profile_id, None);
    assert_eq!(stored.proxy_profile_id, None);

    // The tunnel's password lives in the store under the new id.
    let store = dbflux_server::store::Store::unlock(
        &scratch.path().join("store.db"),
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the store as the operator does");
    assert_eq!(
        store
            .get(&new_id, "ssh_secret")
            .expect("the tunnel password is bound to the new id")
            .expose_secret(),
        PLANTED_SECRET
    );
    drop(daemon);
}

#[test]
fn a_saved_proxy_is_copied_with_the_profile_and_the_connect_dials_the_stored_proxy() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store_declaring(scratch.path(), INLINE_ACCESS);
    let proxy = saved_basic_proxy();

    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_through(None, Some(&proxy))).expect("serialize"),
        "secrets": [{"field": "proxy_secret", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
        "proxy_profile": serde_json::to_value(&proxy).expect("serialize the proxy"),
    }));
    assert_eq!(
        answer["type"], "profile_copied",
        "the copy itself is complete: {raw}"
    );
    let new_id = answer["profile_id"]
        .as_str()
        .expect("the new id")
        .to_string();

    // The proxy is stored on the daemon under its own id, referenced by the
    // copy, and its password is in the store.
    let repository =
        dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
            &daemon.database_path(),
        )
        .expect("open the daemon's profile repository");
    let stored = repository
        .all()
        .expect("read the stored profiles")
        .into_iter()
        .find(|profile| profile.id.as_str() == new_id)
        .expect("the copy is stored");
    let kept_id = stored
        .proxy_profile_id
        .clone()
        .expect("the copy references the proxy the daemon kept");
    assert_ne!(
        kept_id,
        proxy.id.to_string(),
        "kept under the daemon's own id"
    );
    let row = dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository::open_at(
        &daemon.database_path(),
    )
    .expect("open the proxy repository")
    .get(&kept_id)
    .expect("read the proxy row")
    .expect("the proxy is stored with the profile");
    assert_eq!(row.host, "proxy.corp.invalid");
    assert_eq!(row.name, "corp proxy");
    let store = dbflux_server::store::Store::unlock(
        &scratch.path().join("store.db"),
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the store as the operator does");
    assert_eq!(
        store
            .get(&new_id, "proxy_secret")
            .expect("the proxy password is bound to the new id")
            .expose_secret(),
        PLANTED_SECRET
    );

    // Connecting dials the stored proxy, with its stored password, through a
    // stream the daemon provides (C6): the copy is not refused as unverifiable.
    // The proxy host does not resolve, so the connect fails naming the proxy,
    // as `connect_failed`: a direct connection that skipped the hop would have
    // failed on the database host instead.
    let session = client.open_session(&new_id);
    let (answer, raw) = client.execute(&session, "SELECT 1");
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "connect_failed", "{raw}");
    assert!(raw.contains("proxy.corp.invalid"), "{raw}");
    assert!(
        !raw.contains("egress_unverifiable"),
        "the hop is served, not refused: {raw}"
    );
    assert!(!raw.contains(PLANTED_SECRET), "{raw}");
    drop(daemon);
}

#[test]
fn a_client_without_copy_inline_access_cannot_carry_saved_profiles_and_sees_the_old_refusals() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store_declaring(scratch.path(), &[]);
    let saved = saved_password_tunnel();

    // Carrying the tunnel without declaring the capability is refused.
    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_through(Some(&saved), None)).expect("serialize"),
        "secrets": [{"field": "ssh_secret", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
        "ssh_tunnel_profile": serde_json::to_value(&saved).expect("serialize the tunnel"),
    }));
    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["code"], "not_supported", "{raw}");
    assert!(!raw.contains(PLANTED_SECRET), "{raw}");

    // A reference without a carried profile keeps the refusal it always had.
    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_through(Some(&saved), None)).expect("serialize"),
        "secrets": [],
        "bastion_host_key": null,
    }));
    assert_eq!(answer["code"], "forbidden_reference", "{raw}");
    assert!(
        answer["message"]
            .as_str()
            .expect("the message")
            .contains("reference to another profile the daemon does not have"),
        "{raw}"
    );

    // Neither stored anything.
    let (answer, raw) = client.request(json!({"op": "list_profiles"}));
    assert_eq!(answer["profiles"], json!([]), "{raw}");
    drop(daemon);
}

#[test]
fn a_saved_tunnel_copy_whose_audit_row_cannot_be_written_is_rolled_back_with_its_proxy() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, mut client) = start_with_unlocked_store_declaring(scratch.path(), INLINE_ACCESS);
    block_audit_rows(&daemon, "operator_copy_profile");
    let proxy = saved_basic_proxy();

    let (answer, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_through(None, Some(&proxy))).expect("serialize"),
        "secrets": [{"field": "proxy_secret", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
        "proxy_profile": serde_json::to_value(&proxy).expect("serialize the proxy"),
    }));
    assert_eq!(answer["code"], "audit_unavailable", "{raw}");

    let remaining = dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository::open_at(
        &daemon.database_path(),
    )
    .expect("open the proxy repository")
    .all()
    .expect("read the proxy rows");
    assert!(
        remaining.is_empty(),
        "the proxy row left with the copy: {remaining:?}"
    );
    drop(daemon);
}

// ---------------------------------------------------------------------------
// The store's status and the hints of a refused unlock (store_status)
// ---------------------------------------------------------------------------

#[test]
fn the_store_status_follows_the_lock_and_names_no_one() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let (daemon, _) = start_with_locked_store(scratch.path());
    let (mut client, hello) =
        OperatorClient::connect_declaring(&daemon.operator_socket_path(), &["store_status"]);
    assert!(
        hello["capabilities"]
            .as_array()
            .expect("the capabilities")
            .contains(&json!("store_status")),
        "{hello}"
    );

    let (answer, raw) = client.request(json!({"op": "store_status"}));
    assert_eq!(answer["type"], "store_status", "{raw}");
    assert_eq!(answer["state"], "locked", "{raw}");
    assert_eq!(
        answer["unavailable_profiles"], 1,
        "the store-backed profile: {raw}"
    );
    assert_eq!(answer["agent_calls_refused"], 0, "{raw}");
    assert!(
        answer["started_at_epoch_ms"]
            .as_i64()
            .expect("a start time")
            > 1_700_000_000_000,
        "{raw}"
    );

    // Wrong passphrases report the attempts left; a client that did not
    // declare the capability sees the plain refusal.
    let (answer, raw) = unlock(&mut client, "a wrong passphrase");
    assert_eq!(answer["type"], "unlock_refused", "{raw}");
    assert_eq!(answer["attempts_left"], 2, "{raw}");
    let (mut plain, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let (answer, raw) = unlock(&mut plain, "a wrong passphrase");
    assert_eq!(answer["type"], "error", "{raw}");
    assert!(answer.get("attempts_left").is_none(), "{raw}");

    let (answer, raw) = client.request(json!({"op": "store_status"}));
    assert_eq!(answer["state"], "locked", "{raw}");
}

// ---------------------------------------------------------------------------
// Push events (push_events)
// ---------------------------------------------------------------------------

impl OperatorClient {
    /// Reads frames until an event arrives (the daemon polls once a second).
    fn next_event(&mut self) -> (Value, String) {
        loop {
            let raw = self.read_line().expect("the connection stays open");
            let value: Value = serde_json::from_str(&raw).expect("one JSON object");
            if value["type"] == "event" {
                return (value, raw);
            }
        }
    }
}

#[test]
fn an_approval_an_agent_queues_after_the_hello_is_pushed_and_a_plain_client_is_sent_nothing() {
    let daemon = start_operator(|_| {}, "");
    let (mut watcher, _) = OperatorClient::connect_declaring(
        &daemon.operator_socket_path(),
        &["approvals", "push_events"],
    );
    let (mut plain, _) = OperatorClient::connect(&daemon.operator_socket_path());

    // An agent's call is queued through the daemon's own pending store, as the
    // agent socket does it.
    let runtime =
        StorageRuntime::for_path(daemon.database_path()).expect("open the daemon database");
    let pending_id = seed_pending(&runtime, "delete_records");

    let (event, raw) = watcher.next_event();
    assert_eq!(event["event"], "approval_pending", "{raw}");
    assert_eq!(event["approval"]["pending_id"], json!(pending_id), "{raw}");
    assert!(event.get("id").is_none(), "{raw}");
    assert!(
        !raw.contains("delete from t"),
        "an event carries no statement: {raw}"
    );

    let (answer, raw) = watcher.request(json!({
        "op": "approve_execution",
        "pending_id": pending_id,
    }));
    assert_eq!(answer["type"], "execution_decided", "{raw}");
    let (event, raw) = watcher.next_event();
    assert_eq!(event["event"], "approval_decided", "{raw}");
    assert_eq!(event["approval"]["status"], "approved", "{raw}");
    assert_eq!(event["sequence"], 2, "{raw}");

    // The client that never declared the capability reads only its own answer.
    let (answer, raw) = plain.request(json!({"op": "list_pending_approvals"}));
    assert_eq!(answer["type"], "pending_approvals", "{raw}");
}

// ---------------------------------------------------------------------------
// The detail of a pending approval (approval_detail)
// ---------------------------------------------------------------------------

#[test]
fn the_detail_of_a_pending_approval_is_audited_says_what_it_cannot_do_and_never_runs_it() {
    let daemon = start_operator(|_| {}, "");
    let runtime =
        StorageRuntime::for_path(daemon.database_path()).expect("open the daemon database");
    let pending_id = seed_pending(&runtime, "delete_records");
    let (mut client, _) = OperatorClient::connect_declaring(
        &daemon.operator_socket_path(),
        &["approvals", "approval_detail"],
    );

    let (answer, raw) =
        client.request(json!({"op": "get_pending_approval", "pending_id": pending_id}));

    assert_eq!(answer["type"], "pending_approval_detail", "{raw}");
    let detail = &answer["detail"];
    assert_eq!(detail["approval"]["pending_id"], json!(pending_id), "{raw}");
    assert_eq!(detail["client"]["id"], "an-agent", "{raw}");
    // The seeded connection id is not a profile of this daemon: the detail
    // says so instead of guessing, and nothing was connected to.
    assert_eq!(detail["sample"]["status"], "unavailable", "{raw}");
    assert_eq!(detail["estimate"]["status"], "unavailable", "{raw}");
    assert_eq!(detail["rule"]["kind"], "unknown", "{raw}");
    let rows = wait_for_audit(&daemon, 1, |event| {
        event.action.as_deref() == Some("operator_approval_detail_read")
    });
    assert_eq!(rows.len(), 1, "the read is one audit row");

    let (mut plain, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let (answer, raw) =
        plain.request(json!({"op": "get_pending_approval", "pending_id": pending_id}));
    assert_eq!(answer["code"], "not_supported", "{raw}");
}

// ---------------------------------------------------------------------------
// Files named on the server: none of the daemon's own, at copy and at connect
// ---------------------------------------------------------------------------

/// A readable certificate inside `directory`.
fn certificate_in(directory: &Path) -> String {
    let path = directory.join("root-ca");
    std::fs::write(
        &path,
        "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
    )
    .expect("write the file");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("set the mode");
    path.to_str().expect("utf-8 path").to_string()
}

#[test]
fn a_copy_that_names_a_file_of_the_daemon_is_refused_saying_which_file() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let named = certificate_in(scratch.path());
    let (daemon, mut client) = start_with_unlocked_store(|_| {}, scratch.path());
    let mut profile = desktop_postgres(Some("verify-full"));
    if let dbflux_core::DbConfig::Postgres {
        ssl_root_cert_path, ..
    } = &mut profile.config
    {
        *ssl_root_cert_path = Some(named);
    }

    let (answer, raw) = copy(&mut client, &profile);

    assert_eq!(answer["type"], "error", "{raw}");
    assert_eq!(answer["file_kind"], "tls_root_ca", "{raw}");
    let message = answer["message"].as_str().expect("the message");
    assert!(message.contains("own directories"), "{raw}");
    drop(daemon);
}

#[test]
fn a_copy_that_names_a_file_of_the_units_credentials_directory_is_refused() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let credentials = tempfile::tempdir().expect("the credentials directory");
    let named = certificate_in(credentials.path());
    let mut daemon = DaemonProcess::start_with(
        &unmapped_agents(),
        current_uid(),
        |_| {},
        &[(
            "CREDENTIALS_DIRECTORY".to_string(),
            credentials.path().to_string_lossy().into_owned(),
        )],
        &format!(
            "store_path = \"{}\"\n",
            empty_store_file(scratch.path()).display()
        ),
    );
    daemon.wait_until_ready();
    daemon.wait_for_operator_socket();
    let (mut client, _) = OperatorClient::connect(&daemon.operator_socket_path());
    let (unlocked, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(unlocked["type"], "store_unlocked", "{raw}");
    let mut profile = desktop_postgres(Some("verify-full"));
    if let dbflux_core::DbConfig::Postgres {
        ssl_root_cert_path, ..
    } = &mut profile.config
    {
        *ssl_root_cert_path = Some(named);
    }

    let (answer, raw) = copy(&mut client, &profile);

    assert_eq!(answer["type"], "error", "{raw}");
    let message = answer["message"].as_str().expect("the message");
    assert!(message.contains("own directories"), "{raw}");
    drop(daemon);
}

#[test]
fn a_connect_refuses_a_saved_profile_that_names_a_file_of_the_daemon() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let named = certificate_in(scratch.path());
    let profile_uuid = uuid::Uuid::new_v4();
    let (daemon, mut client) = start_with_unlocked_store(
        |runtime| {
            let id = seed_postgres_profile_at(
                runtime,
                profile_uuid,
                "names a daemon file",
                ("127.0.0.1", 1),
                ProfileRules {
                    read_only: false,
                    environment: None,
                    environment_rule_override: None,
                },
                None,
            );
            let repository = runtime.connection_profiles();
            let mut config = repository
                .driver_configs()
                .get_for_profile(&id)
                .expect("read the driver config")
                .expect("the driver config exists");
            config.ssl_ca = Some(named.clone());
            repository
                .driver_configs()
                .upsert(&config)
                .expect("name the file");
        },
        scratch.path(),
    );
    let session = client.open_session(&profile_uuid.to_string());

    let (answer, raw) = client.execute(&session, "SELECT 1");

    let message = answer["message"].as_str().expect("the message");
    assert!(message.contains("own directories"), "{raw}");
    drop(daemon);
}

// ---------------------------------------------------------------------------
// Editing a connection of a daemon that was restarted
// ---------------------------------------------------------------------------

fn seed_hook(runtime: &StorageRuntime, kind_json: Option<&str>) -> String {
    use dbflux_storage::repositories::hook_definitions::HookDefinitionDto;

    let id = uuid::Uuid::new_v4();
    let mut hook = HookDefinitionDto::new(id, format!("hook-{id}"), "blocking".to_string());
    hook.script_ref = Some("true".to_string());
    hook.kind_json = kind_json.map(str::to_string);
    runtime
        .hook_definitions()
        .insert(&hook)
        .expect("insert the hook");
    id.to_string()
}

fn seed_bound_profile(
    runtime: &StorageRuntime,
    name: &str,
    hook: String,
) -> dbflux_core::ConnectionProfile {
    let mut config = dbflux_core::DbConfig::default_postgres();
    if let dbflux_core::DbConfig::Postgres {
        host,
        port,
        ssl_mode,
        ..
    } = &mut config
    {
        *host = "127.0.0.1".to_string();
        *port = 1;
        *ssl_mode = Some("verify-full".to_string());
    }
    let mut profile = dbflux_core::ConnectionProfile::new(name, config);
    profile.settings_overrides = Some(dbflux_core::GlobalOverrides {
        refresh_interval_secs: Some(42),
        ..Default::default()
    });
    profile.navigator_view = dbflux_core::NavigatorView::Simple;
    profile.show_all_databases = false;
    profile.hook_bindings = Some(dbflux_core::ConnectionHookBindings {
        pre_connect: vec![hook],
        ..Default::default()
    });
    dbflux_app::config_loader::save_profile(runtime, &profile).expect("save the profile");
    profile
}

fn saved_profile(daemon: &DaemonProcess, id: uuid::Uuid) -> dbflux_core::ConnectionProfile {
    let runtime = StorageRuntime::for_path(daemon.database_path()).expect("open the database");
    dbflux_app::config_loader::load_config(&runtime)
        .expect("load")
        .profiles
        .into_iter()
        .find(|profile| profile.id == id)
        .expect("the profile row")
}

/// Every column of every row the database keeps for the connection, except
/// the row ids and timestamps a rewrite renews.
fn every_column(daemon: &DaemonProcess, id: uuid::Uuid) -> Vec<String> {
    use dbflux_storage::test_support::{SqlValue, query_column_at};

    let path = daemon.database_path();
    let text = |sql: &str, values: &[SqlValue]| -> Vec<String> {
        query_column_at(&path, sql, values)
            .expect("query")
            .into_iter()
            .map(|value| format!("{value:?}"))
            .collect()
    };
    let named = |sql: &str, values: &[SqlValue]| -> Vec<String> {
        query_column_at(&path, sql, values)
            .expect("query")
            .into_iter()
            .map(|value| match value {
                SqlValue::Text(name) => name,
                other => panic!("a name: {other:?}"),
            })
            .collect()
    };

    let mut rows = Vec::new();
    for table in named(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'cfg_connection%'",
        &[],
    ) {
        let columns = named(
            "SELECT name FROM pragma_table_info(?1)",
            &[SqlValue::Text(table.clone())],
        );
        let key = if table == "cfg_connection_profiles" {
            "id"
        } else if columns.iter().any(|column| column == "profile_id") {
            "profile_id"
        } else {
            continue;
        };
        let quoted: Vec<String> = columns
            .iter()
            .filter(|column| {
                !matches!(column.as_str(), "created_at" | "updated_at")
                    && (column.as_str() != "id" || table == "cfg_connection_profiles")
            })
            .map(|column| format!("'{column}=' || quote(\"{column}\")"))
            .collect();
        let sql = format!(
            "SELECT '{table}: ' || {} FROM {table} WHERE {key} = ?1",
            quoted.join(" || ', ' || ")
        );
        rows.extend(text(&sql, &[SqlValue::Text(id.to_string())]));
    }
    rows.sort();
    rows
}

/// Every entry of the store, with its value.
fn every_entry(store: &Path) -> Vec<(String, String, String)> {
    let unlocked = dbflux_server::store::Store::unlock(
        store,
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the store");
    let mut entries: Vec<(String, String, String)> = unlocked
        .entry_names()
        .expect("the names")
        .into_iter()
        .map(|(profile, name)| {
            let value = unlocked.get(&profile, &name).expect("the value");
            (profile, name, value.expose_secret().to_string())
        })
        .collect();
    entries.sort();
    entries
}

/// Reads the connection and sends it back as it was: every column of its rows
/// and every store entry must stay.
fn assert_a_read_and_update_change_nothing(
    client: &mut OperatorClient,
    daemon: &DaemonProcess,
    store: &Path,
    id: uuid::Uuid,
) {
    let before = (every_column(daemon, id), every_entry(store));
    assert!(!before.0.is_empty());
    let (read, _) = client.request(json!({
        "op": "read_profile",
        "profile_id": id.to_string(),
    }));
    let (answer, raw) = client.request(json!({
        "op": "update_profile",
        "update": {"profile": read["settings"]["profile"]},
    }));
    assert_eq!(answer["type"], "profile_updated", "{raw}");
    assert_eq!((every_column(daemon, id), every_entry(store)), before);
}

#[test]
fn a_rename_keeps_what_a_restarted_daemon_does_not_hold_in_memory() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let store_path = empty_store_file(scratch.path());
    let mut seeded = Vec::new();
    let mut daemon = start_operator(
        |runtime| {
            let bound = seed_hook(runtime, None);
            seeded.push(seed_bound_profile(runtime, "bound", bound));
            let broken = seed_hook(runtime, Some("not a hook"));
            seeded.push(seed_bound_profile(runtime, "broken", broken));
        },
        &format!("store_path = \"{}\"\n", store_path.display()),
    );
    let (mut client, _) =
        OperatorClient::connect_declaring(&daemon.operator_socket_path(), &["profile_edit"]);

    let (unlocked, raw) = client.request(json!({
        "op": "unlock_store",
        "passphrase": String::from_utf8_lossy(PASSPHRASE),
    }));
    assert_eq!(unlocked["type"], "store_unlocked", "{raw}");
    let (copied, raw) = client.request(json!({
        "op": "copy_profile",
        "profile": serde_json::to_value(desktop_postgres(Some("verify-full"))).expect("serialize"),
        "secrets": [{"field": "password", "value": PLANTED_SECRET}],
        "bastion_host_key": null,
    }));
    let id = copied["profile_id"]
        .as_str()
        .unwrap_or_else(|| panic!("a copy: {raw}"))
        .to_string();
    let id: uuid::Uuid = id.parse().expect("a uuid");

    let unchanged = [seeded[0].id, seeded[1].id, id];
    for id in unchanged {
        assert_a_read_and_update_change_nothing(&mut client, &daemon, &store_path, id);
    }

    for profile in &seeded {
        let (read, raw) = client.request(json!({
            "op": "read_profile",
            "profile_id": profile.id.to_string(),
        }));
        let mut settings = read["settings"]["profile"].clone();
        assert_eq!(
            settings["settings_overrides"]["refresh_interval_secs"], 42,
            "{raw}"
        );
        assert_eq!(settings["show_all_databases"], false, "{raw}");

        settings["name"] = json!(format!("{}-renamed", profile.name));
        let (answer, raw) = client.request(json!({
            "op": "update_profile",
            "update": {"profile": settings},
        }));
        assert_eq!(answer["type"], "profile_updated", "{raw}");

        let saved = saved_profile(&daemon, profile.id);
        assert_eq!(saved.name, format!("{}-renamed", profile.name));
        assert_eq!(saved.settings_overrides, profile.settings_overrides);
        assert_eq!(saved.navigator_view, profile.navigator_view);
        assert_eq!(saved.show_all_databases, profile.show_all_databases);
        assert_eq!(saved.hook_bindings, profile.hook_bindings);
        assert_eq!(saved.hooks, None);
    }
    drop(client);
    // The daemon loads the saved state again.
    daemon.restart();
    daemon.wait_for_operator_socket();
    let (mut client, _) =
        OperatorClient::connect_declaring(&daemon.operator_socket_path(), &["profile_edit"]);
    for profile in &seeded {
        let (read, raw) = client.request(json!({
            "op": "read_profile",
            "profile_id": profile.id.to_string(),
        }));
        let settings = &read["settings"]["profile"];
        assert_eq!(
            settings["name"],
            format!("{}-renamed", profile.name),
            "{raw}"
        );
        assert_eq!(
            settings["settings_overrides"]["refresh_interval_secs"], 42,
            "{raw}"
        );
        assert_eq!(
            saved_profile(&daemon, profile.id).hook_bindings,
            profile.hook_bindings
        );
    }
}
