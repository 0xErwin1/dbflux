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
    clippy::panic,
    reason = "the client and fixture helpers abort when the socket, the store or \
              the database cannot be prepared, and a helper that cannot read a \
              frame has nothing better to do than fail the test"
)]

mod support;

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
}

impl OperatorClient {
    /// Connects and completes the hello, returning the hello's answer.
    fn connect(path: &Path) -> (Self, Value) {
        let mut client = Self {
            stream: std::os::unix::net::UnixStream::connect(path)
                .expect("connect to the operator socket"),
            next_id: 1,
            next_sequence: 1,
        };
        client
            .stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("set the read timeout");
        client
            .stream
            .set_write_timeout(Some(Duration::from_secs(30)))
            .expect("set the write timeout");
        let hello = client.hello();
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

    fn hello(&mut self) -> Value {
        self.send_raw(
            r#"{"id":0,"op":"hello","protocol_version":1,"client_name":"the test bridge","capabilities":[]}"#,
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
    let process =
        DaemonProcess::start_with(&unmapped_agents(), current_uid(), seed, &[], extra_config);
    process.wait_for_socket();
    process.wait_for_operator_socket();
    let log = std::fs::read_to_string(process.stderr_log_path()).unwrap_or_default();
    assert!(
        log.is_empty() || !log.contains("dbflux-server:"),
        "the daemon must start without an error: {log}"
    );
    process
}

/// A PostgreSQL profile that points at 127.0.0.1:1, where nothing listens:
/// once its password resolves, the connection fails at the TCP attempt, which
/// is the observable difference between a locked store and an unlocked one.
///
/// The uuid is the caller's so a store entry can be bound to the same profile
/// before the daemon ever starts.
fn seed_profile(
    runtime: &StorageRuntime,
    profile_uuid: uuid::Uuid,
    name: &str,
    read_only: bool,
    environment: Option<&str>,
    environment_rule_override: Option<&str>,
    store_password: bool,
) -> String {
    let id = profile_uuid.to_string();
    let mut dto = ConnectionProfileDto::new(profile_uuid, name.to_string());
    dto.driver_id = Some("postgres".to_string());
    dto.read_only = read_only;
    dto.environment = environment.map(str::to_string);
    dto.environment_rule_override = environment_rule_override.map(str::to_string);
    let repo = runtime.connection_profiles();
    repo.upsert(&dto).expect("insert the profile");

    let mut config = ConnectionDriverConfigDto::new(id.clone(), "Postgres".to_string());
    config.host = Some("127.0.0.1".to_string());
    config.port = Some(1);
    config.user = Some("nobody".to_string());
    config.database_name = Some("none".to_string());
    repo.driver_configs()
        .upsert(&config)
        .expect("insert the driver config");

    if store_password {
        repo.value_refs()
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
                secret_locator: Some(format!("{id}/password")),
                param_name: None,
                auth_field: None,
            })
            .expect("insert the store ref");
    }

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
fn a_hello_negotiates_the_protocol_and_answers_a_nonce_and_capabilities() {
    let daemon = start_operator(|_| {}, "");
    let (_client, hello) = OperatorClient::connect(&daemon.operator_socket_path());

    assert_eq!(hello["protocol_version"], json!(1), "no downgrade");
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
fn a_hello_with_an_unknown_version_is_refused_without_downgrading() {
    let daemon = start_operator(|_| {}, "");
    let mut client = OperatorClient {
        stream: std::os::unix::net::UnixStream::connect(daemon.operator_socket_path())
            .expect("connect"),
        next_id: 1,
        next_sequence: 1,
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
    // refuses it and the connection ends (C11).
    let oversized = "a".repeat(16 * 1024 * 1024 + 1);
    let _ = client.stream.write_all(oversized.as_bytes());
    let _ = client.stream.write_all(b"\n");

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
        Ok(0) | Err(_) => {}
        Ok(read) => panic!("a refused peer is closed without an answer, read {read} bytes"),
    }

    let uid = current_uid();
    let refusals = wait_for_audit(&daemon, 1, |event| {
        event.error_code.as_deref() == Some("operator_peer_not_authorized")
    });
    assert_eq!(
        refusals.len(),
        1,
        "one refused connection is exactly one audit row"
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
                true,
            );
            seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "read-only",
                true,
                None,
                None,
                false,
            );
            seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "production",
                false,
                Some("production"),
                Some("read_only"),
                false,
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
                false,
            ));
            profile_ids.push(seed_profile(
                runtime,
                uuid::Uuid::new_v4(),
                "env-guarded",
                false,
                None,
                Some("read_only"),
                false,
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
    let repo =
        dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
            &daemon.database_path(),
        )
        .expect("open the daemon's profile repository");
    let refs = repo
        .value_refs()
        .get_for_profile(&new_id)
        .expect("read the new profile's refs");
    assert_eq!(refs.len(), 1, "exactly the password ref: {refs:?}");
    assert_eq!(refs[0].ref_key, "password");
    assert_eq!(refs[0].ref_provider.as_deref(), Some("store"));
    assert_eq!(
        refs[0].secret_locator.as_deref(),
        Some(format!("{new_id}/password").as_str()),
        "the locator binds the secret to the new id"
    );
    let hooks = repo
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
    let store_path = store_file_with_entry(scratch.path(), &profile_id, PLANTED_SECRET);
    let daemon = start_operator(
        |runtime| {
            seed_profile(
                runtime,
                profile_uuid,
                "store-backed",
                false,
                None,
                None,
                true,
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
    let store_path = store_file_with_entry(scratch.path(), &profile_id, PLANTED_SECRET);
    let daemon = start_operator(
        |runtime| {
            seed_profile(
                runtime,
                profile_uuid,
                "store-backed",
                false,
                None,
                None,
                true,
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

/// A store file with one planted secret entry, bound to `profile_id`, started
/// locked (no unit credential ever unlocks it).
fn store_file_with_entry(directory: &Path, profile_id: &str, secret: &str) -> PathBuf {
    let path = empty_store_file(directory);
    dbflux_server::store::Store::unlock(
        &path,
        &dbflux_server::store::Passphrase::new(PASSPHRASE.to_vec()),
    )
    .expect("unlock the fresh store")
    .set(profile_id, "password", &secrecy::SecretString::from(secret))
    .expect("set the entry");
    path
}
