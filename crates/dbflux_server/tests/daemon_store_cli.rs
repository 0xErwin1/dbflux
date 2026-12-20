//! The store's command line and its place in the daemon startup (S4, C5, C9').
//!
//! What these tests observe is what an operator sees: the exit code and stderr
//! of the real binary, the files it leaves behind, and the MCP protocol an
//! agent talks over the daemon's socket. The store file itself is prepared
//! through the library the binary is built from, because writing it through the
//! interactive prompts would need a terminal.

#![cfg(unix)]
// The helpers that build the fixtures abort when a temp directory, a store or a
// seeded profile cannot be created: the test cannot run, and aborting is the
// intended signal.
#![expect(
    clippy::expect_used,
    reason = "the fixture helpers abort when the store or the database cannot be \
              prepared: the test cannot run, and aborting is the intended signal"
)]

mod support;

use std::process::{Command, Stdio};

use dbflux_storage::StorageRuntime;
use dbflux_storage::repositories::connection_driver_configs::ConnectionDriverConfigDto;
use dbflux_storage::repositories::connection_profile_governance::ConnectionProfileGovernanceDto;
use dbflux_storage::repositories::connection_profile_governance_binding_roles::ConnectionProfileGovernanceBindingRoleDto;
use dbflux_storage::repositories::connection_profile_governance_bindings::ConnectionProfileGovernanceBindingDto;
use dbflux_storage::repositories::connection_profile_value_refs::ConnectionProfileValueRefDto;
use dbflux_storage::repositories::connection_profiles::ConnectionProfileDto;
use dbflux_storage::repositories::governance_settings::GovernanceSettingsDto;
use rmcp::model::CallToolRequestParams;
use support::{AGENT_CLIENT_ID, DaemonProcess, client_info, current_uid, seed_trusted_client};

/// The passphrase the unit provides through its credentials directory.
const UNIT_PASSPHRASE: &[u8] = b"the unit passphrase";

/// Initializes a store with weak test KDF parameters and one `password` entry
/// bound to `profile_id`, returning the store's path.
fn store_file_with_entry(
    directory: &std::path::Path,
    profile_id: &str,
    secret: &str,
) -> std::path::PathBuf {
    let path = directory.join("store.db");
    dbflux_server::store::Store::init(
        &path,
        &dbflux_server::store::Passphrase::new(UNIT_PASSPHRASE.to_vec()),
        &dbflux_server::store::Argon2Params::new(8, 1, 1),
    )
    .expect("initialize the store");
    dbflux_server::store::Store::unlock(
        &path,
        &dbflux_server::store::Passphrase::new(UNIT_PASSPHRASE.to_vec()),
    )
    .expect("unlock the fresh store")
    .set(profile_id, "password", &secrecy::SecretString::from(secret))
    .expect("set the entry");
    path
}

/// A credentials directory holding the daemon's store passphrase.
fn credentials_directory(passphrase: &[u8]) -> tempfile::TempDir {
    let directory = tempfile::tempdir().expect("create the credentials directory");
    std::fs::write(directory.path().join("dbflux-store.passphrase"), passphrase)
        .expect("write the credential");
    directory
}

/// One value ref the seeded profile resolves its password through.
enum PasswordSource {
    /// `store://<profile-id>/password`: the encrypted store.
    Store,
    /// An environment variable, the source daemon mode refuses (C5).
    Env,
}

/// Seeds one PostgreSQL profile whose `password` resolves through `source`,
/// and enables MCP for connections, returning the profile id.
///
/// The profile points at 127.0.0.1:1, where nothing listens: once its password
/// resolves, the connection fails at the TCP attempt, which is exactly the
/// observable difference between a locked store and an unlocked one.
fn seed_profile_with_password(runtime: &StorageRuntime, source: PasswordSource) -> String {
    let profile_uuid = uuid::Uuid::new_v4();
    let id = profile_uuid.to_string();
    let mut dto = ConnectionProfileDto::new(profile_uuid, "store-backed".to_string());
    dto.driver_id = Some("postgres".to_string());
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

    let value_ref = match source {
        PasswordSource::Store => ConnectionProfileValueRefDto {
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
        },
        PasswordSource::Env => ConnectionProfileValueRefDto {
            id: uuid::Uuid::new_v4().to_string(),
            profile_id: id.clone(),
            ref_key: "password".to_string(),
            ref_kind: "env".to_string(),
            ref_value: String::new(),
            ref_provider: None,
            ref_json_key: None,
            literal_value: None,
            env_key: Some("DB_PASSWORD".to_string()),
            secret_locator: None,
            param_name: None,
            auth_field: None,
        },
    };
    repo.value_refs()
        .upsert(&value_ref)
        .expect("insert the ref");

    // The connect gate reads this row on every call; without it the daemon
    // refuses every connection for every client.
    runtime
        .governance_settings()
        .upsert(&GovernanceSettingsDto {
            id: 1,
            mcp_enabled_by_default: 1,
            updated_at: "2026-01-01T00:00:00Z".to_string(),
        })
        .expect("enable MCP for connections by default");

    // And the agent needs a connection-scoped role before it may call connect
    // on this profile at all.
    repo.governance()
        .upsert(&ConnectionProfileGovernanceDto::new(
            id.clone(),
            "enabled".to_string(),
            Some("true".to_string()),
        ))
        .expect("enable the profile's governance");
    let binding =
        ConnectionProfileGovernanceBindingDto::new(id.clone(), AGENT_CLIENT_ID.to_string(), 0);
    repo.governance_bindings()
        .insert(&binding)
        .expect("bind the agent to the profile");
    repo.governance_binding_roles()
        .insert(&ConnectionProfileGovernanceBindingRoleDto::new(
            binding.id,
            "builtin/read-only".to_string(),
        ))
        .expect("give the agent the read-only role");

    id
}

/// Runs the binary with `arguments` and stdin piped, so no prompt can ever read
/// a terminal, and returns (status, stderr).
fn run_without_terminal(arguments: &[&str]) -> (std::process::ExitStatus, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_dbflux-server"))
        .args(arguments)
        .stdin(Stdio::piped())
        .output()
        .expect("run dbflux-server");
    (
        output.status,
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

// ---------------------------------------------------------------------------
// The CLI refuses to read secrets anywhere but a terminal or a descriptor
// ---------------------------------------------------------------------------

#[test]
fn store_init_refuses_a_stdin_that_is_not_a_terminal() {
    let directory = tempfile::tempdir().expect("create the scratch directory");
    let store = directory.path().join("store.db");

    let (status, stderr) =
        run_without_terminal(&["store", "init", "--store", &store.to_string_lossy()]);

    assert!(!status.success(), "the command must fail: {stderr}");
    assert!(
        stderr.contains("terminal"),
        "the refusal must say why: {stderr}"
    );
    assert!(
        !store.exists(),
        "a refused init must leave no store file behind"
    );
}

#[test]
fn store_init_refuses_a_kdf_value_outside_the_bounds_and_creates_nothing() {
    for (flag, value, named) in [
        ("--kdf-memory-mib", "2048", "memory cost"),
        ("--kdf-memory-mib", "0", "memory cost"),
        ("--kdf-iterations", "99", "time cost"),
        ("--kdf-parallelism", "64", "parallelism"),
    ] {
        let directory = tempfile::tempdir().expect("create the scratch directory");
        let store = directory.path().join("store.db");

        let (status, stderr) = run_without_terminal(&[
            "store",
            "init",
            "--store",
            &store.to_string_lossy(),
            flag,
            value,
        ]);

        assert_eq!(status.code(), Some(2), "{flag} {value}: {stderr}");
        assert!(
            stderr.starts_with("dbflux-server: ") && stderr.contains(named),
            "{flag} {value} must say which cost is out of bounds: {stderr}"
        );
        assert!(
            stderr.contains(flag),
            "{flag} {value} must name the flag: {stderr}"
        );
        assert!(
            !stderr.contains("terminal"),
            "the cost is checked before any prompt: {stderr}"
        );
        assert!(
            !store.exists(),
            "{flag} {value}: a refused init must leave no store file behind"
        );
    }
}

#[test]
fn store_init_with_valid_kdf_values_goes_on_to_the_terminal_check() {
    let directory = tempfile::tempdir().expect("create the scratch directory");
    let store = directory.path().join("store.db");

    let (status, stderr) = run_without_terminal(&[
        "store",
        "init",
        "--store",
        &store.to_string_lossy(),
        "--kdf-memory-mib",
        "1",
        "--kdf-iterations",
        "1",
        "--kdf-parallelism",
        "1",
    ]);

    assert_eq!(status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("terminal"),
        "valid values reach the prompt, which needs a terminal: {stderr}"
    );
    assert!(!store.exists());
}

#[test]
fn store_set_refuses_a_stdin_that_is_not_a_terminal() {
    let directory = tempfile::tempdir().expect("create the scratch directory");
    let store = store_file_with_entry(directory.path(), "p-1", "v");
    let before = std::fs::read(&store).expect("read the store");

    let (status, stderr) = run_without_terminal(&[
        "store",
        "set",
        "alpha",
        "--profile",
        "p-1",
        "--store",
        &store.to_string_lossy(),
    ]);

    assert!(!status.success(), "the command must fail: {stderr}");
    assert!(
        stderr.contains("terminal"),
        "the refusal must say why: {stderr}"
    );
    assert_eq!(
        std::fs::read(&store).expect("read the store again"),
        before,
        "a refused set must not rewrite the store"
    );
}

#[test]
fn store_remove_and_list_refuse_a_stdin_that_is_not_a_terminal() {
    let directory = tempfile::tempdir().expect("create the scratch directory");
    let store = store_file_with_entry(directory.path(), "p-1", "v");
    let before = std::fs::read(&store).expect("read the store");

    for arguments in [
        vec!["store", "remove", "password", "--profile", "p-1"],
        vec!["store", "list"],
    ] {
        let mut arguments = arguments;
        let path = store.to_string_lossy().into_owned();
        arguments.extend(["--store", path.as_str()]);

        let (status, stderr) = run_without_terminal(&arguments);

        assert!(!status.success(), "{arguments:?} must fail: {stderr}");
        assert!(
            stderr.contains("terminal"),
            "the refusal must say why: {stderr}"
        );
    }
    assert_eq!(
        std::fs::read(&store).expect("read the store again"),
        before,
        "a refused command must not rewrite the store"
    );
}

// ---------------------------------------------------------------------------
// The daemon's unlock and value sources at startup (C9', C5)
// ---------------------------------------------------------------------------

#[test]
fn a_credential_that_does_not_unlock_refuses_the_daemon_start() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let store = store_file_with_entry(scratch.path(), "p-1", "v");
    let credentials = credentials_directory(b"a wrong passphrase");
    let uid = current_uid();

    let mut daemon = DaemonProcess::start_configured(
        &[(uid, AGENT_CLIENT_ID)],
        seed_trusted_client,
        &[(
            "CREDENTIALS_DIRECTORY".to_string(),
            credentials.path().to_string_lossy().into_owned(),
        )],
        &format!(
            "auto_unlock = \"physical-tpm\"\nstore_path = \"{}\"\n",
            store.to_string_lossy()
        ),
    );

    let status = daemon.wait_for_exit();
    assert!(!status.success(), "a wrong credential must refuse startup");
    let log = daemon.stderr_log();
    assert!(
        log.contains("passphrase"),
        "the refusal names what failed: {log}"
    );
    assert!(
        !daemon.operator_socket_path().exists(),
        "a refused startup leaves no operator socket behind: {}",
        daemon.operator_socket_path().display()
    );
    assert!(
        !daemon.socket_path().exists(),
        "a refused startup leaves no agent socket behind: {}",
        daemon.socket_path().display()
    );
    drop(credentials);
    drop(scratch);
}

/// The serving fixture must not return a daemon that refuses its own startup:
/// `start_serving` waits for the readiness signal that only a daemon past its
/// store validation emits, and fails when the child exits first.
#[test]
#[should_panic(expected = "before it was ready")]
fn a_daemon_that_refuses_startup_fails_the_serving_fixture() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let store = store_file_with_entry(scratch.path(), "p-1", "v");
    let credentials = credentials_directory(b"another wrong passphrase");
    let uid = current_uid();

    let _daemon = DaemonProcess::start_serving(
        &[(uid, AGENT_CLIENT_ID)],
        seed_trusted_client,
        &[(
            "CREDENTIALS_DIRECTORY".to_string(),
            credentials.path().to_string_lossy().into_owned(),
        )],
        &format!(
            "auto_unlock = \"physical-tpm\"\nstore_path = \"{}\"\n",
            store.to_string_lossy()
        ),
    );

    // Reaching this line means the fixture handed out a daemon that never
    // finished starting; the harness above must have panicked instead.
    panic!("the serving fixture must not return for a refused startup");
}

#[test]
fn a_credential_without_the_auto_unlock_declaration_refuses_the_daemon_start() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let store = store_file_with_entry(scratch.path(), "p-1", "v");
    // The credential is the right passphrase: the refusal is about the
    // missing declaration, not about the secret.
    let credentials = credentials_directory(UNIT_PASSPHRASE);
    let uid = current_uid();

    let mut daemon = DaemonProcess::start_configured(
        &[(uid, AGENT_CLIENT_ID)],
        seed_trusted_client,
        &[(
            "CREDENTIALS_DIRECTORY".to_string(),
            credentials.path().to_string_lossy().into_owned(),
        )],
        &format!("store_path = \"{}\"\n", store.to_string_lossy()),
    );

    let status = daemon.wait_for_exit();
    assert!(
        !status.success(),
        "an undeclared credential refuses startup"
    );
    let log = daemon.stderr_log();
    assert!(
        log.contains("auto_unlock") && log.contains("physical-tpm"),
        "the refusal names the declaration that is missing: {log}"
    );
    assert!(
        log.contains("dbflux-store.passphrase"),
        "the refusal names the credential it found: {log}"
    );
    assert!(
        !daemon.socket_path().exists() && !daemon.operator_socket_path().exists(),
        "a refused startup leaves no socket behind"
    );
    drop(credentials);
    drop(scratch);
}

#[test]
fn a_daemon_without_a_credential_starts_with_the_store_locked() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let store = store_file_with_entry(scratch.path(), "p-1", "v");
    let uid = current_uid();

    let mut daemon = DaemonProcess::start_serving(
        &[(uid, AGENT_CLIENT_ID)],
        seed_trusted_client,
        &[],
        &format!("store_path = \"{}\"\n", store.to_string_lossy()),
    );

    daemon.send_sigterm();
    let status = daemon.wait_for_exit();
    assert!(status.success(), "a locked store must not stop the daemon");
    drop(scratch);
}

#[test]
fn a_daemon_with_a_forbidden_value_source_refuses_to_start() {
    let uid = current_uid();

    let mut daemon = DaemonProcess::start_configured(
        &[(uid, AGENT_CLIENT_ID)],
        |runtime| {
            seed_trusted_client(runtime);
            seed_profile_with_password(runtime, PasswordSource::Env);
        },
        &[],
        "",
    );

    let status = daemon.wait_for_exit();
    assert!(
        !status.success(),
        "daemon mode refuses env, dotenv and file value sources (C5)"
    );
    let log = daemon.stderr_log();
    assert!(log.contains("env"), "the refusal names the source: {log}");
    assert!(
        log.contains("store-backed"),
        "the refusal names the profile: {log}"
    );
}

// ---------------------------------------------------------------------------
// Agents see the lock through MCP; the credential lifts it (C9', C5)
// ---------------------------------------------------------------------------

/// Calls `connect` for `profile_id` and returns the failure text, whether the
/// transport reported it as an error or as an errored tool result.
async fn connect_failure_text(daemon: &DaemonProcess, profile_id: &str) -> String {
    let client = daemon
        .connect(client_info("an-agent-that-reaches-the-vps"))
        .await
        .expect("the handshake completes");

    let mut arguments = serde_json::Map::new();
    arguments.insert(
        "connection_id".to_string(),
        serde_json::Value::String(profile_id.to_string()),
    );
    let result = client
        .peer()
        .call_tool(CallToolRequestParams::new("connect").with_arguments(arguments))
        .await;

    let text = match result {
        Err(error) => match error {
            rmcp::ServiceError::McpError(data) => data.message.to_string(),
            other => other.to_string(),
        },
        Ok(result) => {
            let mut text = format!("is_error={:?} ", result.is_error);
            for content in &result.content {
                if let Some(text_content) = content.as_text() {
                    text.push_str(&text_content.text);
                }
            }
            text
        }
    };
    client
        .cancel()
        .await
        .expect("the MCP session cancels after the tool call");
    text
}

#[tokio::test]
async fn a_locked_store_answers_secrets_locked_over_the_agent_socket() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let uid = current_uid();
    let store_path = scratch.path().join("store.db");
    let mut profile_id = String::new();

    let daemon = DaemonProcess::start_serving(
        &[(uid, AGENT_CLIENT_ID)],
        |runtime| {
            seed_trusted_client(runtime);
            profile_id = seed_profile_with_password(runtime, PasswordSource::Store);
            store_file_with_entry(scratch.path(), &profile_id, "the-entry-secret");
        },
        &[],
        &format!("store_path = \"{}\"\n", store_path.to_string_lossy()),
    );

    let failure = connect_failure_text(&daemon, &profile_id).await;
    assert!(
        failure.contains("secrets_locked"),
        "the agent must see the typed refusal, got: {failure}"
    );

    daemon.send_sigterm();
    drop(scratch);
}

#[tokio::test]
async fn a_daemon_with_the_unit_credential_unlocks_and_resolves_the_entry() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let credentials = credentials_directory(UNIT_PASSPHRASE);
    let uid = current_uid();
    let store_path = scratch.path().join("store.db");
    let mut profile_id = String::new();

    let daemon = DaemonProcess::start_serving(
        &[(uid, AGENT_CLIENT_ID)],
        |runtime| {
            seed_trusted_client(runtime);
            profile_id = seed_profile_with_password(runtime, PasswordSource::Store);
            verify_the_server(runtime, &profile_id);
            store_file_with_entry(scratch.path(), &profile_id, "the-entry-secret");
        },
        &[(
            "CREDENTIALS_DIRECTORY".to_string(),
            credentials.path().to_string_lossy().into_owned(),
        )],
        &format!(
            "auto_unlock = \"physical-tpm\"\nstore_path = \"{}\"\n",
            store_path.to_string_lossy()
        ),
    );

    // With the store unlocked the password resolves; the connection then fails
    // at the TCP attempt, because the profile points at a port nothing listens
    // on. That is the observable difference from the locked refusal above.
    let failure = connect_failure_text(&daemon, &profile_id).await;
    assert!(
        !failure.contains("secrets_locked"),
        "the unlocked store must resolve the entry, got: {failure}"
    );
    assert!(
        failure.contains("Connection refused at 127.0.0.1:1"),
        "the connection must have passed value resolution and failed at the TCP \
         attempt, got: {failure}"
    );

    daemon.send_sigterm();
    drop(credentials);
    drop(scratch);
}

/// Gives the seeded profile the one mode the daemon's strict egress gate
/// lets through (C1'), so a connection that passes value resolution fails at
/// the dial, where the tests below look for it.
fn verify_the_server(runtime: &StorageRuntime, profile_id: &str) {
    let configs = runtime.connection_profiles().driver_configs();
    let mut config = configs
        .get_for_profile(profile_id)
        .expect("read the driver config")
        .expect("the seeded profile has a driver config");
    config.ssl_mode = "verify-full".to_string();
    configs.upsert(&config).expect("update the driver config");
}

#[tokio::test]
async fn a_profile_with_the_default_ssl_mode_is_refused_by_the_strict_gate_naming_the_mode() {
    let scratch = tempfile::tempdir().expect("create the scratch directory");
    let credentials = credentials_directory(UNIT_PASSPHRASE);
    let uid = current_uid();
    let store_path = scratch.path().join("store.db");
    let mut profile_id = String::new();

    let daemon = DaemonProcess::start_serving(
        &[(uid, AGENT_CLIENT_ID)],
        |runtime| {
            seed_trusted_client(runtime);
            profile_id = seed_profile_with_password(runtime, PasswordSource::Store);
            store_file_with_entry(scratch.path(), &profile_id, "the-entry-secret");
        },
        &[(
            "CREDENTIALS_DIRECTORY".to_string(),
            credentials.path().to_string_lossy().into_owned(),
        )],
        &format!(
            "auto_unlock = \"physical-tpm\"\nstore_path = \"{}\"\n",
            store_path.to_string_lossy()
        ),
    );

    // The profile never asked to verify the server, so it connects with the
    // driver's default mode, `prefer`: the daemon refuses it before the dial.
    let failure = connect_failure_text(&daemon, &profile_id).await;
    assert!(
        failure.contains("verify-full") && failure.contains("'prefer'"),
        "the strict gate names the mode it refused: {failure}"
    );
    assert!(
        !failure.contains("Connection refused"),
        "the refusal comes before the dial: {failure}"
    );

    daemon.send_sigterm();
    drop(credentials);
    drop(scratch);
}
