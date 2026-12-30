#![cfg(unix)]
//! The daemon as an operator runs it: `dbflux-server daemon` (C2', C3, C10).
//!
//! These tests start the real binary, with its own `dbflux.db` and its own agent
//! socket, and talk to it as an agent does. What they observe is what an operator
//! can check afterwards: the MCP protocol over the socket, the rows in the
//! daemon's own audit table, and a refused connection that is closed without a
//! frame.

// The restriction lints (`expect_used`, `panic`) do not fire inside `#[test]`
// functions, which is where every check in this file lives.

mod support;

use dbflux_storage::bootstrap::StorageRuntime;
use support::{
    AGENT_CLIENT_ID, DaemonProcess, client_info, current_uid, other_uid, seed_trusted_client,
    trusted_clients,
};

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
        !tools
            .iter()
            .any(|tool| tool.name.contains("sso") || tool.name.contains("login")),
        "signing in is an operator's operation; no agent tool offers it"
    );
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

    for attempt in 1..=2 {
        daemon.refuse_once();

        let refusals = daemon.wait_for_refusals(attempt);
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

// ---------------------------------------------------------------------------
// External RPC providers are off in daemon mode (C6, F9)
// ---------------------------------------------------------------------------

/// Registers one RPC service in the daemon's own database, the way the desktop
/// does.
#[expect(
    clippy::expect_used,
    reason = "a fixture that cannot register its service cannot run the test"
)]
fn seed_rpc_service(runtime: &StorageRuntime, socket_id: &str, kind: &str, enabled: bool) {
    let mut service =
        dbflux_storage::repositories::services::ServiceDto::new(socket_id.to_string());
    service.service_kind = kind.to_string();
    service.enabled = enabled;
    service.command = Some("/usr/bin/true".to_string());
    runtime
        .services()
        .upsert(&service)
        .expect("register the RPC service");
}

#[test]
fn an_enabled_rpc_auth_or_secret_provider_refuses_the_daemon_start() {
    for kind in ["auth_provider", "secret_provider"] {
        let uid = current_uid();
        let mut daemon = DaemonProcess::start_configured(
            &[(uid, AGENT_CLIENT_ID)],
            |runtime| {
                seed_trusted_client(runtime);
                seed_rpc_service(runtime, "external-provider", kind, true);
            },
            &[],
            "",
        );

        let status = daemon.wait_for_exit();
        assert!(!status.success(), "{kind}: the daemon must refuse to start");
        let log = daemon.stderr_log();
        assert!(
            log.contains("external-provider") && log.contains("daemon mode"),
            "{kind}: the refusal names the service and the mode: {log}"
        );
        assert!(
            !daemon.socket_path().exists(),
            "{kind}: a refused start leaves no socket behind"
        );
    }
}

#[test]
fn a_disabled_rpc_provider_and_an_rpc_driver_do_not_stop_the_daemon() {
    let uid = current_uid();
    let daemon = DaemonProcess::start_serving(
        &[(uid, AGENT_CLIENT_ID)],
        |runtime| {
            seed_trusted_client(runtime);
            seed_rpc_service(runtime, "off-provider", "secret_provider", false);
            seed_rpc_service(runtime, "some-driver", "driver", true);
        },
        &[],
        "",
    );

    assert!(daemon.is_running(), "{}", daemon.stderr_log());
}

/// The value of a stored secret is read through `SecretStoreSource`, which a
/// server offers only in the driver requests of its operator socket.
#[tokio::test]
async fn an_agent_has_no_way_to_read_a_stored_value() {
    let uid = current_uid();
    let daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);
    let client = daemon
        .connect(client_info("an-agent"))
        .await
        .expect("an authorized peer completes the MCP handshake");

    let tools = client.peer().list_all_tools().await.expect("tools/list");
    for tool in &tools {
        let name = tool.name.to_ascii_lowercase();
        assert!(
            !name.contains("secret") && !name.contains("get_value"),
            "no agent tool reads a stored value: {name}"
        );
    }
    client.cancel().await.ok();

    // An operator's frame on the agent socket is not an MCP message.
    let mut stream = std::os::unix::net::UnixStream::connect(daemon.socket_path())
        .expect("connect to the agent socket");
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .expect("bound the wait");
    let frame = concat!(
        r#"{"id":1,"sequence":1,"op":"driver_request","session_id":"x","body":"#,
        r#"{"SecretStore":{"GetValue":{"store_id":"secrets-manager","name":"a","version":null}}}}"#,
        "\n"
    );
    std::io::Write::write_all(&mut stream, frame.as_bytes()).expect("send the frame");
    std::io::Write::flush(&mut stream).expect("flush");
    stream
        .shutdown(std::net::Shutdown::Write)
        .expect("end the request");
    let mut reply = String::new();
    std::io::Read::read_to_string(&mut stream, &mut reply).expect("the daemon closes");
    assert!(!reply.contains("driver_response"), "{reply}");
}

/// The sources an agent's requests and scripts run through name no secret
/// store, so no tool, approval preview or script can reach a value.
#[test]
fn no_code_an_agent_reaches_names_a_secret_store() {
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let agent_crates = [
        "dbflux_mcp_server",
        "dbflux_mcp",
        "dbflux_policy",
        "dbflux_lua",
        "dbflux_app",
        "dbflux_approval",
    ];
    let mut pending: Vec<_> = agent_crates
        .iter()
        .map(|name| crates.join(name).join("src"))
        .collect();
    let server = crates.join("dbflux_server/src");
    for entry in std::fs::read_dir(&server).expect("read the server sources") {
        let path = entry.expect("an entry").path();
        if path.file_name().is_some_and(|name| name == "operator") {
            pending.push(path.join("approval_detail"));
        } else {
            pending.push(path);
        }
    }
    let mut read = 0;

    while let Some(path) = pending.pop() {
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name == "tests") {
                continue;
            }
            for entry in std::fs::read_dir(&path).expect("read a source directory") {
                pending.push(entry.expect("an entry").path());
            }
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read a source file");
        // Tests of a crate may call the stores to prove they are hidden.
        let source = source
            .split("\n#[cfg(test)]\n")
            .next()
            .unwrap_or_default()
            .to_string();
        read += 1;
        for forbidden in [
            "secret_stores(",
            ".secret_store(&",
            ".secret_store(\"",
            "SecretStoreSource",
            "SecretStoreRequest",
            "call_secret_store",
            "dbflux_core::SecretValue",
            "SecretPutRequest",
            "SecretCreateRequest",
        ] {
            assert!(
                !source.contains(forbidden),
                "{} names `{forbidden}`: agents must not reach a secret store; values are read \
                 only through the operator socket",
                path.display()
            );
        }
    }
    assert!(read > 200, "the sources were not found, only {read} files");
}
