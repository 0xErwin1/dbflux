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
