#![cfg(unix)]
//! The forwarder an agent's SSH key runs, against the real daemon (C2', C3, S6).
//!
//! `restrict,command="dbflux-agent"` is what an agent's key runs, so this test
//! runs the forwarder binary exactly as that forced command would and speaks MCP
//! on its stdio. What makes it pass is the whole chain: the forwarder's two-way
//! copy, the daemon's kernel-uid identity check, and the governance stack in the
//! daemon's own `dbflux.db`.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "forwarder acceptance harness: a failed temp directory, daemon start or forwarder \
              start means the test cannot run, and aborting is the intended signal"
)]

mod support;

use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tokio::process::{Child, Command};

use support::{
    AGENT_CLIENT_ID, DaemonProcess, client_info, current_uid, forwarder_binary, seed_trusted_client,
};

fn wait_for_exit(child: &mut Child) -> ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        match child.try_wait().expect("poll dbflux-agent") {
            Some(status) => return status,
            None if Instant::now() >= deadline => {
                child.start_kill().expect("stop the forwarder");
                panic!("the forwarder did not exit within 20s");
            }
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

#[tokio::test]
async fn the_forwarder_carries_an_mcp_session_to_the_daemon() {
    let Some(forwarder) = forwarder_binary() else {
        return;
    };
    let uid = current_uid();
    let daemon = DaemonProcess::start(&[(uid, AGENT_CLIENT_ID)], seed_trusted_client);

    let mut child = Command::new(forwarder)
        .arg("--socket")
        .arg(daemon.socket_path())
        .arg("--dev")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start dbflux-agent as the forced command would");

    let stdin = child.stdin.take().expect("the forwarder's stdin");
    let stdout = child.stdout.take().expect("the forwarder's stdout");

    // MCP over the forwarder's stdio: the handshake and the tool catalog come
    // from the daemon on the other side of the agent socket.
    let client = rmcp::serve_client(
        client_info("an-agent-behind-the-forced-command"),
        (stdout, stdin),
    )
    .await
    .expect("the MCP handshake travels through the forwarder");

    let tools = client
        .peer()
        .list_all_tools()
        .await
        .expect("tools/list through the forwarder");
    assert!(
        tools.len() >= 30,
        "the daemon's whole tool catalog arrives through the forwarder, got {}",
        tools.len()
    );

    // The identity the daemon served is the one it derived from this uid: the
    // forwarder carries no client id, and a client-sent one changes nothing.
    let info = client
        .peer_info()
        .expect("the handshake negotiated server info")
        .clone();
    assert!(
        info.capabilities.tools.is_some(),
        "the daemon advertises the tools capability through the forwarder"
    );

    client.cancel().await.ok();

    let status = wait_for_exit(&mut child);
    assert_eq!(
        status.code(),
        Some(0),
        "the forwarder ends cleanly when its client hangs up"
    );
}
