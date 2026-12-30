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

    // A valid operator Hello on the agent socket is not an operator session:
    // the agent socket refuses it, never answering an operator reply.
    let mut stream = std::os::unix::net::UnixStream::connect(daemon.socket_path())
        .expect("connect to the agent socket");
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .expect("bound the wait");
    let frame = concat!(
        r#"{"id":1,"op":"hello","protocol_version":2,"client_name":"desktop","#,
        r#""capabilities":["driver_tunnel","sessions","typed_confirmation"]}"#,
        "\n"
    );
    std::io::Write::write_all(&mut stream, frame.as_bytes()).expect("send the frame");
    std::io::Write::flush(&mut stream).expect("flush");
    stream
        .shutdown(std::net::Shutdown::Write)
        .expect("end the request");
    let mut reply = String::new();
    std::io::Read::read_to_string(&mut stream, &mut reply).expect("the daemon closes");
    refuse_operator_reply(&reply);
}

/// No line of an agent's reply is an operator protocol reply: those carry a
/// `type` tag and a hello also a session nonce.
fn refuse_operator_reply(reply: &str) {
    for line in reply.lines().filter(|line| !line.trim().is_empty()) {
        let parsed: Result<serde_json::Value, _> = serde_json::from_str(line);
        assert!(parsed.is_ok(), "the reply is JSON: {line}");
        let Ok(value) = parsed else {
            return;
        };
        assert!(
            value.get("type").is_none(),
            "an operator reply reached the agent socket: {line}"
        );
        assert!(
            !line.contains("session_nonce"),
            "an operator hello reached the agent socket: {line}"
        );
    }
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
        // Tests of a crate may call the stores to prove they are hidden; only
        // the test item is skipped, never the rest of the file.
        let source = without_test_items(&source);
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

#[test]
fn an_operator_reply_is_refused() {
    let operator_hello = r#"{"type":"hello","id":0,"session_nonce":"x"}"#;
    let refused = std::panic::catch_unwind(|| refuse_operator_reply(operator_hello));
    assert!(refused.is_err(), "an operator reply must be refused");
}

/// Removes each `#[cfg(test)]` item from a source, keeping production code
/// that follows it.
fn without_test_items(source: &str) -> String {
    let lines: Vec<&str> = source.lines().collect();
    let mut kept = Vec::new();
    let mut index = 0;
    while index < lines.len() {
        let Some(line) = lines.get(index).copied() else {
            break;
        };
        if line.trim() != "#[cfg(test)]" {
            kept.push(line);
            index += 1;
            continue;
        }
        let mut item = index + 1;
        while item < lines.len()
            && lines
                .get(item)
                .is_some_and(|line| line.trim_start().starts_with("#["))
        {
            item += 1;
        }
        let Some(declaration) = lines.get(item).copied() else {
            break;
        };
        let trimmed = declaration.trim_start();
        if trimmed.starts_with("mod tests;") {
            index = item + 1;
            continue;
        }
        if trimmed.contains('{') {
            index = after_block(&lines, item);
            continue;
        }
        index = item + 1;
    }
    kept.join("\n")
}

/// The line after the brace block that starts at `start`, ignoring braces in
/// strings, characters and comments.
fn after_block(lines: &[&str], start: usize) -> usize {
    let mut depth = 0i32;
    let mut opened = false;
    for (offset, line) in lines.iter().enumerate().skip(start) {
        let mut chars = line.chars().peekable();
        let mut in_string = false;
        let mut in_char = false;
        let mut escaped = false;
        while let Some(character) = chars.next() {
            if escaped {
                escaped = false;
                continue;
            }
            if in_string || in_char {
                if character == '\\' {
                    escaped = true;
                } else if in_string && character == '"' {
                    in_string = false;
                } else if in_char && character == '\'' {
                    in_char = false;
                }
                continue;
            }
            match character {
                '/' if chars.peek() == Some(&'/') => break,
                '"' => in_string = true,
                '\'' => in_char = true,
                '{' => {
                    depth += 1;
                    opened = true;
                }
                '}' => depth -= 1,
                _ => {}
            }
        }
        if opened && depth <= 0 {
            return offset + 1;
        }
    }
    lines.len()
}

#[test]
fn production_code_after_a_test_module_is_still_checked() {
    let source = "#[cfg(test)]
mod tests {
    fn test_store() {
        secret_stores();
    }
}
pub fn after() {
    secret_stores();
}
";
    let checked = without_test_items(source);
    assert!(
        checked.contains("pub fn after()") && checked.contains("secret_stores();"),
        "{checked}"
    );
    assert_eq!(checked.matches("fn test_store").count(), 0, "{checked}");
}
