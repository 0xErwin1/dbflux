//! The desktop's tunnel against a fake `aws`, in a child process whose `PATH`
//! starts with it. The fake execs this test binary as the plugin.

#![cfg(unix)]
#![expect(clippy::expect_used, clippy::panic, reason = "test fixture")]

use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

const HOME_MARKER: &str = "DBFLUX_TEST_DESKTOP_SSM_HOME";
const PLUGIN_PORT: &str = "DBFLUX_FAKE_PLUGIN_PORT";
const LIMIT: Duration = Duration::from_secs(60);

#[test]
fn fake_plugin() {
    let Ok(port) = std::env::var(PLUGIN_PORT) else {
        return;
    };
    std::thread::spawn(|| {
        std::thread::sleep(LIMIT);
        std::process::exit(1);
    });
    let port: u16 = port.parse().expect("a port");
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("bind");
    for client in listener.incoming() {
        drop(client);
    }
}

fn run_isolated() {
    let home = tempfile::tempdir().expect("scratch");
    let binary = std::env::current_exe().expect("this test binary");
    let script = home.path().join("aws");
    let state = home.path().display();
    std::fs::write(
        &script,
        format!(
            r#"#!/bin/sh
echo $$ > '{state}/pid'
printf '%s\n' "$@" > '{state}/args'
echo "$AWS_PROFILE $AWS_REGION" > '{state}/env'
params=
while [ $# -gt 0 ]; do
  [ "$1" = --parameters ] && params=$2
  shift
done
port=$(printf '%s' "$params" | sed 's/.*"localPortNumber":\["\([0-9]*\)".*/\1/')
{PLUGIN_PORT}=$port exec '{binary}' --exact fake_plugin
"#,
            binary = binary.display(),
        ),
    )
    .expect("the script");
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).expect("executable");

    let path = format!(
        "{}:{}",
        home.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mut child = Command::new(&binary)
        .args(["--exact", "a_local_tunnel_starts_the_cli_as_before"])
        .env("PATH", path)
        .env(HOME_MARKER, home.path())
        .spawn()
        .expect("run the isolated test");
    let deadline = Instant::now() + LIMIT;
    loop {
        if let Some(status) = child.try_wait().expect("wait") {
            assert!(status.success(), "the isolated test failed: {status}");
            return;
        }
        if Instant::now() >= deadline {
            child.kill().expect("stop the test");
            child.wait().expect("reap the test");
            panic!("the isolated test did not end");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_local_tunnel_starts_the_cli_as_before() {
    let Some(home) = std::env::var_os(HOME_MARKER).map(PathBuf::from) else {
        run_isolated();
        return;
    };
    let read = |file: &str| std::fs::read_to_string(home.join(file)).expect("recorded");

    let tunnel = dbflux_ssm::SsmTunnelFactory::new(Some("team".to_string()))
        .start("i-0123456789abcdef0", "us-east-1", "db.internal", 5432)
        .expect("the tunnel starts");

    let port = tunnel.local_port();
    let mut arguments: Vec<String> = read("args").lines().map(str::to_string).collect();
    let parameters: serde_json::Value =
        serde_json::from_str(&arguments.remove(7)).expect("JSON parameters");
    assert_eq!(
        parameters,
        serde_json::json!({
            "host": ["db.internal"],
            "portNumber": ["5432"],
            "localPortNumber": [port.to_string()],
        })
    );
    assert_eq!(
        arguments,
        [
            "ssm",
            "start-session",
            "--target",
            "i-0123456789abcdef0",
            "--document-name",
            "AWS-StartPortForwardingSessionToRemoteHost",
            "--parameters",
            "--region",
            "us-east-1",
        ]
    );
    assert_eq!(read("env").trim(), "team us-east-1");

    let process = PathBuf::from("/proc").join(read("pid").trim());
    drop(tunnel);
    assert!(
        !cfg!(target_os = "linux") || !process.exists(),
        "dropping the tunnel left the CLI running"
    );
}
