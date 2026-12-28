//! A stopping daemon leaves no SSM tunnel behind (S7): the real binary, a fake
//! `aws` whose plugin ignores the request to close and whose database never
//! answers, and a temporary `HOME`. Nothing reaches a network or a real
//! `~/.aws`.

#![cfg(all(target_os = "linux", feature = "aws", feature = "postgres"))]
#![expect(
    clippy::expect_used,
    reason = "the fixture aborts when the daemon, its socket or the fake CLI cannot be set up"
)]

mod support;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use dbflux_core::auth::aws_profile_uuid;
use dbflux_core::{AccessKind, ConnectionProfile, DbConfig};
use serde_json::{Value, json};
use support::{DaemonProcess, current_uid, other_uid};

const PLUGIN_PORT: &str = "DBFLUX_FAKE_PLUGIN_PORT";
const PLUGIN_STATE: &str = "DBFLUX_FAKE_PLUGIN_STATE";
const BOUND: Duration = Duration::from_secs(20);
/// The longest an orphaned fake plugin lives.
const PLUGIN_LIFE: Duration = Duration::from_secs(60);
const CONFIG: &str = "[profile team]\nsso_session = corp\nsso_account_id = 111122223333\n\
    sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
    sso_start_url = https://fake-org.awsapps.com/start\n";
/// The SDK's name for the token of the session `corp`: the SHA-1 of its name.
const TOKEN_FILE: &str = "ee0bfd2552fbd840c02cc48b6e823320543c450f.json";
const VALID: &str = r#"{"accessToken":"fake-token","expiresAt":"2999-01-01T00:00:00Z"}"#;

/// The plugin, when this process was started as one by the fake CLI: it takes
/// the daemon's connection and never answers it. It inherits an ignored SIGINT
/// from the shell that started it.
#[test]
fn fake_plugin() {
    let (Ok(port), Some(state)) = (std::env::var(PLUGIN_PORT), std::env::var_os(PLUGIN_STATE))
    else {
        return;
    };
    std::thread::spawn(|| {
        std::thread::sleep(PLUGIN_LIFE);
        std::process::exit(1);
    });
    let port: u16 = port.parse().expect("a port");
    let listener = TcpListener::bind(("127.0.0.1", port)).expect("bind the tunnel's port");
    let mut held = Vec::new();
    for client in listener.incoming().flatten() {
        held.push(client);
        std::fs::write(PathBuf::from(&state).join("dialled"), "yes").expect("record it");
    }
}

/// A `HOME` with a signed-in SSO session and a fake `aws` in `bin`.
fn home() -> tempfile::TempDir {
    let scratch = tempfile::tempdir().expect("a temporary HOME");
    let home = scratch.path();
    for directory in [".aws/sso/cache", "bin", "state"] {
        std::fs::create_dir_all(home.join(directory)).expect("a directory");
    }
    std::fs::write(home.join(".aws/config"), CONFIG).expect("the config");
    std::fs::write(home.join(".aws/sso/cache").join(TOKEN_FILE), VALID).expect("the token");

    let script = home.join("bin/aws");
    std::fs::write(
        &script,
        format!(
            r#"#!/bin/sh
state='{state}'
trap '' INT
echo $$ > "$state/group"
params=
while [ $# -gt 0 ]; do
  [ "$1" = --parameters ] && params=$2
  shift
done
port=$(printf '%s' "$params" | sed 's/.*"localPortNumber":\["\([0-9]*\)".*/\1/')
{PLUGIN_PORT}=$port {PLUGIN_STATE}="$state" LD_LIBRARY_PATH='{libraries}' \
  '{binary}' --exact fake_plugin &
wait
"#,
            state = home.join("state").display(),
            libraries = std::env::var("LD_LIBRARY_PATH").unwrap_or_default(),
            binary = std::env::current_exe().expect("this test binary").display(),
        ),
    )
    .expect("the script");
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).expect("executable");
    scratch
}

fn environment(home: &Path) -> Vec<(String, String)> {
    let inherited = std::env::var("PATH").unwrap_or_default();
    [
        ("HOME", home.display().to_string()),
        (
            "PATH",
            format!("{}:{inherited}", home.join("bin").display()),
        ),
        (
            "AWS_CONFIG_FILE",
            home.join(".aws/config").display().to_string(),
        ),
        (
            "AWS_SHARED_CREDENTIALS_FILE",
            home.join(".aws/credentials").display().to_string(),
        ),
        ("AWS_EC2_METADATA_DISABLED", "true".to_string()),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value))
    .collect()
}

fn ssm_profile() -> ConnectionProfile {
    let auth = aws_profile_uuid("aws-sso", "team");
    let mut profile = ConnectionProfile::new("orders", DbConfig::default_postgres());
    if let DbConfig::Postgres { host, ssl_mode, .. } = &mut profile.config {
        *host = "db.internal".to_string();
        *ssl_mode = Some("verify-full".to_string());
    }
    profile.save_password = false;
    profile.auth_profile_id = Some(auth);
    profile.access_kind = Some(AccessKind::Managed {
        provider: "aws-ssm".to_string(),
        params: [
            ("instance_id", "i-0123456789abcdef0".to_string()),
            ("region", "us-east-1".to_string()),
            ("remote_port", "5432".to_string()),
            ("auth_profile_id", auth.to_string()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect(),
    });
    profile
}

/// One line of the operator channel, sent and, when `answered`, read back.
fn frame(stream: &mut BufReader<UnixStream>, value: &Value, answered: bool) -> Value {
    let mut line = serde_json::to_vec(value).expect("a frame");
    line.push(b'\n');
    stream.get_mut().write_all(&line).expect("write the frame");
    if !answered {
        return Value::Null;
    }
    let mut reply = String::new();
    stream.read_line(&mut reply).expect("the daemon answers");
    serde_json::from_str(&reply).expect("a JSON answer")
}

fn group_runs(group: &str) -> bool {
    std::fs::read_dir("/proc")
        .expect("/proc")
        .flatten()
        .filter_map(|process| std::fs::read_to_string(process.path().join("stat")).ok())
        .any(|stat| {
            stat.rsplit_once(')').is_some_and(|(_, after_name)| {
                let mut fields = after_name.split_whitespace();
                fields.next() != Some("Z") && fields.nth(1) == Some(group)
            })
        })
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + BOUND;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_stopping_daemon_kills_a_plugin_that_ignores_the_request_to_close() {
    let home = home();
    let state = home.path().join("state");
    let profile = ssm_profile();
    let profile_id = profile.id.to_string();
    let uid = current_uid();
    let mut daemon = DaemonProcess::start_with(
        &[(other_uid(uid), "somebody-else")],
        uid,
        |runtime| {
            dbflux_app::config_loader::save_profile_at(runtime.dbflux_db_path(), &profile)
                .expect("seed the profile");
        },
        &environment(home.path()),
        "",
    );
    daemon.wait_for_operator_socket();

    let socket = UnixStream::connect(daemon.operator_socket_path()).expect("the operator socket");
    socket.set_read_timeout(Some(BOUND)).expect("a timeout");
    let mut operator = BufReader::new(socket);
    let hello = frame(
        &mut operator,
        &json!({"id": 1, "op": "hello", "protocol_version": 2, "client_name": "test",
            "capabilities": ["sessions"]}),
        true,
    );
    let nonce = hello["session_nonce"].clone();
    let opened = frame(
        &mut operator,
        &json!({"id": 2, "sequence": 1, "session_nonce": nonce,
            "op": "open_session", "profile_id": profile_id}),
        true,
    );
    let session = opened["session_id"].clone();
    assert!(session.is_string(), "{opened} {}", daemon.stderr_log());
    frame(
        &mut operator,
        &json!({"id": 3, "sequence": 2, "session_nonce": nonce,
            "op": "browse_schema", "session_id": session}),
        false,
    );
    wait_until("the driver never dialled through the tunnel", || {
        state.join("dialled").exists()
    });
    let group = std::fs::read_to_string(state.join("group")).expect("the CLI's group");
    let group = group.trim();
    assert!(group_runs(group), "the tunnel is not running");

    daemon.send_sigterm();
    let status = daemon.wait_for_exit_within(BOUND);

    assert!(status.success(), "{status} {}", daemon.stderr_log());
    wait_until("the tunnel outlived the daemon", || !group_runs(group));
}
