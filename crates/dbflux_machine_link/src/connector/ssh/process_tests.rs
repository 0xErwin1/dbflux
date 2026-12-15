//! Runs the real [`SshConnector`] against a stand-in `ssh` script, so process
//! spawning, the cleared environment, stderr capture and the exit report are
//! exercised without a server.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt as _;

use super::*;
use crate::client::{ClientConfig, OperatorClient};
use crate::test_support::sample_machine;

const HELLO_REPLY: &str = r#"{"id":1,"type":"hello","protocol_version":2,"server_version":"stand-in","session_nonce":"n1","capabilities":["sessions"]}"#;

fn stand_in(directory: &Path, body: &str) -> PathBuf {
    let path = directory.join("ssh");
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write the script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod");
    path
}

#[tokio::test]
async fn the_spawned_process_gets_the_exact_argv_a_clean_environment_and_speaks_the_protocol() {
    let directory = tempfile::tempdir().expect("temp dir");
    let log = directory.path().join("seen");
    let program = stand_in(
        directory.path(),
        &format!(
            "printf '%s\\n' \"$@\" > {log}.args\nenv > {log}.env\nread line\nprintf '%s\\n' '{HELLO_REPLY}'\ncat > /dev/null",
            log = log.display()
        ),
    );
    let machine = sample_machine();
    let pin = directory.path().join("pin.known_hosts");

    let transport = SshConnector::with_program(program)
        .open(&machine, &pin)
        .await
        .expect("spawn");
    let (client, hello) =
        OperatorClient::connect(transport.reader, transport.writer, &ClientConfig::default())
            .await
            .expect("handshake through the process");

    assert_eq!(hello.server_version, "stand-in");
    drop(client);
    let seen: Vec<String> = fs::read_to_string(format!("{}.args", log.display()))
        .expect("args")
        .lines()
        .map(str::to_string)
        .collect();
    let expected: Vec<String> = ssh_argv(&machine, &pin)
        .iter()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    assert_eq!(seen, expected);

    let environment = fs::read_to_string(format!("{}.env", log.display())).expect("env");
    let names: Vec<&str> = environment
        .lines()
        .filter_map(|line| line.split('=').next())
        .collect();
    for name in &names {
        assert!(
            INHERITED_VARIABLES.contains(name)
                || ["LC_ALL", "PWD", "SHLVL", "_", "OLDPWD"].contains(name),
            "unexpected variable {name} reached ssh"
        );
    }
    assert!(environment.lines().any(|line| line == "LC_ALL=C"));
}

#[tokio::test]
async fn a_process_that_ends_reports_its_exit_status_and_stderr() {
    let directory = tempfile::tempdir().expect("temp dir");
    let program = stand_in(
        directory.path(),
        "echo 'Host key verification failed.' >&2\nexit 255",
    );
    let machine = sample_machine();

    let transport = SshConnector::with_program(program)
        .open(&machine, &directory.path().join("pin"))
        .await
        .expect("spawn");
    let report = transport.process.finish().await.expect("a report");

    assert_eq!(report.code, Some(255));
    assert_eq!(report.stderr, "Host key verification failed.\n");
}

#[tokio::test]
async fn a_program_that_does_not_exist_is_a_spawn_error() {
    let machine = sample_machine();

    let error = SshConnector::with_program(PathBuf::from("/nonexistent/ssh"))
        .open(&machine, Path::new("/pin"))
        .await
        .err()
        .expect("cannot spawn");

    assert!(!error.is_empty());
}
