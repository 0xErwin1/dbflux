//! Runs the real [`SshConnector`] against a stand-in `ssh` script, so process
//! spawning, the cleared environment, stderr capture and the exit report are
//! exercised without a server.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt as _;

use super::super::*;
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
    assert_eq!(
        hello.server_id, None,
        "a server that predates server_id sends none"
    );
    drop(client);
    let seen: Vec<String> = fs::read_to_string(format!("{}.args", log.display()))
        .expect("args")
        .lines()
        .map(str::to_string)
        .collect();
    let expected: Vec<String> = ssh_argv(&machine, &pin)
        .expect("safe paths")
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

#[tokio::test]
async fn ssh_gets_the_verified_pin_bytes_through_a_quoted_path_even_in_a_directory_with_a_space() {
    use crate::host_key::{HostKey, blob_for_tests};
    use crate::test_support::{FakeKeyring, new_pin_store};

    let directory = tempfile::tempdir().expect("temp dir");
    let pins = new_pin_store(
        directory.path().join("Application Support/pins"),
        FakeKeyring::new(),
    );
    let key = HostKey::from_base64(&blob_for_tests([1; 32])).expect("key");
    let machine = sample_machine();
    pins.write(&machine, &key).expect("pin");
    let machine = machine.with_pin(key.fingerprint());
    let verified = pins.verify(&machine).expect("verified");
    let verified_bytes = fs::read(verified.path()).expect("read");

    // A process that can write only the pin file swaps it after the check
    // and before `ssh` starts.
    fs::write(pins.pin_path(machine.id()), "attacker ssh-ed25519 AAAA\n").expect("swap");

    let log = directory.path().join("seen");
    let program = stand_in(
        directory.path(),
        &format!(
            "for argument in \"$@\"; do\ncase \"$argument\" in\nUserKnownHostsFile=*) value=${{argument#UserKnownHostsFile=}}; value=${{value%\\\"}}; value=${{value#\\\"}}; printf '%s' \"$value\" > {log}.path; cat \"$value\" > {log}.bytes;;\nesac\ndone",
            log = log.display()
        ),
    );
    let transport = SshConnector::with_program(program)
        .open(&machine, verified.path())
        .await
        .expect("spawn");
    transport.process.finish().await.expect("a report");

    let seen_path = fs::read_to_string(format!("{}.path", log.display())).expect("path");
    assert_eq!(seen_path, verified.path().to_string_lossy());
    assert!(seen_path.contains("Application Support"));
    assert_eq!(
        fs::read(format!("{}.bytes", log.display())).expect("bytes"),
        verified_bytes
    );
}

#[tokio::test]
async fn a_pin_path_openssh_would_expand_is_refused_before_ssh_starts() {
    let directory = tempfile::tempdir().expect("temp dir");
    let marker = directory.path().join("started");
    let program = stand_in(directory.path(), &format!("touch {}", marker.display()));

    let error = SshConnector::with_program(program)
        .open(&sample_machine(), Path::new("/pins/%d/known_hosts"))
        .await
        .err()
        .expect("refused");

    assert!(error.contains("pin file"), "{error}");
    assert!(!marker.exists(), "ssh was never started");
}
