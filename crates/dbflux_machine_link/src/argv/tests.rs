use std::path::PathBuf;

use super::*;
use crate::record::{DEFAULT_REMOTE_SOCKET, NewMachine};
use crate::test_support::native_path;

fn machine(identity_file: Option<&str>, port: u16) -> MachineRecord {
    MachineRecord::new(NewMachine {
        display_name: "VPS".to_string(),
        host: "vps.example.com".to_string(),
        port,
        user: "operator".to_string(),
        identity_file: identity_file.map(PathBuf::from),
        remote_socket_path: DEFAULT_REMOTE_SOCKET.to_string(),
    })
    .expect("valid machine")
}

fn build(machine: &MachineRecord, pin_file: &Path) -> Vec<OsString> {
    ssh_argv(machine, pin_file).expect("safe paths")
}

fn as_strings(argv: &[OsString]) -> Vec<String> {
    argv.iter()
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect()
}

fn has_option(argv: &[String], option: &str) -> bool {
    argv.windows(2)
        .any(|pair| pair[0] == "-o" && pair[1] == option)
}

#[test]
fn the_argv_is_exactly_the_hardened_command_line() {
    let argv = build(
        &machine(None, 22),
        Path::new("/data/machine-link/pins/m.known_hosts"),
    );

    let expected: Vec<&str> = vec![
        "-F",
        "/dev/null",
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "GlobalKnownHostsFile=/dev/null",
        "-o",
        "KnownHostsCommand=none",
        "-o",
        "HostKeyAlgorithms=ssh-ed25519",
        "-o",
        "UpdateHostKeys=no",
        "-o",
        "CheckHostIP=no",
        "-o",
        "VerifyHostKeyDNS=no",
        "-o",
        "HashKnownHosts=no",
        "-o",
        "ControlMaster=no",
        "-o",
        "ControlPath=none",
        "-o",
        "ProxyCommand=none",
        "-o",
        "ProxyJump=none",
        "-o",
        "ForwardAgent=no",
        "-o",
        "ForwardX11=no",
        "-o",
        "ClearAllForwardings=yes",
        "-o",
        "PermitLocalCommand=no",
        "-o",
        "PasswordAuthentication=no",
        "-o",
        "KbdInteractiveAuthentication=no",
        "-o",
        "RequestTTY=no",
        "-o",
        "ServerAliveInterval=15",
        "-o",
        "ServerAliveCountMax=3",
        "-o",
        "ConnectTimeout=10",
        "-o",
        "LogLevel=ERROR",
        "-o",
        "UserKnownHostsFile=\"/data/machine-link/pins/m.known_hosts\"",
        "-o",
        "HostName=vps.example.com",
        "-o",
        "Port=22",
        "-o",
        "User=operator",
        "--",
        "vps.example.com",
        "dbflux-agent --socket /run/dbflux/operator.sock",
    ];
    assert_eq!(as_strings(&argv), expected);
}

#[test]
fn every_option_c7_lists_is_set_explicitly() {
    let argv = as_strings(&build(&machine(None, 22), Path::new("/pin")));

    for option in [
        "UserKnownHostsFile=\"/pin\"",
        "GlobalKnownHostsFile=/dev/null",
        "KnownHostsCommand=none",
        "StrictHostKeyChecking=yes",
        "HostKeyAlgorithms=ssh-ed25519",
        "UpdateHostKeys=no",
        "CheckHostIP=no",
        "VerifyHostKeyDNS=no",
        "ControlMaster=no",
        "ControlPath=none",
        "ProxyCommand=none",
        "ForwardAgent=no",
        "ForwardX11=no",
        "ClearAllForwardings=yes",
        "PermitLocalCommand=no",
        "BatchMode=yes",
    ] {
        assert!(has_option(&argv, option), "missing -o {option}");
    }
    assert_eq!(&argv[..2], ["-F", "/dev/null"]);
}

#[test]
fn no_jump_host_is_ever_configured() {
    let argv = as_strings(&build(&machine(None, 22), Path::new("/pin")));

    assert!(has_option(&argv, "ProxyJump=none"));
    assert!(!argv.iter().any(|argument| argument == "-J"));
}

#[test]
fn a_non_default_port_and_an_identity_file_come_from_the_record() {
    let identity = native_path("/home/me/keys/id_dbflux");
    let argv = as_strings(&build(&machine(Some(&identity), 2222), Path::new("/pin")));

    for option in [
        "Port=2222",
        "IdentitiesOnly=yes",
        &format!("IdentityFile=\"{identity}\""),
    ] {
        assert!(has_option(&argv, option), "missing -o {option}");
    }
}

#[test]
fn the_destination_and_the_command_follow_the_option_terminator() {
    let argv = as_strings(&build(&machine(None, 22), Path::new("/pin")));

    let position = argv
        .iter()
        .position(|argument| argument == "--")
        .expect("an option terminator");
    assert_eq!(
        argv[position + 1..],
        [
            "vps.example.com",
            "dbflux-agent --socket /run/dbflux/operator.sock"
        ]
    );
}

/// Asks the installed OpenSSH to parse the exact argv with `-G`, which prints
/// the effective configuration without connecting, and checks that it resolved
/// every hardening option to the value C7 requires. Run with
/// `cargo nextest run -p dbflux_machine_link --run-ignored all`.
#[test]
#[ignore = "needs an OpenSSH client on PATH"]
fn openssh_resolves_the_argv_to_the_hardened_configuration() {
    let directory = tempfile::tempdir().expect("temp dir");
    let pin_file = directory.path().join("pin.known_hosts");
    let mut argv = build(&machine(Some("/nonexistent/id"), 2222), &pin_file);
    argv.insert(0, "-G".into());

    let output = std::process::Command::new("ssh")
        .args(&argv)
        .output()
        .expect("run ssh -G");

    assert!(
        output.status.success(),
        "ssh rejected the argv: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let config = String::from_utf8_lossy(&output.stdout).to_lowercase();
    for expected in [
        "stricthostkeychecking true",
        "batchmode yes",
        "forwardagent no",
        "forwardx11 no",
        "clearallforwardings yes",
        "permitlocalcommand no",
        "controlmaster false",
        "hostkeyalgorithms ssh-ed25519",
        "updatehostkeys false",
        "checkhostip no",
        "verifyhostkeydns false",
        "globalknownhostsfile /dev/null",
        "port 2222",
        "user operator",
        "hostname vps.example.com",
    ] {
        assert!(
            config.lines().any(|line| line == expected),
            "missing `{expected}` in the resolved configuration:\n{config}"
        );
    }
    // `none` values are not printed: the key is absent when it is off.
    for disabled in [
        "controlpath",
        "proxycommand",
        "proxyjump",
        "knownhostscommand",
    ] {
        assert!(
            !config.lines().any(|line| line.starts_with(disabled)),
            "`{disabled}` is set:\n{config}"
        );
    }
    assert!(config.contains(&format!(
        "userknownhostsfile {}",
        pin_file.display().to_string().to_lowercase()
    )));
}

/// The effective configuration `ssh -G` prints for this argv without
/// connecting, or what it said when it rejected the argv.
fn resolved_by_openssh(machine: &MachineRecord, pin_file: &Path) -> Result<Vec<String>, String> {
    let mut argv = build(machine, pin_file);
    argv.insert(0, "-G".into());
    let output = std::process::Command::new("ssh")
        .args(&argv)
        .output()
        .map_err(|error| format!("could not run ssh -G: {error}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_string)
        .collect())
}

#[test]
fn an_identity_file_and_a_pin_path_are_quoted_for_the_ssh_config_parser() {
    let identity = native_path("/opt/keys/op key");
    let argv = as_strings(&build(
        &machine(Some(&identity), 22),
        Path::new("/data/with space/pins/m.known_hosts"),
    ));

    assert!(has_option(&argv, &format!("IdentityFile=\"{identity}\"")));
    assert!(has_option(
        &argv,
        "UserKnownHostsFile=\"/data/with space/pins/m.known_hosts\""
    ));
}

#[test]
#[ignore = "needs an OpenSSH client on PATH"]
fn an_accepted_identity_file_is_usable_by_openssh() {
    let identity = native_path("/opt/keys/op key");

    let lines = resolved_by_openssh(
        &machine(Some(&identity), 22),
        Path::new("/pin/m.known_hosts"),
    )
    .expect("ssh accepts the quoted identity file");

    assert!(
        lines.contains(&format!("identityfile {identity}")),
        "identity file was not resolved to exactly the record's path:\n{lines:#?}"
    );
}

#[test]
#[ignore = "needs an OpenSSH client on PATH"]
fn a_pin_path_with_a_space_is_one_known_hosts_file_for_openssh() {
    let pin = "/home/me/Library/Application Support/dbflux/pins/m.known_hosts";

    let lines = resolved_by_openssh(&machine(None, 22), Path::new(pin))
        .expect("ssh accepts the quoted pin path");

    assert!(
        lines.contains(&format!("userknownhostsfile {pin}")),
        "the pin path was split or altered:\n{lines:#?}"
    );
}

#[test]
fn a_backslash_openssh_reads_as_an_escape_is_refused_on_windows() {
    for path in [
        r"\\server\share\key",
        r"C:\keys\it\'s",
        r#"C:\keys\say\"hi"#,
        r#"C:\keys\"#,
    ] {
        assert!(
            has_openssh_backslash_escape(path),
            "{path} would be read as an escape"
        );
    }
}

#[test]
fn a_windows_path_with_plain_backslashes_and_spaces_is_not_an_escape() {
    for path in [
        r"C:\Users\Jane Doe\.ssh\id_ed25519",
        r"C:\Program Files\dbflux\pins",
        r"C:\Users\Jane Doe\ key",
        r"C:\Users\Jane\ Doe\key",
        "/unix/path with space",
    ] {
        assert!(!has_openssh_backslash_escape(path), "{path}");
    }
}
