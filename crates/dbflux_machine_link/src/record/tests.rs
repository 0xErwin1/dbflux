use super::*;

fn fields() -> NewMachine {
    NewMachine {
        display_name: "Production VPS".to_string(),
        host: "vps.example.com".to_string(),
        port: 22,
        user: "operator".to_string(),
        identity_file: None,
        remote_socket_path: DEFAULT_REMOTE_SOCKET.to_string(),
    }
}

#[test]
fn a_new_machine_starts_unenrolled_with_no_pin() {
    let record = MachineRecord::new(fields()).expect("valid");

    assert_eq!(record.enrollment(), EnrollmentState::Unenrolled);
    assert_eq!(record.pinned_fingerprint(), None);
    assert!(!record.id().is_empty());
}

#[test]
fn the_remote_command_names_the_forwarder_and_the_socket() {
    let record = MachineRecord::new(fields()).expect("valid");

    assert_eq!(
        record.remote_command(),
        "dbflux-agent --socket /run/dbflux/operator.sock"
    );
}

#[test]
fn the_known_hosts_pattern_follows_openssh_for_port_22_and_others() {
    let default_port = MachineRecord::new(fields()).expect("valid");
    let mut other = fields();
    other.port = 2222;
    let other = MachineRecord::new(other).expect("valid");

    assert_eq!(default_port.known_hosts_pattern(), "vps.example.com");
    assert_eq!(other.known_hosts_pattern(), "[vps.example.com]:2222");
}

#[test]
fn a_host_that_ssh_would_read_as_an_option_is_refused() {
    for host in ["-oProxyCommand=evil", "", "a b", "host;rm", "-h"] {
        let mut machine = fields();
        machine.host = host.to_string();
        let error = MachineRecord::new(machine).expect_err(host);
        assert_eq!(error.field, "host", "{host}");
    }
}

#[test]
fn ip_literals_are_accepted_as_hosts() {
    for host in ["192.0.2.10", "::1", "2001:db8::1"] {
        let mut machine = fields();
        machine.host = host.to_string();
        MachineRecord::new(machine).expect(host);
    }
}

#[test]
fn a_user_that_ssh_would_read_as_an_option_or_a_host_is_refused() {
    for user in ["-oProxyCommand=x", "a@b", "", "two words", "x\ny"] {
        let mut machine = fields();
        machine.user = user.to_string();
        let error = MachineRecord::new(machine).expect_err(user);
        assert_eq!(error.field, "user", "{user}");
    }
}

#[test]
fn a_remote_socket_path_the_remote_shell_could_split_or_escape_is_refused() {
    for path in [
        "relative.sock",
        "/run/dbflux/a b.sock",
        "/run/../etc/x",
        "/run/$(id).sock",
        "/run/x;y",
        "",
    ] {
        let mut machine = fields();
        machine.remote_socket_path = path.to_string();
        let error = MachineRecord::new(machine).expect_err(path);
        assert_eq!(error.field, "remote socket path", "{path}");
    }
}

#[test]
fn a_zero_port_and_a_relative_identity_file_are_refused() {
    let mut machine = fields();
    machine.port = 0;
    assert_eq!(MachineRecord::new(machine).expect_err("port").field, "port");

    let mut machine = fields();
    machine.identity_file = Some(PathBuf::from("id_ed25519"));
    assert_eq!(
        MachineRecord::new(machine).expect_err("identity").field,
        "identity file"
    );
}

#[test]
fn a_blank_or_control_laden_display_name_is_refused() {
    for name in ["", "   ", "bad\u{7}name"] {
        let mut machine = fields();
        machine.display_name = name.to_string();
        assert_eq!(
            MachineRecord::new(machine).expect_err(name).field,
            "display name"
        );
    }
}

#[test]
fn restoring_a_row_revalidates_it() {
    let mut machine = fields();
    machine.host = "-oProxyCommand=evil".to_string();

    let error = MachineRecord::restore(
        "row-id".to_string(),
        machine,
        None,
        EnrollmentState::Unenrolled,
    )
    .expect_err("a tampered row is refused");

    assert_eq!(error.field, "host");
}

#[test]
fn an_identity_file_openssh_would_interpret_or_split_wrongly_is_refused() {
    for path in [
        "/keys/%d/id",
        "/keys/${HOME}/id",
        "/keys/$HOME/id",
        "/keys/\"id",
        "/keys/'id",
        "/keys/id\\x",
        "/keys/id\nIdentityFile /etc/shadow",
        "/keys/id#",
    ] {
        let mut machine = fields();
        machine.identity_file = Some(PathBuf::from(crate::test_support::native_path(path)));
        let error = MachineRecord::new(machine).expect_err(path);
        assert_eq!(error.field, "identity file", "{path}");
    }
}

#[test]
fn an_identity_file_with_a_space_is_accepted_because_it_is_quoted() {
    let mut machine = fields();
    machine.identity_file = Some(PathBuf::from(crate::test_support::native_path(
        "/opt/keys/op key",
    )));

    MachineRecord::new(machine).expect("a space is safe once quoted");
}
