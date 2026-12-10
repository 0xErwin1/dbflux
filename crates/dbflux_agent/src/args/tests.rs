//! The argument surface is deliberately tiny: a socket path for development and
//! the development switch that accepts a root-owned daemon (C2').

use super::*;

fn parse_of(arguments: &[&str]) -> Result<Invocation, UsageError> {
    parse(arguments.iter().map(OsString::from))
}

#[test]
fn the_forced_command_needs_no_argument_at_all() {
    assert_eq!(
        parse_of(&[]),
        Ok(Invocation::Run(Options {
            socket: PathBuf::from(DEFAULT_SOCKET_PATH),
            development: false,
        })),
        "`restrict,command=\"dbflux-agent\"` passes nothing and must work"
    );
}

#[test]
fn the_socket_path_is_the_only_way_to_point_the_forwarder_elsewhere() {
    assert_eq!(
        parse_of(&["--socket", "/run/dbflux/other.sock"]),
        Ok(Invocation::Run(Options {
            socket: PathBuf::from("/run/dbflux/other.sock"),
            development: false,
        }))
    );
    assert_eq!(
        parse_of(&["--dev", "--socket", "/tmp/dev.sock"]),
        Ok(Invocation::Run(Options {
            socket: PathBuf::from("/tmp/dev.sock"),
            development: true,
        }))
    );
}

#[test]
fn a_client_id_is_refused_in_every_form() {
    for arguments in [
        vec!["--client-id", "an-agent"],
        vec!["--client-id=an-agent"],
    ] {
        assert_eq!(
            parse_of(&arguments),
            Err(UsageError::ClientIdNotAccepted),
            "the daemon derives identity from the kernel uid, so a client id is a mistake: \
             {arguments:?}"
        );
    }
}

#[test]
fn an_argument_the_forwarder_does_not_know_is_a_usage_error() {
    assert!(matches!(
        parse_of(&["--verbose"]),
        Err(UsageError::Unrecognized { .. })
    ));
    assert!(
        matches!(
            parse_of(&["a-command"]),
            Err(UsageError::Unrecognized { .. })
        ),
        "the forced command runs no command of the agent's choosing"
    );
}

#[test]
fn a_socket_path_has_to_be_given_once() {
    assert_eq!(
        parse_of(&["--socket"]),
        Err(UsageError::RequiredSocketPathMissing)
    );
    assert_eq!(
        parse_of(&["--socket", "/tmp/one.sock", "--socket", "/tmp/two.sock"]),
        Err(UsageError::SocketGivenTwice)
    );
}

#[test]
fn help_and_version_are_answered_without_a_socket() {
    assert_eq!(parse_of(&["--help"]), Ok(Invocation::Help));
    assert_eq!(parse_of(&["-h"]), Ok(Invocation::Help));
    assert_eq!(parse_of(&["--version"]), Ok(Invocation::Version));
    assert_eq!(parse_of(&["-V"]), Ok(Invocation::Version));
}

#[test]
fn the_help_text_documents_the_forced_command_and_the_exit_codes() {
    assert!(HELP.contains("restrict,command=\"dbflux-agent\""));
    assert!(HELP.contains(DEFAULT_SOCKET_PATH));
    for code in ["0", "1", "2"] {
        assert!(
            HELP.contains(&format!("{code} ")),
            "the help text names exit code {code}: {HELP}"
        );
    }
}
