//! The command surface of `dbflux-server`.
//!
//! Every case goes through clap's public parser: the binary's behaviour is
//! whatever these invocations accept, reject or print.

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use dbflux_cli::{Cli, Command};

use super::ServerCli;

const BINARY: &str = "dbflux-server";

#[allow(clippy::unwrap_used, clippy::expect_used, reason = "test helper")]
fn parse(args: &[&str]) -> Result<ServerCli, clap::Error> {
    ServerCli::try_parse_from(std::iter::once(BINARY).chain(args.iter().copied()))
}

/// The same invocation through the desktop binary's parser.
#[allow(clippy::unwrap_used, clippy::expect_used, reason = "test helper")]
fn desktop(args: &[&str]) -> Command {
    Cli::try_parse_from(std::iter::once("dbflux").chain(args.iter().copied()))
        .expect("the desktop binary accepts this invocation")
        .command
        .expect("a subcommand")
}

#[test]
fn headless_invocations_parse_like_the_desktop_binary() {
    let invocations: [&[&str]; 6] = [
        &["query", "--profile", "p", "--execute", "SELECT 1"],
        &[
            "query",
            "--profile",
            "p",
            "--file",
            "q.sql",
            "--format",
            "json",
            "--confirm-dangerous",
            "--password-env",
            "PW",
        ],
        &["run", "--profile", "p", "script.sql"],
        &[
            "export",
            "--profile",
            "p",
            "--execute",
            "SELECT 1",
            "--output",
            "out.csv",
        ],
        &["mcp", "--client-id", "agent"],
        &["mcp", "approvals", "watch", "--pending-id", "abc"],
    ];

    for invocation in invocations {
        let server = parse(invocation).expect("dbflux-server accepts the invocation");
        assert_eq!(
            format!("{:?}", server.command),
            format!("{:?}", desktop(invocation)),
            "{invocation:?}"
        );
    }
}

#[test]
fn a_missing_subcommand_is_a_usage_error() {
    let error = parse(&[]).expect_err("dbflux-server has no window to focus or start");
    assert_eq!(
        error.kind(),
        ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    );
    assert!(
        error.to_string().contains("Usage: dbflux-server <COMMAND>"),
        "{error}"
    );
}

#[test]
fn the_window_launcher_surfaces_are_rejected() {
    for args in [&["--gui"][..], &["--bogus"][..]] {
        let error = parse(args).expect_err("dbflux-server never launches the GUI");
        assert_eq!(error.kind(), ErrorKind::UnknownArgument, "{args:?}");
    }

    // A bare path is how the desktop binary opens a script in a running window.
    assert_eq!(
        parse(&["script.sql"])
            .expect_err("dbflux-server opens no window")
            .kind(),
        ErrorKind::InvalidSubcommand
    );
}

#[test]
fn help_names_the_binary_and_lists_every_command() {
    let help = ServerCli::command().render_help().to_string();

    assert!(help.contains("dbflux-server"), "{help}");
    for command in ["query", "run", "export", "mcp"] {
        assert!(help.contains(command), "{command} missing from: {help}");
    }
    assert!(!help.contains("--gui"), "{help}");
}
