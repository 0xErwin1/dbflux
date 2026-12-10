//! The command surface of `dbflux-server`.
//!
//! Every case goes through clap's public parser: the binary's behaviour is
//! whatever these invocations accept, reject or print.

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};
use dbflux_cli::{Cli, Command};
use std::path::PathBuf;

use super::{ServerCli, ServerCommand};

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
        let headless = server
            .command
            .into_headless()
            .expect("every shared command maps to its dbflux_cli command");
        assert_eq!(
            format!("{headless:?}"),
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
fn the_daemon_takes_a_configuration_and_a_development_bind() {
    let parsed = parse(&[
        "daemon",
        "--config",
        "/etc/dbflux/daemon.toml",
        "--dev-bind",
        "/run/dbflux",
    ])
    .expect("dbflux-server accepts the daemon invocation");

    let ServerCommand::Daemon(args) = parsed.command else {
        panic!("the daemon is its own command");
    };
    assert_eq!(args.config, PathBuf::from("/etc/dbflux/daemon.toml"));
    assert_eq!(args.dev_bind, Some(PathBuf::from("/run/dbflux")));
}

#[test]
fn the_daemon_help_marks_development_binding_as_not_for_production() {
    let help = ServerCli::command().render_help().to_string();
    assert!(help.contains("daemon"), "{help}");

    let daemon_help = ServerCli::command()
        .find_subcommand_mut("daemon")
        .expect("the daemon subcommand")
        .render_long_help()
        .to_string();

    assert!(daemon_help.contains("--dev-bind"), "{daemon_help}");
    assert!(
        daemon_help.contains("NOT FOR PRODUCTION"),
        "the development bind must say so in its help: {daemon_help}"
    );
    assert!(
        daemon_help.contains("--config"),
        "the daemon names the file it reads its identity map from: {daemon_help}"
    );
}

#[test]
fn a_daemon_invocation_is_not_a_dbflux_cli_command() {
    let parsed = parse(&["daemon"]).expect("the daemon needs no arguments");

    assert!(
        parsed.command.into_headless().is_none(),
        "the daemon is dbflux-server's own command, not the desktop binary's"
    );
}

#[test]
fn help_names_the_binary_and_lists_every_command() {
    let help = ServerCli::command().render_help().to_string();

    assert!(help.contains("dbflux-server"), "{help}");
    for command in ["daemon", "query", "run", "export", "mcp"] {
        assert!(help.contains(command), "{command} missing from: {help}");
    }
    assert!(!help.contains("--gui"), "{help}");
}
