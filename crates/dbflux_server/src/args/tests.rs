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
fn parse(arguments: &[&str]) -> Result<ServerCli, clap::Error> {
    ServerCli::try_parse_from(std::iter::once(BINARY).chain(arguments.iter().copied()))
}

/// The same invocation through the desktop binary's parser.
#[allow(clippy::unwrap_used, clippy::expect_used, reason = "test helper")]
fn desktop(arguments: &[&str]) -> Command {
    Cli::try_parse_from(std::iter::once("dbflux").chain(arguments.iter().copied()))
        .expect("the desktop binary accepts this invocation")
        .command
        .expect("a subcommand")
}

#[test]
fn headless_invocations_parse_like_the_desktop_binary() {
    let mut invocations: Vec<&[&str]> = vec![
        ["query", "--profile", "p", "--execute", "SELECT 1"].as_slice(),
        [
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
        ]
        .as_slice(),
        ["run", "--profile", "p", "script.sql"].as_slice(),
        [
            "export",
            "--profile",
            "p",
            "--execute",
            "SELECT 1",
            "--output",
            "out.csv",
        ]
        .as_slice(),
    ];
    #[cfg(feature = "mcp")]
    invocations.extend([
        ["mcp", "--client-id", "agent"].as_slice(),
        ["mcp", "approvals", "watch", "--pending-id", "abc"].as_slice(),
    ]);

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
    for arguments in [&["--gui"][..], &["--bogus"][..]] {
        let error = parse(arguments).expect_err("dbflux-server never launches the GUI");
        assert_eq!(error.kind(), ErrorKind::UnknownArgument, "{arguments:?}");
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

    let ServerCommand::Daemon(arguments) = parsed.command else {
        panic!("the daemon is its own command");
    };
    assert_eq!(arguments.config, PathBuf::from("/etc/dbflux/daemon.toml"));
    assert_eq!(arguments.dev_bind, Some(PathBuf::from("/run/dbflux")));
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
    for command in [
        "daemon",
        "query",
        "run",
        "export",
        #[cfg(feature = "mcp")]
        "mcp",
    ] {
        assert!(help.contains(command), "{command} missing from: {help}");
    }
    assert!(!help.contains("--gui"), "{help}");
}

// ---------------------------------------------------------------------------
// The encrypted store commands (S4)
// ---------------------------------------------------------------------------

#[cfg(unix)]
#[test]
fn store_init_parses_with_its_default_path() {
    let parsed = parse(&["store", "init"]).expect("init needs no arguments");

    let ServerCommand::Store(arguments) = parsed.command else {
        panic!("the store is its own command");
    };
    let super::StoreCommand::Init(arguments) = arguments.command else {
        panic!("init is a store subcommand");
    };
    assert_eq!(
        arguments.store,
        PathBuf::from(crate::store::DEFAULT_STORE_PATH)
    );
}

#[cfg(unix)]
#[test]
fn store_remove_names_the_entry_and_the_profile_it_is_bound_to() {
    let parsed = parse(&["store", "remove", "password", "--profile", "p-1"])
        .expect("remove takes an entry and a profile");

    let ServerCommand::Store(store) = parsed.command else {
        panic!("the store is its own command");
    };
    let super::StoreCommand::Remove(remove) = store.command else {
        panic!("remove is a store subcommand");
    };
    assert_eq!(remove.name, "password");
    assert_eq!(remove.profile, "p-1");
    assert_eq!(
        remove.store,
        PathBuf::from(crate::store::DEFAULT_STORE_PATH)
    );
}

#[cfg(unix)]
#[test]
fn store_remove_without_a_profile_is_refused_at_parse_time() {
    assert!(
        parse(&["store", "remove", "password"]).is_err(),
        "an entry is addressed by its profile and its name"
    );
}

#[cfg(unix)]
#[test]
fn store_list_takes_a_path_and_an_optional_profile() {
    let parsed = parse(&["store", "list", "--store", "/srv/s.db", "--profile", "p-1"])
        .expect("list is a store subcommand");

    let ServerCommand::Store(store) = parsed.command else {
        panic!("the store is its own command");
    };
    let super::StoreCommand::List(list) = store.command else {
        panic!("list is a store subcommand");
    };
    assert_eq!(list.store, PathBuf::from("/srv/s.db"));
    assert_eq!(list.profile.as_deref(), Some("p-1"));
}

#[cfg(unix)]
fn init_arguments(extra: &[&str]) -> Result<super::StoreInitArgs, clap::Error> {
    let mut arguments = vec!["store", "init"];
    arguments.extend_from_slice(extra);
    let parsed = parse(&arguments)?;
    let ServerCommand::Store(store) = parsed.command else {
        panic!("the store is its own command");
    };
    let super::StoreCommand::Init(init) = store.command else {
        panic!("init is a store subcommand");
    };
    Ok(init)
}

#[cfg(unix)]
#[test]
fn store_init_without_kdf_flags_keeps_the_default_cost() {
    let arguments = init_arguments(&[]).expect("init needs no arguments");

    assert_eq!(
        arguments.argon2_params().expect("the defaults are valid"),
        crate::store::Argon2Params::DEFAULT,
        "64 MiB, 3 passes, 1 lane"
    );
}

#[cfg(unix)]
#[test]
fn store_init_kdf_flags_set_the_cost_in_mib_passes_and_lanes() {
    let arguments = init_arguments(&[
        "--kdf-memory-mib",
        "128",
        "--kdf-iterations",
        "4",
        "--kdf-parallelism",
        "2",
    ])
    .expect("the flags parse");

    assert_eq!(
        arguments.argon2_params().expect("these costs are valid"),
        crate::store::Argon2Params::new(128 * 1024, 4, 2)
    );
}

#[cfg(unix)]
#[test]
fn store_init_refuses_kdf_values_outside_the_documented_bounds() {
    for (flag, value) in [
        ("--kdf-memory-mib", "0"),
        ("--kdf-memory-mib", "1025"),
        ("--kdf-memory-mib", "4194305"),
        ("--kdf-memory-mib", "4294967295"),
        ("--kdf-iterations", "0"),
        ("--kdf-iterations", "17"),
        ("--kdf-parallelism", "0"),
        ("--kdf-parallelism", "9"),
    ] {
        let arguments = init_arguments(&[flag, value]).expect("the flag parses");
        let error = arguments
            .argon2_params()
            .expect_err("a value outside the bounds is refused");
        let message = error.to_string();
        assert!(
            message.contains("--kdf-"),
            "{flag} {value} must be refused naming the flags: {message}"
        );
        if flag == "--kdf-memory-mib" {
            assert!(
                message.contains("MiB") && !message.contains("KiB"),
                "the memory bound is reported in MiB: {message}"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn store_init_accepts_an_explicit_path() {
    let parsed = parse(&["store", "init", "--store", "/srv/dbflux/store.db"])
        .expect("the store path is configurable");

    let ServerCommand::Store(arguments) = parsed.command else {
        panic!("the store is its own command");
    };
    let super::StoreCommand::Init(arguments) = arguments.command else {
        panic!("init is a store subcommand");
    };
    assert_eq!(arguments.store, PathBuf::from("/srv/dbflux/store.db"));
}

#[cfg(unix)]
#[test]
fn store_set_parses_its_name_profile_and_descriptor() {
    let parsed = parse(&[
        "store",
        "set",
        "alpha",
        "--profile",
        "11111111-1111-1111-1111-111111111111",
        "--store",
        "/srv/dbflux/store.db",
        "--fd",
        "3",
    ])
    .expect("set takes a name, a profile binding and where the secret is read from");

    let ServerCommand::Store(arguments) = parsed.command else {
        panic!("the store is its own command");
    };
    let super::StoreCommand::Set(arguments) = arguments.command else {
        panic!("set is a store subcommand");
    };
    assert_eq!(arguments.name, "alpha");
    assert_eq!(arguments.profile, "11111111-1111-1111-1111-111111111111");
    assert_eq!(arguments.store, PathBuf::from("/srv/dbflux/store.db"));
    assert_eq!(arguments.fd, Some(3));
}

#[cfg(unix)]
#[test]
fn store_set_never_accepts_the_secret_itself_as_an_argument() {
    // A secret on the command line lands in the process list and the shell's
    // history; the parser must not even have a way to accept one.
    let error = parse(&[
        "store",
        "set",
        "alpha",
        "--profile",
        "11111111-1111-1111-1111-111111111111",
        "the-secret-value",
    ])
    .expect_err("a trailing secret is a usage error");

    assert!(
        matches!(
            error.kind(),
            ErrorKind::UnknownArgument | ErrorKind::TooManyValues
        ),
        "passing the secret as an argument must be a usage error, got {:?}",
        error.kind()
    );

    let error = parse(&[
        "store",
        "set",
        "alpha",
        "--profile",
        "11111111-1111-1111-1111-111111111111",
        "--value",
        "the-secret-value",
    ])
    .expect_err("there is no value flag either");
    assert_eq!(error.kind(), ErrorKind::UnknownArgument);
}

#[cfg(unix)]
#[test]
fn a_store_invocation_is_not_a_dbflux_cli_command() {
    let parsed = parse(&["store", "init"]).expect("the store needs its own binary");

    assert!(
        parsed.command.into_headless().is_none(),
        "the store is dbflux-server's own command, not the desktop binary's"
    );
}
