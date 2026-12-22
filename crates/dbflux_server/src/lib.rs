//! `dbflux-server`: the headless DBFlux binary with no desktop dependency.
//!
//! Parsing and command execution belong to `dbflux_cli`, which owns the argument
//! shapes and runs `query`, `run`, `export` and `mcp` without a window. This
//! crate gives them a binary of their own, so a server or a container image never
//! links GPUI, a display server or a font stack, and it adds the commands the
//! desktop binary has no use for: the long-lived daemon and the encrypted
//! secret store's management commands, both of which require a unix system. The
//! dependency contract is checked by `scripts/lint.py server-deps`.

pub mod args;

/// The daemon serves agents over unix domain sockets and stops on unix signals.
#[cfg(unix)]
pub mod daemon;

/// The encrypted secret store and its unlock (S4, C5, C9', C11).
#[cfg(unix)]
pub mod store;

/// Registering agents' client ids as trusted clients (C2').
#[cfg(unix)]
pub mod trust;

/// The operator channel: the daemon's second socket, serving the desktop
/// (T6).
#[cfg(unix)]
pub mod operator;

/// The server's own telemetry: its level, the notice that announces it and
/// the scheduler that reports it.
#[cfg(unix)]
pub mod telemetry;

/// Process-level memory hardening the store's key material needs (C11).
#[cfg(unix)]
pub mod hardening;

use clap::Parser;
use dbflux_cli::{Command, Dispatch, Runnable};

pub use args::{DaemonArgs, ServerCli, ServerCommand};

/// Runs a parsed invocation and returns the exit code the process exits with.
pub fn run(command: ServerCommand) -> i32 {
    command.run()
}

/// Runs one of the commands `dbflux_cli` owns.
pub(crate) fn run_headless(command: Command) -> i32 {
    match command.run() {
        Dispatch::Exit(code) => code,
        // `dbflux_cli::Command` has no GUI arm: launching or focusing the
        // application is a decision of the desktop binary's own top-level
        // parser, which this binary does not use.
        Dispatch::RunGui => {
            eprintln!("dbflux-server: this binary has no window to open");
            2
        }
    }
}

/// Installs a process-wide rustls crypto provider.
///
/// rustls 0.23 only auto-selects a provider when exactly one backend is
/// compiled in. As in the desktop binary, several are linked here (the AWS SDK
/// enables `ring`, reqwest and the TLS drivers enable `aws-lc-rs`), so a
/// consumer that builds a rustls client through the auto path — notably the
/// MySQL driver — would panic without an explicit default.
fn install_default_crypto_provider() {
    if rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .is_err()
    {
        log::debug!("rustls crypto provider was already installed");
    }
}

/// Parses the process arguments and returns the exit code.
pub fn run_from_args() -> i32 {
    install_default_crypto_provider();

    run(ServerCli::parse().command)
}
