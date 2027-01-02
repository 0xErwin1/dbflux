//! How the link reaches a machine: the transport seam and the verdict on why
//! one failed.
//!
//! [`SshConnector`] spawns the hardened `ssh` and hands its stdio to the
//! operator client. The seam exists so the supervisor is tested against an
//! in-process server, and so nothing above this module knows `ssh` exists.

mod ssh;

use std::path::Path;

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::client::{ClientError, printable};
use crate::pin::PinProblem;
use crate::record::MachineRecord;
use crate::state::UnreachableReason;

pub use self::ssh::SshConnector;

/// What the transport's process reported once it ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitReport {
    pub code: Option<i32>,
    /// The tail of what the process wrote to stderr.
    pub stderr: String,
}

/// The process behind a transport, asked for its verdict once the link is
/// over. Dropping it ends the process.
#[async_trait]
pub trait TransportProcess: Send {
    async fn finish(self: Box<Self>) -> Option<ExitReport>;
}

/// An open byte stream to the operator socket, plus its process.
pub struct Transport {
    pub reader: Box<dyn AsyncRead + Send + Unpin>,
    pub writer: Box<dyn AsyncWrite + Send + Unpin>,
    pub process: Box<dyn TransportProcess>,
}

/// Opens transports to a machine.
#[async_trait]
pub trait Connector: Send + Sync {
    /// Opens a transport to `machine`, trusting only the key in `pin_file`,
    /// which the caller has just verified. The error is why it could not be
    /// started.
    async fn open(&self, machine: &MachineRecord, pin_file: &Path) -> Result<Transport, String>;
}

/// What a failed attempt means for the link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The server's key is not the pinned one. Stops the link.
    Pin(PinProblem),
    /// Anything else. Retried with backoff.
    Unreachable(UnreachableReason),
}

/// The phrases OpenSSH prints, under `LC_ALL=C`, when a host key does not
/// match the pin (or the pin has no key for the host, which strict checking
/// treats the same).
const HOST_KEY_REFUSALS: [&str; 5] = [
    "Host key verification failed",
    "REMOTE HOST IDENTIFICATION HAS CHANGED",
    "No ED25519 host key is known",
    "Offending ED25519 key",
    "Host key mismatch",
];

/// What OpenSSH prints when the server offers no host key of the one type the
/// bridge accepts. Retrying cannot fix it, so it stops the link with a clear
/// state instead of looping as unreachable.
const NO_ED25519_HOST_KEY: &str = "no matching host key type found";

/// Reads `ssh`'s exit and stderr: a refused host key is a pin mismatch, every
/// other failure is an unreachable machine.
pub(crate) fn classify_exit(report: &ExitReport) -> Failure {
    if report.stderr.contains(NO_ED25519_HOST_KEY) {
        return Failure::Pin(PinProblem::HostKeyTypeUnsupported);
    }
    if HOST_KEY_REFUSALS
        .iter()
        .any(|phrase| report.stderr.contains(phrase))
    {
        return Failure::Pin(PinProblem::HostKeyRejected);
    }

    let detail = report
        .stderr
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let detail = if detail.is_empty() {
        "no output".to_string()
    } else {
        printable(&detail, 200)
    };
    Failure::Unreachable(UnreachableReason::Ssh {
        exit_code: report.code,
        detail,
    })
}

/// Why a handshake did not complete. When the stream ended, `ssh` is the one
/// that knows why; otherwise the server answered something wrong.
pub(crate) async fn handshake_failure(
    error: ClientError,
    process: Box<dyn TransportProcess>,
) -> Failure {
    let handshake = Failure::Unreachable(UnreachableReason::Handshake(error.to_string()));
    if !matches!(error, ClientError::Io(_)) {
        return handshake;
    }
    match process.finish().await {
        Some(report) => classify_exit(&report),
        None => handshake,
    }
}

#[cfg(test)]
mod tests;
