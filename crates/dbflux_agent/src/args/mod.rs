//! The forwarder's arguments: a socket path and nothing else (C2').

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

use crate::DEFAULT_SOCKET_PATH;

/// The one thing the forced command runs, and the two ways to ask it a question.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Invocation {
    Run(Options),
    Help,
    Version,
}

/// Where to forward to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Options {
    pub(crate) socket: PathBuf,
    /// Whether this is a development run. `--dev` sets it, and it is the only
    /// thing that relaxes the checks production depends on: the socket may sit in
    /// a directory the forwarder does not trust, and the daemon may be owned by
    /// uid 0 (C4, C10').
    pub(crate) development: bool,
}

/// An invocation the forwarder does not accept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UsageError {
    /// The argument names a client id, which this program has no way to honour.
    ClientIdNotAccepted,
    RequiredSocketPathMissing,
    SocketGivenTwice,
    Unrecognized {
        argument: String,
    },
}

impl fmt::Display for UsageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ClientIdNotAccepted => write!(
                formatter,
                "a client id is not accepted: the daemon derives this agent's identity from the \
                 kernel uid of the connection, which the agent's own SSH key cannot change"
            ),
            Self::RequiredSocketPathMissing => {
                write!(formatter, "--socket needs the path of the agent socket")
            }
            Self::SocketGivenTwice => {
                write!(
                    formatter,
                    "--socket was given more than once; name one socket"
                )
            }
            Self::Unrecognized { argument } => write!(
                formatter,
                "unrecognized argument '{argument}'; the forced command takes --socket <path> and \
                 --dev, and nothing else"
            ),
        }
    }
}

impl std::error::Error for UsageError {}

/// The text `--help` prints and a usage error repeats.
pub(crate) const HELP: &str = "\
Forward an agent's stdio to the DBFlux daemon's agent socket.

This is the forced command of an agent's SSH key:

    restrict,command=\"dbflux-agent\" ssh-ed25519 AAAA... agent@example

It carries no client id and no other setting: the daemon derives the agent's
identity from the kernel uid of this connection.

Usage: dbflux-agent [--socket <path>] [--dev]

Options:
      --socket <path>  Socket to forward to [default: /run/dbflux/agent.sock]; the
                       operator's key passes /run/dbflux/operator.sock
      --dev            DEVELOPMENT ONLY: trust a socket in a directory root does
                       not own, and a daemon owned by uid 0
  -h, --help           Print this help
  -V, --version        Print the version

Exit codes: 0 after a clean end, 1 when the daemon is unreachable or refused,
2 for a usage error.
";

/// Parses the process arguments the forced command was started with.
pub(crate) fn parse(
    arguments: impl IntoIterator<Item = OsString>,
) -> Result<Invocation, UsageError> {
    let mut socket: Option<PathBuf> = None;
    let mut development = false;
    let mut arguments = arguments.into_iter();

    while let Some(argument) = arguments.next() {
        match argument.to_str() {
            Some("-h" | "--help") => return Ok(Invocation::Help),
            Some("-V" | "--version") => return Ok(Invocation::Version),
            Some("--dev") => {
                development = true;
            }
            Some("--socket") => {
                let Some(path) = arguments.next() else {
                    return Err(UsageError::RequiredSocketPathMissing);
                };
                if socket.replace(PathBuf::from(path)).is_some() {
                    return Err(UsageError::SocketGivenTwice);
                }
            }
            Some(value) if accepts_a_client_id(value) => {
                return Err(UsageError::ClientIdNotAccepted);
            }
            _ => {
                return Err(UsageError::Unrecognized {
                    argument: argument.to_string_lossy().into_owned(),
                });
            }
        }
    }

    Ok(Invocation::Run(Options {
        socket: socket.unwrap_or_else(|| PathBuf::from(DEFAULT_SOCKET_PATH)),
        development,
    }))
}

/// Whether the argument names a client id, in the `--client-id=value` form too.
fn accepts_a_client_id(argument: &str) -> bool {
    argument == "--client-id" || argument.starts_with("--client-id=")
}

#[cfg(test)]
mod tests;
