use std::fmt;
use std::io;

use dbflux_core::DbError;

/// Why the connector did not hand a connection to the HTTP client.
#[derive(Debug)]
pub enum EgressHttpError {
    /// The custom certificate authority is not a PEM certificate.
    InvalidAuthority(String),
    /// A request for `http://`: there is no TLS to verify, and this connector
    /// has no way to talk without it.
    PlainHttpRefused { host: String },
    /// The request URI names no host.
    MissingHost,
    /// The host is not a valid TLS server name.
    InvalidServerName(String),
    /// The hop refused or failed to open a stream to the target.
    Dial(DbError),
    /// The stream could not be registered with the runtime, or the direct
    /// connection failed.
    Io(io::Error),
    /// The TLS handshake failed; a certificate that does not verify for the
    /// real host ends here.
    Handshake(io::Error),
    /// The connection was not established within the connect timeout.
    TimedOut,
}

impl fmt::Display for EgressHttpError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidAuthority(reason) => {
                write!(
                    formatter,
                    "the custom certificate authority is invalid: {reason}"
                )
            }
            Self::PlainHttpRefused { host } => write!(
                formatter,
                "refused a plain http request to '{host}': egress requires verified TLS and has no \
                 option to send a request without it"
            ),
            Self::MissingHost => formatter.write_str("the request URI names no host"),
            Self::InvalidServerName(host) => {
                write!(formatter, "'{host}' is not a valid TLS server name")
            }
            Self::Dial(error) => {
                write!(formatter, "could not open a stream to the target: {error}")
            }
            Self::Io(error) => write!(formatter, "could not use the stream to the target: {error}"),
            Self::Handshake(error) => write!(formatter, "TLS handshake failed: {error}"),
            Self::TimedOut => formatter.write_str("the connection timed out"),
        }
    }
}

impl std::error::Error for EgressHttpError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Dial(error) => Some(error),
            Self::Io(error) | Self::Handshake(error) => Some(error),
            _ => None,
        }
    }
}
