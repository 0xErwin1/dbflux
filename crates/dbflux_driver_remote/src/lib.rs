//! A connection that runs on a linked machine through the operator protocol.
//!
//! The desktop's own driver for the remote profile's database supplies the
//! metadata and the quoting; the statements, the schema and the rows go
//! through a [`RemoteTransport`], the one machine's operator channel.

mod connection;
mod dialect;
mod driver;
mod errors;
mod language;
mod session;
mod transport;

pub use connection::{CURSOR_UNAVAILABLE_KEY, HARD_CAP_ROWS_KEY, RemoteConnection};
pub use dialect::MetadataSqlDialect;
pub use driver::{RemoteDriver, remote_metadata};
pub use session::{ConfirmError, PendingChallenge, SessionState, Sessions};
pub use transport::{RemoteTransport, TransportError};

#[cfg(test)]
mod test_support;
