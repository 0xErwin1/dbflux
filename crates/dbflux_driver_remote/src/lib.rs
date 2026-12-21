//! A connection that runs on a linked machine through the operator protocol.
//!
//! The machine's operator channel tunnels the driver protocol, so a remote
//! profile is served by the same client an external driver host gets
//! ([`dbflux_driver_ipc::IpcConnection`]), over a [`RemoteTransport`] instead
//! of a socket. The metadata is what the machine reports for the profile's
//! driver; the statements, the schema, the rows, the writes and the
//! confirmations go through the machine, which applies the profile's own
//! rules.

mod confirm;
mod connection;
mod dialect;
mod driver;
mod errors;
mod language;
mod session;
mod transport;

pub use confirm::{AuditUnavailable, ConfirmationPrompter, ConfirmationRequest};
pub use dbflux_ipc::daemon_socket::{MAX_RETAINED_BYTES, MAX_RETAINED_ROWS};
pub use dialect::MetadataSqlDialect;
pub use driver::{RemoteDriver, remote_metadata};
pub use errors::sanitize as sanitize_machine_text;
pub use session::{
    AUDIT_UNAVAILABLE_KEY, CURSOR_UNAVAILABLE_KEY, HARD_CAP_CAUSE_KEY, HARD_CAP_ROWS_KEY,
    MACHINE_KEY, audit_unavailable_message,
};
pub use transport::{RemoteTransport, TransportError};

#[cfg(test)]
mod test_support;
