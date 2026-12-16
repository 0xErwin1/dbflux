//! The desktop side of a linked machine (T7, S3, S6; C7, C10).
//!
//! A linked machine is a headless `dbflux-server` the desktop reaches over
//! SSH. This crate is the non-visual core: it owns the machine records, the
//! pinned host keys and the supervised operator connection, and it has no
//! window-toolkit dependency, so all of it is testable headless.
//!
//! - [`record`]: the persisted machine records and their validation.
//! - [`argv`]: the hardened `ssh` command line (C7).
//! - [`pin`] and [`enrollment`]: the pin store with its keyring integrity copy
//!   and the fingerprint enrollment flow, the only writer of a pin (C10).
//! - [`client`]: the operator protocol over any byte stream, with the
//!   handshake, session nonce and sequence of protocol version 2 (C11).
//! - [`connector`]: the `ssh` bridge, one process per link.
//! - [`supervisor`]: one long-lived connection per machine with backoff and an
//!   observable [`LinkState`].
//! - [`service`]: [`MachineLinks`], the single object a UI holds.

mod argv;
mod backoff;
mod client;
mod connector;
mod enrollment;
#[cfg(test)]
mod fake_server;
mod host_key;
mod pin;
mod record;
mod service;
mod state;
mod store;
mod supervisor;
#[cfg(test)]
mod test_support;

pub use argv::{UnsafeSshPath, ssh_argv};
pub use backoff::{Backoff, BackoffPolicy, Clock, TokioClock};
pub use client::{ClientConfig, ClientError, OperatorClient, ServerHello};
pub use connector::{Connector, ExitReport, SshConnector, Transport, TransportProcess};
pub use enrollment::{
    ConfirmationProblem, EnrollmentError, HostKeyScanner, KeyscanProcess, PendingEnrollment,
    ScanError,
};
pub use host_key::{HOST_KEY_ALGORITHM, HostKey, InvalidHostKey};
pub use pin::{PinProblem, PinStore, PinWriteError, VerifiedPin};
pub use record::{
    DEFAULT_REMOTE_SOCKET, EnrollmentState, InvalidRecord, MachineRecord, MachineStore, NewMachine,
    REMOTE_COMMAND, StoreError,
};
pub use service::{LinksError, MachineLinks};
pub use state::{LinkState, UnreachableReason};
pub use store::SqliteMachineStore;
pub use supervisor::{DAEMON_DEFAULT_IDLE_TIMEOUT, LinkConfig, LinkDeps, LinkError, MachineLink};
