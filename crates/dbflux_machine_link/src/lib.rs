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
//! - [`agent_session`]: one agent's MCP stream to a machine, on a connection
//!   of its own.
//! - [`approvals`]: a machine's pending approvals, followed by push, and the
//!   reading of its answer to a decision.
//! - [`copy`]: what copying a connection to a machine sends, refuses and
//!   reads back.
//! - [`sso_login`]: signing the machine's user in to AWS SSO.
//! - [`unlock`] and [`events`]: the machine's store state, the unlock prompt,
//!   and the rules for following pushed events.
//! - [`service`]: [`MachineLinks`], the single object a UI holds.

mod admin;
mod agent_session;
mod approvals;
mod argv;
mod backoff;
mod client;
mod connector;
mod copy;
mod enrollment;
mod events;
#[cfg(test)]
mod fake_server;
mod host_key;
mod pin;
mod record;
#[cfg(feature = "test-support")]
pub mod scripted;
mod service;
mod sso_login;
mod state;
mod store;
mod supervisor;
#[cfg(any(test, feature = "test-support"))]
mod test_support;
mod unlock;

pub use admin::{
    AdminRefusal, RemovalResult, ReplacementResult, ShapeProblem, TestResult, UpdateResult,
    cancel_test_op, check_replacement_shape, impact_op, list_drivers_op, read_drivers, read_impact,
    read_profile_op, read_profile_settings, read_removal, read_replacement, read_test, read_update,
    remove_op, replace_op, test_op, typed_name_matches, update_op,
};
pub use agent_session::{AgentSessionError, AgentStream};
pub use approvals::{
    ApprovalBook, BookChange, Decision, DecisionOutcome, EstimateLine, ListRead, estimate_line,
    interpret_decision,
};
pub use argv::{UnsafeSshPath, ssh_argv};
pub use backoff::{Backoff, BackoffPolicy, Clock, TokioClock};
pub use client::{ClientConfig, ClientError, Noticed, OperatorClient, ServerHello};
pub use connector::{Connector, ExitReport, SshConnector, Transport, TransportProcess};
pub use copy::{
    BastionLine, CarriedFileRef, CopiedAuthProfile, CopyBuildError, CopyOutcome, CopyPreview,
    CopySecrets, CopySource, FileLine, FileProblem, FileProblemEntry, FormBuildError, HookCounts,
    KeptOnMachine, LINK_FAILURE, ProfileLine, ProxyLine, ReferenceKind, Refusal, TlsLine,
    TunnelLine, build_copy_op, build_copy_op_with_auth_profile, build_form_settings,
    carried_auth_profile, count_hooks, field_of, interpret_copy_failure, interpret_copy_reply,
    is_machine_path, read_carried_file, read_carried_files,
};
pub use enrollment::{
    ConfirmationProblem, EnrollmentError, HostKeyScanner, KeyscanProcess, PendingEnrollment,
    ScanError,
};
pub use events::{EventIntake, Intake, LinkEvent};
pub use host_key::{HOST_KEY_ALGORITHM, HostKey, InvalidHostKey};
pub use pin::{PinProblem, PinStore, PinWriteError, VerifiedPin};
pub use record::{
    DEFAULT_REMOTE_SOCKET, EnrollmentState, InvalidRecord, MachineRecord, MachineStore, NewMachine,
    REMOTE_COMMAND, StoreError,
};
pub use service::{LinksError, MachineLinks};
pub use sso_login::{
    SsoLoginPrompt, SsoLoginRefusal, SsoLoginStart, cancel_sso_login_op, read_sso_login_start,
    start_sso_login_op,
};
pub use state::{LinkState, UnreachableReason};
pub use store::SqliteMachineStore;
pub use supervisor::{DAEMON_DEFAULT_IDLE_TIMEOUT, LinkConfig, LinkDeps, LinkError, MachineLink};
pub use unlock::{StoreView, UnlockPhase, UnlockPrompt, Waiting};
