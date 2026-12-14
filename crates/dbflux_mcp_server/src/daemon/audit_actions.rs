//! The daemon's own audit action names.
//!
//! `dbflux_core::observability::actions` is the catalog of typed actions, and its
//! constructor is private to that crate, so an action cannot be added from here.
//! These two system events belong to the daemon, and this file is the one place
//! that names them; the daemon and its tests refer to the constants and never
//! repeat the strings. They move into the catalog when it is next extended.

/// The agent socket has failed to accept for a long run of attempts.
pub(crate) const SYSTEM_ACCEPT_ESCALATED: &str = "system_accept_escalated";

/// A client's sessions or hooks were not torn down cleanly when the daemon stopped.
pub(crate) const SYSTEM_CLIENT_TEARDOWN_FAILED: &str = "system_client_teardown_failed";

/// Audit rows were dropped because the audit queue was full.
pub(crate) const SYSTEM_AUDIT_ROWS_DROPPED: &str = "system_audit_rows_dropped";
