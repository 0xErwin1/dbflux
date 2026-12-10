use crate::connection::WritePrivilege;

/// Answer of a driver diagnostic probe.
///
/// Implementations of the probing methods on `Connection` must be read-only
/// and low impact: no writes, no schema objects, no expensive scans. A driver
/// that cannot answer returns `NotSupported`, which the report shows as an
/// unsupported check instead of a failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiagnosticProbe<T> {
    Supported(T),
    NotSupported,
}

/// What the live connection reports about its transport security.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsObservation {
    pub encrypted: bool,
    pub version: Option<String>,
    pub cipher: Option<String>,
}

/// What the live connection reports about the signed-in role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivilegeObservation {
    pub user: Option<String>,
    pub write: WritePrivilege,
    /// Privileges the role lacks for reading metadata or data; a non-empty
    /// list makes the permissions step `Limited`.
    pub limitations: Vec<String>,
}
