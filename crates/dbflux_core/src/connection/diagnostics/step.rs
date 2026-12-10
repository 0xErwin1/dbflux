/// Whether a step is about reaching the server or about using a database on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DiagnosticGroup {
    ReachServer,
    UseDatabase,
}

/// One stage of the diagnostic run, declared in run order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DiagnosticStep {
    Configuration,
    Dns,
    TunnelAndProxy,
    NetworkReachability,
    Tls,
    Authentication,
    DatabaseSelection,
    BasicPermissions,
    MetadataAccess,
    SafeQuery,
}

impl DiagnosticStep {
    /// Every step in run order.
    pub const ALL: [DiagnosticStep; 10] = [
        DiagnosticStep::Configuration,
        DiagnosticStep::Dns,
        DiagnosticStep::TunnelAndProxy,
        DiagnosticStep::NetworkReachability,
        DiagnosticStep::Tls,
        DiagnosticStep::Authentication,
        DiagnosticStep::DatabaseSelection,
        DiagnosticStep::BasicPermissions,
        DiagnosticStep::MetadataAccess,
        DiagnosticStep::SafeQuery,
    ];

    /// One-based position in the run, 1 to 10.
    pub fn number(self) -> u8 {
        match self {
            Self::Configuration => 1,
            Self::Dns => 2,
            Self::TunnelAndProxy => 3,
            Self::NetworkReachability => 4,
            Self::Tls => 5,
            Self::Authentication => 6,
            Self::DatabaseSelection => 7,
            Self::BasicPermissions => 8,
            Self::MetadataAccess => 9,
            Self::SafeQuery => 10,
        }
    }

    pub fn group(self) -> DiagnosticGroup {
        match self {
            Self::Configuration
            | Self::Dns
            | Self::TunnelAndProxy
            | Self::NetworkReachability
            | Self::Tls => DiagnosticGroup::ReachServer,
            Self::Authentication
            | Self::DatabaseSelection
            | Self::BasicPermissions
            | Self::MetadataAccess
            | Self::SafeQuery => DiagnosticGroup::UseDatabase,
        }
    }
}
