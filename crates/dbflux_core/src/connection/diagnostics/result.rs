use std::time::Duration;

use super::DiagnosticStep;

/// How one check ended.
///
/// `Limited` means the step worked with reduced privileges and is reported
/// apart from `Failed`. `NotSupported` and `Skipped` never fail a report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CheckOutcome {
    Passed,
    Warning,
    Limited,
    Failed,
    NotSupported,
    Skipped,
}

/// What a check found, as data. The wording belongs to `ReportText`, because
/// core has no i18n dependency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckSummary {
    ConfigurationValid,
    /// Raw message of the error that ended the check.
    Error {
        message: String,
    },
    Resolved {
        addresses: Vec<String>,
    },
    NoTunnelOrProxy,
    TunnelAndProxyReady,
    Reachable {
        address: String,
        latency: Duration,
    },
    TlsNegotiated {
        version: Option<String>,
        cipher: Option<String>,
    },
    TlsNotUsed,
    Authenticated {
        user: Option<String>,
        server_version: Option<String>,
    },
    DatabaseSelected {
        database: String,
    },
    PrivilegesWritable {
        user: Option<String>,
    },
    PrivilegesReadOnly {
        user: Option<String>,
    },
    PrivilegesUnknown,
    MetadataListed {
        count: usize,
    },
    QueryAnswered {
        latency: Duration,
    },
    SlowResponse {
        latency: Duration,
    },
    SkippedNeedsSignIn,
    SkippedEarlierStepFailed,
    /// The run was stopped before this step finished.
    SkippedCancelled,
    NotSupportedByDriver,
    /// The step does not apply to this connection (for example DNS for a
    /// file-based database); `details` says why.
    NotApplicable,
}

/// What the user can try next, as data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuggestedFix {
    CheckConfiguration,
    CheckHostName,
    CheckNetworkPath,
    CheckTunnelAndProxy,
    CheckTlsSettings,
    CheckCredentials,
    CheckDatabaseName,
    RequestPrivileges,
    RetryLater,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResult {
    pub step: DiagnosticStep,
    pub outcome: CheckOutcome,
    pub summary: CheckSummary,
    /// Raw observed lines (error text, codes). Redacted when rendered.
    pub details: Vec<String>,
    pub suggested_fix: Option<SuggestedFix>,
    pub duration: Option<Duration>,
}

impl CheckResult {
    pub fn new(step: DiagnosticStep, outcome: CheckOutcome, summary: CheckSummary) -> Self {
        Self {
            step,
            outcome,
            summary,
            details: Vec::new(),
            suggested_fix: None,
            duration: None,
        }
    }

    pub fn with_details(mut self, details: Vec<String>) -> Self {
        self.details = details;
        self
    }

    pub fn with_fix(mut self, fix: SuggestedFix) -> Self {
        self.suggested_fix = Some(fix);
        self
    }

    pub fn with_duration(mut self, duration: Duration) -> Self {
        self.duration = Some(duration);
        self
    }
}
