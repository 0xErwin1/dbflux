use std::time::Duration;

use super::{CheckOutcome, CheckSummary, DiagnosticStep, DiagnosticVerdict, SuggestedFix};

/// Fixed labels of the rendered report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportLabel {
    Title,
    Profile,
    Driver,
    Verdict,
    Counts,
    TotalDuration,
    Step,
    Outcome,
    Summary,
    Duration,
    SuggestedFix,
}

/// Maps report data to human text. The UI implements it with its i18n
/// catalog; `EnglishReportText` is the fallback and the one used by tests.
pub trait ReportText {
    fn label(&self, label: ReportLabel) -> String;
    fn step_name(&self, step: DiagnosticStep) -> String;
    fn outcome_label(&self, outcome: CheckOutcome) -> String;
    fn verdict_label(&self, verdict: DiagnosticVerdict) -> String;
    fn summary(&self, summary: &CheckSummary) -> String;
    fn suggested_fix(&self, fix: SuggestedFix) -> String;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct EnglishReportText;

fn milliseconds(duration: Duration) -> String {
    format!("{} ms", duration.as_millis())
}

fn or_unknown(value: &Option<String>) -> &str {
    value.as_deref().unwrap_or("unknown")
}

impl ReportText for EnglishReportText {
    fn label(&self, label: ReportLabel) -> String {
        match label {
            ReportLabel::Title => "Connection diagnostics",
            ReportLabel::Profile => "Profile",
            ReportLabel::Driver => "Driver",
            ReportLabel::Verdict => "Verdict",
            ReportLabel::Counts => "Checks",
            ReportLabel::TotalDuration => "Duration",
            ReportLabel::Step => "Step",
            ReportLabel::Outcome => "Outcome",
            ReportLabel::Summary => "Summary",
            ReportLabel::Duration => "Duration",
            ReportLabel::SuggestedFix => "Suggested fix",
        }
        .to_string()
    }

    fn step_name(&self, step: DiagnosticStep) -> String {
        match step {
            DiagnosticStep::Configuration => "Configuration",
            DiagnosticStep::Dns => "DNS",
            DiagnosticStep::TunnelAndProxy => "Tunnel and proxy",
            DiagnosticStep::NetworkReachability => "Network reachability",
            DiagnosticStep::Tls => "TLS",
            DiagnosticStep::Authentication => "Authentication",
            DiagnosticStep::DatabaseSelection => "Database selection",
            DiagnosticStep::BasicPermissions => "Basic permissions",
            DiagnosticStep::MetadataAccess => "Metadata access",
            DiagnosticStep::SafeQuery => "Safe query",
        }
        .to_string()
    }

    fn outcome_label(&self, outcome: CheckOutcome) -> String {
        match outcome {
            CheckOutcome::Passed => "Passed",
            CheckOutcome::Warning => "Warning",
            CheckOutcome::Limited => "Limited",
            CheckOutcome::Failed => "Failed",
            CheckOutcome::NotSupported => "Not supported",
            CheckOutcome::Skipped => "Skipped",
        }
        .to_string()
    }

    fn verdict_label(&self, verdict: DiagnosticVerdict) -> String {
        match verdict {
            DiagnosticVerdict::Passed => "Passed",
            DiagnosticVerdict::Degraded => "Degraded",
            DiagnosticVerdict::Failed => "Failed",
            DiagnosticVerdict::Stopped => "Stopped",
        }
        .to_string()
    }

    fn summary(&self, summary: &CheckSummary) -> String {
        match summary {
            CheckSummary::ConfigurationValid => "Configuration is valid".to_string(),
            CheckSummary::Error { message } => message.clone(),
            CheckSummary::Resolved { addresses } => {
                format!("Resolved to {}", addresses.join(", "))
            }
            CheckSummary::NoTunnelOrProxy => "No tunnel or proxy configured".to_string(),
            CheckSummary::TunnelAndProxyReady => "Tunnel and proxy are ready".to_string(),
            CheckSummary::Reachable { address, latency } => {
                format!("Reached {address} in {}", milliseconds(*latency))
            }
            CheckSummary::TlsNegotiated { version, cipher } => {
                format!("{} with {}", or_unknown(version), or_unknown(cipher))
            }
            CheckSummary::TlsNotUsed => "The connection is not encrypted".to_string(),
            CheckSummary::Authenticated {
                user,
                server_version,
            } => match (user, server_version) {
                (Some(user), Some(version)) => format!("Signed in as {user} on server {version}"),
                (Some(user), None) => format!("Signed in as {user}"),
                (None, Some(version)) => format!("Signed in on server {version}"),
                (None, None) => "Signed in".to_string(),
            },
            CheckSummary::DatabaseSelected { database } => format!("Using database {database}"),
            CheckSummary::PrivilegesWritable { user } => {
                format!("{} can write", or_unknown(user))
            }
            CheckSummary::PrivilegesReadOnly { user } => {
                format!("{} is read-only", or_unknown(user))
            }
            CheckSummary::PrivilegesUnknown => {
                "Write privileges could not be determined".to_string()
            }
            CheckSummary::MetadataListed { count: 1 } => "Listed 1 object".to_string(),
            CheckSummary::MetadataListed { count } => format!("Listed {count} objects"),
            CheckSummary::QueryAnswered { latency } => {
                format!("Query answered in {}", milliseconds(*latency))
            }
            CheckSummary::SlowResponse { latency } => {
                format!("Slow response: {}", milliseconds(*latency))
            }
            CheckSummary::SkippedNeedsSignIn => "Needs a successful sign-in".to_string(),
            CheckSummary::SkippedEarlierStepFailed => "An earlier step failed".to_string(),
            CheckSummary::SkippedCancelled => "Stopped before this step".to_string(),
            CheckSummary::NotSupportedByDriver => "Not supported by this driver".to_string(),
            CheckSummary::NotApplicable => "Does not apply to this connection".to_string(),
        }
    }

    fn suggested_fix(&self, fix: SuggestedFix) -> String {
        match fix {
            SuggestedFix::CheckConfiguration => "Review the connection settings.",
            SuggestedFix::CheckHostName => "Check the host name and the DNS configuration.",
            SuggestedFix::CheckNetworkPath => {
                "Check the port, the firewall and that the server is running."
            }
            SuggestedFix::CheckTunnelAndProxy => "Check the SSH tunnel and proxy settings.",
            SuggestedFix::CheckTlsSettings => "Check the TLS mode and the certificates.",
            SuggestedFix::CheckCredentials => {
                "Check the user name, the password and the auth profile."
            }
            SuggestedFix::CheckDatabaseName => "Check that the database exists and is accessible.",
            SuggestedFix::RequestPrivileges => {
                "Ask an administrator to grant the missing privileges."
            }
            SuggestedFix::RetryLater => "Retry later or check the server load.",
        }
        .to_string()
    }
}
