use std::time::Duration;

use dbflux_core::{
    CheckOutcome, CheckSummary, DiagnosticStep, DiagnosticVerdict, ReportLabel, ReportText,
    SuggestedFix,
};

/// The report wording of the connection manager: every string comes from the
/// i18n catalog, so the panel and the copied Markdown speak the user's language.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct UiReportText;

/// "412 ms" under a second, "1.4 s" above it, as the Markdown renderer does.
pub(super) fn format_duration(duration: Duration) -> String {
    if duration < Duration::from_secs(1) {
        format!("{} ms", duration.as_millis())
    } else {
        format!("{:.1} s", duration.as_secs_f64())
    }
}

fn milliseconds(duration: Duration) -> String {
    format!("{} ms", duration.as_millis())
}

fn or_unknown(value: &Option<String>) -> String {
    value
        .clone()
        .unwrap_or_else(|| dbflux_i18n::t!("connection_diagnostics.summary.unknown"))
}

impl ReportText for UiReportText {
    fn label(&self, label: ReportLabel) -> String {
        match label {
            ReportLabel::Title => dbflux_i18n::t!("connection_diagnostics.label.title"),
            ReportLabel::Profile => dbflux_i18n::t!("connection_diagnostics.label.profile"),
            ReportLabel::Driver => dbflux_i18n::t!("connection_diagnostics.label.driver"),
            ReportLabel::Verdict => dbflux_i18n::t!("connection_diagnostics.label.verdict"),
            ReportLabel::Counts => dbflux_i18n::t!("connection_diagnostics.label.counts"),
            ReportLabel::TotalDuration => {
                dbflux_i18n::t!("connection_diagnostics.label.total_duration")
            }
            ReportLabel::Step => dbflux_i18n::t!("connection_diagnostics.label.step"),
            ReportLabel::Outcome => dbflux_i18n::t!("connection_diagnostics.label.outcome"),
            ReportLabel::Summary => dbflux_i18n::t!("connection_diagnostics.label.summary"),
            ReportLabel::Duration => dbflux_i18n::t!("connection_diagnostics.label.duration"),
            ReportLabel::SuggestedFix => {
                dbflux_i18n::t!("connection_diagnostics.label.suggested_fix")
            }
        }
    }

    fn step_name(&self, step: DiagnosticStep) -> String {
        match step {
            DiagnosticStep::Configuration => {
                dbflux_i18n::t!("connection_diagnostics.step.configuration")
            }
            DiagnosticStep::Dns => dbflux_i18n::t!("connection_diagnostics.step.dns"),
            DiagnosticStep::TunnelAndProxy => {
                dbflux_i18n::t!("connection_diagnostics.step.tunnel_and_proxy")
            }
            DiagnosticStep::NetworkReachability => {
                dbflux_i18n::t!("connection_diagnostics.step.network_reachability")
            }
            DiagnosticStep::Tls => dbflux_i18n::t!("connection_diagnostics.step.tls"),
            DiagnosticStep::Authentication => {
                dbflux_i18n::t!("connection_diagnostics.step.authentication")
            }
            DiagnosticStep::DatabaseSelection => {
                dbflux_i18n::t!("connection_diagnostics.step.database_selection")
            }
            DiagnosticStep::BasicPermissions => {
                dbflux_i18n::t!("connection_diagnostics.step.basic_permissions")
            }
            DiagnosticStep::MetadataAccess => {
                dbflux_i18n::t!("connection_diagnostics.step.metadata_access")
            }
            DiagnosticStep::SafeQuery => dbflux_i18n::t!("connection_diagnostics.step.safe_query"),
        }
    }

    fn outcome_label(&self, outcome: CheckOutcome) -> String {
        match outcome {
            CheckOutcome::Passed => dbflux_i18n::t!("connection_diagnostics.outcome.passed"),
            CheckOutcome::Warning => dbflux_i18n::t!("connection_diagnostics.outcome.warning"),
            CheckOutcome::Limited => dbflux_i18n::t!("connection_diagnostics.outcome.limited"),
            CheckOutcome::Failed => dbflux_i18n::t!("connection_diagnostics.outcome.failed"),
            CheckOutcome::NotSupported => {
                dbflux_i18n::t!("connection_diagnostics.outcome.not_supported")
            }
            CheckOutcome::Skipped => dbflux_i18n::t!("connection_diagnostics.outcome.skipped"),
        }
    }

    fn verdict_label(&self, verdict: DiagnosticVerdict) -> String {
        match verdict {
            DiagnosticVerdict::Passed => dbflux_i18n::t!("connection_diagnostics.verdict.passed"),
            DiagnosticVerdict::Degraded => {
                dbflux_i18n::t!("connection_diagnostics.verdict.degraded")
            }
            DiagnosticVerdict::Failed => dbflux_i18n::t!("connection_diagnostics.verdict.failed"),
            DiagnosticVerdict::Stopped => {
                dbflux_i18n::t!("connection_diagnostics.verdict.stopped")
            }
        }
    }

    fn summary(&self, summary: &CheckSummary) -> String {
        match summary {
            CheckSummary::ConfigurationValid => {
                dbflux_i18n::t!("connection_diagnostics.summary.configuration_valid")
            }
            CheckSummary::Error { message } => message.clone(),
            CheckSummary::Resolved { addresses } => dbflux_i18n::t!(
                "connection_diagnostics.summary.resolved",
                addresses = addresses.join(", ")
            ),
            CheckSummary::NoTunnelOrProxy => {
                dbflux_i18n::t!("connection_diagnostics.summary.no_tunnel_or_proxy")
            }
            CheckSummary::TunnelAndProxyReady => {
                dbflux_i18n::t!("connection_diagnostics.summary.tunnel_and_proxy_ready")
            }
            CheckSummary::Reachable { address, latency } => dbflux_i18n::t!(
                "connection_diagnostics.summary.reachable",
                address = address.as_str(),
                latency = milliseconds(*latency)
            ),
            CheckSummary::TlsNegotiated { version, cipher } => dbflux_i18n::t!(
                "connection_diagnostics.summary.tls_negotiated",
                version = or_unknown(version),
                cipher = or_unknown(cipher)
            ),
            CheckSummary::TlsNotUsed => {
                dbflux_i18n::t!("connection_diagnostics.summary.tls_not_used")
            }
            CheckSummary::Authenticated {
                user,
                server_version,
            } => match (user, server_version) {
                (Some(user), Some(server_version)) => dbflux_i18n::t!(
                    "connection_diagnostics.summary.authenticated.both",
                    user = user.as_str(),
                    server_version = server_version.as_str()
                ),
                (Some(user), None) => dbflux_i18n::t!(
                    "connection_diagnostics.summary.authenticated.user_only",
                    user = user.as_str()
                ),
                (None, Some(server_version)) => dbflux_i18n::t!(
                    "connection_diagnostics.summary.authenticated.version_only",
                    server_version = server_version.as_str()
                ),
                (None, None) => {
                    dbflux_i18n::t!("connection_diagnostics.summary.authenticated.neither")
                }
            },
            CheckSummary::DatabaseSelected { database } => dbflux_i18n::t!(
                "connection_diagnostics.summary.database_selected",
                database = database.as_str()
            ),
            CheckSummary::PrivilegesWritable { user } => dbflux_i18n::t!(
                "connection_diagnostics.summary.privileges_writable",
                user = or_unknown(user)
            ),
            CheckSummary::PrivilegesReadOnly { user } => dbflux_i18n::t!(
                "connection_diagnostics.summary.privileges_read_only",
                user = or_unknown(user)
            ),
            CheckSummary::PrivilegesUnknown => {
                dbflux_i18n::t!("connection_diagnostics.summary.privileges_unknown")
            }
            CheckSummary::MetadataListed { count: 1 } => {
                dbflux_i18n::t!("connection_diagnostics.summary.metadata_listed.one")
            }
            CheckSummary::MetadataListed { count } => dbflux_i18n::t!(
                "connection_diagnostics.summary.metadata_listed.many",
                count = count
            ),
            CheckSummary::QueryAnswered { latency } => dbflux_i18n::t!(
                "connection_diagnostics.summary.query_answered",
                latency = milliseconds(*latency)
            ),
            CheckSummary::SlowResponse { latency } => dbflux_i18n::t!(
                "connection_diagnostics.summary.slow_response",
                latency = milliseconds(*latency)
            ),
            CheckSummary::SkippedNeedsSignIn => {
                dbflux_i18n::t!("connection_diagnostics.summary.skipped_needs_sign_in")
            }
            CheckSummary::SkippedEarlierStepFailed => {
                dbflux_i18n::t!("connection_diagnostics.summary.skipped_earlier_step_failed")
            }
            CheckSummary::SkippedCancelled => {
                dbflux_i18n::t!("connection_diagnostics.summary.skipped_cancelled")
            }
            CheckSummary::NotSupportedByDriver => {
                dbflux_i18n::t!("connection_diagnostics.summary.not_supported_by_driver")
            }
            CheckSummary::NotApplicable => {
                dbflux_i18n::t!("connection_diagnostics.summary.not_applicable")
            }
        }
    }

    fn suggested_fix(&self, fix: SuggestedFix) -> String {
        match fix {
            SuggestedFix::CheckConfiguration => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_configuration")
            }
            SuggestedFix::CheckHostName => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_host_name")
            }
            SuggestedFix::CheckNetworkPath => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_network_path")
            }
            SuggestedFix::CheckTunnelAndProxy => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_tunnel_and_proxy")
            }
            SuggestedFix::CheckTlsSettings => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_tls_settings")
            }
            SuggestedFix::CheckCredentials => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_credentials")
            }
            SuggestedFix::CheckDatabaseName => {
                dbflux_i18n::t!("connection_diagnostics.fix.check_database_name")
            }
            SuggestedFix::RequestPrivileges => {
                dbflux_i18n::t!("connection_diagnostics.fix.request_privileges")
            }
            SuggestedFix::RetryLater => dbflux_i18n::t!("connection_diagnostics.fix.retry_later"),
        }
    }
}
