//! Staged connection diagnostics: the report model, the driver probe seam and
//! the redacted Markdown renderer. Running the stages lives in `dbflux_app`.

mod markdown;
mod probe;
mod redact;
mod report;
mod result;
mod step;
mod text;

#[cfg(test)]
mod tests;

pub use probe::{DiagnosticProbe, PrivilegeObservation, TlsObservation};
pub use redact::redact_text;
pub use report::{DiagnosticReport, DiagnosticVerdict, OutcomeCounts};
pub use result::{CheckOutcome, CheckResult, CheckSummary, SuggestedFix};
pub use step::{DiagnosticGroup, DiagnosticStep};
pub use text::{EnglishReportText, ReportLabel, ReportText};
