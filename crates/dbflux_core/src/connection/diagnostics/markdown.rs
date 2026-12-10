use std::time::Duration;

use super::redact::redact_text;
use super::{CheckOutcome, CheckResult, DiagnosticReport, ReportLabel, ReportText};

fn format_duration(duration: Duration) -> String {
    if duration < Duration::from_secs(1) {
        format!("{} ms", duration.as_millis())
    } else {
        format!("{:.1} s", duration.as_secs_f64())
    }
}

/// Redacts a free-text value and makes it safe inside one Markdown table cell
/// or list item.
fn clean(value: &str) -> String {
    redact_text(value)
        .replace('|', "\\|")
        .replace(['\r', '\n'], " ")
}

fn needs_detail_section(check: &CheckResult) -> bool {
    matches!(
        check.outcome,
        CheckOutcome::Failed | CheckOutcome::Warning | CheckOutcome::Limited
    ) && (!check.details.is_empty() || check.suggested_fix.is_some())
}

impl DiagnosticReport {
    /// Renders the report as Markdown. Every free-text value goes through
    /// redaction; the user should still review it before sharing.
    pub fn to_markdown(&self, text: &dyn ReportText) -> String {
        let counts = self.counts();
        let mut output = String::new();

        output.push_str(&format!("# {}\n\n", text.label(ReportLabel::Title)));
        output.push_str(&format!(
            "- **{}:** {}\n",
            text.label(ReportLabel::Profile),
            clean(&self.profile_name)
        ));
        output.push_str(&format!(
            "- **{}:** {}\n",
            text.label(ReportLabel::Driver),
            clean(&self.driver_name)
        ));
        output.push_str(&format!(
            "- **{}:** {}\n",
            text.label(ReportLabel::Verdict),
            text.verdict_label(self.verdict())
        ));

        let counted = [
            (CheckOutcome::Passed, counts.passed),
            (CheckOutcome::Warning, counts.warning),
            (CheckOutcome::Limited, counts.limited),
            (CheckOutcome::Failed, counts.failed),
            (CheckOutcome::NotSupported, counts.not_supported),
            (CheckOutcome::Skipped, counts.skipped),
        ]
        .iter()
        .map(|(outcome, count)| format!("{count} {}", text.outcome_label(*outcome)))
        .collect::<Vec<_>>()
        .join(", ");

        output.push_str(&format!(
            "- **{}:** {counted}\n",
            text.label(ReportLabel::Counts)
        ));
        output.push_str(&format!(
            "- **{}:** {}\n\n",
            text.label(ReportLabel::TotalDuration),
            format_duration(self.total_duration)
        ));

        output.push_str(&format!(
            "| # | {} | {} | {} | {} |\n|---|---|---|---|---|\n",
            text.label(ReportLabel::Step),
            text.label(ReportLabel::Outcome),
            text.label(ReportLabel::Summary),
            text.label(ReportLabel::Duration),
        ));

        for check in &self.checks {
            output.push_str(&format!(
                "| {} | {} | {} | {} | {} |\n",
                check.step.number(),
                text.step_name(check.step),
                text.outcome_label(check.outcome),
                clean(&text.summary(&check.summary)),
                check
                    .duration
                    .map_or_else(|| "-".to_string(), format_duration),
            ));
        }

        for check in self
            .checks
            .iter()
            .filter(|check| needs_detail_section(check))
        {
            output.push_str(&format!(
                "\n### {}. {} — {}\n\n",
                check.step.number(),
                text.step_name(check.step),
                text.outcome_label(check.outcome)
            ));

            for detail in &check.details {
                output.push_str(&format!("- {}\n", clean(detail)));
            }

            if let Some(fix) = check.suggested_fix {
                output.push_str(&format!(
                    "- **{}:** {}\n",
                    text.label(ReportLabel::SuggestedFix),
                    clean(&text.suggested_fix(fix))
                ));
            }
        }

        output
    }
}
