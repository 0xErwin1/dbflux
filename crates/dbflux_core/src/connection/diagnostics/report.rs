use std::time::Duration;

use super::{CheckOutcome, CheckResult, CheckSummary};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticVerdict {
    Passed,
    Degraded,
    Failed,
    /// The run was stopped before every step finished, and nothing failed.
    Stopped,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OutcomeCounts {
    pub passed: usize,
    pub warning: usize,
    pub limited: usize,
    pub failed: usize,
    pub not_supported: usize,
    pub skipped: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticReport {
    pub profile_name: String,
    pub driver_name: String,
    pub checks: Vec<CheckResult>,
    pub total_duration: Duration,
}

impl DiagnosticReport {
    /// `Failed` if any check failed, else `Stopped` if the run was stopped
    /// (a check ended as `SkippedCancelled`), else `Degraded` if any check
    /// warned or was limited, else `Passed`. Unsupported and other skipped
    /// checks never count.
    pub fn verdict(&self) -> DiagnosticVerdict {
        let counts = self.counts();

        if counts.failed > 0 {
            DiagnosticVerdict::Failed
        } else if self
            .checks
            .iter()
            .any(|check| check.summary == CheckSummary::SkippedCancelled)
        {
            DiagnosticVerdict::Stopped
        } else if counts.warning > 0 || counts.limited > 0 {
            DiagnosticVerdict::Degraded
        } else {
            DiagnosticVerdict::Passed
        }
    }

    /// The first failed check in report order.
    pub fn failing_step(&self) -> Option<&CheckResult> {
        self.checks
            .iter()
            .find(|check| check.outcome == CheckOutcome::Failed)
    }

    pub fn counts(&self) -> OutcomeCounts {
        let mut counts = OutcomeCounts::default();

        for check in &self.checks {
            match check.outcome {
                CheckOutcome::Passed => counts.passed += 1,
                CheckOutcome::Warning => counts.warning += 1,
                CheckOutcome::Limited => counts.limited += 1,
                CheckOutcome::Failed => counts.failed += 1,
                CheckOutcome::NotSupported => counts.not_supported += 1,
                CheckOutcome::Skipped => counts.skipped += 1,
            }
        }

        counts
    }
}
