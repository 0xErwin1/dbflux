//! Staged, read-only connection diagnostics.
//!
//! [`run_diagnostics`] walks the ten [`DiagnosticStep`]s in order against one
//! connection profile and returns a [`DiagnosticReport`]. It blocks, so the UI
//! calls it from a background executor, follows it through the progress
//! callback and stops it through the cancellation token.
//!
//! The run never executes connection hooks (they are user commands with side
//! effects) and never writes to the database: every probe is a read.

mod access;
mod cancellable;
mod config;
mod endpoint;
mod input;
mod lazy_access;
mod network;
mod run;
mod session;

#[cfg(test)]
mod tests;

use std::time::Duration;

use dbflux_core::{CancelToken, CheckResult, DiagnosticReport, DiagnosticStep};

pub use endpoint::access_endpoint;
pub use input::{AccessEndpoint, AccessEndpointKind, DiagnosticsInput};
pub use lazy_access::LazyAccessManager;
pub use run::cancelled_result;

/// How many times the safe-query step pings the server.
const PING_ATTEMPTS: usize = 3;

/// A ping answer slower than this turns the safe-query step into a warning.
pub const SLOW_RESPONSE_THRESHOLD: Duration = Duration::from_millis(1500);

/// Longest the reachability step waits for one TCP connect.
pub const REACHABILITY_TIMEOUT: Duration = Duration::from_secs(5);

/// Longest the DNS step waits for the resolver.
pub const DNS_TIMEOUT: Duration = Duration::from_secs(5);

/// What the runner reports while it works.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiagnosticProgress {
    StepStarted(DiagnosticStep),
    StepFinished(CheckResult),
}

/// Tunable limits of a run. `Default` carries the production values.
#[derive(Debug, Clone)]
pub(crate) struct RunSettings {
    pub(crate) ping_attempts: usize,
    pub(crate) slow_response_threshold: Duration,
    pub(crate) reachability_timeout: Duration,
    pub(crate) dns_timeout: Duration,
    /// Home directory whose `.ssh/config` resolves SSH config aliases; `None`
    /// uses the current user's, as the SSH dial does.
    pub(crate) ssh_home: Option<std::path::PathBuf>,
}

impl Default for RunSettings {
    fn default() -> Self {
        Self {
            ping_attempts: PING_ATTEMPTS,
            slow_response_threshold: SLOW_RESPONSE_THRESHOLD,
            reachability_timeout: REACHABILITY_TIMEOUT,
            dns_timeout: DNS_TIMEOUT,
            ssh_home: None,
        }
    }
}

/// Runs every diagnostic step and returns the report.
///
/// `cancel` is checked before each step and while a step waits on the network
/// (connect, tunnel, probes, pings); once it is set the step in flight and the
/// remaining steps are reported as skipped and the report is still returned.
/// Work that cannot be interrupted finishes on a helper thread that closes
/// what it produced. `on_progress`
/// sees `StepStarted` and `StepFinished` for each step in order (a skipped
/// step only gets `StepFinished`). The connection and any tunnel opened for the
/// run are closed before this returns.
pub fn run_diagnostics(
    input: DiagnosticsInput,
    cancel: &CancelToken,
    on_progress: impl FnMut(DiagnosticProgress),
) -> DiagnosticReport {
    run::run(input, cancel, RunSettings::default(), on_progress)
}

#[cfg(test)]
pub(crate) fn run_diagnostics_with_settings(
    input: DiagnosticsInput,
    cancel: &CancelToken,
    settings: RunSettings,
    on_progress: impl FnMut(DiagnosticProgress),
) -> DiagnosticReport {
    run::run(input, cancel, settings, on_progress)
}
