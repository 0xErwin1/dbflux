use std::time::{Duration, Instant};

use dbflux_core::{
    CheckOutcome, CheckResult, CheckSummary, ConnectionOverrides, DbError, DiagnosticProbe,
    DiagnosticStep, SuggestedFix, WritePrivilege,
};

use super::run::Run;

/// Why the driver connect failed, as far as the report can tell.
pub(super) struct ConnectFailure {
    pub(super) error: DbError,
}

impl ConnectFailure {
    /// A TLS or certificate problem, recognised from the driver's message
    /// because drivers report them through the general connection error.
    fn is_tls(&self) -> bool {
        const MARKERS: [&str; 6] = [
            "tls",
            "ssl",
            "certificate",
            "x509",
            "self signed",
            "self-signed",
        ];
        let message = self.error.to_string().to_lowercase();
        MARKERS.iter().any(|marker| message.contains(marker))
    }

    /// The server got past sign-in far enough to say the database is missing.
    fn is_missing_database(&self) -> bool {
        matches!(self.error, DbError::ObjectNotFound(_))
    }

    fn suggested_fix(&self) -> SuggestedFix {
        match self.error {
            DbError::AuthFailed(_) | DbError::PermissionDenied(_) => SuggestedFix::CheckCredentials,
            DbError::InvalidProfile(_) | DbError::ValueResolutionFailed(_) => {
                SuggestedFix::CheckConfiguration
            }
            DbError::ConnectionFailed(_) | DbError::Timeout | DbError::IoError(_) => {
                SuggestedFix::CheckNetworkPath
            }
            _ => SuggestedFix::CheckCredentials,
        }
    }
}

fn error_result(
    step: DiagnosticStep,
    outcome: CheckOutcome,
    error: &DbError,
    fix: SuggestedFix,
) -> CheckResult {
    let message = error.to_string();
    CheckResult::new(
        step,
        outcome,
        CheckSummary::Error {
            message: message.clone(),
        },
    )
    .with_details(vec![message])
    .with_fix(fix)
}

fn skipped_needs_sign_in(step: DiagnosticStep) -> CheckResult {
    CheckResult::new(
        step,
        CheckOutcome::Skipped,
        CheckSummary::SkippedNeedsSignIn,
    )
}

fn not_supported(step: DiagnosticStep) -> CheckResult {
    CheckResult::new(
        step,
        CheckOutcome::NotSupported,
        CheckSummary::NotSupportedByDriver,
    )
}

impl Run {
    /// Connects once, the first time a step needs the session. Only the
    /// driver connect is attempted here; the pipeline already ran.
    fn ensure_connected(&mut self) {
        if self.connect_attempted {
            return;
        }
        self.connect_attempted = true;

        if self.pending_sign_in_error.is_some() {
            return;
        }

        let mut profile = self.effective_profile().clone();
        if let Some(handle) = &self.access_handle
            && handle.is_tunneled()
        {
            self.driver
                .redirect_to_tunnel(&mut profile, handle.local_port());
        }

        let password = self.password();
        let connected = if self.used_pipeline {
            self.driver
                .connect_with_overrides(&profile, &ConnectionOverrides::new(password))
        } else {
            self.driver
                .connect_with_secrets(&profile, password.as_ref(), self.ssh_secret.as_ref())
        };

        match connected {
            Ok(connection) => self.connection = Some(connection),
            Err(error) => self.connect_failure = Some(ConnectFailure { error }),
        }
    }

    fn load_schema(&mut self) {
        if self.schema.is_some() {
            return;
        }
        if let Some(connection) = &self.connection {
            self.schema = Some(connection.schema());
        }
    }

    // --- 5. TLS ---

    pub(super) fn check_tls(&mut self) -> CheckResult {
        let step = DiagnosticStep::Tls;
        self.ensure_connected();

        let Some(connection) = &self.connection else {
            return match &self.connect_failure {
                Some(failure) if failure.is_tls() => error_result(
                    step,
                    CheckOutcome::Failed,
                    &failure.error,
                    SuggestedFix::CheckTlsSettings,
                ),
                _ => skipped_needs_sign_in(step),
            };
        };

        match connection.diagnose_tls() {
            Ok(DiagnosticProbe::NotSupported) => not_supported(step),
            Ok(DiagnosticProbe::Supported(observation)) if observation.encrypted => {
                CheckResult::new(
                    step,
                    CheckOutcome::Passed,
                    CheckSummary::TlsNegotiated {
                        version: observation.version,
                        cipher: observation.cipher,
                    },
                )
            }
            Ok(DiagnosticProbe::Supported(_)) => {
                CheckResult::new(step, CheckOutcome::Warning, CheckSummary::TlsNotUsed)
                    .with_fix(SuggestedFix::CheckTlsSettings)
            }
            Err(error) => error_result(
                step,
                CheckOutcome::Warning,
                &error,
                SuggestedFix::CheckTlsSettings,
            ),
        }
    }

    // --- 6. Authentication ---

    pub(super) fn check_authentication(&mut self) -> CheckResult {
        let step = DiagnosticStep::Authentication;

        if self.connection.is_some() {
            return CheckResult::new(
                step,
                CheckOutcome::Passed,
                CheckSummary::Authenticated {
                    user: None,
                    server_version: None,
                },
            );
        }

        if let Some(error) = &self.pending_sign_in_error {
            return error_result(
                step,
                CheckOutcome::Failed,
                error,
                SuggestedFix::CheckCredentials,
            );
        }

        match &self.connect_failure {
            Some(failure) if failure.is_missing_database() => CheckResult::new(
                step,
                CheckOutcome::Passed,
                CheckSummary::Authenticated {
                    user: None,
                    server_version: None,
                },
            )
            .with_details(vec![
                "The server answered the sign-in far enough to report the database as missing."
                    .to_string(),
            ]),
            Some(failure) => error_result(
                step,
                CheckOutcome::Failed,
                &failure.error,
                failure.suggested_fix(),
            ),
            None => skipped_needs_sign_in(step),
        }
    }

    // --- 7. Database selection ---

    pub(super) fn check_database_selection(&mut self) -> CheckResult {
        let step = DiagnosticStep::DatabaseSelection;

        if self.connection.is_none() {
            return match &self.connect_failure {
                Some(failure) if failure.is_missing_database() => error_result(
                    step,
                    CheckOutcome::Failed,
                    &failure.error,
                    SuggestedFix::CheckDatabaseName,
                ),
                _ => skipped_needs_sign_in(step),
            };
        }

        self.load_schema();
        let from_schema = match &self.schema {
            Some(Ok(schema)) => schema.current_database().map(str::to_string),
            _ => None,
        };

        match from_schema.or_else(|| self.effective_profile().config.database()) {
            Some(database) => CheckResult::new(
                step,
                CheckOutcome::Passed,
                CheckSummary::DatabaseSelected { database },
            ),
            None => not_supported(step),
        }
    }

    // --- 8. Basic permissions ---

    pub(super) fn check_permissions(&mut self) -> CheckResult {
        let step = DiagnosticStep::BasicPermissions;
        let Some(connection) = &self.connection else {
            return skipped_needs_sign_in(step);
        };

        let observation = match connection.diagnose_privileges() {
            Ok(DiagnosticProbe::NotSupported) => return not_supported(step),
            Ok(DiagnosticProbe::Supported(observation)) => observation,
            Err(DbError::PermissionDenied(error)) => {
                return error_result(
                    step,
                    CheckOutcome::Limited,
                    &DbError::PermissionDenied(error),
                    SuggestedFix::RequestPrivileges,
                );
            }
            Err(error) => {
                return error_result(
                    step,
                    CheckOutcome::Warning,
                    &error,
                    SuggestedFix::RetryLater,
                );
            }
        };

        let user = observation.user;
        let limited =
            observation.write == WritePrivilege::ReadOnly || !observation.limitations.is_empty();

        if limited {
            let summary = match observation.write {
                WritePrivilege::ReadOnly => CheckSummary::PrivilegesReadOnly { user },
                _ => CheckSummary::PrivilegesUnknown,
            };
            return CheckResult::new(step, CheckOutcome::Limited, summary)
                .with_details(observation.limitations)
                .with_fix(SuggestedFix::RequestPrivileges);
        }

        let summary = match observation.write {
            WritePrivilege::Writable => CheckSummary::PrivilegesWritable { user },
            _ => CheckSummary::PrivilegesUnknown,
        };
        CheckResult::new(step, CheckOutcome::Passed, summary)
    }

    // --- 9. Metadata access ---

    pub(super) fn check_metadata(&mut self) -> CheckResult {
        let step = DiagnosticStep::MetadataAccess;
        if self.connection.is_none() {
            return skipped_needs_sign_in(step);
        }

        self.load_schema();
        match &self.schema {
            Some(Ok(schema)) => CheckResult::new(
                step,
                CheckOutcome::Passed,
                CheckSummary::MetadataListed {
                    count: schema.databases().len() + schema.schemas().len(),
                },
            ),
            Some(Err(error @ DbError::PermissionDenied(_))) => error_result(
                step,
                CheckOutcome::Limited,
                error,
                SuggestedFix::RequestPrivileges,
            ),
            Some(Err(error)) => {
                error_result(step, CheckOutcome::Failed, error, SuggestedFix::RetryLater)
            }
            None => skipped_needs_sign_in(step),
        }
    }

    // --- 10. Safe query ---

    pub(super) fn check_safe_query(&mut self) -> CheckResult {
        let step = DiagnosticStep::SafeQuery;
        let Some(connection) = &self.connection else {
            return skipped_needs_sign_in(step);
        };

        let attempts = self.settings.ping_attempts.max(1);
        let mut latencies = Vec::with_capacity(attempts);
        for _ in 0..attempts {
            let started = Instant::now();
            if let Err(error) = connection.ping() {
                return error_result(
                    step,
                    CheckOutcome::Failed,
                    &error,
                    SuggestedFix::CheckNetworkPath,
                );
            }
            latencies.push(started.elapsed());
        }

        let total: Duration = latencies.iter().sum();
        let latency = total / attempts as u32;
        let details = latencies
            .iter()
            .map(|latency| format!("Ping answered in {} ms", latency.as_millis()))
            .collect();

        if latency > self.settings.slow_response_threshold {
            CheckResult::new(
                step,
                CheckOutcome::Warning,
                CheckSummary::SlowResponse { latency },
            )
            .with_details(details)
            .with_fix(SuggestedFix::RetryLater)
        } else {
            CheckResult::new(
                step,
                CheckOutcome::Passed,
                CheckSummary::QueryAnswered { latency },
            )
            .with_details(details)
        }
    }
}
