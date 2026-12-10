use std::time::{Duration, Instant};

use dbflux_core::{
    CheckOutcome, CheckResult, CheckSummary, Connection, ConnectionOverrides, DbError,
    DiagnosticProbe, DiagnosticStep, ExecutionClassification, PrivilegeObservation, QueryRequest,
    SuggestedFix, WritePrivilege,
};

use super::cancellable::{Interrupted, run_cancellable};
use super::run::{Run, close_connection};

/// Longest server version text the report shows.
const VERSION_TEXT_LIMIT: usize = 80;

/// What the live connection says about itself, read once after sign-in.
pub(super) struct SessionFacts {
    user: Option<String>,
    server_version: Option<String>,
    privileges: Option<Result<DiagnosticProbe<PrivilegeObservation>, DbError>>,
}

impl SessionFacts {
    fn read(connection: &dyn Connection) -> Self {
        let privileges = connection.diagnose_privileges();
        let user = match &privileges {
            Ok(DiagnosticProbe::Supported(observation)) => observation.user.clone(),
            _ => None,
        };

        Self {
            user,
            server_version: read_server_version(connection),
            privileges: Some(privileges),
        }
    }
}

/// The server version through the driver's own version query, as a metadata
/// read. A driver without one, or a query that fails, leaves it unknown.
fn read_server_version(connection: &dyn Connection) -> Option<String> {
    let query = connection.version_query().ok()?;
    let request =
        QueryRequest::new(query).with_confirmed_ceiling(ExecutionClassification::Metadata);
    let result = connection
        .execute(&QueryRequest {
            limit: Some(1),
            ..request
        })
        .ok()?;

    let text = result.rows.first()?.first()?.as_display_string();
    let short = short_version(text.lines().next()?);
    (!short.is_empty()).then(|| short.chars().take(VERSION_TEXT_LIMIT).collect::<String>())
}

/// Keeps the product and release of a version banner: engines such as
/// PostgreSQL append the build ("(Debian …) on x86_64…, compiled by …"), which
/// does not fit a report row.
fn short_version(line: &str) -> &str {
    const BUILD_MARKERS: [&str; 3] = [" (", " on ", ", "];

    let end = BUILD_MARKERS
        .iter()
        .filter_map(|marker| line.find(marker))
        .min()
        .unwrap_or(line.len());

    line[..end].trim()
}

/// Why the driver connect failed, as far as the report can tell.
pub(super) struct ConnectFailure {
    pub(super) error: DbError,
}

impl ConnectFailure {
    /// A TLS or certificate problem, recognised from the driver's message
    /// because drivers report them through the general connection error.
    /// Quoted text is skipped (a database may be named `tls_test`) and the
    /// markers are whole words.
    fn is_tls(&self) -> bool {
        const MARKERS: [&str; 5] = ["tls", "ssl", "sslmode", "x509", "certificate"];
        let message = self.error.to_string().to_lowercase();
        let words = unquoted_words(&message);

        words.iter().any(|word| MARKERS.contains(&word.as_str()))
            || words.windows(2).any(
                |pair| matches!(pair, [first, second] if first == "self" && second == "signed"),
            )
    }

    /// The server got past sign-in far enough to say the database is missing.
    fn is_missing_database(&self) -> bool {
        matches!(self.error, DbError::ObjectNotFound(_))
    }

    /// The server answered and refused the sign-in, as far as its message
    /// says: drivers report that through the general connection error too.
    fn is_sign_in_rejection(&self) -> bool {
        const MARKERS: [&str; 6] = [
            "authentication failed",
            "password",
            "access denied",
            "login failed",
            "permission denied",
            "does not exist",
        ];
        let message = self.error.to_string().to_lowercase();
        MARKERS.iter().any(|marker| message.contains(marker))
    }

    /// The server's answer names a missing database, not a missing user. The
    /// PostgreSQL formatter prefixes it with "Database or user does not
    /// exist", so the specific phrase decides before the generic words do.
    fn names_missing_database(&self) -> bool {
        let message = self.error.to_string().to_lowercase();

        if message.contains("unknown database") || names_quoted_missing_database(&message) {
            return true;
        }

        message.contains("database")
            && message.contains("does not exist")
            && !message.contains("user")
            && !message.contains("role")
    }

    /// `reachable` is whether the network step already reached the endpoint:
    /// then a failed sign-in is the server's answer, not the network path.
    fn suggested_fix(&self, reachable: bool) -> SuggestedFix {
        match &self.error {
            DbError::AuthFailed(_) | DbError::PermissionDenied(_) => SuggestedFix::CheckCredentials,
            DbError::InvalidProfile(_) | DbError::ValueResolutionFailed(_) => {
                SuggestedFix::CheckConfiguration
            }
            DbError::ConnectionFailed(_) if self.names_missing_database() => {
                SuggestedFix::CheckDatabaseName
            }
            DbError::ConnectionFailed(_) if reachable || self.is_sign_in_rejection() => {
                SuggestedFix::CheckCredentials
            }
            DbError::ConnectionFailed(_) | DbError::Timeout | DbError::IoError(_) => {
                SuggestedFix::CheckNetworkPath
            }
            _ => SuggestedFix::CheckCredentials,
        }
    }
}

/// The words of `message` outside quotes, so a database or user named like a
/// keyword does not read as one. Underscores stay inside a word. A quote that
/// never closes, or an apostrophe inside a word ("doesn't"), is plain text.
fn unquoted_words(message: &str) -> Vec<String> {
    let mut outside = String::new();
    let mut previous: Option<char> = None;
    let mut characters = message.char_indices();

    while let Some((index, character)) = characters.next() {
        let opens = match character {
            '"' => true,
            '\'' => previous.is_none_or(|before| !before.is_alphanumeric()),
            _ => false,
        };
        let closing = opens
            .then(|| message[index + 1..].find(character))
            .flatten();

        match closing {
            Some(offset) => {
                outside.push(' ');
                let skip_to = index + 1 + offset + 1;
                while characters
                    .clone()
                    .next()
                    .is_some_and(|(next, _)| next < skip_to)
                {
                    characters.next();
                }
                previous = Some(' ');
            }
            None => {
                outside.push(character);
                previous = Some(character);
            }
        }
    }

    outside
        .split(|character: char| !(character.is_alphanumeric() || character == '_'))
        .filter(|word| !word.is_empty())
        .map(str::to_string)
        .collect()
}

/// `database "name" does not exist`, the server's own phrase.
fn names_quoted_missing_database(message: &str) -> bool {
    message.match_indices("database \"").any(|(index, phrase)| {
        let rest = &message[index + phrase.len()..];
        rest.split_once('"')
            .is_some_and(|(_, after)| after.starts_with(" does not exist"))
    })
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

/// A rejected sign-in: the summary carries the driver's message, the details
/// what the driver added to it and what the earlier steps established.
fn sign_in_failure(error: &DbError, fix: SuggestedFix, reachable: bool) -> CheckResult {
    let message = error.to_string();
    let mut details = Vec::new();

    if let Some(formatted) = error.formatted() {
        for line in [&formatted.detail, &formatted.hint].into_iter().flatten() {
            if *line != message {
                details.push(line.clone());
            }
        }
    }

    if reachable {
        details.push("The server was reachable, so it answered the sign-in itself.".to_string());
    }

    CheckResult::new(
        DiagnosticStep::Authentication,
        CheckOutcome::Failed,
        CheckSummary::Error { message },
    )
    .with_details(details)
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
    #[allow(clippy::result_large_err)]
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
        let driver = self.driver.clone();
        let ssh_secret = self.ssh_secret.clone();
        let used_pipeline = self.used_pipeline;

        let connected = run_cancellable(
            &self.cancel.clone(),
            move || {
                if used_pipeline {
                    driver.connect_with_overrides(&profile, &ConnectionOverrides::new(password))
                } else {
                    driver.connect_with_secrets(&profile, password.as_ref(), ssh_secret.as_ref())
                }
            },
            |connected| {
                if let Ok(mut connection) = connected {
                    close_connection(&mut connection);
                }
            },
        );

        match connected {
            Ok(Ok(connection)) => self.connection = Some(connection),
            Ok(Err(error)) => self.connect_failure = Some(ConnectFailure { error }),
            Err(Interrupted::WorkerLost) => {
                self.connect_failure = Some(ConnectFailure {
                    error: DbError::connection_failed("The driver connect ended unexpectedly."),
                });
            }
            Err(interrupted) => self.note_interrupted(interrupted),
        }
    }

    #[allow(clippy::result_large_err)]
    fn load_schema(&mut self) {
        if self.schema.is_some() || self.connection.is_none() {
            return;
        }
        self.schema = self.on_connection(|connection| connection.schema());
    }

    /// The user and server version, read once the sign-in succeeded.
    fn load_session_facts(&mut self) {
        if self.session_facts.is_none() {
            self.session_facts = self.on_connection(SessionFacts::read);
        }
    }

    // --- 5. TLS ---

    #[allow(clippy::result_large_err)]
    pub(super) fn check_tls(&mut self) -> CheckResult {
        let step = DiagnosticStep::Tls;
        self.ensure_connected();

        if self.connection.is_none() {
            return match &self.connect_failure {
                Some(failure) if failure.is_tls() => error_result(
                    step,
                    CheckOutcome::Failed,
                    &failure.error,
                    SuggestedFix::CheckTlsSettings,
                ),
                _ => skipped_needs_sign_in(step),
            };
        }

        let Some(probe) = self.on_connection(|connection| connection.diagnose_tls()) else {
            return skipped_needs_sign_in(step);
        };

        match probe {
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
            self.load_session_facts();
            let (user, server_version) = self
                .session_facts
                .as_ref()
                .map(|facts| (facts.user.clone(), facts.server_version.clone()))
                .unwrap_or_default();

            return CheckResult::new(
                step,
                CheckOutcome::Passed,
                CheckSummary::Authenticated {
                    user,
                    server_version,
                },
            );
        }

        if let Some(error) = &self.pending_sign_in_error {
            return sign_in_failure(error, SuggestedFix::CheckCredentials, self.reachable);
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
            Some(failure) => sign_in_failure(
                &failure.error,
                failure.suggested_fix(self.reachable),
                self.reachable,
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
        if self.connection.is_none() {
            return skipped_needs_sign_in(step);
        }

        self.load_session_facts();
        let Some(privileges) = self
            .session_facts
            .as_mut()
            .and_then(|facts| facts.privileges.take())
        else {
            return skipped_needs_sign_in(step);
        };

        let observation = match privileges {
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

    #[allow(clippy::result_large_err)]
    pub(super) fn check_safe_query(&mut self) -> CheckResult {
        let step = DiagnosticStep::SafeQuery;
        if self.connection.is_none() {
            return skipped_needs_sign_in(step);
        }

        let attempts = self.settings.ping_attempts.max(1);
        let pinged = self.on_connection(move |connection| {
            let mut latencies = Vec::with_capacity(attempts);
            for _ in 0..attempts {
                let started = Instant::now();
                connection.ping()?;
                latencies.push(started.elapsed());
            }
            Ok::<_, DbError>(latencies)
        });

        let latencies = match pinged {
            Some(Ok(latencies)) => latencies,
            Some(Err(error)) => {
                return error_result(
                    step,
                    CheckOutcome::Failed,
                    &error,
                    SuggestedFix::CheckNetworkPath,
                );
            }
            None => return skipped_needs_sign_in(step),
        };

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
