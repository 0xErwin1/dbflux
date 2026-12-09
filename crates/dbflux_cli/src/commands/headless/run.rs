use std::borrow::BorrowMut;
use std::io::Write;
use std::path::{Path, PathBuf};

use dbflux_app::AppState;
use dbflux_app::headless::{
    ExecuteError, ExecuteRequest, HeadlessConnectOptions, HeadlessError, StatementResult, connect,
    execute, open_app_state, resolve_profile,
};
use dbflux_core::QueryResult;
use dbflux_core::secrecy::SecretString;
use dbflux_export::{ExportFormat, export};

use super::format::{self, FormatName};
use super::job::{Delivery, Job, Source};
use super::redact::Redactor;

const EXIT_QUERY_FAILURE: i32 = 1;
const EXIT_CONFIGURATION: i32 = 2;
const EXIT_POLICY: i32 = 3;

/// A failure with the exit code that reports it.
struct Fail {
    code: i32,
    message: String,
    /// The reader of stdout went away: nothing is printed and the exit code
    /// stays 0, because the command did what was asked.
    quiet: bool,
}

impl Fail {
    fn configuration(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_CONFIGURATION,
            message: message.into(),
            quiet: false,
        }
    }

    fn failure(message: impl Into<String>) -> Self {
        Self {
            code: EXIT_QUERY_FAILURE,
            message: message.into(),
            quiet: false,
        }
    }

    fn reader_gone() -> Self {
        Self {
            code: 0,
            message: String::new(),
            quiet: true,
        }
    }
}

impl From<HeadlessError> for Fail {
    fn from(error: HeadlessError) -> Self {
        let code = if error.is_configuration_error() {
            EXIT_CONFIGURATION
        } else {
            EXIT_QUERY_FAILURE
        };
        Self {
            code,
            message: error.to_string(),
            quiet: false,
        }
    }
}

impl From<&ExecuteError> for Fail {
    fn from(error: &ExecuteError) -> Self {
        let code = if error.is_policy_refusal() {
            EXIT_POLICY
        } else if error.is_configuration_error() {
            EXIT_CONFIGURATION
        } else {
            EXIT_QUERY_FAILURE
        };
        Self {
            code,
            message: error.to_string(),
            quiet: false,
        }
    }
}

/// A writer that remembers the last byte it wrote.
struct LastByte<'w> {
    inner: &'w mut dyn Write,
    last: Option<u8>,
}

impl<'w> LastByte<'w> {
    fn new(inner: &'w mut dyn Write) -> Self {
        Self { inner, last: None }
    }
}

impl Write for LastByte<'_> {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(buffer)?;
        if let Some(byte) = buffer.get(..written).and_then(<[u8]>::last) {
            self.last = Some(*byte);
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// The streams of one run. Messages for the user go through the redactor;
/// result data is written as it is.
struct Output<'a> {
    stdout: &'a mut dyn Write,
    stderr: &'a mut dyn Write,
    redactor: Redactor,
    wrote_result: bool,
}

impl Output<'_> {
    /// A line the command itself words ("3 rows affected", a warning). It
    /// carries no text from a driver, so nothing in it is redacted.
    fn notice(&mut self, line: &str) {
        self.write_line(line);
    }

    /// An error line. The message is redacted before the `error: ` prefix is
    /// added, so no secret, however short, can alter the prefix.
    fn error(&mut self, message: &str) {
        let redacted = self.redactor.redact(message);
        self.write_line(&format!("error: {}", single_line(&redacted)));
    }

    fn write_line(&mut self, line: &str) {
        if let Err(error) = writeln!(self.stderr, "{}", single_line(line)) {
            log::debug!("could not write to stderr: {error}");
        }
    }

    fn print_result_set(
        &mut self,
        result: &QueryResult,
        requested: Option<ExportFormat>,
    ) -> Result<(), Fail> {
        if let Some(affected) = affected_only(result) {
            self.notice(&format!("{affected} rows affected"));
            return Ok(());
        }

        let chosen = format::choose(&result.shape, requested).map_err(Fail::configuration)?;
        if self.wrote_result {
            self.stdout
                .write_all(b"\n")
                .map_err(|error| write_failure(&error))?;
        }
        let mut tracked = LastByte::new(&mut *self.stdout);
        export(result, chosen, &mut tracked).map_err(|error| write_failure(&error))?;
        // Some exporters (JSON) end without a newline; text formats get one so
        // the next result set starts after a blank line. Binary output is
        // written exactly as exported.
        if chosen != ExportFormat::Binary && tracked.last.is_some_and(|byte| byte != b'\n') {
            tracked
                .write_all(b"\n")
                .map_err(|error| write_failure(&error))?;
        }
        self.stdout.flush().map_err(|error| write_failure(&error))?;
        self.wrote_result = true;
        Ok(())
    }

    fn print_statements(
        &mut self,
        statements: &[StatementResult],
        requested: Option<ExportFormat>,
    ) -> Result<(), Fail> {
        for statement in statements {
            for set in statement.result.iter_result_sets() {
                self.print_result_set(set, requested)?;
            }
        }
        Ok(())
    }
}

fn single_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A failed write to stdout. A closed pipe means the reader left (`| head`),
/// which is not a failure of the statement.
fn write_failure(error: &(dyn std::error::Error + 'static)) -> Fail {
    if is_broken_pipe(error) {
        return Fail::reader_gone();
    }
    Fail::failure(format!("could not write the result: {error}"))
}

pub(super) fn is_broken_pipe(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(io_error) = error.downcast_ref::<std::io::Error>()
            && io_error.kind() == std::io::ErrorKind::BrokenPipe
        {
            return true;
        }
        // serde_json exposes the source of its I/O error, not the error itself,
        // so a bare broken pipe has no source to follow.
        if let Some(json_error) = error.downcast_ref::<serde_json::Error>()
            && json_error.io_error_kind() == Some(std::io::ErrorKind::BrokenPipe)
        {
            return true;
        }
        current = error.source();
    }
    false
}

/// A result that only reports how many rows a statement changed.
fn affected_only(result: &QueryResult) -> Option<u64> {
    match result.affected_rows {
        Some(affected) if result.columns.is_empty() && result.rows.is_empty() => Some(affected),
        _ => None,
    }
}

/// Runs `job` and returns the process exit code.
///
/// `open` supplies the app state (the real storage, or an isolated one in
/// tests), `env` reads environment variables, and the two writers receive
/// everything the command prints.
pub(super) fn run_job<S: BorrowMut<AppState>>(
    job: Job,
    open: impl FnOnce() -> Result<S, HeadlessError>,
    env: &dyn Fn(&str) -> Option<String>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    let mut output = Output {
        stdout,
        stderr,
        redactor: Redactor::default(),
        wrote_result: false,
    };
    match run_inner(job, open, env, &mut output) {
        Ok(()) => 0,
        Err(fail) => {
            if !fail.quiet {
                output.error(&fail.message);
            }
            fail.code
        }
    }
}

/// The real entry point: the user's own storage, the process environment and
/// the process streams.
pub(crate) fn run_job_on_process(job: Job) -> i32 {
    // Building the app state may start managed provider hosts, which the
    // process must stop before it exits, whatever the outcome.
    let _hosts = StopOnDrop(stop_managed_hosts);
    let mut stdout = std::io::stdout().lock();
    let mut stderr = std::io::stderr().lock();
    run_job(
        job,
        open_app_state,
        &|name| std::env::var(name).ok(),
        &mut stdout,
        &mut stderr,
    )
}

/// Runs its function when dropped, on every way out of the scope including a
/// panic.
pub(super) struct StopOnDrop<F: FnMut()>(pub(super) F);

impl<F: FnMut()> Drop for StopOnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// Stops the host processes the app state started, as the desktop app does
/// when it exits.
fn stop_managed_hosts() {
    // The counts are not reported: a headless command has no logger, and its
    // output streams carry only results and errors.
    let _stopped_driver_hosts = dbflux_driver_ipc::shutdown_managed_hosts();
    let _stopped_auth_hosts = dbflux_ipc::shutdown_managed_auth_provider_hosts();
    let _stopped_value_hosts = dbflux_ipc::shutdown_managed_secret_provider_hosts();
}

fn run_inner<S: BorrowMut<AppState>>(
    job: Job,
    open: impl FnOnce() -> Result<S, HeadlessError>,
    env: &dyn Fn(&str) -> Option<String>,
    output: &mut Output<'_>,
) -> Result<(), Fail> {
    let Job {
        connection,
        source,
        mode,
        delivery,
    } = job;

    let delivery = ResolvedDelivery::new(delivery)?;
    let text = read_source(source)?;
    let password = read_password(connection.password_env.as_deref(), env, output)?;

    let mut owned = open()?;
    let state: &mut AppState = owned.borrow_mut();
    let profile_id = resolve_profile(state, &connection.profile)?;
    let options = HeadlessConnectOptions {
        password,
        secrets: output.redactor.registry(),
        ..HeadlessConnectOptions::default()
    };
    connect(state, profile_id, &options)?;

    let request = ExecuteRequest {
        text,
        mode,
        confirm_dangerous: connection.confirm_dangerous,
    };
    match execute(state, profile_id, &request) {
        Ok(outcome) => delivery.deliver(&outcome.results, output),
        Err(error) => {
            if let ExecuteError::Query { completed, .. } = &error
                && let Err(print_failure) = delivery.deliver_partial(completed, output)
                && !print_failure.quiet
            {
                output.error(&print_failure.message);
            }
            Err(Fail::from(&error))
        }
    }
}

fn read_source(source: Source) -> Result<String, Fail> {
    match source {
        Source::Text(text) => Ok(text),
        Source::File(path) => std::fs::read_to_string(&path).map_err(|error| {
            Fail::configuration(format!("could not read {}: {error}", path.display()))
        }),
    }
}

/// The password named by `--password-env`. An unset or empty variable is a
/// configuration error rather than a silent fallback to no password.
fn read_password(
    variable: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
    output: &mut Output<'_>,
) -> Result<Option<SecretString>, Fail> {
    let Some(variable) = variable else {
        return Ok(None);
    };
    match env(variable) {
        Some(value) if !value.is_empty() => {
            output.redactor.add_secret(&value);
            Ok(Some(SecretString::from(value)))
        }
        _ => Err(Fail::configuration(format!(
            "environment variable {variable} is not set or is empty"
        ))),
    }
}

/// The delivery with its format settled before anything runs.
enum ResolvedDelivery {
    Stdout { format: Option<ExportFormat> },
    File { path: PathBuf, format: ExportFormat },
}

impl ResolvedDelivery {
    fn new(delivery: Delivery) -> Result<Self, Fail> {
        match delivery {
            Delivery::Stdout { format } => Ok(Self::Stdout {
                format: format.map(FormatName::export_format),
            }),
            Delivery::File { path, format } => {
                let format = format
                    .map(FormatName::export_format)
                    .or_else(|| FormatName::from_path(&path))
                    .ok_or_else(|| {
                        Fail::configuration(format!(
                            "cannot infer a format from the extension of {}; pass --format ({})",
                            path.display(),
                            format::all_names()
                        ))
                    })?;
                Ok(Self::File { path, format })
            }
        }
    }

    fn deliver(&self, results: &[StatementResult], output: &mut Output<'_>) -> Result<(), Fail> {
        match self {
            Self::Stdout { format } => output.print_statements(results, *format),
            Self::File { path, format } => write_file(path, *format, results, output),
        }
    }

    /// Prints what ran before a failure. A file is written only for a
    /// successful run.
    fn deliver_partial(
        &self,
        completed: &[StatementResult],
        output: &mut Output<'_>,
    ) -> Result<(), Fail> {
        match self {
            Self::Stdout { format } => output.print_statements(completed, *format),
            Self::File { .. } => Ok(()),
        }
    }
}

fn write_file(
    path: &Path,
    format: ExportFormat,
    results: &[StatementResult],
    output: &mut Output<'_>,
) -> Result<(), Fail> {
    let Some(statement) = results.first() else {
        return Ok(());
    };
    let result = &statement.result;

    if let Some(affected) = affected_only(result) {
        output.notice(&format!("{affected} rows affected"));
        return Ok(());
    }

    let chosen = format::choose(&result.shape, Some(format)).map_err(Fail::configuration)?;
    let mut content = Vec::new();
    export(result, chosen, &mut content).map_err(|error| write_failure(&error))?;
    std::fs::write(path, content).map_err(|error| {
        Fail::configuration(format!("could not write {}: {error}", path.display()))
    })?;

    if !result.additional_results.is_empty() {
        output.notice(&format!(
            "warning: the statement returned {} more result sets; only the first was written",
            result.additional_results.len()
        ));
    }
    Ok(())
}
