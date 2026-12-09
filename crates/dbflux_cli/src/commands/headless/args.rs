use std::path::PathBuf;

use clap::Args;
use dbflux_app::headless::ExecuteMode;

use super::format::FormatName;
use super::job::{Delivery, Job, Source};

pub(in crate::commands) const QUERY_HELP: &str = "\
Prints the result to stdout. Without --format the result is printed as csv
when its shape allows it (the text format is not valid for tables), otherwise
in the first format its shape allows. A statement that returns no rows prints
\"<n> rows affected\" to stderr.

Example:
  dbflux query --profile local --execute 'SELECT id, name FROM users' --format json

Exit codes:
  0  success
  1  the connection or the statement failed
  2  configuration or usage error (unknown profile, unreadable file, bad
     format, missing password variable, a prompt a non-interactive run cannot answer)
  3  refused by policy (read-only profile, approval required, or a dangerous
     statement without --confirm-dangerous)

Nothing is ever prompted for and stdin is not read. Errors go to stderr as one
line, \"error: <message>\", with every secret the connection used (password,
SSH and proxy secrets, resolved values) and URI credentials removed. Other
stderr lines (\"<n> rows affected\", warnings) have no prefix. Result values
are printed as the database returned them.";

pub(in crate::commands) const RUN_HELP: &str = "\
The file is split into statements with the profile's query language and they
run in order; the first failure stops the run. Every statement is checked
against policy before any runs. Each result is printed to stdout in order,
separated by a blank line.

Example:
  dbflux run --profile local migrations/001_init.sql --confirm-dangerous

Exit codes:
  0  success
  1  the connection or a statement failed
  2  configuration or usage error (unknown profile, unreadable file, bad
     format, missing password variable, a prompt a non-interactive run cannot answer)
  3  refused by policy (read-only profile, approval required, or a dangerous
     statement without --confirm-dangerous)

Nothing is ever prompted for and stdin is not read. Errors go to stderr as one
line, \"error: <message>\", with every secret the connection used (password,
SSH and proxy secrets, resolved values) and URI credentials removed. Other
stderr lines (\"<n> rows affected\", warnings) have no prefix. Result values
are printed as the database returned them.";

pub(in crate::commands) const EXPORT_HELP: &str = "\
Runs one statement and writes its result to --output. Without --format the
format comes from the file extension (csv, json, md, txt, bin, hex, b64); an
unknown extension needs --format. The format must be one the result's shape
allows. A statement that returns no rows writes no file and prints
\"<n> rows affected\" to stderr.

Example:
  dbflux export --profile local --execute 'SELECT * FROM users' --output users.csv

Exit codes:
  0  success
  1  the connection or the statement failed
  2  configuration or usage error (unknown profile, unreadable file, bad
     format, missing password variable, a prompt a non-interactive run cannot answer)
  3  refused by policy (read-only profile, approval required, or a dangerous
     statement without --confirm-dangerous)

Nothing is ever prompted for and stdin is not read. Errors go to stderr as one
line, \"error: <message>\", with every secret the connection used (password,
SSH and proxy secrets, resolved values) and URI credentials removed. Other
stderr lines (\"<n> rows affected\", warnings) have no prefix. Result values
are printed as the database returned them.";

/// Options every headless command shares.
#[derive(Debug, Args)]
pub struct ConnectionArgs {
    /// Saved connection profile to run against, by name or id.
    #[arg(long, value_name = "NAME_OR_ID")]
    pub profile: String,

    /// Name of an environment variable holding the connection password, for
    /// profiles that do not save one. Never pass a password as an argument.
    #[arg(long, value_name = "VAR")]
    pub password_env: Option<String>,

    /// Run a statement the desktop app would ask to confirm (such as DELETE
    /// without WHERE). The confirmation is recorded in the audit log.
    #[arg(long)]
    pub confirm_dangerous: bool,
}

/// Where the statement comes from: exactly one of `--execute` and `--file`.
#[derive(Debug, Args)]
#[group(required = true, multiple = false)]
pub struct StatementSource {
    /// The statement to run.
    #[arg(long, value_name = "TEXT")]
    pub execute: Option<String>,

    /// File holding the statement to run.
    #[arg(long, value_name = "PATH")]
    pub file: Option<PathBuf>,
}

impl StatementSource {
    fn into_source(self) -> Source {
        match (self.execute, self.file) {
            (Some(text), _) => Source::Text(text),
            (None, Some(path)) => Source::File(path),
            (None, None) => Source::Text(String::new()),
        }
    }
}

/// Options for `dbflux query`.
#[derive(Debug, Args)]
pub struct QueryArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,

    #[command(flatten)]
    pub source: StatementSource,

    /// Output format for stdout. Default: csv when the result is a table.
    #[arg(long, value_enum)]
    pub format: Option<FormatName>,
}

impl QueryArgs {
    pub(crate) fn into_job(self) -> Job {
        Job {
            connection: self.connection,
            source: self.source.into_source(),
            mode: ExecuteMode::Statement,
            delivery: Delivery::Stdout {
                format: self.format,
            },
        }
    }
}

/// Options for `dbflux run`.
#[derive(Debug, Args)]
pub struct RunArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,

    /// Script file to run.
    #[arg(value_name = "FILE")]
    pub file: PathBuf,

    /// Output format for each statement's result. Default: csv when the
    /// result is a table.
    #[arg(long, value_enum)]
    pub format: Option<FormatName>,
}

impl RunArgs {
    pub(crate) fn into_job(self) -> Job {
        Job {
            connection: self.connection,
            source: Source::File(self.file),
            mode: ExecuteMode::Script,
            delivery: Delivery::Stdout {
                format: self.format,
            },
        }
    }
}

/// Options for `dbflux export`.
#[derive(Debug, Args)]
pub struct ExportArgs {
    #[command(flatten)]
    pub connection: ConnectionArgs,

    #[command(flatten)]
    pub source: StatementSource,

    /// File to write the result to.
    #[arg(long, value_name = "PATH")]
    pub output: PathBuf,

    /// Output format. Default: inferred from the extension of --output.
    #[arg(long, value_enum)]
    pub format: Option<FormatName>,
}

impl ExportArgs {
    pub(crate) fn into_job(self) -> Job {
        Job {
            connection: self.connection,
            source: self.source.into_source(),
            mode: ExecuteMode::Statement,
            delivery: Delivery::File {
                path: self.output,
                format: self.format,
            },
        }
    }
}
