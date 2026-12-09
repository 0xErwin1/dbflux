//! `dbflux query`, `dbflux run` and `dbflux export`: run statements against a
//! saved profile without a window, through `dbflux_app::headless`.

mod args;
mod format;
pub(super) mod job;
mod redact;
pub(super) mod run;

#[cfg(test)]
mod tests;

pub use args::{ConnectionArgs, ExportArgs, QueryArgs, RunArgs, StatementSource};
pub(super) use args::{EXPORT_HELP, QUERY_HELP, RUN_HELP};
pub use format::FormatName;
pub(crate) use run::run_job_on_process;
