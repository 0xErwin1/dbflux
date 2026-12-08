use std::path::PathBuf;

use dbflux_app::headless::ExecuteMode;

use super::args::ConnectionArgs;
use super::format::FormatName;

/// Where the statement text comes from.
#[derive(Debug)]
pub(crate) enum Source {
    Text(String),
    File(PathBuf),
}

/// Where results go.
#[derive(Debug)]
pub(crate) enum Delivery {
    Stdout {
        format: Option<FormatName>,
    },
    File {
        path: PathBuf,
        format: Option<FormatName>,
    },
}

/// One headless invocation, ready to run.
#[derive(Debug)]
pub(crate) struct Job {
    pub(super) connection: ConnectionArgs,
    pub(super) source: Source,
    pub(super) mode: ExecuteMode,
    pub(super) delivery: Delivery,
}
