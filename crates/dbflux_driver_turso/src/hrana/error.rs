use super::wire::ProtoError;

/// A failure of a Hrana request.
///
/// The server's SQL errors arrive with a SQLite result code and are sorted by
/// its prefix (`SQLITE_CONSTRAINT_UNIQUE` is a [`Constraint`](Self::Constraint)),
/// because the driver reacts to the kind and not to the message text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Busy(String),
    #[error("{0}")]
    BusySnapshot(String),
    #[error("{0}")]
    Interrupt(String),
    /// A SQL error the server reported without a code the driver sorts.
    #[error("{0}")]
    Sql(String),
    #[error("{0}")]
    Misuse(String),
    #[error("{0}")]
    Constraint(String),
    #[error("{0}")]
    Readonly(String),
    #[error("{0}")]
    DatabaseFull(String),
    #[error("{0}")]
    NotAdb(String),
    #[error("{0}")]
    Corrupt(String),
    /// The request did not complete: no connection, a certificate that does
    /// not verify, a body that is not a Hrana answer, or an endpoint the
    /// egress policy refuses.
    #[error("{0}")]
    Http(String),
    /// The server answered with a status other than 2xx; every such answer
    /// ends the stream. `message` is the `error` or `message` of a JSON body
    /// and is empty when there is none.
    #[error("{}", status_text(*status, message))]
    Status { status: u16, message: String },
    /// A statement of a batch failed. `index` is its zero-based position; the
    /// statements before it completed and the ones after it did not run.
    #[error("batch statement {index} failed: {error}")]
    BatchStatementFailed { index: usize, error: Box<Error> },
}

fn status_text(status: u16, message: &str) -> String {
    let status = http_status_text(status);
    if message.is_empty() {
        format!("HTTP status {status}")
    } else {
        format!("HTTP status {status}: {message}")
    }
}

fn http_status_text(status: u16) -> String {
    match dbflux_egress_http::client::StatusCode::from_u16(status) {
        Ok(code) => code.to_string(),
        Err(_) => status.to_string(),
    }
}

impl From<ProtoError> for Error {
    fn from(error: ProtoError) -> Self {
        let code = error.code.as_deref().unwrap_or("");
        let message = error.message;
        if code.starts_with("SQLITE_CONSTRAINT") {
            Self::Constraint(message)
        } else if code.starts_with("SQLITE_BUSY_SNAPSHOT") {
            Self::BusySnapshot(message)
        } else if code.starts_with("SQLITE_BUSY") {
            Self::Busy(message)
        } else if code.starts_with("SQLITE_INTERRUPT") {
            Self::Interrupt(message)
        } else if code.starts_with("SQLITE_MISUSE") {
            Self::Misuse(message)
        } else if code.starts_with("SQLITE_READONLY") {
            Self::Readonly(message)
        } else if code.starts_with("SQLITE_FULL") {
            Self::DatabaseFull(message)
        } else if code.starts_with("SQLITE_NOTADB") {
            Self::NotAdb(message)
        } else if code.starts_with("SQLITE_CORRUPT") {
            Self::Corrupt(message)
        } else {
            Self::Sql(message)
        }
    }
}
