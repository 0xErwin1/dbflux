//! Client for the Trino-family REST statement protocol.
//!
//! The module is product-neutral: everything that differs between Trino and
//! its relatives (the header prefix, the `X-*-Source` value) lives in
//! [`ProtocolFlavor`], so another driver on the same wire format can reuse it.
//! It never sends the `Query-Data-Encoding` header, so servers always answer
//! with the direct (inline JSON) protocol.

mod client;
mod retry;
mod session;
#[cfg(test)]
pub(crate) mod tests;
mod wire;

use thiserror::Error;

pub use client::{
    CancelHandle, ProtocolClient, ProtocolSettings, ResultColumn, StatementOptions,
    StatementResult, validate_endpoint,
};
pub use session::SessionState;

/// What differs between products that speak the statement protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolFlavor {
    /// Prefix of every protocol header, for example `X-Trino-`.
    pub header_prefix: &'static str,
    /// Value of the `Source` header, shown by the server next to the query.
    pub source: &'static str,
    /// Value of the `Client-Capabilities` header, for a server that reports
    /// `time` and `timestamp` values without their precision unless the
    /// client declares it understands them. `None` sends no header.
    pub client_capabilities: Option<&'static str>,
}

impl ProtocolFlavor {
    pub const TRINO: Self = Self {
        header_prefix: "X-Trino-",
        source: "dbflux",
        client_capabilities: Some("PARAMETRIC_DATETIME"),
    };

    /// Presto 0.300 answers the same statement protocol under `X-Presto-`
    /// headers. It has no parametric date and time types, so it needs no
    /// capability declaration.
    pub const PRESTO: Self = Self {
        header_prefix: "X-Presto-",
        source: "dbflux",
        client_capabilities: None,
    };

    pub(crate) fn header_name(&self, suffix: &str) -> String {
        format!("{}{suffix}", self.header_prefix)
    }
}

/// A query the server accepted and then failed, as reported in the `error`
/// object of a `QueryResults` page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryFailure {
    pub message: String,
    pub error_code: Option<i64>,
    pub error_name: Option<String>,
    pub error_type: Option<String>,
    pub line: Option<u32>,
    pub column: Option<u32>,
}

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("invalid endpoint: {0}")]
    InvalidEndpoint(String),
    #[error("HTTP request failed: {0}")]
    Transport(String),
    #[error("server returned HTTP {status}: {body}")]
    Http { status: u16, body: String },
    #[error("{}", .0.message)]
    Query(QueryFailure),
    #[error("query cancelled")]
    Cancelled,
    #[error("failed to read the response: {0}")]
    Body(String),
    #[error("response exceeds the {limit} byte safety limit")]
    ResponseTooLarge { limit: u64 },
    #[error("unexpected response from the server: {0}")]
    Protocol(String),
}
