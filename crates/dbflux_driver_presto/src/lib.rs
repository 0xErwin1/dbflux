#![allow(clippy::result_large_err)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing
    )
)]

//! Presto driver. The statement protocol, connection, introspection, type
//! mapping, dialect and browsing are the Trino driver's: Presto answers the
//! same client protocol under `X-Presto-` headers. This crate declares what
//! is Presto's own (its identity, and the two places where the server differs)
//! and builds on `dbflux_driver_trino` for the rest.

pub mod driver;
pub mod error_formatter;

pub use dbflux_driver_trino::STRICT_EGRESS_TLS_SETTING;
pub use driver::{METADATA, PRESTO, PRESTO_FORM, PrestoDriver};
pub use error_formatter::PrestoErrorFormatter;
