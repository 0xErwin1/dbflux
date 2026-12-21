//! InfluxDB driver for DBFlux.

#![allow(clippy::result_large_err)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
    )
)]

mod classify;
pub mod connection;
pub mod driver;
pub mod error_formatter;
pub mod http;
pub mod injection;
pub mod instance_catalog;
pub mod language_service;
pub mod metadata;
pub mod parser;
pub mod query_generator;

pub use dbflux_egress_http::STRICT_EGRESS_TLS_SETTING;
pub use driver::{INFLUXDB_FORM, INFLUXDB_METADATA, InfluxDriver};
