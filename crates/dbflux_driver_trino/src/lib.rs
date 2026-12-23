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

mod browse;
mod connection;
pub mod dialect;
pub mod driver;
pub mod error_formatter;
mod introspection;
pub mod product;
pub mod protocol;
pub mod types;

pub use connection::{CoordinatorConnection, TrinoConnection};
pub use dbflux_egress_http::STRICT_EGRESS_TLS_SETTING;
pub use dialect::TrinoDialect;
pub use driver::{
    ConnectionSettings, METADATA, TRINO_FORM, TrinoDriver, check_strict_endpoint,
    coordinator_metadata,
};
pub use error_formatter::{CoordinatorErrors, TrinoErrorFormatter};
pub use product::{Product, TRINO};
pub use types::{TrinoType, parse_trino_type, trino_type_to_column_kind};
