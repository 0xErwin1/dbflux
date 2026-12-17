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
pub mod protocol;
pub mod types;

pub use connection::TrinoConnection;
pub use dialect::TrinoDialect;
pub use driver::{METADATA, TRINO_FORM, TrinoDriver};
pub use error_formatter::TrinoErrorFormatter;
pub use types::{TrinoType, parse_trino_type, trino_type_to_column_kind};
