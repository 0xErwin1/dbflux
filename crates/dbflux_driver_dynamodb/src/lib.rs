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

pub mod driver;
pub mod query_generator;
pub mod query_parser;

/// The connection setting that turns on strict egress; the daemon sets it.
pub use dbflux_aws::egress::STRICT_EGRESS_TLS_SETTING;
pub use driver::{DYNAMODB_FORM, DYNAMODB_METADATA, DynamoDriver};
