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

mod diagnostics;
pub mod driver;
mod facets;
pub mod instance_catalog;
mod plan;
mod table_views;
#[cfg(test)]
mod test_peer;
mod tls;
mod vector;

pub use driver::{METADATA, POSTGRES_FORM, PostgresDriver};
