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
pub mod instance_catalog;
pub mod language_service;
mod plan;
#[cfg(test)]
mod test_peer;

pub use driver::{MARIADB_METADATA, MYSQL_FORM, MYSQL_METADATA, MysqlDriver};
pub use language_service::MySqlLanguageService;
