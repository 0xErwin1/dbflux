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

pub mod command_generator;
pub mod driver;
mod egress;
pub mod instance_catalog;
pub mod language_service;
pub(crate) mod link;
pub mod rdb;
pub(crate) mod read_only;
#[cfg(test)]
mod test_support;
pub(crate) mod transport;

pub use command_generator::RedisCommandGenerator;
pub use driver::{REDIS_FORM, REDIS_METADATA, RedisDriver};
pub use language_service::RedisLanguageService;
pub use rdb::RdbAnalyzer;
