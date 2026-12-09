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

mod aws_iam;
pub mod document_codec;
mod document_ops;
pub mod driver;
pub mod instance_catalog;
pub mod language_service;
pub mod query_generator;
pub mod query_parser;
mod script_host;

pub use document_codec::MongoDocumentCodec;
pub use driver::{MONGODB_FORM, MONGODB_METADATA, MongoDriver};
pub use language_service::MongoLanguageService;
pub use query_generator::MongoShellGenerator;
pub use query_parser::{MongoParseError, validate_query, validate_query_positional};
