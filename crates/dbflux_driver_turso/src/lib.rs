//! Remote TursoDB / libSQL driver.
//!
//! Speaks the Hrana-over-HTTP protocol through [`hrana`], a client built on the
//! blocking HTTP facade the HTTP drivers share (`dbflux_egress_http::client`).
//! The desktop reaches `libsql://`, `turso://`, `https://` and `http://`
//! endpoints; a daemon reaches `https://` ones only, over the hop the profile
//! names, with the certificate verified against the real host.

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

mod connection;
mod dialect;
mod driver;
pub mod hrana;
mod plan;
mod session;

pub use connection::{TursoConnection, TursoErrorFormatter};
pub use dbflux_egress_http::STRICT_EGRESS_TLS_SETTING;
pub use dialect::{TursoCodeGenerator, TursoDialect};
pub use driver::{METADATA, TURSO_FORM, TursoDriver};

#[cfg(test)]
mod tests;
