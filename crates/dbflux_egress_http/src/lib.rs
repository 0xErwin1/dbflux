//! Verified-TLS HTTP egress over streams the caller provides (C6, C1').
//!
//! A daemon never opens a local listener for a proxy or an SSH hop, so an HTTP
//! client cannot be pointed at one. [`ProvidedStreamConnector`] is a hyper
//! connector that asks a [`dbflux_core::StreamDialer`] for a connected stream
//! to the real `host:port`, then runs TLS over it with the real host as the
//! server name. There is no way to switch verification off.

// `DbError` is the error type of `StreamDialer::dial`; its size is the core's.
#![allow(clippy::result_large_err)]

mod connector;
mod error;
mod stream;
mod tls;

#[cfg(any(test, feature = "test-support"))]
pub mod testing;

#[cfg(test)]
mod tests;

pub use connector::{EgressConnection, ProvidedStreamConnector, Route};
pub use error::EgressHttpError;
pub use tls::{TlsSettings, check_authorities, install_process_authorities};
