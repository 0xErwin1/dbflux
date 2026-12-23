//! Verified-TLS HTTP egress over streams the caller provides (C6, C1').
//!
//! A daemon never opens a local listener for a proxy or an SSH hop, so an HTTP
//! client cannot be pointed at one. [`ProvidedStreamConnector`] is a hyper
//! connector that asks a [`dbflux_core::StreamDialer`] for a connected stream
//! to the real `host:port`, then runs TLS over it with the real host as the
//! server name. There is no way to switch verification off.
//!
//! [`client`] is the blocking HTTP client the HTTP drivers (Trino, Presto,
//! InfluxDB, ClickHouse) share on every path: built on this connector, it runs
//! verified TLS over a hop in a daemon and, on the desktop only, may also talk
//! plain `http://` and honour the proxy variables and system proxy settings of the process.

// `DbError` is the error type of `StreamDialer::dial`; its size is the core's.
#![allow(clippy::result_large_err)]

pub mod client;
mod connector;
mod environment;
mod error;
pub mod policy;
mod stream;
mod tls;

#[cfg(any(test, feature = "test-support"))]
pub mod testing;

#[cfg(test)]
mod tests;

pub use connector::{EgressConnection, ProvidedStreamConnector, Route};
pub use environment::EnvironmentProxy;
pub use error::EgressHttpError;
pub use policy::{
    EgressPolicy, STRICT_EGRESS_TLS_SETTING, StrictEndpointRefusal, is_metadata_endpoint,
    refuse_metadata_endpoints,
};
pub use tls::{TlsSettings, check_authorities, install_process_authorities};
