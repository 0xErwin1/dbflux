//! The hop of a configuration that names a URL or a service rather than one
//! database host (the HTTP and AWS drivers). Which hosts the driver dials is
//! known only when it asks, and there can be several, so `no_proxy` and the
//! audit row apply to each host as it is dialled.

#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use dbflux_core::observability::EventSink;
use dbflux_core::{
    ConnectionProfile, DbError, ProvidedStream, StreamDialer, TransportRoute, host_matches_no_proxy,
};
use dbflux_egress_http::client::Url;
use dbflux_egress_http::is_metadata_endpoint;

use super::super::carried::DirectDialer;
use super::write_hop_row;

/// A proxy hop that decides for every host it is asked for. A host on
/// `no_proxy` is dialled direct; every other one goes through the proxy.
pub(super) struct PerRequestHop {
    pub(super) proxy: Arc<dyn StreamDialer>,
    pub(super) no_proxy: Option<String>,
    pub(super) requester: String,
    pub(super) profile: ConnectionProfile,
    pub(super) sink: Arc<dyn EventSink>,
    /// The hosts whose row is written. Held while a row is written, so no
    /// second stream to a host is dialled before its row exists.
    pub(super) recorded: Mutex<HashSet<(String, u16)>>,
}

impl PerRequestHop {
    #[expect(
        clippy::result_large_err,
        reason = "`DbError` is the error `StreamDialer::dial` returns"
    )]
    fn record(&self, host: &str, port: u16, direct: bool) -> Result<(), DbError> {
        let mut recorded = self
            .recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let target = (host.to_string(), port);
        if recorded.contains(&target) {
            return Ok(());
        }
        let (via, note) = if direct {
            ("no proxy".to_string(), "matched the proxy's no_proxy list")
        } else {
            (self.proxy.route().via, "")
        };
        write_hop_row(
            self.sink.as_ref(),
            &self.requester,
            &self.profile,
            host,
            &via,
            note,
        )
        .map_err(DbError::connection_failed)?;
        recorded.insert(target);
        Ok(())
    }
}

impl StreamDialer for PerRequestHop {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        let direct = self
            .no_proxy
            .as_deref()
            .is_some_and(|patterns| host_matches_no_proxy(host, patterns));
        // Asked through the proxy, a metadata address would be the proxy
        // host's own, with its credentials.
        if !direct && is_metadata_host(host) {
            return Err(DbError::connection_failed(format!(
                "'{host}' is a link-local or instance-metadata address, which the daemon does \
                 not reach through a proxy"
            )));
        }
        self.record(host, port, direct)?;
        if direct {
            DirectDialer.dial(host, port)
        } else {
            self.proxy.dial(host, port)
        }
    }

    fn route(&self) -> TransportRoute {
        self.proxy.route()
    }
}

fn is_metadata_host(host: &str) -> bool {
    let authority = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    Url::parse(&format!("http://{authority}/")).is_ok_and(|url| is_metadata_endpoint(&url))
}
