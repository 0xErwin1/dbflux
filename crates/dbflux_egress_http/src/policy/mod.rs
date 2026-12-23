//! How an HTTP driver reaches its server: the one decision the four HTTP
//! drivers (Trino, Presto, InfluxDB, ClickHouse) share.
//!
//! The desktop connects as the drivers always have: `http://` and `https://`,
//! with the proxy variables of the process. A daemon serves a profile under
//! strict egress (C1'): `https://` only, TLS verified against the real host,
//! and the connection opened by the hop the profile names, or directly, but
//! never through the environment's proxy.

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{DbError, StreamDialer};

use crate::Route;
use crate::client::{Client, ClientBuilder, Url};

#[cfg(test)]
mod tests;

/// The `connection_settings` key that opts a profile into verified-TLS-only
/// egress. The daemon sets it to `"true"` on every profile it serves; the
/// desktop form never offers it. Every driver that takes the gate re-exports
/// this constant as its own `STRICT_EGRESS_TLS_SETTING`.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// An endpoint strict egress refuses because it is not `https://`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrictEndpointRefusal {
    host: String,
    scheme: String,
}

impl std::fmt::Display for StrictEndpointRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "strict egress requires an https:// endpoint with a verified certificate, but '{}' \
             uses {}://",
            self.host, self.scheme
        )
    }
}

impl std::error::Error for StrictEndpointRefusal {}

impl From<StrictEndpointRefusal> for DbError {
    fn from(refusal: StrictEndpointRefusal) -> Self {
        DbError::connection_failed(refusal.to_string())
    }
}

/// Strict or desktop egress, and the hop strict egress goes through.
#[derive(Clone, Default)]
pub struct EgressPolicy {
    strict: bool,
    dialer: Option<Arc<dyn StreamDialer>>,
}

impl std::fmt::Debug for EgressPolicy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EgressPolicy")
            .field("strict", &self.strict)
            .field("hop", &self.dialer.is_some())
            .finish()
    }
}

impl EgressPolicy {
    /// The desktop's policy.
    pub fn desktop() -> Self {
        Self::default()
    }

    /// Strict egress with no hop: the process connects to the server itself.
    pub fn strict() -> Self {
        Self {
            strict: true,
            dialer: None,
        }
    }

    /// The egress through `dialer`'s hop: strict whatever the profile's
    /// settings say, unless the hop is a relaxed daemon's.
    pub fn through(dialer: Arc<dyn StreamDialer>) -> Self {
        Self {
            strict: dialer.requires_verified_tls(),
            dialer: Some(dialer),
        }
    }

    /// Reads the policy from a profile's connection settings. An absent key is
    /// the desktop's policy. A flag that is present must be `true` or `false`
    /// in any case: any other spelling refuses the connection instead of
    /// silently staying non-strict.
    pub fn from_settings(settings: Option<&HashMap<String, String>>) -> Result<Self, DbError> {
        match settings.and_then(|settings| settings.get(STRICT_EGRESS_TLS_SETTING)) {
            None => Ok(Self::desktop()),
            Some(value) if value.eq_ignore_ascii_case("true") => Ok(Self::strict()),
            Some(value) if value.eq_ignore_ascii_case("false") => Ok(Self::desktop()),
            Some(value) => Err(DbError::InvalidProfile(format!(
                "the connection setting '{STRICT_EGRESS_TLS_SETTING}' must be 'true' or \
                 'false' (in any case), but it is '{value}'"
            ))),
        }
    }

    pub fn is_strict(&self) -> bool {
        self.strict
    }

    /// Refuses an endpoint strict egress cannot serve: anything that is not
    /// `https://`. There is no loopback or no-password exception.
    pub fn check_endpoint(&self, endpoint: &Url) -> Result<(), StrictEndpointRefusal> {
        if self.strict && endpoint.scheme() != "https" {
            return Err(StrictEndpointRefusal {
                host: endpoint.host_str().unwrap_or_default().to_string(),
                scheme: endpoint.scheme().to_string(),
            });
        }
        Ok(())
    }

    /// [`Self::check_endpoint`] for a configured URL that is not parsed yet.
    pub fn check_url(&self, url: &str) -> Result<(), DbError> {
        let endpoint = Url::parse(url)
            .map_err(|_| DbError::InvalidProfile(format!("'{url}' is not a valid URL")))?;
        self.check_endpoint(&endpoint).map_err(DbError::from)
    }

    /// A client builder for this policy. The caller adds its timeouts, gzip
    /// and user agent.
    pub fn client_builder(&self) -> ClientBuilder {
        match &self.dialer {
            Some(dialer) => {
                let builder = Client::builder().route(Route::Through(Arc::clone(dialer)));
                if self.strict {
                    builder
                } else {
                    builder.allow_plain_http()
                }
            }
            None if self.strict => Client::builder().route(Route::Direct),
            None => Client::builder().allow_plain_http().environment_proxy(),
        }
    }
}
