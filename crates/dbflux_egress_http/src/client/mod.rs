//! A small blocking HTTP client over [`ProvidedStreamConnector`].
//!
//! The HTTP drivers (Trino, Presto, InfluxDB, ClickHouse) call this from their
//! blocking code on every path, desktop and daemon, so there is one place that
//! decides how bytes leave the process:
//!
//! - **Strict** (the default, and what a daemon uses): `https://` only, TLS
//!   verified against the real host, over a [`Route`] — direct, or a hop's
//!   stream. No environment proxy, no plain `http://`, no way to skip the
//!   certificate check.
//! - **Desktop**: [`ClientBuilder::allow_plain_http`] lets a request go to an
//!   `http://` endpoint, and [`ClientBuilder::environment_proxy`] keeps the
//!   `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` variables working,
//!   with the macOS and Windows system proxy settings behind them.
//!
//! What it implements is what the drivers used from `reqwest`: a request with
//! a method, URL, query pairs, headers, basic and bearer auth, a bytes, text or
//! JSON body and a timeout; keep-alive and a connection pool; transparent gzip;
//! a response read as a stream (`Read`), as bytes or as text; no redirects (a
//! 3xx is returned as the response); and a total timeout that covers the body.

mod error;
mod exec;
mod request;
mod response;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::{TokioExecutor, TokioTimer};

use crate::{EnvironmentProxy, ProvidedStreamConnector, Route, TlsSettings};

pub use error::{Error, ErrorKind};
pub use http::header;
pub use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
pub use request::{IntoUrl, RequestBuilder};
pub use response::Response;
pub use url::Url;

const IDLE_CONNECTION_TTL: Duration = Duration::from_secs(90);

pub(crate) struct Inner {
    pub(crate) http: HyperClient<ProvidedStreamConnector, Full<Bytes>>,
    pub(crate) environment: Option<Arc<EnvironmentProxy>>,
    pub(crate) user_agent: Option<HeaderValue>,
    pub(crate) gzip: bool,
    pub(crate) timeout: Option<Duration>,
}

/// A blocking HTTP client. Cloning shares the connection pool.
#[derive(Clone)]
pub struct Client {
    pub(crate) inner: Arc<Inner>,
}

impl Client {
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    pub fn request(&self, method: Method, url: impl IntoUrl) -> RequestBuilder {
        RequestBuilder::new(self.clone(), method, url)
    }

    pub fn get(&self, url: impl IntoUrl) -> RequestBuilder {
        self.request(Method::GET, url)
    }

    pub fn post(&self, url: impl IntoUrl) -> RequestBuilder {
        self.request(Method::POST, url)
    }

    pub fn put(&self, url: impl IntoUrl) -> RequestBuilder {
        self.request(Method::PUT, url)
    }

    pub fn delete(&self, url: impl IntoUrl) -> RequestBuilder {
        self.request(Method::DELETE, url)
    }
}

impl std::fmt::Debug for Client {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Client")
    }
}

/// Builds a [`Client`]. The default is the strict one.
pub struct ClientBuilder {
    route: Route,
    tls: TlsSettings,
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    gzip: bool,
    user_agent: Option<String>,
    plain_http: bool,
    environment: Option<EnvironmentProxy>,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientBuilder {
    pub fn new() -> Self {
        Self {
            route: Route::Direct,
            tls: TlsSettings::new(),
            timeout: None,
            connect_timeout: None,
            gzip: false,
            user_agent: None,
            plain_http: false,
            environment: None,
        }
    }

    /// Where the bytes of a connection come from. A daemon passes the hop's
    /// dialer here.
    pub fn route(mut self, route: Route) -> Self {
        self.route = route;
        self
    }

    /// Trusts extra certificate authorities besides the bundled roots.
    pub fn tls(mut self, tls: TlsSettings) -> Self {
        self.tls = tls;
        self
    }

    /// The default total time of a request, body included.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Bounds the dial plus the TLS handshake of each connection.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Asks for gzip and decodes the response.
    pub fn gzip(mut self, enabled: bool) -> Self {
        self.gzip = enabled;
        self
    }

    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }

    /// The desktop's choice: also talk to an `http://` endpoint, without TLS.
    /// Never set it for a daemon.
    pub fn allow_plain_http(mut self) -> Self {
        self.plain_http = true;
        self
    }

    /// The desktop's choice: route through the proxy the process variables
    /// name, or on macOS and Windows the system settings name where no
    /// variable does. It excludes an explicit [`Route::Through`], because a hop is
    /// never chosen by the environment.
    pub fn environment_proxy(self) -> Self {
        self.environment_proxy_from(EnvironmentProxy::from_process())
    }

    /// Like [`environment_proxy`](Self::environment_proxy) with variables the
    /// caller already read.
    pub fn environment_proxy_from(mut self, environment: EnvironmentProxy) -> Self {
        self.environment = Some(environment);
        self
    }

    pub fn build(self) -> Result<Client, Error> {
        let environment = match self.environment {
            Some(_) if matches!(self.route, Route::Through(_)) => {
                return Err(Error::new(
                    ErrorKind::Builder,
                    "the environment proxy cannot be combined with a provided hop",
                ));
            }
            Some(environment) => (!environment.is_empty()).then(|| Arc::new(environment)),
            None => None,
        };
        let route = match &environment {
            Some(environment) => Route::Environment(Arc::clone(environment)),
            None => self.route,
        };
        let mut connector = ProvidedStreamConnector::new(route, self.tls).map_err(|error| {
            Error::with_source(ErrorKind::Builder, "invalid TLS settings", error)
        })?;
        if let Some(timeout) = self.connect_timeout {
            connector = connector.with_connect_timeout(timeout);
        }
        if self.plain_http {
            connector = connector.allow_plain_http();
        }
        let user_agent = self
            .user_agent
            .map(|value| {
                HeaderValue::from_str(&value).map_err(|error| {
                    Error::with_source(ErrorKind::Builder, "invalid user agent", error)
                })
            })
            .transpose()?;
        // The pool needs the runtime that drives the connections, so a client
        // is built on the shared one.
        let _runtime = exec::runtime()?.enter();
        let http = HyperClient::builder(TokioExecutor::new())
            .pool_idle_timeout(IDLE_CONNECTION_TTL)
            .pool_timer(TokioTimer::new())
            .build(connector);
        Ok(Client {
            inner: Arc::new(Inner {
                http,
                environment,
                user_agent,
                gzip: self.gzip,
                timeout: self.timeout,
            }),
        })
    }
}
