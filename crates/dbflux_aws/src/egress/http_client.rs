//! The AWS SDK's HTTP client, on the verified-TLS connector.
//!
//! The SDK's own client opens its sockets itself, honors proxy environment
//! variables and accepts `http://` endpoints. In daemon mode every connection
//! must instead go through the hop the profile names (or directly), over TLS
//! verified against the real host, so the SDK is handed this client.

use std::collections::HashMap;
use std::error::Error as StdError;
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::connection::{CaptureSmithyConnection, ConnectionMetadata};
use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::result::ConnectorError;
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_types::body::SdkBody;
use dbflux_egress_http::{EgressHttpError, ProvidedStreamConnector};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::capture_connection;
use hyper_util::rt::{TokioExecutor, TokioTimer};

type HyperClient = Client<ProvidedStreamConnector, SdkBody>;

/// The connect and read timeouts a connector was built for.
type TimeoutKey = (Option<Duration>, Option<Duration>);

/// An [`HttpClient`] whose connections all come from a
/// [`ProvidedStreamConnector`].
pub struct EgressHttpClient {
    connector: ProvidedStreamConnector,
    /// One connector per timeout setting, so the connection pool survives
    /// across the requests of a client.
    connectors: Mutex<HashMap<TimeoutKey, SharedHttpConnector>>,
}

impl EgressHttpClient {
    pub fn new(connector: ProvidedStreamConnector) -> Self {
        Self {
            connector,
            connectors: Mutex::default(),
        }
    }
}

impl fmt::Debug for EgressHttpClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EgressHttpClient")
    }
}

impl HttpClient for EgressHttpClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        _components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        let key = (settings.connect_timeout(), settings.read_timeout());
        let mut connectors = self
            .connectors
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        connectors
            .entry(key)
            .or_insert_with(|| {
                let mut connector = self.connector.clone();
                if let Some(timeout) = key.0 {
                    connector = connector.with_connect_timeout(timeout);
                }
                let client = Client::builder(TokioExecutor::new())
                    .pool_timer(TokioTimer::new())
                    .build(connector);
                SharedHttpConnector::new(EgressHttpConnector {
                    client,
                    read_timeout: key.1,
                })
            })
            .clone()
    }
}

struct EgressHttpConnector {
    client: HyperClient,
    read_timeout: Option<Duration>,
}

impl fmt::Debug for EgressHttpConnector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("EgressHttpConnector")
    }
}

impl HttpConnector for EgressHttpConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let mut request = match request.try_into_http1x() {
            Ok(request) => request,
            Err(error) => {
                return HttpConnectorFuture::ready(Err(ConnectorError::user(error.into())));
            }
        };

        let captured = capture_connection(&mut request);
        if let Some(smithy) = request.extensions().get::<CaptureSmithyConnection>() {
            smithy.set_connection_retriever(move || {
                let proxied = captured.connection_metadata().as_ref()?.is_proxied();
                let poisonable = captured.clone();
                Some(
                    ConnectionMetadata::builder()
                        .proxied(proxied)
                        .poison_fn(move || {
                            if let Some(connected) = poisonable.connection_metadata().as_ref() {
                                connected.poison();
                            }
                        })
                        .build(),
                )
            });
        }

        let client = self.client.clone();
        let read_timeout = self.read_timeout;
        HttpConnectorFuture::new(async move {
            let pending = client.request(request);
            let response = match read_timeout {
                Some(limit) => tokio::time::timeout(limit, pending)
                    .await
                    .map_err(|_| ConnectorError::timeout("the read timed out".into()))?,
                None => pending.await,
            }
            .map_err(classify)?;
            HttpResponse::try_from(response.map(SdkBody::from_body_1_x))
                .map_err(|error| ConnectorError::other(error.into(), None))
        })
    }
}

/// Maps a client error to the retry class the SDK acts on: a request the
/// connector refuses by policy or a certificate that does not verify is never
/// retried; a hop that fails to open a stream is transient.
fn classify(error: hyper_util::client::legacy::Error) -> ConnectorError {
    let refusal = find_refusal(&error);
    let boxed: BoxError = Box::new(error);
    match refusal {
        Some(Refusal::Policy) => ConnectorError::user(boxed),
        Some(Refusal::Timeout) => ConnectorError::timeout(boxed),
        Some(Refusal::Transient) => ConnectorError::io(boxed),
        Some(Refusal::Verification) | None => ConnectorError::other(boxed, None),
    }
}

enum Refusal {
    Policy,
    Verification,
    Timeout,
    Transient,
}

fn find_refusal(error: &(dyn StdError + 'static)) -> Option<Refusal> {
    let mut current: Option<&(dyn StdError + 'static)> = Some(error);
    while let Some(candidate) = current {
        if let Some(error) = candidate.downcast_ref::<EgressHttpError>() {
            return Some(match error {
                EgressHttpError::PlainHttpRefused { .. }
                | EgressHttpError::MissingHost
                | EgressHttpError::InvalidServerName(_)
                | EgressHttpError::InvalidAuthority(_) => Refusal::Policy,
                EgressHttpError::Handshake(_) => Refusal::Verification,
                EgressHttpError::TimedOut => Refusal::Timeout,
                EgressHttpError::Dial(_) | EgressHttpError::Io(_) => Refusal::Transient,
            });
        }
        current = candidate.source();
    }
    None
}
