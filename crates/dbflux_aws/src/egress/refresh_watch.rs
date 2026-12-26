//! Watches the SSO token refresh of one credential resolution.
//!
//! The SDK discards a failed refresh and sends the old token, so the portal's
//! rejection of it says nothing about whether the session could be renewed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use aws_smithy_runtime_api::client::http::{
    HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpClient,
    SharedHttpConnector,
};
use aws_smithy_runtime_api::client::orchestrator::{HttpRequest, HttpResponse};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;

/// The `CreateToken` errors after which the same refresh can never succeed.
const REFUSED_FOR_GOOD: [&str; 5] = [
    "AccessDeniedException",
    "ExpiredTokenException",
    "InvalidClientException",
    "InvalidGrantException",
    "UnauthorizedClientException",
];

/// Whether a refresh was attempted and left unanswered: no response, or one
/// that may differ on the next try. Keeps nothing else about the exchange.
#[derive(Debug, Clone, Default)]
pub(crate) struct RefreshWatch(Arc<AtomicBool>);

impl RefreshWatch {
    pub(crate) fn unanswered(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    pub(super) fn around(&self, client: SharedHttpClient) -> SharedHttpClient {
        SharedHttpClient::new(WatchedClient {
            client,
            watch: self.clone(),
        })
    }
}

#[derive(Debug)]
struct WatchedClient {
    client: SharedHttpClient,
    watch: RefreshWatch,
}

impl HttpClient for WatchedClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        components: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(WatchedConnector {
            connector: self.client.http_connector(settings, components),
            watch: self.watch.clone(),
        })
    }
}

#[derive(Debug)]
struct WatchedConnector {
    connector: SharedHttpConnector,
    watch: RefreshWatch,
}

impl HttpConnector for WatchedConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let refresh =
            request.uri().starts_with("https://oidc") && request.uri().ends_with("/token");
        let pending = self.connector.call(request);
        if !refresh {
            return pending;
        }

        // Set before waiting: the SDK drops the future when it times out.
        let watch = self.watch.clone();
        watch.0.store(true, Ordering::SeqCst);

        HttpConnectorFuture::new(async move {
            let result = pending.await;
            if result.as_ref().is_ok_and(is_final) {
                watch.0.store(false, Ordering::SeqCst);
            }
            result
        })
    }
}

fn is_final(response: &HttpResponse) -> bool {
    if response.status().is_success() {
        return true;
    }

    response
        .headers()
        .get("x-amzn-errortype")
        .and_then(|value| value.split(':').next())
        .and_then(|value| value.rsplit('#').next())
        .is_some_and(|error_type| REFUSED_FOR_GOOD.contains(&error_type))
}
