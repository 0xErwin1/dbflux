use std::future::Future;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use http::header::{ACCEPT, ACCEPT_ENCODING, PROXY_AUTHORIZATION, USER_AGENT};
use http::{HeaderMap, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client as HyperClient;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use url::Url;

use super::{Client, Error, ErrorKind, Response};
use crate::{EgressHttpError, ProvidedStreamConnector};

/// How many chunks of a body wait between the connection and the reader. A
/// reader that stops reading stops the connection from being read.
const BODY_CHUNKS_IN_FLIGHT: usize = 8;

static RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();

/// The runtime every client of the process runs its connections on, started
/// on first use.
pub(crate) fn runtime() -> Result<&'static Runtime, Error> {
    RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("dbflux-egress-http")
                .enable_all()
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|reason| {
            Error::new(
                ErrorKind::Builder,
                format!("could not start the HTTP runtime: {reason}"),
            )
        })
}

type Hyper = HyperClient<ProvidedStreamConnector, Full<Bytes>>;

pub(crate) fn execute(
    client: &Client,
    method: Method,
    url: Url,
    mut headers: HeaderMap,
    body: Bytes,
    timeout: Option<Duration>,
) -> Result<Response, Error> {
    if !url.username().is_empty() || url.password().is_some() {
        return Err(Error::new(
            ErrorKind::Builder,
            "credentials in the URL are not sent: pass them with basic_auth or bearer_auth",
        ));
    }
    let uri: http::Uri = url.as_str().parse().map_err(|error| {
        Error::with_source(
            ErrorKind::Builder,
            "the URL is not a valid request target",
            error,
        )
    })?;
    let inner = &client.inner;
    if let Some(agent) = &inner.user_agent
        && !headers.contains_key(USER_AGENT)
    {
        headers.insert(USER_AGENT, agent.clone());
    }
    if !headers.contains_key(ACCEPT) {
        headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
    }
    if inner.gzip && !headers.contains_key(ACCEPT_ENCODING) {
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
    }
    if url.scheme() == "http"
        && let (Some(environment), Some(host)) = (&inner.environment, url.host_str())
        && let Some(authorization) = environment.forward_authorization(host)
    {
        headers.insert(PROXY_AUTHORIZATION, authorization);
    }
    let mut request = Request::new(Full::new(body));
    *request.method_mut() = method;
    *request.uri_mut() = uri;
    *request.headers_mut() = headers;

    let deadline = timeout
        .or(inner.timeout)
        .map(|limit| Instant::now() + limit);
    // The query can carry a statement, so it never reaches an error text.
    let mut shown = url;
    shown.set_query(None);
    shown.set_fragment(None);

    let (head_sender, head_receiver) = oneshot::channel();
    runtime()?.spawn(drive(
        inner.http.clone(),
        request,
        deadline,
        shown,
        inner.gzip,
        head_sender,
    ));
    head_receiver.blocking_recv().map_err(|_| {
        Error::new(
            ErrorKind::Request,
            "the request task ended without an answer",
        )
    })?
}

async fn within<F: Future>(deadline: Option<Instant>, future: F) -> Result<F::Output, ()> {
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| ()),
        None => Ok(future.await),
    }
}

async fn drive(
    client: Hyper,
    request: Request<Full<Bytes>>,
    deadline: Option<Instant>,
    url: Url,
    decode_gzip: bool,
    head: oneshot::Sender<Result<Response, Error>>,
) {
    let response = match within(deadline, client.request(request)).await {
        Err(()) => return answer(head, Err(timeout_error(&url))),
        Ok(Err(error)) => return answer(head, Err(request_error(&url, error))),
        Ok(Ok(response)) => response,
    };
    let (parts, mut body) = response.into_parts();
    let (chunks, receiver) = mpsc::channel(BODY_CHUNKS_IN_FLIGHT);
    let response = Response::new(
        parts.status,
        parts.headers,
        url.clone(),
        receiver,
        decode_gzip,
    );
    if head.send(Ok(response)).is_err() {
        return;
    }
    loop {
        let frame = tokio::select! {
            // The reader dropped the response: stop reading, which closes the
            // connection with the body unfinished.
            () = chunks.closed() => return,
            frame = within(deadline, body.frame()) => frame,
        };
        let failure = match frame {
            Err(()) => timeout_error(&url),
            Ok(None) => return,
            Ok(Some(Err(error))) => {
                Error::with_source(ErrorKind::Body, "failed to read the response body", error)
            }
            Ok(Some(Ok(frame))) => {
                if let Ok(data) = frame.into_data()
                    && chunks.send(Ok(data)).await.is_err()
                {
                    return;
                }
                continue;
            }
        };
        if chunks.send(Err(failure)).await.is_err() {
            log::debug!("the response was dropped before its body failed");
        }
        return;
    }
}

fn answer(head: oneshot::Sender<Result<Response, Error>>, outcome: Result<Response, Error>) {
    if head.send(outcome).is_err() {
        log::debug!("the request was dropped before it was answered");
    }
}

fn timeout_error(url: &Url) -> Error {
    Error::timed_out(format!("operation timed out for url ({url})"))
}

fn request_error(url: &Url, error: hyper_util::client::legacy::Error) -> Error {
    if caused_by_connect_timeout(&error) {
        return timeout_error(url);
    }
    let kind = if error.is_connect() {
        ErrorKind::Connect
    } else {
        ErrorKind::Request
    };
    Error::with_source(
        kind,
        format!("error sending request for url ({url})"),
        error,
    )
}

fn caused_by_connect_timeout(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut source = Some(error);
    while let Some(error) = source {
        if matches!(
            error.downcast_ref::<EgressHttpError>(),
            Some(EgressHttpError::TimedOut)
        ) {
            return true;
        }
        source = error.source();
    }
    false
}
