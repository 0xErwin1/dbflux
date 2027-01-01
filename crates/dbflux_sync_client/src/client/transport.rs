use std::{io::Read, time::Duration};

use dbflux_sync_protocol::Origin;
use reqwest::{
    Method,
    blocking::{Request, Response},
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue, RETRY_AFTER},
    redirect::Policy,
};
use serde::{Serialize, de::DeserializeOwned};
use zeroize::Zeroizing;

use super::{ERROR, Token};
use crate::error::{ApiError, NetworkFault, ServerFault, from_answer};

/// The server takes up to 30 s to answer a request and 30 s to send the answer.
const DEADLINE: Duration = Duration::from_secs(75);
const CONNECT_DEADLINE: Duration = Duration::from_secs(10);

/// One server, reached at the origin the user configured.
#[derive(Debug, Clone)]
pub struct Client {
    origin: Origin,
    http: reqwest::blocking::Client,
    /// From the connection to the last byte of an answer.
    deadline: Duration,
}

/// One request.
pub(crate) struct Call<'a> {
    pub(crate) method: Method,
    pub(crate) path: String,
    pub(crate) token: Option<&'a Token>,
    pub(crate) body: Option<Vec<u8>>,
    /// The largest answer read.
    pub(crate) limit: usize,
}

impl<'a> Call<'a> {
    pub(crate) fn new(method: Method, path: impl Into<String>) -> Self {
        Self {
            method,
            path: path.into(),
            token: None,
            body: None,
            limit: 0,
        }
    }

    pub(crate) fn body(mut self, body: &impl Serialize) -> Result<Self, ApiError> {
        self.body = Some(serde_json::to_vec(body).map_err(|_| ApiError::Request)?);
        Ok(self)
    }

    pub(crate) fn token(mut self, token: &'a Token) -> Self {
        self.token = Some(token);
        self
    }

    pub(crate) fn limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }
}

impl Client {
    /// Over `https` the proxy variables of the process are honored, as the rest
    /// of the app's own requests do. A plain `http` origin is a loopback address
    /// and is never sent to a proxy, which would see the token.
    pub fn new(origin: Origin) -> Result<Self, ApiError> {
        Self::with_deadline(origin, DEADLINE)
    }

    pub(crate) fn with_deadline(origin: Origin, deadline: Duration) -> Result<Self, ApiError> {
        let mut builder = reqwest::blocking::Client::builder()
            .use_rustls_tls()
            .redirect(Policy::none())
            .connect_timeout(CONNECT_DEADLINE.min(deadline))
            .user_agent(concat!("DBFlux/", env!("CARGO_PKG_VERSION")));

        if origin.as_str().starts_with("http://") {
            builder = builder.no_proxy();
        }

        let http = builder.build().map_err(|_| ApiError::Request)?;

        Ok(Self {
            origin,
            http,
            deadline,
        })
    }

    pub fn origin(&self) -> &Origin {
        &self.origin
    }

    /// A request answered with a body.
    pub(crate) fn send<T: DeserializeOwned>(&self, call: Call<'_>) -> Result<T, ApiError> {
        let limit = call.limit;
        let response = self.exchange(call)?;

        if !matches!(response.status().as_u16(), 200 | 201) {
            return Err(failure(response));
        }

        let body = read(response, limit)?;
        serde_json::from_slice(&body).map_err(|_| ApiError::Server(ServerFault::Unexpected))
    }

    /// A request answered with `204`.
    pub(crate) fn send_empty(&self, call: Call<'_>) -> Result<(), ApiError> {
        let response = self.exchange(call)?;

        if response.status().as_u16() != 204 {
            return Err(failure(response));
        }

        Ok(())
    }

    /// A request answered with a stream of events, whose head has arrived.
    pub(crate) fn open_stream(&self, call: Call<'_>) -> Result<Response, ApiError> {
        let response = self.exchange(call)?;

        if response.status().as_u16() != 200 {
            return Err(failure(response));
        }

        let is_events = response
            .headers()
            .get(CONTENT_TYPE)
            .is_some_and(|value| value.as_bytes().starts_with(b"text/event-stream"));
        if !is_events {
            return Err(ApiError::Server(ServerFault::Unexpected));
        }

        Ok(response)
    }

    pub(crate) fn request(&self, call: Call<'_>) -> Result<Request, ApiError> {
        let url = format!("{}{}", self.origin.as_str(), call.path);
        let mut request = self.http.request(call.method, url).timeout(self.deadline);

        if let Some(token) = call.token {
            let text = Zeroizing::new(format!("Bearer {}", token.0.as_str()));
            let mut header = HeaderValue::from_str(&text)
                .map_err(|_| ApiError::Server(ServerFault::Unexpected))?;
            header.set_sensitive(true);
            request = request.header(AUTHORIZATION, header);
        }

        if let Some(body) = call.body {
            request = request.header(CONTENT_TYPE, "application/json").body(body);
        }

        request.build().map_err(|_| ApiError::Request)
    }

    fn exchange(&self, call: Call<'_>) -> Result<Response, ApiError> {
        let request = self.request(call)?;

        self.http.execute(request).map_err(|error| {
            ApiError::Network(if error.is_timeout() {
                NetworkFault::Timeout
            } else {
                NetworkFault::Unreachable
            })
        })
    }
}

/// What a status that is not the route's success says.
fn failure(response: Response) -> ApiError {
    let status = response.status().as_u16();
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    match read(response, ERROR) {
        Ok(body) => from_answer(status, retry_after.as_deref(), &body),
        Err(error) => error,
    }
}

/// Reads at most `limit` bytes, counted after decompression.
pub(crate) fn read(response: Response, limit: usize) -> Result<Vec<u8>, ApiError> {
    let mut body = Vec::new();

    response
        .take(limit as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|error| {
            let timed_out = error.kind() == std::io::ErrorKind::TimedOut
                || error
                    .get_ref()
                    .and_then(|source| source.downcast_ref::<reqwest::Error>())
                    .is_some_and(reqwest::Error::is_timeout);
            ApiError::Network(if timed_out {
                NetworkFault::Timeout
            } else {
                NetworkFault::Interrupted
            })
        })?;

    if body.len() > limit {
        return Err(ApiError::Server(ServerFault::AnswerTooLarge));
    }

    Ok(body)
}
