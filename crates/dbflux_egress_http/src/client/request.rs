use std::fmt::Display;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method};
use serde::Serialize;
use url::Url;

use super::{Client, Error, ErrorKind, Response, exec};

/// What a request URL can be written as.
pub trait IntoUrl {
    fn into_url(self) -> Result<Url, Error>;
}

impl IntoUrl for Url {
    fn into_url(self) -> Result<Url, Error> {
        Ok(self)
    }
}

impl IntoUrl for &Url {
    fn into_url(self) -> Result<Url, Error> {
        Ok(self.clone())
    }
}

impl IntoUrl for &str {
    fn into_url(self) -> Result<Url, Error> {
        Url::parse(self)
            .map_err(|error| Error::with_source(ErrorKind::Builder, "invalid URL", error))
    }
}

impl IntoUrl for &String {
    fn into_url(self) -> Result<Url, Error> {
        self.as_str().into_url()
    }
}

impl IntoUrl for String {
    fn into_url(self) -> Result<Url, Error> {
        self.as_str().into_url()
    }
}

/// A request being built. A mistake in a header or the URL is held and
/// returned by [`send`](Self::send).
pub struct RequestBuilder {
    client: Client,
    method: Method,
    url: Option<Url>,
    headers: HeaderMap,
    body: Bytes,
    timeout: Option<Duration>,
    error: Option<Error>,
}

impl RequestBuilder {
    pub(crate) fn new(client: Client, method: Method, url: impl IntoUrl) -> Self {
        let (url, error) = match url.into_url() {
            Ok(url) => (Some(url), None),
            Err(error) => (None, Some(error)),
        };
        Self {
            client,
            method,
            url,
            headers: HeaderMap::new(),
            body: Bytes::new(),
            timeout: None,
            error,
        }
    }

    fn fail(&mut self, error: Error) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }

    /// Adds a header; one with the same name is kept next to it, as
    /// `X-Trino-Session` needs.
    pub fn header<K, V>(mut self, name: K, value: V) -> Self
    where
        HeaderName: TryFrom<K>,
        <HeaderName as TryFrom<K>>::Error: Into<http::Error>,
        HeaderValue: TryFrom<V>,
        <HeaderValue as TryFrom<V>>::Error: Into<http::Error>,
    {
        let name = HeaderName::try_from(name).map_err(|error| error.into());
        let value = HeaderValue::try_from(value).map_err(|error| error.into());
        match (name, value) {
            (Ok(name), Ok(value)) => {
                self.headers.append(name, value);
            }
            (Err(error), _) | (_, Err(error)) => {
                self.fail(Error::with_source(
                    ErrorKind::Builder,
                    "invalid header",
                    error,
                ));
            }
        }
        self
    }

    /// Appends query pairs to the URL, percent-encoded.
    pub fn query<K: AsRef<str>, V: ToString>(mut self, pairs: &[(K, V)]) -> Self {
        if let Some(url) = self.url.as_mut() {
            let mut serializer = url.query_pairs_mut();
            for (key, value) in pairs {
                serializer.append_pair(key.as_ref(), &value.to_string());
            }
        }
        self
    }

    /// HTTP Basic. A missing password is an empty one.
    pub fn basic_auth(self, username: impl Display, password: Option<impl Display>) -> Self {
        let credentials = format!(
            "{username}:{}",
            password.map(|value| value.to_string()).unwrap_or_default()
        );
        self.authorization(format!("Basic {}", BASE64.encode(credentials)))
    }

    pub fn bearer_auth(self, token: impl Display) -> Self {
        self.authorization(format!("Bearer {token}"))
    }

    fn authorization(mut self, value: String) -> Self {
        match HeaderValue::from_str(&value) {
            Ok(mut value) => {
                value.set_sensitive(true);
                self.headers.insert(http::header::AUTHORIZATION, value);
            }
            Err(error) => self.fail(Error::with_source(
                ErrorKind::Builder,
                "invalid credentials",
                error,
            )),
        }
        self
    }

    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    /// A JSON body; it sets `Content-Type` unless the request has one.
    pub fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => {
                self.body = Bytes::from(body);
                if !self.headers.contains_key(http::header::CONTENT_TYPE) {
                    self.headers.insert(
                        http::header::CONTENT_TYPE,
                        HeaderValue::from_static("application/json"),
                    );
                }
            }
            Err(error) => self.fail(Error::with_source(
                ErrorKind::Builder,
                "the JSON body could not be built",
                error,
            )),
        }
        self
    }

    /// This request's total time, body included; it replaces the client's.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sends the request and waits for the response head. The body is read
    /// through the returned [`Response`].
    pub fn send(self) -> Result<Response, Error> {
        let url = match (self.error, self.url) {
            (Some(error), _) => return Err(error),
            (None, Some(url)) => url,
            (None, None) => return Err(Error::new(ErrorKind::Builder, "the request has no URL")),
        };
        exec::execute(
            &self.client,
            self.method,
            url,
            self.headers,
            self.body,
            self.timeout,
        )
    }
}
