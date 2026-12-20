//! The proxy variables of the process, for the desktop's direct requests.
//!
//! The drivers that used to build their own HTTP client got `HTTP_PROXY`,
//! `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` for free. The shared client keeps
//! that behaviour for the desktop and never applies it to a daemon, whose hop
//! is the profile's and is chosen by the operator, not by the environment.
//!
//! An `https://` target goes through an HTTP CONNECT or SOCKS5 proxy with the
//! tunnel opened by [`dbflux_proxy::ProxyDialer`], so TLS to the target is
//! end to end. An `http://` target goes to an HTTP proxy as a forward request
//! in absolute form, and through a SOCKS5 proxy as a tunnel.

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{ProxyAuth, ProxyKind, ProxyProfile, StreamDialer, host_matches_no_proxy};
use dbflux_proxy::dial::ProxyDialer;
use http::HeaderValue;

/// A proxy named by a variable.
#[derive(Clone)]
struct ProxyEndpoint {
    kind: ProxyKind,
    host: String,
    port: u16,
    login: Option<(String, String)>,
}

impl ProxyEndpoint {
    /// Reads `scheme://[user[:password]@]host[:port]`. A value without a
    /// scheme is an HTTP proxy, as `curl` reads it.
    fn parse(value: &str) -> Option<Self> {
        let value = value.trim();
        if value.is_empty() {
            return None;
        }
        let text = if value.contains("://") {
            value.to_string()
        } else {
            format!("http://{value}")
        };
        let url = url::Url::parse(&text).ok()?;
        let kind = match url.scheme() {
            "http" => ProxyKind::Http,
            "https" => ProxyKind::Https,
            "socks5" | "socks5h" => ProxyKind::Socks5,
            _ => return None,
        };
        let host = url.host_str()?.trim_matches(['[', ']']).to_string();
        let port = url.port().unwrap_or(match kind {
            ProxyKind::Http | ProxyKind::Https => 80,
            ProxyKind::Socks5 => 1080,
        });
        let login = (!url.username().is_empty()).then(|| {
            (
                decode(url.username()),
                decode(url.password().unwrap_or_default()),
            )
        });
        Some(Self {
            kind,
            host,
            port,
            login,
        })
    }

    fn dialer(&self) -> Result<Arc<dyn StreamDialer>, String> {
        let mut profile = ProxyProfile::new("environment", self.kind);
        profile.host = self.host.clone();
        profile.port = self.port;
        let password = match &self.login {
            Some((username, password)) => {
                profile.auth = ProxyAuth::Basic {
                    username: username.clone(),
                };
                Some(SecretString::from(password.clone()))
            }
            None => None,
        };
        let dialer = ProxyDialer::from_profile(&profile, password.as_ref())
            .map_err(|error| error.to_string())?;
        Ok(Arc::new(dialer))
    }

    fn authorization(&self) -> Option<HeaderValue> {
        let (username, password) = self.login.as_ref()?;
        let mut value = HeaderValue::from_str(&format!(
            "Basic {}",
            BASE64.encode(format!("{username}:{password}"))
        ))
        .ok()?;
        value.set_sensitive(true);
        Some(value)
    }
}

fn decode(component: &str) -> String {
    let bytes = component.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(&byte) = bytes.get(index) {
        let escaped = (byte == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match escaped {
            Some(value) => {
                decoded.push(value);
                index += 3;
            }
            None => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// How a request reaches its target.
pub(crate) enum Hop {
    Direct,
    /// A tunnel to the real target through a CONNECT or SOCKS5 proxy.
    Dial(Arc<dyn StreamDialer>),
    /// A plain request handed to an HTTP proxy in absolute form.
    Forward {
        host: String,
        port: u16,
        authorization: Option<HeaderValue>,
    },
}

/// The proxy variables, read once.
#[derive(Clone, Default)]
pub struct EnvironmentProxy {
    http: Option<ProxyEndpoint>,
    https: Option<ProxyEndpoint>,
    all: Option<ProxyEndpoint>,
    no_proxy: Option<String>,
}

impl std::fmt::Debug for EnvironmentProxy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never a host or a login: the value may carry a password.
        formatter
            .debug_struct("EnvironmentProxy")
            .field("configured", &!self.is_empty())
            .finish()
    }
}

impl EnvironmentProxy {
    /// Reads the variables of this process.
    pub fn from_process() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Reads the variables through `lookup`, which is asked for the lowercase
    /// and then the uppercase spelling of each.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let read = |lower: &str| -> Option<ProxyEndpoint> {
            let value = lookup(lower).or_else(|| lookup(&lower.to_ascii_uppercase()))?;
            let endpoint = ProxyEndpoint::parse(&value);
            if endpoint.is_none() && !value.trim().is_empty() {
                log::warn!("the proxy variable {lower} is not a proxy URL and is ignored");
            }
            endpoint
        };
        Self {
            http: read("http_proxy"),
            https: read("https_proxy"),
            all: read("all_proxy"),
            no_proxy: lookup("no_proxy").or_else(|| lookup("NO_PROXY")),
        }
    }

    /// Whether no variable names a proxy.
    pub fn is_empty(&self) -> bool {
        self.http.is_none() && self.https.is_none() && self.all.is_none()
    }

    pub(crate) fn resolve(&self, https: bool, host: &str) -> Result<Hop, String> {
        if self
            .no_proxy
            .as_deref()
            .is_some_and(|patterns| host_matches_no_proxy(host, patterns))
        {
            return Ok(Hop::Direct);
        }
        let specific = if https { &self.https } else { &self.http };
        let Some(proxy) = specific.as_ref().or(self.all.as_ref()) else {
            return Ok(Hop::Direct);
        };
        match proxy.kind {
            ProxyKind::Https => Err(
                "the proxy variables name an https:// proxy, which is not supported: use an \
                 http:// or socks5:// proxy"
                    .to_string(),
            ),
            ProxyKind::Socks5 => proxy.dialer().map(Hop::Dial),
            ProxyKind::Http if https => proxy.dialer().map(Hop::Dial),
            ProxyKind::Http => Ok(Hop::Forward {
                host: proxy.host.clone(),
                port: proxy.port,
                authorization: proxy.authorization(),
            }),
        }
    }

    /// The `Proxy-Authorization` value a plain request needs, when it goes to
    /// an HTTP proxy that wants a login.
    pub(crate) fn forward_authorization(&self, host: &str) -> Option<HeaderValue> {
        match self.resolve(false, host) {
            Ok(Hop::Forward { authorization, .. }) => authorization,
            _ => None,
        }
    }
}
