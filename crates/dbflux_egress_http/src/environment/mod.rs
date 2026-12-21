//! The proxy variables and the system proxy settings of the process, for the
//! desktop's direct requests.
//!
//! The drivers that used to build their own HTTP client got `HTTP_PROXY`,
//! `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` for free, and on macOS and Windows
//! the system's proxy settings as well. The shared client keeps that behaviour
//! for the desktop and never applies it to a daemon, whose hop is the
//! profile's and is chosen by the operator, not by the environment.
//!
//! Precedence is the one `reqwest` had: a variable wins over the system
//! setting of the same kind (`HTTP_PROXY` over the system HTTP proxy,
//! `HTTPS_PROXY` over the system HTTPS proxy, `NO_PROXY` over the system
//! bypass list), the system setting fills what the variables leave unset, and
//! `ALL_PROXY` serves a scheme that has no proxy of its own from either source.
//!
//! An `https://` target goes through an HTTP CONNECT, HTTPS CONNECT or SOCKS5
//! proxy with the tunnel opened by [`dbflux_proxy::ProxyDialer`], so TLS to the
//! target is end to end. An `http://` target goes to an HTTP proxy as a forward
//! request in absolute form, and through a SOCKS5 or HTTPS proxy as a tunnel.
//! An HTTPS proxy needs the Unix socket pair the dialer bridges its TLS session
//! onto: elsewhere the dial is refused with the dialer's reason and nothing is
//! sent in clear.

mod system;
#[cfg(test)]
mod tests;

pub(crate) use system::SystemProxy;

use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{ProxyAuth, ProxyKind, ProxyProfile, StreamDialer, host_matches_no_proxy};
use dbflux_proxy::dial::{ClearLoginPolicy, PlatformRoots, ProxyDialer};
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

    fn dialer(
        &self,
        authorities: Option<&[u8]>,
        platform_roots: Option<&PlatformRoots>,
    ) -> Result<Arc<dyn StreamDialer>, String> {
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
        // The strict refusal of a login over a clear hop is the daemon's rule;
        // this proxy is the user's own, and `reqwest` sent the login to it.
        let mut dialer = ProxyDialer::from_profile_with_policy(
            &profile,
            password.as_ref(),
            ClearLoginPolicy::Allow,
        )
        .map_err(|error| error.to_string())?;
        if self.kind == ProxyKind::Https {
            if let Some(roots) = platform_roots {
                dialer = dialer
                    .with_platform_roots(roots)
                    .map_err(|error| error.to_string())?;
            }
            if let Some(pem) = authorities {
                dialer = dialer
                    .with_extra_root_certificates_pem(pem)
                    .map_err(|error| error.to_string())?;
            }
        }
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

/// The proxy variables and system settings, read once.
#[derive(Clone, Default)]
pub struct EnvironmentProxy {
    http: Option<ProxyEndpoint>,
    https: Option<ProxyEndpoint>,
    all: Option<ProxyEndpoint>,
    no_proxy: Option<String>,
    /// The system's "skip hosts without a dot" rule (`<local>` on Windows).
    bypass_local: bool,
    /// Extra certificate authorities for an `https://` proxy, as PEM.
    proxy_authorities: Option<Arc<Vec<u8>>>,
    /// The platform trust store, for an `https://` proxy: the desktop's.
    platform_roots: Option<PlatformRoots>,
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
    /// Reads the variables of this process and, on macOS and Windows, the
    /// system proxy settings, and verifies an `https://` proxy against the
    /// platform trust store as well as the bundled roots. Only the desktop
    /// calls this.
    pub fn from_process() -> Self {
        Self::from_lookup_and_system(|name| std::env::var(name).ok(), SystemProxy::read())
            .with_platform_roots(PlatformRoots::system())
    }

    /// Reads the variables through `lookup`, which is asked for the lowercase
    /// and then the uppercase spelling of each, and nothing from the system. An
    /// `https://` proxy is verified against the bundled roots only, unless
    /// [`with_platform_roots`](Self::with_platform_roots) adds more.
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        Self::from_lookup_and_system(lookup, SystemProxy::default())
    }

    /// The variables of `lookup`, completed by `system` where they leave a
    /// kind unset.
    pub(crate) fn from_lookup_and_system(
        lookup: impl Fn(&str) -> Option<String>,
        system: SystemProxy,
    ) -> Self {
        let raw = |lower: &str| -> Option<String> {
            lookup(lower)
                .or_else(|| lookup(&lower.to_ascii_uppercase()))
                .filter(|value| !value.trim().is_empty())
        };
        let read = |lower: &str, value: Option<String>| -> Option<ProxyEndpoint> {
            let value = value?;
            let endpoint = ProxyEndpoint::parse(&value);
            if endpoint.is_none() {
                log::warn!("the proxy setting {lower} is not a proxy URL and is ignored");
            }
            endpoint
        };
        let no_proxy = raw("no_proxy");
        let system_decides_bypass = no_proxy.is_none();
        Self {
            http: read("http_proxy", raw("http_proxy").or(system.http)),
            https: read("https_proxy", raw("https_proxy").or(system.https)),
            all: read("all_proxy", raw("all_proxy")),
            no_proxy: no_proxy.or(system.no_proxy),
            bypass_local: system_decides_bypass && system.bypass_local,
            proxy_authorities: None,
            platform_roots: None,
        }
    }

    /// Trusts the authorities in `pem` besides the bundled roots when the
    /// connection to an `https://` proxy is verified.
    pub fn with_proxy_authorities_pem(mut self, pem: &[u8]) -> Self {
        self.proxy_authorities = Some(Arc::new(pem.to_vec()));
        self
    }

    /// Verifies an `https://` proxy against `roots` as well as the bundled
    /// roots (and the authorities of [`with_proxy_authorities_pem`](Self::with_proxy_authorities_pem)).
    pub fn with_platform_roots(mut self, roots: PlatformRoots) -> Self {
        self.platform_roots = Some(roots);
        self
    }

    /// Whether no variable names a proxy.
    pub fn is_empty(&self) -> bool {
        self.http.is_none() && self.https.is_none() && self.all.is_none()
    }

    pub(crate) fn resolve(&self, https: bool, host: &str) -> Result<Hop, String> {
        if self.bypasses(host) {
            return Ok(Hop::Direct);
        }
        let specific = if https { &self.https } else { &self.http };
        let Some(proxy) = specific.as_ref().or(self.all.as_ref()) else {
            return Ok(Hop::Direct);
        };
        let authorities = self.proxy_authorities.as_deref().map(Vec::as_slice);
        let roots = self.platform_roots.as_ref();
        match proxy.kind {
            ProxyKind::Https | ProxyKind::Socks5 => proxy.dialer(authorities, roots).map(Hop::Dial),
            ProxyKind::Http if https => proxy.dialer(authorities, roots).map(Hop::Dial),
            ProxyKind::Http => Ok(Hop::Forward {
                host: proxy.host.clone(),
                port: proxy.port,
                authorization: proxy.authorization(),
            }),
        }
    }

    fn bypasses(&self, host: &str) -> bool {
        let host = host.trim_matches(['[', ']']);
        (self.bypass_local && !host.contains('.') && !host.contains(':'))
            || self
                .no_proxy
                .as_deref()
                .is_some_and(|patterns| host_matches_no_proxy(host, patterns))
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
