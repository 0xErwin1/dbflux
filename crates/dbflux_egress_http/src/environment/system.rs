//! The proxy settings of the operating system, reduced to the shape the proxy
//! variables have.
//!
//! macOS keeps them in the System Configuration dynamic store and Windows in
//! the `Internet Settings` registry key of the current user. [`SystemProxy::read`]
//! is a thin adapter over each; what the values mean is decided by the pure
//! functions [`SystemProxy::from_registry`] and [`SystemProxy::from_dynamic_store`],
//! which the tests call with plain values on any platform.

/// What the system says, as the strings a variable would carry.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SystemProxy {
    /// The proxy for `http://` targets, as `[scheme://]host[:port]`.
    pub(crate) http: Option<String>,
    /// The proxy for `https://` targets.
    pub(crate) https: Option<String>,
    /// Hosts that skip the proxy, in `NO_PROXY` syntax.
    pub(crate) no_proxy: Option<String>,
    /// Hosts without a dot skip the proxy (`<local>` on Windows).
    pub(crate) bypass_local: bool,
}

/// The values of `HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`
/// that decide the proxy.
#[derive(Debug, Clone, Copy, Default)]
#[cfg_attr(not(any(windows, test)), allow(dead_code))]
pub(crate) struct RegistryValues<'a> {
    pub(crate) proxy_enable: Option<u32>,
    pub(crate) proxy_server: Option<&'a str>,
    pub(crate) proxy_override: Option<&'a str>,
}

/// One proxy of the macOS dynamic store: its `*Enable`, `*Proxy` and `*Port`
/// keys.
#[derive(Debug, Clone, Default)]
#[cfg_attr(not(any(target_os = "macos", test)), allow(dead_code))]
pub(crate) struct StoreProxy {
    pub(crate) enabled: Option<i32>,
    pub(crate) host: Option<String>,
    pub(crate) port: Option<i32>,
}

/// The keys of the macOS proxies dictionary that decide the proxy. Its
/// `ExceptionsList` is not read, as `reqwest` did not.
#[derive(Debug, Clone, Default)]
#[cfg_attr(not(any(target_os = "macos", test)), allow(dead_code))]
pub(crate) struct StoreValues {
    pub(crate) http: StoreProxy,
    pub(crate) https: StoreProxy,
}

impl SystemProxy {
    /// The settings of this machine; empty where the platform has none to read.
    pub(crate) fn read() -> Self {
        read_platform()
    }

    /// Reads the Windows values. Nothing applies unless `ProxyEnable` is 1 (any
    /// non-zero value). `ProxyServer` is either one proxy for every scheme
    /// (`host:port`) or `scheme=host:port` entries separated by `;`; only the
    /// `http` and `https` entries are used, and an entry for another scheme
    /// (`socks=`, `ftp=`) is ignored. `ProxyOverride` is a `;` list of hosts,
    /// where `<local>` means a name without a dot and `*.example.com` means
    /// `example.com` and its subdomains; a pattern with any other wildcard
    /// cannot be expressed and is dropped.
    #[cfg_attr(not(any(windows, test)), allow(dead_code))]
    pub(crate) fn from_registry(values: RegistryValues<'_>) -> Self {
        if values.proxy_enable.unwrap_or(0) == 0 {
            return Self::default();
        }
        let mut settings = Self::default();
        if let Some(server) = values.proxy_server {
            let (mut shared, mut http, mut https) = (None, None, None);
            for entry in server.split(';').map(str::trim).filter(|e| !e.is_empty()) {
                match entry.split_once('=') {
                    Some((scheme, value)) if scheme.eq_ignore_ascii_case("http") => {
                        http = Some(value.trim().to_string());
                    }
                    Some((scheme, value)) if scheme.eq_ignore_ascii_case("https") => {
                        https = Some(value.trim().to_string());
                    }
                    Some(_) => {}
                    None => shared = Some(entry.to_string()),
                }
            }
            settings.http = http.or_else(|| shared.clone());
            settings.https = https.or(shared);
        }
        if let Some(overrides) = values.proxy_override {
            let mut patterns = Vec::new();
            for pattern in overrides.split(';').map(str::trim) {
                if pattern.eq_ignore_ascii_case("<local>") {
                    settings.bypass_local = true;
                } else if let Some(pattern) = bypass_pattern(pattern) {
                    patterns.push(pattern);
                }
            }
            settings.no_proxy = (!patterns.is_empty()).then(|| patterns.join(","));
        }
        settings
    }

    /// Reads the macOS dictionary. A proxy applies when its `*Enable` is 1 and
    /// it has a host; a missing port leaves the host as it is.
    #[cfg_attr(not(any(target_os = "macos", test)), allow(dead_code))]
    pub(crate) fn from_dynamic_store(values: &StoreValues) -> Self {
        Self {
            http: store_endpoint(&values.http),
            https: store_endpoint(&values.https),
            no_proxy: None,
            bypass_local: false,
        }
    }
}

#[cfg_attr(not(any(target_os = "macos", test)), allow(dead_code))]
fn store_endpoint(proxy: &StoreProxy) -> Option<String> {
    if proxy.enabled != Some(1) {
        return None;
    }
    let host = proxy
        .host
        .as_deref()
        .map(str::trim)
        .filter(|h| !h.is_empty())?;
    Some(match proxy.port {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    })
}

/// A bypass entry in `NO_PROXY` syntax: `*.example.com` becomes `example.com`
/// (which also covers its subdomains) and a bare `*` stays. Anything else with
/// a wildcard, and an empty entry, is dropped.
#[cfg_attr(not(any(windows, target_os = "macos", test)), allow(dead_code))]
fn bypass_pattern(entry: &str) -> Option<String> {
    let entry = entry.strip_prefix("*.").unwrap_or(entry);
    (!entry.is_empty() && (entry == "*" || !entry.contains('*'))).then(|| entry.to_string())
}

#[cfg(windows)]
fn read_platform() -> SystemProxy {
    let Ok(settings) = windows_registry::CURRENT_USER
        .open("Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings")
    else {
        return SystemProxy::default();
    };
    let server = settings.get_string("ProxyServer").ok();
    let overrides = settings.get_string("ProxyOverride").ok();
    SystemProxy::from_registry(RegistryValues {
        proxy_enable: settings.get_u32("ProxyEnable").ok(),
        proxy_server: server.as_deref(),
        proxy_override: overrides.as_deref(),
    })
}

#[cfg(target_os = "macos")]
fn read_platform() -> SystemProxy {
    use system_configuration::core_foundation::base::CFType;
    use system_configuration::core_foundation::dictionary::CFDictionary;
    use system_configuration::core_foundation::number::CFNumber;
    use system_configuration::core_foundation::string::CFString;
    use system_configuration::dynamic_store::SCDynamicStoreBuilder;

    // The keys are the documented names of the `kSCPropNetProxies*` constants.
    fn proxy(map: &CFDictionary<CFString, CFType>, prefix: &str) -> StoreProxy {
        let number = |suffix: &str| {
            map.find(&CFString::new(&format!("{prefix}{suffix}")))
                .and_then(|value| value.downcast::<CFNumber>())
                .and_then(|value| value.to_i32())
        };
        StoreProxy {
            enabled: number("Enable"),
            host: map
                .find(&CFString::new(&format!("{prefix}Proxy")))
                .and_then(|value| value.downcast::<CFString>())
                .map(|value| value.to_string()),
            port: number("Port"),
        }
    }

    let Some(store) = SCDynamicStoreBuilder::new("dbflux").build() else {
        return SystemProxy::default();
    };
    let Some(map) = store.get_proxies() else {
        return SystemProxy::default();
    };
    SystemProxy::from_dynamic_store(&StoreValues {
        http: proxy(&map, "HTTP"),
        https: proxy(&map, "HTTPS"),
    })
}

#[cfg(not(any(windows, target_os = "macos")))]
fn read_platform() -> SystemProxy {
    SystemProxy::default()
}
