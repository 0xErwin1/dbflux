use super::system::{RegistryValues, StoreProxy, StoreValues};
use super::{EnvironmentProxy, Hop, SystemProxy};

fn lookup(pairs: &[(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
    let pairs: Vec<(&'static str, &'static str)> = pairs.to_vec();
    move |name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_string())
    }
}

fn registry(enable: u32, server: &str, overrides: Option<&str>) -> SystemProxy {
    SystemProxy::from_registry(RegistryValues {
        proxy_enable: Some(enable),
        proxy_server: Some(server),
        proxy_override: overrides,
    })
}

fn store(enabled: i32, host: &str, port: Option<i32>) -> StoreProxy {
    StoreProxy {
        enabled: Some(enabled),
        host: Some(host.to_string()),
        port,
    }
}

fn target(environment: &EnvironmentProxy, https: bool, host: &str) -> String {
    match environment.resolve(https, host) {
        Ok(Hop::Direct) => "direct".to_string(),
        Ok(Hop::Dial(_)) => "dial".to_string(),
        Ok(Hop::Forward { host, port, .. }) => format!("forward {host}:{port}"),
        Err(reason) => format!("error {reason}"),
    }
}

#[test]
fn a_single_windows_proxy_serves_both_schemes() {
    let settings = registry(1, "proxy.corp:8080", None);

    assert_eq!(settings.http.as_deref(), Some("proxy.corp:8080"));
    assert_eq!(settings.https.as_deref(), Some("proxy.corp:8080"));
    assert_eq!(settings.no_proxy, None);
    assert!(!settings.bypass_local);
}

#[test]
fn windows_per_scheme_entries_are_split_and_other_schemes_ignored() {
    let settings = registry(
        1,
        "http=web.corp:8080;https=secure.corp:8443;ftp=ftp.corp:21;socks=socks.corp:1080",
        None,
    );

    assert_eq!(settings.http.as_deref(), Some("web.corp:8080"));
    assert_eq!(settings.https.as_deref(), Some("secure.corp:8443"));

    let only_https = registry(1, "https=secure.corp:8443", None);
    assert_eq!(only_https.http, None);
    assert_eq!(only_https.https.as_deref(), Some("secure.corp:8443"));

    let only_socks = registry(1, "socks=socks.corp:1080", None);
    assert_eq!(only_socks, SystemProxy::default());
}

#[test]
fn a_disabled_or_missing_windows_proxy_is_nothing() {
    assert_eq!(
        registry(0, "proxy.corp:8080", Some("<local>")),
        SystemProxy::default()
    );
    assert_eq!(
        SystemProxy::from_registry(RegistryValues {
            proxy_enable: None,
            proxy_server: Some("proxy.corp:8080"),
            proxy_override: None,
        }),
        SystemProxy::default()
    );
}

#[test]
fn the_windows_override_becomes_a_bypass_list() {
    let settings = registry(
        1,
        "proxy.corp:8080",
        Some("localhost;*.corp.example; 10.* ;<local>;192.168.1.5;;*"),
    );

    assert!(settings.bypass_local);
    assert_eq!(
        settings.no_proxy.as_deref(),
        Some("localhost,corp.example,192.168.1.5,*")
    );
}

#[test]
fn the_macos_dictionary_gives_host_and_port_when_enabled() {
    let settings = SystemProxy::from_dynamic_store(&StoreValues {
        http: store(1, "web.corp", Some(3128)),
        https: store(1, "secure.corp", None),
    });

    assert_eq!(settings.http.as_deref(), Some("web.corp:3128"));
    assert_eq!(settings.https.as_deref(), Some("secure.corp"));
}

#[test]
fn a_disabled_or_hostless_macos_proxy_is_nothing() {
    let settings = SystemProxy::from_dynamic_store(&StoreValues {
        http: store(0, "web.corp", Some(3128)),
        https: StoreProxy {
            enabled: Some(1),
            host: None,
            port: Some(8443),
        },
    });

    assert_eq!(settings, SystemProxy::default());
}

#[test]
fn without_system_settings_only_the_variables_count() {
    let environment = EnvironmentProxy::from_lookup(lookup(&[("http_proxy", "http://env:1")]));

    assert_eq!(target(&environment, false, "db.test"), "forward env:1");
    assert_eq!(target(&environment, true, "db.test"), "direct");
}

#[test]
fn the_system_proxy_applies_when_no_variable_names_one() {
    let system = registry(1, "sys.corp:8080", None);
    let environment = EnvironmentProxy::from_lookup_and_system(lookup(&[]), system);

    assert!(!environment.is_empty());
    assert_eq!(
        target(&environment, false, "db.test"),
        "forward sys.corp:8080"
    );
    assert_eq!(target(&environment, true, "db.test"), "dial");
}

#[test]
fn a_variable_wins_over_the_system_setting_of_its_own_kind_only() {
    let system = registry(1, "http=sys-web:1;https=sys-secure:2", None);
    let environment =
        EnvironmentProxy::from_lookup_and_system(lookup(&[("HTTP_PROXY", "http://env:9")]), system);

    // The variable replaces the system HTTP proxy; the system fills HTTPS.
    assert_eq!(target(&environment, false, "db.test"), "forward env:9");
    assert_eq!(target(&environment, true, "db.test"), "dial");
}

#[test]
fn a_blank_variable_leaves_the_system_setting() {
    let system = registry(1, "sys.corp:8080", None);
    let environment = EnvironmentProxy::from_lookup_and_system(
        lookup(&[("http_proxy", "  "), ("HTTPS_PROXY", "")]),
        system,
    );

    assert_eq!(
        target(&environment, false, "db.test"),
        "forward sys.corp:8080"
    );
    assert_eq!(target(&environment, true, "db.test"), "dial");
}

#[test]
fn a_system_proxy_of_a_kind_outranks_all_proxy_which_serves_the_other_kind() {
    let system = registry(1, "http=sys-web:1", None);
    let environment = EnvironmentProxy::from_lookup_and_system(
        lookup(&[("ALL_PROXY", "socks5://all:1080")]),
        system,
    );

    assert_eq!(target(&environment, false, "db.test"), "forward sys-web:1");
    assert_eq!(target(&environment, true, "db.test"), "dial");
}

#[test]
fn no_proxy_from_the_variable_replaces_the_system_bypass_list() {
    let system = registry(1, "sys.corp:8080", Some("*.sys-bypass.example;<local>"));
    let with_variable = EnvironmentProxy::from_lookup_and_system(
        lookup(&[("no_proxy", ".lan-bypass.example")]),
        system.clone(),
    );
    let without = EnvironmentProxy::from_lookup_and_system(lookup(&[]), system);

    assert_eq!(
        target(&with_variable, false, "a.lan-bypass.example"),
        "direct"
    );
    assert_eq!(
        target(&with_variable, false, "a.sys-bypass.example"),
        "forward sys.corp:8080"
    );
    assert_eq!(
        target(&with_variable, false, "intranet"),
        "forward sys.corp:8080"
    );
    assert_eq!(target(&without, false, "a.sys-bypass.example"), "direct");
    assert_eq!(target(&without, false, "SYS-BYPASS.example"), "direct");
    assert_eq!(target(&without, false, "intranet"), "direct");
    assert_eq!(
        target(&without, false, "db.public.example"),
        "forward sys.corp:8080"
    );
}

#[test]
fn local_bypass_does_not_cover_dotted_names_or_addresses() {
    let system = registry(1, "sys.corp:8080", Some("<local>"));
    let environment = EnvironmentProxy::from_lookup_and_system(lookup(&[]), system);

    assert_eq!(target(&environment, false, "intranet"), "direct");
    assert_eq!(
        target(&environment, false, "db.example"),
        "forward sys.corp:8080"
    );
    assert_eq!(
        target(&environment, false, "10.0.0.1"),
        "forward sys.corp:8080"
    );
    assert_eq!(
        target(&environment, false, "[::1]"),
        "forward sys.corp:8080"
    );
}

#[test]
fn an_https_proxy_is_dialled_for_either_scheme() {
    let environment =
        EnvironmentProxy::from_lookup(lookup(&[("https_proxy", "https://proxy.corp:8443")]));
    let from_system = EnvironmentProxy::from_lookup_and_system(
        lookup(&[]),
        registry(1, "https://proxy.corp:8443", None),
    );

    assert_eq!(target(&environment, true, "db.test"), "dial");
    assert_eq!(target(&from_system, true, "db.test"), "dial");
    // The tunnel goes through CONNECT, so a plain target needs one too.
    assert_eq!(target(&from_system, false, "db.test"), "dial");
}

#[cfg(not(unix))]
#[test]
fn an_https_proxy_is_refused_with_the_platform_reason_and_never_contacted() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().expect("address").port();
    let proxy_url = format!("https://localhost:{port}");
    let environment = EnvironmentProxy::from_lookup(move |name: &str| {
        (name == "https_proxy").then(|| proxy_url.clone())
    });

    use dbflux_core::StreamDialer;

    let Ok(Hop::Dial(dialer)) = environment.resolve(true, "db.test") else {
        panic!("an https proxy is a dialled hop");
    };
    let reason = match dialer.dial("db.test", 443) {
        Ok(_) => panic!("the dial must be refused"),
        Err(error) => error.to_string(),
    };

    assert!(
        reason.contains("cannot be used on this platform"),
        "{reason}"
    );
    assert!(listener.accept().is_err(), "the proxy was contacted");
}
