use std::time::Duration;

use super::fixture::{Next, Server, respond};
use crate::client::Client;
use crate::environment::Hop;
use crate::testing::TlsTerminatingProxy;
use crate::{EnvironmentProxy, TlsSettings};

fn variables(pairs: &[(&'static str, String)]) -> EnvironmentProxy {
    let pairs: Vec<(&'static str, String)> = pairs.to_vec();
    EnvironmentProxy::from_lookup(move |name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.clone())
    })
}

#[test]
fn no_variable_means_no_proxy() {
    let environment = variables(&[]);

    assert!(environment.is_empty());
    assert!(matches!(
        environment.resolve(false, "db.test"),
        Ok(Hop::Direct)
    ));
}

#[test]
fn an_http_target_goes_to_an_http_proxy_in_absolute_form() {
    let environment = variables(&[("http_proxy", "http://proxy.test:3128".to_string())]);

    match environment.resolve(false, "db.test") {
        Ok(Hop::Forward {
            host,
            port,
            authorization,
        }) => {
            assert_eq!((host.as_str(), port), ("proxy.test", 3128));
            assert!(authorization.is_none());
        }
        _ => panic!("expected a forward hop"),
    }
}

#[test]
fn an_https_target_is_tunnelled_through_the_http_proxy() {
    let environment = variables(&[("https_proxy", "http://proxy.test:3128".to_string())]);

    assert!(matches!(
        environment.resolve(true, "db.test"),
        Ok(Hop::Dial(_))
    ));
    assert!(matches!(
        environment.resolve(false, "db.test"),
        Ok(Hop::Direct)
    ));
}

#[test]
fn the_uppercase_spelling_and_all_proxy_are_read_and_the_specific_one_wins() {
    let environment = variables(&[
        ("HTTPS_PROXY", "http://upper.test:1".to_string()),
        ("all_proxy", "socks5://all.test:1080".to_string()),
    ]);

    assert!(matches!(
        environment.resolve(true, "db.test"),
        Ok(Hop::Dial(_))
    ));
    // `all_proxy` serves the scheme that has no variable of its own.
    assert!(matches!(
        environment.resolve(false, "db.test"),
        Ok(Hop::Dial(_))
    ));
}

#[test]
fn a_login_in_the_proxy_url_becomes_a_proxy_authorization() {
    let environment = variables(&[(
        "http_proxy",
        "http://us%40er:p%3Aw@proxy.test:3128".to_string(),
    )]);

    match environment.resolve(false, "db.test") {
        Ok(Hop::Forward { authorization, .. }) => {
            let value = authorization.expect("a login");
            assert!(value.is_sensitive());
            // base64("us@er:p:w")
            assert_eq!(value.to_str().expect("text"), "Basic dXNAZXI6cDp3");
        }
        _ => panic!("expected a forward hop"),
    }
}

#[test]
fn no_proxy_bypasses_the_proxy() {
    let environment = variables(&[
        ("http_proxy", "http://proxy.test:3128".to_string()),
        ("NO_PROXY", "localhost,.internal.test".to_string()),
    ]);

    assert!(matches!(
        environment.resolve(false, "localhost"),
        Ok(Hop::Direct)
    ));
    assert!(matches!(
        environment.resolve(false, "db.internal.test"),
        Ok(Hop::Direct)
    ));
    assert!(matches!(
        environment.resolve(false, "db.public.test"),
        Ok(Hop::Forward { .. })
    ));
}

#[test]
fn a_malformed_variable_is_ignored() {
    let malformed = variables(&[("http_proxy", "ftp://nope".to_string())]);

    assert!(malformed.is_empty());
}

#[test]
fn a_plain_request_reaches_the_http_proxy_in_absolute_form_with_its_login() {
    let proxy = Server::ok();
    let environment = variables(&[(
        "http_proxy",
        format!("http://user:pw@127.0.0.1:{}", proxy.port),
    )]);
    let client = Client::builder()
        .allow_plain_http()
        .environment_proxy_from(environment)
        .build()
        .expect("client");

    let body = client
        .get("http://db.invalid:8086/query?q=1")
        .send()
        .expect("send")
        .text()
        .expect("body");

    assert_eq!(body, "ok");
    let seen = proxy.seen().pop().expect("the proxy saw it");
    assert_eq!(
        seen.request_line,
        "GET http://db.invalid:8086/query?q=1 HTTP/1.1"
    );
    assert_eq!(seen.header("host"), Some("db.invalid:8086"));
    // base64("user:pw")
    assert_eq!(
        seen.header("proxy-authorization"),
        Some("Basic dXNlcjpwdw==")
    );
}

#[test]
fn a_target_in_no_proxy_is_reached_directly() {
    let target = Server::ok();
    let unused_proxy = Server::start(|_, stream| {
        respond(stream, 500, &[], b"the proxy must not be used");
        Next::Close
    });
    let environment = variables(&[
        (
            "http_proxy",
            format!("http://127.0.0.1:{}", unused_proxy.port),
        ),
        ("no_proxy", "127.0.0.1".to_string()),
    ]);
    let client = Client::builder()
        .allow_plain_http()
        .environment_proxy_from(environment)
        .build()
        .expect("client");

    let body = client
        .get(target.url("/"))
        .send()
        .expect("send")
        .text()
        .expect("body");

    assert_eq!(body, "ok");
    assert_eq!(unused_proxy.connections(), 0);
}

#[test]
fn an_https_request_is_tunnelled_with_connect_and_verified_end_to_end() {
    let upstream = Server::ok();
    let proxy = TlsTerminatingProxy::start_untrusted(upstream.port);
    let environment = variables(&[("https_proxy", format!("http://127.0.0.1:{}", proxy.port()))]);
    let client = Client::builder()
        .tls(
            TlsSettings::new()
                .with_ca_pem(proxy.ca_pem().as_bytes())
                .expect("authority"),
        )
        .environment_proxy_from(environment)
        .timeout(Duration::from_secs(10))
        .build()
        .expect("client");

    let body = client
        .get("https://db.example.test:8443/ping")
        .send()
        .expect("send")
        .text()
        .expect("body");

    assert_eq!(body, "ok");
    assert_eq!(proxy.targets(), vec!["db.example.test:8443".to_string()]);
    assert_eq!(upstream.seen()[0].request_line, "GET /ping HTTP/1.1");
}

#[test]
fn a_certificate_nobody_trusts_is_refused_through_the_proxy_too() {
    let upstream = Server::ok();
    let proxy = TlsTerminatingProxy::start_untrusted(upstream.port);
    let environment = variables(&[("https_proxy", format!("http://127.0.0.1:{}", proxy.port()))]);
    let client = Client::builder()
        .environment_proxy_from(environment)
        .build()
        .expect("client");

    let error = client
        .get("https://db.example.test:8443/")
        .send()
        .expect_err("the proxy's certificate is not trusted");

    assert!(error.is_connect(), "{error}");
    assert!(upstream.seen().is_empty());
}

#[cfg(unix)]
#[test]
fn an_https_request_is_tunnelled_through_an_https_proxy_and_verified_end_to_end() {
    let upstream = Server::ok();
    let proxy = TlsTerminatingProxy::start_https_untrusted(upstream.port);
    let environment = variables(&[("https_proxy", format!("https://localhost:{}", proxy.port()))])
        .with_proxy_authorities_pem(proxy.ca_pem().as_bytes());
    let client = Client::builder()
        .tls(
            TlsSettings::new()
                .with_ca_pem(proxy.ca_pem().as_bytes())
                .expect("authority"),
        )
        .environment_proxy_from(environment)
        .timeout(Duration::from_secs(10))
        .build()
        .expect("client");

    let body = client
        .get("https://db.example.test:8443/ping")
        .send()
        .expect("send")
        .text()
        .expect("body");

    assert_eq!(body, "ok");
    assert_eq!(proxy.targets(), vec!["db.example.test:8443".to_string()]);
    assert_eq!(upstream.seen()[0].request_line, "GET /ping HTTP/1.1");
}

#[cfg(unix)]
#[test]
fn an_https_proxy_whose_certificate_nobody_trusts_is_refused_before_anything_is_sent() {
    let upstream = Server::ok();
    let proxy = TlsTerminatingProxy::start_https_untrusted(upstream.port);
    let environment = variables(&[("https_proxy", format!("https://localhost:{}", proxy.port()))]);
    let client = Client::builder()
        .tls(
            TlsSettings::new()
                .with_ca_pem(proxy.ca_pem().as_bytes())
                .expect("authority"),
        )
        .environment_proxy_from(environment)
        .build()
        .expect("client");

    let error = client
        .get("https://db.example.test:8443/")
        .send()
        .expect_err("the proxy's certificate is not trusted for the proxy hop");

    assert!(error.is_connect(), "{error}");
    assert!(proxy.targets().is_empty());
    assert!(upstream.seen().is_empty());
}
