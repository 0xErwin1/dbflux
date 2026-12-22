use dbflux_core::secrecy::SecretString;
use dbflux_core::{DbDriver, DbError, DriverCapabilities};
use dbflux_egress_http::testing::{FailingDialer, TlsHop};
use std::sync::Arc;

use super::profile;
use crate::TursoDriver;
use crate::driver::METADATA;
use crate::hrana::testing::{HOST, answer, body_of, header_of, hop, scripted, serve_plain};

fn pong() -> crate::hrana::testing::Reply {
    answer(None, &[crate::hrana::testing::select_one_row()], true)
}

fn pong_body() -> String {
    crate::hrana::testing::body_of_bytes(&pong())
}

#[test]
fn the_driver_takes_a_provided_stream_and_names_its_gate() {
    assert!(
        METADATA
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    );
    assert_eq!(crate::STRICT_EGRESS_TLS_SETTING, "egress_tls");
}

#[test]
fn a_strict_profile_refuses_http_even_on_loopback_before_anything_is_sent() {
    let (url, received) = serve_plain(vec![pong_body()]);

    let error = TursoDriver::new()
        .connect_with_secrets(&profile(&url, Some("true")), None, None)
        .err()
        .expect("strict egress refuses http");

    assert!(error.to_string().contains("https://"), "{error}");
    assert!(received.lock().unwrap().is_empty(), "nothing was sent");
}

#[test]
fn a_strict_profile_refuses_http_when_the_connection_is_only_tested() {
    let (url, received) = serve_plain(vec![pong_body()]);

    let error = TursoDriver::new()
        .test_connection(&profile(&url, Some("true")))
        .expect_err("the test is as strict as the connection");

    assert!(error.to_string().contains("https://"), "{error}");
    assert!(received.lock().unwrap().is_empty());
}

#[test]
fn a_flag_that_is_not_a_boolean_refuses_the_connection() {
    let (url, received) = serve_plain(vec![pong_body()]);

    let error = TursoDriver::new()
        .connect_with_secrets(&profile(&url, Some("on")), None, None)
        .err()
        .expect("an unreadable flag does not leave the gate open");

    assert!(matches!(error, DbError::InvalidProfile(_)), "{error:?}");
    assert!(received.lock().unwrap().is_empty());
}

#[test]
fn a_desktop_profile_keeps_connecting_over_http() {
    for setting in [None, Some("false")] {
        let (url, received) = serve_plain(vec![pong_body()]);

        TursoDriver::new()
            .connect_with_secrets(&profile(&url, setting), None, None)
            .unwrap_or_else(|error| panic!("{setting:?}: {error}"));

        assert_eq!(received.lock().unwrap().len(), 1, "{setting:?}");
    }
}

#[test]
fn a_hop_connects_over_verified_tls_to_the_real_host_and_pings() {
    let hop = hop(vec![pong()]);

    let connection = TursoDriver::new()
        .connect_with_transport(
            &profile(&format!("libsql://{HOST}"), None),
            Some(&SecretString::from(" tok ")),
            None,
            hop.dialer.clone(),
        )
        .expect("connects");
    drop(connection);

    assert_eq!(hop.dialed(), vec![(HOST.to_string(), 443)]);
    assert_eq!(hop.server_names(), vec![Some(HOST.to_string())]);
    let request = &hop.requests()[0];
    assert_eq!(request.path, "/v3/pipeline");
    assert_eq!(header_of(request, "authorization"), Some("Bearer tok"));
    assert_eq!(
        body_of(request)["requests"][0]["batch"]["steps"][0]["stmt"]["sql"],
        "SELECT 1"
    );
}

#[test]
fn a_hop_makes_the_connection_strict_whatever_the_profile_says() {
    let hop = hop(vec![pong()]);

    let error = TursoDriver::new()
        .connect_with_transport(
            &profile("http://127.0.0.1:8080", Some("false")),
            None,
            None,
            hop.dialer.clone(),
        )
        .err()
        .expect("a hop is strict");

    assert!(error.to_string().contains("https://"), "{error}");
    assert!(hop.dialed().is_empty());
}

#[test]
fn a_certificate_nobody_trusts_is_refused_on_connect_and_the_token_never_leaves() {
    let hop = TlsHop::untrusted(&[HOST], scripted(vec![pong()]));

    let error = TursoDriver::new()
        .connect_with_transport(
            &profile(&format!("libsql://{HOST}"), None),
            Some(&SecretString::from("secret-token")),
            None,
            hop.dialer.clone(),
        )
        .err()
        .expect("the certificate does not verify");

    assert!(matches!(error, DbError::ConnectionFailed(_)), "{error:?}");
    assert!(
        error.to_string().to_lowercase().contains("certificate"),
        "{error}"
    );
    assert!(hop.requests().is_empty());
}

#[test]
fn a_certificate_for_another_host_is_refused_on_connect() {
    let hop = TlsHop::trusted(&["other.example.test"], scripted(vec![pong()]));

    let error = TursoDriver::new()
        .connect_with_transport(
            &profile(&format!("libsql://{HOST}"), None),
            None,
            None,
            hop.dialer.clone(),
        )
        .err()
        .expect("the certificate names another host");

    assert!(
        error.to_string().to_lowercase().contains("certificate"),
        "{error}"
    );
    assert_eq!(hop.server_names(), vec![Some(HOST.to_string())]);
    assert!(hop.requests().is_empty());
}

#[test]
fn a_hop_that_cannot_open_a_channel_is_a_connection_error_with_its_reason() {
    let error = TursoDriver::new()
        .connect_with_transport(
            &profile(&format!("libsql://{HOST}"), None),
            None,
            None,
            Arc::new(FailingDialer),
        )
        .err()
        .expect("the hop refuses");

    assert!(matches!(error, DbError::ConnectionFailed(_)), "{error:?}");
    assert!(
        error
            .to_string()
            .contains("the bastion refused the channel"),
        "{error}"
    );
}

#[test]
fn a_server_that_answers_401_is_an_auth_failure_on_connect() {
    let hop = hop(vec![crate::hrana::testing::Reply::status(
        401,
        r#"{"error":"Unauthorized: invalid token"}"#,
    )]);

    let error = TursoDriver::new()
        .connect_with_transport(
            &profile(&format!("libsql://{HOST}"), None),
            Some(&SecretString::from("bad")),
            None,
            hop.dialer.clone(),
        )
        .err()
        .expect("the server refuses the token");

    assert!(matches!(error, DbError::AuthFailed(_)), "{error:?}");
}

#[test]
fn a_port_that_contains_401_is_not_taken_for_an_auth_failure() {
    let error = TursoDriver::new()
        .connect_with_transport(
            &profile("libsql://db.example.test:4013", None),
            None,
            None,
            Arc::new(FailingDialer),
        )
        .err()
        .expect("the hop refuses");

    assert!(matches!(error, DbError::ConnectionFailed(_)), "{error:?}");
}
