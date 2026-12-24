mod client;
mod guard;
mod loader;

use dbflux_core::{ConnectionProfile, DbConfig, FormValues};

use super::{AwsEgress, STRICT_EGRESS_TLS_SETTING};

fn profile_with(setting: Option<&str>) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "table",
        DbConfig::DynamoDB {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        },
    );
    if let Some(value) = setting {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            value.to_string(),
        )]));
    }
    profile
}

#[test]
fn a_profile_without_the_setting_keeps_the_desktop_behavior() {
    let egress = AwsEgress::from_profile(&profile_with(None)).expect("policy");
    assert!(!egress.is_strict());
    assert!(egress.http_client().expect("client").is_none());
}

#[test]
fn the_setting_turns_strict_egress_on_in_any_case() {
    for value in ["true", "TRUE", "True"] {
        let egress = AwsEgress::from_profile(&profile_with(Some(value))).expect("policy");
        assert!(egress.is_strict(), "{value}");
        assert!(egress.http_client().expect("client").is_some(), "{value}");
    }
    let egress = AwsEgress::from_profile(&profile_with(Some("false"))).expect("policy");
    assert!(!egress.is_strict());
}

#[test]
fn any_other_spelling_of_the_setting_refuses_the_connection() {
    let error = AwsEgress::from_profile(&profile_with(Some("yes")))
        .err()
        .expect("a malformed flag must not leave the profile non-strict");
    let message = error.to_string();
    assert!(message.contains(STRICT_EGRESS_TLS_SETTING), "{message}");
    assert!(message.contains("'yes'"), "{message}");
}

#[test]
fn the_setting_key_is_the_one_the_other_drivers_use() {
    assert_eq!(STRICT_EGRESS_TLS_SETTING, "egress_tls");
}

#[test]
fn the_desktop_accepts_every_endpoint_it_always_did() {
    let desktop = AwsEgress::desktop();
    for endpoint in [
        "http://localhost:4566",
        "http://127.0.0.1:8000",
        "https://10.0.0.5",
    ] {
        desktop
            .check_endpoint(Some(endpoint))
            .unwrap_or_else(|error| panic!("{endpoint}: {error}"));
    }
}

#[test]
fn strict_egress_checks_the_profile_endpoint() {
    let strict = AwsEgress::strict();
    strict.check_endpoint(None).expect("no endpoint is fine");
    strict
        .check_endpoint(Some("https://dynamodb.eu-west-1.amazonaws.com"))
        .expect("a service host name is fine");
    let error = strict
        .check_endpoint(Some("http://localhost:4566"))
        .expect_err("plain http to localhost");
    assert!(error.to_string().contains("https"), "{error}");
}

/// The hop of a daemon in relaxed mode, never dialled here.
struct RelaxedHop;

impl dbflux_core::StreamDialer for RelaxedHop {
    fn dial(
        &self,
        _host: &str,
        _port: u16,
    ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
        Err(dbflux_core::DbError::connection_failed("never dialled"))
    }

    fn route(&self) -> dbflux_core::TransportRoute {
        dbflux_core::TransportRoute {
            kind: dbflux_core::TransportKind::Proxy,
            via: "test".to_string(),
        }
    }

    fn requires_verified_tls(&self) -> bool {
        false
    }
}

#[test]
fn a_relaxed_daemon_still_refuses_metadata_addresses_and_userinfo() {
    let relaxed = AwsEgress::through(std::sync::Arc::new(RelaxedHop));

    for endpoint in [
        "http://169.254.169.254",
        "https://169.254.170.2/v2/credentials",
        "http://2852039166",
        "http://0xA9FEA9FE",
        "http://0251.0376.0251.0376",
        "http://169.254.43518",
        "http://169.254.169.254.:80",
        "http://[fe80::1]:4566",
        "http://[febf::1]",
        "http://[::ffff:169.254.169.254]",
        "http://[fd00:ec2::254]",
        "http://user:secret@localhost:4566",
        "https://user@service.example.com",
    ] {
        let error = relaxed.check_endpoint(Some(endpoint)).expect_err(endpoint);
        assert!(!error.to_string().contains("secret"), "{error}");
    }
    for endpoint in [
        "http://localhost:4566",
        "http://127.0.0.1:8000",
        "https://10.0.0.5",
        "http://[::1]:9000",
        "http://169.253.0.1",
        "http://[fec0::1]",
        "http://minio.internal:9000",
    ] {
        relaxed
            .check_endpoint(Some(endpoint))
            .unwrap_or_else(|error| panic!("{endpoint}: {error}"));
    }
}
