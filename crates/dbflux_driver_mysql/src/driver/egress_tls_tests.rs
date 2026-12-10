//! Egress TLS tests (C1'): the strict `VERIFY_IDENTITY`-only policy and the
//! bastion-loopback exception on the MySQL/MariaDB connect paths.

use super::egress_tls::{STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING};
use crate::driver::MysqlDriver;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, FormValues, SshAuthMethod,
    SshTunnelConfig,
};

fn closed_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    listener.local_addr().expect("bound address").port()
}

/// A profile over the form path with the strict egress setting.
fn strict_form_profile(ssl_mode: &str, host: &str, port: u16) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "egress",
        DbConfig::MySQL {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port,
            user: "testuser".to_string(),
            database: Some("testdb".to_string()),
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.connection_settings = Some(FormValues::from([(
        STRICT_EGRESS_TLS_SETTING.to_string(),
        "true".to_string(),
    )]));
    profile
}

fn strict_uri_profile(uri: &str) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "egress-uri",
        DbConfig::MySQL {
            use_uri: true,
            uri: Some(uri.to_string()),
            host: String::new(),
            port: 3306,
            user: String::new(),
            database: None,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.connection_settings = Some(FormValues::from([(
        STRICT_EGRESS_TLS_SETTING.to_string(),
        "true".to_string(),
    )]));
    profile
}

/// A strict profile whose connection goes through an SSH tunnel, with an
/// optional bastion-loopback exception request.
fn strict_tunnel_profile(ssl_mode: &str, db_host: &str, exception: bool) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "egress-tunnel",
        DbConfig::MySQL {
            use_uri: false,
            uri: None,
            host: db_host.to_string(),
            port: 3306,
            user: "testuser".to_string(),
            database: Some("testdb".to_string()),
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: Some(SshTunnelConfig {
                host: "127.0.0.1".to_string(),
                port: closed_port(),
                user: "tunnel".to_string(),
                auth_method: SshAuthMethod::Password,
                ssh_config_host: None,
            }),
            ssh_tunnel_profile_id: None,
        },
    );
    let mut settings = vec![(STRICT_EGRESS_TLS_SETTING.to_string(), "true".to_string())];
    if exception {
        settings.push((
            TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
            "true".to_string(),
        ));
    }
    profile.connection_settings = Some(settings.into_iter().collect());
    profile
}

fn connect_error(profile: &ConnectionProfile) -> DbError {
    match MysqlDriver::new(DbKind::MySQL).connect(profile) {
        Ok(_) => panic!("nothing accepts this profile, connect must fail"),
        Err(error) => error,
    }
}

#[test]
fn strict_egress_refuses_the_modes_that_do_not_verify_the_hostname() {
    let host = "db.internal.example";
    let port = closed_port();

    for mode in [
        "DISABLED",
        "PREFERRED",
        "REQUIRED",
        "VERIFY_CA",
        "SOMETHING_ELSE",
    ] {
        let message = connect_error(&strict_form_profile(mode, host, port)).to_string();
        assert!(
            message.contains("ssl-mode=VERIFY_IDENTITY"),
            "{mode} must be refused by the strict policy: {message}"
        );
        assert!(
            message.contains(host),
            "the refusal must name the host: {message}"
        );
        assert!(
            message.contains(&format!("'{mode}'")),
            "the refusal must name the mode: {message}"
        );
    }
}

#[test]
fn strict_egress_accepts_verify_identity_and_proceeds_to_the_network() {
    let error = connect_error(&strict_form_profile(
        "VERIFY_IDENTITY",
        "127.0.0.1",
        closed_port(),
    ));
    let message = error.to_string();
    assert!(
        !message.contains("strict egress"),
        "VERIFY_IDENTITY must pass the policy gate: {message}"
    );
    assert!(
        message.contains("Connection refused"),
        "VERIFY_IDENTITY must proceed to the socket: {message}"
    );
}

#[test]
fn strict_egress_refuses_a_uri_profile_because_it_carries_no_tls() {
    let port = closed_port();
    let uri = format!("mysql://user@127.0.0.1:{port}/db");
    let message = connect_error(&strict_uri_profile(&uri)).to_string();
    assert!(
        message.contains("VERIFY_IDENTITY") && message.contains("cannot configure TLS"),
        "a URI profile must be refused by the strict policy: {message}"
    );
    assert!(
        message.contains("127.0.0.1"),
        "the refusal must name the host: {message}"
    );
}

#[test]
fn the_loopback_exception_is_only_taken_when_explicitly_requested() {
    // Not requested: a loopback tunnel target still requires
    // VERIFY_IDENTITY, and the refusal happens before the tunnel is opened.
    let message = connect_error(&strict_tunnel_profile("DISABLED", "127.0.0.1", false)).to_string();
    assert!(
        message.contains("ssl-mode=VERIFY_IDENTITY") && message.contains("'DISABLED'"),
        "a loopback target alone must not take the exception: {message}"
    );
    assert!(
        !message.contains("Failed to connect to SSH server"),
        "the policy refusal must happen before the SSH dial: {message}"
    );

    // Requested, tunnel present, loopback target: the profile's mode is
    // honored and the connection proceeds to the SSH dial.
    let message = connect_error(&strict_tunnel_profile("DISABLED", "127.0.0.1", true)).to_string();
    assert!(
        message.contains("Failed to connect to SSH server"),
        "the explicit exception must let the connection proceed to the SSH dial: {message}"
    );
    assert!(
        !message.contains("strict egress"),
        "no policy refusal may remain: {message}"
    );

    // Requested but the tunnel target is not the bastion's own loopback.
    let message =
        connect_error(&strict_tunnel_profile("PREFERRED", "db.internal", true)).to_string();
    assert!(
        message.contains("ssl-mode=VERIFY_IDENTITY")
            && message.contains("db.internal is not the bastion's own loopback"),
        "a non-loopback target must keep the VERIFY_IDENTITY requirement: {message}"
    );
}

#[test]
fn strict_egress_through_a_tunnel_requires_verify_identity_and_proceeds_when_set() {
    // VERIFY_IDENTITY through a tunnel passes the gate and proceeds to the
    // SSH dial (which fails here because the tunnel port is closed).
    let message = connect_error(&strict_tunnel_profile(
        "VERIFY_IDENTITY",
        "db.internal",
        false,
    ))
    .to_string();
    assert!(
        message.contains("Failed to connect to SSH server"),
        "VERIFY_IDENTITY must pass the policy gate and reach the SSH dial: {message}"
    );
    assert!(
        !message.contains("strict egress"),
        "no policy refusal may remain: {message}"
    );
}

#[test]
fn a_desktop_profile_without_the_strict_setting_keeps_its_configured_mode() {
    let mut profile = strict_form_profile("PREFERRED", "127.0.0.1", closed_port());
    profile.connection_settings = None;

    let message = connect_error(&profile).to_string();
    assert!(
        !message.contains("strict egress"),
        "a desktop profile must never hit the strict policy: {message}"
    );
    assert!(
        message.contains("Connection refused"),
        "PREFERRED keeps its configured behavior: {message}"
    );
}
