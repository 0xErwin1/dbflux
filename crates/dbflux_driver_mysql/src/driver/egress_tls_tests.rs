//! Egress TLS tests (C1'): the strict `VERIFY_IDENTITY`-only policy and the
//! bastion-loopback exception on the MySQL/MariaDB connect paths.

use super::egress_tls::{
    SSH_HOST_KEY_PIN_SETTING, STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING,
};
use crate::driver::MysqlDriver;
use crate::test_peer::HeldPeer;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, FormValues, SshAuthMethod,
    SshTunnelConfig,
};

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
fn strict_tunnel_profile(
    ssl_mode: &str,
    db_host: &str,
    exception: bool,
    ssh_port: u16,
) -> ConnectionProfile {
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
                port: ssh_port,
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
    let peer = HeldPeer::start();

    for mode in [
        "DISABLED",
        "PREFERRED",
        "REQUIRED",
        "VERIFY_CA",
        "SOMETHING_ELSE",
    ] {
        let message = connect_error(&strict_form_profile(mode, host, peer.port())).to_string();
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
    assert_eq!(peer.dials(), 0, "a refusal must not dial");
}

#[test]
fn strict_egress_accepts_verify_identity_and_proceeds_to_the_network() {
    let peer = HeldPeer::start();
    let error = connect_error(&strict_form_profile(
        "VERIFY_IDENTITY",
        "127.0.0.1",
        peer.port(),
    ));
    let message = error.to_string();
    assert!(
        !message.contains("strict egress"),
        "VERIFY_IDENTITY must pass the policy gate: {message}"
    );
    assert!(
        peer.dials() >= 1,
        "VERIFY_IDENTITY must proceed to the socket: {message}"
    );
}

#[test]
fn strict_egress_refuses_a_uri_profile_because_it_carries_no_tls() {
    let peer = HeldPeer::start();
    let uri = format!("mysql://user@127.0.0.1:{}/db", peer.port());
    let message = connect_error(&strict_uri_profile(&uri)).to_string();
    assert!(
        message.contains("VERIFY_IDENTITY") && message.contains("cannot configure TLS"),
        "a URI profile must be refused by the strict policy: {message}"
    );
    assert!(
        message.contains("127.0.0.1"),
        "the refusal must name the host: {message}"
    );
    assert_eq!(peer.dials(), 0, "a refusal must not dial");
}

#[test]
fn the_loopback_exception_is_only_taken_when_explicitly_requested() {
    let peer = HeldPeer::start();

    // Not requested: a loopback tunnel target still requires
    // VERIFY_IDENTITY, and the refusal happens before the tunnel is opened.
    let message = connect_error(&strict_tunnel_profile(
        "DISABLED",
        "127.0.0.1",
        false,
        peer.port(),
    ))
    .to_string();
    assert!(
        message.contains("ssl-mode=VERIFY_IDENTITY") && message.contains("'DISABLED'"),
        "a loopback target alone must not take the exception: {message}"
    );
    assert_eq!(
        peer.dials(),
        0,
        "the policy refusal must happen before the SSH dial"
    );

    // Requested, tunnel present, loopback target: the profile's mode is
    // honored and the connection proceeds to the SSH dial.
    let message = connect_error(&strict_tunnel_profile(
        "DISABLED",
        "127.0.0.1",
        true,
        peer.port(),
    ))
    .to_string();
    assert!(
        !message.contains("strict egress"),
        "no policy refusal may remain: {message}"
    );
    assert_eq!(
        peer.dials(),
        1,
        "the explicit exception must let the connection proceed to the SSH dial"
    );

    // Requested but the tunnel target is not the bastion's own loopback.
    let message = connect_error(&strict_tunnel_profile(
        "PREFERRED",
        "db.internal",
        true,
        peer.port(),
    ))
    .to_string();
    assert!(
        message.contains("ssl-mode=VERIFY_IDENTITY")
            && message.contains("db.internal is not the bastion's own loopback"),
        "a non-loopback target must keep the VERIFY_IDENTITY requirement: {message}"
    );
    assert_eq!(peer.dials(), 1, "the refusal must not dial");
}

#[test]
fn a_desktop_profile_without_the_strict_setting_keeps_its_configured_mode() {
    let peer = HeldPeer::start();
    let mut profile = strict_form_profile("PREFERRED", "127.0.0.1", peer.port());
    profile.connection_settings = None;

    let message = connect_error(&profile).to_string();
    assert!(
        !message.contains("strict egress"),
        "a desktop profile must never hit the strict policy: {message}"
    );
    assert!(
        peer.dials() >= 1,
        "PREFERRED keeps its configured behavior: {message}"
    );
}

// ---------------------------------------------------------------------------
// F13: the MySQL client cannot verify the database host through a tunnel
// ---------------------------------------------------------------------------

#[test]
fn strict_egress_through_a_tunnel_refuses_because_the_database_host_cannot_be_verified() {
    // The MySQL client verifies the address it dials, which through a tunnel
    // is the loopback listener: VERIFY_IDENTITY would verify 127.0.0.1, not
    // the database host. Strict egress refuses that combination, before the
    // tunnel is opened, unless the bastion-loopback exception applies.
    let peer = HeldPeer::start();
    for exception in [false, true] {
        let message = connect_error(&strict_tunnel_profile(
            "VERIFY_IDENTITY",
            "db.internal",
            exception,
            peer.port(),
        ))
        .to_string();
        assert!(
            message.contains("db.internal") && message.contains("cannot verify"),
            "the refusal must name the host it cannot verify (exception requested: {exception}): {message}"
        );
        assert!(
            message.contains("bastion's own loopback"),
            "the refusal must name the supported configuration: {message}"
        );
    }
    assert_eq!(
        peer.dials(),
        0,
        "the refusal must happen before the SSH dial"
    );
}

#[test]
fn the_loopback_exception_still_connects_through_a_tunnel_with_verify_identity() {
    let peer = HeldPeer::start();
    let message = connect_error(&strict_tunnel_profile(
        "VERIFY_IDENTITY",
        "127.0.0.1",
        true,
        peer.port(),
    ))
    .to_string();
    assert!(
        !message.contains("strict egress") && !message.contains("cannot verify"),
        "the exception must not refuse: {message}"
    );
    assert_eq!(peer.dials(), 1, "the connection must reach the SSH dial");
}

#[test]
fn a_desktop_tunnel_profile_keeps_verifying_through_the_loopback_listener() {
    let peer = HeldPeer::start();
    let mut profile = strict_tunnel_profile("VERIFY_IDENTITY", "db.internal", false, peer.port());
    profile.connection_settings = None;

    let message = connect_error(&profile).to_string();
    assert!(
        !message.contains("cannot verify") && !message.contains("strict egress"),
        "the desktop default must not change: {message}"
    );
    assert_eq!(peer.dials(), 1, "the connection must reach the SSH dial");
}

// ---------------------------------------------------------------------------
// F14: the flags are booleans
// ---------------------------------------------------------------------------

#[test]
fn the_flags_accept_true_and_false_in_any_case() {
    let peer = HeldPeer::start();
    for spelling in ["true", "TRUE", "True", "tRuE"] {
        let mut profile = strict_form_profile("PREFERRED", "127.0.0.1", peer.port());
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            spelling.to_string(),
        )]));
        let message = connect_error(&profile).to_string();
        assert!(
            message.contains("strict egress"),
            "{spelling} must opt in to the strict policy: {message}"
        );
    }
    assert_eq!(peer.dials(), 0, "the strict refusals must not dial");

    for spelling in ["false", "FALSE", "False"] {
        let mut profile = strict_form_profile("PREFERRED", "127.0.0.1", peer.port());
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            spelling.to_string(),
        )]));
        let message = connect_error(&profile).to_string();
        assert!(
            !message.contains("strict egress"),
            "{spelling} must stay non-strict: {message}"
        );
    }
    assert!(peer.dials() >= 3, "the non-strict connections must dial");
}

#[test]
fn a_flag_that_is_not_a_boolean_refuses_the_connection_naming_the_key_and_the_value() {
    let peer = HeldPeer::start();
    for key in [STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING] {
        for value in ["yes", "1", "on", "", " true", "true ", "ture", "enabled"] {
            let mut profile = strict_form_profile("VERIFY_IDENTITY", "127.0.0.1", peer.port());
            profile.connection_settings =
                Some(FormValues::from([(key.to_string(), value.to_string())]));

            let message = connect_error(&profile).to_string();
            assert!(
                message.contains(&format!("'{key}'")) && message.contains(&format!("'{value}'")),
                "the refusal must name the key and the value {value:?} of {key}: {message}"
            );
            assert!(
                message.contains("true") && message.contains("false"),
                "the refusal must say which values are accepted: {message}"
            );
        }
    }
    assert_eq!(
        peer.dials(),
        0,
        "a malformed flag must refuse before any dial"
    );
}

// ---------------------------------------------------------------------------
// Pinned bastion host key (F8 plumbing)
// ---------------------------------------------------------------------------

const VALID_PIN: &str = "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk";

fn with_pin(mut profile: ConnectionProfile, pin: &str) -> ConnectionProfile {
    profile
        .connection_settings
        .get_or_insert_with(FormValues::default)
        .insert(SSH_HOST_KEY_PIN_SETTING.to_string(), pin.to_string());
    profile
}

#[test]
fn a_malformed_host_key_pin_refuses_before_any_dial_naming_the_key() {
    let peer = HeldPeer::start();
    for pin in [
        "",
        "not-a-fingerprint",
        "SHA256:short",
        "MD5:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk",
        "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk=",
    ] {
        let profile = with_pin(
            strict_tunnel_profile("DISABLED", "127.0.0.1", true, peer.port()),
            pin,
        );
        let message = connect_error(&profile).to_string();
        assert!(
            message.contains(&format!("'{SSH_HOST_KEY_PIN_SETTING}'")),
            "the refusal must name the key for the pin {pin:?}: {message}"
        );
        assert!(
            message.contains("SHA256:"),
            "the refusal must say what a pin looks like: {message}"
        );
    }
    assert_eq!(
        peer.dials(),
        0,
        "a malformed pin must refuse before the SSH dial"
    );
}

#[test]
fn a_well_formed_host_key_pin_proceeds_to_the_ssh_dial() {
    let peer = HeldPeer::start();
    let profile = with_pin(
        strict_tunnel_profile("DISABLED", "127.0.0.1", true, peer.port()),
        VALID_PIN,
    );
    let message = connect_error(&profile).to_string();
    assert!(
        !message.contains(SSH_HOST_KEY_PIN_SETTING) && !message.contains("strict egress"),
        "a valid pin must pass the policy: {message}"
    );
    assert_eq!(peer.dials(), 1, "the connection must reach the SSH server");
}

#[test]
fn an_absent_host_key_pin_keeps_the_unpinned_ssh_dial() {
    let peer = HeldPeer::start();
    let profile = strict_tunnel_profile("DISABLED", "127.0.0.1", true, peer.port());
    let message = connect_error(&profile).to_string();
    assert!(
        !message.contains(SSH_HOST_KEY_PIN_SETTING),
        "no pin must keep today's behavior: {message}"
    );
    assert_eq!(peer.dials(), 1, "the connection must reach the SSH server");
}

#[test]
fn the_loopback_exception_rejects_near_loopback_spellings_before_any_dial() {
    let peer = HeldPeer::start();
    for host in ["[::1]", "127.0.0.2", "localhost.", "0.0.0.0", " 127.0.0.1"] {
        let message =
            connect_error(&strict_tunnel_profile("DISABLED", host, true, peer.port())).to_string();
        assert!(
            message.contains("not the bastion's own loopback"),
            "{host}: {message}"
        );
    }
    assert_eq!(peer.dials(), 0);
}
