//! Strict egress for Redshift (C1'): only `verify-full` connects, whatever
//! form the connection takes, and a refusal happens before anything is dialled.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, FormValues};

use super::*;
use crate::RedshiftDriver;

fn profile(config: DbConfig, strict: Option<&str>) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("egress", config);
    if let Some(value) = strict {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            value.to_string(),
        )]));
    }
    profile
}

fn form(host: &str, port: u16, ssl_mode: Option<&str>) -> DbConfig {
    DbConfig::Redshift {
        use_uri: false,
        uri: None,
        host: host.to_string(),
        port,
        user: "awsuser".to_string(),
        database: "dev".to_string(),
        ssl_mode: ssl_mode.map(str::to_string),
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    }
}

fn uri(uri: &str) -> DbConfig {
    DbConfig::Redshift {
        use_uri: true,
        uri: Some(uri.to_string()),
        host: String::new(),
        port: 5439,
        user: String::new(),
        database: String::new(),
        ssl_mode: None,
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    }
}

/// A peer held for the whole attempt: it accepts every dial and closes it at
/// once, and counts them, so "nothing dialled" is observable and a connection
/// that was wrongly attempted fails fast instead of waiting on a silent peer.
struct Watched {
    port: u16,
    dials: Arc<AtomicUsize>,
    stopping: Arc<AtomicBool>,
}

impl Watched {
    fn new() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let port = listener.local_addr().expect("address").port();
        let dials = Arc::new(AtomicUsize::new(0));
        let stopping = Arc::new(AtomicBool::new(false));
        std::thread::spawn({
            let (dials, stopping) = (dials.clone(), stopping.clone());
            move || {
                while !stopping.load(Ordering::SeqCst) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            dials.fetch_add(1, Ordering::SeqCst);
                            drop(stream);
                        }
                        Err(_) => std::thread::sleep(std::time::Duration::from_millis(5)),
                    }
                }
            }
        });
        Self {
            port,
            dials,
            stopping,
        }
    }

    fn was_dialled(&self) -> bool {
        self.dials.load(Ordering::SeqCst) > 0
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
    }
}

fn refused_before_dialling(config: impl Fn(u16) -> DbConfig, expected_mode: &str) {
    let watched = Watched::new();
    let profile = profile(config(watched.port), Some("true"));

    let error = match RedshiftDriver::new().connect_with_secrets(&profile, None, None) {
        Ok(_) => panic!("{expected_mode}: strict egress must refuse"),
        Err(error) => error.to_string(),
    };

    assert!(error.contains("verify-full"), "{expected_mode}: {error}");
    assert!(error.contains(expected_mode), "{expected_mode}: {error}");
    assert!(
        !watched.was_dialled(),
        "{expected_mode}: nothing is dialled"
    );
}

#[test]
fn a_non_strict_profile_keeps_libpq_semantics_for_every_mode() {
    let policy = EgressTlsPolicy::default();
    for mode in ["disable", "allow", "prefer", "require", "verify-ca"] {
        assert_eq!(
            enforce_verified_tls(&policy, RedshiftSslMode::parse(mode), mode, "db.internal"),
            Ok(()),
            "the desktop default must not refuse {mode}"
        );
    }
}

#[test]
fn strict_accepts_verify_full_in_any_case_and_refuses_every_other_mode_naming_it() {
    let policy = EgressTlsPolicy { strict: true };
    for mode in ["verify-full", "VERIFY-FULL", "Verify-Full"] {
        assert_eq!(
            enforce_verified_tls(&policy, RedshiftSslMode::parse(mode), mode, "db.internal"),
            Ok(()),
            "{mode}"
        );
    }
    for mode in [
        "disable",
        "allow",
        "prefer",
        "require",
        "verify-ca",
        "verifyfull",
        "",
    ] {
        let refusal =
            enforce_verified_tls(&policy, RedshiftSslMode::parse(mode), mode, "db.internal")
                .expect_err(mode);
        assert_eq!(
            refusal.to_string(),
            format!(
                "strict egress requires sslmode=verify-full for host db.internal, but the \
                 connection uses '{mode}'"
            )
        );
    }
}

#[test]
fn strict_refuses_every_form_mode_but_verify_full_before_dialling() {
    for mode in ["disable", "allow", "prefer", "require", "verify-ca"] {
        refused_before_dialling(|port| form("127.0.0.1", port, Some(mode)), mode);
    }
}

#[test]
fn strict_refuses_a_profile_that_never_set_a_mode_as_prefer() {
    refused_before_dialling(|port| form("127.0.0.1", port, None), "prefer");
}

#[test]
fn strict_refuses_a_misspelled_mode_the_connect_path_would_read_as_prefer() {
    refused_before_dialling(
        |port| form("127.0.0.1", port, Some("verifyfull")),
        "verifyfull",
    );
}

#[test]
fn strict_refuses_every_uri_mode_but_verify_full_before_dialling() {
    // The connect path reads `allow` as `prefer`, and the message names the
    // mode the connection would really run.
    for (declared, read_as) in [
        ("disable", "disable"),
        ("allow", "prefer"),
        ("prefer", "prefer"),
        ("require", "require"),
        ("verify-ca", "verify-ca"),
    ] {
        refused_before_dialling(
            |port| {
                uri(&format!(
                    "redshift://awsuser@127.0.0.1:{port}/dev?sslmode={declared}"
                ))
            },
            read_as,
        );
    }
}

#[test]
fn strict_refuses_a_uri_that_declares_no_mode_as_prefer() {
    refused_before_dialling(
        |port| uri(&format!("postgresql://awsuser@127.0.0.1:{port}/dev")),
        "prefer",
    );
}

#[test]
fn strict_refuses_a_uri_mode_the_connect_path_would_read_as_prefer() {
    // The connect path reads the key `sslmode` in lower case only and strips
    // it in any case, so `SSLMODE=verify-full` would run as `prefer`.
    refused_before_dialling(
        |port| {
            uri(&format!(
                "redshift://awsuser@127.0.0.1:{port}/dev?SSLMODE=verify-full"
            ))
        },
        "prefer",
    );
}

#[test]
fn a_flag_that_is_neither_true_nor_false_refuses_the_connection() {
    let watched = Watched::new();
    let profile = profile(
        form("127.0.0.1", watched.port, Some("verify-full")),
        Some("yes"),
    );

    let error = match RedshiftDriver::new().connect_with_secrets(&profile, None, None) {
        Ok(_) => panic!("a flag that is not a boolean must refuse"),
        Err(error) => error.to_string(),
    };

    assert!(
        error.contains(&format!("'{STRICT_EGRESS_TLS_SETTING}'")) && error.contains("'yes'"),
        "{error}"
    );
    assert!(!watched.was_dialled());
}

#[test]
fn an_explicit_false_flag_is_the_desktop_default() {
    let policy =
        EgressTlsPolicy::from_profile(&profile(form("h", 1, None), Some("FALSE"))).expect("flag");
    assert!(!policy.strict);
    let policy =
        EgressTlsPolicy::from_profile(&profile(form("h", 1, None), Some("True"))).expect("flag");
    assert!(policy.strict);
}

#[test]
fn the_host_key_pin_key_is_the_one_every_driver_shares() {
    assert_eq!(SSH_HOST_KEY_PIN_SETTING, "ssh_host_key_pin");
    assert_eq!(STRICT_EGRESS_TLS_SETTING, "egress_tls");
}

#[test]
fn a_well_formed_pin_is_read_and_a_malformed_one_refuses_the_connection() {
    let mut with_pin = profile(form("h", 1, None), None);
    let pin = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    with_pin.connection_settings = Some(FormValues::from([(
        SSH_HOST_KEY_PIN_SETTING.to_string(),
        pin.to_string(),
    )]));
    assert_eq!(
        host_key_pin_from_profile(&with_pin).expect("pin"),
        Some(pin.to_string())
    );
    assert_eq!(
        host_key_pin_from_profile(&profile(form("h", 1, None), None)).expect("no pin"),
        None
    );

    with_pin.connection_settings = Some(FormValues::from([(
        SSH_HOST_KEY_PIN_SETTING.to_string(),
        "not-a-fingerprint".to_string(),
    )]));
    let error = match RedshiftDriver::new().connect_with_secrets(&with_pin, None, None) {
        Ok(_) => panic!("a malformed pin must refuse"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains(SSH_HOST_KEY_PIN_SETTING), "{error}");
}
