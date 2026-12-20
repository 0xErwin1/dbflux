//! Strict egress for SQL Server (C1'): only encryption with a verified
//! certificate connects, whatever form the connection takes, and a refusal
//! happens before anything is dialled.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, FormValues};

use super::*;
use crate::MssqlDriver;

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

fn form(host: &str, port: u16, ssl_mode: &str, trust: bool) -> DbConfig {
    DbConfig::SqlServer {
        use_uri: false,
        uri: None,
        host: host.to_string(),
        port,
        user: "sa".to_string(),
        database: None,
        instance: None,
        ssl_mode: Some(ssl_mode.to_string()),
        trust_server_certificate: trust,
        ssl_root_cert_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    }
}

fn uri(uri: &str) -> DbConfig {
    DbConfig::SqlServer {
        use_uri: true,
        uri: Some(uri.to_string()),
        host: String::new(),
        port: 1433,
        user: String::new(),
        database: None,
        instance: None,
        // What the connection form stores for a URI profile: the URI is the
        // truth, and these fields say nothing about it.
        ssl_mode: Some("on".to_string()),
        trust_server_certificate: true,
        ssl_root_cert_path: None,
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

fn refused_before_dialling(config: impl Fn(u16) -> DbConfig, expected: &[&str]) {
    let watched = Watched::new();
    let profile = profile(config(watched.port), Some("true"));

    let error = match MssqlDriver::new().connect_with_secrets(&profile, None, None) {
        Ok(_) => panic!("{expected:?}: strict egress must refuse"),
        Err(error) => error.to_string(),
    };

    for text in expected {
        assert!(error.contains(text), "{expected:?}: {error}");
    }
    assert!(!watched.was_dialled(), "{expected:?}: nothing is dialled");
}

#[test]
fn a_non_strict_profile_keeps_the_desktop_modes() {
    let policy = EgressTlsPolicy::default();
    for (mode, trust) in [
        ("off", true),
        ("on", true),
        ("required", false),
        ("disabled", true),
    ] {
        assert_eq!(
            enforce_verified_form(&policy, mode, trust, "db.internal"),
            Ok(()),
            "{mode}"
        );
    }
    assert_eq!(
        enforce_verified_uri(&policy, "Server=db;Encrypt=false"),
        Ok(())
    );
}

#[test]
fn strict_accepts_required_with_the_certificate_verified() {
    let policy = EgressTlsPolicy { strict: true };
    assert_eq!(
        enforce_verified_form(&policy, "required", false, "db.internal"),
        Ok(())
    );
    for uri in [
        "sqlserver://sa:pw@db.internal:1433/master?encrypt=required",
        "mssql://sa:pw@db.internal/master?encrypt=strict",
        "sqlserver://sa:pw@db.internal/master?encrypt=required&trust=false",
    ] {
        assert_eq!(enforce_verified_uri(&policy, uri), Ok(()), "{uri}");
    }
}

#[test]
fn strict_refuses_every_form_mode_but_required_naming_it() {
    let policy = EgressTlsPolicy { strict: true };
    for mode in [
        "off", "disabled", "on", "Required", "REQUIRED", "strict", "",
    ] {
        let refusal = enforce_verified_form(&policy, mode, false, "db.internal").expect_err(mode);
        assert_eq!(
            refusal.to_string(),
            format!(
                "strict egress requires ssl_mode=required (encryption with the server \
                 certificate verified) for host db.internal, but the connection uses '{mode}'"
            )
        );
    }
}

#[test]
fn strict_refuses_required_that_still_trusts_the_certificate() {
    let policy = EgressTlsPolicy { strict: true };
    let refusal =
        enforce_verified_form(&policy, "required", true, "db.internal").expect_err("trust");
    assert!(
        refusal.to_string().contains("without verifying it"),
        "{refusal}"
    );
}

#[test]
fn strict_refuses_every_form_that_does_not_verify_before_dialling() {
    for mode in ["off", "disabled", "on"] {
        refused_before_dialling(
            |port| form("127.0.0.1", port, mode, mode != "required"),
            &["ssl_mode=required", &format!("'{mode}'")],
        );
    }
    refused_before_dialling(
        |port| form("127.0.0.1", port, "required", true),
        &["without verifying it", "trust_server_certificate"],
    );
}

#[test]
fn strict_refuses_a_url_that_does_not_verify_before_dialling() {
    // A URL that sets no `encrypt` runs as `on`, and a profile's own fields
    // ("on", trust) do not speak for a URL.
    refused_before_dialling(
        |port| uri(&format!("sqlserver://sa:pw@127.0.0.1:{port}/master")),
        &["ssl_mode=required", "'on'"],
    );
    for (query, expected) in [
        ("encrypt=off", "'off'"),
        ("encrypt=false", "'off'"),
        ("encrypt=on", "'on'"),
        ("encrypt=true", "'on'"),
    ] {
        refused_before_dialling(
            |port| uri(&format!("mssql://sa:pw@127.0.0.1:{port}/master?{query}")),
            &["ssl_mode=required", expected],
        );
    }
}

#[test]
fn strict_refuses_a_url_that_forces_the_certificate_trusted() {
    for trust in [
        "trust=true",
        "trustservercertificate=true",
        "trust_server_certificate=1",
    ] {
        refused_before_dialling(
            |port| {
                uri(&format!(
                    "sqlserver://sa:pw@127.0.0.1:{port}/master?encrypt=required&{trust}"
                ))
            },
            &["without verifying it", "trust parameter"],
        );
    }
}

#[test]
fn strict_reads_a_url_the_way_the_connection_does_when_the_password_holds_a_query() {
    // The connect path takes the credentials up to the last `@`, so a password
    // that carries `?encrypt=required` is not the query.
    refused_before_dialling(
        |port| {
            uri(&format!(
                "sqlserver://sa:pw?encrypt=required@127.0.0.1:{port}/master"
            ))
        },
        &["ssl_mode=required"],
    );
}

#[test]
fn strict_refuses_ado_and_jdbc_strings_it_cannot_read_back() {
    for string in [
        "Server=127.0.0.1,1433;User Id=sa;Password=pw;Encrypt=true;TrustServerCertificate=false",
        "jdbc:sqlserver://127.0.0.1:1433;user=sa;password=pw;encrypt=true",
    ] {
        refused_before_dialling(|_| uri(string), &["sqlserver:// or mssql:// URL"]);
    }
}

#[test]
fn a_flag_that_is_neither_true_nor_false_refuses_the_connection() {
    let watched = Watched::new();
    let profile = profile(
        form("127.0.0.1", watched.port, "required", false),
        Some("yes"),
    );

    let error = match MssqlDriver::new().connect_with_secrets(&profile, None, None) {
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
fn the_settings_keys_are_the_ones_every_driver_shares() {
    assert_eq!(STRICT_EGRESS_TLS_SETTING, "egress_tls");
    assert_eq!(SSH_HOST_KEY_PIN_SETTING, "ssh_host_key_pin");
}

#[test]
fn a_well_formed_pin_is_read_and_a_malformed_one_refuses_the_connection() {
    let mut with_pin = profile(form("h", 1, "required", false), None);
    let pin = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    with_pin.connection_settings = Some(FormValues::from([(
        SSH_HOST_KEY_PIN_SETTING.to_string(),
        pin.to_string(),
    )]));
    assert_eq!(
        host_key_pin_from_profile(&with_pin).expect("pin"),
        Some(pin.to_string())
    );

    with_pin.connection_settings = Some(FormValues::from([(
        SSH_HOST_KEY_PIN_SETTING.to_string(),
        "not-a-fingerprint".to_string(),
    )]));
    let error = match MssqlDriver::new().connect_with_secrets(&with_pin, None, None) {
        Ok(_) => panic!("a malformed pin must refuse"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains(SSH_HOST_KEY_PIN_SETTING), "{error}");
}
