//! The daemon serves the Supabase identity with the PostgreSQL egress rules:
//! the same strict setting hardens it, and transaction mode is refused in
//! either mode before any hop is opened.

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig, DbDriver};

use crate::daemon::egress::{check_available, check_served, harden_profile};

const STRICT_KEY: &str = dbflux_driver_postgres::driver::STRICT_EGRESS_TLS_SETTING;
const TRANSACTION_PORT: u16 = dbflux_driver_postgres::driver::TRANSACTION_POOLER_PORT;

fn supabase(host: &str, port: u16) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "supabase",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port,
            user: "postgres.abcdefghijklmnop".to_string(),
            database: "postgres".to_string(),
            ssl_mode: Some("verify-full".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.driver_id = Some("supabase".to_string());
    profile
}

fn drivers() -> HashMap<String, Arc<dyn DbDriver>> {
    HashMap::from([(
        "supabase".to_string(),
        Arc::new(dbflux_driver_postgres::driver::SupabaseDriver::new()) as Arc<dyn DbDriver>,
    )])
}

#[test]
fn strict_mode_hardens_a_supabase_profile_with_the_postgres_setting() {
    let mut profile = supabase("aws-0-us-east-1.pooler.supabase.com", 5432);

    harden_profile(&mut profile).expect("a session-mode Supabase profile is served");

    let settings = profile.connection_settings.as_ref().expect("settings");
    assert_eq!(settings.get(STRICT_KEY).map(String::as_str), Some("true"));
}

#[test]
fn relaxed_mode_serves_session_mode_and_refuses_transaction_mode() {
    let drivers = drivers();

    check_served(
        &drivers,
        &supabase("db.abcdefghijklmnop.supabase.co", 5432),
        DaemonEgressMode::Relaxed,
    )
    .expect("a direct Supabase profile is served in relaxed mode");
    check_served(
        &drivers,
        &supabase("aws-0-us-east-1.pooler.supabase.com", 5432),
        DaemonEgressMode::Relaxed,
    )
    .expect("a session-mode Supabase profile is served in relaxed mode");

    let refusal = check_served(
        &drivers,
        &supabase("aws-0-us-east-1.pooler.supabase.com", TRANSACTION_PORT),
        DaemonEgressMode::Relaxed,
    )
    .expect_err("transaction mode is refused");
    for expected in ["6543", "transaction", "5432", "session"] {
        assert!(
            refusal.contains(expected),
            "the refusal names '{expected}' so the operator can act: {refusal}"
        );
    }
}

#[test]
fn a_transaction_mode_profile_is_available_to_strict_egress_and_left_to_the_driver() {
    // Egress-wise the profile is gated like PostgreSQL; the refusal happens
    // when the driver connects, before any hop is dialed.
    check_available(&supabase(
        "db.abcdefghijklmnop.supabase.co",
        TRANSACTION_PORT,
    ))
    .expect("the strict egress rule only decides TLS");
}

#[test]
fn a_refusal_of_an_ungated_driver_names_supabase_among_the_gated_ones() {
    // Only the driver id decides: SQLite is built without a gate.
    let mut profile = supabase("db.abcdefghijklmnop.supabase.co", 5432);
    profile.driver_id = Some("sqlite".to_string());

    let refusal = check_available(&profile)
        .expect_err("SQLite has no gate")
        .to_string();
    assert!(
        refusal.contains("supabase"),
        "the message lists the gated drivers: {refusal}"
    );
}
