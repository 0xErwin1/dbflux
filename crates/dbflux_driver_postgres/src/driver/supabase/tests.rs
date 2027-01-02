//! The Supabase identity: its own metadata and form over the PostgreSQL
//! implementation, verified TLS by default, and the transaction pooler
//! refused before any dial.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_core::{
    ConnectionProfile, DaemonEgressMode, DatabaseCategory, DbConfig, DbDriver, DbError,
    DeploymentClass, FormValues, Icon, ProvidedStream, QueryLanguage, StreamDialer, TransportRoute,
};

use super::{SUPABASE_FORM, SupabaseDriver, supabase_config};
use crate::driver::{METADATA, POSTGRES_FORM, PostgresDriver, STRICT_EGRESS_TLS_SETTING};
use crate::test_peer::HeldPeer;

const DIRECT_HOST: &str = "db.abcdefghijklmnop.supabase.co";
const SESSION_HOST: &str = "aws-0-us-east-1.pooler.supabase.com";
const SESSION_USER: &str = "postgres.abcdefghijklmnop";

/// A loopback address of its own, so a listener on the fixed pooler port does
/// not meet the tests that expect nothing on 127.0.0.1:6543. Only Linux
/// answers on all of 127.0.0.0/8 without setup.
const POOLER_ADDRESS: &str = "127.0.0.2";

fn form_values(host: &str, port: &str, user: &str) -> FormValues {
    [
        ("use_uri", ""),
        ("host", host),
        ("port", port),
        ("user", user),
        ("database", "postgres"),
        ("password", "secret"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect()
}

fn uri_values(uri: &str) -> FormValues {
    [
        ("use_uri", "true"),
        ("uri", uri),
        ("host", ""),
        ("port", ""),
        ("user", ""),
        ("database", ""),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect()
}

fn form_profile(host: &str, port: u16, user: &str) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "supabase",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port,
            user: user.to_string(),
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

fn uri_profile(uri: &str, strict: bool) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "supabase-uri",
        DbConfig::Postgres {
            use_uri: true,
            uri: Some(uri.to_string()),
            host: String::new(),
            port: 5432,
            user: String::new(),
            database: String::new(),
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    profile.driver_id = Some("supabase".to_string());
    if strict {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            "true".to_string(),
        )]));
    }
    profile
}

fn connect_error(driver: &impl DbDriver, profile: &ConnectionProfile) -> DbError {
    failure(
        driver.connect(profile),
        "nothing accepts this profile, connect must fail",
    )
}

/// The error of a call that must fail, or the panic naming what it returned.
fn failure<T>(result: Result<T, DbError>, what: &str) -> DbError {
    match result {
        Ok(_) => panic!("{what}"),
        Err(error) => error,
    }
}

/// A dialer that counts the streams it is asked for and provides none.
struct CountingDialer(AtomicUsize);

impl StreamDialer for CountingDialer {
    fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(DbError::ConnectionFailed("no stream in this test".into()))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: dbflux_core::TransportKind::Direct,
            via: String::new(),
        }
    }
}

fn field_default(form: &dbflux_core::DriverFormDef, id: &str) -> Option<String> {
    form.field(id).map(|field| field.default_value.clone())
}

// ---------------------------------------------------------------------------
// Identity and form
// ---------------------------------------------------------------------------

#[test]
fn supabase_is_its_own_identity_over_the_postgres_capabilities() {
    let driver = SupabaseDriver::new();

    assert_eq!(driver.metadata().id, "supabase");
    assert_eq!(driver.display_name(), "Supabase");
    assert_eq!(driver.metadata().category, DatabaseCategory::Relational);
    assert_eq!(driver.metadata().query_language, QueryLanguage::Sql);
    assert_eq!(
        driver.metadata().deployment_class,
        Some(DeploymentClass::CloudManaged)
    );
    assert_eq!(driver.metadata().default_port, Some(5432));
    assert_eq!(driver.metadata().uri_scheme, "postgresql");
    assert_eq!(driver.metadata().capabilities, METADATA.capabilities);
    assert_eq!(driver.metadata().ssl_modes, METADATA.ssl_modes);
    assert_eq!(driver.metadata().icon, Icon::Supabase);
    assert_eq!(driver.driver_key(), "builtin:supabase");
    assert_eq!(driver.kind(), dbflux_core::DbKind::Postgres);

    let postgres = PostgresDriver::new();
    assert_eq!(postgres.metadata().id, "postgres");
    assert_eq!(postgres.display_name(), "PostgreSQL");
    assert_eq!(postgres.driver_key(), "builtin:postgres");
}

#[test]
fn supabase_form_keeps_the_postgres_fields_with_supabase_defaults() {
    let form = &*SUPABASE_FORM;

    assert_eq!(field_default(form, "host"), Some(String::new()));
    assert_eq!(
        form.field("host").map(|field| field.placeholder.as_str()),
        Some("db.<project-ref>.supabase.co")
    );
    assert_eq!(field_default(form, "port"), Some("5432".to_string()));
    assert_eq!(
        field_default(form, "database"),
        Some("postgres".to_string())
    );
    assert_eq!(field_default(form, "user"), Some("postgres".to_string()));
    assert_eq!(
        form.field("uri").map(|field| field.placeholder.as_str()),
        Some("postgresql://postgres:<password>@db.<project-ref>.supabase.co:5432/postgres")
    );
    assert!(
        form.field("password").is_some(),
        "the form takes a password"
    );
    assert!(
        form.field("rds_iam").is_none(),
        "RDS IAM is not a Supabase concern"
    );
    assert!(!form.supports_ssh(), "Supabase is reached directly");
    assert!(SupabaseDriver::new().connection_form_flags().is_empty());

    let port_help = form
        .field("port")
        .and_then(|field| field.help.as_deref())
        .unwrap_or_default();
    assert!(
        port_help.contains("5432") && !port_help.contains("5433"),
        "session mode is port 5432: {port_help}"
    );

    for field in ["host", "uri"] {
        let help = form
            .field(field)
            .and_then(|field| field.help.as_deref())
            .unwrap_or_default();
        assert!(
            help.contains("root certificate"),
            "verify-full fails without Supabase's CA, so {field} names it: {help}"
        );
    }

    let postgres = &*POSTGRES_FORM;
    assert!(postgres.field("rds_iam").is_some());
    assert!(postgres.supports_ssh());
    assert_eq!(PostgresDriver::new().connection_form_flags(), &["rds_iam"]);
}

// ---------------------------------------------------------------------------
// Direct and session mapping
// ---------------------------------------------------------------------------

#[test]
fn a_new_supabase_connection_starts_with_verified_tls() {
    assert_eq!(
        SupabaseDriver::new().new_connection_ssl_mode(),
        Some("verify-full")
    );
    assert_eq!(
        PostgresDriver::new().new_connection_ssl_mode(),
        Some("prefer")
    );
}

#[test]
fn direct_and_session_forms_map_to_verified_postgres_configs() {
    let driver = SupabaseDriver::new();

    let direct = driver
        .build_config(&form_values(DIRECT_HOST, "5432", "postgres"))
        .expect("direct");
    assert_eq!(
        direct,
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: DIRECT_HOST.to_string(),
            port: 5432,
            user: "postgres".to_string(),
            database: "postgres".to_string(),
            ssl_mode: Some("verify-full".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    );

    let session = driver
        .build_config(&form_values(SESSION_HOST, "5432", SESSION_USER))
        .expect("session");
    assert_eq!(
        session,
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: SESSION_HOST.to_string(),
            port: 5432,
            user: SESSION_USER.to_string(),
            database: "postgres".to_string(),
            ssl_mode: Some("verify-full".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    );
    assert_eq!(
        driver
            .extract_values(&session)
            .get("host")
            .map(String::as_str),
        Some(SESSION_HOST)
    );
}

#[test]
fn a_supabase_uri_parses_into_the_session_fields() {
    let values = SupabaseDriver::new()
        .parse_uri("postgresql://postgres.abcdefghijklmnop:secret@aws-0-us-east-1.pooler.supabase.com:5432/postgres")
        .expect("a postgres URI");

    assert_eq!(values.get("host").map(String::as_str), Some(SESSION_HOST));
    assert_eq!(values.get("port").map(String::as_str), Some("5432"));
    assert_eq!(values.get("user").map(String::as_str), Some(SESSION_USER));
    assert_eq!(values.get("database").map(String::as_str), Some("postgres"));
    assert!(
        !values.contains_key("rds_iam"),
        "the Supabase form has no RDS IAM field"
    );

    let uri = SupabaseDriver::new()
        .build_uri(&form_values(SESSION_HOST, "5432", SESSION_USER), "secret")
        .expect("a URI");
    assert_eq!(
        uri,
        "postgresql://postgres.abcdefghijklmnop:secret@aws-0-us-east-1.pooler.supabase.com:5432/postgres"
    );
}

#[test]
fn direct_and_session_profiles_reach_the_server() {
    let peer = HeldPeer::start();
    let driver = SupabaseDriver::new();

    for attempt in 0..2 {
        let profile = form_profile("127.0.0.1", peer.port(), "postgres");
        let error = connect_error(&driver, &profile);
        assert!(
            !error.to_string().contains("6543"),
            "a session-mode profile is not refused as transaction mode: {error}"
        );
        assert_eq!(peer.dials(), attempt + 1, "the profile dials the server");
    }
}

// ---------------------------------------------------------------------------
// Transaction mode refused before any dial
// ---------------------------------------------------------------------------

#[test]
fn the_transaction_pooler_port_is_refused_when_the_config_is_built() {
    let driver = SupabaseDriver::new();

    let form = failure(
        driver.build_config(&form_values(SESSION_HOST, "6543", SESSION_USER)),
        "transaction mode must not build a config",
    );
    assert!(matches!(form, DbError::InvalidProfile(_)));
    assert_transaction_mode_message(&form.to_string());

    let uri = failure(
        driver.build_config(&uri_values(
            "postgresql://postgres.abcdefghijklmnop:secret@aws-0-us-east-1.pooler.supabase.com:6543/postgres",
        )),
        "a transaction mode URI must not build a config",
    );
    assert!(matches!(uri, DbError::InvalidProfile(_)));
    assert_transaction_mode_message(&uri.to_string());
}

fn assert_transaction_mode_message(message: &str) {
    for expected in ["6543", "transaction", "5432", "session"] {
        assert!(
            message.contains(expected),
            "the error names '{expected}' so the user can act: {message}"
        );
    }
}

#[test]
fn the_transaction_pooler_port_is_refused_before_any_dial() {
    let driver = SupabaseDriver::new();
    let form = form_profile(POOLER_ADDRESS, 6543, SESSION_USER);
    let uri = uri_profile(
        &format!("postgresql://{SESSION_USER}:secret@{POOLER_ADDRESS}:6543/postgres"),
        false,
    );

    #[cfg(target_os = "linux")]
    let pooler = {
        let listener = std::net::TcpListener::bind((POOLER_ADDRESS, 6543)).expect("pooler port");
        listener.set_nonblocking(true).expect("nonblocking");
        listener
    };

    for profile in [form, uri] {
        assert_transaction_mode_message(&connect_error(&driver, &profile).to_string());
        assert_transaction_mode_message(&driver.test_connection(&profile).unwrap_err().to_string());

        let dialer = Arc::new(CountingDialer(AtomicUsize::new(0)));
        let error = failure(
            driver.connect_with_transport(&profile, None, None, dialer.clone()),
            "transaction mode must not connect through a provided stream",
        );
        assert_transaction_mode_message(&error.to_string());
        assert_eq!(dialer.0.load(Ordering::SeqCst), 0, "no stream is requested");
    }

    #[cfg(target_os = "linux")]
    assert_eq!(
        pooler.accept().map(|_| ()).map_err(|error| error.kind()),
        Err(std::io::ErrorKind::WouldBlock),
        "transaction mode never reaches the network"
    );
}

/// The connection rewrites these parameters before the stack parses the URI,
/// so the port has to be read from the rewritten string.
#[test]
fn a_transaction_mode_uri_is_refused_whatever_tls_parameters_it_declares() {
    let driver = SupabaseDriver::new();

    for query in [
        "sslmode=verify-full",
        "sslmode=verify-ca",
        "sslmode=allow",
        "sslmode=REQUIRE",
        "%73slmode=verify-full",
        "sslmode=verify-full&sslrootcert=/nonexistent/ca.pem",
        "sslrootcert=/nonexistent/ca.pem",
        "sslcert=/nonexistent/c.pem&sslkey=/nonexistent/k.pem",
    ] {
        let uri = format!("postgresql://user:secret@127.0.0.1:6543/postgres?{query}");
        let profile = uri_profile(&uri, false);
        let dialer = Arc::new(CountingDialer(AtomicUsize::new(0)));

        assert_transaction_mode_message(&connect_error(&driver, &profile).to_string());
        assert_transaction_mode_message(
            &failure(
                driver.connect_with_transport(&profile, None, None, dialer.clone()),
                query,
            )
            .to_string(),
        );
        assert_eq!(dialer.0.load(Ordering::SeqCst), 0, "{query}");
        assert_transaction_mode_message(
            &failure(driver.build_config(&uri_values(&uri)), query).to_string(),
        );
        for mode in [DaemonEgressMode::Strict, DaemonEgressMode::Relaxed] {
            assert_transaction_mode_message(
                &driver
                    .daemon_egress_refusal(&profile, mode)
                    .unwrap_or_else(|| panic!("{query} is refused in {mode:?}")),
            );
        }
    }

    let several_hosts =
        "postgresql://user@127.0.0.1:5432,127.0.0.1:6543/postgres?sslmode=verify-full";
    assert_transaction_mode_message(
        &connect_error(&driver, &uri_profile(several_hosts, false)).to_string(),
    );
}

#[test]
fn the_transaction_pooler_is_also_refused_by_the_daemon_gate() {
    let mut profile = form_profile(SESSION_HOST, 6543, SESSION_USER);

    let refusal = SupabaseDriver::new()
        .daemon_egress_refusal(&profile, DaemonEgressMode::Relaxed)
        .expect("transaction mode is refused in either mode");
    assert_transaction_mode_message(&refusal);

    profile.config = DbConfig::Postgres {
        use_uri: false,
        uri: None,
        host: SESSION_HOST.to_string(),
        port: 5432,
        user: SESSION_USER.to_string(),
        database: "postgres".to_string(),
        ssl_mode: Some("verify-full".to_string()),
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    };
    assert_eq!(
        SupabaseDriver::new().daemon_egress_refusal(&profile, DaemonEgressMode::Relaxed),
        None,
        "session mode is not refused"
    );
}

// ---------------------------------------------------------------------------
// Verified TLS by default, also for a URI that declares no sslmode
// ---------------------------------------------------------------------------

#[test]
fn a_uri_without_sslmode_connects_with_verified_tls() {
    let peer = HeldPeer::start();
    let uri = format!(
        "postgresql://postgres.abcdefghijklmnop:secret@127.0.0.1:{}/postgres",
        peer.port()
    );
    let profile = uri_profile(&uri, true);

    // The strict gate only lets a verified mode through, so a dial proves
    // the Supabase identity upgraded the undeclared mode.
    let error = connect_error(&SupabaseDriver::new(), &profile);
    assert_eq!(
        peer.dials(),
        1,
        "verify-full passes the strict gate: {error}"
    );
}

/// A profile that no form built, such as one stored without the field.
#[test]
fn a_form_profile_without_sslmode_connects_with_verified_tls() {
    let driver = SupabaseDriver::new();

    for (stored, resolved_mode) in [
        (None, "verify-full"),
        (Some(""), "verify-full"),
        (Some("require"), "require"),
        (Some("disable"), "disable"),
    ] {
        let mut profile = form_profile(DIRECT_HOST, 5432, "postgres");
        if let DbConfig::Postgres { ssl_mode, .. } = &mut profile.config {
            *ssl_mode = stored.map(str::to_string);
        }

        let resolved = supabase_config(&profile.config).expect("session mode");
        let DbConfig::Postgres { ssl_mode, .. } = resolved else {
            panic!("a PostgreSQL config");
        };
        assert_eq!(ssl_mode.as_deref(), Some(resolved_mode), "{stored:?}");

        assert_eq!(
            driver.daemon_egress_refusal(&profile, DaemonEgressMode::Strict),
            (resolved_mode != "verify-full").then(|| {
                PostgresDriver::new()
                    .daemon_egress_refusal(&profile, DaemonEgressMode::Strict)
                    .expect("the strict gate refuses a declared weaker mode")
            }),
            "{stored:?}"
        );
    }
}

#[test]
fn an_explicit_uri_sslmode_is_kept() {
    let peer = HeldPeer::start();
    let uri = format!(
        "postgresql://postgres.abcdefghijklmnop:secret@127.0.0.1:{}/postgres?sslmode=require",
        peer.port()
    );

    let error = connect_error(&SupabaseDriver::new(), &uri_profile(&uri, true));
    assert!(
        error.to_string().contains("require"),
        "the gate names the declared mode: {error}"
    );
    assert_eq!(
        peer.dials(),
        0,
        "the declared mode decides, not the default"
    );
}

/// The stack reads credentials up to the first `@`, so after a `?` in the
/// password the query this driver sees is not the one the stack runs with.
#[test]
fn a_uri_whose_tls_mode_the_stack_reads_differently_is_refused_before_any_dial() {
    let peer = HeldPeer::start();
    let uri = format!("postgresql://user:pa?ss@127.0.0.1:{}/postgres", peer.port());

    let error = connect_error(&SupabaseDriver::new(), &uri_profile(&uri, false));

    assert!(matches!(error, DbError::InvalidProfile(_)), "{error}");
    assert!(error.to_string().contains("percent-encode"), "{error}");
    assert!(!error.to_string().contains("pa?ss"), "no password in it");
    assert_eq!(peer.dials(), 0, "an unverified connection never dials");

    let declared = format!("{uri}?sslmode=disable");
    let error = connect_error(&SupabaseDriver::new(), &uri_profile(&declared, false));
    assert!(error.to_string().contains("percent-encode"), "{error}");
    assert_eq!(peer.dials(), 0, "a declared mode is not replaced");

    let encoded = uri_profile(&uri.replace("pa?ss", "pa%3Fss"), true);
    connect_error(&SupabaseDriver::new(), &encoded);
    assert_eq!(peer.dials(), 1, "the encoded password connects verified");
}

/// A tunnel replaces the port with its local one, which would hide the pooler
/// from the check made when connecting.
#[test]
fn the_transaction_pooler_is_refused_behind_a_tunnel() {
    let peer = HeldPeer::start();
    let driver = SupabaseDriver::new();

    for mut profile in [
        form_profile(SESSION_HOST, 6543, SESSION_USER),
        uri_profile(
            &format!("postgresql://{SESSION_USER}:secret@{SESSION_HOST}:6543/postgres"),
            false,
        ),
    ] {
        driver.redirect_to_tunnel(&mut profile, peer.port());

        assert_transaction_mode_message(&connect_error(&driver, &profile).to_string());
    }
    assert_eq!(peer.dials(), 0, "nothing goes through the tunnel");

    let mut session = form_profile(SESSION_HOST, 5432, SESSION_USER);
    driver.redirect_to_tunnel(&mut session, peer.port());
    connect_error(&driver, &session);
    assert_eq!(
        peer.dials(),
        1,
        "the session pooler goes through the tunnel"
    );
}

#[test]
fn the_strict_daemon_gate_reads_the_verified_default_of_a_uri() {
    let driver = SupabaseDriver::new();
    let uri = "postgresql://user:secret@db.abcdefghijklmnop.supabase.co:5432/postgres";

    assert_eq!(
        driver.daemon_egress_refusal(&uri_profile(uri, false), DaemonEgressMode::Strict),
        None
    );

    let weaker = uri_profile(&format!("{uri}?sslmode=require"), false);
    let refusal = driver
        .daemon_egress_refusal(&weaker, DaemonEgressMode::Strict)
        .expect("a declared weaker mode is still refused");
    assert!(refusal.contains("require"), "{refusal}");
}

/// The form offers no RDS IAM, so a profile that asks for it would use this
/// machine's AWS credentials without the import preview naming them.
#[test]
fn a_profile_that_requests_rds_iam_is_refused_before_any_dial() {
    let driver = SupabaseDriver::new();
    let peer = HeldPeer::start();
    let uri = format!(
        "postgresql://user@127.0.0.1:{}/postgres?sslmode=verify-full&dbfluxAuth=rds-iam",
        peer.port()
    );
    let mut form = form_profile("127.0.0.1", peer.port(), "postgres");
    form.connection_settings = Some(FormValues::from([(
        "rds_iam".to_string(),
        "true".to_string(),
    )]));

    for error in [
        connect_error(&driver, &uri_profile(&uri, false)),
        connect_error(&driver, &form),
        failure(driver.build_config(&uri_values(&uri)), "RDS IAM"),
    ] {
        assert!(matches!(error, DbError::InvalidProfile(_)), "{error}");
        assert!(error.to_string().contains("RDS IAM"), "{error}");
    }
    assert_eq!(peer.dials(), 0);
}

#[test]
fn a_keyword_string_without_sslmode_is_refused_before_any_dial() {
    let peer = HeldPeer::start();

    for conn_string in [
        format!("host=127.0.0.1 port={} dbname=postgres", peer.port()),
        format!(
            "host=127.0.0.1 port={} dbname=postgres password='a sslmode=require'",
            peer.port()
        ),
    ] {
        let error = connect_error(&SupabaseDriver::new(), &uri_profile(&conn_string, false));

        assert!(
            matches!(error, DbError::InvalidProfile(_)),
            "the profile is refused, not rewritten: {error}"
        );
        for expected in ["sslmode", "verify-full", "postgresql://"] {
            assert!(
                error.to_string().contains(expected),
                "the refusal names {expected}: {error}"
            );
        }
    }

    assert_eq!(peer.dials(), 0, "a refused keyword string never dials");
}

#[test]
fn a_keyword_string_with_a_declared_sslmode_is_left_as_written() {
    for sslmode in [
        "sslmode=disable",
        "sslmode=prefer",
        "sslmode = require",
        "sslmode='require'",
    ] {
        let conn_string = format!("host=127.0.0.1 dbname=postgres {sslmode}");
        let profile = uri_profile(&conn_string, false);

        let resolved = supabase_config(&profile.config).expect("a declared mode is kept");
        assert_eq!(resolved, profile.config, "{sslmode}");
    }
}

// ---------------------------------------------------------------------------
// Generic PostgreSQL behavior is unchanged
// ---------------------------------------------------------------------------

#[test]
fn generic_postgres_keeps_port_6543_the_prefer_default_and_its_form() {
    let peer = HeldPeer::start();
    let mut profile = form_profile("127.0.0.1", peer.port(), "postgres");
    profile.driver_id = Some("postgres".to_string());
    if let DbConfig::Postgres {
        port: slot,
        ssl_mode,
        ..
    } = &mut profile.config
    {
        *slot = 6543;
        *ssl_mode = None;
    }

    // Nothing accepts the connection, but the generic driver dials the port.
    let error = connect_error(&PostgresDriver::new(), &profile);
    assert!(
        error.to_string().contains("127.0.0.1:6543"),
        "generic PostgreSQL still dials port 6543: {error}"
    );

    let config = PostgresDriver::new()
        .build_config(&form_values("db.example.internal", "6543", "postgres"))
        .expect("the generic driver accepts port 6543");
    assert_eq!(
        config,
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.internal".to_string(),
            port: 6543,
            user: "postgres".to_string(),
            database: "postgres".to_string(),
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    );

    let strict_uri = uri_profile(
        &format!(
            "postgresql://postgres:secret@127.0.0.1:{}/postgres",
            peer.port()
        ),
        true,
    );
    let error = connect_error(&PostgresDriver::new(), &strict_uri);
    assert_eq!(
        peer.dials(),
        0,
        "a generic URI without sslmode stays at prefer and the strict gate refuses it: {error}"
    );
    assert!(
        !error.to_string().contains("6543"),
        "the generic driver never names the Supabase transaction pooler: {error}"
    );
}
