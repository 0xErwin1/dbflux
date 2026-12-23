use std::path::PathBuf;

use super::*;
use crate::{DbConfig, SshAuthMethod, SshTunnelConfig};

fn postgres_with_files() -> DbConfig {
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres {
        ssl_root_cert_path,
        ssl_client_cert_path,
        ssl_client_key_path,
        ..
    } = &mut config
    {
        *ssl_root_cert_path = Some("/work/tls/root-ca".to_string());
        *ssl_client_cert_path = Some("/work/tls/client-cert".to_string());
        *ssl_client_key_path = Some("/work/tls/client-secret".to_string());
    }
    config
}

fn tunnel_with_key(path: Option<&str>) -> SshTunnelConfig {
    SshTunnelConfig {
        host: "bastion".to_string(),
        port: 22,
        user: "ops".to_string(),
        auth_method: SshAuthMethod::PrivateKey {
            key_path: path.map(PathBuf::from),
        },
        ssh_config_host: None,
    }
}

#[test]
fn every_kind_has_one_secret_name_and_it_round_trips() {
    let names: Vec<_> = CarriedFileKind::ALL
        .iter()
        .map(|kind| kind.secret_name())
        .collect();
    assert_eq!(
        names,
        [
            "ssh_private_key",
            "tls_client_key",
            "tls_client_cert",
            "tls_root_ca",
            "proxy_ca"
        ]
    );
    for kind in CarriedFileKind::ALL {
        assert_eq!(
            CarriedFileKind::from_secret_name(kind.secret_name()),
            Some(kind)
        );
    }
    assert_eq!(CarriedFileKind::from_secret_name("password"), None);
}

#[test]
fn the_proxy_ca_belongs_to_the_proxy_so_no_config_has_a_place_for_it() {
    let mut config = postgres_with_files();
    let before = config.clone();

    assert!(!config.supports_carried_file(CarriedFileKind::ProxyCa));
    assert_eq!(config.carried_file_path(CarriedFileKind::ProxyCa), None);
    assert!(!config.set_carried_file_path(CarriedFileKind::ProxyCa, Some("/etc/ca".to_string())));
    assert_eq!(config, before);
}

#[test]
fn only_the_two_keys_are_private_keys() {
    let private: Vec<_> = CarriedFileKind::ALL
        .iter()
        .filter(|kind| kind.is_private_key())
        .collect();
    assert_eq!(
        private,
        [
            &CarriedFileKind::SshPrivateKey,
            &CarriedFileKind::TlsClientKey
        ]
    );
}

#[test]
fn a_config_reports_the_tls_file_paths_it_names() {
    let config = postgres_with_files();
    assert_eq!(
        config
            .carried_file_path(CarriedFileKind::TlsRootCa)
            .as_deref(),
        Some("/work/tls/root-ca")
    );
    assert_eq!(
        config
            .carried_file_path(CarriedFileKind::TlsClientCert)
            .as_deref(),
        Some("/work/tls/client-cert")
    );
    assert_eq!(
        config
            .carried_file_path(CarriedFileKind::TlsClientKey)
            .as_deref(),
        Some("/work/tls/client-secret")
    );
    assert_eq!(
        config.carried_file_path(CarriedFileKind::SshPrivateKey),
        None
    );
}

#[test]
fn a_blank_path_counts_as_unset() {
    let mut config = postgres_with_files();
    assert!(config.set_carried_file_path(CarriedFileKind::TlsRootCa, Some("  ".to_string())));
    assert_eq!(config.carried_file_path(CarriedFileKind::TlsRootCa), None);
}

#[test]
fn setting_a_tls_path_replaces_it_and_none_clears_it() {
    let mut config = postgres_with_files();
    assert!(config.set_carried_file_path(
        CarriedFileKind::TlsClientKey,
        Some("/run/x/client".to_string())
    ));
    assert_eq!(
        config
            .carried_file_path(CarriedFileKind::TlsClientKey)
            .as_deref(),
        Some("/run/x/client")
    );
    assert!(config.set_carried_file_path(CarriedFileKind::TlsClientKey, None));
    assert_eq!(
        config.carried_file_path(CarriedFileKind::TlsClientKey),
        None
    );
}

#[test]
fn a_driver_without_tls_files_takes_none() {
    let mut config = DbConfig::default_sqlite();
    assert!(!config.supports_carried_file(CarriedFileKind::TlsRootCa));
    assert!(!config.set_carried_file_path(CarriedFileKind::TlsRootCa, None));
    assert_eq!(config.carried_file_path(CarriedFileKind::TlsRootCa), None);
}

#[test]
fn a_tunnel_reports_and_clears_its_key_path() {
    let mut tunnel = tunnel_with_key(Some("/work/ssh/identity"));
    assert_eq!(
        tunnel.private_key_path().map(std::path::Path::to_path_buf),
        Some(PathBuf::from("/work/ssh/identity"))
    );
    assert!(tunnel.clear_private_key_path());
    assert_eq!(tunnel.private_key_path(), None);
    assert!(matches!(
        tunnel.auth_method,
        SshAuthMethod::PrivateKey { key_path: None }
    ));
}

#[test]
fn a_password_tunnel_has_no_key_path_to_clear() {
    let mut tunnel = tunnel_with_key(None);
    tunnel.auth_method = SshAuthMethod::Password;
    assert_eq!(tunnel.private_key_path(), None);
    assert!(!tunnel.clear_private_key_path());
}

#[test]
fn the_config_exposes_its_inline_tunnel_key_as_the_ssh_kind() {
    let mut config = DbConfig::default_postgres();
    config.assign_ssh_tunnel(Some(tunnel_with_key(Some("/work/k"))), None);
    assert_eq!(
        config
            .carried_file_path(CarriedFileKind::SshPrivateKey)
            .as_deref(),
        Some("/work/k")
    );
    assert!(config.set_carried_file_path(CarriedFileKind::SshPrivateKey, None));
    assert_eq!(
        config.carried_file_path(CarriedFileKind::SshPrivateKey),
        None
    );
}

#[test]
fn the_carry_limit_is_the_stores_entry_limit() {
    assert_eq!(MAX_CARRIED_FILE_BYTES, 64 * 1024);
}

#[test]
fn a_uri_parameter_that_names_a_file_is_found_whatever_its_case() {
    let mut config = DbConfig::default_postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut config {
        *use_uri = true;
        *uri = Some("postgres://u@h/db?sslmode=verify-full&SSLRootCert=%2Fx%2Fca".to_string());
    }
    assert_eq!(config.uri_file_parameter().as_deref(), Some("SSLRootCert"));

    if let DbConfig::Postgres { uri, .. } = &mut config {
        *uri = Some("postgres://u@h/db?sslmode=verify-full".to_string());
    }
    assert_eq!(config.uri_file_parameter(), None);
    assert_eq!(DbConfig::default_sqlite().uri_file_parameter(), None);
}

#[test]
fn a_sql_server_root_ca_is_a_carried_file_and_it_has_no_client_files() {
    let mut config = DbConfig::default_sqlserver();

    assert!(config.supports_carried_file(CarriedFileKind::TlsRootCa));
    assert!(config.set_carried_file_path(
        CarriedFileKind::TlsRootCa,
        Some("/work/tls/root-ca".to_string())
    ));
    assert_eq!(
        config
            .carried_file_path(CarriedFileKind::TlsRootCa)
            .as_deref(),
        Some("/work/tls/root-ca")
    );
    for kind in [
        CarriedFileKind::TlsClientCert,
        CarriedFileKind::TlsClientKey,
    ] {
        assert!(!config.supports_carried_file(kind), "{kind:?}");
        assert!(!config.set_carried_file_path(kind, None), "{kind:?}");
        assert_eq!(config.carried_file_path(kind), None, "{kind:?}");
    }
}

fn with_uri(mut config: DbConfig, value: &str) -> DbConfig {
    if let DbConfig::Postgres { use_uri, uri, .. }
    | DbConfig::MySQL { use_uri, uri, .. }
    | DbConfig::MongoDB { use_uri, uri, .. }
    | DbConfig::Redshift { use_uri, uri, .. }
    | DbConfig::SqlServer { use_uri, uri, .. } = &mut config
    {
        *use_uri = true;
        *uri = Some(value.to_string());
    }
    config
}

#[test]
fn a_uri_file_parameter_is_found_however_its_key_is_written() {
    for (config, uri) in [
        (
            DbConfig::default_postgres(),
            "postgres://u@h/db?ssl%72ootcert=/x/ca",
        ),
        (
            DbConfig::default_postgres(),
            "postgres://u@h/db?sslmode=verify-full&ssl\troot\ncert=/x/ca",
        ),
        (
            DbConfig::default_postgres(),
            "postgres://u:p?w@h/db?sslrootcert=/x/ca",
        ),
        (
            DbConfig::default_mongodb(),
            "mongodb://h/db?tls%43AFile=/x/ca",
        ),
        (
            DbConfig::default_redshift(),
            "postgres://u@h/db?sslrootcert=/x/ca",
        ),
        (
            DbConfig::default_sqlserver(),
            "Server=h;TrustServerCertificateCA=/x/ca.pem",
        ),
        (
            DbConfig::default_sqlserver(),
            "Server=h;\"trustservercertificateCA\"=/x/ca.pem",
        ),
        (
            DbConfig::default_sqlserver(),
            "jdbc:sqlserver://h;TrustServer\nCertificateCA=/x/ca.pem",
        ),
    ] {
        assert!(
            with_uri(config, uri).uri_file_parameter().is_some(),
            "{uri:?}"
        );
    }

    let plain = with_uri(
        DbConfig::default_sqlserver(),
        "Server=h;TrustServerCertificate=false",
    );
    assert_eq!(plain.uri_file_parameter(), None);
}

/// Compiles only while every variant and field is listed. A field that names a
/// file on disk also needs a carried kind, or a reason not to have one. The
/// fields of each variant are listed in exactly one of these three functions.
#[allow(dead_code)]
fn every_tls_config_field_has_been_reviewed_for_file_paths(config: DbConfig) {
    match config {
        // `ssl_*_path` and the tunnel key are carried; `uri` is refused when it names a file.
        DbConfig::Postgres {
            use_uri: _,
            uri: _,
            host: _,
            port: _,
            user: _,
            database: _,
            ssl_mode: _,
            ssl_root_cert_path: _,
            ssl_client_cert_path: _,
            ssl_client_key_path: _,
            ssh_tunnel: _,
            ssh_tunnel_profile_id: _,
        }
        | DbConfig::Redshift {
            use_uri: _,
            uri: _,
            host: _,
            port: _,
            user: _,
            database: _,
            ssl_mode: _,
            ssl_root_cert_path: _,
            ssl_client_cert_path: _,
            ssl_client_key_path: _,
            ssh_tunnel: _,
            ssh_tunnel_profile_id: _,
        } => {}
        DbConfig::MySQL {
            use_uri: _,
            uri: _,
            host: _,
            port: _,
            user: _,
            database: _,
            ssl_mode: _,
            ssl_root_cert_path: _,
            ssl_client_cert_path: _,
            ssl_client_key_path: _,
            ssh_tunnel: _,
            ssh_tunnel_profile_id: _,
        } => {}
        DbConfig::MongoDB {
            use_uri: _,
            uri: _,
            host: _,
            port: _,
            user: _,
            database: _,
            auth_database: _,
            ssl_mode: _,
            ssl_root_cert_path: _,
            ssl_client_cert_path: _,
            ssl_client_key_path: _,
            ssh_tunnel: _,
            ssh_tunnel_profile_id: _,
        } => {}
        DbConfig::Redis { .. }
        | DbConfig::SqlServer { .. }
        | DbConfig::SQLite { .. }
        | DbConfig::DuckDB { .. }
        | DbConfig::External { .. }
        | DbConfig::DynamoDB { .. }
        | DbConfig::CloudWatchLogs { .. }
        | DbConfig::InfluxDB { .. }
        | DbConfig::S3 { .. }
        | DbConfig::AwsSecrets { .. }
        | DbConfig::ClickHouse { .. }
        | DbConfig::Trino { .. }
        | DbConfig::Presto { .. }
        | DbConfig::Turso { .. } => {}
    }
}

/// See [`every_tls_config_field_has_been_reviewed_for_file_paths`].
#[allow(dead_code)]
fn every_carried_or_local_config_field_has_been_reviewed_for_file_paths(config: DbConfig) {
    match config {
        DbConfig::Redis {
            use_uri: _,
            uri: _,
            host: _,
            port: _,
            user: _,
            database: _,
            tls: _,
            ssl_mode: _,
            ssl_root_cert_path: _,
            ssl_client_cert_path: _,
            ssl_client_key_path: _,
            ssh_tunnel: _,
            ssh_tunnel_profile_id: _,
            topology: _,
            sentinel_master_name: _,
            additional_nodes: _,
        } => {}
        DbConfig::SqlServer {
            use_uri: _,
            uri: _,
            host: _,
            port: _,
            user: _,
            database: _,
            instance: _,
            ssl_mode: _,
            trust_server_certificate: _,
            ssl_root_cert_path: _,
            ssh_tunnel: _,
            ssh_tunnel_profile_id: _,
        } => {}
        // Not carried: the daemon has no strict TLS gate for these, so it serves none.
        DbConfig::SQLite {
            path: _,
            connection_id: _,
        } => {}
        DbConfig::DuckDB {
            path: _,
            ducklake_catalog: _,
            ducklake_data_path: _,
            init_sql: _,
        } => {}
        DbConfig::External { kind: _, values: _ } => {}
        DbConfig::Postgres { .. }
        | DbConfig::Redshift { .. }
        | DbConfig::MySQL { .. }
        | DbConfig::MongoDB { .. }
        | DbConfig::DynamoDB { .. }
        | DbConfig::CloudWatchLogs { .. }
        | DbConfig::InfluxDB { .. }
        | DbConfig::S3 { .. }
        | DbConfig::AwsSecrets { .. }
        | DbConfig::ClickHouse { .. }
        | DbConfig::Trino { .. }
        | DbConfig::Presto { .. }
        | DbConfig::Turso { .. } => {}
    }
}

/// See [`every_tls_config_field_has_been_reviewed_for_file_paths`].
#[allow(dead_code)]
fn every_remaining_config_field_has_been_reviewed_for_file_paths(config: DbConfig) {
    match config {
        // No field names a file.
        DbConfig::DynamoDB {
            region: _,
            profile: _,
            endpoint: _,
            table: _,
        } => {}
        DbConfig::CloudWatchLogs {
            region: _,
            profile: _,
            endpoint: _,
        } => {}
        DbConfig::InfluxDB {
            version: _,
            url: _,
            org: _,
            default_bucket: _,
            retention_policy: _,
            user: _,
            request_timeout_seconds: _,
        } => {}
        DbConfig::S3 {
            region: _,
            profile: _,
            access_key_id: _,
            endpoint: _,
            path_style: _,
        } => {}
        DbConfig::AwsSecrets {
            region: _,
            profile: _,
            access_key_id: _,
            endpoint: _,
        } => {}
        DbConfig::ClickHouse {
            url: _,
            user: _,
            database: _,
            request_timeout_seconds: _,
        } => {}
        DbConfig::Trino {
            url: _,
            user: _,
            catalog: _,
            schema: _,
            request_timeout_seconds: _,
        }
        | DbConfig::Presto {
            url: _,
            user: _,
            catalog: _,
            schema: _,
            request_timeout_seconds: _,
        } => {}
        DbConfig::Turso { url: _ } => {}
        DbConfig::Postgres { .. }
        | DbConfig::Redshift { .. }
        | DbConfig::MySQL { .. }
        | DbConfig::MongoDB { .. }
        | DbConfig::Redis { .. }
        | DbConfig::SqlServer { .. }
        | DbConfig::SQLite { .. }
        | DbConfig::DuckDB { .. }
        | DbConfig::External { .. } => {}
    }
}
