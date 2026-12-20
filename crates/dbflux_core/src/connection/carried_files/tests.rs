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
            "tls_root_ca"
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
