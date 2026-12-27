//! The CA certificate of an HTTPS proxy a copy carries: its content goes into
//! the store, a path on the server is kept only when the server can trust the
//! file, and everything else is refused naming the file.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use dbflux_core::{
    AccessKind, CarriedFileKind, ConnectionProfile, DbConfig, ProxyKind, ProxyProfile, ValueRef,
};
use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};

use crate::daemon::carried::local_path::DaemonDirectories;
use crate::operator::copy::{NormalizedCopy, normalize_with_inline_access};
use crate::operator::inline_access::{CopyRefusal, InlineAccess};
use crate::store::STORE_PROVIDER_ID;

fn certificate() -> String {
    let key = rcgen::KeyPair::generate().expect("key");
    let mut params = rcgen::CertificateParams::new(Vec::new()).expect("params");
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.self_signed(&key).expect("certificate").pem()
}

fn proxy(kind: ProxyKind, ca_path: Option<&str>) -> ProxyProfile {
    let mut proxy = ProxyProfile::new("corp", kind);
    proxy.host = "proxy.corp.example".to_string();
    proxy.ca_certificate_path = ca_path.map(str::to_string);
    proxy
}

fn ca_entry(value: &str) -> OperatorSecret {
    OperatorSecret {
        field: "proxy_ca".to_string(),
        value: SecretValue::new(value),
    }
}

fn copy(
    saved: Option<ProxyProfile>,
    entries: Vec<OperatorSecret>,
    directories: &DaemonDirectories,
) -> Result<NormalizedCopy, CopyRefusal> {
    let mut profile = ConnectionProfile::new("copied", DbConfig::default_postgres());
    if let Some(saved) = &saved {
        profile.proxy_profile_id = Some(saved.id);
        profile.access_kind = Some(AccessKind::Proxy {
            proxy_profile_id: saved.id,
        });
    }
    let access = InlineAccess {
        ssh_tunnel: None,
        proxy: saved,
        declared: true,
        auth_profile: None,
        managed_access: false,
    };
    normalize_with_inline_access(profile, entries, None, access, directories)
}

fn refusal(result: Result<NormalizedCopy, CopyRefusal>) -> CopyRefusal {
    match result {
        Ok(_) => panic!("expected the copy to be refused"),
        Err(refusal) => refusal,
    }
}

fn assert_refused(result: Result<NormalizedCopy, CopyRefusal>, needle: &str) {
    let refusal = refusal(result);
    assert_eq!(refusal.file_kind, Some(CarriedFileKind::ProxyCa));
    assert!(refusal.reason.contains("proxy_ca"), "{}", refusal.reason);
    assert!(refusal.reason.contains(needle), "{}", refusal.reason);
}

fn server_file(mode: u32) -> (tempfile::TempDir, String) {
    let directory = tempfile::tempdir().expect("scratch");
    let path = directory.path().join("corp-ca.pem");
    std::fs::write(&path, certificate()).expect("write the CA");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("mode");
    let path = path.to_str().expect("utf-8").to_string();
    (directory, path)
}

#[test]
fn the_carried_certificate_is_stored_for_the_profile_and_no_path_is_kept() {
    let pem = certificate();
    for desktop_path in [None, Some("/home/jon/certs/corp-ca.crt")] {
        let normalized = copy(
            Some(proxy(ProxyKind::Https, desktop_path)),
            vec![ca_entry(&pem)],
            &DaemonDirectories::default(),
        )
        .expect("the certificate is accepted");

        let kept = normalized.proxy.expect("the proxy travels with the copy");
        assert_eq!(kept.ca_certificate_path, None);
        let entry = normalized
            .store_entries
            .iter()
            .find(|entry| entry.name == "proxy_ca")
            .expect("a store entry");
        assert_eq!(entry.value.expose(), pem);
        assert!(matches!(
            normalized.profile.value_refs.get("proxy_ca"),
            Some(ValueRef::Secret { provider, locator, .. })
                if provider == STORE_PROVIDER_ID
                    && *locator == format!("{}/proxy_ca", normalized.profile.id)
        ));
    }
}

#[test]
fn a_certificate_without_an_https_proxy_to_read_it_is_refused() {
    let pem = certificate();
    for saved in [
        None,
        Some(proxy(ProxyKind::Http, None)),
        Some(proxy(ProxyKind::Socks5, None)),
    ] {
        let result = copy(saved, vec![ca_entry(&pem)], &DaemonDirectories::default());

        assert_refused(result, "HTTPS proxy");
    }
}

#[test]
fn what_is_not_a_certificate_is_refused_without_quoting_it() {
    let oversized = format!("{}{}", certificate(), "x".repeat(64 * 1024));
    for (content, needle) in [
        ("", "empty"),
        ("planted text", "PEM"),
        (
            "-----BEGIN CERTIFICATE-----\nplanted!!\n-----END CERTIFICATE-----\n",
            "certificate",
        ),
        (
            "-----BEGIN PRIVATE KEY-----\nMIIEplanted\n-----END PRIVATE KEY-----\n",
            "no certificate",
        ),
        (oversized.as_str(), "65536"),
    ] {
        let refusal = refusal(copy(
            Some(proxy(ProxyKind::Https, None)),
            vec![ca_entry(content)],
            &DaemonDirectories::default(),
        ));

        assert_eq!(refusal.file_kind, Some(CarriedFileKind::ProxyCa));
        assert!(refusal.reason.contains(needle), "{}", refusal.reason);
        assert!(!refusal.reason.contains("planted"), "{}", refusal.reason);
    }
}

#[test]
fn a_server_path_the_daemon_can_trust_is_kept_on_the_proxy() {
    let (_directory, path) = server_file(0o644);

    let normalized = copy(
        Some(proxy(ProxyKind::Https, Some(&path))),
        vec![],
        &DaemonDirectories::default(),
    )
    .expect("a trusted file is accepted");

    let kept = normalized.proxy.expect("the proxy travels with the copy");
    assert_eq!(kept.ca_certificate_path.as_deref(), Some(path.as_str()));
    assert!(normalized.store_entries.is_empty());
    assert!(!normalized.profile.value_refs.contains_key("proxy_ca"));
}

#[test]
fn a_server_path_the_daemon_cannot_trust_is_refused_naming_the_file() {
    let (_writable_directory, writable) = server_file(0o666);
    let (own_directory, own) = server_file(0o644);
    let climbing = format!("{}/../x", own_directory.path().display());
    let daemon = DaemonDirectories::new(vec![own_directory.path().to_path_buf()]);
    let missing = Path::new("/etc/dbflux-missing/corp-ca.pem");

    for (path, needle, directories) in [
        (writable.as_str(), "writable", DaemonDirectories::default()),
        (own.as_str(), "own directories", daemon),
        (climbing.as_str(), "'..'", DaemonDirectories::default()),
        (
            "certs/corp-ca.pem",
            "absolute",
            DaemonDirectories::default(),
        ),
        (
            missing.to_str().expect("utf-8"),
            "does not exist",
            DaemonDirectories::default(),
        ),
    ] {
        let result = copy(
            Some(proxy(ProxyKind::Https, Some(path))),
            vec![],
            &directories,
        );

        assert_refused(result, needle);
    }
}

#[test]
fn a_path_left_on_a_proxy_without_a_tls_hop_is_dropped() {
    let normalized = copy(
        Some(proxy(ProxyKind::Http, Some("/home/jon/certs/corp-ca.crt"))),
        vec![],
        &DaemonDirectories::default(),
    )
    .expect("the proxy is carried");

    let kept = normalized.proxy.expect("the proxy travels with the copy");
    assert_eq!(kept.ca_certificate_path, None);
}

#[test]
fn a_second_entry_of_one_name_is_refused_naming_it() {
    for (first, second) in [
        (certificate(), "not a certificate".to_string()),
        (certificate(), certificate()),
    ] {
        let refusal = refusal(copy(
            Some(proxy(ProxyKind::Https, None)),
            vec![ca_entry(&first), ca_entry(&second)],
            &DaemonDirectories::default(),
        ));

        assert!(refusal.reason.contains("'proxy_ca'"), "{}", refusal.reason);
        assert!(refusal.reason.contains("twice"), "{}", refusal.reason);
    }
}

#[test]
fn a_malformed_entry_is_refused_without_the_parsers_copy_of_it() {
    let refusal = refusal(copy(
        Some(proxy(ProxyKind::Https, None)),
        vec![ca_entry("-----BEGIN planted\n-----END planted-----\n")],
        &DaemonDirectories::default(),
    ));

    assert_eq!(refusal.file_kind, Some(CarriedFileKind::ProxyCa));
    assert!(!refusal.reason.contains("planted"), "{}", refusal.reason);
    // The parser prints the line it could not read as a list of bytes.
    assert!(
        !refusal.reason.contains("112, 108, 97"),
        "{}",
        refusal.reason
    );
}

#[test]
fn a_server_file_without_a_usable_certificate_is_refused_on_arrival() {
    let oversized = format!("{}{}", certificate(), "x".repeat(64 * 1024));
    for (content, needle) in [
        ("nothing here", "certificate"),
        ("-----BEGIN planted\n-----END planted-----\n", "certificate"),
        (oversized.as_str(), "65536"),
    ] {
        let (_directory, path) = server_file(0o644);
        std::fs::write(&path, content).expect("rewrite the file");

        let refusal = refusal(copy(
            Some(proxy(ProxyKind::Https, Some(&path))),
            vec![],
            &DaemonDirectories::default(),
        ));

        assert_eq!(refusal.file_kind, Some(CarriedFileKind::ProxyCa));
        assert!(refusal.reason.contains("proxy_ca"), "{}", refusal.reason);
        assert!(refusal.reason.contains(needle), "{}", refusal.reason);
        assert!(
            !refusal.reason.contains("112, 108, 97"),
            "{}",
            refusal.reason
        );
    }
}
