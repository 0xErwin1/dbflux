//! The CA certificate an HTTPS proxy names travels with the copy.

use dbflux_ipc::daemon_socket::OperatorCapability;

use super::*;
use crate::{ClientError, LinkError};

const PROXY_CA: &str = "-----BEGIN CERTIFICATE-----\nMIIBproxy\n-----END CERTIFICATE-----\n";

fn through_proxy(kind: ProxyKind, ca_path: Option<&str>) -> CopySource {
    let mut copy = source(postgres("db.example.com", Some("verify-full")));
    let mut proxy = proxy_profile(ProxyAuth::None);
    proxy.kind = kind;
    proxy.ca_certificate_path = ca_path.map(str::to_string);
    copy.profile.proxy_profile_id = Some(proxy.id);
    copy.proxy = Some(proxy);
    copy
}

fn proxy_ca_file() -> (tempfile::TempDir, String) {
    let directory = tempfile::tempdir().expect("scratch");
    let path = directory.path().join("corp-ca.crt");
    std::fs::write(&path, PROXY_CA).expect("write the CA");
    let path = path.to_str().expect("utf-8").to_string();
    (directory, path)
}

/// The inline proxy, the entries sent with it, and the whole request.
fn sent(copy: &CopySource) -> (serde_json::Value, Vec<(String, String)>, String) {
    let (files, problems) = read_carried_files(copy);
    assert_eq!(problems, Vec::new());
    let values = CopySecrets { files, ..secrets() };
    let op = build_copy_op(copy, "shop-eu", values).expect("build");
    let frame = serde_json::to_string(&op).expect("serialize");
    let OperatorOp::CopyProfile {
        secrets: entries,
        proxy_profile,
        ..
    } = op
    else {
        panic!("not a copy_profile op");
    };
    let entries = entries
        .iter()
        .map(|entry| (entry.field.clone(), entry.value.expose().to_string()))
        .collect();
    (proxy_profile.expect("the proxy travels"), entries, frame)
}

#[test]
fn an_https_proxy_with_a_ca_lists_it_as_a_file_after_the_tls_files() {
    let mut copy = through_proxy(ProxyKind::Https, Some("/home/jon/certs/corp-ca.crt"));
    copy.profile.config.set_carried_file_path(
        CarriedFileKind::TlsRootCa,
        Some("/home/jon/certs/root.crt".to_string()),
    );

    let files: Vec<_> = copy
        .preview()
        .files
        .into_iter()
        .map(|file| (file.kind, file.path, file.server_path))
        .collect();

    assert_eq!(
        files,
        [
            (
                CarriedFileKind::TlsRootCa,
                "/home/jon/certs/root.crt".to_string(),
                None
            ),
            (
                CarriedFileKind::ProxyCa,
                "/home/jon/certs/corp-ca.crt".to_string(),
                None
            ),
        ]
    );
}

#[test]
fn a_proxy_that_is_not_https_or_names_no_ca_has_no_file_row() {
    for (kind, path) in [
        (ProxyKind::Http, Some("/home/jon/certs/corp-ca.crt")),
        (ProxyKind::Socks5, Some("/home/jon/certs/corp-ca.crt")),
        (ProxyKind::Https, None),
        (ProxyKind::Https, Some("   ")),
    ] {
        let copy = through_proxy(kind, path);

        assert_eq!(copy.preview().files, Vec::new(), "{kind:?} {path:?}");
        let (proxy, entries, _frame) = sent(&copy);
        assert_eq!(proxy.get("ca_certificate_path"), None, "{kind:?} {path:?}");
        assert!(entries.iter().all(|(field, _)| field != "proxy_ca"));
    }
}

#[test]
fn copying_the_proxy_ca_sends_its_content_and_no_path_of_this_computer() {
    let (_directory, path) = proxy_ca_file();
    let copy = through_proxy(ProxyKind::Https, Some(&path));

    let (proxy, entries, frame) = sent(&copy);

    assert_eq!(proxy.get("ca_certificate_path"), None);
    assert!(entries.contains(&("proxy_ca".to_string(), PROXY_CA.to_string())));
    assert!(!frame.contains(&path), "{frame}");
}

#[test]
fn a_proxy_ca_that_was_not_read_is_not_sent_without_it() {
    let (_directory, path) = proxy_ca_file();
    let copy = through_proxy(ProxyKind::Https, Some(&path));

    let built = build_copy_op(&copy, "shop-eu", secrets());

    assert_eq!(
        built.err(),
        Some(CopyBuildError::FileNotRead(
            "ca_certificate_path".to_string()
        ))
    );
}

#[test]
fn a_proxy_ca_that_cannot_travel_blocks_the_copy() {
    let directory = tempfile::tempdir().expect("scratch");
    let large = directory.path().join("large");
    std::fs::write(&large, format!("{PROXY_CA}{}", "x".repeat(64 * 1024))).expect("write");
    let text = directory.path().join("text");
    std::fs::write(&text, "not a certificate").expect("write");

    for (path, kind) in [
        (large, ReferenceKind::FileTooLarge),
        (text, ReferenceKind::FileNotPem),
        (
            directory.path().join("missing"),
            ReferenceKind::UnreadableFile,
        ),
    ] {
        let mut copy = through_proxy(ProxyKind::Https, path.to_str());
        copy.file_problems = read_carried_files(&copy).1;

        let preview = copy.preview();

        assert!(!preview.can_copy());
        assert_eq!(
            reasons(&preview),
            [(kind, "ca_certificate_path".to_string())]
        );
    }
}

#[test]
fn a_proxy_ca_on_the_machine_sends_only_its_server_path() {
    let (_directory, path) = proxy_ca_file();
    let mut copy = through_proxy(ProxyKind::Https, Some(&path));
    copy.server_local_files = vec![CarriedFileRef {
        kind: CarriedFileKind::ProxyCa,
        path: " /etc/dbflux/corp-ca.pem ".to_string(),
    }];

    let (proxy, entries, frame) = sent(&copy);

    assert_eq!(proxy["ca_certificate_path"], "/etc/dbflux/corp-ca.pem");
    assert!(entries.iter().all(|(field, _)| field != "proxy_ca"));
    assert!(!frame.contains(&path), "{frame}");
    assert!(!frame.contains("MIIBproxy"), "{frame}");
}

#[test]
fn a_daemon_without_proxy_ca_support_is_told_apart_from_other_failures() {
    let unsupported = LinkError::Client(ClientError::CapabilityUnavailable {
        capability: OperatorCapability::ProxyCa,
    });
    let other = LinkError::Client(ClientError::CapabilityUnavailable {
        capability: OperatorCapability::CopyInlineAccess,
    });

    assert_eq!(
        interpret_copy_failure(&unsupported),
        CopyOutcome::ProxyCaUnsupported
    );
    assert_eq!(
        interpret_copy_failure(&other),
        CopyOutcome::Refused {
            code: "link".to_string(),
            message: other.to_string(),
            file_kind: None,
        }
    );
}
