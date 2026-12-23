// Explicit imports: a parent glob would make `#[test]` resolve to
// `gpui::test`, whose expansion recurses without bound.
use super::super::confirm_tests::{Harness, open};
use super::super::{ProxyFormField, ProxyFormNav};
use dbflux_core::{ProxyKind, ProxyProfile};
use gpui::{TestAppContext, VisualTestContext};
use std::path::PathBuf;
use uuid::Uuid;

/// A public, self-signed CA certificate.
const CA_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIIBhzCCAS2gAwIBAgIUfDqUB953evSPLrRZKIAd1X3MCjYwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOREJGbHV4IFRlc3QgQ0EwHhcNMjYwNzE0MDA1MjIyWhcNMzYw\nNzExMDA1MjIyWjAZMRcwFQYDVQQDDA5EQkZsdXggVGVzdCBDQTBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABOFT5ZRd/rfnrUqTlNwrr9re7uketQQVH75KLhtCI+20\nw/mw4zpxD6qN0stYTUGGgBIlEHLqiCst1FRYEW/SCcGjUzBRMB0GA1UdDgQWBBRE\nfkCdgdaJ5XNuMH8foiUchEXQSzAfBgNVHSMEGDAWgBREfkCdgdaJ5XNuMH8foiUc\nhEXQSzAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIQD7tjjn6DCZ\nns9mSa35tCapkZPLQOL3lwhXI/9yZDr7WQIgejmcfurHGyGi88nkFtU3kvppcPU6\niDUm/dkd5PZo3ck=\n-----END CERTIFICATE-----\n";

const FIELD: &str = "proxy-ca-certificate";
const ERROR: &str = "proxy-ca-certificate-error";
const BROWSE: &str = "browse-proxy-ca-certificate";
const CLEAR: &str = "clear-proxy-ca-certificate";

/// A directory of generated files, removed when the test ends.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("dbflux-proxy-ca-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).expect("scratch directory");
        Self(path)
    }

    fn file(&self, name: &str, content: &str) -> String {
        let path = self.0.join(name);
        std::fs::write(&path, content).expect("scratch file");
        path.display().to_string()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("cannot remove {}: {error}", self.0.display());
        }
    }
}

fn fill(harness: &Harness, window: &mut VisualTestContext, kind: ProxyKind, path: &str) {
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .input_proxy_name
                .update(cx, |state, cx| state.set_value("corp", window, cx));
            section.input_proxy_host.update(cx, |state, cx| {
                state.set_value("proxy.internal", window, cx)
            });
            section.proxy_kind = kind;
            section.set_ca_certificate_path(path, window, cx);
        });
    });
    window.run_until_parked();
}

fn save(harness: &Harness, window: &mut VisualTestContext) {
    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.save_proxy(window, cx));
    });
    window.run_until_parked();
}

fn saved(harness: &Harness, window: &mut VisualTestContext) -> Vec<ProxyProfile> {
    window.update(|_, cx| harness.app_state.read(cx).proxies().to_vec())
}

fn problem(harness: &Harness, window: &mut VisualTestContext) -> Option<String> {
    window.update(|_, cx| harness.section.read(cx).ca_certificate_problem.clone())
}

fn rendered(harness: &Harness, id: &str) -> bool {
    harness.capture.bounds_of(id).is_some()
}

#[gpui::test]
fn the_ca_certificate_row_shows_only_for_https(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    for kind in [ProxyKind::Http, ProxyKind::Socks5] {
        fill(&harness, window, kind, "");
        assert!(!rendered(&harness, FIELD), "{kind:?} has no CA field");
        assert!(!rendered(&harness, BROWSE));
    }

    fill(&harness, window, ProxyKind::Https, "");
    assert!(rendered(&harness, FIELD));
    assert!(rendered(&harness, BROWSE));
    assert!(!rendered(&harness, CLEAR), "nothing to clear yet");

    fill(&harness, window, ProxyKind::Https, "~/certs/corp.pem");
    assert!(rendered(&harness, CLEAR));
}

#[gpui::test]
fn a_usable_ca_file_is_saved_with_the_proxy_and_reloaded(cx: &mut TestAppContext) {
    let scratch = Scratch::new();
    let path = scratch.file("ca.crt", CA_CERTIFICATE);
    let (harness, window) = open(cx);

    fill(&harness, window, ProxyKind::Https, &path);
    assert_eq!(problem(&harness, window), None);
    save(&harness, window);

    let proxies = saved(&harness, window);
    assert_eq!(proxies.len(), 1);
    assert_eq!(
        proxies[0].ca_certificate_path.as_deref(),
        Some(path.as_str())
    );

    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.edit_proxy(&proxies[0], window, cx);
            assert_eq!(section.input_proxy_ca_certificate.read(cx).value(), path);
            assert!(!section.has_unsaved_proxy_changes(cx));
            section.set_ca_certificate_path("", window, cx);
            assert!(section.has_unsaved_proxy_changes(cx));
        });
    });
}

#[gpui::test]
fn an_unusable_ca_file_blocks_saving_and_clearing_restores_it(cx: &mut TestAppContext) {
    let scratch = Scratch::new();
    let notes = scratch.file("notes.txt", "not a certificate\n");
    let missing = scratch.0.join("missing.crt").display().to_string();
    let (harness, window) = open(cx);

    fill(&harness, window, ProxyKind::Https, &notes);
    let no_certificate = dbflux_i18n::t!("settings.proxies.error.ca_no_certificate");
    assert_eq!(problem(&harness, window), Some(no_certificate));
    assert!(rendered(&harness, ERROR), "the reason is visible");
    save(&harness, window);
    assert!(saved(&harness, window).is_empty(), "saving is blocked");

    fill(&harness, window, ProxyKind::Https, &missing);
    let reason = problem(&harness, window).expect("a missing file is reported");
    assert!(reason.starts_with("This file cannot be read: "), "{reason}");
    save(&harness, window);
    assert!(saved(&harness, window).is_empty(), "saving is blocked");

    fill(&harness, window, ProxyKind::Https, "");
    assert_eq!(problem(&harness, window), None);
    assert!(!rendered(&harness, ERROR));
    save(&harness, window);
    let proxies = saved(&harness, window);
    assert_eq!(proxies.len(), 1);
    assert_eq!(proxies[0].ca_certificate_path, None);
}

#[gpui::test]
fn a_hidden_ca_path_neither_blocks_nor_is_saved(cx: &mut TestAppContext) {
    let scratch = Scratch::new();
    let notes = scratch.file("notes.txt", "not a certificate\n");
    let (harness, window) = open(cx);

    fill(&harness, window, ProxyKind::Http, &notes);
    save(&harness, window);

    let proxies = saved(&harness, window);
    assert_eq!(proxies.len(), 1);
    assert_eq!(proxies[0].ca_certificate_path, None);
}

#[test]
fn the_ca_certificate_stops_follow_host_and_port() {
    use super::super::{CaCertificateRow, ProxyAuthSelection};

    let rows = |ca_row| {
        ProxyFormNav::new(ProxyAuthSelection::None, ca_row, None, ProxyFormField::Name).form_rows()
    };

    assert!(
        !rows(CaCertificateRow::Hidden)
            .concat()
            .contains(&ProxyFormField::CaCertificate)
    );
    assert_eq!(
        rows(CaCertificateRow::Empty)[3],
        [
            ProxyFormField::CaCertificate,
            ProxyFormField::BrowseCaCertificate
        ]
    );
    assert_eq!(
        rows(CaCertificateRow::Filled)[3],
        [
            ProxyFormField::CaCertificate,
            ProxyFormField::BrowseCaCertificate,
            ProxyFormField::ClearCaCertificate
        ]
    );
}
