//! A secret carried by a copy reaches the encrypted store and nowhere else:
//! not a log record, not an audit row, not an error frame, not a `Debug`
//! rendering.

use std::sync::{Mutex, Once};

use dbflux_core::{ConnectionProfile, ProxyAuth, ProxyKind, ProxyProfile, SshTunnelProfile};
use dbflux_ipc::daemon_socket::OperatorSecret;
use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup, STORE_PASSPHRASE};
use crate::operator::copy::normalize_with_inline_access;
use crate::operator::inline_access::InlineAccess;

const PASSWORD_VALUE: &str = "planted-password-5d1c";
const SSH_VALUE: &str = "planted-ssh-secret-5d1c";
const PROXY_VALUE: &str = "planted-proxy-secret-5d1c";
const REFUSED_VALUE: &str = "planted-refused-value-5d1c";

static RECORDS: Mutex<Vec<String>> = Mutex::new(Vec::new());

struct CapturingLogger;

impl log::Log for CapturingLogger {
    fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if let Ok(mut records) = RECORDS.lock() {
            records.push(format!("{} {}", record.target(), record.args()));
        }
    }

    fn flush(&self) {}
}

static LOGGER: CapturingLogger = CapturingLogger;
static INSTALL: Once = Once::new();

fn capture_logs() {
    INSTALL.call_once(|| {
        log::set_logger(&LOGGER).expect("no other test installs a logger");
        log::set_max_level(log::LevelFilter::Trace);
    });
}

fn ssh_tunnel() -> SshTunnelProfile {
    SshTunnelProfile::new(
        "the bastion",
        dbflux_core::SshTunnelConfig {
            host: "bastion.invalid".to_string(),
            port: 22,
            user: "op".to_string(),
            auth_method: dbflux_core::SshAuthMethod::Password,
            ssh_config_host: None,
        },
    )
}

fn proxy() -> ProxyProfile {
    let mut proxy = ProxyProfile::new("corp proxy", ProxyKind::Socks5);
    proxy.host = "proxy.corp.invalid".to_string();
    proxy.auth = ProxyAuth::Basic {
        username: "svc".to_string(),
    };
    proxy
}

fn postgres() -> ConnectionProfile {
    ConnectionProfile::new("copied", dbflux_core::DbConfig::default_postgres())
}

fn through_tunnel(tunnel: &SshTunnelProfile) -> ConnectionProfile {
    let mut profile = postgres();
    profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
        ssh_tunnel_profile_id: tunnel.id,
    });
    profile.config.assign_ssh_tunnel(None, Some(tunnel.id));
    profile
}

fn through_proxy(proxy: &ProxyProfile) -> ConnectionProfile {
    let mut profile = postgres();
    profile.proxy_profile_id = Some(proxy.id);
    profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: proxy.id,
    });
    profile
}

#[tokio::test]
async fn a_copied_secret_appears_in_no_log_audit_row_error_frame_or_debug_output() {
    capture_logs();
    let harness = Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    harness.initialize_store();
    let mut peer = harness.full_peer().await;
    let unlocked = peer
        .call(json!({
            "op": "unlock_store",
            "passphrase": String::from_utf8_lossy(STORE_PASSPHRASE),
        }))
        .await;
    assert_eq!(unlocked["type"], "store_unlocked", "{unlocked}");

    let tunnel = ssh_tunnel();
    let proxy = proxy();
    let copies = [
        json!({
            "op": "copy_profile",
            "profile": serde_json::to_value(postgres()).expect("serialize"),
            "secrets": [{"field": "password", "value": PASSWORD_VALUE}],
            "bastion_host_key": null,
        }),
        json!({
            "op": "copy_profile",
            "profile": serde_json::to_value(through_tunnel(&tunnel)).expect("serialize"),
            "secrets": [{"field": "ssh_secret", "value": SSH_VALUE}],
            "bastion_host_key": null,
            "ssh_tunnel_profile": serde_json::to_value(&tunnel).expect("serialize"),
        }),
        json!({
            "op": "copy_profile",
            "profile": serde_json::to_value(through_proxy(&proxy)).expect("serialize"),
            "secrets": [{"field": "proxy_secret", "value": PROXY_VALUE}],
            "bastion_host_key": null,
            "proxy_profile": serde_json::to_value(&proxy).expect("serialize"),
        }),
    ];
    let mut frames: Vec<Value> = Vec::new();
    for copy in copies {
        let answer = peer.call(copy).await;
        assert_eq!(answer["type"], "profile_copied", "{answer}");
        frames.push(answer);
    }
    // Refused copies answer an error frame, and the secret they carried goes
    // nowhere either.
    for refused in [
        json!({"field": "", "value": REFUSED_VALUE}),
        json!({"field": "nested/field", "value": REFUSED_VALUE}),
        json!({"field": "proxy_secret", "value": REFUSED_VALUE}),
    ] {
        let answer = peer
            .call(json!({
                "op": "copy_profile",
                "profile": serde_json::to_value(postgres()).expect("serialize"),
                "secrets": [refused],
                "bastion_host_key": null,
            }))
            .await;
        assert_eq!(answer["type"], "error", "{answer}");
        frames.push(answer);
    }

    let carried = [PASSWORD_VALUE, SSH_VALUE, PROXY_VALUE, REFUSED_VALUE];
    let secrets: Vec<OperatorSecret> = carried
        .iter()
        .map(|value| {
            serde_json::from_value(json!({"field": "password", "value": value})).expect("a secret")
        })
        .collect();
    let debug_output = {
        let normalized = normalize_with_inline_access(
            postgres(),
            secrets.clone(),
            None,
            InlineAccess::default(),
        );
        format!("{secrets:?} {normalized:?}")
    };

    let logs = RECORDS.lock().expect("the captured records").join("\n");
    let audit = format!("{:?}", harness.audit_rows().await);
    let frames = serde_json::to_string(&frames).expect("frames");

    for value in carried {
        assert!(!frames.contains(value), "{value} reached a frame: {frames}");
        assert!(
            !logs.contains(value),
            "{value} reached a log record: {logs}"
        );
        assert!(
            !audit.contains(value),
            "{value} reached an audit row: {audit}"
        );
        assert!(
            !debug_output.contains(value),
            "{value} reached a Debug rendering: {debug_output}"
        );
    }
}
