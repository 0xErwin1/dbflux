use std::sync::Arc;

use async_trait::async_trait;
use dbflux_core::auth::{AuthProviderCapabilities, UrlCallback};
use dbflux_core::{
    AccessKind, AuthFormDef, AuthProfile, AuthSession, AuthSessionState, ConnectionHooks, DbError,
    DynAuthProvider, ResolvedCredentials,
};
use dbflux_ipc::daemon_socket::{ALL_CAPABILITIES, OperatorCapability};
use dbflux_machine_link::{CopiedAuthProfile, CopyPreview, ProxyLine, TlsLine, TunnelLine};

use super::super::egress::tls_warning;
use super::super::summary::travels_line;
use super::*;

const UNSUPPORTED: &str = "copy-machine-auth-profile-unsupported";
const UNSUPPORTED_SSM: &str = "copy-machine-managed-access-unsupported";

/// Reflects one auth profile, as a file-backed provider does.
struct Reflecting {
    profile: AuthProfile,
    form: AuthFormDef,
    capabilities: AuthProviderCapabilities,
}

#[async_trait]
impl DynAuthProvider for Reflecting {
    fn provider_id(&self) -> &str {
        &self.profile.provider_id
    }

    fn display_name(&self) -> &str {
        "Reflecting"
    }

    fn form_def(&self) -> &AuthFormDef {
        &self.form
    }

    fn capabilities(&self) -> &AuthProviderCapabilities {
        &self.capabilities
    }

    async fn validate_session(&self, _: &AuthProfile) -> Result<AuthSessionState, DbError> {
        Ok(AuthSessionState::LoginRequired)
    }

    async fn login(&self, _: &AuthProfile, _: UrlCallback) -> Result<AuthSession, DbError> {
        Err(DbError::connection_failed("no login in tests"))
    }

    async fn resolve_credentials(&self, _: &AuthProfile) -> Result<ResolvedCredentials, DbError> {
        Err(DbError::connection_failed("no credentials in tests"))
    }

    fn reflect_profiles(&self) -> Vec<AuthProfile> {
        vec![self.profile.clone()]
    }
}

fn auth_profile(provider_id: &str) -> AuthProfile {
    let fields = [
        ("profile_name", "corp-sso-dev"),
        ("sso_account_id", "111122223333"),
    ];
    AuthProfile::new(
        "corp-sso-dev",
        provider_id,
        fields
            .into_iter()
            .map(|(field, value)| (field.to_string(), value.to_string()))
            .collect(),
    )
}

fn open_bound<'a>(
    cx: &'a mut TestAppContext,
    mut profile: ConnectionProfile,
    provider_id: &str,
    capabilities: Vec<OperatorCapability>,
) -> (Opened, &'a mut VisualTestContext) {
    let auth = auth_profile(provider_id);
    profile.auth_profile_id = Some(auth.id);
    let machine =
        ScriptedMachine::with_capabilities(capabilities, answers(StoreState::Unlocked, copied()));
    let (opened, window) = open_dialog_on(cx, profile, None, machine);
    opened.dialog.update_in(window, |dialog, window, cx| {
        dialog.app_state.update(cx, |state, _| {
            state.register_auth_provider(Arc::new(Reflecting {
                profile: auth,
                form: AuthFormDef { tabs: Vec::new() },
                capabilities: AuthProviderCapabilities::default(),
            }));
        });
        dialog.open(opened.profile_id, window, cx);
    });
    wait_until(window, |window| {
        opened
            .dialog
            .read_with(window, |dialog, _| matches!(dialog.load, Load::Ready(_)))
    });
    (opened, window)
}

fn frame_ids(window: &mut VisualTestContext, capture: &FrameCapture) -> Vec<String> {
    window.run_until_parked();
    node_ids(&capture.frame(window))
}

fn sent_auth_profile(machine: &ScriptedMachine) -> Option<String> {
    machine.requests().into_iter().find_map(|op| match op {
        OperatorOp::CopyProfile { auth_profile, .. } => auth_profile.map(|auth| auth.name),
        _ => None,
    })
}

fn assert_nothing_is_sent(window: &mut VisualTestContext, opened: &Opened) {
    opened.dialog.read_with(window, |dialog, cx| {
        assert!(!dialog.can_copy(cx));
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    window.run_until_parked();
    assert!(sent_copy(&opened.machine).is_none());
}

#[gpui::test]
fn an_sso_auth_profile_travels_to_a_machine_that_takes_it(cx: &mut TestAppContext) {
    let (opened, window) = open_bound(
        cx,
        postgres("db.example.com"),
        "aws-sso",
        ALL_CAPABILITIES.to_vec(),
    );
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);
    assert!(!has(&ids, "copy-machine-blocked"), "{ids:?}");
    assert!(!has(&ids, UNSUPPORTED), "{ids:?}");
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());

    assert_eq!(
        sent_auth_profile(&opened.machine).as_deref(),
        Some("corp-sso-dev")
    );
}

#[gpui::test]
fn an_sso_auth_profile_is_not_sent_to_a_machine_that_does_not_take_it(cx: &mut TestAppContext) {
    let older = ALL_CAPABILITIES
        .into_iter()
        .filter(|capability| *capability != OperatorCapability::CopyAuthProfile)
        .collect();
    let (opened, window) = open_bound(cx, postgres("db.example.com"), "aws-sso", older);
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);

    assert!(has(&ids, UNSUPPORTED), "{ids:?}");
    assert_nothing_is_sent(window, &opened);
}

#[gpui::test]
fn another_auth_provider_is_still_refused(cx: &mut TestAppContext) {
    let (opened, window) = open_bound(
        cx,
        postgres("db.example.com"),
        "corp-token",
        ALL_CAPABILITIES.to_vec(),
    );
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);

    assert!(has(&ids, "copy-machine-blocked"), "{ids:?}");
    assert_nothing_is_sent(window, &opened);
}

#[gpui::test]
fn managed_access_is_still_refused_with_an_sso_auth_profile(cx: &mut TestAppContext) {
    let mut profile = postgres("db.example.com");
    profile.access_kind = Some(AccessKind::Managed {
        provider: "other-tunnel".to_string(),
        params: HashMap::new(),
    });
    let (opened, window) = open_bound(cx, profile, "aws-sso", ALL_CAPABILITIES.to_vec());

    opened.dialog.read_with(window, |dialog, _| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        let kinds: Vec<_> = loaded.preview.refusals.iter().map(|r| r.kind).collect();
        assert_eq!(kinds, [dbflux_machine_link::ReferenceKind::ManagedAccess]);
    });
    assert_nothing_is_sent(window, &opened);
}

fn through_ssm() -> ConnectionProfile {
    let mut profile = postgres("db.internal");
    profile.access_kind = Some(AccessKind::Managed {
        provider: "aws-ssm".to_string(),
        params: [
            ("instance_id", "i-0123456789abcdef0"),
            ("region", "us-east-1"),
            ("remote_port", "5432"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect(),
    });
    profile
}

#[gpui::test]
fn an_ssm_connection_travels_to_a_machine_that_opens_the_tunnel(cx: &mut TestAppContext) {
    let (opened, window) = open_bound(cx, through_ssm(), "aws-sso", ALL_CAPABILITIES.to_vec());
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);
    assert!(!has(&ids, "copy-machine-blocked"), "{ids:?}");
    assert!(!has(&ids, UNSUPPORTED_SSM), "{ids:?}");
    opened.dialog.read_with(window, |dialog, _| {
        let Load::Ready(loaded) = &dialog.load else {
            panic!("not loaded");
        };
        assert_eq!(
            travels_line(&loaded.preview, Some("corp-sso-dev")),
            "Connection, password, SSM tunnel, auth profile corp-sso-dev"
        );
    });
    opened.dialog.update(window, |dialog, cx| dialog.copy(cx));
    wait_until(window, |_| sent_copy(&opened.machine).is_some());
}

#[gpui::test]
fn an_ssm_connection_is_not_sent_to_a_server_that_cannot_open_the_tunnel(cx: &mut TestAppContext) {
    let older = ALL_CAPABILITIES
        .into_iter()
        .filter(|capability| *capability != OperatorCapability::CopyManagedAccess)
        .collect();
    let (opened, window) = open_bound(cx, through_ssm(), "aws-sso", older);
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);

    assert!(has(&ids, UNSUPPORTED_SSM), "{ids:?}");
    assert_nothing_is_sent(window, &opened);
}

#[gpui::test]
fn what_stays_is_drawn_only_when_the_connection_has_hooks(cx: &mut TestAppContext) {
    let hooks: ConnectionHooks = serde_json::from_value(serde_json::json!({
        "pre_connect": [{ "kind": "command", "command": "true" }]
    }))
    .expect("hooks");
    for hooks in [None, Some(hooks)] {
        let listed = hooks.is_some();
        let mut profile = postgres("db.example.com");
        profile.hooks = hooks;
        let (_opened, window) = open_dialog(cx, profile, StoreState::Unlocked, copied());
        let capture = FrameCapture::observe(window);

        let ids = frame_ids(window, &capture);

        assert_eq!(has(&ids, "copy-machine-stays"), listed, "{ids:?}");
    }
}

#[gpui::test]
fn what_travels_is_one_line_and_nothing_says_ready(cx: &mut TestAppContext) {
    let (_opened, window) = open_dialog(
        cx,
        postgres("db.example.com"),
        StoreState::Unlocked,
        copied(),
    );
    let capture = FrameCapture::observe(window);

    let ids = frame_ids(window, &capture);

    assert!(has(&ids, "copy-machine-travels"), "{ids:?}");
    assert!(!has(&ids, "copy-machine-ready"), "{ids:?}");
}

fn has(ids: &[String], id: &str) -> bool {
    ids.iter().any(|candidate| candidate == id)
}

fn preview(password: bool, tunnel: bool, proxy: bool) -> CopyPreview {
    let mut preview = dbflux_machine_link::CopySource {
        profile: postgres("db.example.com"),
        driver_label: "PostgreSQL".to_string(),
        auth_profile_name: None,
        ssh_tunnel: None,
        proxy: None,
        hooks: Default::default(),
        has_password: password,
        has_tunnel_secret: false,
        has_proxy_secret: false,
        recorded_bastion_key: None,
        file_problems: Vec::new(),
        server_local_files: Vec::new(),
    }
    .preview();
    preview.tunnel = tunnel.then(|| TunnelLine {
        name: "bastion-eu".to_string(),
        endpoint: "198.51.100.7:22".to_string(),
        has_secret: true,
    });
    preview.proxy = proxy.then(|| ProxyLine {
        name: "corp-http".to_string(),
        has_credentials: false,
    });
    preview
}

#[::core::prelude::v1::test]
fn the_line_lists_each_part_that_travels() {
    for (preview, auth, line) in [
        (preview(false, false, false), None, "Connection"),
        (preview(true, false, false), None, "Connection, password"),
        (preview(false, true, false), None, "Connection, SSH tunnel"),
        (preview(false, false, true), None, "Connection, proxy"),
        (
            preview(false, false, false),
            Some("corp-sso-dev"),
            "Connection, auth profile corp-sso-dev",
        ),
        (
            preview(true, true, true),
            Some("corp-sso-dev"),
            "Connection, password, SSH tunnel, proxy, auth profile corp-sso-dev",
        ),
    ] {
        assert_eq!(travels_line(&preview, auth), line);
    }
}

#[::core::prelude::v1::test]
fn the_toast_names_the_auth_profile_only_when_the_machine_used_another_name() {
    let travelled = Travelled {
        password: false,
        tunnel: false,
        proxy: false,
        files: false,
        auth_profile: Some("corp-sso-dev".to_string()),
    };
    let copied_as = |name: &str| {
        travelled.body(
            "vps-eu",
            Some(&CopiedAuthProfile {
                name: name.to_string(),
                added: true,
            }),
        )
    };

    assert_eq!(copied_as("corp-sso-dev"), None);
    assert_eq!(
        copied_as("corp-sso-dev-2").as_deref(),
        Some("Auth profile there: corp-sso-dev-2.")
    );
    assert_eq!(travelled.body("vps-eu", None), None);

    let copied = CopiedAuthProfile {
        name: "corp-sso-dev-2".to_string(),
        added: true,
    };
    assert!(
        travelled
            .durability_body("vps-eu", Some(&copied))
            .ends_with(" Auth profile there: corp-sso-dev-2.")
    );
    assert!(
        !travelled
            .durability_body("vps-eu", None)
            .contains("Auth profile")
    );
}

#[::core::prelude::v1::test]
fn tls_is_named_only_when_the_server_is_not_verified() {
    let tls = |mode: &str, verified| TlsLine {
        mode: mode.to_string(),
        verified,
    };
    for mode in [DaemonEgressMode::Strict, DaemonEgressMode::Relaxed] {
        assert_eq!(tls_warning(&tls("verify-full", true), mode), None);
    }
    assert_eq!(
        tls_warning(&tls("prefer", false), DaemonEgressMode::Strict).as_deref(),
        Some("server not verified (prefer); a strict machine refuses it")
    );
    assert_eq!(
        tls_warning(&tls("disable", false), DaemonEgressMode::Relaxed).as_deref(),
        Some("server not verified (disable)")
    );
}
