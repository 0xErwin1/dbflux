//! What travels from this computer with the settings, a link that is down and
//! an auth profile the machine lacks.

use async_trait::async_trait;
use dbflux_core::auth::{AuthProviderCapabilities, UrlCallback};
use dbflux_core::{
    AuthFormDef, AuthProfile, AuthSession, AuthSessionState, DynAuthProvider, ProxyAuth, ProxyKind,
    ResolvedCredentials, SshTunnelProfile,
};

use super::*;
use crate::connection_manager::AccessTabMode;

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

/// Gives this computer an AWS SSO profile and returns its id.
pub(super) fn sso_profile(cx: &mut TestAppContext, rig: &Rig) -> uuid::Uuid {
    let fields = [("profile_name", "corp-sso-dev")]
        .into_iter()
        .map(|(field, value)| (field.to_string(), value.to_string()))
        .collect();
    let profile = AuthProfile::new("corp-sso-dev", "aws-sso", fields);
    let id = profile.id;
    rig.app_state.update(cx, |state, _| {
        state.register_auth_provider(Arc::new(Reflecting {
            profile,
            form: AuthFormDef { tabs: Vec::new() },
            capabilities: AuthProviderCapabilities::default(),
        }));
    });
    id
}

fn saved(
    cx: &mut TestAppContext,
    rig: &Rig,
    window: WindowHandle<ConnectionManagerWindow>,
) -> ProfileUpdate {
    save(cx, window);
    wait_closed(cx, window);
    updates(&rig.machine).remove(0)
}

fn plain(cx: &mut TestAppContext) -> Rig {
    let answers = answers(&postgres(), &["password"]);
    rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()))
}

pub(super) fn tunnel_profile() -> SshTunnelProfile {
    SshTunnelProfile {
        id: uuid::Uuid::new_v4(),
        name: "eu-bastion".to_string(),
        config: SshTunnelConfig {
            host: "bastion.eu".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: true,
    }
}

#[gpui::test]
fn a_picked_saved_tunnel_travels_with_its_password(cx: &mut TestAppContext) {
    let rig = plain(cx);
    let tunnel = tunnel_profile();
    rig.keyring
        .saved
        .lock()
        .expect("saved")
        .insert(tunnel.secret_ref(), "hop".to_string());
    rig.app_state
        .update(cx, |state, _| state.add_ssh_tunnel(tunnel.clone()));
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, window, cx| {
            manager.access.ssh_enabled = true;
            manager.access.access_tab_mode = AccessTabMode::Ssh;
            manager.apply_ssh_tunnel(&tunnel, None, window, cx);
        })
        .expect("pick");

    let update = saved(cx, &rig, window);

    let carried = update
        .ssh_tunnel_profile
        .clone()
        .expect("the tunnel travels");
    assert_eq!(carried["name"], "eu-bastion");
    assert_eq!(
        sent(&update),
        [("ssh_secret".to_string(), "hop".to_string())]
    );
    assert!(rig.keyring.writes.lock().expect("writes").is_empty());
}

#[gpui::test]
fn a_picked_saved_proxy_travels_with_its_password(cx: &mut TestAppContext) {
    let rig = plain(cx);
    let proxy = ProxyProfile {
        id: uuid::Uuid::new_v4(),
        name: "egress".to_string(),
        kind: ProxyKind::Https,
        host: "proxy.example".to_string(),
        port: 3128,
        auth: ProxyAuth::Basic {
            username: "app".to_string(),
        },
        no_proxy: None,
        enabled: true,
        save_secret: true,
        ca_certificate_path: None,
    };
    rig.keyring
        .saved
        .lock()
        .expect("saved")
        .insert(proxy.secret_ref(), "through".to_string());
    rig.app_state
        .update(cx, |state, _| state.add_proxy(proxy.clone()));
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, _, cx| {
            manager.access.access_tab_mode = AccessTabMode::Proxy;
            manager.apply_proxy(&proxy, cx);
        })
        .expect("pick");

    let update = saved(cx, &rig, window);

    let carried = update.proxy_profile.clone().expect("the proxy travels");
    assert_eq!(carried["name"], "egress");
    assert_eq!(
        sent(&update),
        [("proxy_secret".to_string(), "through".to_string())]
    );
}

#[gpui::test]
fn the_tls_and_ssh_key_files_travel_as_contents(cx: &mut TestAppContext) {
    let rig = plain(cx);
    let directory = tempfile::tempdir().expect("scratch");
    let file = |name: &str, label: &str| {
        let path = directory.path().join(name);
        let pem = format!("-----BEGIN {label}-----\nMIIBplanted\n-----END {label}-----\n");
        std::fs::write(&path, &pem).expect("write");
        (path.to_string_lossy().into_owned(), pem)
    };
    let (ca_path, ca) = file("ca", "CERTIFICATE");
    let (key_path, key) = file("key", "PRIVATE KEY");
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, window, cx| {
            manager.form.selected_ssl_mode = "verify-full".to_string();
            manager
                .form
                .ssl_ca_cert_input
                .update(cx, |input, cx| input.set_value(&ca_path, window, cx));
            manager.access.ssh_enabled = true;
            manager.access.access_tab_mode = AccessTabMode::Ssh;
            let access = &manager.access;
            for (input, value) in [
                (&access.input_ssh_host, "bastion.eu"),
                (&access.input_ssh_user, "ops"),
                (&access.input_ssh_key_path, key_path.as_str()),
            ] {
                input.update(cx, |input, cx| input.set_value(value, window, cx));
            }
        })
        .expect("name the files");

    let update = saved(cx, &rig, window);

    let mut files = sent(&update);
    files.sort();
    assert_eq!(
        files,
        [
            ("ssh_private_key".to_string(), key),
            ("tls_root_ca".to_string(), ca)
        ]
    );
    let profile = update.profile.to_string();
    assert!(!profile.contains(&ca_path) && !profile.contains(&key_path));
}

#[gpui::test]
fn a_picked_aws_auth_profile_travels(cx: &mut TestAppContext) {
    let rig = plain(cx);
    let auth = sso_profile(cx, &rig);
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, _, _| {
            manager.auth_profile.selected_auth_profile_id = Some(auth);
        })
        .expect("pick");

    let update = saved(cx, &rig, window);

    assert_eq!(
        update.auth_profile.map(|auth| auth.name),
        Some("corp-sso-dev".to_string())
    );
}

#[gpui::test]
fn an_auth_profile_the_machine_lacks_shows_its_reason_on_the_test(cx: &mut TestAppContext) {
    let answers = answers(&postgres(), &[]);
    let reason = "the server does not list this auth profile yet: saving adds it";
    *answers.tests.lock().expect("tests") = vec![error(error_code::INVALID_PROFILE, reason)];
    let rig = rig(cx, scripted(answers, ALL_CAPABILITIES.to_vec()));
    let auth = sso_profile(cx, &rig);
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, _, _| {
            manager.auth_profile.selected_auth_profile_id = Some(auth);
        })
        .expect("pick");

    start_test(cx, window);
    test_finished(cx, window);

    assert_eq!(
        read(cx, window, |manager| (
            manager.test_status,
            manager.test_error.clone()
        )),
        (TestStatus::Failed, Some(reason.to_string()))
    );
}

#[gpui::test]
fn a_link_that_is_down_gives_the_reason_on_load(cx: &mut TestAppContext) {
    let rig = plain(cx);
    rig.target.host.disconnect(&rig.target.machine_id);

    let lines = read_settings(cx, &rig).err().expect("no answer");

    assert_eq!(lines[0], "vps-agents is unreachable");
}

#[gpui::test]
fn a_link_that_is_down_shows_on_save_and_test_and_keeps_what_was_typed(cx: &mut TestAppContext) {
    let rig = plain(cx);
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, window, cx| {
            manager
                .form
                .input_password
                .update(cx, |input, cx| input.set_value("typed", window, cx));
        })
        .expect("type");
    rig.target.host.disconnect(&rig.target.machine_id);

    save(cx, window);
    wait_until(cx, |cx| {
        read(cx, window, |manager| !manager.profile_save_in_flight)
    });
    assert_eq!(
        read(cx, window, |manager| manager
            .validation_errors
            .first()
            .cloned()),
        Some("vps-agents is unreachable".to_string())
    );

    start_test(cx, window);
    test_finished(cx, window);
    let (status, message) = read(cx, window, |manager| {
        (manager.test_status, manager.test_error.clone())
    });
    assert_eq!(status, TestStatus::Failed);
    assert!(message.is_some_and(|message| message.starts_with("vps-agents is unreachable")));
    assert_eq!(input(cx, window, "password").0, "typed");
    assert_nothing_written_here(cx, &rig);
}
