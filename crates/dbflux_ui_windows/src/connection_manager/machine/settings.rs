//! What the form holds, as it travels to the machine: the settings, only the
//! secrets that were typed, and the saved tunnel, saved proxy, files and auth
//! profile of this computer, as a copy carries them.

use std::sync::{Arc, RwLock};

use dbflux_core::secrecy::ExposeSecret as _;
use dbflux_core::{AccessKind, CarriedFileKind, ConnectionProfile, SecretStore, SshTunnelConfig};
use dbflux_ipc::daemon_socket::{CarriedAuthProfile, ProfileUpdate, SecretValue};
use dbflux_machine_link::{
    CarriedFileRef, CopySecrets, CopySource, FormBuildError, HookCounts, KeptOnMachine,
    ReferenceKind, Refusal, build_form_settings, carried_auth_profile, read_carried_files,
};
use dbflux_ui_base::machine_text::refusal_text;
use dbflux_ui_base::user_error::ErrorKind;
use gpui::Context;

use crate::connection_manager::{ConnectionManagerWindow, KEYRING_SECRETS_READ_ERROR};

type Keyring = Arc<RwLock<Box<dyn SecretStore>>>;

/// The names of the stored values, as the machine gives them.
const PASSWORD: &str = "password";
const SSH_SECRET: &str = "ssh_secret";

/// What the foreground gathered; the keyring and the files are read off it.
pub(super) struct Pending {
    source: CopySource,
    password: Option<SecretValue>,
    ssh_secret: Option<SecretValue>,
    tunnel_ref: Option<String>,
    proxy_ref: Option<String>,
    keyring: Keyring,
    auth: Option<CarriedAuthProfile>,
    kept: KeptOnMachine,
    cleared: Vec<String>,
    stand_ins: Vec<String>,
    /// The bastion whose recorded key this computer vouches for.
    new_bastion: Option<(String, u16)>,
}

fn saved_proxy_id(profile: &ConnectionProfile) -> Option<uuid::Uuid> {
    match profile.access_kind {
        Some(AccessKind::Proxy { proxy_profile_id }) => Some(proxy_profile_id),
        _ => profile.proxy_profile_id,
    }
}

fn hop(tunnel: Option<&SshTunnelConfig>) -> Option<(String, u16)> {
    tunnel.map(|tunnel| (tunnel.host.clone(), tunnel.port))
}

/// Empties the settings that hold a stand-in of a stored one, and nothing the
/// person typed.
fn blank_kept_settings(value: &mut serde_json::Value, stand_ins: &[String]) {
    match value {
        serde_json::Value::Object(map) => map
            .values_mut()
            .for_each(|value| blank_kept_settings(value, stand_ins)),
        serde_json::Value::String(text) if stand_ins.contains(text) => text.clear(),
        _ => {}
    }
}

/// Why nothing was sent. `failed` names what broke, for the report; the
/// form's own checks have none.
pub(super) struct Unsent {
    pub lines: Vec<String>,
    pub failed: Option<ErrorKind>,
}

impl ConnectionManagerWindow {
    /// The stored values the form removes, by the actions that remove them
    /// from a local connection. An unchecked Save only counts when saving: a
    /// local test still connects with the value.
    fn cleared_on_machine(&self, saving: bool, cx: &Context<Self>) -> Vec<String> {
        let Some(loaded) = self.loaded() else {
            return Vec::new();
        };
        let mut cleared: Vec<String> = loaded.cleared_files.iter().cloned().collect();

        if saving && !self.form.form_save_password && self.is_stored(PASSWORD) {
            cleared.push(PASSWORD.to_string());
        }
        let inline_tunnel = self.access.ssh_enabled && self.access.selected_ssh_tunnel_id.is_none();
        if saving && !self.form.form_save_ssh_secret && inline_tunnel && self.is_stored(SSH_SECRET)
        {
            cleared.push(SSH_SECRET.to_string());
        }

        // A stored URI is kept while it is left empty, unless the connection
        // stops being entered as one.
        if let Some(driver) = &self.form.selected_driver
            && driver.form_definition().field("use_uri").is_some()
        {
            let was_uri = driver
                .extract_values(&loaded.profile.config)
                .get("use_uri")
                .is_some_and(|value| value == "true");
            let is_uri = self
                .collect_form_values(driver.form_definition(), cx)
                .get("use_uri")
                .is_some_and(|value| value == "true");
            if was_uri && !is_uri && self.is_stored("uri") {
                cleared.push("uri".to_string());
            }
        }

        cleared
    }

    /// The password that travels, taken out of the URI when it was typed
    /// there.
    fn password_for_machine(
        &self,
        profile: &mut ConnectionProfile,
        saving: bool,
        cx: &Context<Self>,
    ) -> Option<SecretValue> {
        let literal = self
            .form
            .password_value_source_selector
            .read(cx)
            .is_literal(cx);
        let typed = self.form.input_password.read(cx).value().to_string();
        let uri_password = profile.config.strip_uri_password();
        // Nothing is stored that the connection does not use.
        let generated = self
            .form
            .selected_driver
            .as_ref()
            .is_some_and(|driver| driver.generated_password(profile).is_some());

        Some(typed)
            .filter(|typed| literal && !typed.is_empty())
            .or(uri_password)
            .filter(|_| !generated && (!saving || self.form.form_save_password))
            .map(SecretValue::new)
    }

    /// Gathers `profile`, as the form built it, for the machine.
    pub(super) fn gather_for_machine(
        &self,
        mut profile: ConnectionProfile,
        saving: bool,
        cx: &Context<Self>,
    ) -> Pending {
        let password = self.password_for_machine(&mut profile, saving, cx);

        let state = self.app_state.read(cx);
        let loaded = self.loaded();
        // As the local window saves it: a picked tunnel stays with the
        // connection.
        let tunnel = self
            .access
            .selected_ssh_tunnel_id
            .and_then(|id| state.ssh_tunnels().iter().find(|tunnel| tunnel.id == id))
            .cloned();
        // The proxy and the auth profile the machine already has stay there.
        let loaded_proxy = loaded.and_then(|loaded| loaded.proxy.as_ref().map(|row| row.id));
        let proxy = saved_proxy_id(&profile)
            .filter(|id| Some(*id) != loaded_proxy)
            .and_then(|id| state.proxies().iter().find(|proxy| proxy.id == id))
            .cloned();

        let loaded_auth = loaded.and_then(|loaded| loaded.profile.selected_auth_profile_id());
        let selected_auth = profile
            .selected_auth_profile_id()
            .filter(|id| Some(*id) != loaded_auth)
            .and_then(|id| {
                state
                    .list_auth_profiles()
                    .into_iter()
                    .find(|auth| auth.id == id)
            });

        let kept = KeptOnMachine {
            value_refs: loaded.map_or_else(Vec::new, |loaded| {
                loaded
                    .profile
                    .value_refs
                    .iter()
                    .filter(|(field, value)| profile.value_refs.get(*field) == Some(value))
                    .map(|(field, _)| field.clone())
                    .collect()
            }),
        };

        // A path the machine sent names a file of its own.
        let server_local_files = loaded.map_or_else(Vec::new, |loaded| {
            CarriedFileKind::ALL
                .into_iter()
                .filter_map(|kind| {
                    let path = profile.config.carried_file_path(kind)?;
                    (loaded.profile.config.carried_file_path(kind).as_deref() == Some(&path))
                        .then_some(CarriedFileRef { kind, path })
                })
                .collect()
        });

        let new_hop = hop(tunnel
            .as_ref()
            .map(|saved| &saved.config)
            .or(profile.config.ssh_tunnel()));
        let new_bastion = new_hop.filter(|new_hop| {
            hop(loaded.and_then(|loaded| loaded.profile.config.ssh_tunnel())).as_ref()
                != Some(new_hop)
        });

        // A picked tunnel takes only its own secret, read from the keyring:
        // the inputs may hold one typed for another bastion.
        let inline_secret = tunnel.is_none() && (!saving || self.form.form_save_ssh_secret);
        let ssh_secret = self
            .get_ssh_secret(cx)
            .filter(|_| inline_secret)
            .map(SecretValue::new);

        Pending {
            password,
            ssh_secret,
            cleared: self.cleared_on_machine(saving, cx),
            stand_ins: self.filled_stand_ins(cx),
            tunnel_ref: tunnel.as_ref().map(|tunnel| tunnel.secret_ref()),
            proxy_ref: proxy.as_ref().map(|proxy| proxy.secret_ref()),
            keyring: state.secret_store(),
            auth: selected_auth.as_ref().and_then(carried_auth_profile),
            kept,
            new_bastion,
            source: CopySource {
                driver_label: self
                    .form
                    .selected_driver
                    .as_ref()
                    .map(|driver| driver.display_name().to_string())
                    .unwrap_or_default(),
                auth_profile_name: selected_auth.map(|auth| auth.name),
                ssh_tunnel: tunnel,
                proxy,
                hooks: HookCounts::default(),
                has_password: false,
                has_tunnel_secret: false,
                has_proxy_secret: false,
                recorded_bastion_key: None,
                file_problems: Vec::new(),
                server_local_files,
                profile,
            },
        }
    }
}

/// The fingerprint this computer recorded for `host:port`.
fn recorded_key((host, port): &(String, u16)) -> Option<String> {
    match dbflux_ssh::list_recorded_host_keys() {
        Ok(keys) => keys
            .into_iter()
            .find(|key| &key.host == host && key.port == *port)
            .map(|key| key.fingerprint),
        Err(error) => {
            log::warn!("the recorded host keys could not be read: {error}");
            None
        }
    }
}

/// What the form says of something that cannot cross the link. The copy
/// dialog's words for a file offer a choice this window does not have.
fn form_refusal_lines(refusal: &Refusal) -> Vec<String> {
    let path = refusal.subject.as_str();
    match refusal.kind {
        ReferenceKind::UnreadableFile => {
            vec![dbflux_i18n::t!(
                "machines.copy.file.unreadable",
                path = path
            )]
        }
        ReferenceKind::FileTooLarge => {
            vec![dbflux_i18n::t!("machines.copy.file.too_large", path = path)]
        }
        ReferenceKind::FileNotPem => {
            vec![dbflux_i18n::t!("machines.copy.file.not_pem", path = path)]
        }
        _ => {
            let (title, body) = refusal_text(refusal);
            vec![title, body]
        }
    }
}

impl Pending {
    /// Reads the keyring and the files and builds what is sent. Blocks.
    pub(super) fn resolve(self) -> Result<ProfileUpdate, Unsent> {
        let mut source = self.source;
        let read = |secret_ref: &Option<String>| -> Result<Option<SecretValue>, Unsent> {
            let Some(secret_ref) = secret_ref else {
                return Ok(None);
            };
            let store = self
                .keyring
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !store.is_available() {
                return Ok(None);
            }
            match store.get(secret_ref) {
                Ok(secret) => {
                    Ok(secret.map(|secret| SecretValue::new(secret.expose_secret().to_string())))
                }
                Err(error) => Err(Unsent {
                    lines: vec![KEYRING_SECRETS_READ_ERROR.to_string(), error.to_string()],
                    failed: Some(ErrorKind::Storage),
                }),
            }
        };

        let ssh_secret = match self.ssh_secret {
            Some(secret) => Some(secret),
            None => read(&self.tunnel_ref)?,
        };
        let proxy_secret = read(&self.proxy_ref)?;
        source.has_password = self.password.is_some();
        source.has_tunnel_secret = ssh_secret.is_some();
        source.has_proxy_secret = proxy_secret.is_some();
        source.recorded_bastion_key = self.new_bastion.as_ref().and_then(recorded_key);

        let (files, problems) = read_carried_files(&source);
        source.file_problems = problems;
        let secrets = CopySecrets {
            password: self.password,
            ssh_secret,
            proxy_secret,
            files,
        };

        let name = source.profile.name.clone();
        let mut update = build_form_settings(&source, &name, secrets, self.auth, &self.kept)
            .map_err(|error| Unsent {
                lines: match error {
                    FormBuildError::Refused(refusals) => {
                        refusals.iter().flat_map(form_refusal_lines).collect()
                    }
                    FormBuildError::Build(error) => vec![error.to_string()],
                },
                failed: None,
            })?;
        blank_kept_settings(&mut update.profile, &self.stand_ins);
        update.cleared = self.cleared;
        Ok(update)
    }
}
