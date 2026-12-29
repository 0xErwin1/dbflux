//! `test_profile`: connecting with the settings of the connection form, as the
//! desktop's Test connection does, and closing again. Nothing is written but
//! the audit row.
//!
//! The settings pass the rules an update (a stored connection) or a copy (a
//! new one) applies. The credentials the connect needs, typed or stored, are
//! staged in the store's memory under a one-off profile id, so the connect
//! path of a session reads them without a row or a store entry.

use std::sync::Arc;
use std::time::{Duration, Instant};

use dbflux_core::{
    AccessKind, ConnectionProfile, ProxyAuth, ProxyProfile, SshAuthMethod, ValueRef,
};
use dbflux_ipc::daemon_socket::{OperatorSecret, ProfileUpdate, SecretValue, error_code};
use secrecy::{ExposeSecret, SecretString};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::audit;
use super::proxy_of;
use super::read::is_own_entry;
use super::slots::DATABASE_PASSWORD_ENTRY;
use super::withheld::stripped_login;
use crate::operator::connect::connect_profile;
use crate::operator::copy::{Kept, NormalizedCopy, normalize_copy_in};
use crate::operator::copy_auth::{AuthFrame, AuthPlacement};
use crate::operator::profile_copy::{InlineFrames, oversized_entry_reason, parse_access};
use crate::operator::sessions::{RunningTest, refuse_hop_egress, refuse_unavailable_egress};
use crate::operator::tasks::run_to_completion;
use crate::operator::{
    ChannelError, ClientFeatures, OperatorServer, PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY,
    audit as operator_audit,
};
use crate::store::{StagedCredentials, StoreError, secrets_locked_message};

/// The settings after the server's rules, before anything is connected.
struct Candidate {
    copy: NormalizedCopy,
    auth: Option<AuthPlacement>,
    stored: Option<Stored>,
}

/// What a test of a stored connection may take from it.
struct Stored {
    proxy: Option<ProxyProfile>,
    /// The entries the new settings no longer use, or that were cleared.
    removed: Vec<String>,
}

/// A profile ready to connect, and what it reads until it has.
struct Prepared {
    profile: ConnectionProfile,
    staged: StagedCredentials,
    /// The settings that are not credentials, as text.
    shown: Vec<String>,
}

fn invalid(reason: impl Into<String>) -> ChannelError {
    ChannelError::new(error_code::INVALID_PROFILE, reason)
}

impl OperatorServer {
    /// Runs the test `running` admitted. It ends when that is closed, and is
    /// audited however the connection that asked for it ends.
    pub(in crate::operator) async fn test_profile(
        &self,
        uid: u32,
        features: ClientFeatures,
        running: RunningTest,
        stored: bool,
        settings: ProfileUpdate,
    ) -> Result<Option<u64>, ChannelError> {
        let server = self.clone_shallow();
        run_to_completion(async move {
            server
                .audited_test(uid, features, running, stored, settings)
                .await
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    }

    async fn audited_test(
        &self,
        uid: u32,
        features: ClientFeatures,
        running: RunningTest,
        stored: bool,
        settings: ProfileUpdate,
    ) -> Result<Option<u64>, ChannelError> {
        let text = |key: &str| {
            let value = settings.profile.get(key);
            value
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        };
        let id = stored.then(|| text("id").unwrap_or_default());
        let name = text("name").unwrap_or_default();

        let outcome = tokio::select! {
            biased;
            () = running.session.auth_wait.closed() => Err(ChannelError::new(
                error_code::CONNECT_FAILED,
                "the connection test was cancelled",
            )),
            outcome = self.try_settings(uid, features, &running, stored, settings) => outcome,
        };
        let code = outcome.as_ref().err().map(|failure| failure.code);
        operator_audit::write(
            &self.state,
            audit::test_event(uid, id.as_deref(), &name, code),
            "unable to record the connection test",
        )
        .await;
        outcome
    }

    async fn try_settings(
        &self,
        uid: u32,
        features: ClientFeatures,
        running: &RunningTest,
        stored: bool,
        mut settings: ProfileUpdate,
    ) -> Result<Option<u64>, ChannelError> {
        // The desktop tests a connection that has no name yet.
        if let Some(profile) = settings.profile.as_object_mut()
            && profile
                .get("name")
                .and_then(serde_json::Value::as_str)
                .is_none_or(|name| name.trim().is_empty())
        {
            profile.insert("name".to_string(), "unnamed".into());
        }
        // As the desktop, which shows no time for a pipeline connect.
        let timed = serde_json::from_value::<ConnectionProfile>(settings.profile.clone())
            .is_ok_and(|sent| !sent.uses_pipeline());
        let mut typed: Vec<Zeroizing<String>> = settings
            .secrets
            .iter()
            .map(|entry| Zeroizing::new(entry.value.expose().to_string()))
            .collect();

        let candidate = if stored {
            self.stored_candidate(features, settings).await?
        } else {
            self.new_candidate(features, settings)?
        };
        let prepared = self.stage_candidate(candidate, &mut typed).await?;
        let shown = prepared.shown.clone();
        let opened_in = self
            .open_and_close(uid, running, prepared)
            .await
            .map_err(|failure| without_values(failure, &typed, &shown))?;
        Ok(timed.then(|| u64::try_from(opened_in.as_millis()).unwrap_or(u64::MAX)))
    }

    /// The settings of a connection the machine has, as an update would take
    /// them.
    async fn stored_candidate(
        &self,
        features: ClientFeatures,
        settings: ProfileUpdate,
    ) -> Result<Candidate, ChannelError> {
        let named = settings
            .profile
            .get("id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        // Held to plan, never while connecting.
        let manager = self.state.profile_manager.read().await;
        let live = Uuid::parse_str(&named)
            .ok()
            .and_then(|id| manager.find_by_id(id))
            .ok_or_else(|| {
                ChannelError::new(
                    error_code::UNKNOWN_PROFILE,
                    format!("no profile with id {named}"),
                )
            })?;
        let old = self.stored_profile(live.id).await?.profile;
        let proxy = self.saved_proxy(&old).await?;
        let plan = self.plan_update(features, &old, settings, &manager).await?;
        Ok(Candidate {
            copy: plan.copy,
            auth: plan.auth,
            stored: Some(Stored {
                proxy,
                removed: plan.removed,
            }),
        })
    }

    /// The settings of a new connection, as a copy would take them.
    fn new_candidate(
        &self,
        features: ClientFeatures,
        settings: ProfileUpdate,
    ) -> Result<Candidate, ChannelError> {
        let mut profile: ConnectionProfile = serde_json::from_value(settings.profile)
            .map_err(|error| invalid(format!("the settings are not a connection: {error}")))?;
        let mut entries = settings.secrets;
        if let Some((stripped, password)) = stripped_login(&profile.config) {
            profile.config = stripped;
            if !entries
                .iter()
                .any(|entry| entry.field == DATABASE_PASSWORD_ENTRY)
            {
                entries.push(OperatorSecret {
                    field: DATABASE_PASSWORD_ENTRY.to_string(),
                    value: SecretValue::new(password),
                });
            }
        }
        let inline = InlineFrames {
            ssh_tunnel_profile: settings.ssh_tunnel_profile,
            proxy_profile: settings.proxy_profile,
            declared: features.copy_inline_access,
            managed_access: features.copy_managed_access,
        };
        if (inline.ssh_tunnel_profile.is_some() || inline.proxy_profile.is_some())
            && !inline.declared
        {
            return Err(ChannelError::new(
                error_code::NOT_SUPPORTED,
                "this connection did not declare the copy_inline_access capability in its hello",
            ));
        }
        let mut access = parse_access(inline).map_err(invalid)?;
        let auth = AuthFrame {
            profile: settings.auth_profile,
            declared: features.copy_auth_profile,
        }
        .read()
        .map_err(|(code, reason)| ChannelError::new(code, reason))?;
        access.auth_profile = auth.as_ref().map(AuthPlacement::desktop_id);
        let copy = normalize_copy_in(
            self.egress_mode,
            profile,
            entries,
            settings.bastion_host_key.as_deref(),
            access,
            &self.directories,
            &Kept::default(),
        )
        .map_err(|refusal| {
            ChannelError::new(refusal.code, refusal.reason).with_file_kind(refusal.file_kind)
        })?;
        if let Some(reason) = oversized_entry_reason(&copy) {
            return Err(invalid(reason));
        }
        Ok(Candidate {
            copy,
            auth,
            stored: None,
        })
    }

    /// Stages what the connect reads and points the profile at it. `typed`
    /// gains every staged value, for the failure that may repeat one.
    async fn stage_candidate(
        &self,
        candidate: Candidate,
        typed: &mut Vec<Zeroizing<String>>,
    ) -> Result<Prepared, ChannelError> {
        let Candidate {
            mut copy,
            auth,
            stored,
        } = candidate;
        if let Some(auth) = &auth {
            auth.use_listed(&self.state, &mut copy)
                .await
                .map_err(invalid)?;
        }

        let mut proxy = copy.proxy.take();
        let mut entries: Vec<(String, SecretString)> = copy
            .store_entries
            .iter()
            .map(|entry| (entry.name.clone(), SecretString::from(entry.value.expose())))
            .collect();
        let mut profile = copy.profile;
        if let Some(stored) = stored {
            proxy = proxy.or_else(|| {
                stored
                    .proxy
                    .filter(|row| proxy_of(&profile) == Some(row.id))
            });
            let kept = self.kept_entries(&profile, proxy.as_ref(), &stored.removed, &entries)?;
            entries.extend(kept);
        }
        typed.extend(
            entries
                .iter()
                .map(|(_, value)| Zeroizing::new(value.expose_secret().to_string())),
        );

        let shown = shown_settings(&profile, proxy.as_ref());

        // An id no saved proxy has, so the transport reads the staged one.
        if let Some(row) = &mut proxy {
            row.id = Uuid::new_v4();
            profile.proxy_profile_id = Some(row.id);
            profile.access_kind = Some(AccessKind::Proxy {
                proxy_profile_id: row.id,
            });
        }
        let staged = self.store.stage(entries, proxy);
        point_at_staged(&mut profile, staged.profile_id());
        Ok(Prepared {
            profile,
            staged,
            shown,
        })
    }

    /// The stored values the settings still use and that were not typed. A
    /// locked store refuses only for one the connect cannot do without.
    fn kept_entries(
        &self,
        profile: &ConnectionProfile,
        proxy: Option<&ProxyProfile>,
        removed: &[String],
        sent: &[(String, SecretString)],
    ) -> Result<Vec<(String, SecretString)>, ChannelError> {
        let mut wanted: Vec<(&str, bool)> = profile
            .value_refs
            .iter()
            .filter(|(field, value_ref)| is_own_entry(profile, field, value_ref))
            .map(|(field, _)| (field.as_str(), true))
            .collect();
        if let Some(tunnel) = profile.config.ssh_tunnel() {
            // A key's passphrase is optional.
            let needed = matches!(tunnel.auth_method, SshAuthMethod::Password);
            wanted.push((SSH_SECRET_ENTRY, needed));
        }
        if proxy.is_some_and(|proxy| matches!(proxy.auth, ProxyAuth::Basic { .. })) {
            wanted.push((PROXY_SECRET_ENTRY, true));
        }

        let id = profile.id.to_string();
        let mut kept = Vec::new();
        for (name, needed) in wanted {
            if sent.iter().any(|(entry, _)| entry == name)
                || removed.iter().any(|entry| entry == name)
            {
                continue;
            }
            match self.store.get(&id, name) {
                Ok(value) => kept.push((name.to_string(), value)),
                Err(StoreError::NotFound { .. }) => {}
                Err(error) => match secrets_locked_message(&error) {
                    Some(refusal) if needed => {
                        return Err(ChannelError::new(error_code::SECRETS_LOCKED, refusal));
                    }
                    Some(_) => {}
                    None => {
                        return Err(ChannelError::new(
                            error_code::INTERNAL,
                            format!("cannot read the stored credentials: {error}"),
                        ));
                    }
                },
            }
        }
        Ok(kept)
    }

    /// Opens the connection the way a session does and closes it again.
    async fn open_and_close(
        &self,
        uid: u32,
        running: &RunningTest,
        prepared: Prepared,
    ) -> Result<Duration, ChannelError> {
        let Prepared {
            mut profile,
            staged,
            ..
        } = prepared;
        crate::daemon::egress::admit_profile(
            &self.state.driver_registry,
            &mut profile,
            self.egress_mode,
        )
        .map_err(|reason| ChannelError::new(error_code::DRIVER_UNAVAILABLE, reason))?;
        refuse_unavailable_egress(&self.state, &profile, self.egress_mode)?;
        refuse_hop_egress(&self.state, &profile, self.egress_mode)?;

        let staged = Arc::new(staged);
        let started = Instant::now();
        let (mut connection, lease) = connect_profile(
            &self.state,
            &self.store,
            &profile,
            &operator_audit::operator_actor(uid),
            &running.session.auth_wait,
            self.driver_connect_limit,
            Some(Arc::clone(&staged)),
        )
        .await?;
        let opened_in = started.elapsed();
        tokio::task::spawn_blocking(move || {
            if let Some(connection) = Arc::get_mut(&mut connection)
                && let Err(error) = connection.close()
            {
                log::warn!("a tested connection did not close: {error}");
            }
            drop(connection);
            drop(lease);
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        Ok(opened_in)
    }
}

/// Moves the profile under the staged id, with the references into its own
/// entries.
fn point_at_staged(profile: &mut ConnectionProfile, staged: Uuid) {
    let own: Vec<String> = profile
        .value_refs
        .iter()
        .filter(|(field, value_ref)| is_own_entry(profile, field, value_ref))
        .map(|(field, _)| field.clone())
        .collect();
    profile.id = staged;
    for field in own {
        if let Some(ValueRef::Secret { locator, .. }) = profile.value_refs.get_mut(&field) {
            *locator = format!("{staged}/{field}");
        }
    }
}

/// The text of every setting that is not a credential: what a desktop is
/// shown of the connection.
fn shown_settings(profile: &ConnectionProfile, proxy: Option<&ProxyProfile>) -> Vec<String> {
    fn collect(value: &serde_json::Value, texts: &mut Vec<String>) {
        match value {
            serde_json::Value::String(text) => texts.push(dbflux_core::sanitize_uri(text)),
            serde_json::Value::Number(number) => texts.push(number.to_string()),
            serde_json::Value::Array(items) => {
                items.iter().for_each(|item| collect(item, texts));
            }
            serde_json::Value::Object(fields) => fields
                .iter()
                // Generated ids and references into the store, not settings.
                .filter(|(key, _)| {
                    !matches!(
                        key.as_str(),
                        "id" | "value_refs" | "proxy_profile_id" | "auth_profile_id"
                    )
                })
                .for_each(|(_, field)| collect(field, texts)),
            serde_json::Value::Null | serde_json::Value::Bool(_) => {}
        }
    }

    let mut texts = Vec::new();
    for value in [serde_json::to_value(profile), serde_json::to_value(proxy)]
        .into_iter()
        .flatten()
    {
        collect(&value, &mut texts);
    }
    texts
}

/// A value shorter than this is replaced only where it is not part of a word.
const SHORTEST_REPLACED_ANYWHERE: usize = 4;

/// A driver may repeat what it was given in its error. A value the settings
/// show as well stays: replacing it would tell that it is the credential.
fn without_values(
    mut failure: ChannelError,
    values: &[Zeroizing<String>],
    shown: &[String],
) -> ChannelError {
    let mut longest_first: Vec<&str> = values
        .iter()
        .map(|value| value.as_str())
        .filter(|value| !value.trim().is_empty())
        .filter(|value| !shown.iter().any(|text| text.contains(value)))
        .collect();
    longest_first.sort_by_key(|value| std::cmp::Reverse(value.len()));
    for value in longest_first {
        failure.message = if value.chars().count() < SHORTEST_REPLACED_ANYWHERE {
            without_word(&failure.message, value)
        } else {
            failure.message.replace(value, "***")
        };
    }
    failure
}

/// `message` with `value` replaced where no letter or digit touches it.
fn without_word(message: &str, value: &str) -> String {
    let mut kept = String::with_capacity(message.len());
    let mut copied = 0;
    for (start, found) in message.match_indices(value) {
        let end = start + found.len();
        let inside_word = message[..start].ends_with(char::is_alphanumeric)
            || message[end..].starts_with(char::is_alphanumeric);
        if !inside_word {
            kept.push_str(&message[copied..start]);
            kept.push_str("***");
            copied = end;
        }
    }
    kept.push_str(&message[copied..]);
    kept
}
