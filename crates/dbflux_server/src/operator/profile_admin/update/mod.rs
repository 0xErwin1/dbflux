//! `update_profile`: replacing the settings of one connection, a rename being
//! one such update.
//!
//! The registry's write lock is held from the read of the old profile until
//! the new one is registered, so an update never revives a removed connection
//! and two updates never mix. An update that carries an auth profile takes the
//! AWS config gate before it, the one order every path uses. Under the lock:
//! the old profile read from its rows, the checks ([`plan`]), the required
//! audit row, the AWS config section of a new auth profile, the store in one
//! publication, the proxy row and the profile row. A failure puts back what
//! was already written, and says so when it cannot.

pub(super) mod plan;

use std::path::Path;

use dbflux_core::{ConnectionProfile, ProfileManager, ProxyProfile};
use dbflux_ipc::daemon_socket::{OperatorEvent, ProfileUpdate, error_code};
use secrecy::SecretString;
use uuid::Uuid;

use self::plan::UpdatePlan;
use super::audit;
use super::slots::holds_stored_credentials;
use crate::operator::copy_auth::{ConfigGate, PlacedAuth, config_gate};
use crate::operator::tasks::run_to_completion;
use crate::operator::{ChannelError, ClientFeatures, OperatorServer, audit as operator_audit};
use crate::store::{SecretStoreHandle, StoreError};

/// What an update did.
pub(in crate::operator) struct Updated {
    pub(in crate::operator) profile_id: String,
    pub(in crate::operator) sessions_closed: u32,
    pub(in crate::operator) warning: Option<String>,
    /// The name of the auth profile the update carried, and whether it was
    /// added.
    pub(in crate::operator) auth: Option<(String, bool)>,
}

/// Why the rows were not written, and what could not be put back.
struct WriteFailure {
    code: &'static str,
    message: String,
    cleanup: Vec<String>,
}

/// Everything the blocking writes need.
struct Writes {
    store: SecretStoreHandle,
    database: Option<std::path::PathBuf>,
    profile: ConnectionProfile,
    set: Vec<(String, SecretString)>,
    removed: Vec<String>,
    proxy: Option<ProxyProfile>,
    previous_proxy: Option<ProxyProfile>,
    orphan_proxy: Option<Uuid>,
}

impl OperatorServer {
    pub(in crate::operator) async fn update_profile(
        &self,
        uid: u32,
        features: ClientFeatures,
        update: ProfileUpdate,
    ) -> Result<Updated, ChannelError> {
        let finishing = self.clone_shallow();
        run_to_completion(async move { finishing.finish_update(uid, features, update).await })
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    }

    async fn finish_update(
        &self,
        uid: u32,
        features: ClientFeatures,
        update: ProfileUpdate,
    ) -> Result<Updated, ChannelError> {
        let named = update
            .profile
            .get("id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let sent: Vec<String> = update
            .secrets
            .iter()
            .map(|entry| entry.field.clone())
            .collect();
        let cleared = update.cleared.clone();

        let gate = match update.auth_profile {
            Some(_) => Some(config_gate().await),
            None => None,
        };
        let mut manager = self.state.profile_manager.write().await;
        let load_error = Uuid::parse_str(&named)
            .ok()
            .and_then(|id| self.lasting_load_error(&manager, id));
        let applied = self
            .apply_update(uid, features, &named, update, &manager, gate)
            .await;
        let (profile, warning, auth) = match applied {
            Ok(applied) => applied,
            Err(failure) => {
                operator_audit::write(
                    &self.state,
                    audit::update_refused_event(uid, &named, failure.code, &sent, &cleared),
                    "unable to record the refused update",
                )
                .await;
                return Err(failure);
            }
        };
        let profile_id = profile.id.to_string();
        self.replace_registered(&mut manager, profile, load_error);
        drop(manager);

        if auth.is_some() {
            self.state.refresh_reflected_auth_profiles().await;
        }
        let sessions_closed = self.close_profile_sessions(&profile_id).await;
        self.events.announce(&OperatorEvent::ProfileUpdated {
            profile_id: profile_id.clone(),
        });
        Ok(Updated {
            profile_id,
            sessions_closed,
            warning,
            auth,
        })
    }

    /// Checks and writes the update; the caller registers the profile.
    async fn apply_update(
        &self,
        uid: u32,
        features: ClientFeatures,
        named: &str,
        update: ProfileUpdate,
        manager: &ProfileManager,
        gate: Option<ConfigGate>,
    ) -> Result<(ConnectionProfile, Option<String>, Option<(String, bool)>), ChannelError> {
        let live = Uuid::parse_str(named)
            .ok()
            .and_then(|id| manager.find_by_id(id))
            .cloned()
            .ok_or_else(|| {
                ChannelError::new(
                    error_code::UNKNOWN_PROFILE,
                    format!("no profile with id {named}"),
                )
            })?;
        let stored = self.stored_profile(live.id).await?;
        if !stored.hooks_complete {
            return Err(ChannelError::new(
                error_code::INVALID_PROFILE,
                "some stored hooks of this connection cannot be read by this server, so \
                 changing it would lose them",
            ));
        }
        let old = stored.profile;
        let doing = "editing a connection with its stored credentials";
        if holds_stored_credentials(&old) || !update.secrets.is_empty() {
            self.require_writable_store(doing)?;
        }

        let mut plan = self.plan_update(features, &old, update, manager).await?;
        if !plan.copy.store_entries.is_empty() {
            self.require_writable_store(doing)?;
        }

        let stored: Vec<&str> = plan
            .copy
            .store_entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect();
        let event = audit::update_event(
            uid,
            named,
            &plan.copy.profile.name,
            &plan.fields,
            &stored,
            &plan.removed,
        );
        operator_audit::write_required(&self.state, event, "the update of the connection")
            .await
            .map_err(|failure| ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure))?;

        let placed = match (plan.auth.take(), gate) {
            (Some(auth), Some(gate)) => Some(
                auth.place(gate, &self.state, &mut plan.copy)
                    .await
                    .map_err(|reason| ChannelError::new(error_code::INTERNAL, reason))?,
            ),
            _ => None,
        };
        // The registry keeps the hooks as the daemon resolved them; the rows
        // keep the ones they had.
        let mut profile = plan.copy.profile.clone();
        if let Err(reason) = crate::daemon::egress::admit_profile(
            &self.state.driver_registry,
            &mut profile,
            self.egress_mode,
        ) {
            let failure = WriteFailure {
                code: error_code::DRIVER_UNAVAILABLE,
                message: reason,
                cleanup: Vec::new(),
            };
            return Err(self.undo_auth(uid, named, placed, failure).await);
        }
        profile.hooks = live.hooks;
        profile.hook_bindings = live.hook_bindings;
        let audited_auth = placed.as_ref().map(|placed| {
            let (name, added) = placed.audited();
            (name.to_string(), added)
        });
        match self.write_update(plan).await {
            Ok(warning) => Ok((profile, warning, audited_auth)),
            Err(failure) => Err(self.undo_auth(uid, named, placed, failure).await),
        }
    }

    /// Takes the auth profile back after a failed write and reports everything
    /// that is left behind.
    async fn undo_auth(
        &self,
        uid: u32,
        profile_id: &str,
        placed: Option<PlacedAuth>,
        mut failure: WriteFailure,
    ) -> ChannelError {
        if let Some(placed) = placed {
            failure.cleanup.extend(placed.undo().await);
        }
        if !failure.cleanup.is_empty() {
            operator_audit::write(
                &self.state,
                audit::update_incomplete_event(uid, profile_id, &failure.cleanup),
                "unable to record the incomplete update",
            )
            .await;
        }
        let mut message = failure.message;
        if !failure.cleanup.is_empty() {
            message = format!(
                "{message}; the update could not be fully undone ({}), so connection \
                 {profile_id} may hold a mix of the old and new settings: check it and save it \
                 again",
                failure.cleanup.join("; ")
            );
        }
        ChannelError::new(failure.code, message)
    }

    async fn write_update(&self, plan: UpdatePlan) -> Result<Option<String>, WriteFailure> {
        let writes = Writes {
            store: self.store.clone(),
            database: self.state.profile_store_path.clone(),
            set: plan
                .copy
                .store_entries
                .iter()
                .map(|entry| (entry.name.clone(), SecretString::from(entry.value.expose())))
                .collect(),
            profile: plan.copy.profile,
            removed: plan.removed,
            proxy: plan.copy.proxy,
            previous_proxy: plan.previous_proxy,
            orphan_proxy: plan.orphan_proxy,
        };
        tokio::task::spawn_blocking(move || writes.run())
            .await
            .unwrap_or_else(|error| {
                Err(WriteFailure {
                    code: error_code::INTERNAL,
                    message: error.to_string(),
                    cleanup: vec!["the update did not finish".to_string()],
                })
            })
    }

    /// The load error of `id` that an update does not resolve: one the loader
    /// recorded, such as a hook that cannot be read. An egress refusal is
    /// judged again from the new settings.
    fn lasting_load_error(&self, manager: &ProfileManager, id: Uuid) -> Option<String> {
        let error = manager.profile_load_error(id)?.to_string();
        let mut probe = manager.find_by_id(id)?.clone();
        let drivers = &self.state.driver_registry;
        let egress = crate::daemon::egress::admit_profile(drivers, &mut probe, self.egress_mode)
            .err()
            .or_else(|| {
                crate::daemon::egress::check_hop_egress_in(drivers, &probe, self.egress_mode)
                    .err()
                    .map(|refusal| refusal.to_string())
            });
        (egress.as_ref() != Some(&error)).then_some(error)
    }

    /// Puts the edited profile where the old one was in the registry.
    fn replace_registered(
        &self,
        manager: &mut ProfileManager,
        profile: ConnectionProfile,
        load_error: Option<String>,
    ) {
        let Some(index) = manager
            .profiles
            .iter()
            .position(|other| other.id == profile.id)
        else {
            return;
        };
        manager.remove(index);
        match load_error {
            Some(error) => manager.add_with_load_error(profile, error),
            None => self.register_in(manager, profile),
        }
        if let Some(registered) = manager.profiles.pop() {
            manager.profiles.insert(index, registered);
        }
    }
}

/// The values the changed entries have now, to put them back.
type Previous = Vec<(String, Option<SecretString>)>;

impl Writes {
    /// Store, proxy row, profile row, then the row nothing uses any more.
    /// Returns the warning of an update that is in place.
    fn run(self) -> Result<Option<String>, WriteFailure> {
        let plain = |message: String| WriteFailure {
            code: error_code::INTERNAL,
            message,
            cleanup: Vec::new(),
        };
        let Some(database) = self.database.as_deref() else {
            return Err(plain(
                "no profile store path on this daemon state".to_string(),
            ));
        };
        let id = self.profile.id.to_string();
        let (previous, mut warning) = self.write_store(&id)?;

        if let Err(message) = self.save_rows(database) {
            let mut failure = plain(message);
            failure.cleanup = self.restore(database, &id, &previous);
            return Err(failure);
        }

        if let Some(orphan) = self.orphan_proxy
            && let Err(error) = dbflux_app::config_loader::delete_proxy_profile_at(database, orphan)
        {
            let leftover = format!(
                "the update was applied, but the proxy row {orphan} could not be removed: {error}"
            );
            warning = Some(match warning {
                Some(warning) => format!("{warning}; {leftover}"),
                None => leftover,
            });
        }
        Ok(warning)
    }

    fn write_store(&self, id: &str) -> Result<(Previous, Option<String>), WriteFailure> {
        if self.set.is_empty() && self.removed.is_empty() {
            return Ok((Vec::new(), None));
        }
        let refused = |error: StoreError| WriteFailure {
            code: if crate::store::secrets_locked_message(&error).is_some() {
                error_code::SECRETS_LOCKED
            } else {
                error_code::INTERNAL
            },
            message: format!("the stored credentials were not changed: {error}"),
            cleanup: Vec::new(),
        };
        let previous = self
            .set
            .iter()
            .map(|(name, _)| name)
            .chain(&self.removed)
            .map(|name| match self.store.get(id, name) {
                Ok(value) => Ok((name.clone(), Some(value))),
                Err(StoreError::NotFound { .. }) => Ok((name.clone(), None)),
                Err(error) => Err(refused(error)),
            })
            .collect::<Result<Previous, WriteFailure>>()?;

        let batch: Vec<(&str, &SecretString)> = self
            .set
            .iter()
            .map(|(name, value)| (name.as_str(), value))
            .collect();
        let removals: Vec<&str> = self.removed.iter().map(String::as_str).collect();
        match self.store.set_batch_removing(id, &batch, &removals) {
            Ok(()) => Ok((previous, None)),
            Err(error @ StoreError::NotDurable { .. }) => Ok((
                previous,
                Some(format!(
                    "the update was applied and is kept, but it may not survive a crash: {error}"
                )),
            )),
            Err(error) => Err(refused(error)),
        }
    }

    /// The proxy row goes first, so the profile row never names one that is
    /// not there.
    fn save_rows(&self, database: &Path) -> Result<(), String> {
        if let Some(proxy) = &self.proxy {
            dbflux_app::config_loader::save_proxy_profile_at(database, proxy)
                .map_err(|error| format!("the proxy profile was not saved: {error}"))?;
        }
        dbflux_app::config_loader::save_profile_at(database, &self.profile)
            .map_err(|error| format!("the profile was not saved: {error}"))
    }

    /// Puts the proxy row and the store entries back; returns what could not
    /// be.
    fn restore(&self, database: &Path, id: &str, previous: &Previous) -> Vec<String> {
        let mut left = Vec::new();
        let proxy = match (&self.previous_proxy, &self.proxy) {
            (Some(previous), _) => {
                dbflux_app::config_loader::save_proxy_profile_at(database, previous)
            }
            (None, Some(added)) => {
                dbflux_app::config_loader::delete_proxy_profile_at(database, added.id)
            }
            (None, None) => Ok(()),
        };
        if let Err(error) = proxy {
            left.push(format!("the proxy row: {error}"));
        }

        if previous.is_empty() {
            return left;
        }
        let batch: Vec<(&str, &SecretString)> = previous
            .iter()
            .filter_map(|(name, value)| value.as_ref().map(|value| (name.as_str(), value)))
            .collect();
        let added: Vec<&str> = previous
            .iter()
            .filter(|(_, value)| value.is_none())
            .map(|(name, _)| name.as_str())
            .collect();
        // Entries put back but not synced are reported too.
        if let Err(error) = self.store.set_batch_removing(id, &batch, &added) {
            left.push(format!("the store entries: {error}"));
        }
        left
    }
}
