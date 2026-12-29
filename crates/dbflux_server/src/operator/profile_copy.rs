//! Copying a profile from the desktop into the daemon: the normalization is
//! `copy.rs`; this is the transaction around it — validation, the store
//! batch, the profile save, the rollback and the audit row (C5, C11).

use dbflux_ipc::daemon_socket::OperatorSecret;
use dbflux_ipc::daemon_socket::error_code;
use secrecy::SecretString;

use super::copy::{Kept, NormalizedCopy, normalize_copy_in};
use super::copy_auth::{AuthFrame, AuthPlacement, PlacedAuth, config_gate};
use super::inline_access::InlineAccess;
use super::tasks::run_to_completion;
use super::{ChannelError, OperatorServer, audit};
use crate::store::{SecretStoreHandle, StoreError, StoreStatus};

#[derive(Debug)]
pub(super) struct CopiedProfile {
    pub(super) profile_id: String,
    pub(super) warning: Option<String>,
    /// What happened to the auth profile the copy carried.
    pub(super) auth: Option<PlacedAuth>,
}

#[derive(Debug)]
pub(super) enum Publication {
    Durable,
    /// Everything is in place, but the store's directory sync failed, so the
    /// new content may not survive a crash. Carries the store's explanation.
    NotDurable(String),
}

/// The saved profiles a copy frame carries beside the profile, still as JSON,
/// and whether the connection may send them.
#[derive(Debug, Default)]
pub(super) struct InlineFrames {
    pub(super) ssh_tunnel_profile: Option<serde_json::Value>,
    pub(super) proxy_profile: Option<serde_json::Value>,
    pub(super) declared: bool,
    /// Whether the connection declared `copy_managed_access`.
    pub(super) managed_access: bool,
}

impl InlineFrames {
    fn carries_any(&self) -> bool {
        self.ssh_tunnel_profile.is_some() || self.proxy_profile.is_some()
    }
}

/// Reads one carried saved profile out of its frame field.
fn parse_carried<T: serde::de::DeserializeOwned>(
    value: Option<serde_json::Value>,
    field: &str,
) -> Result<Option<T>, String> {
    value
        .map(|value| {
            serde_json::from_value(value)
                .map_err(|error| format!("'{field}' is not a saved profile: {error}"))
        })
        .transpose()
}

impl OperatorServer {
    pub(super) async fn copy_profile(
        &self,
        uid: u32,
        profile_json: serde_json::Value,
        secrets: Vec<OperatorSecret>,
        bastion_host_key: Option<String>,
        inline: InlineFrames,
        auth: AuthFrame,
    ) -> Result<CopiedProfile, ChannelError> {
        let profile: dbflux_core::ConnectionProfile = serde_json::from_value(profile_json)
            .map_err(|error| {
                ChannelError::new(
                    error_code::INVALID_PROFILE,
                    format!("the copied profile is not a connection profile: {error}"),
                )
            })?;
        let source_id = profile.id.to_string();

        if inline.carries_any() && !inline.declared {
            return Err(self
                .refuse_copy(
                    uid,
                    &source_id,
                    error_code::NOT_SUPPORTED,
                    "this connection did not declare the copy_inline_access capability in its \
                     hello, so the daemon does not take saved SSH tunnel or proxy profiles on \
                     it"
                    .to_string(),
                )
                .await);
        }
        let mut access = match parse_access(inline) {
            Ok(access) => access,
            Err(reason) => {
                return Err(self
                    .refuse_copy(uid, &source_id, error_code::INVALID_PROFILE, reason)
                    .await);
            }
        };
        let auth = match auth.read() {
            Ok(auth) => auth,
            Err((code, reason)) => {
                return Err(self.refuse_copy(uid, &source_id, code, reason).await);
            }
        };
        access.auth_profile = auth.as_ref().map(AuthPlacement::desktop_id);

        let mut normalized = match normalize_copy_in(
            self.egress_mode,
            profile,
            secrets,
            bastion_host_key.as_deref(),
            access,
            &self.directories,
            &Kept::default(),
        ) {
            Ok(normalized) => normalized,
            Err(refusal) => {
                return Err(self
                    .refuse_copy(uid, &source_id, refusal.code, refusal.reason)
                    .await
                    .with_file_kind(refusal.file_kind));
            }
        };

        // A copy enters like every profile the daemon serves: over verified
        // TLS in strict mode, as it names in relaxed, or not at all.
        if let Err(reason) = crate::daemon::egress::admit_profile(
            &self.state.driver_registry,
            &mut normalized.profile,
            self.egress_mode,
        ) {
            return Err(self
                .refuse_copy(uid, &source_id, error_code::DRIVER_UNAVAILABLE, reason)
                .await);
        }

        // The whole batch is validated before anything is written: an entry
        // the store cannot take refuses the copy with nothing published
        // under an id the caller never receives, and a retry's fresh id never
        // has to clean up after this attempt.
        if let Some(reason) = oversized_entry_reason(&normalized) {
            return Err(self
                .refuse_copy(uid, &source_id, error_code::INVALID_PROFILE, reason)
                .await);
        }

        if let Some(auth) = &auth
            && let Err(reason) = auth.check_settings(&self.state, &normalized)
        {
            return Err(self
                .refuse_copy(uid, &source_id, error_code::INVALID_PROFILE, reason)
                .await);
        }

        // The store must be unlocked before anything is written, so a locked
        // daemon refuses the copy without touching the profile database.
        if let Err(refusal) = self.require_unlocked_store() {
            return Err(self
                .refuse_copy(uid, &source_id, refusal.code, refusal.message)
                .await);
        }

        // Publication, the required audit row and the rollback are one unit
        // that the connection's own end cannot interrupt: a copy published
        // and then abandoned before its row exists would survive a restart
        // with no trace of who put it there.
        let finishing = self.clone_shallow();
        run_to_completion(async move {
            finishing
                .finish_copy(uid, &source_id, normalized, auth)
                .await
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    }

    /// Records the request, publishes the copy, writes its required result row
    /// and registers it.
    ///
    /// Nothing is written before the request row is (C11), so a daemon that
    /// stops in the middle leaves a record of who asked. A copy whose result
    /// row cannot be written is undone, so the daemon never serves a profile
    /// and holds its values with no trace of who put them there. The live
    /// registry takes the profile only after that row is written.
    async fn finish_copy(
        &self,
        uid: u32,
        source_id: &str,
        mut normalized: NormalizedCopy,
        auth: Option<AuthPlacement>,
    ) -> Result<CopiedProfile, ChannelError> {
        let request = audit::copy_requested_event(
            uid,
            source_id,
            &normalized.profile.id.to_string(),
            auth.as_ref().map(AuthPlacement::desktop_name),
        );
        audit::write_required(&self.state, request, "the operator copy")
            .await
            .map_err(|failure| ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure))?;

        // The AWS config is written first, because the profile saved below
        // names what ended up there; every failure after it takes it back.
        let placed = match auth {
            None => None,
            Some(auth) => match auth
                .place(config_gate().await, &self.state, &mut normalized)
                .await
            {
                Ok(placed) => Some(placed),
                Err(reason) => {
                    let failure = ChannelError::new(error_code::INTERNAL, reason);
                    let new_id = normalized.profile.id.to_string();
                    self.audit_failed_copy(uid, source_id, Some(&new_id), &failure)
                        .await;
                    return Err(failure);
                }
            },
        };
        let publication = match self.publish_copy(uid, source_id, &normalized).await {
            Ok(publication) => publication,
            Err(mut failure) => {
                let profile_id = normalized.profile.id.to_string();
                if let Some(placed) = placed {
                    let cleanup = placed.undo().await;
                    self.audit_residue(uid, source_id, &profile_id, &failure.message, &cleanup)
                        .await;
                    failure.message = copy_failure_message(&failure.message, &cleanup, &profile_id);
                }
                self.audit_failed_copy(uid, source_id, Some(&profile_id), &failure)
                    .await;
                return Err(failure);
            }
        };
        let warning = match publication {
            Publication::Durable => None,
            Publication::NotDurable(explanation) => {
                log::warn!(
                    "the copy {} is in place but not durable: {explanation}",
                    normalized.profile.id
                );
                Some(format!("the copy was applied and is kept: {explanation}"))
            }
        };

        let name = normalized.profile.name.clone();
        let new_id = normalized.profile.id;
        let entry_count = normalized.store_entries.len();
        let event = audit::copy_event(
            uid,
            source_id,
            &new_id.to_string(),
            &name,
            entry_count,
            warning.as_deref(),
            placed.as_ref().map(PlacedAuth::audited),
        );
        if let Err(failure) = audit::write_required(&self.state, event, "the operator copy").await {
            let mut cleanup = self.undo_copy(&normalized).await;
            if let Some(placed) = placed {
                cleanup.extend(placed.undo().await);
            }
            self.audit_residue(uid, source_id, &new_id.to_string(), &failure, &cleanup)
                .await;
            return Err(ChannelError::new(
                error_code::AUDIT_UNAVAILABLE,
                copy_failure_message(&failure, &cleanup, &new_id.to_string()),
            ));
        }
        if placed.is_some() {
            self.state.refresh_reflected_auth_profiles().await;
        }
        self.register_copy(normalized.profile).await;

        Ok(CopiedProfile {
            profile_id: new_id.to_string(),
            warning,
            auth: placed,
        })
    }

    /// Puts the copied profile in the live registry.
    async fn register_copy(&self, profile: dbflux_core::ConnectionProfile) {
        let mut manager = self.state.profile_manager.write().await;
        self.register_in(&mut manager, profile);
    }

    /// Adds `profile` to a registry the caller holds, with its load error when
    /// its hop cannot be served.
    pub(super) fn register_in(
        &self,
        manager: &mut dbflux_core::ProfileManager,
        profile: dbflux_core::ConnectionProfile,
    ) {
        match crate::daemon::egress::check_hop_egress_in(
            &self.state.driver_registry,
            &profile,
            self.egress_mode,
        ) {
            // The agent socket connects through the same manager and reads
            // the load error, so a profile whose hop the daemon cannot give a
            // stream is refused there as well.
            Err(refusal) => manager.add_with_load_error(profile, refusal.to_string()),
            Ok(()) => manager.add(profile),
        }
    }

    /// Records what a failed copy could not take back, if anything.
    pub(super) async fn audit_residue(
        &self,
        uid: u32,
        source_id: &str,
        profile_id: &str,
        failure: &str,
        cleanup: &[String],
    ) {
        if cleanup.is_empty() {
            return;
        }
        audit::write(
            &self.state,
            audit::copy_rollback_failed_event(uid, source_id, profile_id, failure, cleanup),
            "unable to record the failed rollback of a copy",
        )
        .await;
    }

    /// Audits a refused copy and builds the refusal that answers it.
    async fn refuse_copy(
        &self,
        uid: u32,
        source_id: &str,
        code: &'static str,
        reason: String,
    ) -> ChannelError {
        let refusal = ChannelError::new(code, reason);
        self.audit_failed_copy(uid, source_id, None, &refusal).await;
        refusal
    }

    /// Records a copy that ended in `failure`. `new_id` is the id its request
    /// row names; a refusal by validation has no such row.
    async fn audit_failed_copy(
        &self,
        uid: u32,
        source_id: &str,
        new_id: Option<&str>,
        failure: &ChannelError,
    ) {
        audit::write(
            &self.state,
            audit::copy_refused_event(uid, source_id, new_id, failure.code, &failure.message),
            "unable to record the failed copy",
        )
        .await;
    }

    fn require_unlocked_store(&self) -> Result<(), ChannelError> {
        match self.store.status() {
            StoreStatus::Unlocked => Ok(()),
            StoreStatus::MissingFile => Err(ChannelError::new(
                error_code::STORE_NOT_INITIALIZED,
                "no secret store exists on this daemon; run dbflux-server store init first",
            )),
            StoreStatus::Locked => Err(ChannelError::new(
                error_code::SECRETS_LOCKED,
                "secrets_locked: the encrypted secret store is locked; unlock it before \
                 copying profiles",
            )),
        }
    }

    /// Writes the store batch and the profile row on the blocking pool.
    ///
    /// The blocking task runs to its end even when the connection that asked
    /// for the copy is torn down meanwhile — aborting a task cannot stop a
    /// blocking call — so the rollback lives inside it: a failure between the
    /// batch and the profile save removes the batch before the task returns.
    /// The values move into `SecretString`s, which zeroize on drop.
    async fn publish_copy(
        &self,
        uid: u32,
        source_id: &str,
        normalized: &NormalizedCopy,
    ) -> Result<Publication, ChannelError> {
        let entries: Vec<(String, SecretString)> = normalized
            .store_entries
            .iter()
            .map(|entry| (entry.name.clone(), SecretString::from(entry.value.expose())))
            .collect();
        let store = self.store.clone();
        let profile = normalized.profile.clone();
        let proxy = normalized.proxy.clone();
        let db_path = self.state.profile_store_path.clone();
        let published = tokio::task::spawn_blocking(move || {
            publish_blocking(
                &store,
                &profile,
                proxy.as_ref(),
                &entries,
                db_path.as_deref(),
            )
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        match published {
            Ok(publication) => Ok(publication),
            Err(failure) => {
                let profile_id = normalized.profile.id.to_string();
                if !failure.cleanup.is_empty() {
                    log::warn!(
                        "the failed copy {profile_id} could not be fully undone: {}",
                        failure.cleanup.join("; ")
                    );
                    audit::write(
                        &self.state,
                        audit::copy_rollback_failed_event(
                            uid,
                            source_id,
                            &profile_id,
                            &failure.message,
                            &failure.cleanup,
                        ),
                        "unable to record the failed rollback of a copy",
                    )
                    .await;
                }
                Err(ChannelError::new(
                    error_code::INTERNAL,
                    failure.reply(&profile_id),
                ))
            }
        }
    }

    /// Takes a published copy back: its store entries and its profile row.
    /// Returns what could not be removed; empty is a clean rollback.
    async fn undo_copy(&self, normalized: &NormalizedCopy) -> Vec<String> {
        let store = self.store.clone();
        let db_path = self.state.profile_store_path.clone();
        let profile_id = normalized.profile.id;
        let proxy_id = normalized.proxy.as_ref().map(|proxy| proxy.id);
        let undone = tokio::task::spawn_blocking(move || {
            let mut failures = Vec::new();
            if let Err(error) = store.remove_profile(&profile_id.to_string()) {
                failures.push(format!("the store entries: {error}"));
            }
            match db_path.as_deref() {
                Some(path) => {
                    if let Err(error) =
                        dbflux_app::config_loader::delete_profile_at(path, profile_id)
                    {
                        failures.push(format!("the profile row: {error}"));
                    }
                    if let Some(proxy_id) = proxy_id
                        && let Err(error) =
                            dbflux_app::config_loader::delete_proxy_profile_at(path, proxy_id)
                    {
                        failures.push(format!("the proxy row: {error}"));
                    }
                }
                None => failures.push("no profile store path on this daemon state".to_string()),
            }
            failures
        })
        .await;
        let failures = match undone {
            Ok(failures) => failures,
            Err(error) => vec![format!("the rollback did not finish: {error}")],
        };
        if !failures.is_empty() {
            log::warn!(
                "the unaudited copy {profile_id} could not be fully undone: {}",
                failures.join("; ")
            );
        }
        failures
    }
}

/// The reply for a copy that was not carried out: `failure` says why, and a
/// rollback that left something behind names the profile and what remains,
/// because that copy can come back at the next start.
pub(super) fn copy_failure_message(
    failure: &str,
    cleanup_failures: &[String],
    profile_id: &str,
) -> String {
    if cleanup_failures.is_empty() {
        return failure.to_string();
    }
    format!(
        "{failure}; the copy {profile_id} could not be fully undone and may remain on this \
         daemon ({}); remove it with its profile id before the next start",
        cleanup_failures.join("; ")
    )
}

/// The store batch and the profile save, as one unit: the batch is removed
/// again when the save fails, however it fails. A batch the store replaced but
/// could not sync ([`StoreError::NotDurable`]) is applied, not failed: the
/// save goes on and the outcome says it may not survive a crash.
fn publish_blocking(
    store: &SecretStoreHandle,
    profile: &dbflux_core::ConnectionProfile,
    proxy: Option<&dbflux_core::ProxyProfile>,
    entries: &[(String, SecretString)],
    db_path: Option<&std::path::Path>,
) -> Result<Publication, PublishFailure> {
    publish_with(store, profile, entries, || {
        let db_path =
            db_path.ok_or_else(|| "no profile store path on this daemon state".to_string())?;
        // The proxy row goes first, so a profile row never references a proxy
        // that is not there; a failed profile save takes the proxy row back.
        if let Some(proxy) = proxy {
            dbflux_app::config_loader::save_proxy_profile_at(db_path, proxy)
                .map_err(|error| format!("the proxy profile was not saved: {error}"))?;
        }
        if let Err(error) = dbflux_app::config_loader::save_profile_at(db_path, profile) {
            let mut message = error.to_string();
            if let Some(proxy) = proxy
                && let Err(cleanup) =
                    dbflux_app::config_loader::delete_proxy_profile_at(db_path, proxy.id)
            {
                message.push_str(&format!(
                    "; the proxy row {} could not be removed: {cleanup}",
                    proxy.id
                ));
            }
            return Err(message);
        }
        Ok(())
    })
}

/// Why a copy was not published: the reason, and what the rollback could not
/// remove (empty when nothing is left behind).
#[derive(Debug)]
pub(super) struct PublishFailure {
    pub(super) message: String,
    pub(super) cleanup: Vec<String>,
}

impl PublishFailure {
    fn plain(message: String) -> Self {
        Self {
            message,
            cleanup: Vec::new(),
        }
    }

    /// The reply for the operator: a rollback that left secret entries behind
    /// names the profile id they remain under.
    pub(super) fn reply(&self, profile_id: &str) -> String {
        if self.cleanup.is_empty() {
            return self.message.clone();
        }
        format!(
            "{}; the copy failed and its secret entries may remain under profile id \
             {profile_id} ({}); remove them from the secret store",
            self.message,
            self.cleanup.join("; ")
        )
    }
}

/// [`publish_blocking`] with the profile save as a closure. The rollback after
/// a failed save is explicit, so its own failure is reported, not only logged.
pub(super) fn publish_with(
    store: &SecretStoreHandle,
    profile: &dbflux_core::ConnectionProfile,
    entries: &[(String, SecretString)],
    save: impl FnOnce() -> Result<(), String>,
) -> Result<Publication, PublishFailure> {
    // One publication for the whole batch, under one lock and one reload: a
    // batch that fails partway writes nothing.
    let batch: Vec<(&str, &SecretString)> = entries
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    let publication = match store.set_batch(&profile.id.to_string(), &batch) {
        Ok(()) => Publication::Durable,
        Err(error @ StoreError::NotDurable { .. }) => Publication::NotDurable(error.to_string()),
        Err(error) => return Err(PublishFailure::plain(error.to_string())),
    };
    let published = PublishedBatch::new(store, profile.id.to_string());
    match save() {
        Ok(()) => {
            published.keep();
            Ok(publication)
        }
        Err(message) => {
            let cleanup = match published.rollback() {
                Ok(()) => Vec::new(),
                Err(error) => vec![format!("the store entries: {error}")],
            };
            Err(PublishFailure { message, cleanup })
        }
    }
}

/// A store batch published for a profile whose save has not succeeded yet.
/// Dropped without [`PublishedBatch::keep`] — an error return or a panic —
/// it removes the entries (the safety net for a panic; the save-failure path
/// calls [`PublishedBatch::rollback`] to see the outcome): a copy is always a fresh id, so removing that id's
/// entries is the exact rollback.
pub(super) struct PublishedBatch<'a> {
    store: &'a SecretStoreHandle,
    profile_id: String,
    kept: bool,
}

impl<'a> PublishedBatch<'a> {
    pub(super) fn new(store: &'a SecretStoreHandle, profile_id: String) -> Self {
        Self {
            store,
            profile_id,
            kept: false,
        }
    }

    /// Removes the entries and reports whether that worked; the drop that
    /// follows has nothing left to do.
    pub(super) fn rollback(mut self) -> Result<(), StoreError> {
        self.kept = true;
        self.store.remove_profile(&self.profile_id)
    }

    /// The profile was saved: the entries stay.
    pub(super) fn keep(mut self) {
        self.kept = true;
    }
}

impl Drop for PublishedBatch<'_> {
    fn drop(&mut self) {
        if self.kept {
            return;
        }
        if let Err(error) = self.store.remove_profile(&self.profile_id) {
            log::warn!(
                "the refused copy left entries under {} that could not be removed: {error}",
                self.profile_id
            );
        }
    }
}

/// Reads the carried saved profiles out of their frame fields.
pub(super) fn parse_access(inline: InlineFrames) -> Result<InlineAccess, String> {
    Ok(InlineAccess {
        ssh_tunnel: parse_carried(inline.ssh_tunnel_profile, "ssh_tunnel_profile")?,
        proxy: parse_carried(inline.proxy_profile, "proxy_profile")?,
        declared: inline.declared,
        auth_profile: None,
        managed_access: inline.managed_access && cfg!(feature = "aws"),
    })
}

/// The reason a copy's batch cannot be published, when one entry is larger
/// than the store accepts.
pub(super) fn oversized_entry_reason(normalized: &NormalizedCopy) -> Option<String> {
    normalized.store_entries.iter().find_map(|entry| {
        let length = entry.value.expose().len();
        (length > crate::store::MAX_SECRET_BYTES).then(|| {
            format!(
                "the copied secret '{}' is {length} bytes long, more than the {} the store \
                 accepts",
                entry.name,
                crate::store::MAX_SECRET_BYTES
            )
        })
    })
}
