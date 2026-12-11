//! Copying a profile from the desktop into the daemon: the normalization is
//! `copy.rs`; this is the transaction around it — validation, the store
//! batch, the profile save, the rollback and the audit row (C5, C11).

use dbflux_ipc::daemon_socket::OperatorSecret;
use dbflux_ipc::daemon_socket::error_code;
use secrecy::SecretString;

use super::copy::{NormalizedCopy, normalize_copied_profile};
use super::{ChannelError, OperatorServer, audit};
use crate::store::StoreStatus;

impl OperatorServer {
    pub(super) async fn copy_profile(
        &self,
        uid: u32,
        profile_json: serde_json::Value,
        secrets: Vec<OperatorSecret>,
        bastion_host_key: Option<String>,
    ) -> Result<String, ChannelError> {
        let profile: dbflux_core::ConnectionProfile = serde_json::from_value(profile_json)
            .map_err(|error| {
                ChannelError::new(
                    error_code::INVALID_PROFILE,
                    format!("the copied profile is not a connection profile: {error}"),
                )
            })?;
        let source_id = profile.id.to_string();

        let mut normalized =
            match normalize_copied_profile(profile, secrets, bastion_host_key.as_deref()) {
                Ok(normalized) => normalized,
                Err(reason) => {
                    return Err(self
                        .refuse_copy(uid, &source_id, error_code::FORBIDDEN_REFERENCE, reason)
                        .await);
                }
            };

        // C1': a copy reaches its database over verified TLS like every
        // profile the daemon serves, or the daemon does not take it.
        if let Err(refusal) = crate::daemon::egress::harden_profile(&mut normalized.profile) {
            return Err(self
                .refuse_copy(
                    uid,
                    &source_id,
                    error_code::DRIVER_UNAVAILABLE,
                    refusal.to_string(),
                )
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

        // The store must be unlocked before anything is written, so a locked
        // daemon refuses the copy without touching the profile database.
        self.require_unlocked_store()?;

        self.publish_copy(&source_id, &normalized).await?;

        let name = normalized.profile.name.clone();
        let new_id = normalized.profile.id;
        let entry_count = normalized.store_entries.len();
        self.state
            .profile_manager
            .write()
            .await
            .add(normalized.profile);

        audit::write(
            &self.state,
            audit::copy_event(uid, &source_id, &new_id.to_string(), &name, entry_count),
            "unable to record the operator copy",
        )
        .await;

        Ok(new_id.to_string())
    }

    /// Audits a refused copy and builds the refusal that answers it.
    async fn refuse_copy(
        &self,
        uid: u32,
        source_id: &str,
        code: &'static str,
        reason: String,
    ) -> ChannelError {
        audit::write(
            &self.state,
            audit::copy_refused_event(uid, source_id, code, &reason),
            "unable to record the refused copy",
        )
        .await;
        ChannelError::new(code, reason)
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

    /// Writes the store batch and the profile row. The values move into
    /// `SecretString`s, which zeroize on drop; the blocking task writes them
    /// into the store.
    async fn publish_copy(
        &self,
        source_id: &str,
        normalized: &NormalizedCopy,
    ) -> Result<(), ChannelError> {
        let rollback_id = normalized.profile.id.to_string();
        let entries: Vec<(String, SecretString)> = normalized
            .store_entries
            .iter()
            .map(|entry| (entry.name.clone(), SecretString::from(entry.value.expose())))
            .collect();

        let store = self.store.clone();
        let profile = normalized.profile.clone();
        let db_path = self.state.profile_store_path.clone();
        let published = tokio::task::spawn_blocking(move || {
            // One publication for the whole batch, under one lock and one
            // reload: a batch that fails partway writes nothing.
            let batch: Vec<(&str, &SecretString)> = entries
                .iter()
                .map(|(name, value)| (name.as_str(), value))
                .collect();
            store
                .set_batch(&profile.id.to_string(), &batch)
                .map_err(|error| error.to_string())?;
            let db_path = db_path
                .as_deref()
                .ok_or_else(|| "no profile store path on this daemon state".to_string())?;
            dbflux_app::config_loader::save_profile_at(db_path, &profile)
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;

        let Err(message) = published else {
            return Ok(());
        };

        // The profile save failed after the batch was published: the entries
        // exist under an id no profile names. A copy is always a fresh id, so
        // removing that id's entries is the exact rollback.
        let store = self.store.clone();
        let rollback_target = rollback_id.clone();
        let rolled_back = tokio::task::spawn_blocking(move || {
            store
                .remove_profile(&rollback_target)
                .map_err(|error| error.to_string())
        })
        .await;
        match rolled_back {
            Ok(Ok(())) => {}
            failure => log::warn!(
                "the refused copy for {source_id} left entries under {rollback_id} that \
                 could not be removed: {failure:?}"
            ),
        }
        Err(ChannelError::new(error_code::INTERNAL, message))
    }
}

/// The reason a copy's batch cannot be published, when one entry is larger
/// than the store accepts.
fn oversized_entry_reason(normalized: &NormalizedCopy) -> Option<String> {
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
