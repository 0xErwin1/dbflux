//! `remove_profile`: taking a connection off the machine together with what is
//! stored for it.
//!
//! The daemon, not the desktop, decides. A production connection needs its name
//! typed (the daemon issued the challenge and checks the answer), pending
//! approvals refuse the removal so no call is left waiting on a connection that
//! is gone, a locked store refuses it when the connection holds stored
//! credentials, and the audit row is written before anything is deleted. The
//! pending check is made again under the profile registry's write lock, at the
//! moment of removal, so a call queued between the dialog and the click is
//! still seen.

use dbflux_core::ConnectionProfile;
use dbflux_ipc::daemon_socket::{
    OperatorEvent, PendingApprovalSummary, StatementConfirmation, error_code,
};

use super::audit;
use super::slots::holds_stored_credentials;
use crate::operator::tasks::run_to_completion;
use crate::operator::{
    ChannelError, ClientFeatures, ConnectionIdentity, OperatorServer, audit as operator_audit,
};
use crate::store::StoreError;

/// What the removal did, or why pending approvals refused it.
#[derive(Debug)]
pub(in crate::operator) enum Removal {
    Removed {
        agents_bound: u32,
        warning: Option<String>,
    },
    ApprovalsPending(Vec<PendingApprovalSummary>),
}

impl OperatorServer {
    pub(in crate::operator) async fn remove_profile(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        profile_id: &str,
        confirmation: Option<StatementConfirmation>,
    ) -> Result<Removal, ChannelError> {
        let profile = self.admin_profile(profile_id).await?;
        let uid = identity.uid;
        let production = super::is_production(&profile);

        if let Err((failure, refusal)) =
            self.require_removal_confirmation(identity, features, &profile, confirmation)
        {
            self.audit_removal_refusal(uid, &profile, refusal.code, failure.label())
                .await;
            return Err(refusal);
        }

        if holds_stored_credentials(&profile)
            && let Err(refusal) =
                self.require_writable_store("removing a connection with its stored credentials")
        {
            self.audit_removal_refusal(uid, &profile, refusal.code, "the store cannot be written")
                .await;
            return Err(refusal);
        }

        let finishing = self.clone_shallow();
        let id = profile.id;
        run_to_completion(async move { finishing.finish_removal(uid, id, production).await })
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    }

    /// Checks pending approvals under the registry's write lock, writes the
    /// required audit row, and applies the removal.
    async fn finish_removal(
        &self,
        uid: u32,
        profile_id: uuid::Uuid,
        confirmed_by_typing: bool,
    ) -> Result<Removal, ChannelError> {
        let id_text = profile_id.to_string();
        let mut manager = self.state.profile_manager.write().await;
        let Some(profile) = manager.find_by_id(profile_id).cloned() else {
            return Err(ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("no profile with id {id_text}"),
            ));
        };

        let pending = self.pending_for(&id_text).await?;
        if !pending.is_empty() {
            self.audit_removal_refusal(
                uid,
                &profile,
                error_code::APPROVALS_PENDING,
                "executions are waiting for a person",
            )
            .await;
            return Ok(Removal::ApprovalsPending(pending));
        }

        let agents = self.bound_agents(&id_text).await;
        let agent_ids: Vec<String> = agents.iter().map(|agent| agent.actor_id.clone()).collect();
        if let Err(failure) = operator_audit::write_required(
            &self.state,
            audit::removal_event(uid, &profile, &agent_ids, confirmed_by_typing),
            "the removal of the connection",
        )
        .await
        {
            return Err(ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure));
        }

        let orphan_proxy = super::proxy_of(&profile).filter(|proxy_id| {
            !manager
                .profiles
                .iter()
                .any(|other| other.id != profile_id && super::proxy_of(other) == Some(*proxy_id))
        });
        let leftover_proxy = self.delete_profile_rows(profile_id, orphan_proxy).await?;
        if let Some(index) = manager
            .profiles
            .iter()
            .position(|other| other.id == profile_id)
        {
            manager.remove(index);
        }
        drop(manager);

        let leftover_credentials = self.remove_stored_credentials(uid, &profile).await;
        let warnings: Vec<String> = leftover_proxy
            .into_iter()
            .chain(leftover_credentials)
            .collect();
        let warning = (!warnings.is_empty()).then(|| warnings.join("; "));
        self.close_profile_sessions(&id_text).await;
        self.events.announce(&OperatorEvent::ProfileRemoved {
            profile_id: id_text,
        });
        Ok(Removal::Removed {
            agents_bound: u32::try_from(agent_ids.len()).unwrap_or(u32::MAX),
            warning,
        })
    }

    /// Deletes the profile row, and the saved proxy row only this connection
    /// used, on the blocking pool. The removal goes on when only the proxy row
    /// stays behind: the warning names it.
    async fn delete_profile_rows(
        &self,
        profile_id: uuid::Uuid,
        orphan_proxy: Option<uuid::Uuid>,
    ) -> Result<Option<String>, ChannelError> {
        let Some(path) = self.state.profile_store_path.clone() else {
            return Err(ChannelError::new(
                error_code::INTERNAL,
                "no profile store path on this daemon state, so the removal cannot be made durable",
            ));
        };
        tokio::task::spawn_blocking(move || {
            dbflux_app::config_loader::delete_profile_at(&path, profile_id)
                .map_err(|error| format!("the profile row was not deleted: {error}"))?;
            Ok::<_, String>(orphan_proxy.and_then(|proxy_id| {
                dbflux_app::config_loader::delete_proxy_profile_at(&path, proxy_id)
                    .err()
                    .map(|error| {
                        format!(
                            "the connection was removed, but its proxy row {proxy_id} was not: \
                             {error}"
                        )
                    })
            }))
        })
        .await
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
        .map_err(|reason| ChannelError::new(error_code::INTERNAL, reason))
    }

    /// Removes every store entry bound to the removed profile. A store that
    /// cannot be written leaves the entries behind and says so; one that
    /// could not sync leaves the removal in place with a warning.
    async fn remove_stored_credentials(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
    ) -> Option<String> {
        if !holds_stored_credentials(profile)
            && self.store.status() != crate::store::StoreStatus::Unlocked
        {
            return None;
        }
        let store = self.store.clone();
        let id_text = profile.id.to_string();
        let removed = tokio::task::spawn_blocking({
            let id_text = id_text.clone();
            move || store.remove_profile(&id_text)
        })
        .await;
        match removed {
            Ok(Ok(())) => None,
            Ok(Err(error @ StoreError::NotDurable { .. })) => Some(format!(
                "the removal was applied, but the store's directory could not be synced, so it \
                 may not survive a crash: {error}"
            )),
            Ok(Err(error)) => {
                let reason = error.to_string();
                operator_audit::write(
                    &self.state,
                    audit::removal_leftover_event(uid, &id_text, &profile.name, &reason),
                    "unable to record the credentials a removal left behind",
                )
                .await;
                Some(format!(
                    "the connection was removed, but the credentials stored for it could not be \
                     removed ({reason}); remove them with `dbflux-server store remove`"
                ))
            }
            Err(error) => Some(format!(
                "the connection was removed, but removing its stored credentials did not \
                 finish ({error})"
            )),
        }
    }

    async fn audit_removal_refusal(
        &self,
        uid: u32,
        profile: &ConnectionProfile,
        code: &str,
        detail: &str,
    ) {
        operator_audit::write(
            &self.state,
            audit::removal_refused_event(uid, profile, code, detail),
            "unable to record the refused removal",
        )
        .await;
    }
}
