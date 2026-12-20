//! Which stored credentials a connection carries, under which store entries
//! they live, and what else a removal touches: its pending approvals and the
//! agents a policy binds to it.

use dbflux_core::{ConnectionProfile, SshAuthMethod, ValueRef};
use dbflux_ipc::daemon_socket::{
    BoundAgent, PendingApprovalSummary, ProfileSecretSlot, SecretKind, error_code,
};

use crate::operator::governance::summary_of;
use crate::operator::{ChannelError, OperatorServer, PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY};
use crate::store::{STORE_PROVIDER_ID, StoreError, StoreStatus};

/// The entry a copy writes a database password under: the driver field's name.
pub(super) const DATABASE_PASSWORD_ENTRY: &str = "password";

/// The entries a copied key and TLS client files are kept under. They are
/// named after what they hold, and reach the driver through the profile's
/// value refs.
pub(super) const TUNNEL_PRIVATE_KEY_ENTRY: &str = "ssh_private_key";
pub(super) const TLS_CLIENT_CERT_ENTRY: &str = "tls_client_cert";
pub(super) const TLS_CLIENT_KEY_ENTRY: &str = "tls_client_key";

/// The store entries a kind occupies, in the order they are written.
pub(super) fn entries_of(kind: SecretKind) -> &'static [&'static str] {
    match kind {
        SecretKind::DatabasePassword => &[DATABASE_PASSWORD_ENTRY],
        SecretKind::TunnelPassword => &[SSH_SECRET_ENTRY],
        SecretKind::TunnelPrivateKey => &[TUNNEL_PRIVATE_KEY_ENTRY],
        SecretKind::ProxyPassword => &[PROXY_SECRET_ENTRY],
        SecretKind::TlsClientCertificate => &[TLS_CLIENT_CERT_ENTRY, TLS_CLIENT_KEY_ENTRY],
    }
}

/// Whether the profile reads `field` from the encrypted store.
fn reads_from_store(profile: &ConnectionProfile, field: &str) -> bool {
    matches!(
        profile.value_refs.get(field),
        Some(ValueRef::Secret { provider, .. }) if provider == STORE_PROVIDER_ID
    )
}

/// The credentials `profile` carries, given whether its saved proxy
/// authenticates. Only what the profile reads from the store is offered: a
/// value a profile takes from anywhere else is not the store's to replace.
pub(super) fn carried_kinds(
    profile: &ConnectionProfile,
    proxy_authenticates: bool,
) -> Vec<SecretKind> {
    let tunnel = profile.config.ssh_tunnel();
    SecretKind::ALL
        .into_iter()
        .filter(|kind| match kind {
            SecretKind::DatabasePassword => reads_from_store(profile, DATABASE_PASSWORD_ENTRY),
            SecretKind::TunnelPassword => {
                tunnel.is_some_and(|tunnel| matches!(tunnel.auth_method, SshAuthMethod::Password))
            }
            SecretKind::TunnelPrivateKey => {
                tunnel.is_some_and(|tunnel| {
                    matches!(tunnel.auth_method, SshAuthMethod::PrivateKey { .. })
                }) && reads_from_store(profile, TUNNEL_PRIVATE_KEY_ENTRY)
            }
            SecretKind::ProxyPassword => profile.names_a_proxy() && proxy_authenticates,
            SecretKind::TlsClientCertificate => {
                reads_from_store(profile, TLS_CLIENT_CERT_ENTRY)
                    && reads_from_store(profile, TLS_CLIENT_KEY_ENTRY)
            }
        })
        .collect()
}

/// Whether removing `profile` has anything in the store to remove, as far as
/// a locked store lets the daemon tell: a value it reads from the store, an
/// inline tunnel, or a saved proxy.
pub(super) fn holds_stored_credentials(profile: &ConnectionProfile) -> bool {
    let through_a_ref = profile.value_refs.values().any(|value_ref| {
        matches!(
            value_ref,
            ValueRef::Secret { provider, .. } if provider == STORE_PROVIDER_ID
        )
    });
    through_a_ref || profile.config.ssh_tunnel().is_some() || profile.names_a_proxy()
}

impl OperatorServer {
    /// Whether the profile's saved proxy has a password to keep. A proxy row
    /// that cannot be read says no: the kind is then not offered, and a
    /// replacement of it is refused as not carried.
    pub(super) async fn proxy_authenticates(&self, profile: &ConnectionProfile) -> bool {
        let (Some(proxy_id), Some(path)) = (
            profile.proxy_profile_id,
            self.state.profile_store_path.clone(),
        ) else {
            return false;
        };
        let read = tokio::task::spawn_blocking(move || {
            dbflux_app::config_loader::load_proxy_profile_at(&path, proxy_id)
        })
        .await;
        match read {
            Ok(Ok(Some(proxy))) => !matches!(proxy.auth, dbflux_core::ProxyAuth::None),
            Ok(Ok(None)) => false,
            Ok(Err(error)) => {
                log::warn!("a proxy row could not be read for the profile admin: {error}");
                false
            }
            Err(error) => {
                log::warn!("reading a proxy row did not finish: {error}");
                false
            }
        }
    }

    /// The slots the profile carries, each with whether the store holds it
    /// now (`None` while the store cannot be read) and what it belongs to.
    pub(super) async fn secret_slots(&self, profile: &ConnectionProfile) -> Vec<ProfileSecretSlot> {
        let proxy_authenticates = self.proxy_authenticates(profile).await;
        let store = self.store.clone();
        let profile_id = profile.id.to_string();
        let kinds = carried_kinds(profile, proxy_authenticates);
        let stored = tokio::task::spawn_blocking(move || {
            kinds
                .into_iter()
                .map(|kind| {
                    let held = entries_of(kind)
                        .iter()
                        .map(|name| store.has_entry(&profile_id, name))
                        .collect::<Result<Vec<bool>, StoreError>>();
                    (
                        kind,
                        held.ok().map(|held| held.into_iter().all(|held| held)),
                    )
                })
                .collect::<Vec<_>>()
        })
        .await
        .unwrap_or_default();
        stored
            .into_iter()
            .map(|(kind, stored)| ProfileSecretSlot {
                kind,
                stored,
                detail: self.slot_detail(profile, kind),
            })
            .collect()
    }

    /// What a slot belongs to, from the profile's own settings; never a
    /// value.
    fn slot_detail(&self, profile: &ConnectionProfile, kind: SecretKind) -> Option<String> {
        match kind {
            SecretKind::DatabasePassword => {
                let driver = self.state.driver_registry.get(&profile.driver_id())?;
                let values = driver.extract_values(&profile.config);
                let user = values.get("user").filter(|user| !user.is_empty())?;
                match values.get("host").filter(|host| !host.is_empty()) {
                    Some(host) => Some(format!("{user} on {host}")),
                    None => Some(user.clone()),
                }
            }
            SecretKind::TunnelPassword | SecretKind::TunnelPrivateKey => {
                let tunnel = profile.config.ssh_tunnel()?;
                Some(format!("{}@{}", tunnel.user, tunnel.host))
            }
            SecretKind::ProxyPassword | SecretKind::TlsClientCertificate => None,
        }
    }

    /// The executions waiting for a person on `profile_id`.
    pub(super) async fn pending_for(
        &self,
        profile_id: &str,
    ) -> Result<Vec<PendingApprovalSummary>, ChannelError> {
        let runtime = self.state.runtime.read().await;
        let pending = runtime
            .approval_service()
            .list_pending()
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
        Ok(pending
            .iter()
            .filter(|execution| execution.plan.connection_id == profile_id)
            .map(summary_of)
            .collect())
    }

    /// The agents a policy assignment binds to `profile_id`, with their roles
    /// and policies, and whether any of those policies asks for approval.
    pub(super) async fn bound_agents(&self, profile_id: &str) -> Vec<BoundAgent> {
        let runtime = self.state.runtime.read().await;
        let roles = runtime.roles_for_engine();
        let policies = runtime.policies_for_engine();
        let mut agents: Vec<BoundAgent> = runtime
            .policy_assignments_for_engine()
            .iter()
            .filter(|assignment| assignment.scope.connection_id == profile_id)
            .map(|assignment| {
                let mut policy_ids = assignment.policy_ids.clone();
                for role in roles
                    .iter()
                    .filter(|role| assignment.role_ids.contains(&role.id))
                {
                    policy_ids.extend(role.policy_ids.iter().cloned());
                }
                policy_ids.sort();
                policy_ids.dedup();
                let asks_approval = policies.iter().any(|policy| {
                    policy_ids.contains(&policy.id) && !policy.approval_classes.is_empty()
                });
                BoundAgent {
                    label: runtime.trusted_client_label(&assignment.actor_id),
                    actor_id: assignment.actor_id.clone(),
                    role_ids: assignment.role_ids.clone(),
                    policy_ids,
                    asks_approval,
                }
            })
            .collect();
        agents.sort_by(|left, right| left.actor_id.cmp(&right.actor_id));
        agents
    }

    /// Refuses unless the store can be written: a locked store answers
    /// `secrets_locked`, a missing one `store_not_initialized`.
    pub(super) fn require_writable_store(&self, doing: &str) -> Result<(), ChannelError> {
        match self.store.status() {
            StoreStatus::Unlocked => Ok(()),
            StoreStatus::MissingFile => Err(ChannelError::new(
                error_code::STORE_NOT_INITIALIZED,
                format!(
                    "no secret store exists on this daemon, so {doing} is refused; run \
                     dbflux-server store init first"
                ),
            )),
            StoreStatus::Locked => Err(ChannelError::new(
                error_code::SECRETS_LOCKED,
                format!(
                    "secrets_locked: the encrypted secret store is locked, so {doing} is \
                     refused; unlock it first"
                ),
            )),
        }
    }
}
