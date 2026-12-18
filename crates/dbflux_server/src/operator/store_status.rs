//! The store's status, as the operator's unlock prompt and its notices read
//! it (T9c).
//!
//! It is a read of what the daemon already knows: the handle's state, the
//! time the server was built, the profiles whose values live in the store and
//! the count the agent socket's provider keeps. Nothing in it names an agent,
//! a call or a secret.

use dbflux_core::{ConnectionProfile, ValueRef};
use dbflux_ipc::daemon_socket::{OperatorReply, StoreState};

use super::OperatorServer;
use super::events::StoreSnapshot;
use crate::store::{STORE_PROVIDER_ID, StoreStatus};

/// What the store's state is, in the protocol's terms.
pub(super) fn state_of(status: StoreStatus) -> StoreState {
    match status {
        StoreStatus::MissingFile => StoreState::NotInitialized,
        StoreStatus::Locked => StoreState::Locked,
        StoreStatus::Unlocked => StoreState::Unlocked,
    }
}

/// Whether `profile` reads something from the encrypted store when it
/// connects: a value ref that resolves through it, an inline tunnel that
/// authenticates with the password kept under `ssh_secret`, or a saved proxy,
/// whose password is kept under `proxy_secret`. The store's entry names are
/// encrypted with its values, so a locked store cannot say whether a proxy
/// has a password: a profile that names one is counted.
fn needs_the_store(profile: &ConnectionProfile) -> bool {
    let through_a_ref = profile.value_refs.values().any(|value_ref| {
        matches!(
            value_ref,
            ValueRef::Secret { provider, .. } if provider == STORE_PROVIDER_ID
        )
    });
    let tunnel_password = profile
        .config
        .ssh_tunnel()
        .is_some_and(|tunnel| matches!(tunnel.auth_method, dbflux_core::SshAuthMethod::Password));
    through_a_ref || tunnel_password || crate::daemon::egress::names_a_proxy(profile)
}

impl OperatorServer {
    /// What the store's state and its counters are now.
    pub(super) async fn store_snapshot(&self) -> StoreSnapshot {
        let state = state_of(self.store.status());
        let unavailable_profiles = if state == StoreState::Unlocked {
            0
        } else {
            let manager = self.state.profile_manager.read().await;
            let count = manager
                .profiles
                .iter()
                .filter(|profile| needs_the_store(profile))
                .count();
            u32::try_from(count).unwrap_or(u32::MAX)
        };
        StoreSnapshot {
            state,
            unavailable_profiles,
            agent_calls_refused: self.store.agent_refusals(),
        }
    }

    /// The `store_status` reply: the state, when the daemon started, how many
    /// profiles the store's state makes unavailable, and how many resolutions
    /// the agent socket was refused.
    pub(super) async fn store_status(&self) -> OperatorReply {
        let snapshot = self.store_snapshot().await;
        OperatorReply::StoreStatus {
            state: snapshot.state,
            started_at_epoch_ms: self.started_at_epoch_ms,
            unavailable_profiles: snapshot.unavailable_profiles,
            agent_calls_refused: snapshot.agent_calls_refused,
        }
    }
}
