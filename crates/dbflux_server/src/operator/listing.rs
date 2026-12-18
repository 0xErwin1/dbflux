//! The profile listing: every remote profile's facts, never a secret value.

use dbflux_core::{ConnectionProfile, ValueRef};
use dbflux_ipc::daemon_socket::ProfileSummary;

use super::OperatorServer;
use crate::store::STORE_PROVIDER_ID;

impl OperatorServer {
    /// Every remote profile, never a secret value.
    pub(super) async fn list_profiles(&self) -> Vec<ProfileSummary> {
        let profiles = self.state.profile_manager.read().await.profiles.clone();
        profiles
            .iter()
            .map(|profile| ProfileSummary {
                id: profile.id.to_string(),
                name: profile.name.clone(),
                driver: profile.driver_id(),
                environment: profile.environment.as_ref().map(|e| e.as_str().to_string()),
                read_only: profile.read_only_flag,
                secret_source: secret_source_of(profile),
                driver_metadata: self
                    .state
                    .driver_registry
                    .get(&profile.driver_id())
                    .map(|driver| driver.metadata().clone()),
            })
            .collect()
    }
}

pub(super) fn secret_source_of(profile: &ConnectionProfile) -> String {
    // One label over a whole profile must not depend on which entry a
    // HashMap happens to yield first: the families are collected, and more
    // than one is `mixed`. Literals are not secret sources, so a profile of
    // literals and nothing else is `literal`, and a literal never turns a
    // store-backed profile into a mixed one.
    let mut families = [false; 4];
    let mut saw_a_ref = false;
    for value_ref in profile.value_refs.values() {
        saw_a_ref = true;
        match value_ref {
            ValueRef::Secret { provider, .. } if provider == STORE_PROVIDER_ID => {
                families[0] = true;
            }
            ValueRef::Secret { .. } => families[1] = true,
            ValueRef::File { .. } => families[2] = true,
            ValueRef::Env { .. } | ValueRef::Dotenv { .. } => families[3] = true,
            _ => {}
        }
    }
    if !saw_a_ref {
        return "none".to_string();
    }
    let named = families.iter().filter(|seen| **seen).count();
    match (named, families) {
        (0, _) => "literal".to_string(),
        (1, [true, ..]) => "store".to_string(),
        (1, [_, true, ..]) => "provider".to_string(),
        (1, [_, _, true, _]) => "credentials".to_string(),
        (1, [.., true]) => "forbidden".to_string(),
        _ => "mixed".to_string(),
    }
}
