//! Connecting one remote profile for an operator session: the daemon's own
//! resolution path, which is the store and nothing else.

use std::sync::Arc;
use std::time::Duration;

use dbflux_core::{
    CompositeValueResolver, Connection, ConnectionProfile, ResolveContext, ValueCache,
    resolve_profile_values,
};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_mcp_server::state::ServerState;
use secrecy::SecretString;

use super::ChannelError;
use super::copy::SSH_SECRET_ENTRY;
use crate::store::{SecretStoreHandle, StoreError, StoreStatus};

/// Connects one remote profile for an operator session.
pub(super) async fn connect_profile(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
) -> Result<Arc<dyn Connection>, ChannelError> {
    let driver = state.driver_registry.get(&profile.driver_id()).cloned();
    let Some(driver) = driver else {
        let available: Vec<String> = state.driver_registry.keys().cloned().collect();
        return Err(ChannelError::new(
            error_code::DRIVER_UNAVAILABLE,
            format!(
                "the driver '{}' is not available on this daemon; available drivers: {}",
                profile.driver_id(),
                available.join(", ")
            ),
        ));
    };

    let (resolved, password) = resolve_values(state, store, profile).await?;
    let ssh_secret = tunnel_secret(store, profile)?;

    let connect = tokio::task::spawn_blocking(move || {
        driver
            .connect_with_secrets(&resolved, password.as_ref(), ssh_secret.as_ref())
            .map_err(Box::new)
    })
    .await
    .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    .map_err(|error| ChannelError::new(error_code::CONNECT_FAILED, error.to_string()))?;

    Ok(Arc::from(connect))
}

/// The profile's value refs, resolved through the same registry the MCP layer
/// uses, which on this daemon holds the encrypted store (C5).
async fn resolve_values(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
) -> Result<(ConnectionProfile, Option<SecretString>), ChannelError> {
    if profile.value_refs.is_empty() {
        return Ok((profile.clone(), None));
    }
    let mut resolver =
        CompositeValueResolver::new(Arc::new(ValueCache::new(Duration::from_secs(300))));
    for provider in state.secret_provider_registry.values() {
        resolver.register_secret_provider(Arc::clone(provider));
    }
    let context = ResolveContext {
        credentials: None,
        auth_session: None,
        profile_name: &profile.name,
    };
    match resolve_profile_values(profile, &resolver, &context).await {
        Ok(resolved) => Ok(resolved),
        Err(error) => {
            // The classification is the store's own state, never the text of
            // the failure: a field or entry named like the lock's marker is
            // only a name inside a message, and cannot change the code.
            let code = if lock_is_the_cause(store, profile) {
                error_code::SECRETS_LOCKED
            } else {
                error_code::INTERNAL
            };
            Err(ChannelError::new(
                code,
                format!("cannot resolve the profile's values: {error}"),
            ))
        }
    }
}

/// Whether a failed value resolution is the store's lock: the profile reads
/// from the store and the store cannot resolve right now (locked, missing, or
/// replaced under its keys). A typed fact about the store and the profile's
/// refs, not a reading of any message.
fn lock_is_the_cause(store: &SecretStoreHandle, profile: &ConnectionProfile) -> bool {
    let reads_the_store = profile.value_refs.values().any(|value_ref| {
        matches!(value_ref, dbflux_core::ValueRef::Secret { provider, .. }
            if provider == crate::store::STORE_PROVIDER_ID)
    });
    reads_the_store && store.status() != StoreStatus::Unlocked
}

/// An inline SSH tunnel that authenticates with a password keeps that
/// password in the store, bound to this profile. For such a tunnel a locked
/// store refuses here, before the dial, with the unlock guidance; a missing
/// entry is a profile that keeps no stored credential, which the driver
/// judges for itself. Any other tunnel's stored secret is optional — a key's
/// passphrase — and its absence is not the lock's business.
fn tunnel_secret(
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
) -> Result<Option<SecretString>, ChannelError> {
    let tunnel_needs_stored_password = profile
        .config
        .ssh_tunnel()
        .is_some_and(|tunnel| matches!(tunnel.auth_method, dbflux_core::SshAuthMethod::Password));
    if !tunnel_needs_stored_password {
        return Ok(store.get(&profile.id.to_string(), SSH_SECRET_ENTRY).ok());
    }
    match store.get(&profile.id.to_string(), SSH_SECRET_ENTRY) {
        Ok(secret) => Ok(Some(secret)),
        Err(StoreError::NotFound { .. }) => Ok(None),
        Err(error) => Err(match crate::store::secrets_locked_message(&error) {
            Some(refusal) => ChannelError::new(error_code::SECRETS_LOCKED, refusal),
            None => ChannelError::new(
                error_code::INTERNAL,
                format!("cannot read the tunnel's stored credential: {error}"),
            ),
        }),
    }
}
