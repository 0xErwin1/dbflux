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
use crate::store::{SecretStoreHandle, StoreError};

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

    let (resolved, password) = resolve_values(state, profile).await?;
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
            // The lock's refusal is the marker the store's normalization
            // writes at the start of its message; the resolution pipeline
            // wraps that message with its own layers, which
            // [`secrets_locked_refusal`] peels — so the classification
            // follows the structured marker, not a substring anywhere in the
            // text.
            let code = if secrets_locked_refusal(&error.source) {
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

/// Whether a value-resolution failure is the store's lock refusal. The
/// store's normalization writes `secrets_locked:` at the start of its own
/// message; the resolution pipeline wraps that message with one layer per
/// stage, each peeled here. An entry or field named `secrets_locked` cannot
/// fake the classification: its name appears inside the wrappers' quotes,
/// never at a peeled message's start.
fn secrets_locked_refusal(error: &dbflux_core::DbError) -> bool {
    let dbflux_core::DbError::ValueResolutionFailed(inner) = error else {
        return false;
    };
    let mut message = inner.as_str();
    loop {
        if message.starts_with("secrets_locked:") {
            return true;
        }
        if let Some(rest) = message.strip_prefix("Value resolution failed: ") {
            message = rest;
            continue;
        }
        if let Some(rest) = message.strip_prefix("Failed to resolve field '")
            && let Some((_, rest)) = rest.split_once("': ")
        {
            message = rest;
            continue;
        }
        return false;
    }
}
