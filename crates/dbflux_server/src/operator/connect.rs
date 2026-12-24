//! Connecting one remote profile for an operator session: the daemon's own
//! resolution path, which is the store and nothing else.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use dbflux_core::{
    CompositeValueResolver, Connection, ConnectionProfile, DbError, EgressFailure, EgressPlan,
    ResolveContext, StreamDialer, ValueCache, resolve_profile_values,
};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_mcp_server::state::ServerState;
use secrecy::SecretString;

use super::ChannelError;
use super::copy::SSH_SECRET_ENTRY;
use crate::store::{SecretStoreHandle, StoreError, StoreSecretProvider};

/// An open connection and what it needs alive besides itself.
pub(super) type OpenedConnection = (Arc<dyn Connection>, Option<Arc<dyn StreamDialer>>);

/// Why a connection did not open: the hop could not be given a stream, or the
/// driver failed once it had one.
enum ConnectFailure {
    Egress(EgressFailure),
    Driver(Box<DbError>),
}

/// Connects one remote profile for an operator session. `requester` names the
/// operator for the audit row of the profile's proxy or tunnel hop.
pub(super) async fn connect_profile(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
    requester: &str,
) -> Result<OpenedConnection, ChannelError> {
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
    // A daemon that cannot plan a hop must not connect a profile that names
    // one: the driver would open the hop itself, as a listener (C6), or skip
    // it. The agent path asks the same state the same question.
    let transport = state.egress.transport_for(&resolved).map_err(|failure| {
        ChannelError::new(error_code::EGRESS_UNVERIFIABLE, failure.to_string())
    })?;
    let requester = requester.to_string();

    // The hop (an SSH session, a proxy's login) is opened here, off the async
    // task, and the driver connects over the stream it provides: the daemon
    // opens no listener for it (C6).
    let connect = tokio::task::spawn_blocking(move || {
        let plan = match &transport {
            Some(transport) => transport
                .plan(&resolved, &requester)
                .map_err(ConnectFailure::Egress)?,
            None => EgressPlan {
                profile: resolved,
                dialer: None,
            },
        };
        // A relaxed hop may hand the driver a local port instead of a stream;
        // the dialer is then what keeps that port open.
        let lease = plan
            .dialer
            .as_ref()
            .filter(|dialer| dialer.driver_uses_own_sockets())
            .cloned();
        match plan.dialer.filter(|_| lease.is_none()) {
            Some(dialer) => {
                driver.connect_with_transport(&plan.profile, password.as_ref(), None, dialer)
            }
            None => {
                driver.connect_with_secrets(&plan.profile, password.as_ref(), ssh_secret.as_ref())
            }
        }
        .map(|connection| (connection, lease))
        .map_err(|error| ConnectFailure::Driver(Box::new(error)))
    })
    .await
    .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
    .map_err(|failure| match failure {
        ConnectFailure::Egress(EgressFailure::SecretsLocked(reason)) => {
            ChannelError::new(error_code::SECRETS_LOCKED, reason)
        }
        ConnectFailure::Egress(EgressFailure::Unverifiable(reason)) => {
            ChannelError::new(error_code::EGRESS_UNVERIFIABLE, reason)
        }
        ConnectFailure::Egress(EgressFailure::Failed(reason)) => {
            ChannelError::new(error_code::CONNECT_FAILED, reason)
        }
        ConnectFailure::Driver(error) => {
            ChannelError::new(error_code::CONNECT_FAILED, error.to_string())
        }
    })?;

    let (connection, lease) = connect;
    Ok((Arc::from(connection), lease))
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
    let lock_observed = Arc::new(AtomicBool::new(false));
    resolver.register_secret_provider(Arc::new(StoreSecretProvider::observing_lock(
        store.clone(),
        Arc::clone(&lock_observed),
    )));
    let context = ResolveContext {
        credentials: None,
        auth_session: None,
        profile_name: &profile.name,
    };
    match resolve_profile_values(profile, &resolver, &context).await {
        Ok(resolved) => Ok(resolved),
        Err(error) => {
            // The classification is what the store itself refused with while
            // this resolution ran, never the text of the failure and never the
            // store's status afterwards: another connection may have unlocked
            // it meanwhile, and a field or entry named like the lock's marker
            // is only a name inside a message.
            let code = if lock_observed.load(Ordering::SeqCst) {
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
