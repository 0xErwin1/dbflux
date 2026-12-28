//! Connecting one remote profile for an operator session. Values resolve
//! through the daemon's store; a profile with an auth profile goes through the
//! same auth stage as an agent's connect first.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::pipeline::{PipelineError, resolve_pipeline_secrets};
use dbflux_core::{
    AccessKind, CancelToken, CompositeValueResolver, Connection, ConnectionProfile, DbDriver,
    DbError, EgressFailure, EgressPlan, ResolveContext, StreamDialer, ValueCache,
    resolve_profile_values,
};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_mcp_server::state::ServerState;
use secrecy::SecretString;

use super::copy::SSH_SECRET_ENTRY;
use super::{ChannelError, lock_or_recover};
use crate::store::{SecretStoreHandle, StoreError, StoreSecretProvider};

#[cfg(test)]
mod tests;

/// An open connection and what it needs alive besides itself.
pub(super) type OpenedConnection = (Arc<dyn Connection>, Option<Arc<dyn StreamDialer>>);

/// What ends a connect's wait on AWS.
#[derive(Default)]
pub(super) struct AuthWait {
    /// The attempt waiting now, for a cancel.
    attempt: Mutex<Option<CancelToken>>,
    /// Set once the session is closing: it ends this and every later attempt.
    closing: CancelToken,
}

impl AuthWait {
    /// Cancels the attempt waiting on AWS; `false` when none is.
    pub(super) fn cancel(&self) -> bool {
        // Cancelled under the lock, so `run` cannot miss it once it has it.
        let mut attempt = lock_or_recover(&self.attempt);
        attempt.take().inspect(CancelToken::cancel).is_some()
    }

    pub(super) fn close(&self) {
        self.closing.cancel();
    }

    /// Runs `check`, dropping it as soon as the wait is cancelled or closed.
    /// The end wins over a check that answers at the same moment.
    async fn run<T>(&self, check: impl Future<Output = T>) -> Option<T> {
        let attempt = CancelToken::new();
        *lock_or_recover(&self.attempt) = Some(attempt.clone());
        let outcome = tokio::select! {
            biased;
            () = attempt.cancelled() => None,
            () = self.closing.cancelled() => None,
            outcome = check => Some(outcome),
        };
        lock_or_recover(&self.attempt).take();
        outcome.filter(|_| !attempt.is_cancelled() && !self.closing.is_cancelled())
    }
}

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
    auth_wait: &AuthWait,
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

    // One cancellation scope for the check of the auth profile and the
    // authentication: both may wait.
    let auth_stage = async {
        state
            .refuse_unusable_auth_profile(profile)
            .await
            .map_err(|error| ChannelError::new(error_code::INVALID_PROFILE, error))?;
        refuse_managed_access(profile)?;
        match profile.auth_profile_id {
            Some(_) => authenticate(state, store, profile, driver.as_ref())
                .await
                .map(Some),
            None => Ok(None),
        }
    };
    let authenticated = if profile.auth_profile_id.is_some() {
        auth_wait.run(auth_stage).await.ok_or_else(|| {
            ChannelError::new(
                error_code::CONNECT_FAILED,
                "the connect was cancelled while it waited for AWS",
            )
        })??
    } else {
        auth_stage.await?
    };
    let (resolved, password) = match authenticated {
        Some(values) => values,
        None => resolve_values(state, store, profile).await?,
    };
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

/// The driver would dial the database itself, around the tunnel the profile
/// asks for.
fn refuse_managed_access(profile: &ConnectionProfile) -> Result<(), ChannelError> {
    if matches!(profile.access_kind, Some(AccessKind::Managed { .. })) {
        return Err(ChannelError::new(
            error_code::EGRESS_UNVERIFIABLE,
            "this daemon does not open managed access (SSM) tunnels, so it does not connect \
             this profile",
        ));
    }
    Ok(())
}

/// The auth stage and the values of a profile that uses an auth profile,
/// through the same pipeline input as an agent's connect. It never starts a
/// login: a daemon's provider refuses one.
async fn authenticate(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
    driver: &dyn DbDriver,
) -> Result<(ConnectionProfile, Option<SecretString>), ChannelError> {
    let mut input = state
        .pipeline_input(profile.clone(), driver)
        .await
        .map_err(|error| ChannelError::new(error_code::INVALID_PROFILE, error))?;
    let lock_observed = observe_store(&mut input.resolver, store);
    let (state_tx, _state_rx) = dbflux_core::pipeline_state_channel();

    resolve_pipeline_secrets(input, &state_tx)
        .await
        .map_err(|error| match &error.source {
            DbError::LoginRequired { profile_name } => {
                ChannelError::login_required(profile_name.clone(), error.source.to_string())
            }
            DbError::ConnectionFailed(_) => {
                ChannelError::new(error_code::CONNECT_FAILED, error.source.to_string())
            }
            DbError::InvalidProfile(_) => {
                ChannelError::new(error_code::INVALID_PROFILE, error.source.to_string())
            }
            _ => unresolved(&lock_observed, &error),
        })
}

/// Registers the daemon's store as a value source of `resolver`; the flag says
/// whether the store refused a read because it is locked.
fn observe_store(
    resolver: &mut CompositeValueResolver,
    store: &SecretStoreHandle,
) -> Arc<AtomicBool> {
    let lock_observed = Arc::new(AtomicBool::new(false));
    resolver.register_secret_provider(Arc::new(StoreSecretProvider::observing_lock(
        store.clone(),
        Arc::clone(&lock_observed),
    )));
    lock_observed
}

/// The refusal for values that did not resolve.
///
/// The classification is what the store itself refused with while this
/// resolution ran, never the text of the failure and never the store's status
/// afterwards: another connection may have unlocked it meanwhile, and a field
/// or entry named like the lock's marker is only a name inside a message.
fn unresolved(lock_observed: &AtomicBool, error: &PipelineError) -> ChannelError {
    let code = if lock_observed.load(Ordering::SeqCst) {
        error_code::SECRETS_LOCKED
    } else {
        error_code::INTERNAL
    };
    ChannelError::new(
        code,
        format!("cannot resolve the profile's values: {error}"),
    )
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
    let lock_observed = observe_store(&mut resolver, store);
    let context = ResolveContext {
        credentials: None,
        auth_session: None,
        profile_name: &profile.name,
    };
    resolve_profile_values(profile, &resolver, &context)
        .await
        .map_err(|error| unresolved(&lock_observed, &error))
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
