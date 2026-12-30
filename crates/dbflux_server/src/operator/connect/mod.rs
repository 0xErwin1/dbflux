//! Connecting one remote profile for an operator session. Values resolve
//! through the daemon's store; a profile with an auth profile goes through the
//! same auth stage as an agent's connect first.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::pipeline::{PipelineError, resolve_pipeline_secrets};
use dbflux_core::{
    CancelToken, CompositeValueResolver, Connection, ConnectionProfile, DbDriver, DbError,
    EgressFailure, EgressPlan, EgressTransport, ResolveContext, StreamDialer, ValueCache,
    resolve_profile_values,
};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_mcp_server::server::{CancelOnDrop, PendingHop, connect_with_deadline};
use dbflux_mcp_server::state::ServerState;
use secrecy::SecretString;

use super::copy::SSH_SECRET_ENTRY;
use super::{ChannelError, lock_or_recover};
use crate::store::{SecretStoreHandle, StagedCredentials, StoreError, StoreSecretProvider};

#[cfg(test)]
mod tests;

/// An open connection and what it needs alive besides itself.
pub(super) type OpenedConnection = (Arc<dyn Connection>, Option<Arc<dyn StreamDialer>>);

/// What ends a connect's wait on AWS or on its hop.
#[derive(Default)]
pub(super) struct AuthWait {
    /// The attempt waiting now, for a cancel.
    attempt: Mutex<Option<CancelToken>>,
    /// Set once the session is closing: it ends this and every later attempt.
    closing: CancelToken,
}

impl AuthWait {
    /// Cancels the attempt that waits now; `false` when none is.
    pub(super) fn cancel(&self) -> bool {
        // Cancelled under the lock, so `run` cannot miss it once it has it.
        let mut attempt = lock_or_recover(&self.attempt);
        attempt.take().inspect(CancelToken::cancel).is_some()
    }

    pub(super) fn close(&self) {
        self.closing.cancel();
        self.cancel();
    }

    /// Ends once [`Self::close`] was called.
    pub(super) async fn closed(&self) {
        self.closing.cancelled().await;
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

/// Connects one remote profile for an operator session. `requester` names the
/// operator for the audit row of the profile's proxy or tunnel hop, and
/// `driver_limit` is how long the driver has to connect over one. `staged`
/// holds the values of a test, kept until the hop has read them.
pub(super) async fn connect_profile(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
    requester: &str,
    auth_wait: &AuthWait,
    driver_limit: Duration,
    staged: Option<Arc<StagedCredentials>>,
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

    // The session is checked here, before any tunnel starts. One cancellation
    // scope covers the check of the auth profile and the authentication: both
    // may wait.
    let (resolved, password) =
        if profile.selected_auth_profile_id().is_some() || profile.names_managed_access() {
            let auth_stage = async {
                state
                    .refuse_unusable_auth_profile(profile)
                    .await
                    .map_err(|error| ChannelError::new(error_code::INVALID_PROFILE, error))?;
                authenticate(state, store, profile, driver.as_ref()).await
            };
            auth_wait.run(auth_stage).await.ok_or_else(|| {
                ChannelError::new(
                    error_code::CONNECT_FAILED,
                    "the connect was cancelled while it waited for AWS",
                )
            })??
        } else {
            resolve_values(state, store, profile).await?
        };
    let ssh_secret = tunnel_secret(store, profile)?;
    // A daemon that cannot plan a hop must not connect a profile that names
    // one: the driver would open the hop itself, as a listener (C6), or skip
    // it. The agent path asks the same state the same question.
    let transport = state.egress.transport_for(&resolved).map_err(|failure| {
        ChannelError::new(error_code::EGRESS_UNVERIFIABLE, failure.to_string())
    })?;
    let requester = requester.to_string();

    let names_a_hop = resolved.names_a_proxy()
        || resolved.names_an_ssh_tunnel()
        || resolved.names_managed_access();
    let request = Opening {
        driver,
        resolved,
        password,
        ssh_secret,
        transport,
        requester,
        staged,
    };
    if !names_a_hop {
        return open(request, None).await;
    }
    // A hop ends with whoever stops waiting for it: a cancel, a closed session
    // or connection, a removed profile.
    auth_wait
        .run(open(request, Some(driver_limit)))
        .await
        .ok_or_else(|| {
            ChannelError::new(
                error_code::CONNECT_FAILED,
                "the connect was cancelled while it was reaching the database",
            )
        })?
}

/// What a connect needs once its values are known.
struct Opening {
    driver: Arc<dyn DbDriver>,
    resolved: ConnectionProfile,
    password: Option<SecretString>,
    ssh_secret: Option<SecretString>,
    transport: Option<Arc<dyn EgressTransport>>,
    requester: String,
    staged: Option<Arc<StagedCredentials>>,
}

/// Plans the hop and connects the driver over it. Dropping this ends the hop,
/// by the same rule an agent's connect follows.
async fn open(
    request: Opening,
    hop_limit: Option<Duration>,
) -> Result<OpenedConnection, ChannelError> {
    let Opening {
        driver,
        resolved,
        password,
        ssh_secret,
        transport,
        requester,
        staged,
    } = request;

    // The hop (an SSH session, a proxy's login, an SSM session) is opened here,
    // off the async task, and the driver connects over the stream it provides:
    // the daemon opens no listener of its own for it (C6).
    let cancel = CancelOnDrop(CancelToken::new());
    let token = cancel.0.clone();
    let planning = tokio::task::spawn_blocking(move || {
        // A caller that gave up does not take them from a plan still running.
        let _staged = staged;
        match &transport {
            Some(transport) => transport.plan_cancellable(&resolved, &requester, &token),
            None => Ok(EgressPlan {
                profile: resolved,
                dialer: None,
            }),
        }
    });
    let planned = match hop_limit {
        Some(limit) => tokio::time::timeout(limit, planning).await.map_err(|_| {
            ChannelError::new(
                error_code::CONNECT_FAILED,
                "opening the connection's tunnel or proxy timed out",
            )
        })?,
        None => planning.await,
    };
    let plan = planned
        .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
        .map_err(|failure| match failure {
            EgressFailure::SecretsLocked(reason) => {
                ChannelError::new(error_code::SECRETS_LOCKED, reason)
            }
            EgressFailure::Unverifiable(reason) => {
                ChannelError::new(error_code::EGRESS_UNVERIFIABLE, reason)
            }
            EgressFailure::Failed(reason) => ChannelError::new(error_code::CONNECT_FAILED, reason),
        })?;

    // The session holds the hop for as long as its connection, whether or not
    // the driver keeps it. A relaxed hop may hand the driver a local port
    // instead of a stream; the dialer then keeps that port open.
    let hop = PendingHop(plan.dialer.clone());
    let driver_name = plan.profile.driver_id();
    let connect = move || {
        match plan
            .dialer
            .filter(|dialer| !dialer.driver_uses_own_sockets())
        {
            Some(dialer) => {
                driver.connect_with_transport(&plan.profile, password.as_ref(), None, dialer)
            }
            None => {
                driver.connect_with_secrets(&plan.profile, password.as_ref(), ssh_secret.as_ref())
            }
        }
        .map_err(|error| error.to_string())
    };
    let connection = match hop_limit {
        Some(limit) => connect_with_deadline(connect, limit, &driver_name).await,
        None => tokio::task::spawn_blocking(connect)
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?,
    }
    .map_err(|reason| ChannelError::new(error_code::CONNECT_FAILED, reason))?;

    Ok((Arc::from(connection), hop.keep()))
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
pub(super) async fn resolve_values(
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

/// The region the profile would open without an override: a `region` value
/// reference wins over the config's own region, as it does when resolved.
pub(super) async fn saved_region(
    state: &ServerState,
    store: &SecretStoreHandle,
    profile: &ConnectionProfile,
) -> Result<Option<String>, ChannelError> {
    let Some(region_ref) = profile.value_refs.get("region") else {
        return Ok(profile.config.region().map(str::to_string));
    };
    let mut probe = profile.clone();
    probe.value_refs.clear();
    probe
        .value_refs
        .insert("region".to_string(), region_ref.clone());
    let (resolved, _) = resolve_values(state, store, &probe).await?;
    Ok(resolved.config.region().map(str::to_string))
}
