//! Operator sessions: a cursor for statements against one remote profile.
//! The database connection opens on first use, so an unreachable database is
//! reported by the statement that reached for it, never by the call that
//! created the session.

use dbflux_core::{DaemonEgressMode, StreamDialer};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dbflux_core::{Connection, ConnectionProfile};
use dbflux_ipc::daemon_socket::error_code;
use dbflux_mcp_server::state::ServerState;
use uuid::Uuid;

use super::connect::{AuthWait, connect_profile};
use super::limits::{MAX_SESSIONS_PER_CONNECTION, MAX_SESSIONS_PER_UID};
use super::{ChannelError, ConnectionIdentity, OperatorServer, lock_or_recover};

/// One open operator session: the profile it runs against and, from its first
/// use, the database connection.
pub(super) struct OperatorSession {
    pub(super) profile_id: String,
    /// The protocol connection that opened it; sessions are that connection's
    /// own and no other connection can reach them.
    pub(super) owner: u64,
    /// The operator uid that opened it, for the per-uid session cap.
    pub(super) uid: u32,
    pub(super) connection: tokio::sync::Mutex<Option<Arc<dyn Connection>>>,
    pub(super) auth_wait: AuthWait,
    /// What the connection needs alive besides itself: the forwarding port of
    /// a relaxed hop. It goes with the session.
    pub(super) lease: std::sync::Mutex<Option<Arc<dyn StreamDialer>>>,
    /// How many of this session's statements are in flight: a cancel reports
    /// the statement's own state — idle, starting, dispatched — instead of
    /// inferring it from the connection slot's population.
    pub(super) in_flight: AtomicUsize,
    /// The rows of paged results still to be fetched. Dropped with the
    /// session, so closing it or ending its connection frees them.
    pub(super) cursors: std::sync::Mutex<super::paging::CursorStore>,
    /// The confirmation challenges issued on this session and not yet spent.
    pub(super) challenges: std::sync::Mutex<super::confirmation::ChallengeStore>,
    /// The region the session connects in instead of its profile's own.
    pub(super) region: std::sync::OnceLock<String>,
}

impl OperatorSession {
    pub(super) fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }
}

/// One in-flight statement's hold on its session's counter. Released on
/// drop — including when the statement's task is aborted — so the count
/// cannot leak past the work it names.
pub(super) struct SessionInFlight {
    session: Arc<OperatorSession>,
}

impl SessionInFlight {
    /// Counts one more statement in flight on `session` until the guard
    /// drops.
    pub(super) fn enter(session: &Arc<OperatorSession>) -> Self {
        session.in_flight.fetch_add(1, Ordering::Relaxed);
        Self {
            session: Arc::clone(session),
        }
    }
}

impl Drop for SessionInFlight {
    fn drop(&mut self) {
        self.session.in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

/// The place a running connection test holds among the sessions, so it has
/// their caps, and ends with its connection and with the daemon. Dropping it
/// gives the place back.
pub(super) struct RunningTest {
    sessions: Arc<std::sync::Mutex<std::collections::HashMap<String, Arc<OperatorSession>>>>,
    transfers: Arc<dbflux_ipc::ObjectTransfers>,
    key: String,
    pub(super) session: Arc<OperatorSession>,
}

impl Drop for RunningTest {
    fn drop(&mut self) {
        {
            let mut sessions = lock_or_recover(&self.sessions);
            // Its id may be another test's by now.
            if sessions
                .get(&self.key)
                .is_some_and(|held| Arc::ptr_eq(held, &self.session))
            {
                sessions.remove(&self.key);
            }
        }
        self.transfers.close_owner(&self.key);
    }
}

const TEST_KEY_PREFIX: &str = "profile-test/";

fn test_key(connection_id: u64, test_id: &str) -> String {
    format!("{TEST_KEY_PREFIX}{connection_id}/{test_id}")
}

fn new_session(identity: ConnectionIdentity, profile_id: &str) -> Arc<OperatorSession> {
    Arc::new(OperatorSession {
        profile_id: profile_id.to_string(),
        owner: identity.connection_id,
        uid: identity.uid,
        connection: tokio::sync::Mutex::new(None),
        auth_wait: AuthWait::default(),
        lease: std::sync::Mutex::new(None),
        in_flight: AtomicUsize::new(0),
        cursors: std::sync::Mutex::new(Default::default()),
        challenges: std::sync::Mutex::new(Default::default()),
        region: std::sync::OnceLock::new(),
    })
}

impl OperatorServer {
    /// Admits a test named `test_id` by its connection.
    pub(super) fn begin_test(
        &self,
        identity: ConnectionIdentity,
        test_id: &str,
    ) -> Result<RunningTest, ChannelError> {
        let key = test_key(identity.connection_id, test_id);
        let session = new_session(identity, "");
        let mut sessions = lock_or_recover(&self.sessions);
        if sessions.contains_key(&key) {
            return Err(ChannelError::new(
                error_code::INVALID_REQUEST,
                format!("a test '{test_id}' is already running on this connection"),
            ));
        }
        refuse_session_over_cap(&sessions, identity)?;
        sessions.insert(key.clone(), Arc::clone(&session));
        self.transfers.open_owner(&key);
        drop(sessions);
        Ok(RunningTest {
            sessions: Arc::clone(&self.sessions),
            transfers: Arc::clone(&self.transfers),
            key,
            session,
        })
    }

    /// Ends every test `connection_id` is running, without waiting.
    pub(super) fn end_tests(&self, connection_id: u64) {
        let own = test_key(connection_id, "");
        for (key, session) in lock_or_recover(&self.sessions).iter() {
            if key.starts_with(&own) {
                session.auth_wait.close();
            }
        }
    }

    pub(super) fn cancel_test(
        &self,
        connection_id: u64,
        test_id: &str,
    ) -> Result<(), ChannelError> {
        let key = test_key(connection_id, test_id);
        let sessions = lock_or_recover(&self.sessions);
        let running = sessions.get(&key).ok_or_else(|| {
            ChannelError::new(
                error_code::SESSION_NOT_FOUND,
                format!("no test '{test_id}' is running on this connection"),
            )
        })?;
        // For good: a cancel may arrive before the test waits on anything.
        running.auth_wait.close();
        Ok(())
    }

    pub(super) async fn open_session(
        &self,
        identity: ConnectionIdentity,
        profile_id: &str,
    ) -> Result<String, ChannelError> {
        let uuid = Uuid::parse_str(profile_id).map_err(|_| {
            ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("'{profile_id}' is not a profile id"),
            )
        })?;
        let profile = self
            .state
            .profile_manager
            .read()
            .await
            .find_by_id(uuid)
            .cloned();
        let Some(profile) = profile else {
            return Err(ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                format!("no profile with id {profile_id}"),
            ));
        };
        refuse_unavailable_egress(&self.state, &profile, self.egress_mode)?;

        let session_id = Uuid::new_v4().to_string();
        let session = new_session(identity, profile_id);
        // The caps are checked and the session inserted under one lock, so
        // two opens racing for the last slot cannot both take it.
        let mut sessions = lock_or_recover(&self.sessions);
        refuse_session_over_cap(&sessions, identity)?;
        sessions.insert(session_id.clone(), session);
        self.transfers.open_owner(&session_id);
        Ok(session_id)
    }

    pub(super) async fn browse_schema(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<dbflux_core::SchemaSnapshot, ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        let profile = self.profile_of_session(&session).await?;
        let connection = self.ensure_connection(&session, &profile).await?;
        let schema = tokio::task::spawn_blocking(move || connection.schema().map_err(Box::new))
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
            .map_err(|error| {
                end_failed_hop(&session).unwrap_or_else(|| {
                    ChannelError::new(error_code::EXECUTION_FAILED, error.to_string())
                })
            })?;
        Ok(schema)
    }

    pub(super) async fn cancel_statement(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<String, ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        if session.auth_wait.cancel() {
            return Ok("requested".to_string());
        }
        // What a cancel names is the statement's own state — idle, starting,
        // dispatched — never the connection slot's population: a session that
        // finished its statement but kept its connection is idle.
        if session.in_flight() == 0 {
            return Ok("idle".to_string());
        }
        let Ok(slot) = session.connection.try_lock() else {
            // A statement is holding the slot while it opens the connection;
            // nothing is dispatched to cancel yet.
            return Ok("starting".to_string());
        };
        match slot.as_ref() {
            Some(connection) => {
                let connection = Arc::clone(connection);
                let cancelled = tokio::task::spawn_blocking(move || {
                    connection.cancel_active().map_err(Box::new)
                })
                .await
                .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?;
                match cancelled {
                    Ok(()) => Ok("requested".to_string()),
                    Err(error) => Ok(format!("unsupported: {error}")),
                }
            }
            // Running, but still before its first connection: starting.
            None => Ok("starting".to_string()),
        }
    }

    /// Whether an operation on the session may have to wait on AWS or on a hop
    /// before it can run: its connection is not open and its profile has an
    /// auth profile, a proxy or a tunnel. Such an operation runs beside the
    /// connection's loop, so a cancel of it is read.
    pub(super) async fn may_wait_on_auth(&self, connection_id: u64, session_id: &str) -> bool {
        let Ok(session) = self.session_of(connection_id, session_id) else {
            return false;
        };
        if matches!(session.connection.try_lock(), Ok(slot) if slot.is_some()) {
            return false;
        }
        self.profile_of_session(&session)
            .await
            .is_ok_and(|profile| {
                profile.selected_auth_profile_id().is_some()
                    || profile.names_managed_access()
                    || profile.names_a_proxy()
                    || profile.names_an_ssh_tunnel()
            })
    }

    pub(super) async fn close_session(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<(), ChannelError> {
        let session = self.remove_session(connection_id, session_id)?;
        self.end_transfers(session_id).await;
        close_session_connection(session).await;
        Ok(())
    }

    pub(super) fn session_of(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<Arc<OperatorSession>, ChannelError> {
        let session = lock_or_recover(&self.sessions).get(session_id).cloned();
        match session {
            Some(session)
                if session.owner == connection_id && !session_id.starts_with(TEST_KEY_PREFIX) =>
            {
                Ok(session)
            }
            // A session of another connection, a running test, or none: the
            // same refusal, so a caller learns nothing about other
            // connections' sessions.
            _ => Err(ChannelError::new(
                error_code::SESSION_NOT_FOUND,
                format!("no session '{session_id}' on this connection"),
            )),
        }
    }

    pub(super) fn remove_session(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<Arc<OperatorSession>, ChannelError> {
        let session = self.session_of(connection_id, session_id)?;
        lock_or_recover(&self.sessions).remove(session_id);
        Ok(session)
    }

    /// Closes the sessions one protocol connection owned, when it ends.
    pub(super) async fn close_owned_sessions(&self, connection_id: u64) {
        let owned: Vec<(String, Arc<OperatorSession>)> = lock_or_recover(&self.sessions)
            .iter()
            .filter(|(_, session)| session.owner == connection_id)
            .map(|(id, session)| (id.clone(), Arc::clone(session)))
            .collect();
        for (session_id, session) in owned {
            lock_or_recover(&self.sessions).remove(&session_id);
            self.end_transfers(&session_id).await;
            close_session_connection(session).await;
        }
    }

    /// Closes every live session, for the daemon's own shutdown: the
    /// connection tasks were aborted first, so nobody else is closing them.
    pub async fn close_sessions(&self, timeout: Duration) -> Vec<String> {
        let sessions: Vec<(String, Arc<OperatorSession>)> = lock_or_recover(&self.sessions)
            .iter()
            .map(|(id, session)| (id.clone(), Arc::clone(session)))
            .collect();
        lock_or_recover(&self.sessions).clear();

        let mut errors = Vec::new();
        let deadline = std::time::Instant::now() + timeout;
        if tokio::time::timeout(timeout, self.end_all_transfers())
            .await
            .is_err()
        {
            errors.push("the object transfers did not end in time".to_string());
        }
        for (session_id, session) in sessions {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            match tokio::time::timeout(remaining, close_session_connection(session)).await {
                Ok(()) => {}
                Err(_) => errors.push(format!(
                    "operator session {session_id} did not close within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        errors
    }

    pub(super) async fn profile_of_session(
        &self,
        session: &OperatorSession,
    ) -> Result<ConnectionProfile, ChannelError> {
        let uuid = Uuid::parse_str(&session.profile_id).map_err(|_| {
            ChannelError::new(error_code::INTERNAL, "a corrupted session profile id")
        })?;
        self.state
            .profile_manager
            .read()
            .await
            .find_by_id(uuid)
            .cloned()
            .ok_or_else(|| {
                ChannelError::new(
                    error_code::UNKNOWN_PROFILE,
                    format!(
                        "the session's profile {} is gone; close it and open another",
                        session.profile_id
                    ),
                )
            })
    }

    /// The session's database connection, opening it on first use.
    pub(super) async fn ensure_connection(
        &self,
        session: &OperatorSession,
        profile: &ConnectionProfile,
    ) -> Result<Arc<dyn Connection>, ChannelError> {
        let mut slot = session.connection.lock().await;
        if let Some(connection) = slot.as_ref() {
            // The next use opens the tunnel again.
            if let Some(reason) = hop_failure(session) {
                slot.take();
                drop_lease(session);
                return Err(ChannelError::new(error_code::CONNECT_FAILED, reason));
            }
            return Ok(Arc::clone(connection));
        }
        let moved;
        let profile = match session.region.get() {
            Some(region) => {
                let driver = self.state.driver_registry.get(&profile.driver_id());
                moved = super::tunnel::in_region(driver.map(AsRef::as_ref), profile, region)
                    .ok_or_else(|| {
                        ChannelError::new(
                            error_code::INVALID_REQUEST,
                            "the driver of this profile does not switch regions",
                        )
                    })?;
                &moved
            }
            None => profile,
        };
        refuse_unavailable_egress(&self.state, profile, self.egress_mode)?;
        refuse_hop_egress(&self.state, profile, self.egress_mode)?;
        let requester = super::audit::operator_actor(session.uid);
        let (connection, lease) = connect_profile(
            &self.state,
            &self.store,
            profile,
            &requester,
            &session.auth_wait,
            self.driver_connect_limit,
            None,
        )
        .await?;
        *session
            .lease
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = lease;
        *slot = Some(Arc::clone(&connection));
        Ok(connection)
    }
}

/// Why the hop of the session's connection ended, when it did.
fn hop_failure(session: &OperatorSession) -> Option<String> {
    session
        .lease
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .and_then(|hop| hop.failure())
}

fn drop_lease(session: &OperatorSession) {
    session
        .lease
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
}

/// What a request that failed because its tunnel died answers, dropping the
/// connection so the next request opens another one.
pub(super) fn end_failed_hop(session: &OperatorSession) -> Option<ChannelError> {
    let reason = hop_failure(session)?;
    // Read again under the lock: another request may have replaced both.
    if let Ok(mut slot) = session.connection.try_lock()
        && hop_failure(session).is_some()
    {
        slot.take();
        drop_lease(session);
    }
    Some(ChannelError::new(error_code::CONNECT_FAILED, reason))
}

/// Refuses a new session when its connection or its uid already holds the
/// allowance (C11).
fn refuse_session_over_cap(
    sessions: &std::collections::HashMap<String, Arc<OperatorSession>>,
    identity: ConnectionIdentity,
) -> Result<(), ChannelError> {
    let on_connection = sessions
        .values()
        .filter(|session| session.owner == identity.connection_id)
        .count();
    if on_connection >= MAX_SESSIONS_PER_CONNECTION {
        return Err(ChannelError::new(
            error_code::TOO_MANY_SESSIONS,
            format!(
                "this connection already holds {MAX_SESSIONS_PER_CONNECTION} sessions; close \
                 one before opening another"
            ),
        ));
    }
    let for_uid = sessions
        .values()
        .filter(|session| session.uid == identity.uid)
        .count();
    if for_uid >= MAX_SESSIONS_PER_UID {
        return Err(ChannelError::new(
            error_code::TOO_MANY_SESSIONS,
            format!(
                "uid {} already holds {MAX_SESSIONS_PER_UID} sessions across its connections; \
                 close one before opening another",
                identity.uid
            ),
        ));
    }
    Ok(())
}

/// A profile whose driver cannot verify TLS to its database is not served
/// (C1'): the refusal names the driver.
pub(super) fn refuse_unavailable_egress(
    state: &ServerState,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Result<(), ChannelError> {
    crate::daemon::egress::check_served(&state.driver_registry, profile, mode)
        .map_err(|reason| ChannelError::new(error_code::DRIVER_UNAVAILABLE, reason))
}

/// A profile that goes through a proxy or an SSH tunnel is served only when
/// the daemon can hand its driver a stream for the hop: a listener on a local
/// port is never opened (C6), and a direct connection would skip the hop the
/// profile asked for.
pub(super) fn refuse_hop_egress(
    state: &ServerState,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Result<(), ChannelError> {
    crate::daemon::egress::check_hop_egress_in(&state.driver_registry, profile, mode)
        .map_err(|refusal| ChannelError::new(error_code::EGRESS_UNVERIFIABLE, refusal.to_string()))
}

pub(super) async fn close_session_connection(session: Arc<OperatorSession>) {
    // A connect waiting on AWS holds the connection slot.
    session.auth_wait.close();
    // A statement still holding the slot keeps the connection: its drop is
    // what closes it, and waiting on the lock here would hold the teardown
    // hostage to the same blocking driver call the statement is parked on.
    let Ok(mut slot) = session.connection.try_lock() else {
        log::info!(
            "an operator session's statement is still running; its connection closes \
             when the statement ends"
        );
        return;
    };
    if let Some(mut connection) = slot.take() {
        if let Some(connection) = Arc::get_mut(&mut connection) {
            if let Err(error) = connection.close() {
                log::warn!("an operator session's connection did not close: {error}");
            }
            // The hop ends with the connection, not with the session's last
            // reference.
            drop_lease(&session);
        } else {
            // A statement still holds a clone; its drop is what closes the
            // connection when the statement ends, and the daemon's own
            // shutdown aborts those tasks first.
            log::info!(
                "an operator session's statement is still running; its connection closes \
                 when the statement ends"
            );
        }
    }
}
