//! One long-lived connection per machine, supervised (C11).
//!
//! [`MachineLink::spawn`] starts a task that keeps one operator connection
//! open for as long as the link lives, and publishes what it is doing as a
//! [`LinkState`] the UI subscribes to. The loop is:
//!
//! 1. Verify the pin ([`PinStore::verify`]). A pin that cannot be trusted
//!    stops the link in [`LinkState::PinMismatch`] before `ssh` is started.
//! 2. Open a transport and run the handshake. If `ssh` ends instead, its
//!    stderr decides: a refused host key stops the link in
//!    [`LinkState::PinMismatch`] (M2, no automatic retry); anything else is
//!    [`LinkState::Unreachable`] with the reason.
//! 3. Stay connected. The link sends a cheap read now and then, so
//!    the daemon's idle deadline does not close a quiet connection and the
//!    desktop never has to authenticate again (a FIDO2 key would ask for a
//!    touch each time). A connection that stops answering is dropped.
//! 4. When the connection ends, wait out the backoff and start again.

mod pump;
mod runner;

use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::backoff::{BackoffPolicy, Clock};
use crate::client::{ClientConfig, ClientError, Noticed, OperatorClient};
use crate::connector::Connector;
use crate::events::LinkEvent;
use crate::pin::PinStore;
use crate::record::MachineRecord;
use crate::state::LinkState;
use crate::unlock::StoreView;

/// The idle timeout a daemon applies unless its operator changed it (15
/// minutes, `idle_timeout_seconds` in its configuration). A connection quiet
/// for that long is closed by the daemon.
pub const DAEMON_DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(900);

/// The keepalive is this fraction of the daemon's idle timeout, so a probe
/// or two can be lost before the daemon would close the connection.
const KEEPALIVE_DIVISOR: u32 = 3;

/// The shortest keepalive, so an idle timeout of zero is never a busy loop. It
/// stays below one second because the daemon accepts an idle timeout of one.
const MIN_KEEPALIVE: Duration = Duration::from_millis(100);

/// How a link behaves.
#[derive(Debug, Clone)]
pub struct LinkConfig {
    pub backoff: BackoffPolicy,
    pub client: ClientConfig,
    /// How long a connected link stays silent before it probes the server.
    /// `None` turns the probe off. It must stay below the daemon's
    /// `idle_timeout`, or the daemon closes the quiet connection first and
    /// the desktop authenticates again (a FIDO2 key asks for a touch each
    /// time). [`LinkConfig::for_daemon_idle_timeout`] derives it from that
    /// timeout; the default assumes the daemon's default.
    pub keepalive_interval: Option<Duration>,
    /// How long the server has to answer a probe.
    pub keepalive_timeout: Duration,
}

impl LinkConfig {
    /// A configuration for a daemon whose `idle_timeout` is `idle_timeout`:
    /// the keepalive is a third of it, at least 100 ms.
    pub fn for_daemon_idle_timeout(idle_timeout: Duration) -> Self {
        Self {
            backoff: BackoffPolicy::default(),
            client: ClientConfig::default(),
            keepalive_interval: Some((idle_timeout / KEEPALIVE_DIVISOR).max(MIN_KEEPALIVE)),
            keepalive_timeout: Duration::from_secs(30),
        }
    }
}

impl Default for LinkConfig {
    fn default() -> Self {
        Self::for_daemon_idle_timeout(DAEMON_DEFAULT_IDLE_TIMEOUT)
    }
}

/// What a link is built from.
#[derive(Clone)]
pub struct LinkDeps {
    pub pins: Arc<PinStore>,
    pub connector: Arc<dyn Connector>,
    pub clock: Arc<dyn Clock>,
}

/// Why a request through a link failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkError {
    /// The link is not connected right now; its state says why.
    NotConnected,
    Client(ClientError),
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConnected => write!(formatter, "the machine is not connected"),
            Self::Client(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for LinkError {}

/// Why a request that was not written failed.
fn never_sent(error: ClientError) -> LinkError {
    match error {
        ClientError::Closed(_) => LinkError::NotConnected,
        other => LinkError::Client(other),
    }
}

type ClientSlot = Arc<Mutex<Option<Arc<OperatorClient>>>>;

/// How many link events a follower may be behind before it is told to read
/// the state again.
const LINK_EVENT_BUFFER: usize = 256;

/// The handle to one machine's supervised connection.
pub struct MachineLink {
    state: watch::Receiver<LinkState>,
    client: ClientSlot,
    events: broadcast::Sender<LinkEvent>,
    /// Older than the supervisor task, for the first follower.
    first_events: Mutex<Option<broadcast::Receiver<LinkEvent>>>,
    store: watch::Receiver<Option<StoreView>>,
    shutdown: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
    running: Weak<()>,
}

impl MachineLink {
    /// Starts supervising `machine`. The first state is `Connecting`.
    pub fn spawn(machine: MachineRecord, deps: LinkDeps, config: LinkConfig) -> Self {
        let (state_sender, state) = watch::channel(LinkState::Connecting { attempt: 1 });
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let client: ClientSlot = Arc::new(Mutex::new(None));
        let (events, first_events) = broadcast::channel(LINK_EVENT_BUFFER);
        let (store_sender, store) = watch::channel(None);

        let alive = Arc::new(());
        let running = Arc::downgrade(&alive);
        let runner = runner::Runner {
            machine,
            deps,
            config,
            state: state_sender,
            client: client.clone(),
            events: events.clone(),
            store: Arc::new(store_sender),
            shutdown: shutdown_receiver,
        };
        let task = tokio::spawn(async move {
            let _alive = alive;
            runner::run(runner).await;
        });

        Self {
            state,
            client,
            events,
            first_events: Mutex::new(Some(first_events)),
            store,
            shutdown,
            task: Some(task),
            running,
        }
    }

    /// Upgradable for as long as the supervisor task runs.
    pub(crate) fn running(&self) -> Weak<()> {
        self.running.clone()
    }

    /// The current state.
    pub fn state(&self) -> LinkState {
        self.state.borrow().clone()
    }

    /// A receiver that wakes on every state change, for the UI.
    pub fn subscribe(&self) -> watch::Receiver<LinkState> {
        self.state.clone()
    }

    /// Follows the events the machine pushes, across reconnects. The link
    /// sends [`LinkEvent::Resync`] each time it connects, so a follower
    /// subscribes first and reads the lists after, and reads them again on
    /// every `Resync`. The first call also gets what was sent since the link
    /// started, so a link that connects at once loses nothing.
    pub fn events(&self) -> broadcast::Receiver<LinkEvent> {
        self.first_events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or_else(|| self.events.subscribe())
    }

    /// What the machine last reported about its encrypted store: kept up to
    /// date from the events it pushes, and `None` while the link is not
    /// connected or the machine does not report it.
    pub fn store(&self) -> watch::Receiver<Option<StoreView>> {
        self.store.clone()
    }

    /// Sends one request on the current connection.
    pub async fn request(&self, op: OperatorOp) -> Result<OperatorReply, LinkError> {
        self.request_noticed(op).await.map(|(reply, _)| reply)
    }

    /// Like [`Self::request`], with the machine's `audit_unavailable` notice
    /// when the reply carried one. A connection that closed before the request
    /// was written is [`LinkError::NotConnected`], so a
    /// [`ClientError::Closed`] always means the machine may have received it.
    pub async fn request_noticed(&self, op: OperatorOp) -> Result<Noticed, LinkError> {
        let client = self
            .client
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or(LinkError::NotConnected)?;
        let sent = client.send_request(op).await.map_err(never_sent)?;
        client.reply_to(sent).await.map_err(LinkError::Client)
    }

    /// Stops the link and waits for it to finish.
    pub async fn shutdown(mut self) {
        self.shutdown.send_replace(true);
        if let Some(task) = self.task.take()
            && let Err(error) = task.await
        {
            log::debug!("a machine link task ended abnormally: {error}");
        }
    }
}

impl Drop for MachineLink {
    fn drop(&mut self) {
        self.shutdown.send_replace(true);
    }
}

#[cfg(test)]
mod tests;
