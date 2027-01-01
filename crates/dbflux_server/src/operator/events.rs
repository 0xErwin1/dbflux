//! Push events on the operator connection (T9c).
//!
//! A connection that declared `push_events` is sent unsolicited `event`
//! frames when an agent's call is queued for approval, decided or reaches its
//! deadline, and when the store's state or counters change. The desktop reads
//! them to keep its approvals and its unlock prompt current without polling.
//!
//! # Where events come from
//!
//! The daemon does not hook every writer of the approval store (the agent
//! socket queues, another process may decide, time expires): one poll task
//! reads the store and the store's status and publishes what differs from what
//! it last saw. It runs only while a connection wants events, reuses the
//! approval store watcher's own diff (`approvals_watch::poll_events`), and is
//! nudged after the decisions and unlocks the operator channel makes itself,
//! so those do not wait for the next tick.
//!
//! # Delivery
//!
//! Each connection has its own bounded queue and its own writer task, so a
//! slow peer costs the daemon at most [`EVENT_QUEUE_CAP`] small events and
//! never holds up another connection's events. When the queue is full the
//! **oldest** event is dropped and counted: `lost` on every frame is the
//! total dropped for that connection, and `sequence` (assigned when an event is
//! queued, from 1) shows the gap. The connection is never closed for being
//! slow: an event is a hint to read state again, and the newest hints are the
//! ones worth keeping. A client that sees `lost` grow reads the approvals and
//! the store's status again.
//!
//! An event is the summary of something a request can read, built from typed
//! fields: it carries no statement, no plan, no value and no reason text.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorEventFrame, StoreState};
use dbflux_mcp_server::approvals_watch::{WatchEvent, WatchEventKind, poll_events};
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use super::governance::summary_of;
use super::transport::write_event_frame;
use super::{OperatorServer, SharedWriter, lock_or_recover};

/// How many events one connection may have queued and unwritten. Each is a
/// summary of a few hundred bytes.
pub(super) const EVENT_QUEUE_CAP: usize = 64;

/// How often the poll task looks for approvals and store changes.
pub(super) const EVENT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// One connection's queued events.
pub(super) struct Subscription {
    state: StdMutex<QueueState>,
    ready: Notify,
    cap: usize,
    /// Whether the connection declared `profile_edit`: a client that did not
    /// is never sent `profile_updated`.
    profile_edit: bool,
    /// Set when the connection stops wanting events (switch or close), so the
    /// writer finishes its current frame and exits instead of being aborted
    /// mid-frame.
    closed: AtomicBool,
}

struct QueueState {
    queue: VecDeque<(u64, OperatorEvent)>,
    next_sequence: u64,
    lost: u64,
}

impl Subscription {
    pub(super) fn new(cap: usize) -> Self {
        Self {
            state: StdMutex::new(QueueState {
                queue: VecDeque::new(),
                next_sequence: 1,
                lost: 0,
            }),
            ready: Notify::new(),
            cap: cap.max(1),
            profile_edit: false,
            closed: AtomicBool::new(false),
        }
    }

    /// Stops the writer after the frame it is writing, if any.
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.ready.notify_one();
    }

    /// Queues one event, dropping the oldest queued one when the queue is
    /// full.
    pub(super) fn push(&self, event: OperatorEvent) {
        {
            let mut state = lock_or_recover(&self.state);
            let sequence = state.next_sequence;
            state.next_sequence = state.next_sequence.saturating_add(1);
            if state.queue.len() >= self.cap {
                state.queue.pop_front();
                state.lost = state.lost.saturating_add(1);
            }
            state.queue.push_back((sequence, event));
        }
        self.ready.notify_one();
    }

    /// Takes every queued event as the frame it is written as, oldest first.
    pub(super) fn take_all(&self) -> Vec<OperatorEventFrame> {
        let mut state = lock_or_recover(&self.state);
        let lost = state.lost;
        state
            .queue
            .drain(..)
            .map(|(sequence, event)| OperatorEventFrame::new(sequence, lost, event))
            .collect()
    }

    /// Waits until something is queued, then takes it; `None` once closed and
    /// drained.
    async fn next_batch(&self) -> Option<Vec<OperatorEventFrame>> {
        loop {
            let frames = self.take_all();
            if !frames.is_empty() {
                return Some(frames);
            }
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
            self.ready.notified().await;
        }
    }
}

/// What the poll task last saw of the store, to publish only a change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StoreSnapshot {
    pub(super) state: StoreState,
    pub(super) unavailable_profiles: u32,
    pub(super) agent_calls_refused: u64,
}

impl StoreSnapshot {
    fn event(&self) -> OperatorEvent {
        OperatorEvent::StoreStatusChanged {
            state: self.state,
            unavailable_profiles: self.unavailable_profiles,
            agent_calls_refused: self.agent_calls_refused,
        }
    }
}

/// The connections that want events and the one task that looks for them.
pub(super) struct EventHub {
    subscribers: StdMutex<HashMap<u64, Arc<Subscription>>>,
    /// Whether the poll task is running; changed only with this lock held, so
    /// a connection that subscribes while the task is stopping starts a new
    /// one instead of waiting on a task that is leaving.
    polling: Mutex<bool>,
    nudge: Notify,
    queue_cap: usize,
    poll_interval: Duration,
}

impl EventHub {
    pub(super) fn new() -> Self {
        Self {
            subscribers: StdMutex::new(HashMap::new()),
            polling: Mutex::new(false),
            nudge: Notify::new(),
            queue_cap: EVENT_QUEUE_CAP,
            poll_interval: EVENT_POLL_INTERVAL,
        }
    }

    #[cfg(test)]
    pub(super) fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    #[cfg(test)]
    pub(super) async fn is_polling(&self) -> bool {
        *self.polling.lock().await
    }

    #[cfg(test)]
    pub(super) fn subscribers(&self) -> usize {
        lock_or_recover(&self.subscribers).len()
    }

    /// Asks the poll task to look now, after a change the operator channel made
    /// itself.
    pub(super) fn nudge(&self) {
        self.nudge.notify_one();
    }

    /// Sends `event` to every connection that declared push events.
    pub(super) fn announce(&self, event: &OperatorEvent) {
        self.publish(event);
        self.nudge();
    }

    fn publish(&self, event: &OperatorEvent) {
        let subscribers: Vec<Arc<Subscription>> = lock_or_recover(&self.subscribers)
            .values()
            .cloned()
            .collect();
        for subscription in subscribers {
            if matches!(event, OperatorEvent::ProfileUpdated { .. }) && !subscription.profile_edit {
                continue;
            }
            subscription.push(event.clone());
        }
    }

    fn has_subscribers(&self) -> bool {
        !lock_or_recover(&self.subscribers).is_empty()
    }

    /// Sends `event` to one connection, for what only it may hear.
    pub(super) fn send_to(&self, connection_id: u64, event: OperatorEvent) {
        let subscription = lock_or_recover(&self.subscribers)
            .get(&connection_id)
            .cloned();
        if let Some(subscription) = subscription {
            subscription.push(event);
        }
    }

    pub(super) fn close_subscription(&self, connection_id: u64) {
        let subscription = lock_or_recover(&self.subscribers).remove(&connection_id);
        if let Some(subscription) = subscription {
            subscription.close();
        }
    }
}

impl OperatorServer {
    /// Registers `connection_id` for the events that happen from now on: its
    /// queue exists, and the poll task runs primed with what is pending and
    /// how the store stands now, so those approvals are read with a list and
    /// not announced. A connection registers *before* its hello reply is
    /// written, so nothing that happens after the reply is missed, and starts
    /// its writer *after* it, so the reply is always the first frame.
    pub(super) async fn register_events(
        &self,
        connection_id: u64,
        profile_edit: bool,
    ) -> Arc<Subscription> {
        let subscription = Arc::new(Subscription {
            profile_edit,
            ..Subscription::new(self.events.queue_cap)
        });
        let mut polling = self.events.polling.lock().await;
        lock_or_recover(&self.events.subscribers).insert(connection_id, Arc::clone(&subscription));
        if !*polling {
            let primed = self.prime_events().await;
            *polling = true;
            let server = self.clone_shallow();
            let task = tokio::spawn(async move { server.poll_events_until_unwanted(primed).await });
            self.connections.remember(task);
        }
        subscription
    }

    /// Starts the task that writes a connection's queued events.
    ///
    /// It ends when a frame can no longer be written, which also ends the
    /// connection's dispatching: a peer that cannot take events cannot be
    /// trusted to match replies either.
    pub(super) fn start_event_writer(
        subscription: Arc<Subscription>,
        writer: &SharedWriter,
        dispatch_ended: &Arc<AtomicBool>,
    ) -> tokio::task::JoinHandle<()> {
        let writer = Arc::clone(writer);
        let dispatch_ended = Arc::clone(dispatch_ended);
        tokio::spawn(async move {
            loop {
                let Some(frames) = subscription.next_batch().await else {
                    return;
                };
                for frame in frames {
                    if !send_event(&writer, &frame).await {
                        dispatch_ended.store(true, Ordering::Relaxed);
                        return;
                    }
                }
            }
        })
    }

    /// Owns a connection's event writer so dropping it on any exit aborts the
    /// task, while a switch can finish the frame it is writing first.
    pub(super) fn event_writer_guard(
        subscription: Arc<Subscription>,
        writer: &SharedWriter,
        dispatch_ended: &Arc<AtomicBool>,
    ) -> EventWriterGuard {
        EventWriterGuard::new(Self::start_event_writer(
            subscription,
            writer,
            dispatch_ended,
        ))
    }
}

impl OperatorServer {
    /// What is pending and what the store looks like now.
    async fn prime_events(&self) -> Primed {
        let mut tracked = HashSet::new();
        // The first read only fills `tracked`: those approvals existed before
        // anyone asked for events.
        let _already_pending = self.read_approval_events(&mut tracked).await;
        Primed {
            tracked,
            store: self.store_snapshot().await,
        }
    }

    /// Runs the approval store watcher's diff once, returning the events.
    async fn read_approval_events(&self, tracked: &mut HashSet<Uuid>) -> Vec<WatchEvent> {
        let store = {
            let runtime = self.state.runtime.read().await;
            runtime.approval_service().store()
        };
        let mut owned = std::mem::take(tracked);
        let read = tokio::task::spawn_blocking(move || {
            let events = poll_events(store.as_ref(), &mut owned, None, now_epoch_ms());
            (owned, events)
        })
        .await;
        match read {
            Ok((owned, Ok(events))) => {
                *tracked = owned;
                events
            }
            Ok((owned, Err(error))) => {
                log::warn!("the approval store could not be read for events: {error}");
                *tracked = owned;
                Vec::new()
            }
            Err(error) => {
                log::warn!("reading the approval store for events did not finish: {error}");
                Vec::new()
            }
        }
    }

    /// Looks for changes until no connection wants events any more.
    async fn poll_events_until_unwanted(self, mut primed: Primed) {
        loop {
            tokio::select! {
                () = tokio::time::sleep(self.events.poll_interval) => {}
                () = self.events.nudge.notified() => {}
            }
            if !self.events.has_subscribers() {
                let mut polling = self.events.polling.lock().await;
                if !self.events.has_subscribers() {
                    *polling = false;
                    return;
                }
            }

            for watch in self.read_approval_events(&mut primed.tracked).await {
                if let Some(event) = approval_event(&watch) {
                    self.events.publish(&event);
                }
            }
            let store = self.store_snapshot().await;
            if store != primed.store {
                self.events.publish(&store.event());
                primed.store = store;
            }
        }
    }
}

/// A connection's event writer task; aborts on drop, or finishes gracefully
/// when a switch waits for it.
pub(super) struct EventWriterGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl EventWriterGuard {
    pub(super) fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    pub(super) async fn finish(&mut self) {
        let Some(handle) = self.handle.as_mut() else {
            return;
        };
        if let Err(error) = handle.await
            && !error.is_cancelled()
        {
            log::warn!("the operator event writer did not end cleanly: {error}");
        }
        self.handle.take();
    }
}

impl Drop for EventWriterGuard {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}

/// What the poll task knows between ticks.
struct Primed {
    tracked: HashSet<Uuid>,
    store: StoreSnapshot,
}

/// The push event a watcher event is, or `None` for one that says nothing
/// to announce.
fn approval_event(watch: &WatchEvent) -> Option<OperatorEvent> {
    let approval = summary_of(watch.execution.as_ref()?);
    match watch.kind {
        WatchEventKind::Pending => Some(OperatorEvent::ApprovalPending { approval }),
        WatchEventKind::Approved | WatchEventKind::Rejected => {
            Some(OperatorEvent::ApprovalDecided { approval })
        }
        WatchEventKind::Expired => Some(OperatorEvent::ApprovalExpired { approval }),
        WatchEventKind::NotFound => None,
    }
}

async fn send_event(writer: &SharedWriter, frame: &OperatorEventFrame) -> bool {
    let mut guard = writer.lock().await;
    match write_event_frame(&mut *guard, frame).await {
        Ok(()) => true,
        Err(error) => {
            log::info!("the operator connection no longer takes events: {error}");
            false
        }
    }
}

fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}
