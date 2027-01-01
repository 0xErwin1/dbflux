//! An idle timeout for a connection (C11).
//!
//! A connection whose peer stops talking must not stay open forever: an
//! abandoned SSH session or a client that was killed leaves the daemon holding
//! state for it. The timeout belongs to the *connection*, not to each direction:
//! a peer that keeps reading while the server has nothing to say is working, and
//! cutting its next write because the write side alone was quiet would break a
//! live session. One [`IdleDeadline`] is therefore shared by both halves of a
//! connection and any read or write moves it forward.
//!
//! The wrapper is a `tokio::io::AsyncRead`/`AsyncWrite` adapter, which is the
//! layer rmcp's transport sits on: the MCP server needs no timeout of its own and
//! a timed-out operation surfaces as a transport error that ends the session.
//!
//! # A long tool call counts as idle time
//!
//! The deadline is per connection and moves only on bytes read or written. A
//! tool call that runs longer than the timeout without either side sending a
//! byte (a slow query, an approval waiting on a human) ends the session when the
//! timeout passes, and the agent must reconnect: its sessions survive the
//! connection, but the call in flight is lost. The timeout is therefore the
//! longest an agent may wait for one answer, and
//! [`DaemonLimits::new`](super::DaemonLimits::new) is where an operator sets it
//! above their slowest legitimate call.

use std::future::Future;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// The message a timed-out operation carries.
const IDLE_MESSAGE: &str = "the connection was idle for longer than the daemon allows";

/// When a connection last made progress, shared by every operation on it.
///
/// Cloning hands the same deadline to another half of the connection; any
/// successful read or write touches it for all of them.
#[derive(Debug, Clone)]
pub struct IdleDeadline {
    idle: Duration,
    last_activity: Arc<Mutex<Instant>>,
}

impl IdleDeadline {
    pub fn new(idle: Duration) -> Self {
        Self {
            idle,
            last_activity: Arc::new(Mutex::new(Instant::now())),
        }
    }

    /// Records progress on the connection, for both directions.
    fn touch(&self) {
        let mut last_activity = match self.last_activity.lock() {
            Ok(last_activity) => last_activity,
            Err(poisoned) => poisoned.into_inner(),
        };
        *last_activity = Instant::now();
    }

    /// The instant this connection must make progress by.
    fn next_deadline(&self) -> Instant {
        let last_activity = match self.last_activity.lock() {
            Ok(last_activity) => last_activity,
            Err(poisoned) => poisoned.into_inner(),
        };
        *last_activity + self.idle
    }

    /// Whether the connection has been silent for longer than it may be.
    fn expired(&self) -> bool {
        Instant::now() >= self.next_deadline()
    }
}

/// Wraps a stream half so an operation that makes no progress within the
/// connection's idle window fails with [`io::ErrorKind::TimedOut`].
#[derive(Debug)]
pub struct IdleTimeout<T> {
    inner: T,
    deadline: IdleDeadline,
    /// The timer that wakes this half when the connection's deadline arrives.
    /// Boxed so the wrapper itself stays `Unpin`, which the stream traits need.
    timer: std::pin::Pin<Box<Sleep>>,
    timer_target: Option<Instant>,
}

impl<T> IdleTimeout<T> {
    /// Wraps a stream on its own: nothing else touches its deadline, which is what
    /// a standalone stream (a test, a one-way pipe) needs.
    pub fn new(inner: T, idle: Duration) -> Self {
        Self::shared(inner, IdleDeadline::new(idle))
    }

    /// Wraps one half of a connection whose deadline the other half shares.
    pub fn shared(inner: T, deadline: IdleDeadline) -> Self {
        Self {
            inner,
            deadline,
            timer: Box::pin(tokio::time::sleep(Duration::ZERO)),
            timer_target: None,
        }
    }

    /// The wrapped half, for a connection that hands its halves to another
    /// transport (the operator's agent stream).
    pub fn into_inner(self) -> T {
        self.inner
    }

    /// Points this half's timer at the connection's current deadline, if it moved.
    fn arm(&mut self) {
        let target = self.deadline.next_deadline();
        if self.timer_target != Some(target) {
            self.timer_target = Some(target);
            self.timer = Box::pin(tokio::time::sleep_until(target));
        }
    }
}

fn idle_error() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, IDLE_MESSAGE)
}

impl<T: AsyncRead + Unpin> AsyncRead for IdleTimeout<T> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.deadline.expired() {
                return std::task::Poll::Ready(Err(idle_error()));
            }
            this.arm();

            let polled = std::pin::Pin::new(&mut this.inner).poll_read(context, buffer);
            if polled.is_ready() {
                this.deadline.touch();
                return polled;
            }
            if this.timer.as_mut().poll(context).is_ready() {
                // The deadline this half waited for passed. It may have moved
                // because the other direction made progress, so look again
                // instead of cutting the connection.
                continue;
            }
            return std::task::Poll::Pending;
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for IdleTimeout<T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        loop {
            if this.deadline.expired() {
                return std::task::Poll::Ready(Err(idle_error()));
            }
            this.arm();

            let polled = std::pin::Pin::new(&mut this.inner).poll_write(context, buffer);
            if polled.is_ready() {
                this.deadline.touch();
                return polled;
            }
            if this.timer.as_mut().poll(context).is_ready() {
                continue;
            }
            return std::task::Poll::Pending;
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            if this.deadline.expired() {
                return std::task::Poll::Ready(Err(idle_error()));
            }
            this.arm();

            let polled = std::pin::Pin::new(&mut this.inner).poll_flush(context);
            if polled.is_ready() {
                this.deadline.touch();
                return polled;
            }
            if this.timer.as_mut().poll(context).is_ready() {
                continue;
            }
            return std::task::Poll::Pending;
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}
