//! An idle timeout for a bidirectional stream (C11).
//!
//! A connection whose peer stops talking must not stay open forever: an
//! abandoned SSH session or a client that was killed leaves the daemon holding
//! state for it. The timeout is applied per read and per write, so any progress
//! resets it and only silence ends the connection.
//!
//! The wrapper is a `tokio::io::AsyncRead`/`AsyncWrite` adapter, which is the
//! layer rmcp's transport sits on: the MCP server needs no timeout of its own and
//! a timed-out read surfaces as a transport error that ends the session.

use std::future::Future;
use std::io;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};

/// The message a timed-out read or write carries.
const IDLE_MESSAGE: &str = "the connection was idle for longer than the daemon allows";

/// Wraps a stream half so an operation that makes no progress within `idle`
/// fails with [`io::ErrorKind::TimedOut`].
#[derive(Debug)]
pub struct IdleTimeout<T> {
    inner: T,
    idle: Duration,
    /// Boxed so the wrapper itself stays `Unpin`, which the stream traits need.
    deadline: std::pin::Pin<Box<Sleep>>,
}

impl<T> IdleTimeout<T> {
    pub fn new(inner: T, idle: Duration) -> Self {
        Self {
            inner,
            idle,
            deadline: Box::pin(tokio::time::sleep(idle)),
        }
    }

    fn restart(&mut self) {
        self.deadline = Box::pin(tokio::time::sleep_until(Instant::now() + self.idle));
    }

    fn expired(&mut self, context: &mut std::task::Context<'_>) -> bool {
        self.deadline.as_mut().poll(context).is_ready()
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
        if this.expired(context) {
            return std::task::Poll::Ready(Err(idle_error()));
        }
        let polled = std::pin::Pin::new(&mut this.inner).poll_read(context, buffer);
        if polled.is_ready() {
            this.restart();
        }
        polled
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for IdleTimeout<T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.expired(context) {
            return std::task::Poll::Ready(Err(idle_error()));
        }
        let polled = std::pin::Pin::new(&mut this.inner).poll_write(context, buffer);
        if polled.is_ready() {
            this.restart();
        }
        polled
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.expired(context) {
            return std::task::Poll::Ready(Err(idle_error()));
        }
        let polled = std::pin::Pin::new(&mut this.inner).poll_flush(context);
        if polled.is_ready() {
            this.restart();
        }
        polled
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(context)
    }
}
