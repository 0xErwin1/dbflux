//! Waiting for a peer's first byte before it takes a connection slot (F12).
//!
//! A cold start leaves dead connections queued on the socket: the forwarder's
//! root-peer reconnects close theirs unwritten, and a client can connect and say
//! nothing. If every accepted connection took a per-uid slot at accept time, those
//! would hold the slots until each task noticed it was dead, and the real
//! connection could be refused. A slot is taken only once the peer has sent a byte
//! (the start of its MCP `initialize`), after a short bounded wait: a peer that
//! closes or stays silent in that window never took one, so nothing is released.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, ReadBuf};
use tokio::net::UnixStream;

/// How long an authorized peer may stay silent before its connection is dropped.
///
/// A client sends `initialize` as soon as it connects, so a legitimate peer needs
/// milliseconds. Five seconds covers a slow forwarder start while keeping a silent
/// peer from holding a file descriptor for long.
pub(crate) const FIRST_BYTE_WAIT: Duration = Duration::from_secs(5);

/// How many connections of one uid may wait for their first byte at once.
///
/// Each pending connection holds a descriptor for up to [`FIRST_BYTE_WAIT`], and
/// a connection that has not spoken takes no per-uid slot, so without this a uid
/// could hold the daemon's descriptors (and starve the operator socket) with
/// silent connects. A real client needs one or two while it reconnects; a
/// connection over the cap is closed at accept and audited like the per-uid
/// connection cap.
pub(crate) const MAX_PENDING_PER_UID: usize = 8;

/// How many bytes are read while waiting: the beginning of the first frame.
const FIRST_READ_BYTES: usize = 4096;

/// What the wait for a first byte found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FirstByte {
    /// The peer sent these bytes; they must be replayed ahead of the stream.
    Received(Vec<u8>),
    /// The peer closed without sending anything.
    Closed,
    /// The peer stayed silent for the whole wait.
    Silent,
    /// Reading failed.
    Failed(io::ErrorKind),
}

/// Waits up to `wait` for the first bytes of `stream`.
pub(crate) async fn await_first_bytes(stream: &UnixStream, wait: Duration) -> FirstByte {
    let reading = async {
        let mut buffer = [0u8; FIRST_READ_BYTES];
        loop {
            if let Err(error) = stream.readable().await {
                return FirstByte::Failed(error.kind());
            }
            match stream.try_read(&mut buffer) {
                Ok(0) => return FirstByte::Closed,
                Ok(read) => return FirstByte::Received(buffer.get(..read).unwrap_or(&[]).to_vec()),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) => return FirstByte::Failed(error.kind()),
            }
        }
    };
    tokio::time::timeout(wait, reading)
        .await
        .unwrap_or(FirstByte::Silent)
}

/// A reader that yields bytes already taken from the stream before the stream's own.
#[derive(Debug)]
pub(crate) struct Replay<R> {
    prefix: Vec<u8>,
    position: usize,
    inner: R,
}

impl<R> Replay<R> {
    pub(crate) fn new(prefix: Vec<u8>, inner: R) -> Self {
        Self {
            prefix,
            position: 0,
            inner,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for Replay<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(pending) = this.prefix.get(this.position..)
            && !pending.is_empty()
        {
            let take = pending.len().min(buffer.remaining());
            if let Some(chunk) = pending.get(..take) {
                buffer.put_slice(chunk);
            }
            this.position += take;
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(context, buffer)
    }
}
