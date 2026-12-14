//! A byte cap on one MCP frame (C11).
//!
//! rmcp's transport reads until the next newline with no bound of its own, and a
//! peer that streams bytes without ever finishing a frame would grow that buffer
//! for as long as the connection lives: every read also moves the idle deadline
//! forward, so the idle timeout cannot stop it either. One authorized agent
//! could therefore exhaust the daemon's memory without ever sending a single
//! request. The daemon caps how many bytes one frame may carry: a read that
//! pushes a frame past the cap fails the transport, which ends the session and
//! closes the connection. Frames within the cap pass through unchanged.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};

/// The most bytes one newline-delimited MCP frame may carry.
///
/// A JSON-RPC request carries a statement, a WHERE clause or a document to
/// insert; none of them legitimately reaches megabytes, and sixteen of them is
/// generous beyond any real request. The number that matters is that there is
/// one: the per-uid connection cap bounds how many connections an agent may
/// hold, and this cap bounds what each of them may buffer.
pub(crate) const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// The message a refused frame carries.
const FRAME_LIMIT_MESSAGE: &str = "an MCP frame exceeded the byte cap the daemon allows";

/// Wraps a stream half so a single frame cannot exceed a byte cap.
///
/// The count is per frame, not per connection: a newline ends a frame, so a
/// long session of ordinary requests never trips the cap. The wrapper sits below
/// rmcp's transport, which is what makes the refusal effective — the transport's
/// own `read_until` would keep buffering whatever the stream delivers.
#[derive(Debug)]
pub(crate) struct FrameLimit<T> {
    inner: T,
    /// Bytes of the frame being read so far.
    seen: usize,
    limit: usize,
}

impl<T> FrameLimit<T> {
    /// Wraps a stream half with the daemon's frame cap.
    pub(crate) fn new(inner: T) -> Self {
        Self::with_limit(inner, MAX_FRAME_BYTES)
    }

    /// Wraps a stream half with an explicit cap, so the rule itself can be
    /// tested with a small number instead of megabytes.
    pub(crate) fn with_limit(inner: T, limit: usize) -> Self {
        Self {
            inner,
            seen: 0,
            limit,
        }
    }
}

impl<T> FrameLimit<T> {
    /// Takes `chunk` into the count and returns the longest frame it touched.
    ///
    /// Every newline-delimited piece of the chunk is a frame or the start of one:
    /// the piece before the first newline continues the frame already being read,
    /// and the pieces between newlines are whole frames. A frame that ends inside
    /// this very chunk is still measured, so a newline cannot hide the bytes that
    /// came before it. Bytes after the last newline start the next frame.
    fn count(&mut self, chunk: &[u8]) -> usize {
        let mut longest = self.seen;
        let mut pieces = chunk.split(|byte| *byte == b'\n').peekable();
        while let Some(piece) = pieces.next() {
            let length = self.seen.saturating_add(piece.len());
            longest = longest.max(length);
            // A piece followed by another one ended with a newline.
            self.seen = if pieces.peek().is_some() { 0 } else { length };
        }
        longest
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for FrameLimit<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buffer.filled().len();
        let polled = Pin::new(&mut this.inner).poll_read(context, buffer);
        if let Poll::Ready(Ok(())) = &polled {
            let chunk = buffer.filled().get(before..).unwrap_or(&[]);
            if this.count(chunk) > this.limit {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    FRAME_LIMIT_MESSAGE,
                )));
            }
        }
        polled
    }
}

#[cfg(test)]
mod tests;
