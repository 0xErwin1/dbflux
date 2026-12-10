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
            // Bytes after the last newline belong to the next frame, so one read
            // that spans several lines only counts what is still unfinished.
            match chunk.iter().rposition(|byte| *byte == b'\n') {
                Some(newline) => this.seen = chunk.len() - newline - 1,
                None => this.seen += chunk.len(),
            }
            if this.seen > this.limit {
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
mod tests {
    use super::{FRAME_LIMIT_MESSAGE, FrameLimit};
    use std::io::ErrorKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A duplex pair with the reading half wrapped at `limit`.
    fn limited_read(
        limit: usize,
    ) -> (
        tokio::io::WriteHalf<tokio::io::DuplexStream>,
        FrameLimit<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    ) {
        let (client, daemon) = tokio::io::duplex(1024);
        let (client_read, client_write) = tokio::io::split(client);
        drop(client_read);
        let (daemon_read, _daemon_write) = tokio::io::split(daemon);
        (client_write, FrameLimit::with_limit(daemon_read, limit))
    }

    #[tokio::test]
    async fn a_frame_within_the_cap_passes_through_byte_for_byte() {
        let (mut client, mut limited) = limited_read(16);

        client
            .write_all(b"{\"jsonrpc\":\"2.0\"}\n")
            .await
            .expect("write a frame");

        let mut buffer = [0u8; 32];
        let read = limited
            .read(&mut buffer)
            .await
            .expect("a frame within the cap reads");
        assert_eq!(&buffer[..read], b"{\"jsonrpc\":\"2.0\"}\n");
    }

    #[tokio::test]
    async fn a_frame_past_the_cap_fails_the_read() {
        let (mut client, mut limited) = limited_read(8);

        client
            .write_all(b"0123456789") // ten bytes, no newline, cap is eight
            .await
            .expect("write an oversized frame");

        let mut buffer = [0u8; 32];
        let error = limited
            .read(&mut buffer)
            .await
            .expect_err("an oversized frame must fail the read");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(
            error.to_string().contains(FRAME_LIMIT_MESSAGE),
            "the refusal says what happened: {error}"
        );
    }

    #[tokio::test]
    async fn a_newline_resets_the_count_so_many_small_frames_pass() {
        let (mut client, mut limited) = limited_read(8);

        // Far more bytes than the cap in total, but never more than one byte per
        // frame: an ordinary long session, not an oversized frame.
        let stream = "a\n".repeat(64);
        client
            .write_all(stream.as_bytes())
            .await
            .expect("write many frames");

        let mut seen = Vec::new();
        let mut buffer = [0u8; 128];
        while seen.len() < stream.len() {
            let read = limited
                .read(&mut buffer)
                .await
                .expect("many small frames keep reading");
            assert!(read > 0, "the stream is still open");
            seen.extend_from_slice(&buffer[..read]);
        }
        assert_eq!(seen, stream.into_bytes());
    }
}
