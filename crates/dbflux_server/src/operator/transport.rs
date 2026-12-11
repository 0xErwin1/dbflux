//! The operator channel's frame transport: newline-delimited JSON with a byte
//! cap, read into zeroizing memory (C11).
//!
//! The agent socket caps rmcp's newline-delimited frames the same way; this is
//! the operator channel's twin, with one addition the agent side cannot make:
//! every frame the daemon buffers is a [`Zeroizing`] buffer, because operator
//! frames carry the store passphrase and copied secrets. A frame that pushes
//! past the cap fails the read, which ends the connection — a peer that
//! streams bytes without ever finishing a line gets closed, not buffered.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use zeroize::{Zeroize, Zeroizing};

use dbflux_ipc::daemon_socket::{MAX_FRAME_BYTES, OperatorResponse};

/// The message a refused frame carries.
const FRAME_LIMIT_MESSAGE: &str = "an operator frame exceeded the byte cap the daemon allows";

/// The chunk size one read fills; a frame arrives in as many chunks as it
/// needs.
const READ_CHUNK: usize = 8 * 1024;

/// Reads newline-terminated frames into zeroizing memory, refusing a frame
/// that outgrows [`MAX_FRAME_BYTES`].
///
/// The cap is per frame, not per connection: a newline ends a frame, so a long
/// session of ordinary requests never trips it.
pub(crate) struct FrameReader<R: AsyncRead + Unpin> {
    inner: R,
    cap: usize,
    /// Bytes of the frame being assembled, zeroized.
    pending: Zeroizing<Vec<u8>>,
    /// How far into `pending` the newline search already reached: the next
    /// search resumes there, so assembling one large frame stays linear
    /// instead of rescanning every byte already read.
    scanned: usize,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self::with_cap(inner, MAX_FRAME_BYTES)
    }

    /// Wraps a reader with an explicit cap, so the rule itself can be tested
    /// with a small number instead of megabytes.
    pub(crate) fn with_cap(inner: R, cap: usize) -> Self {
        Self {
            inner,
            cap,
            pending: Zeroizing::new(Vec::new()),
            scanned: 0,
        }
    }

    /// Reads the next frame, returning its bytes without the newline.
    ///
    /// `Ok(None)` is a clean end of the stream with no frame half-read. A
    /// stream that ends in the middle of a frame is an error, not a truncated
    /// frame: the protocol's frames are whole lines or nothing.
    pub(crate) async fn read_frame(&mut self) -> io::Result<Option<Zeroizing<Vec<u8>>>> {
        loop {
            // The newline search runs first, so pipelined frames that share
            // `pending` keep being served; the cap then refuses the frame the
            // newline delimits — or the one being assembled without one.
            if let Some(position) = find_newline(&self.pending, self.scanned) {
                if position > self.cap {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        FRAME_LIMIT_MESSAGE,
                    ));
                }
                let mut frame = std::mem::take(&mut self.pending);
                let rest = frame.split_off(position + 1);
                frame.truncate(position);
                self.pending = Zeroizing::new(rest);
                self.scanned = 0;
                return Ok(Some(frame));
            }
            self.scanned = self.pending.len();

            if self.pending.len() > self.cap {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    FRAME_LIMIT_MESSAGE,
                ));
            }

            let mut chunk = [0u8; READ_CHUNK];
            let read = self.inner.read(&mut chunk).await?;
            if read == 0 {
                return if self.pending.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the operator connection ended mid-frame",
                    ))
                };
            }
            self.pending
                .extend_from_slice(chunk.get(..read).unwrap_or(&[]));
            // The scratch held frame bytes, which can carry secrets; clear it
            // before the next read reuses it (C11).
            chunk.zeroize();
        }
    }
}

fn find_newline(bytes: &[u8], from: usize) -> Option<usize> {
    let rest = bytes.get(from..)?;
    rest.iter()
        .position(|byte| *byte == b'\n')
        .map(|position| position + from)
}

/// Serializes one response and writes it as a single newline-terminated
/// frame.
///
/// The bytes are serialized into zeroizing memory: a response carries query
/// results, and keeping the buffer zeroized costs nothing.
pub(crate) async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    response: &OperatorResponse,
) -> io::Result<()> {
    let mut frame = Zeroizing::new(serde_json::to_vec(response).map_err(io::Error::other)?);
    frame.push(b'\n');
    writer.write_all(frame.as_slice()).await?;
    writer.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    fn reader_with_cap(
        cap: usize,
    ) -> (
        tokio::io::WriteHalf<tokio::io::DuplexStream>,
        FrameReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    ) {
        let (client, daemon) = duplex(1024);
        let (client_read, client_write) = tokio::io::split(client);
        drop(client_read);
        let (daemon_read, _daemon_write) = tokio::io::split(daemon);
        (client_write, FrameReader::with_cap(daemon_read, cap))
    }

    #[tokio::test]
    async fn a_frame_within_the_cap_is_returned_without_its_newline() {
        let (mut client, mut reader) = reader_with_cap(64);

        client
            .write_all(b"{\"id\":1}\n")
            .await
            .expect("write a frame");

        let frame = reader
            .read_frame()
            .await
            .expect("a frame within the cap reads")
            .expect("the stream is open");
        assert_eq!(frame.as_slice(), b"{\"id\":1}");
    }

    #[tokio::test]
    async fn several_frames_in_one_read_are_split_correctly() {
        let (mut client, mut reader) = reader_with_cap(64);

        client
            .write_all(b"first\nsecond\n")
            .await
            .expect("write two frames in one go");

        let first = reader.read_frame().await.expect("read").expect("open");
        let second = reader.read_frame().await.expect("read").expect("open");
        assert_eq!(first.as_slice(), b"first");
        assert_eq!(second.as_slice(), b"second");
    }

    #[tokio::test]
    async fn a_frame_past_the_cap_fails_the_read() {
        let (mut client, mut reader) = reader_with_cap(8);

        client
            .write_all(b"0123456789") // ten bytes, no newline, cap is eight
            .await
            .expect("write an oversized frame");

        let error = reader
            .read_frame()
            .await
            .expect_err("an oversized frame must fail the read");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains(FRAME_LIMIT_MESSAGE),
            "the refusal says what happened: {error}"
        );
    }

    #[tokio::test]
    async fn a_complete_frame_past_the_cap_fails_the_read() {
        let (mut client, mut reader) = reader_with_cap(8);

        // The frame carries its newline, so the reader sees it whole; the cap
        // refuses it all the same instead of answering from its bytes.
        client
            .write_all(b"0123456789\n")
            .await
            .expect("write a complete oversized frame");

        let error = reader
            .read_frame()
            .await
            .expect_err("a complete oversized frame must fail the read");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(
            error.to_string().contains(FRAME_LIMIT_MESSAGE),
            "the refusal says what happened: {error}"
        );
    }

    #[tokio::test]
    async fn many_small_frames_never_trip_the_cap() {
        let (mut client, mut reader) = reader_with_cap(8);

        // Far more bytes than the cap in total, but never more than one byte
        // per frame.
        let stream = "a\n".repeat(64);
        client
            .write_all(stream.as_bytes())
            .await
            .expect("write many frames");

        let mut seen = 0;
        while seen < 64 {
            let frame = reader
                .read_frame()
                .await
                .expect("many small frames keep reading")
                .expect("the stream is open");
            assert_eq!(frame.as_slice(), b"a");
            seen += 1;
        }
    }

    #[tokio::test]
    async fn a_clean_close_with_no_partial_frame_is_none() {
        let (mut client, mut reader) = reader_with_cap(64);
        client.write_all(b"done\n").await.expect("write");
        drop(client);

        let frame = reader
            .read_frame()
            .await
            .expect("read the frame")
            .expect("open");
        assert_eq!(frame.as_slice(), b"done");
        let end = reader
            .read_frame()
            .await
            .expect("a clean close is not an error");
        assert!(end.is_none(), "no partial frame was left");
    }

    #[tokio::test]
    async fn a_close_mid_frame_is_an_error() {
        let (mut client, mut reader) = reader_with_cap(64);
        client.write_all(b"half").await.expect("write half a frame");
        drop(client);

        let error = reader
            .read_frame()
            .await
            .expect_err("a half frame is not a frame");
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn a_response_round_trips_through_the_writer() {
        let (client, daemon) = duplex(1024);
        let (mut daemon_read, _daemon_write) = tokio::io::split(daemon);
        let (client_read, mut client_write) = tokio::io::split(client);
        drop(client_read);

        let response = OperatorResponse::error(9, "read_only", "the profile is read-only");
        write_frame(&mut client_write, &response)
            .await
            .expect("write the response");

        let mut reader = FrameReader::new(&mut daemon_read);
        let frame = reader
            .read_frame()
            .await
            .expect("read it back")
            .expect("open");
        let parsed: OperatorResponse =
            serde_json::from_slice(frame.as_slice()).expect("parse the response");
        assert_eq!(parsed.id, 9);
    }
}
