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
/// session of ordinary requests never trips it. Served frames advance a
/// cursor into the unread bytes — the suffix is not copied per frame — and
/// the buffer is compacted only when the tail cannot take another chunk.
pub(crate) struct FrameReader<R: AsyncRead + Unpin> {
    inner: R,
    cap: usize,
    /// Bytes of the frames being assembled, zeroized. Everything before
    /// `cursor` is consumed; everything from `cursor` is unread.
    pending: Zeroizing<Vec<u8>>,
    /// Where the unread bytes start.
    cursor: usize,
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
            cursor: 0,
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
                let frame_len = position - self.cursor;
                if frame_len > self.cap {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        FRAME_LIMIT_MESSAGE,
                    ));
                }
                let frame = Zeroizing::new(
                    self.pending
                        .get(self.cursor..position)
                        .unwrap_or_default()
                        .to_vec(),
                );
                // The served frame's bytes stay in the buffer until the next
                // compaction; they can carry secrets, so clear them (C11).
                if let Some(consumed) = self.pending.get_mut(self.cursor..=position) {
                    consumed.zeroize();
                }
                self.cursor = position + 1;
                self.scanned = self.cursor;
                if self.cursor == self.pending.len() {
                    // Everything is served: the buffer starts over empty
                    // instead of drifting forward.
                    self.pending.clear();
                    self.cursor = 0;
                    self.scanned = 0;
                }
                return Ok(Some(frame));
            }
            self.scanned = self.pending.len();

            let unread = self.pending.len() - self.cursor;
            if unread > self.cap {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    FRAME_LIMIT_MESSAGE,
                ));
            }

            self.compact_for_next_chunk();

            let mut chunk = [0u8; READ_CHUNK];
            let read = self.inner.read(&mut chunk).await?;
            if read == 0 {
                return if unread == 0 {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the operator connection ended mid-frame",
                    ))
                };
            }
            append_zeroized(&mut self.pending, chunk.get(..read).unwrap_or(&[]));
            // The scratch held frame bytes, which can carry secrets; clear it
            // before the next read reuses it (C11).
            chunk.zeroize();
        }
    }

    /// Drops the consumed prefix once the tail cannot take another chunk, so
    /// the unread suffix is copied rarely instead of per served frame. The
    /// prefix was already zeroized when its frame was served.
    fn compact_for_next_chunk(&mut self) {
        if self.cursor == 0 {
            return;
        }
        let needs_room = self.pending.len() + READ_CHUNK > self.pending.capacity();
        if !needs_room {
            return;
        }
        self.pending.drain(..self.cursor);
        self.scanned = self.scanned.saturating_sub(self.cursor);
        self.cursor = 0;
    }
}

/// Appends `chunk` into `pending` without letting the vector's own growth
/// release an unwiped allocation: growth allocates the new buffer first,
/// copies, and wipes the old one before it is released (C11).
fn append_zeroized(pending: &mut Zeroizing<Vec<u8>>, chunk: &[u8]) {
    if pending.len() + chunk.len() <= pending.capacity() {
        pending.extend_from_slice(chunk);
        return;
    }
    let mut grown = Zeroizing::new(Vec::with_capacity(
        (pending.len() + chunk.len())
            .next_power_of_two()
            .max(READ_CHUNK),
    ));
    grown.extend_from_slice(pending);
    pending.zeroize();
    *pending = grown;
    pending.extend_from_slice(chunk);
}

/// A growable zeroizing sink for serializing a response: serde writes into
/// it, and every growth wipes the buffer it releases, so no partial response
/// — which can carry query results — survives as a freed allocation (C11).
struct ZeroizingBuffer {
    bytes: Zeroizing<Vec<u8>>,
}

impl ZeroizingBuffer {
    fn new() -> Self {
        Self {
            bytes: Zeroizing::new(Vec::with_capacity(READ_CHUNK)),
        }
    }

    fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    fn push(&mut self, byte: u8) {
        append_zeroized(&mut self.bytes, &[byte]);
    }
}

impl io::Write for ZeroizingBuffer {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        append_zeroized(&mut self.bytes, chunk);
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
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
/// The bytes are serialized into zeroizing memory through a writer whose
/// growth never releases an unwiped allocation: a response carries query
/// results, and every intermediate buffer is cleared, not just the final one.
pub(crate) async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    response: &OperatorResponse,
) -> io::Result<()> {
    let mut frame = ZeroizingBuffer::new();
    serde_json::to_writer(&mut frame, response).map_err(io::Error::other)?;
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

    #[test]
    fn a_zeroizing_buffer_keeps_its_bytes_across_growth() {
        use std::io::Write as _;

        let mut buffer = ZeroizingBuffer::new();
        let first_capacity = buffer.bytes.capacity();

        // Enough bytes in small writes to force several growths.
        let payload: Vec<u8> = (0..100_000u32).map(|byte| (byte % 251) as u8).collect();
        for chunk in payload.chunks(97) {
            buffer.write_all(chunk).expect("a small write never fails");
        }
        buffer.push(b'\n');

        assert!(
            buffer.bytes.capacity() > first_capacity,
            "the writes grew the buffer"
        );
        let mut expected = payload.clone();
        expected.push(b'\n');
        assert_eq!(buffer.as_slice(), expected.as_slice());
    }
}
