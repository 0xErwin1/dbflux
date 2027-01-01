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

use dbflux_ipc::daemon_socket::{
    MAX_FRAME_BYTES, OperatorEventFrame, OperatorResponse, error_code,
};

/// The message a refused frame carries.
pub(super) const FRAME_LIMIT_MESSAGE: &str =
    "an operator frame exceeded the byte cap the daemon allows";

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

    /// Takes the wrapped half and any bytes already buffered after the last
    /// frame served, so a connection that becomes an MCP stream continues with
    /// the exact bytes the peer already sent.
    pub(crate) fn into_parts(self) -> (R, Zeroizing<Vec<u8>>) {
        let unread = Zeroizing::new(self.pending.get(self.cursor..).unwrap_or_default().to_vec());
        (self.inner, unread)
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
            let read = loop {
                match self.inner.read(&mut chunk).await {
                    Ok(read) => break read,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error),
                }
            };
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

    #[cfg(test)]
    pub(crate) fn compact_now_for_test(&mut self) {
        self.compact_for_next_chunk();
    }

    #[cfg(test)]
    pub(crate) fn buffered_capacity(&self) -> usize {
        self.pending.capacity()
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
        let tail = self.pending.get(self.cursor..).unwrap_or_default();
        let mut compacted = Zeroizing::new(Vec::with_capacity(
            tail.len().next_power_of_two().max(READ_CHUNK),
        ));
        compacted.extend_from_slice(tail);
        self.pending.zeroize();
        self.pending = compacted;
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
pub(super) struct ZeroizingBuffer {
    pub(super) bytes: Zeroizing<Vec<u8>>,
}

impl ZeroizingBuffer {
    pub(super) fn new() -> Self {
        Self {
            bytes: Zeroizing::new(Vec::with_capacity(READ_CHUNK)),
        }
    }

    pub(super) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub(super) fn push(&mut self, byte: u8) {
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
///
/// A response larger than [`MAX_FRAME_BYTES`] is never written: the peer's
/// reader refuses such a frame by closing the connection, which would also
/// lose every other request in flight. It is replaced by a
/// `response_too_large` error carrying the same id, so the peer learns what
/// happened and the connection stays usable.
/// Writes one event frame. An event is a summary, so one that does not fit the
/// frame cap is a bug and fails the write instead of being cut.
pub(crate) async fn write_event_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &OperatorEventFrame,
) -> io::Result<()> {
    let mut bytes = ZeroizingBuffer::new();
    serde_json::to_writer(&mut bytes, frame).map_err(io::Error::other)?;
    if bytes.as_slice().len() > MAX_FRAME_BYTES {
        return Err(io::Error::other("an event frame is over the frame cap"));
    }
    bytes.push(b'\n');
    writer.write_all(bytes.as_slice()).await?;
    writer.flush().await
}

pub(crate) async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    response: &OperatorResponse,
) -> io::Result<()> {
    write_noticed_frame(writer, response, None).await
}

/// Writes a response with the `audit_unavailable` notice next to it when the
/// action it reports ran and its audit row could not be written (C11).
pub(crate) async fn write_noticed_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    response: &OperatorResponse,
    audit_unavailable: Option<&str>,
) -> io::Result<()> {
    let mut frame = ZeroizingBuffer::new();
    encode(&mut frame, response, audit_unavailable)?;
    if frame.as_slice().len() > MAX_FRAME_BYTES {
        let oversized = frame.as_slice().len();
        frame = ZeroizingBuffer::new();
        let replacement = OperatorResponse::error(
            response.id,
            error_code::RESPONSE_TOO_LARGE,
            format!(
                "the reply is {oversized} bytes, over the {MAX_FRAME_BYTES}-byte frame cap; \
                 ask for something narrower"
            ),
        );
        // The notice outlives the replacement: the action ran either way.
        encode(&mut frame, &replacement, audit_unavailable)?;
    }
    frame.push(b'\n');
    writer.write_all(frame.as_slice()).await?;
    writer.flush().await
}

fn encode(
    frame: &mut ZeroizingBuffer,
    response: &OperatorResponse,
    audit_unavailable: Option<&str>,
) -> io::Result<()> {
    serde_json::to_writer(
        frame,
        &dbflux_ipc::daemon_socket::WithAuditNotice {
            response,
            audit_unavailable: audit_unavailable.map(str::to_string),
        },
    )
    .map_err(io::Error::other)
}
