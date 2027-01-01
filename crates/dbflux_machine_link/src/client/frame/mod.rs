//! Newline-delimited frames with a byte cap.
//!
//! The server is the other end of an SSH channel and may be compromised (M11):
//! a peer that streams bytes without ever ending a line must get closed, not
//! buffered, so the cap is checked before bytes are appended.

use std::io;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use zeroize::Zeroizing;

/// Why a frame could not be read.
#[derive(Debug)]
pub(super) enum FrameError {
    /// A line grew past the cap without a newline.
    TooLong,
    /// The stream ended in the middle of a frame.
    Truncated,
    Io(io::Error),
}

pub(super) struct FrameReader<R> {
    inner: BufReader<R>,
    cap: usize,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub(super) fn new(reader: R, cap: usize) -> Self {
        Self {
            inner: BufReader::new(reader),
            cap,
        }
    }

    /// The stream from right after the last frame, with what was read ahead.
    pub(super) fn into_inner(self) -> BufReader<R> {
        self.inner
    }

    /// The next frame without its newline, or `None` at a clean end of stream.
    ///
    /// A reply can carry values a copy-profile or unlock flow touched, so the
    /// frame is zeroized once the caller has parsed it. The buffer grows as
    /// bytes arrive, and a growth leaves its old allocation behind: the cap
    /// bounds how much, and the reader's own buffer is not zeroized either.
    pub(super) async fn next_frame(&mut self) -> Result<Option<Zeroizing<Vec<u8>>>, FrameError> {
        let mut frame = Zeroizing::new(Vec::new());
        loop {
            let available = self.inner.fill_buf().await.map_err(FrameError::Io)?;
            if available.is_empty() {
                return if frame.is_empty() {
                    Ok(None)
                } else {
                    Err(FrameError::Truncated)
                };
            }

            let newline = available.iter().position(|byte| *byte == b'\n');
            let take = newline.unwrap_or(available.len());
            if frame.len().saturating_add(take) > self.cap {
                return Err(FrameError::TooLong);
            }
            if let Some(chunk) = available.get(..take) {
                frame.extend_from_slice(chunk);
            }
            let consumed = if newline.is_some() { take + 1 } else { take };
            self.inner.consume(consumed);

            if newline.is_some() {
                return Ok(Some(frame));
            }
        }
    }
}

#[cfg(test)]
mod tests;
