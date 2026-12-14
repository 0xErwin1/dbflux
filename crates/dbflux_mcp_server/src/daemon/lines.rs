//! Splitting a byte stream into newline-terminated frames without rescanning.
//!
//! The agent socket carries one JSON-RPC frame per line, and a frame may be as
//! large as [`super::frame::MAX_FRAME_BYTES`], arriving in chunks of a few
//! kilobytes. Searching the whole accumulated buffer for a newline after every
//! chunk makes the work quadratic in the frame size, and it happens before the
//! rate check charges anything. [`LineBuffer`] remembers how far it has looked, so
//! every byte is examined once, and it hands frames out by moving a cursor
//! instead of shifting the buffer after each line.

/// Bytes received and not yet handed out as frames.
#[derive(Debug, Default)]
pub(crate) struct LineBuffer {
    bytes: Vec<u8>,
    /// Where the next frame starts: everything before it was handed out.
    start: usize,
    /// Everything before this index is known not to hold a newline, apart from the
    /// frames already handed out.
    scanned: usize,
    /// How many bytes were examined for a newline, so a test can prove the work
    /// is linear.
    #[cfg(test)]
    pub(crate) examined: usize,
}

impl LineBuffer {
    /// Appends a chunk. Frames handed out earlier are dropped here, once per
    /// chunk, so the buffer holds at most the frame being assembled plus the
    /// chunk.
    pub(crate) fn push(&mut self, chunk: &[u8]) {
        if self.start > 0 {
            self.bytes.drain(..self.start);
            self.scanned = self.scanned.saturating_sub(self.start);
            self.start = 0;
        }
        self.bytes.extend_from_slice(chunk);
    }

    /// The next complete frame, newline included, or `None` when the buffered
    /// bytes hold no further newline.
    pub(crate) fn next_line(&mut self) -> Option<&[u8]> {
        let from = self.scanned.max(self.start);
        let window = self.bytes.get(from..)?;
        match window.iter().position(|byte| *byte == b'\n') {
            Some(offset) => {
                #[cfg(test)]
                {
                    self.examined += offset + 1;
                }
                let end = from + offset + 1;
                let line_start = self.start;
                self.start = end;
                self.scanned = end;
                self.bytes.get(line_start..end)
            }
            None => {
                #[cfg(test)]
                {
                    self.examined += window.len();
                }
                self.scanned = self.bytes.len();
                None
            }
        }
    }

    /// The bytes after the last newline: the frame that was never terminated.
    pub(crate) fn unterminated(&self) -> &[u8] {
        self.bytes.get(self.start..).unwrap_or(&[])
    }
}
