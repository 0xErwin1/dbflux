//! Newline-delimited frames with a byte cap.
//!
//! The server is the other end of an SSH channel and may be compromised (M11):
//! a peer that streams bytes without ever ending a line must get closed, not
//! buffered, so the cap is checked before bytes are appended.

use std::io;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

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

    /// The next frame without its newline, or `None` at a clean end of stream.
    pub(super) async fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameError> {
        let mut frame: Vec<u8> = Vec::new();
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
mod tests {
    use super::*;

    async fn frames(input: &[u8], cap: usize) -> Vec<Result<Option<Vec<u8>>, String>> {
        let mut reader = FrameReader::new(input, cap);
        let mut results = Vec::new();
        loop {
            let result = reader.next_frame().await;
            let stop = !matches!(result, Ok(Some(_)));
            results.push(result.map_err(|error| format!("{error:?}")));
            if stop {
                return results;
            }
        }
    }

    #[tokio::test]
    async fn frames_split_on_newlines_and_end_cleanly() {
        let results = frames(b"one\ntwo\n", 64).await;

        assert_eq!(
            results,
            vec![
                Ok(Some(b"one".to_vec())),
                Ok(Some(b"two".to_vec())),
                Ok(None)
            ]
        );
    }

    #[tokio::test]
    async fn a_frame_without_its_newline_at_the_end_is_truncated() {
        let results = frames(b"one\npartial", 64).await;

        assert_eq!(results.first(), Some(&Ok(Some(b"one".to_vec()))));
        assert_eq!(results.get(1), Some(&Err("Truncated".to_string())));
    }

    #[tokio::test]
    async fn a_frame_over_the_cap_is_refused_before_it_is_buffered() {
        let results = frames(&[b'a'; 100], 10).await;

        assert_eq!(results, vec![Err("TooLong".to_string())]);
    }

    #[tokio::test]
    async fn a_frame_exactly_at_the_cap_is_accepted() {
        let mut input = vec![b'a'; 10];
        input.push(b'\n');

        let results = frames(&input, 10).await;

        assert_eq!(results.first(), Some(&Ok(Some(vec![b'a'; 10]))));
    }
}
