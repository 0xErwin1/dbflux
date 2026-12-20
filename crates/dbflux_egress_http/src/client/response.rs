use std::io::{self, Read};

use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use http::{HeaderMap, StatusCode};
use tokio::sync::mpsc::Receiver;
use url::Url;

use super::{Error, ErrorKind};

/// Chunks of a body as the connection delivers them. A chunk that fails ends
/// the body.
pub(crate) type BodyChunks = Receiver<Result<Bytes, Error>>;

/// The body as a blocking reader. Dropping it before the end closes the
/// connection instead of returning it to the pool, so the server sees the
/// client leave (ClickHouse stops a read-only query this way).
struct RawBody {
    chunks: BodyChunks,
    current: Bytes,
}

impl Read for RawBody {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            if !self.current.is_empty() {
                let count = self.current.len().min(buffer.len());
                let taken = self.current.split_to(count);
                buffer
                    .get_mut(..count)
                    .ok_or_else(|| io::Error::other("body buffer"))?
                    .copy_from_slice(&taken);
                return Ok(count);
            }
            if buffer.is_empty() {
                return Ok(0);
            }
            match self.chunks.blocking_recv() {
                Some(Ok(chunk)) => self.current = chunk,
                Some(Err(error)) => return Err(error.into()),
                None => return Ok(0),
            }
        }
    }
}

enum Reader {
    Plain(RawBody),
    /// The decoder reads the gzip header when it is built, which blocks, so
    /// it is built on the first read in the reader's thread.
    GzipPending(Option<RawBody>),
    Gzip(Box<MultiGzDecoder<RawBody>>),
}

/// A response: the status and headers are read, the body is read on demand
/// through [`Read`], [`bytes`](Self::bytes) or [`text`](Self::text).
pub struct Response {
    status: StatusCode,
    headers: HeaderMap,
    url: Url,
    reader: Reader,
}

impl Response {
    pub(crate) fn new(
        status: StatusCode,
        mut headers: HeaderMap,
        url: Url,
        chunks: BodyChunks,
        decode_gzip: bool,
    ) -> Self {
        let gzip = decode_gzip
            && headers
                .get(http::header::CONTENT_ENCODING)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("gzip"));
        let body = RawBody {
            chunks,
            current: Bytes::new(),
        };
        let reader = if gzip {
            // The decoded body has another length and no encoding.
            headers.remove(http::header::CONTENT_ENCODING);
            headers.remove(http::header::CONTENT_LENGTH);
            Reader::GzipPending(Some(body))
        } else {
            Reader::Plain(body)
        };
        Self {
            status,
            headers,
            url,
            reader,
        }
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The URL that was requested, without its query.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// The `Content-Length` the server declared, when the body is not
    /// decoded.
    pub fn content_length(&self) -> Option<u64> {
        self.headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
    }

    /// Reads the rest of the body.
    pub fn bytes(mut self) -> Result<Vec<u8>, Error> {
        let mut body = Vec::new();
        self.read_to_end(&mut body).map_err(|error| {
            Error::with_source(ErrorKind::Body, "failed to read the response body", error)
        })?;
        Ok(body)
    }

    /// Reads the rest of the body as UTF-8; invalid bytes become `U+FFFD`.
    pub fn text(self) -> Result<String, Error> {
        self.bytes()
            .map(|body| String::from_utf8_lossy(&body).into_owned())
    }
}

impl Read for Response {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if let Reader::GzipPending(pending) = &mut self.reader
            && let Some(body) = pending.take()
        {
            self.reader = Reader::Gzip(Box::new(MultiGzDecoder::new(body)));
        }
        match &mut self.reader {
            Reader::Plain(body) => body.read(buffer),
            Reader::Gzip(body) => body.read(buffer),
            Reader::GzipPending(_) => Ok(0),
        }
    }
}

impl std::fmt::Debug for Response {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Response")
            .field("status", &self.status)
            .finish()
    }
}
