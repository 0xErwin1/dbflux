//! A request-rate cap per peer uid on the agent socket (C11, F10).
//!
//! The per-uid connection cap bounds how many connections an agent holds, not how
//! fast it can use them: one connection can still send frames as fast as the
//! socket takes them, and each frame costs the daemon a parse, a policy decision
//! and an audit row. Every frame a peer sends takes one token from its uid's
//! bucket before the MCP server sees it.
//!
//! - The bucket is keyed by uid and kept for the daemon's life, so reconnecting
//!   starts with the bucket the previous connection left, not a full one.
//! - A frame over the rate is not forwarded. When it is a request (it has a
//!   `method` and an `id`) the peer gets a JSON-RPC error and the connection stays
//!   open; a notification or a response has nobody to answer and is dropped.
//! - The error code is `-32600` (`INVALID_REQUEST`), the one the daemon's
//!   governance already uses to refuse a call; `error.data.code` is
//!   `rate_limited`, with the `burst` and `refill_per_second` that apply.
//! - Tokens are whole milli-tokens in `u64` and every step saturates, so no
//!   input can overflow the arithmetic.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::DaemonServer;

/// Frames a uid may send at once before the rate applies.
pub(crate) const DEFAULT_REQUEST_BURST: u32 = 100;

/// Frames per second a uid's bucket refills.
pub(crate) const DEFAULT_REQUEST_REFILL_PER_SECOND: u32 = 50;

/// The audit reason (and error code) of a refused request.
pub(crate) const RATE_LIMITED: &str = "request_rate_limited";

/// The `error.data.code` a refused request carries.
const RATE_LIMITED_CODE: &str = "rate_limited";

/// JSON-RPC `INVALID_REQUEST`, as the governance layer refuses calls.
const JSON_RPC_INVALID_REQUEST: i32 = -32600;

const MILLI: u64 = 1000;

/// Refusal lines waiting for the writer; a flood waits here instead of growing.
pub(crate) const REFUSAL_QUEUE: usize = 64;

#[derive(Debug)]
struct Bucket {
    milli_tokens: u64,
    refilled_at: Instant,
}

/// The token buckets of every uid that has talked to the daemon.
#[derive(Debug)]
pub(crate) struct RequestRates {
    burst: u32,
    refill_per_second: u32,
    buckets: StdMutex<HashMap<u32, Bucket>>,
}

impl RequestRates {
    pub(crate) fn new(burst: u32, refill_per_second: u32) -> Self {
        Self {
            burst,
            refill_per_second,
            buckets: StdMutex::new(HashMap::new()),
        }
    }

    pub(crate) fn burst(&self) -> u32 {
        self.burst
    }

    pub(crate) fn refill_per_second(&self) -> u32 {
        self.refill_per_second
    }

    /// Takes one token for `uid`; `false` means the uid is over its rate.
    pub(crate) fn try_take(&self, uid: u32) -> bool {
        let now = Instant::now();
        let capacity = u64::from(self.burst).saturating_mul(MILLI);
        let mut buckets = match self.buckets.lock() {
            Ok(buckets) => buckets,
            Err(poisoned) => poisoned.into_inner(),
        };
        let bucket = buckets.entry(uid).or_insert(Bucket {
            milli_tokens: capacity,
            refilled_at: now,
        });

        // One millisecond at N tokens per second is N milli-tokens. Time is
        // consumed in whole milliseconds so frequent calls never lose the
        // fraction between them.
        let elapsed = u64::try_from(
            now.saturating_duration_since(bucket.refilled_at)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);
        if elapsed > 0 {
            let added = elapsed.saturating_mul(u64::from(self.refill_per_second));
            bucket.milli_tokens = bucket.milli_tokens.saturating_add(added).min(capacity);
            bucket.refilled_at = bucket
                .refilled_at
                .checked_add(Duration::from_millis(elapsed))
                .unwrap_or(now);
        }

        match bucket.milli_tokens.checked_sub(MILLI) {
            Some(left) => {
                bucket.milli_tokens = left;
                true
            }
            None => false,
        }
    }
}

/// Who a rate-limited connection belongs to, for the audit row of a refusal.
#[derive(Debug, Clone)]
pub(crate) struct PeerScope {
    pub(crate) uid: u32,
    pub(crate) socket_path: PathBuf,
}

/// The JSON-RPC error line for a refused request, or `None` for a frame nobody
/// is waiting on an answer for.
fn refusal_line(frame: &[u8], rates: &RequestRates) -> Option<Vec<u8>> {
    #[derive(serde::Deserialize)]
    struct Probe {
        id: Option<serde_json::Value>,
        method: Option<String>,
    }

    let probe: Probe = serde_json::from_slice(frame).ok()?;
    probe.method?;
    let id = probe.id.filter(|id| !id.is_null())?;
    let mut line = serde_json::to_vec(&serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": JSON_RPC_INVALID_REQUEST,
            "message": "the agent socket's request rate limit was exceeded; retry shortly",
            "data": {
                "code": RATE_LIMITED_CODE,
                "burst": rates.burst(),
                "refill_per_second": rates.refill_per_second(),
            },
        },
    }))
    .ok()?;
    line.push(b'\n');
    Some(line)
}

/// Ends the tasks of a connection when the connection ends, however it ends.
pub(crate) struct AbortOnDrop(pub(crate) Vec<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

/// Reads the peer, charges each frame, and forwards the ones within the rate to
/// the MCP server. A refused request is answered through `refusals`.
pub(crate) async fn forward_inbound<R, W>(
    mut peer: R,
    mut server: W,
    daemon: DaemonServer,
    scope: PeerScope,
    refusals: mpsc::Sender<Vec<u8>>,
) where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = vec![0u8; 16 * 1024];
    loop {
        let read = match peer.read(&mut chunk).await {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) => {
                log::info!("agent connection read ended: {error}");
                break;
            }
        };
        pending.extend_from_slice(chunk.get(..read).unwrap_or(&[]));

        while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
            let frame: Vec<u8> = pending.drain(..=end).collect();
            if !charge_and_forward(&frame, &mut server, &daemon, &scope, &refusals).await {
                return;
            }
        }
    }
    // The bytes left at half-close are a frame too: rmcp parses the last line
    // without a newline, so it is charged like any other.
    if !pending.is_empty()
        && !charge_and_forward(&pending, &mut server, &daemon, &scope, &refusals).await
    {
        return;
    }
    if let Err(error) = server.shutdown().await {
        log::debug!("closing the MCP input failed: {error}");
    }
}

/// Charges one frame against the uid's bucket and forwards it, or refuses it.
/// `false` means the connection is gone and the caller stops.
async fn charge_and_forward<W: AsyncWrite + Unpin>(
    frame: &[u8],
    server: &mut W,
    daemon: &DaemonServer,
    scope: &PeerScope,
    refusals: &mpsc::Sender<Vec<u8>>,
) -> bool {
    let rates = daemon.request_rates();
    if rates.try_take(scope.uid) {
        return server.write_all(frame).await.is_ok();
    }
    daemon.record_rate_refusal(scope).await;
    match refusal_line(frame, rates) {
        Some(line) => refusals.send(line).await.is_ok(),
        None => true,
    }
}

/// Writes the MCP server's output to the peer line by line, with the refusal
/// lines between whole lines, never inside one.
pub(crate) async fn forward_outbound<R, W>(
    mut server: R,
    mut peer: W,
    mut refusals: mpsc::Receiver<Vec<u8>>,
) -> io::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut pending: Vec<u8> = Vec::new();
    let mut chunk = vec![0u8; 16 * 1024];
    let mut refusals_open = true;
    loop {
        tokio::select! {
            read = server.read(&mut chunk) => {
                let read = read?;
                if read == 0 {
                    break;
                }
                pending.extend_from_slice(chunk.get(..read).unwrap_or(&[]));
                if let Some(end) = pending.iter().rposition(|byte| *byte == b'\n') {
                    let lines: Vec<u8> = pending.drain(..=end).collect();
                    peer.write_all(&lines).await?;
                    peer.flush().await?;
                }
            }
            line = refusals.recv(), if refusals_open => match line {
                Some(line) => {
                    peer.write_all(&line).await?;
                    peer.flush().await?;
                }
                None => refusals_open = false,
            },
        }
    }
    if !pending.is_empty() {
        peer.write_all(&pending).await?;
    }
    peer.shutdown().await
}
