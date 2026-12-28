//! The time limit on connecting through the redis crate.
//!
//! The crate sends its setup commands before it hands the connection back and
//! exposes no socket, so no read timeout can be set in time: a server that
//! goes silent would block the connect for ever. The connect runs on its own
//! thread instead and the caller stops waiting at the limit. The established
//! connection carries no deadline.
//!
//! Within that limit each address is dialled with a shorter one, so that a
//! dead address or Sentinel leaves time for the next.

#[cfg(test)]
mod tests;

use std::net::{TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use dbflux_core::DbError;
use redis::{ConnectionAddr, IntoConnectionInfo};

pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long one address may take to accept the TCP connection.
pub(super) const DIAL_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a Sentinel reachability probe waits for each address.
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);

/// How much longer the other probes get once one Sentinel has been reached.
const PROBE_GRACE: Duration = Duration::from_secs(1);

/// [`connect_within`] while the caller keeps `kept`, the SSH tunnel: the
/// attempt cannot own it, so giving up drops it, which closes the loopback
/// socket the abandoned thread is blocked on.
pub(super) fn connect_keeping<K, T: Send + 'static>(
    limit: Duration,
    kept: K,
    connect: impl FnOnce() -> Result<T, DbError> + Send + 'static,
) -> Result<(T, K), DbError> {
    let value = connect_within(limit, connect)?;
    Ok((value, kept))
}

/// Puts the Sentinels that accept a TCP connection before those that do not,
/// each group in its listed order. The redis crate asks them in order with no
/// time limit, so a dead one listed first would keep it from the others. The
/// order matters otherwise: it stops at the first valid reply, even one from a
/// Sentinel that does not know the master.
pub(super) fn reachable_sentinels_first(nodes: Vec<String>) -> Vec<String> {
    if nodes.len() < 2 {
        return nodes;
    }

    let (sender, receiver) = mpsc::channel();
    for (index, node) in nodes.iter().cloned().enumerate() {
        let sender = sender.clone();
        std::thread::spawn(move || {
            if sender.send((index, accepts_tcp(&node))).is_err() {
                log::debug!("[CONNECT] Redis Sentinel {index} probe ended too late");
            }
        });
    }
    drop(sender);

    let mut reachable = vec![false; nodes.len()];
    let mut grace_end: Option<Instant> = None;
    loop {
        let answer = match grace_end {
            None => receiver.recv().ok(),
            Some(end) => receiver
                .recv_timeout(end.saturating_duration_since(Instant::now()))
                .ok(),
        };
        let Some((index, accepted)) = answer else {
            break;
        };
        if accepted && let Some(slot) = reachable.get_mut(index) {
            *slot = true;
            grace_end.get_or_insert_with(|| Instant::now() + PROBE_GRACE);
        }
    }

    let (mut ordered, unreachable): (Vec<_>, Vec<_>) = nodes
        .into_iter()
        .zip(reachable)
        .partition(|(_, reachable)| *reachable);
    ordered.extend(unreachable);
    ordered.into_iter().map(|(node, _)| node).collect()
}

/// Whether any address of `node` accepts a TCP connection; nothing is sent.
fn accepts_tcp(node: &str) -> bool {
    let Ok(info) = node.into_connection_info() else {
        return false;
    };
    let (host, port) = match info.addr {
        ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. } => (host, port),
        _ => return true,
    };
    (host.as_str(), port)
        .to_socket_addrs()
        .is_ok_and(|mut addresses| {
            addresses.any(|address| TcpStream::connect_timeout(&address, PROBE_TIMEOUT).is_ok())
        })
}

/// Runs `connect` and gives up on it after `limit`. An abandoned attempt stays
/// blocked until its socket fails; a session it opens later is dropped.
pub(super) fn connect_within<T: Send + 'static>(
    limit: Duration,
    connect: impl FnOnce() -> Result<T, DbError> + Send + 'static,
) -> Result<T, DbError> {
    let (sender, receiver) = mpsc::channel();
    std::thread::Builder::new()
        .name("redis-connect".to_string())
        .spawn(move || {
            if sender.send(connect()).is_err() {
                log::debug!("[CONNECT] Redis attempt ended after its time limit");
            }
        })
        .map_err(|error| {
            DbError::connection_failed(format!("Redis connect could not start: {error}"))
        })?;

    receiver.recv_timeout(limit).unwrap_or_else(|error| {
        Err(DbError::connection_failed(match error {
            RecvTimeoutError::Timeout => format!(
                "Redis did not answer within {} seconds while connecting",
                limit.as_secs()
            ),
            RecvTimeoutError::Disconnected => "Redis connect stopped unexpectedly".to_string(),
        }))
    })
}
