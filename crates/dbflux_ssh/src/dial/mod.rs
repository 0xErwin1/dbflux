//! Direct-tcpip channels handed out as in-process streams (C1', C6).
//!
//! The desktop's [`SshTunnel`](crate::SshTunnel) binds `127.0.0.1:0` and
//! forwards whatever connects to it. On a shared host that port is a way for
//! any local uid to reach the database past policy, confirmation, approvals
//! and audit, so the daemon never opens one. [`SshStreamDialer`] opens a
//! `direct-tcpip` channel to the target through a pinned SSH session instead
//! and gives the caller one end of a socket pair that is bridged onto the
//! channel. The other end of the pair and the session stay inside the process:
//! no name exists that another process could connect to.
//!
//! One thread per session owns the libssh2 session and every channel on it,
//! because libssh2 sessions are not meant to be driven from several threads.
//! It is not bound to a port; it ends when the dialer and its streams are
//! gone.

mod bridge;
#[cfg(test)]
pub(crate) mod tests;

use std::io;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use dbflux_core::{
    DbError, ProvidedStream, SshTunnelConfig, StreamDialer, TransportKind, TransportRoute,
};
use dbflux_tunnel_core::adaptive_sleep;
use ssh2::Session;

use crate::{
    SshCredentials, establish_session_for_plan_with_expected_key,
    establish_session_verified_with_plan, flatten_establish_error, host_key,
};
use bridge::Bridge;

/// How long opening one channel may take, a little more than the session's own
/// 30 s timeout so the session thread reports its own failure first.
const OPEN_TIMEOUT: Duration = Duration::from_secs(35);

/// How long dropping the dialer waits for the session thread before it lets
/// the thread finish on its own.
const STOP_GRACE: Duration = Duration::from_secs(2);

struct OpenRequest {
    host: String,
    port: u16,
    reply: SyncSender<Result<UnixStream, DbError>>,
}

/// Opens `direct-tcpip` channels through one authenticated, pinned SSH
/// session.
///
/// The dialer is the connection's: keep it as long as the connection lives, a
/// cancel opens a new channel through the same session.
pub struct SshStreamDialer {
    requests: Mutex<Sender<OpenRequest>>,
    shutdown: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Closed by the session thread when it returns, so a drop can wait for it
    /// without blocking forever.
    stopped: Mutex<Receiver<()>>,
    route: TransportRoute,
}

impl std::fmt::Debug for SshStreamDialer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SshStreamDialer")
            .field("route", &self.route)
            .finish()
    }
}

impl SshStreamDialer {
    /// Dials the bastion, checks its host key and authenticates.
    ///
    /// With `pinned_fingerprint` the bastion must present exactly that key. A
    /// profile that carries no pin falls back to the recorded keys only, and
    /// an unknown host refuses: nothing is ever trusted on first use (C1).
    pub fn connect(
        config: &SshTunnelConfig,
        secret: Option<&str>,
        pinned_fingerprint: Option<&str>,
    ) -> Result<Self, DbError> {
        Self::connect_with_credentials(
            config,
            SshCredentials {
                secret,
                private_key: None,
            },
            pinned_fingerprint,
        )
    }

    /// Like [`connect`](Self::connect), authenticating with `credentials`: a
    /// private key held as content is offered from memory.
    pub fn connect_with_credentials(
        config: &SshTunnelConfig,
        credentials: SshCredentials<'_>,
        pinned_fingerprint: Option<&str>,
    ) -> Result<Self, DbError> {
        let plan = super::resolve_dial_plan(config)?;
        let session = flatten_establish_error(establish_session_for_plan_with_expected_key(
            &plan,
            credentials,
            pinned_fingerprint,
        ))?;
        Self::from_session(session, &plan.target)
    }

    /// Like [`connect`](Self::connect) with the recorded keys in an explicit
    /// file, so a caller (a test) never touches the user's own store.
    pub fn connect_with_known_hosts(
        config: &SshTunnelConfig,
        secret: Option<&str>,
        pinned_fingerprint: Option<&str>,
        known_hosts: &Path,
    ) -> Result<Self, DbError> {
        Self::connect_with_known_hosts_and_credentials(
            config,
            SshCredentials {
                secret,
                private_key: None,
            },
            pinned_fingerprint,
            known_hosts,
        )
    }

    /// [`connect_with_known_hosts`](Self::connect_with_known_hosts) with
    /// `credentials`.
    pub fn connect_with_known_hosts_and_credentials(
        config: &SshTunnelConfig,
        credentials: SshCredentials<'_>,
        pinned_fingerprint: Option<&str>,
        known_hosts: &Path,
    ) -> Result<Self, DbError> {
        let plan = super::resolve_dial_plan(config)?;
        let session = flatten_establish_error(establish_session_verified_with_plan(
            &plan,
            credentials,
            |session, host, port| {
                let (key, _) = session.host_key().ok_or_else(|| {
                    DbError::connection_failed("SSH server did not present a host key".to_string())
                })?;
                host_key::verify_host_key_at_typed(known_hosts, host, port, key, None)
            },
            |session, host, port| {
                let (key, _) = session.host_key().ok_or_else(|| {
                    DbError::connection_failed("SSH server did not present a host key".to_string())
                })?;
                host_key::verify_host_key_at_typed(known_hosts, host, port, key, pinned_fingerprint)
            },
        ))?;
        Self::from_session(session, &plan.target)
    }

    fn from_session(session: Session, resolved: &SshTunnelConfig) -> Result<Self, DbError> {
        let route = TransportRoute {
            kind: TransportKind::SshTunnel,
            via: format!(
                "SSH bastion {}@{}:{}",
                resolved.user, resolved.host, resolved.port
            ),
        };
        let (requests, receiver) = mpsc::channel::<OpenRequest>();
        let shutdown = Arc::new(AtomicBool::new(false));
        let (stopped_sender, stopped) = mpsc::channel::<()>();
        let thread = thread::Builder::new()
            .name("dbflux-ssh-channels".to_string())
            .spawn({
                let shutdown = Arc::clone(&shutdown);
                move || {
                    let _stopped = stopped_sender;
                    run_session(session, receiver, shutdown);
                }
            })
            .map_err(|error| {
                DbError::connection_failed(format!("cannot start the SSH channel thread: {error}"))
            })?;
        Ok(Self {
            requests: Mutex::new(requests),
            shutdown,
            thread: Mutex::new(Some(thread)),
            stopped: Mutex::new(stopped),
            route,
        })
    }
}

impl StreamDialer for SshStreamDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        let (reply, answer) = mpsc::sync_channel(1);
        {
            let requests = self
                .requests
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            requests
                .send(OpenRequest {
                    host: host.to_string(),
                    port,
                    reply,
                })
                .map_err(|_| DbError::connection_failed("the SSH session is closed".to_string()))?;
        }
        match answer.recv_timeout(OPEN_TIMEOUT) {
            Ok(stream) => stream.map(ProvidedStream::Unix),
            Err(RecvTimeoutError::Timeout) => Err(DbError::connection_failed(format!(
                "the SSH bastion did not open a channel to {host}:{port} in time"
            ))),
            Err(RecvTimeoutError::Disconnected) => Err(DbError::connection_failed(
                "the SSH session is closed".to_string(),
            )),
        }
    }

    fn route(&self) -> TransportRoute {
        self.route.clone()
    }
}

impl Drop for SshStreamDialer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let handle = self
            .thread
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let Some(handle) = handle else {
            return;
        };
        let stopped = self
            .stopped
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match stopped.recv_timeout(STOP_GRACE) {
            Err(RecvTimeoutError::Timeout) => {
                log::warn!("[SSH] the channel thread did not stop within the grace period");
            }
            Ok(()) | Err(RecvTimeoutError::Disconnected) => {
                if handle.join().is_err() {
                    log::warn!("[SSH] the channel thread panicked");
                }
            }
        }
    }
}

/// Opens one channel and returns the caller's end of its socket pair.
fn open_bridge(
    session: &Session,
    request: &OpenRequest,
) -> Result<(Bridge<ssh2::Channel>, UnixStream), DbError> {
    // Opening a channel is a request/answer exchange, so the session turns
    // blocking for it and goes back to non-blocking for the pumping.
    session.set_blocking(true);
    let channel = session.channel_direct_tcpip(&request.host, request.port, None);
    session.set_blocking(false);
    let channel = channel.map_err(|error| {
        DbError::connection_failed(format!(
            "the SSH bastion cannot reach {}:{}: {error}",
            request.host, request.port
        ))
    })?;
    let (ours, theirs) = UnixStream::pair().map_err(socket_pair_failure)?;
    let bridge = Bridge::new(channel, ours).map_err(socket_pair_failure)?;
    Ok((bridge, theirs))
}

fn socket_pair_failure(error: io::Error) -> DbError {
    DbError::connection_failed(format!("cannot create the in-process stream: {error}"))
}

fn run_session(session: Session, requests: Receiver<OpenRequest>, shutdown: Arc<AtomicBool>) {
    session.set_blocking(false);
    let mut bridges: Vec<Bridge<ssh2::Channel>> = Vec::new();

    while !shutdown.load(Ordering::SeqCst) {
        let mut activity = false;

        loop {
            match requests.try_recv() {
                Ok(request) => {
                    activity = true;
                    let outcome = open_bridge(&session, &request).map(|(bridge, theirs)| {
                        bridges.push(bridge);
                        theirs
                    });
                    // A caller that gave up is gone; its end of the pair is
                    // dropped here and the bridge closes on its own.
                    if request.reply.send(outcome).is_err() {
                        log::debug!("[SSH] a dial was abandoned before its channel was ready");
                    }
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    shutdown.store(true, Ordering::SeqCst);
                    break;
                }
            }
        }

        for bridge in &mut bridges {
            activity |= bridge.pump();
        }
        bridges.retain(|bridge| !bridge.is_closed());

        adaptive_sleep(activity, !bridges.is_empty());
    }

    for bridge in &mut bridges {
        bridge.shut_down();
    }
    log::info!("[SSH] channel thread shutting down");
}
