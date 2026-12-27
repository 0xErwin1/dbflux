//! The transport seam: how a driver reaches its database through a hop the
//! daemon owns without any local TCP listener (C6).
//!
//! A desktop tunnel binds `127.0.0.1:0` and hands the driver a port. On a
//! shared host any local uid could use that port to reach the database past
//! policy, confirmation, approvals and audit, so the daemon never does. It
//! hands the driver a [`StreamDialer`] instead: the driver asks it for a
//! connected stream to the real target and runs its protocol, TLS included,
//! over that stream. The stream is a connected socket the process holds, never
//! a name another process can connect to.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::net::UnixStream;

use crate::DbError;

/// A connected duplex stream a [`StreamDialer`] hands to a driver.
///
/// A proxy leaves a connected TCP socket to the proxy; an SSH channel is
/// bridged onto one end of a socket pair. Both are file descriptors the
/// process holds privately.
pub enum ProvidedStream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl ProvidedStream {
    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.set_read_timeout(timeout),
            #[cfg(unix)]
            Self::Unix(stream) => stream.set_read_timeout(timeout),
        }
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.set_write_timeout(timeout),
            #[cfg(unix)]
            Self::Unix(stream) => stream.set_write_timeout(timeout),
        }
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.set_nonblocking(nonblocking),
            #[cfg(unix)]
            Self::Unix(stream) => stream.set_nonblocking(nonblocking),
        }
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.shutdown(how),
            #[cfg(unix)]
            Self::Unix(stream) => stream.shutdown(how),
        }
    }
}

impl fmt::Debug for ProvidedStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never the peer address: for a proxy it would name the hop.
        match self {
            Self::Tcp(_) => formatter.write_str("ProvidedStream::Tcp"),
            #[cfg(unix)]
            Self::Unix(_) => formatter.write_str("ProvidedStream::Unix"),
        }
    }
}

impl Read for ProvidedStream {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.read(buffer),
            #[cfg(unix)]
            Self::Unix(stream) => stream.read(buffer),
        }
    }
}

impl Write for ProvidedStream {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(stream) => stream.write(buffer),
            #[cfg(unix)]
            Self::Unix(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Tcp(stream) => stream.flush(),
            #[cfg(unix)]
            Self::Unix(stream) => stream.flush(),
        }
    }
}

/// What kind of hop a dialer is, which decides what a driver may waive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    /// An SSH tunnel to a pinned bastion. The bastion's own loopback is the
    /// one target C1' lets a driver reach without TLS.
    SshTunnel,
    /// An AWS SSM port-forwarding session. TLS to the real target is always
    /// verified, as behind a proxy.
    SsmTunnel,
    /// An HTTP CONNECT or SOCKS5 proxy: the network hop after it is not
    /// ours, so TLS to the real target is always verified.
    Proxy,
    /// No hop: the daemon dials the target itself. TLS to the real target is
    /// always verified, as behind a proxy.
    Direct,
}

/// What a dialer goes through, for the audit record and the logs. It never
/// carries a credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportRoute {
    pub kind: TransportKind,
    /// The hop, for example `SOCKS5 proxy proxy.internal:1080` or
    /// `SSH bastion ops@bastion.internal:22`.
    pub via: String,
}

/// A source of connected streams to a target, through one hop.
///
/// One dialer serves every stream a connection needs: the session itself and
/// each later cancel request, so a cancel travels the same way the session
/// did.
pub trait StreamDialer: Send + Sync {
    /// Opens a stream to `host:port` through the hop. The host is the real
    /// target, so a driver verifies TLS against its name.
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError>;

    fn route(&self) -> TransportRoute;

    /// Whether a driver handed this dialer must verify TLS whatever its
    /// profile says. Only a daemon in relaxed egress mode answers `false`.
    fn requires_verified_tls(&self) -> bool {
        true
    }

    /// Whether the driver connects with its own sockets to the profile it was
    /// given, instead of over [`Self::dial`]. The dialer is then only what the
    /// connection keeps alive for as long as it lives, such as the local port
    /// the profile points at. Only a daemon in relaxed egress mode answers
    /// `true`.
    fn driver_uses_own_sockets(&self) -> bool {
        false
    }

    /// Why the hop ended on its own and carries no more streams, when it did.
    fn failure(&self) -> Option<String> {
        None
    }

    /// Ends the hop now, even while something still holds the dialer: for a
    /// connect that failed or was given up. A hop that is only its streams has
    /// nothing to end.
    fn close(&self) {}
}

impl fmt::Debug for dyn StreamDialer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StreamDialer")
            .field("route", &self.route())
            .finish()
    }
}

/// Why a profile cannot be given the hop it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressFailure {
    /// A secret the hop needs is in the encrypted store, and the store is
    /// locked. The text is the unlock guidance.
    SecretsLocked(String),
    /// The daemon cannot reach this profile's database without opening a local
    /// port or without being able to verify the hop, so it does not.
    Unverifiable(String),
    /// The hop was tried and failed: the bastion refused its key, a proxy
    /// could not be read from the store.
    Failed(String),
}

impl fmt::Display for EgressFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SecretsLocked(reason) | Self::Unverifiable(reason) | Self::Failed(reason) => {
                formatter.write_str(reason)
            }
        }
    }
}

impl std::error::Error for EgressFailure {}

/// How a profile reaches its database: the profile to connect with and the
/// dialer to connect through, when it has one.
#[derive(Debug)]
pub struct EgressPlan {
    /// The profile with the hop taken out of it: no tunnel, no proxy
    /// reference, so a driver that is handed this profile and the dialer has
    /// nothing left to open on its own.
    pub profile: crate::ConnectionProfile,
    /// `None` when the profile goes direct.
    pub dialer: Option<std::sync::Arc<dyn StreamDialer>>,
}

/// Decides, for a daemon, how each profile reaches its database.
///
/// The daemon implements it with its own resolution (the proxy row, the
/// encrypted store, the pinned bastion key) and every connect path asks it
/// before it connects, so a tunnel or a proxy is never opened by a driver
/// with a listener of its own (C6).
pub trait EgressTransport: Send + Sync {
    /// Plans one connection. This may dial (an SSH session is established
    /// here), so call it where blocking is allowed. `requester` names who
    /// asked, for the audit row of the hop.
    fn plan(
        &self,
        profile: &crate::ConnectionProfile,
        requester: &str,
    ) -> Result<EgressPlan, EgressFailure>;

    /// [`Self::plan`] for a caller that can give up: a hop that takes time to
    /// open stops opening once `cancel` is cancelled.
    fn plan_cancellable(
        &self,
        profile: &crate::ConnectionProfile,
        requester: &str,
        cancel: &crate::CancelToken,
    ) -> Result<EgressPlan, EgressFailure> {
        let _unused = cancel;
        self.plan(profile, requester)
    }
}

/// Where a process stands on hops: whether it opens them itself or hands
/// every driver a stream.
///
/// It lives on the state a process serves its clients from, not on a manager
/// that is rebuilt when profiles reload, so the daemon's transport survives
/// every rebuild.
#[derive(Clone, Default)]
pub enum EgressMode {
    /// A desktop-style process: a driver opens the tunnel or proxy a profile
    /// names itself, as a local listener.
    #[default]
    Local,
    /// A daemon (C6): a listener is never opened. The transport plans every
    /// hop; `None` is a daemon whose transport is not installed yet, which
    /// connects no profile that names a hop.
    Daemon(Option<std::sync::Arc<dyn EgressTransport>>),
}

impl EgressMode {
    /// The transport that plans `profile`'s hop, `None` when the profile is
    /// connected as it is.
    ///
    /// A daemon without a transport refuses a profile that names a hop: the
    /// driver would open the hop itself as a listener, or skip it, so the
    /// refusal is `Unverifiable` (`egress_unverifiable`) and never the
    /// driver's own tunnel.
    pub fn transport_for(
        &self,
        profile: &crate::ConnectionProfile,
    ) -> Result<Option<std::sync::Arc<dyn EgressTransport>>, EgressFailure> {
        match self {
            Self::Local => Ok(None),
            Self::Daemon(Some(transport)) => Ok(Some(std::sync::Arc::clone(transport))),
            Self::Daemon(None)
                if profile.names_a_proxy()
                    || profile.names_an_ssh_tunnel()
                    || profile.names_managed_access() =>
            {
                Err(EgressFailure::Unverifiable(
                    "this daemon has no egress transport, so a profile that goes through a proxy, \
                     an SSH tunnel or an SSM tunnel cannot be connected"
                        .to_string(),
                ))
            }
            Self::Daemon(None) => Ok(None),
        }
    }

    pub fn is_daemon(&self) -> bool {
        matches!(self, Self::Daemon(_))
    }
}

impl fmt::Debug for EgressMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => formatter.write_str("EgressMode::Local"),
            Self::Daemon(Some(_)) => formatter.write_str("EgressMode::Daemon(transport)"),
            Self::Daemon(None) => formatter.write_str("EgressMode::Daemon(none)"),
        }
    }
}

/// The TCP sockets this process holds in the `LISTEN` state, as
/// `(port, socket inode)`.
///
/// This is how the no-listener rule (C6) is checked rather than assumed: a
/// test, or the daemon at startup, takes the set before and after a connect
/// and compares. Other processes listen too, so the kernel's table is narrowed
/// to the socket inodes in this process's own descriptor table. Only Linux
/// exposes that table; elsewhere the set is empty.
pub fn own_listening_tcp_sockets() -> std::collections::BTreeSet<(u16, u64)> {
    #[cfg(target_os = "linux")]
    {
        linux_listening_sockets()
    }
    #[cfg(not(target_os = "linux"))]
    {
        std::collections::BTreeSet::new()
    }
}

#[cfg(target_os = "linux")]
fn linux_listening_sockets() -> std::collections::BTreeSet<(u16, u64)> {
    let own: std::collections::BTreeSet<String> = std::fs::read_dir("/proc/self/fd")
        .into_iter()
        .flatten()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .map(|target| target.to_string_lossy().into_owned())
        .collect();
    let mut sockets = std::collections::BTreeSet::new();
    for table in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let Ok(content) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in content.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            // Column 3 is the state (0A is LISTEN); column 9 is the inode.
            if fields.get(3) != Some(&"0A") {
                continue;
            }
            let (Some(local), Some(inode)) = (fields.get(1), fields.get(9)) else {
                continue;
            };
            if !own.contains(&format!("socket:[{inode}]")) {
                continue;
            }
            let port = local
                .rsplit(':')
                .next()
                .and_then(|port| u16::from_str_radix(port, 16).ok());
            if let (Some(port), Ok(inode)) = (port, inode.parse::<u64>()) {
                sockets.insert((port, inode));
            }
        }
    }
    sockets
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The listener check reads every listening socket of this process, and
    /// `cargo test` runs tests in parallel threads of one process, so a
    /// sibling test's listener would show up as a change. Every test that
    /// binds a socket or reads the listening ones holds this lock for its
    /// whole run.
    #[cfg(target_os = "linux")]
    static SOCKET_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[cfg(target_os = "linux")]
    fn hold_the_socket_lock() -> std::sync::MutexGuard<'static, ()> {
        SOCKET_TESTS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_listener_this_process_binds_is_seen_and_a_dropped_one_is_not() {
        let _sockets = hold_the_socket_lock();
        let before = own_listening_tcp_sockets();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("address").port();

        let during = own_listening_tcp_sockets();
        assert!(
            during.iter().any(|(listening, _)| *listening == port),
            "the bound port {port} must be listed: {during:?}"
        );
        assert!(during.len() > before.len());

        drop(listener);
        assert_eq!(own_listening_tcp_sockets(), before);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_outgoing_connection_is_not_a_listener() {
        let _sockets = hold_the_socket_lock();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let before = own_listening_tcp_sockets();

        let client = TcpStream::connect(listener.local_addr().expect("address")).expect("connect");

        assert_eq!(own_listening_tcp_sockets(), before);
        drop(client);
    }

    #[cfg(unix)]
    #[test]
    fn a_provided_stream_carries_bytes_both_ways() {
        let (left, right) = UnixStream::pair().expect("socket pair");
        let mut left = ProvidedStream::Unix(left);
        let mut right = ProvidedStream::Unix(right);

        left.write_all(b"ping").expect("write");
        let mut received = [0_u8; 4];
        right.read_exact(&mut received).expect("read");
        assert_eq!(&received, b"ping");

        right.write_all(b"pong").expect("write");
        left.read_exact(&mut received).expect("read");
        assert_eq!(&received, b"pong");
    }

    #[cfg(unix)]
    #[test]
    fn debug_output_names_the_kind_and_no_address() {
        let (left, _right) = UnixStream::pair().expect("socket pair");
        assert_eq!(
            format!("{:?}", ProvidedStream::Unix(left)),
            "ProvidedStream::Unix"
        );
    }

    struct PassThrough;

    impl EgressTransport for PassThrough {
        fn plan(
            &self,
            profile: &crate::ConnectionProfile,
            _requester: &str,
        ) -> Result<EgressPlan, EgressFailure> {
            Ok(EgressPlan {
                profile: profile.clone(),
                dialer: None,
            })
        }
    }

    fn profile_with_a_proxy() -> crate::ConnectionProfile {
        let mut profile = crate::ConnectionProfile::new("p", crate::DbConfig::default_postgres());
        profile.proxy_profile_id = Some(uuid::Uuid::new_v4());
        profile
    }

    #[test]
    fn a_local_process_leaves_every_profile_to_its_driver() {
        let mode = EgressMode::Local;
        assert!(
            mode.transport_for(&profile_with_a_proxy())
                .expect("planned")
                .is_none()
        );
        assert!(!mode.is_daemon());
    }

    #[test]
    fn a_daemon_with_a_transport_plans_every_profile_through_it() {
        let mode = EgressMode::Daemon(Some(std::sync::Arc::new(PassThrough)));
        let plain = crate::ConnectionProfile::new("p", crate::DbConfig::default_postgres());
        assert!(mode.transport_for(&plain).expect("planned").is_some());
        assert!(
            mode.transport_for(&profile_with_a_proxy())
                .expect("planned")
                .is_some()
        );
        assert!(mode.is_daemon());
    }

    #[test]
    fn a_daemon_without_a_transport_refuses_a_hop_and_connects_a_direct_profile() {
        let mode = EgressMode::Daemon(None);
        let plain = crate::ConnectionProfile::new("p", crate::DbConfig::default_postgres());
        assert!(mode.transport_for(&plain).expect("planned").is_none());

        let mut tunnelled = plain;
        tunnelled.access_kind = Some(crate::AccessKind::Ssh {
            ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
        });
        for profile in [profile_with_a_proxy(), tunnelled] {
            match mode.transport_for(&profile) {
                Err(EgressFailure::Unverifiable(reason)) => {
                    assert!(reason.contains("no egress transport"), "{reason}");
                }
                other => panic!("expected Unverifiable, got {:?}", other.map(|_| ())),
            }
        }
    }

    struct Fixed;

    impl StreamDialer for Fixed {
        fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
            Err(DbError::NotSupported("test".to_string()))
        }

        fn route(&self) -> TransportRoute {
            TransportRoute {
                kind: TransportKind::Proxy,
                via: "HTTP CONNECT proxy proxy.internal:3128".to_string(),
            }
        }
    }

    #[test]
    fn a_dialer_debug_names_its_route() {
        let dialer: &dyn StreamDialer = &Fixed;
        assert!(format!("{dialer:?}").contains("proxy.internal:3128"));
    }
}
