#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::own_listening_tcp_sockets as own_listening_sockets;
use dbflux_core::{SshAuthMethod, SshTunnelConfig, StreamDialer, TransportKind};

use super::SshStreamDialer;
use super::bridge::{Bridge, Remote};
use crate::SshCredentials;
use crate::host_key;

// --- the bridge, against a stand-in for the channel --------------------------

#[derive(Default)]
struct RemoteState {
    inbound: VecDeque<u8>,
    sent: Vec<u8>,
    /// How many bytes one write accepts; 0 makes every write `WouldBlock`.
    write_capacity: usize,
    inbound_ended: bool,
    eof_sent: bool,
    closed: bool,
    fail_writes: bool,
}

#[derive(Clone, Default)]
struct FakeRemote(Arc<Mutex<RemoteState>>);

impl FakeRemote {
    fn with_capacity(write_capacity: usize) -> Self {
        let remote = Self::default();
        remote.0.lock().unwrap().write_capacity = write_capacity;
        remote
    }

    fn state(&self) -> std::sync::MutexGuard<'_, RemoteState> {
        self.0.lock().unwrap()
    }
}

impl Read for FakeRemote {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let mut state = self.state();
        if state.inbound.is_empty() {
            return if state.inbound_ended {
                Ok(0)
            } else {
                Err(io::ErrorKind::WouldBlock.into())
            };
        }
        let count = buffer.len().min(state.inbound.len());
        for slot in buffer.iter_mut().take(count) {
            *slot = state.inbound.pop_front().unwrap();
        }
        Ok(count)
    }
}

impl Write for FakeRemote {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let mut state = self.state();
        if state.fail_writes {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if state.write_capacity == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let count = buffer.len().min(state.write_capacity);
        state.sent.extend_from_slice(&buffer[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Remote for FakeRemote {
    fn remote_has_closed_its_side(&self) -> bool {
        self.state().inbound_ended
    }

    fn finish_sending(&mut self) -> io::Result<()> {
        self.state().eof_sent = true;
        Ok(())
    }

    fn close(&mut self) {
        self.state().closed = true;
    }
}

fn bridged(remote: &FakeRemote) -> (Bridge<FakeRemote>, UnixStream) {
    let (ours, theirs) = UnixStream::pair().unwrap();
    theirs
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    (Bridge::new(remote.clone(), ours).unwrap(), theirs)
}

fn pump_until(bridge: &mut Bridge<FakeRemote>, mut done: impl FnMut(&Bridge<FakeRemote>) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done(bridge) {
        assert!(Instant::now() < deadline, "the bridge did not converge");
        bridge.pump();
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn bytes_cross_the_bridge_in_both_directions() {
    let remote = FakeRemote::with_capacity(usize::MAX);
    let (mut bridge, mut peer) = bridged(&remote);

    peer.write_all(b"to the database").unwrap();
    pump_until(&mut bridge, |_| remote.state().sent.len() == 15);
    assert_eq!(remote.state().sent, b"to the database");

    remote.state().inbound.extend(b"from the database");
    bridge.pump();
    bridge.pump();
    let mut received = [0_u8; 17];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"from the database");
}

#[test]
fn a_remote_that_cannot_take_bytes_yet_loses_none_and_gets_them_once_in_order() {
    let remote = FakeRemote::with_capacity(0);
    let (mut bridge, peer) = bridged(&remote);
    let payload: Vec<u8> = (0..200_000_u32).map(|value| (value % 251) as u8).collect();
    let writer = {
        let mut peer = peer.try_clone().unwrap();
        let payload = payload.clone();
        thread::spawn(move || peer.write_all(&payload).unwrap())
    };

    for _ in 0..50 {
        bridge.pump();
    }
    assert!(remote.state().sent.is_empty(), "nothing is accepted yet");

    remote.state().write_capacity = 7;
    pump_until(&mut bridge, |_| remote.state().sent.len() == payload.len());
    writer.join().unwrap();
    assert_eq!(remote.state().sent, payload);
    peer.shutdown(Shutdown::Both).ok();
}

#[test]
fn the_end_of_the_callers_stream_is_passed_on_and_the_end_of_the_remote_is_passed_back() {
    let remote = FakeRemote::with_capacity(usize::MAX);
    let (mut bridge, mut peer) = bridged(&remote);

    peer.write_all(b"bye").unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    pump_until(&mut bridge, |_| remote.state().eof_sent);
    assert_eq!(remote.state().sent, b"bye");
    assert!(!bridge.is_closed(), "the other direction is still open");

    remote.state().inbound.extend(b"last words");
    remote.state().inbound_ended = true;
    pump_until(&mut bridge, |bridge| bridge.is_closed());

    let mut everything = Vec::new();
    peer.read_to_end(&mut everything).unwrap();
    assert_eq!(everything, b"last words");
    assert!(remote.state().closed, "the channel is released");
}

#[test]
fn a_failing_channel_closes_the_bridge_and_the_callers_stream() {
    let remote = FakeRemote::with_capacity(usize::MAX);
    let (mut bridge, mut peer) = bridged(&remote);
    remote.state().fail_writes = true;

    peer.write_all(b"data").unwrap();
    pump_until(&mut bridge, |bridge| bridge.is_closed());

    assert!(remote.state().closed);
    let mut rest = Vec::new();
    peer.read_to_end(&mut rest).unwrap();
    assert!(rest.is_empty());
}

#[test]
fn shutting_a_bridge_down_releases_the_channel_at_once() {
    let remote = FakeRemote::with_capacity(usize::MAX);
    let (mut bridge, _peer) = bridged(&remote);

    bridge.shut_down();

    assert!(bridge.is_closed());
    assert!(remote.state().closed);
}

// --- the dialer, against a real sshd -------------------------------------------

/// A throwaway sshd on a loopback port, run as the current user, with one
/// authorized key and a pinned host key. The tests that use it are ignored
/// because they need `sshd` and `ssh-keygen` on the machine; run them with
/// `cargo nextest run -p dbflux_ssh --run-ignored all`.
struct Sshd {
    child: Child,
    port: u16,
    directory: tempfile::TempDir,
    fingerprint: String,
}

fn locate(program: &str) -> PathBuf {
    let candidates = [
        "/run/current-system/sw/bin",
        "/usr/sbin",
        "/usr/bin",
        "/usr/local/sbin",
        "/usr/local/bin",
        "/sbin",
    ];
    let from_path =
        std::env::var_os("PATH").map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>());
    from_path
        .into_iter()
        .flatten()
        .chain(candidates.iter().map(PathBuf::from))
        .map(|directory| directory.join(program))
        .find(|path| path.is_file())
        .unwrap_or_else(|| panic!("{program} is needed for this test and was not found"))
}

fn run_keygen(path: &Path, comment: &str) {
    let status = Command::new(locate("ssh-keygen"))
        .args(["-q", "-t", "ed25519", "-N", "", "-C", comment, "-f"])
        .arg(path)
        .stdout(Stdio::null())
        .status()
        .expect("run ssh-keygen");
    assert!(status.success(), "ssh-keygen failed");
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Sshd {
    fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        run_keygen(&root.join("host_key"), "host");
        run_keygen(&root.join("user_key"), "user");
        std::fs::copy(root.join("user_key.pub"), root.join("authorized_keys")).unwrap();
        let fingerprint = {
            let output = Command::new(locate("ssh-keygen"))
                .args(["-l", "-E", "sha256", "-f"])
                .arg(root.join("host_key.pub"))
                .output()
                .unwrap();
            String::from_utf8(output.stdout)
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .to_string()
        };
        let port = free_port();
        let config = format!(
            "Port {port}\nListenAddress 127.0.0.1\nHostKey {host}\nAuthorizedKeysFile {authorized}\n\
             PidFile {pid}\nUsePAM no\nStrictModes no\nPasswordAuthentication no\n\
             PubkeyAuthentication yes\nAllowTcpForwarding yes\nLogLevel ERROR\n",
            host = root.join("host_key").display(),
            authorized = root.join("authorized_keys").display(),
            pid = root.join("sshd.pid").display(),
        );
        std::fs::write(root.join("sshd_config"), config).unwrap();
        let child = Command::new(locate("sshd"))
            .args(["-D", "-e", "-f"])
            .arg(root.join("sshd_config"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start sshd");
        let deadline = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(Instant::now() < deadline, "sshd did not start");
            thread::sleep(Duration::from_millis(50));
        }
        Self {
            child,
            port,
            directory,
            fingerprint,
        }
    }

    fn config(&self) -> SshTunnelConfig {
        SshTunnelConfig {
            host: "127.0.0.1".to_string(),
            port: self.port,
            user: std::env::var("USER").unwrap_or_else(|_| "iperez".to_string()),
            auth_method: SshAuthMethod::PrivateKey {
                key_path: Some(self.directory.path().join("user_key")),
            },
            ssh_config_host: None,
        }
    }

    fn known_hosts(&self) -> PathBuf {
        self.directory.path().join("known_hosts")
    }
}

impl Drop for Sshd {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

/// A target that echoes one connection's bytes back.
/// The listener check reads every listening socket of this process, and
/// `cargo test` runs tests in parallel threads of one process, so a sibling
/// test's echo target would show up as a new listener. Every test that binds
/// a socket or checks for one holds this lock for its whole run.
static SOCKET_TESTS: Mutex<()> = Mutex::new(());

fn hold_the_socket_lock() -> std::sync::MutexGuard<'static, ()> {
    SOCKET_TESTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn echo_target() -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        for connection in listener.incoming().take(2) {
            let mut connection = connection.unwrap();
            thread::spawn(move || {
                let mut buffer = [0_u8; 1024];
                while let Ok(count) = connection.read(&mut buffer) {
                    if count == 0 || connection.write_all(&buffer[..count]).is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, handle)
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_channel_to_the_target_carries_bytes_and_opens_no_listening_socket() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();
    let (target_port, _target) = echo_target();
    let before = own_listening_sockets();

    let dialer = SshStreamDialer::connect_with_known_hosts(
        &sshd.config(),
        None,
        Some(&sshd.fingerprint),
        &sshd.known_hosts(),
    )
    .unwrap();
    let mut stream = dialer.dial("127.0.0.1", target_port).unwrap();
    stream.write_all(b"through the bastion").unwrap();
    let mut echoed = [0_u8; 19];
    stream.read_exact(&mut echoed).unwrap();

    assert_eq!(&echoed, b"through the bastion");
    assert!(
        !before.is_empty(),
        "the echo target listens in this process, so the check can see sockets"
    );
    assert_eq!(
        own_listening_sockets(),
        before,
        "the daemon path must not bind a listening socket"
    );
    assert_eq!(dialer.route().kind, TransportKind::SshTunnel);
    assert!(
        dialer
            .route()
            .via
            .contains(&format!("127.0.0.1:{}", sshd.port))
    );
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_second_dial_through_the_same_session_works_while_the_first_is_open() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();
    let (target_port, _target) = echo_target();
    let dialer = SshStreamDialer::connect_with_known_hosts(
        &sshd.config(),
        None,
        Some(&sshd.fingerprint),
        &sshd.known_hosts(),
    )
    .unwrap();

    let mut first = dialer.dial("127.0.0.1", target_port).unwrap();
    let mut second = dialer.dial("127.0.0.1", target_port).unwrap();
    first.write_all(b"one").unwrap();
    second.write_all(b"two").unwrap();

    let mut answer = [0_u8; 3];
    second.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"two");
    first.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"one");
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_bastion_whose_key_is_not_the_pin_is_refused() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();

    let error = SshStreamDialer::connect_with_known_hosts(
        &sshd.config(),
        None,
        Some("SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        &sshd.known_hosts(),
    )
    .unwrap_err();

    assert!(error.to_string().contains("does not match"), "{error}");
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_bastion_with_no_pin_and_no_recorded_key_is_refused() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();

    let error =
        SshStreamDialer::connect_with_known_hosts(&sshd.config(), None, None, &sshd.known_hosts())
            .unwrap_err();

    assert!(
        error.to_string().contains("never trusted on first use"),
        "{error}"
    );
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_target_the_bastion_cannot_reach_fails_the_dial_and_the_session_survives() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();
    let (target_port, _target) = echo_target();
    let dead_port = free_port();
    let dialer = SshStreamDialer::connect_with_known_hosts(
        &sshd.config(),
        None,
        Some(&sshd.fingerprint),
        &sshd.known_hosts(),
    )
    .unwrap();

    assert!(dialer.dial("127.0.0.1", dead_port).is_err());

    let mut stream = dialer.dial("127.0.0.1", target_port).unwrap();
    stream.write_all(b"ok").unwrap();
    let mut answer = [0_u8; 2];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"ok");
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn the_listener_check_sees_the_desktop_tunnel_bind_a_port() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();
    let (target_port, _target) = echo_target();
    let known_hosts = sshd.known_hosts();
    let session = crate::flatten_establish_error(crate::establish_session_verified(
        &sshd.config(),
        crate::SshCredentials::default(),
        |session, host, port| {
            let (key, _) = session.host_key().unwrap();
            host_key::verify_host_key_at_typed(
                &known_hosts,
                host,
                port,
                key,
                Some(&sshd.fingerprint),
            )
        },
    ))
    .unwrap();
    let before = own_listening_sockets();

    let tunnel = crate::SshTunnel::start(session, "127.0.0.1".to_string(), target_port).unwrap();

    let after = own_listening_sockets();
    assert!(
        after
            .iter()
            .any(|(port, _)| *port == tunnel.local_port() && !before.contains(&(*port, 0))),
        "the desktop tunnel listens on 127.0.0.1:{}, and the detector must see it",
        tunnel.local_port()
    );
}

impl Sshd {
    /// The tunnel with no key file at all: whatever authenticates it came
    /// from memory.
    fn config_without_a_key_file(&self) -> SshTunnelConfig {
        SshTunnelConfig {
            auth_method: SshAuthMethod::PrivateKey { key_path: None },
            ..self.config()
        }
    }

    fn user_key_content(&self) -> String {
        std::fs::read_to_string(self.directory.path().join("user_key")).unwrap()
    }
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_private_key_held_as_content_opens_a_channel_with_no_key_file() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();
    let (target_port, _target) = echo_target();
    let content = sshd.user_key_content();

    let dialer = SshStreamDialer::connect_with_known_hosts_and_credentials(
        &sshd.config_without_a_key_file(),
        SshCredentials {
            secret: None,
            private_key: Some(&content),
        },
        Some(&sshd.fingerprint),
        &sshd.known_hosts(),
    )
    .unwrap();

    let mut stream = dialer.dial("127.0.0.1", target_port).unwrap();
    stream.write_all(b"ok").unwrap();
    let mut answer = [0_u8; 2];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"ok");
}

#[test]
#[ignore = "needs sshd and ssh-keygen on the machine"]
fn a_key_the_server_does_not_know_is_refused_and_the_error_never_carries_it() {
    let _socket_lock = hold_the_socket_lock();
    let sshd = Sshd::start();
    let stranger = sshd.directory.path().join("stranger");
    run_keygen(&stranger, "stranger");
    let content = std::fs::read_to_string(&stranger).unwrap();

    let error = SshStreamDialer::connect_with_known_hosts_and_credentials(
        &sshd.config_without_a_key_file(),
        SshCredentials {
            secret: None,
            private_key: Some(&content),
        },
        Some(&sshd.fingerprint),
        &sshd.known_hosts(),
    )
    .unwrap_err();

    let message = error.to_string();
    assert!(
        message.contains("SSH key authentication failed"),
        "{message}"
    );
    let body = content
        .lines()
        .find(|line| !line.starts_with("-----") && !line.is_empty())
        .unwrap();
    assert!(!message.contains(body), "the key leaked into the error");
}

#[test]
fn credentials_never_print_their_values() {
    let credentials = SshCredentials {
        secret: Some("hunter2"),
        private_key: Some("KEYBODY"),
    };
    let printed = format!("{credentials:?}");
    assert!(
        !printed.contains("hunter2") && !printed.contains("KEYBODY"),
        "{printed}"
    );
}
