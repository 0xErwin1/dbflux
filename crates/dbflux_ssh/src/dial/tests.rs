#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::own_listening_tcp_sockets as own_listening_sockets;
use dbflux_core::{SshAuthMethod, SshTunnelConfig, StreamDialer};

use super::SshStreamDialer;
use super::bridge::{Bridge, Remote};
use crate::SshCredentials;
use crate::host_key;

#[path = "../../tests/support/sshd.rs"]
pub(crate) mod sshd;
use sshd::{Sshd, echo_target, free_port, run_keygen};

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

impl crate::JumpRemote for FakeRemote {
    fn remote_eof(&self) -> bool {
        self.state().inbound_ended
    }

    fn send_remote_eof(&mut self) -> io::Result<()> {
        self.state().eof_sent = true;
        Ok(())
    }

    fn close_remote(&mut self) -> io::Result<()> {
        self.state().closed = true;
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
fn proxy_jump_bridge_retries_backpressured_write_and_propagates_both_half_closes() {
    let remote = FakeRemote::with_capacity(0);
    let (bridge_socket, mut peer) = UnixStream::pair().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
    bridge_socket.set_nonblocking(true).unwrap();
    let mut bridge = crate::JumpBridge::new(
        remote.clone(),
        bridge_socket,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );

    peer.write_all(b"request").unwrap();
    peer.shutdown(Shutdown::Write).unwrap();
    for _ in 0..20 {
        bridge.step();
    }
    assert_eq!(bridge.to_remote, b"request");
    assert!(!remote.state().eof_sent, "EOF waits for queued bytes");
    assert!(!bridge.released, "backpressure does not release the bridge");

    remote.state().write_capacity = usize::MAX;
    pump_jump_until(&mut bridge, |_| remote.state().eof_sent);
    assert_eq!(remote.state().sent, b"request");

    remote.state().inbound.extend(b"reply");
    remote.state().inbound_ended = true;
    pump_jump_until(&mut bridge, |bridge| bridge.released);

    let mut reply = Vec::new();
    peer.read_to_end(&mut reply).unwrap();
    assert_eq!(reply, b"reply");
    assert!(remote.state().closed, "the remote channel is released");
}

fn pump_jump_until(
    bridge: &mut crate::JumpBridge<FakeRemote, UnixStream>,
    mut done: impl FnMut(&crate::JumpBridge<FakeRemote, UnixStream>) -> bool,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done(bridge) {
        assert!(
            Instant::now() < deadline,
            "the ProxyJump bridge did not converge"
        );
        bridge.step();
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn proxy_jump_bridge_releases_when_its_downstream_session_is_dropped() {
    let remote = FakeRemote::with_capacity(usize::MAX);
    let (bridge_socket, _peer) = UnixStream::pair().unwrap();
    bridge_socket.set_nonblocking(true).unwrap();
    let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut bridge = crate::JumpBridge::new(remote.clone(), bridge_socket, cancelled.clone());
    let (client, _peer) = UnixStream::pair().unwrap();
    drop(crate::CancelOnDrop::new(client, cancelled.clone()));

    bridge.step();

    assert!(bridge.released);
    assert!(remote.state().closed);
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

/// The sshd tests run one at a time: each picks a free port before its sshd
/// binds it.
static SOCKET_TESTS: Mutex<()> = Mutex::new(());

fn hold_the_socket_lock() -> std::sync::MutexGuard<'static, ()> {
    SOCKET_TESTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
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
        |_, _, _| Ok(Ok(())),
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
