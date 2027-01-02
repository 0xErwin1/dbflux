use super::*;

#[test]
fn proxy_jump_pending_write_retries_after_would_block_without_dropping_bytes() {
    use std::io;

    let mut pending = b"jump payload".to_vec();
    let mut accepted = Vec::new();
    let mut block_once = true;

    let moved = super::flush_pending(&mut pending, |bytes| {
        if block_once {
            block_once = false;
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let count = bytes.len().min(4);
        accepted.extend_from_slice(&bytes[..count]);
        Ok(count)
    })
    .unwrap();

    assert!(!moved);
    assert_eq!(pending, b"jump payload");

    let moved = super::flush_pending(&mut pending, |bytes| {
        let count = bytes.len().min(4);
        accepted.extend_from_slice(&bytes[..count]);
        Ok(count)
    })
    .unwrap();

    assert!(moved);
    assert!(pending.is_empty());
    assert_eq!(accepted, b"jump payload");
}

/// How long a test waits for the peer to have served its dial.
const PEER_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// A peer that holds its port bound for the whole dial and closes the one
/// connection it accepts, so the SSH handshake fails deterministically and the
/// test can assert the dial happened. A port that was bound and released could
/// be taken by another process before the dial.
struct HandshakeRefusingPeer {
    port: u16,
    served: std::sync::mpsc::Receiver<()>,
}

impl HandshakeRefusingPeer {
    fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind an ephemeral port");
        let port = listener.local_addr().expect("bound address").port();
        let (sender, served) = std::sync::mpsc::channel();
        // The thread is left to end with the process when nothing dials it:
        // joining it would wait as long as the missing dial.
        std::thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                drop(stream);
                if sender.send(()).is_err() {
                    eprintln!("the test stopped waiting for the peer");
                }
            }
        });
        Self { port, served }
    }

    /// Fails with a clear message when the code under test never dialed.
    fn assert_dialed(&self) {
        assert!(
            self.served.recv_timeout(PEER_DEADLINE).is_ok(),
            "the code under test never dialed the peer within {PEER_DEADLINE:?}"
        );
    }
}

fn peer_config(port: u16) -> SshTunnelConfig {
    SshTunnelConfig {
        host: "127.0.0.1".to_string(),
        port,
        user: "tester".to_string(),
        auth_method: SshAuthMethod::Password,
        ssh_config_host: None,
    }
}

#[test]
fn open_tunnel_reports_a_failed_ssh_handshake() {
    let peer = HandshakeRefusingPeer::start();
    let port = peer.port;

    let Err(error) = open_tunnel(&peer_config(port), None, "db.internal", 5432) else {
        panic!("a peer that closes the connection must fail the tunnel setup");
    };

    peer.assert_dialed();
    assert!(
        error.to_string().contains("SSH handshake failed"),
        "unexpected error: {error}"
    );
}

#[test]
fn open_tunnel_with_a_pin_dials_the_server_like_the_unpinned_open() {
    let peer = HandshakeRefusingPeer::start();
    let port = peer.port;
    let pin = "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk";

    let Err(error) =
        open_tunnel_with_host_key_pin(&peer_config(port), None, "db.internal", 5432, Some(pin))
    else {
        panic!("a peer that closes the connection must fail the tunnel setup");
    };

    peer.assert_dialed();
    assert!(
        error.to_string().contains("SSH handshake failed"),
        "unexpected error: {error}"
    );
}

/// A pin selects the pinned establisher and hands it exactly the
/// fingerprint; an absent pin selects the unpinned one, as before.
#[test]
fn a_pin_selects_the_pinned_establisher_and_an_absent_pin_the_unpinned_one() {
    let plan = resolve_dial_plan(&peer_config(22)).unwrap();
    let pin = "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk";
    let pinned = establish_session_for_plan_pin(
        &plan,
        Some("secret"),
        Some(pin),
        |_, _| "unpinned".to_string(),
        |_, secret, fingerprint| format!("pinned:{secret:?}:{fingerprint}"),
    );
    assert_eq!(pinned, format!("pinned:Some(\"secret\"):{pin}"));
    let unpinned = establish_session_for_plan_pin(
        &plan,
        Some("secret"),
        None,
        |_, secret| format!("unpinned:{secret:?}"),
        |_, _, _| "pinned".to_string(),
    );
    assert_eq!(unpinned, "unpinned:Some(\"secret\")");
}

#[test]
fn insert_and_get_roundtrip() {
    let mut vault = SessionPassphraseVault::new();
    let id = Uuid::new_v4();
    vault.insert(id, "hunter2".to_string());
    assert_eq!(vault.get(&id), Some("hunter2"));
}

#[test]
fn get_missing_key_returns_none() {
    let vault = SessionPassphraseVault::new();
    let id = Uuid::new_v4();
    assert_eq!(vault.get(&id), None);
}

#[test]
fn clear_removes_all_entries() {
    let mut vault = SessionPassphraseVault::new();
    let id1 = Uuid::new_v4();
    let id2 = Uuid::new_v4();
    vault.insert(id1, "pass1".to_string());
    vault.insert(id2, "pass2".to_string());
    vault.clear();
    assert_eq!(vault.get(&id1), None);
    assert_eq!(vault.get(&id2), None);
}

#[test]
fn remove_removes_single_entry() {
    let mut vault = SessionPassphraseVault::new();
    let id1 = Uuid::new_v4();
    let id2 = Uuid::new_v4();
    vault.insert(id1, "pass1".to_string());
    vault.insert(id2, "pass2".to_string());
    vault.remove(&id1);
    assert_eq!(vault.get(&id1), None);
    assert_eq!(vault.get(&id2), Some("pass2"));
}

#[test]
fn debug_impl_does_not_expose_passphrase_values() {
    let mut vault = SessionPassphraseVault::new();
    vault.insert(Uuid::new_v4(), "super_secret_passphrase".to_string());
    let debug_str = format!("{:?}", vault);
    assert!(
        !debug_str.contains("super_secret_passphrase"),
        "Debug output must not expose passphrase: {debug_str}",
    );
    assert!(debug_str.contains("SessionPassphraseVault"));
}

// -----------------------------------------------------------------------
// T5b: the trust seam (fetch then enroll exactly the shown fingerprint)
// -----------------------------------------------------------------------

fn seam_config() -> SshTunnelConfig {
    SshTunnelConfig {
        host: "bastion.internal".to_string(),
        port: 22,
        user: "tester".to_string(),
        auth_method: SshAuthMethod::Password,
        ssh_config_host: None,
    }
}

const SHOWN: &str = "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CHANGED: &str = "SHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// The seam enrolls exactly the fingerprint it showed: the enrollment
/// receives the shown fingerprint as its expected key, never the
/// fetched one, so the store can only record what the user confirmed.
#[test]
fn trust_enrolls_exactly_the_fingerprint_it_showed() {
    let mut enrolled_with: Option<Option<String>> = None;

    let result = trust_presented_host_key_with(
        &seam_config(),
        SHOWN,
        // The fetch sees the same key the user was shown.
        |_config| Ok(SHOWN.to_string()),
        |config, expected| {
            assert_eq!(config.host, "bastion.internal");
            enrolled_with = Some(expected.map(str::to_string));
            Ok(EnrolledHostKey {
                host: config.host.to_string(),
                port: config.port,
                fingerprint: expected
                    .expect("the shown fingerprint is passed")
                    .to_string(),
            })
        },
    )
    .expect("a matching fetch enrolls");

    assert_eq!(result.fingerprint, SHOWN);
    assert_eq!(
        enrolled_with,
        Some(Some(SHOWN.to_string())),
        "the enrollment must pin exactly the shown fingerprint"
    );
}

/// A fingerprint that changed between the show and the click refuses
/// before any enrollment runs, so the host stays untrusted.
#[test]
fn trust_refuses_when_the_key_changed_since_it_was_shown() {
    let result = trust_presented_host_key_with(
        &seam_config(),
        SHOWN,
        // The server now presents a different key than the one shown.
        |_config| Ok(CHANGED.to_string()),
        |_config, _expected| panic!("a changed key must never reach the enrollment"),
    );

    let message = result
        .expect_err("a key that changed since the show must refuse")
        .to_string();
    assert!(
        message.contains("does not match"),
        "the refusal must say the fingerprint does not match: {message}"
    );
    assert!(
        message.contains("bastion.internal:22"),
        "the refusal must name the host: {message}"
    );
    assert!(
        message.contains(SHOWN) && message.contains(CHANGED),
        "the refusal must name both fingerprints: {message}"
    );
}

/// The seam normalizes what it compares, so a shown fingerprint with a
/// lowercase prefix or surrounding whitespace still matches its canonical form.
#[test]
fn trust_normalizes_the_shown_fingerprint_before_comparing() {
    let result = trust_presented_host_key_with(
        &seam_config(),
        " sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa ",
        |_config| Ok(SHOWN.to_string()),
        |_config, expected| {
            Ok(EnrolledHostKey {
                host: "bastion.internal".to_string(),
                port: 22,
                fingerprint: expected.unwrap().to_string(),
            })
        },
    );

    assert_eq!(
        result
            .expect("a normalized shown fingerprint matches")
            .fingerprint,
        SHOWN
    );
}

/// Any other failure of the test connection is reported as `Failed`
/// with its message, never misread as a host-key state. The failure is
/// produced by a controlled peer: the listener stays bound for the
/// whole dial, accepts the connection and closes it immediately, so
/// the handshake fails deterministically — nothing can reclaim the
/// port the way a dropped listener's port can be.
#[test]
fn test_tunnel_connection_reports_other_failures_as_failed() {
    let peer = HandshakeRefusingPeer::start();
    let port = peer.port;

    let config = SshTunnelConfig {
        host: "127.0.0.1".to_string(),
        port,
        user: "tester".to_string(),
        auth_method: SshAuthMethod::Password,
        ssh_config_host: None,
    };

    let outcome = test_tunnel_connection(&config, None);
    peer.assert_dialed();

    let SshTestOutcome::Failed(message) = outcome else {
        panic!("a handshake failure must be Failed, not a host-key state");
    };
    assert!(
        message.contains("SSH handshake failed"),
        "the failure carries the handshake's message: {message}"
    );
}
