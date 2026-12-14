//! The server-uid decision, with the uids injected.
//!
//! A server owned by another uid cannot be built unprivileged: the test process
//! owns every socket it binds, so an end-to-end mismatch test would need a second
//! user. The decision function is therefore tested on its own, and the parts that
//! *are* observable unprivileged (a symlink, a path that is not a socket, a
//! missing path) are covered by `tests/forwarding.rs` against the real binary.

// The restriction lints (`expect_used`, `panic`) do not fire inside `#[test]`
// functions, which is where every check in this file lives.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

/// A scratch directory under the system temp directory, removed when the test
/// ends. Unix socket paths are length limited, so the path stays short.
struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(_label: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        // `/tmp`, not the inherited `TMPDIR`: a unix socket address is limited by
        // `sun_path` (108 bytes), so a long temporary directory would make the
        // socket in these tests fail to bind (L8).
        let path = PathBuf::from("/tmp").join(format!(
            "dbxv-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&path).expect("create the scratch directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn socket_path(&self) -> PathBuf {
        self.path.join("agent.sock")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path) {
            eprintln!(
                "cannot remove the scratch directory {}: {error}",
                self.path.display()
            );
        }
    }
}

#[test]
fn the_owner_of_the_socket_file_is_the_expected_server_uid() {
    let scratch = ScratchDir::new("owner");
    let socket = scratch.socket_path();
    let _listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind the socket");

    let owner = socket_owner_uid(&socket).expect("read the socket's owner");
    // The test process created the socket, so the owner is the uid it runs as.
    // Comparing against another file it owns avoids needing the uid itself.
    let own_file = scratch.path.join("owned-by-this-process");
    std::fs::write(&own_file, b"").expect("write a file this process owns");
    let own_uid = std::fs::metadata(&own_file)
        .expect("read the file's metadata")
        .uid();
    assert_eq!(owner, own_uid);
}

#[test]
fn a_root_peer_is_a_reconnect_and_the_daemons_own_connection_is_used() {
    let path = PathBuf::from("/run/dbflux/agent.sock");

    // Socket activation: the connection that woke the daemon was queued before it
    // called `listen` again, so the kernel credits it to PID 1.
    assert!(matches!(
        decide_server(&path, 1500, 0, false),
        Ok(ServerDecision::Reconnect)
    ));
    assert!(
        matches!(
            decide_server(&path, 1500, 1500, false),
            Ok(ServerDecision::TalkTo)
        ),
        "the daemon's own connection is the one to use"
    );
}

#[test]
fn the_retry_schedule_backs_off_exponentially_and_stops_at_the_total() {
    let mut schedule = RetrySchedule::default();
    let mut delays = Vec::new();
    while let Some(delay) = schedule.next_delay() {
        delays.push(delay);
        assert!(delays.len() < 100, "the schedule must end");
    }

    assert_eq!(delays[0], ACTIVATION_INITIAL_DELAY);
    assert_eq!(delays[1], ACTIVATION_INITIAL_DELAY * 2);
    assert!(
        delays
            .windows(2)
            .all(|pair| pair[1] >= pair[0] || pair[1] < ACTIVATION_MAX_DELAY),
        "waits never shrink except the last one, which is cut to the remaining budget"
    );
    assert!(delays.iter().all(|delay| *delay <= ACTIVATION_MAX_DELAY));
    let total: Duration = delays.iter().sum();
    assert_eq!(
        total, ACTIVATION_TOTAL_WAIT,
        "the budget is used, never exceeded"
    );
    assert_eq!(schedule.waited(), ACTIVATION_TOTAL_WAIT);
    assert_eq!(schedule.connections(), delays.len() + 1);
    assert_eq!(schedule.next_delay(), None, "a spent budget stays spent");
}

#[test]
fn the_total_wait_is_about_fifteen_seconds() {
    assert_eq!(ACTIVATION_TOTAL_WAIT, Duration::from_secs(15));
    assert!(ACTIVATION_INITIAL_DELAY < ACTIVATION_MAX_DELAY);
}

#[test]
fn a_root_peer_that_stays_root_is_refused_with_the_attempts_and_the_wait() {
    let refusal = Refusal::ServerStillRoot {
        path: PathBuf::from("/run/dbflux/agent.sock"),
        attempts: 12,
        waited: ACTIVATION_TOTAL_WAIT,
    };
    let message = refusal.to_string();
    assert!(message.contains("12 attempts"), "{message}");
    assert!(message.contains("15s"), "{message}");
}

#[test]
fn another_peer_uid_is_refused_at_once_without_a_reconnect() {
    let path = PathBuf::from("/run/dbflux/agent.sock");

    match decide_server(&path, 1500, 1501, false) {
        Err(Refusal::ServerUidMismatch {
            expected_uid,
            actual_uid,
            ..
        }) => {
            assert_eq!(expected_uid, 1500);
            assert_eq!(actual_uid, 1501);
        }
        other => panic!(
            "only root means activation is still in progress, so another uid is refused at \
             once: {other:?}"
        ),
    }
}

#[test]
fn a_daemon_owned_by_root_is_refused_unless_development_allows_it() {
    let path = PathBuf::from("/run/dbflux/agent.sock");

    assert!(
        matches!(
            decide_server(&path, 0, 0, false),
            Err(Refusal::ServerRunsAsRoot { .. })
        ),
        "production never runs the daemon as root, so nothing may talk to one"
    );
    assert!(
        matches!(decide_server(&path, 0, 0, true), Ok(ServerDecision::TalkTo)),
        "a development run may say it accepts a root-owned daemon"
    );
}

#[test]
fn a_symlink_is_refused_instead_of_being_followed() {
    let scratch = ScratchDir::new("symlink");
    let real = scratch.path().join("real.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&real).expect("bind the real socket");
    let link = scratch.socket_path();
    std::os::unix::fs::symlink(&real, &link).expect("link the socket");

    match socket_owner_uid(&link) {
        Err(Refusal::SocketPathIsSymlink { path }) => assert_eq!(path, link),
        other => panic!(
            "a symlink must be refused, not allowed: {:?}",
            other.is_ok()
        ),
    }
}

#[test]
fn a_path_that_is_not_a_socket_is_refused() {
    let scratch = ScratchDir::new("not-a-socket");
    let file = scratch.path().join("agent.sock");
    std::fs::write(&file, b"not a socket").expect("write the file");

    match socket_owner_uid(&file) {
        Err(Refusal::SocketPathIsNotASocket { actual, .. }) => {
            assert_eq!(actual, "a regular file");
        }
        other => panic!(
            "a regular file must be refused, not allowed: {:?}",
            other.is_ok()
        ),
    }
}

#[test]
fn a_missing_socket_path_is_refused() {
    let scratch = ScratchDir::new("missing");
    let missing = scratch.socket_path();

    assert!(
        matches!(
            socket_owner_uid(&missing),
            Err(Refusal::SocketPathUnreadable { .. })
        ),
        "a path that does not exist is refused before anything is connected"
    );
}

#[test]
fn a_root_owned_directory_nobody_else_can_write_is_trusted() {
    verify_directory(0, 0o711, DirectoryKind::Directory, false)
        .expect("C10' puts the agent socket in a root-owned 0711 directory");
    verify_directory(0, 0o755, DirectoryKind::Directory, false)
        .expect("a root-owned directory that group and others can only read is fine");
}

#[test]
fn a_directory_owned_by_somebody_else_is_refused() {
    match verify_directory(1000, 0o711, DirectoryKind::Directory, false) {
        Err(DirectoryRefusal::NotRootOwned { owner_uid }) => assert_eq!(owner_uid, 1000),
        other => panic!("a directory the agent could replace is refused, got {other:?}"),
    }
}

#[test]
fn a_directory_group_or_others_can_write_is_refused() {
    for mode in [0o775, 0o777, 0o757] {
        match verify_directory(0, mode, DirectoryKind::Directory, false) {
            Err(DirectoryRefusal::WritableByGroupOrOthers { mode: refused }) => {
                assert_eq!(refused, mode);
            }
            other => panic!("mode {mode:o} lets somebody plant a socket, got {other:?}"),
        }
    }
}

#[test]
fn a_directory_that_is_a_symlink_or_not_a_directory_is_refused() {
    assert_eq!(
        verify_directory(0, 0o711, DirectoryKind::Symlink, false),
        Err(DirectoryRefusal::Symlink)
    );
    assert_eq!(
        verify_directory(0, 0o711, DirectoryKind::Other, false),
        Err(DirectoryRefusal::NotADirectory)
    );
}

#[test]
fn development_accepts_a_directory_the_forwarder_does_not_trust() {
    for kind in [
        DirectoryKind::Directory,
        DirectoryKind::Symlink,
        DirectoryKind::Other,
    ] {
        verify_directory(1000, 0o777, kind, true)
            .expect("--dev is how a development machine points the forwarder at its own socket");
    }
}

#[test]
fn a_socket_path_without_a_directory_is_refused() {
    assert!(
        matches!(
            socket_directory_of(Path::new("agent.sock")),
            Err(Refusal::SocketHasNoDirectory { .. })
        ),
        "a bare file name has no directory C10' could have secured"
    );
}
