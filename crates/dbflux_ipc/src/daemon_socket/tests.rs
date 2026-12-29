#![cfg(unix)]

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::io::Read;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt, symlink};
use std::os::unix::io::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::net::UnixListener as StdUnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::framing;

/// The scratch path number `sequence` would use, so a test can predict the path
/// the fixture will try first.
///
/// Short on purpose: `sun_path` is 108 bytes, so the suite must not depend on
/// how long `TMPDIR` happens to be.
fn scratch_directory_path(sequence: u64) -> PathBuf {
    PathBuf::from("/tmp").join(format!("dbxd-{}-{sequence}", std::process::id()))
}

struct ScratchDirectory {
    path: PathBuf,
}

impl ScratchDirectory {
    fn create() -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let mut sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        loop {
            let path = scratch_directory_path(sequence);
            // `create_dir` is exclusive: a path that already exists — a leftover
            // of a run whose pid was reused — is never deleted to make room, the
            // fixture takes the next number instead.
            match fs::create_dir(&path) {
                Ok(()) => {
                    set_mode(&path, SOCKET_DIRECTORY_MODE);
                    return Self { path };
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => panic!("create scratch directory {}: {error}", path.display()),
            }
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn join(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// The uid of a directory this test created, so an unprivileged run does not
    /// have to ask the OS who it is.
    fn current_uid(&self) -> u32 {
        fs::metadata(&self.path).expect("scratch metadata").uid()
    }

    fn current_gid(&self) -> u32 {
        fs::metadata(&self.path).expect("scratch metadata").gid()
    }

    fn entries(&self) -> Vec<PathBuf> {
        let mut entries: Vec<PathBuf> = fs::read_dir(&self.path)
            .expect("read scratch directory")
            .map(|entry| entry.expect("scratch directory entry").path())
            .collect();
        entries.sort();
        entries
    }
}

impl Drop for ScratchDirectory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.path) {
            eprintln!(
                "failed to remove scratch directory {}: {error}",
                self.path.display()
            );
        }
    }
}

/// The fixture acquires its directory exclusively: a path a previous run (or a
/// reused pid) left behind is not deleted to make room, the fixture takes a
/// different one, and only the directory it created is cleaned up.
#[test]
fn the_scratch_directory_does_not_take_over_an_existing_path() {
    // The first candidate of a fresh test process, which is what a nextest run
    // (one process per test) always starts from.
    let occupied = scratch_directory_path(0);
    fs::create_dir(&occupied).expect("create the leftover directory");
    fs::write(occupied.join("leftover"), b"a file this run did not create")
        .expect("create a leftover file");

    let scratch = ScratchDirectory::create();

    assert_ne!(
        scratch.path(),
        &occupied,
        "the fixture must acquire its own path, not reuse the leftover's"
    );
    assert_eq!(
        fs::read(occupied.join("leftover")).expect("the leftover file survives"),
        b"a file this run did not create",
        "a directory this run did not create is not the fixture's to delete"
    );
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("set permissions");
}

fn owner_uid(path: &Path) -> u32 {
    fs::metadata(path).expect("metadata").uid()
}

/// A socket file as systemd would create it for a daemon channel: a socket with
/// mode `0660`, owned by the caller with the caller's group.
fn bind_std_socket(path: &Path) -> StdUnixListener {
    let listener = StdUnixListener::bind(path).expect("bind socket");
    set_mode(path, SOCKET_FILE_MODE);
    listener
}

fn group_owned_policy(uid: u32) -> SocketDirectoryPolicy {
    SocketDirectoryPolicy::new([uid])
}

fn identity_map_for(uid: u32) -> UidIdentityMap {
    UidIdentityMap::new([(uid, "agent")]).expect("identity map for one agent user")
}

fn peer_policy_for(uid: u32) -> PeerPolicy {
    PeerPolicy::from_identity_map(&identity_map_for(uid))
}

/// A policy whose only registered uid is some other user, so the test's own uid
/// is refused.
fn denying_policy_for(uid: u32) -> PeerPolicy {
    PeerPolicy::from_identity_map(&identity_map_for(unique_other_uid(uid)))
}

fn unique_other_uid(uid: u32) -> u32 {
    if uid == u32::MAX { uid - 1 } else { uid + 1 }
}

fn verified_directory(scratch: &ScratchDirectory) -> SocketDirectory {
    verify_socket_directory(scratch.path(), &group_owned_policy(scratch.current_uid()))
        .expect("scratch directory must pass the socket directory check")
}

fn adopted_spec(scratch: &ScratchDirectory) -> AdoptedSocketSpec {
    AdoptedSocketSpec::new("agents", scratch.current_uid(), scratch.current_gid())
}

struct SocketFixture {
    scratch: ScratchDirectory,
    uid: u32,
    policy: PeerPolicy,
    listener: DaemonListener,
}

impl SocketFixture {
    async fn start() -> Self {
        let scratch = ScratchDirectory::create();
        let uid = scratch.current_uid();
        let directory = verified_directory(&scratch);
        let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
            .await
            .expect("bind daemon listener");
        Self {
            scratch,
            uid,
            policy: peer_policy_for(uid),
            listener,
        }
    }

    fn socket_path(&self) -> &Path {
        self.listener.socket_path()
    }
}

fn descriptor_is_open(descriptor: RawFd) -> bool {
    // SAFETY: `fcntl` with `F_GETFD` only reads the descriptor's own flags.
    #[expect(unsafe_code, reason = "libc FFI: `fcntl(F_GETFD)` reads one flag")]
    let flags = unsafe { libc::fcntl(descriptor, libc::F_GETFD) };
    flags != -1
}

fn is_close_on_exec(descriptor: RawFd) -> bool {
    // SAFETY: `fcntl` with `F_GETFD` only reads the descriptor's own flags.
    #[expect(unsafe_code, reason = "libc FFI: `fcntl(F_GETFD)` reads one flag")]
    let flags = unsafe { libc::fcntl(descriptor, libc::F_GETFD) };
    flags != -1 && flags & libc::FD_CLOEXEC != 0
}

/// An accept failure with the given errno, as the listener reports it.
fn accept_failure(errno: libc::c_int) -> DaemonSocketError {
    DaemonSocketError::AcceptFailed {
        path: PathBuf::from("/run/dbflux/agent.sock"),
        source: io::Error::from_raw_os_error(errno),
    }
}

fn authorized_peer(outcome: AcceptOutcome) -> PeerConnection {
    match outcome {
        AcceptOutcome::Authorized(peer) => peer,
        AcceptOutcome::Refused(refusal) => panic!("allowlisted peer was refused: {refusal}"),
    }
}

fn refused_peer(outcome: AcceptOutcome) -> PeerRefusal {
    match outcome {
        AcceptOutcome::Refused(refusal) => refusal,
        AcceptOutcome::Authorized(peer) => {
            panic!("peer uid {} was accepted but must be refused", peer.uid())
        }
    }
}

// --- socket directory check (C10') ------------------------------------------

#[test]
fn production_policy_allows_only_root() {
    let policy = SocketDirectoryPolicy::root_owned();

    assert!(policy.allows_owner(0), "C10' fixes the owner as root");
    assert!(!policy.allows_owner(1000));
}

#[test]
fn directory_with_group_write_is_refused() {
    let scratch = ScratchDirectory::create();
    set_mode(scratch.path(), 0o770);
    let uid = owner_uid(scratch.path());

    let error = verify_socket_directory(scratch.path(), &group_owned_policy(uid))
        .expect_err("a group-writable socket directory must be refused");

    match error {
        DaemonSocketError::SocketDirectoryAccessibleByGroupOrOthers { path, mode } => {
            assert_eq!(path, scratch.path());
            assert_ne!(mode & 0o066, 0);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        scratch.entries(),
        Vec::<PathBuf>::new(),
        "a refused directory must not gain files"
    );
}

#[test]
fn directory_with_other_write_is_refused() {
    let scratch = ScratchDirectory::create();
    set_mode(scratch.path(), 0o707);
    let uid = owner_uid(scratch.path());

    let error = verify_socket_directory(scratch.path(), &group_owned_policy(uid))
        .expect_err("an other-writable socket directory must be refused");

    match error {
        DaemonSocketError::SocketDirectoryAccessibleByGroupOrOthers { path, mode } => {
            assert_eq!(path, scratch.path());
            assert_ne!(mode & 0o066, 0);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn directory_with_group_read_is_refused() {
    let scratch = ScratchDirectory::create();
    set_mode(scratch.path(), 0o750);
    let uid = owner_uid(scratch.path());

    let error = verify_socket_directory(scratch.path(), &group_owned_policy(uid))
        .expect_err("a group-readable socket directory must be refused");

    match error {
        DaemonSocketError::SocketDirectoryAccessibleByGroupOrOthers { path, mode } => {
            assert_eq!(path, scratch.path());
            assert_eq!(mode, 0o750);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn directory_with_other_read_is_refused() {
    let scratch = ScratchDirectory::create();
    set_mode(scratch.path(), 0o755);
    let uid = owner_uid(scratch.path());

    let error = verify_socket_directory(scratch.path(), &group_owned_policy(uid))
        .expect_err("an other-readable socket directory must be refused");

    match error {
        DaemonSocketError::SocketDirectoryAccessibleByGroupOrOthers { path, mode } => {
            assert_eq!(path, scratch.path());
            assert_eq!(mode, 0o755);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn directory_without_any_group_or_other_access_is_accepted() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();

    for accepted_mode in [SOCKET_DIRECTORY_MODE, 0o700] {
        set_mode(scratch.path(), accepted_mode);
        let directory = verify_socket_directory(scratch.path(), &group_owned_policy(uid))
            .unwrap_or_else(|error| {
                panic!("a {accepted_mode:04o} directory must pass, got: {error}")
            });

        assert_eq!(directory.path(), scratch.path());
        assert_eq!(directory.owner_uid(), uid);
        assert_eq!(directory.mode(), accepted_mode);
    }
}

#[test]
fn symlinked_directory_is_refused() {
    let scratch = ScratchDirectory::create();
    let real = scratch.join("real");
    fs::create_dir(&real).expect("create real directory");
    set_mode(&real, SOCKET_DIRECTORY_MODE);
    let link = scratch.join("link");
    symlink(&real, &link).expect("create directory symlink");
    let uid = owner_uid(&real);

    let error = verify_socket_directory(&link, &group_owned_policy(uid))
        .expect_err("a symlinked socket directory must be refused");

    match error {
        DaemonSocketError::SocketDirectoryIsSymlink { path } => assert_eq!(path, link),
        other => panic!("unexpected error: {other}"),
    }
}

/// The leaf of the path can be exactly what the check wants while a symlinked
/// ancestor redirects or disconnects the whole pathname, so every component on
/// the way to the leaf is refused too.
#[test]
fn directory_reached_through_a_symlinked_ancestor_is_refused() {
    let scratch = ScratchDirectory::create();
    let real = scratch.join("real");
    fs::create_dir(&real).expect("create real directory");
    let socket_directory = real.join("run");
    fs::create_dir(&socket_directory).expect("create socket directory");
    set_mode(&socket_directory, SOCKET_DIRECTORY_MODE);
    let link = scratch.join("link");
    symlink(&real, &link).expect("create directory symlink");
    let uid = owner_uid(&socket_directory);

    let error = verify_socket_directory(socket_directory_path(&link), &group_owned_policy(uid))
        .expect_err("a socket directory reached through a symlinked ancestor must be refused");

    match error {
        DaemonSocketError::SocketDirectoryIsSymlink { path } => assert_eq!(path, link),
        other => panic!("unexpected error: {other}"),
    }
}

/// The path of the socket directory when the daemon's socket directory is
/// reached through `ancestor`.
fn socket_directory_path(ancestor: &Path) -> PathBuf {
    ancestor.join("run")
}

#[test]
fn directory_owned_by_a_uid_outside_the_allowed_set_is_refused() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let foreign_uid = unique_other_uid(uid);

    let error = verify_socket_directory(scratch.path(), &group_owned_policy(foreign_uid))
        .expect_err("a directory owned by a uid outside the allowed set must be refused");

    match error {
        DaemonSocketError::SocketDirectoryOwnerNotAllowed {
            path,
            owner_uid,
            allowed_uids,
        } => {
            assert_eq!(path, scratch.path());
            assert_eq!(owner_uid, uid);
            assert_eq!(allowed_uids, BTreeSet::from([foreign_uid]));
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn missing_directory_is_refused() {
    let scratch = ScratchDirectory::create();
    let absent = scratch.join("absent");

    let error = verify_socket_directory(&absent, &group_owned_policy(scratch.current_uid()))
        .expect_err("a missing socket directory must be refused");

    match error {
        DaemonSocketError::SocketDirectoryMissing { path, .. } => assert_eq!(path, absent),
        other => panic!("unexpected error: {other}"),
    }
}

// --- binding a listener (development and tests) -----------------------------

#[test]
fn invalid_socket_names_are_refused() {
    for name in [
        "",
        "agents/operator",
        "..",
        "../operator",
        "agents..sock",
        "/etc/passwd",
        "agents\n",
        "agents\0",
    ] {
        let error = validate_socket_name(name).expect_err("an invalid socket name must be refused");
        match error {
            DaemonSocketError::InvalidSocketName {
                name: refused,
                problem,
            } => {
                assert_eq!(refused, name);
                assert!(!problem.is_empty());
            }
            other => panic!("unexpected error for '{name}': {other}"),
        }
    }
}

#[test]
fn valid_socket_name_maps_into_the_checked_directory() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);

    let path = socket_file_path(&directory, "agents").expect("a plain name is valid");

    assert_eq!(path, scratch.join("agents.sock"));
}

#[tokio::test]
async fn created_socket_has_mode_0660() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);

    let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect("bind daemon listener");

    assert_eq!(listener.socket_path(), scratch.join("agents.sock"));
    let metadata = fs::symlink_metadata(listener.socket_path()).expect("socket metadata");
    assert!(metadata.file_type().is_socket(), "expected a socket file");
    assert_eq!(metadata.mode() & 0o777, SOCKET_FILE_MODE);
}

#[tokio::test]
async fn socket_is_handed_to_the_requested_group() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let gid = scratch.current_gid();
    let directory = verified_directory(&scratch);

    let listener = bind_daemon_listener(
        &directory,
        &DaemonSocketOptions::new("agents", uid).with_socket_gid(gid),
    )
    .await
    .expect("bind with an explicit socket group");

    let metadata = fs::symlink_metadata(listener.socket_path()).expect("socket metadata");
    assert_eq!(metadata.gid(), gid);
    assert_eq!(metadata.mode() & 0o777, SOCKET_FILE_MODE);
}

#[tokio::test]
async fn stale_socket_owned_by_the_expected_uid_is_replaced() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let stale = bind_std_socket(&socket_path);
    drop(stale);

    let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect("a dead socket owned by the expected uid must be replaced");

    let client = connect_daemon_socket(listener.socket_path(), uid)
        .await
        .expect("connect to the replacement listener");
    let peer = authorized_peer(
        listener
            .accept_authorized(&peer_policy_for(uid))
            .await
            .expect("the replacement listener must accept"),
    );
    assert_eq!(peer.uid(), uid);
    drop(client);
}

#[tokio::test]
async fn live_socket_is_not_taken_over() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let live = bind_std_socket(&socket_path);

    let error = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect_err("a live socket must not be taken over");

    match error {
        DaemonSocketError::SocketInUse { path } => assert_eq!(path, socket_path),
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        fs::symlink_metadata(&socket_path).is_ok(),
        "a live socket must be left in place"
    );
    let connected = std::os::unix::net::UnixStream::connect(&socket_path)
        .expect("the live listener still accepts connections");
    let (accepted, _address) = live.accept().expect("the live listener accepted");
    drop(accepted);
    drop(connected);
}

#[tokio::test]
async fn stale_socket_of_another_uid_is_not_removed() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let stale = bind_std_socket(&socket_path);
    drop(stale);
    let expected_uid = unique_other_uid(uid);

    let error = bind_daemon_listener(
        &directory,
        &DaemonSocketOptions::new("agents", expected_uid),
    )
    .await
    .expect_err("a socket owned by another uid must not be replaced");

    match error {
        DaemonSocketError::StaleSocketOwnerNotExpected {
            path,
            owner_uid: stale_owner,
            expected_uid: refused_expected,
        } => {
            assert_eq!(path, socket_path);
            assert_eq!(stale_owner, uid);
            assert_eq!(refused_expected, expected_uid);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        fs::symlink_metadata(&socket_path).is_ok(),
        "another uid's socket must never be removed"
    );
}

#[tokio::test]
async fn regular_file_at_the_socket_path_is_not_removed() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let content = b"not a socket".to_vec();
    fs::write(&socket_path, &content).expect("create the file in the socket path");

    let error = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect_err("a regular file at the socket path must be refused");

    match error {
        DaemonSocketError::SocketPathOccupied { path, occupied_by } => {
            assert_eq!(path, socket_path);
            assert!(occupied_by.contains("regular file"), "got '{occupied_by}'");
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        fs::read(&socket_path).expect("the regular file must survive"),
        content
    );
}

#[tokio::test]
async fn symlink_to_a_socket_is_refused_and_both_paths_survive() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let real_path = scratch.join("real.sock");
    let real = bind_std_socket(&real_path);
    let link_path = socket_file_path(&directory, "agents").expect("socket path");
    symlink("real.sock", &link_path).expect("create the socket symlink");

    let error = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect_err("a symlink at the socket path must be refused");

    match error {
        DaemonSocketError::SocketPathOccupied { path, occupied_by } => {
            assert_eq!(path, link_path);
            assert!(occupied_by.contains("symlink"), "got '{occupied_by}'");
        }
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        fs::symlink_metadata(&link_path).is_ok(),
        "the symlink must not be removed"
    );

    let error = adopt_daemon_listener(real, &directory, &adopted_spec(&scratch))
        .await
        .expect_err("adopt must refuse a symlink at the socket path");
    match error {
        DaemonSocketError::AdoptedSocketNotASocket { path, actual } => {
            assert_eq!(path, link_path);
            assert!(actual.contains("symlink"), "got '{actual}'");
        }
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        fs::symlink_metadata(&link_path).is_ok() && fs::symlink_metadata(&real_path).is_ok(),
        "both the symlink and its target must survive"
    );
}

#[tokio::test]
async fn directory_that_became_writable_after_the_check_is_refused() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    set_mode(scratch.path(), 0o777);

    let error = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect_err("bind must re-check the directory");

    match error {
        DaemonSocketError::SocketDirectoryAccessibleByGroupOrOthers { path, .. } => {
            assert_eq!(path, scratch.path());
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        scratch.entries(),
        Vec::<PathBuf>::new(),
        "a refused bind must not create a socket"
    );
}

#[tokio::test]
async fn failed_group_change_leaves_no_socket() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    if uid == 0 {
        eprintln!("skipped: root can give a socket to any group, so the chown cannot fail");
        return;
    }
    let directory = verified_directory(&scratch);
    let refused_gid = group_gid_outside_the_process_groups();

    let error = bind_daemon_listener(
        &directory,
        &DaemonSocketOptions::new("agents", uid).with_socket_gid(refused_gid),
    )
    .await
    .expect_err(
        "giving the socket to a group the caller is not in must fail for an unprivileged caller",
    );

    match error {
        DaemonSocketError::SocketGroupChangeFailed {
            path, gid: refused, ..
        } => {
            assert_eq!(path, scratch.join("agents.sock"));
            assert_eq!(refused, refused_gid);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        scratch.entries(),
        Vec::<PathBuf>::new(),
        "a socket that could not get its group must not be left behind"
    );
}

/// A gid this process does not belong to, so an unprivileged `chown` of a socket
/// to it must fail.
///
/// Group 0 is not a safe pick: a non-root process can be a member of it, and then
/// the group change succeeds and the test fails even though the listener behaved
/// correctly. The candidate starts well above the gids a test host hands out and
/// skips every group the process is in; it does not need to exist as a group,
/// because an unprivileged `chown` refuses any group the caller is not a member
/// of either way.
fn group_gid_outside_the_process_groups() -> u32 {
    // SAFETY: `getgroups` with a null buffer only reports the count.
    #[expect(
        unsafe_code,
        reason = "libc FFI: `getgroups` with a null buffer reports the supplementary group count"
    )]
    let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
    assert!(
        count >= 0,
        "count the process groups: {}",
        std::io::Error::last_os_error()
    );
    let mut groups = vec![0 as libc::gid_t; count as usize];
    // SAFETY: `getgroups` fills the buffer this call sized and owns.
    #[expect(
        unsafe_code,
        reason = "libc FFI: `getgroups` fills the buffer this call sized and owns"
    )]
    let filled = unsafe { libc::getgroups(count, groups.as_mut_ptr()) };
    assert_eq!(
        filled,
        count,
        "list the process groups: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: `getgid` only reads the process's primary group id.
    #[expect(
        unsafe_code,
        reason = "libc FFI: `getgid` reads the process's primary group id"
    )]
    let primary = unsafe { libc::getgid() };
    let mut candidate = 60_000;
    while candidate == primary || groups.contains(&(candidate as libc::gid_t)) {
        candidate += 1;
    }
    candidate
}

// --- adopting the socket systemd created (C10) ------------------------------

// --- removing the socket a development run bound (C10') ---------------------

/// A development daemon removes the socket it bound, and only that socket: by the
/// time it stops, something else may be at the path, and deleting it would take a
/// file the daemon never created.
#[tokio::test]
async fn only_the_socket_this_listener_bound_is_removed() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);

    let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect("bind the development socket");
    let socket_path = listener.socket_path().to_path_buf();
    assert!(socket_path.exists(), "the socket is on disk after the bind");

    assert!(
        listener
            .remove_bound_socket()
            .expect("remove the socket this listener bound"),
        "the file at the path is still the one this listener created"
    );
    assert!(!socket_path.exists(), "and it is gone");
    assert!(
        !listener
            .remove_bound_socket()
            .expect("a second removal has nothing to do"),
        "removing twice removes nothing"
    );
}

#[tokio::test]
async fn a_file_planted_at_the_socket_path_survives() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);

    let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect("bind the development socket");
    let socket_path = listener.socket_path().to_path_buf();

    // Something replaced the socket after the bind: an operator's file, a socket
    // another process bound. Its device and inode are not the ones recorded.
    fs::remove_file(&socket_path).expect("remove the bound socket");
    fs::write(&socket_path, b"a file the daemon never created").expect("plant a file");

    assert!(
        !listener
            .remove_bound_socket()
            .expect("the check itself succeeds"),
        "the path no longer holds the file this listener bound"
    );
    assert_eq!(
        fs::read(&socket_path).expect("read the planted file"),
        b"a file the daemon never created",
        "a file the daemon did not create is not its to delete"
    );
}

/// Production adopts the unit's socket; the unit owns the file, so the daemon
/// never removes it.
#[tokio::test]
async fn an_adopted_socket_is_never_removed() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let listener = adopt_daemon_listener(inherited, &directory, &adopted_spec(&scratch))
        .await
        .expect("adopt the matching socket");

    assert!(
        !listener.remove_bound_socket().expect("nothing to remove"),
        "an adopted socket belongs to the unit's socket activation"
    );
    assert!(socket_path.exists(), "and it is still there");
}

#[tokio::test]
async fn adopt_accepts_a_matching_socket() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let listener = adopt_daemon_listener(inherited, &directory, &adopted_spec(&scratch))
        .await
        .expect("adopt the matching socket");

    assert_eq!(listener.socket_path(), socket_path);
    let client = connect_daemon_socket(&socket_path, uid)
        .await
        .expect("connect to the adopted socket");
    let peer = authorized_peer(
        listener
            .accept_authorized(&peer_policy_for(uid))
            .await
            .expect("the adopted descriptor must accept"),
    );
    assert_eq!(peer.uid(), uid);
    drop(client);
}

/// A process other than the daemon calls `listen` on the socket, the way systemd's
/// socket activation has PID 1 do it, and exits. Only async-signal-safe calls run
/// in the child (`listen` and `_exit`), so the fork is safe under a threaded test
/// harness and the test needs no nextest-only gate.
#[cfg(target_os = "linux")]
#[expect(
    unsafe_code,
    reason = "libc FFI: `fork` and `waitpid` around a child that only calls `listen` and \
              `_exit`, both async-signal-safe"
)]
fn listen_in_a_foreign_process(descriptor: RawFd) -> libc::pid_t {
    // SAFETY: the child of this call does nothing but `listen` on the descriptor
    // the parent owns and `_exit`.
    let child = unsafe { libc::fork() };
    assert!(
        child >= 0,
        "fork failed: {}",
        std::io::Error::last_os_error()
    );
    if child == 0 {
        // SAFETY: `listen` takes the descriptor the parent passed and a backlog.
        let status = unsafe { libc::listen(descriptor, libc::SOMAXCONN) };
        // SAFETY: `_exit` ends the child without running the parent's atexit
        // handlers or flushing its buffers.
        unsafe { libc::_exit(if status == 0 { 0 } else { 1 }) };
    }
    child
}

#[cfg(target_os = "linux")]
#[expect(
    unsafe_code,
    reason = "libc FFI: `waitpid` reaps the child the fork test started and writes its status into \
              a local this call owns"
)]
fn wait_for_exit(child: libc::pid_t) -> i32 {
    let mut status: libc::c_int = 0;
    // SAFETY: `waitpid` writes the status into a local this call owns.
    let waited = unsafe { libc::waitpid(child, std::ptr::addr_of_mut!(status), 0) };
    assert_eq!(
        waited,
        child,
        "waiting for the listening stand-in failed: {}",
        std::io::Error::last_os_error()
    );
    assert!(
        libc::WIFEXITED(status),
        "the stand-in did not exit normally"
    );
    libc::WEXITSTATUS(status)
}

/// `SO_PEERCRED` on a connected unix socket reports the process that called
/// `listen`, not the one that calls `accept`. Socket activation has PID 1 call
/// `listen`, so adopting must call it again: otherwise every agent is told the
/// daemon is uid 0 and `dbflux-agent` refuses it (C10').
#[cfg(target_os = "linux")]
#[tokio::test]
async fn adopt_makes_this_process_the_one_peers_are_credited_to() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let stand_in = listen_in_a_foreign_process(inherited.as_raw_fd());
    assert_eq!(wait_for_exit(stand_in), 0, "the stand-in listened");

    let listener = adopt_daemon_listener(inherited, &directory, &adopted_spec(&scratch))
        .await
        .expect("adopt the matching socket");

    let client = connect_daemon_socket(&socket_path, uid)
        .await
        .expect("connect to the adopted socket");
    let credentials = client
        .peer_cred()
        .expect("read the credentials the kernel reports for the peer");
    assert_eq!(
        credentials.pid(),
        Some(std::process::id() as i32),
        "a peer of the adopted socket must be told this process, the one that serves it; \
         the older process ({stand_in}) called `listen`, which is what SO_PEERCRED reports \
         until this process calls it too"
    );

    let peer = authorized_peer(
        listener
            .accept_authorized(&peer_policy_for(uid))
            .await
            .expect("the adopted descriptor must accept"),
    );
    assert_eq!(peer.uid(), uid);
    drop(client);
}

/// A connection that reached the queue before the daemon re-listened — the very
/// connection that triggers socket activation — keeps the credentials of the
/// process that listened first. Only connections made after adoption see the
/// daemon, which is why `dbflux-agent` reconnects when the peer is root.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_connection_queued_before_adoption_keeps_the_first_listeners_credentials() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let stand_in = listen_in_a_foreign_process(inherited.as_raw_fd());
    assert_eq!(wait_for_exit(stand_in), 0, "the stand-in listened");

    // The connection that wakes the daemon exists before the daemon has the socket.
    let queued = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("a connection queues before the daemon adopts");

    let listener = adopt_daemon_listener(inherited, &directory, &adopted_spec(&scratch))
        .await
        .expect("adopt the matching socket");

    let later = tokio::net::UnixStream::connect(&socket_path)
        .await
        .expect("connect after adoption");

    let queued_pid = queued
        .peer_cred()
        .expect("the queued connection's credentials")
        .pid();
    let later_pid = later
        .peer_cred()
        .expect("the later connection's credentials")
        .pid();
    assert_eq!(
        later_pid,
        Some(std::process::id() as i32),
        "a connection made after adoption is credited to the daemon"
    );
    assert_eq!(
        queued_pid,
        Some(stand_in),
        "the queued connection keeps the first listener's credentials"
    );

    // The queue itself is kept: re-listening never drops what a unit already
    // accepted, it only changes who later connections are credited to.
    let first = authorized_peer(
        listener
            .accept_authorized(&peer_policy_for(uid))
            .await
            .expect("accept the queued connection"),
    );
    let second = authorized_peer(
        listener
            .accept_authorized(&peer_policy_for(uid))
            .await
            .expect("accept the later connection"),
    );
    assert_eq!(first.uid(), uid);
    assert_eq!(second.uid(), uid);
}

#[tokio::test]
async fn adopt_refuses_a_socket_owned_by_another_uid() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let gid = scratch.current_gid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);
    let foreign_uid = unique_other_uid(uid);

    let error = adopt_daemon_listener(
        inherited,
        &directory,
        &AdoptedSocketSpec::new("agents", foreign_uid, gid),
    )
    .await
    .expect_err("adopt must refuse a socket with another owner");

    match error {
        DaemonSocketError::AdoptedSocketOwnerMismatch {
            path,
            expected_uid,
            actual_uid,
        } => {
            assert_eq!(path, socket_path);
            assert_eq!(expected_uid, foreign_uid);
            assert_eq!(actual_uid, uid);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert!(
        fs::symlink_metadata(&socket_path).is_ok(),
        "adopt must never remove the socket file"
    );
}

#[tokio::test]
async fn adopt_refuses_a_socket_in_another_group() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let foreign_gid = unique_other_uid(scratch.current_gid());
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let error = adopt_daemon_listener(
        inherited,
        &directory,
        &AdoptedSocketSpec::new("agents", uid, foreign_gid),
    )
    .await
    .expect_err("adopt must refuse a socket in another group");

    match error {
        DaemonSocketError::AdoptedSocketGroupMismatch {
            path,
            expected_gid,
            actual_gid,
        } => {
            assert_eq!(path, socket_path);
            assert_eq!(expected_gid, foreign_gid);
            assert_ne!(actual_gid, foreign_gid);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn adopt_refuses_a_socket_with_another_mode() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "agents").expect("socket path");
    let inherited = bind_std_socket(&socket_path);
    set_mode(&socket_path, 0o600);

    let error = adopt_daemon_listener(inherited, &directory, &adopted_spec(&scratch))
        .await
        .expect_err("adopt must refuse a socket that is not 0660");

    match error {
        DaemonSocketError::AdoptedSocketModeMismatch {
            path,
            expected_mode,
            actual_mode,
        } => {
            assert_eq!(path, socket_path);
            assert_eq!(expected_mode, SOCKET_FILE_MODE);
            assert_eq!(actual_mode, 0o600);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn adopt_refuses_a_socket_file_that_is_missing() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);
    let inherited = bind_std_socket(&scratch.join("elsewhere.sock"));

    let error = adopt_daemon_listener(inherited, &directory, &adopted_spec(&scratch))
        .await
        .expect_err("adopt must refuse a missing socket file");

    match error {
        DaemonSocketError::AdoptedSocketMissing { path } => {
            assert_eq!(path, scratch.join("agents.sock"));
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn adopt_refuses_a_listener_bound_to_another_path() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);
    let agents_path = socket_file_path(&directory, "agents").expect("agents path");
    let operator_path = socket_file_path(&directory, "operator").expect("operator path");
    let agents = bind_std_socket(&agents_path);
    let operator = bind_std_socket(&operator_path);

    let error = adopt_daemon_listener(
        agents,
        &directory,
        &AdoptedSocketSpec::new("operator", scratch.current_uid(), scratch.current_gid()),
    )
    .await
    .expect_err("adopt must refuse a descriptor bound to another path");

    match error {
        DaemonSocketError::AdoptedSocketPathMismatch {
            path,
            listener_path,
        } => {
            assert_eq!(path, operator_path);
            assert_eq!(listener_path.as_deref(), Some(agents_path.as_path()));
        }
        other => panic!("unexpected error: {other}"),
    }
    drop(operator);
    assert!(
        fs::symlink_metadata(&agents_path).is_ok() && fs::symlink_metadata(&operator_path).is_ok(),
        "adopt must not remove either socket file"
    );
}

// --- descriptor kind of the adopted socket (A1) ----------------------------

/// A raw socket of the requested kind, owned by this test.
///
/// `adopt_daemon_listener` takes a `StdUnixListener`, so a descriptor that is not
/// a listening stream can only be handed in through `FromRawFd`. The adoption
/// path decides on `SO_TYPE` and `SO_ACCEPTCONN` before it touches the
/// descriptor in any other way, and a refused descriptor is only closed, never
/// accepted on.
#[expect(
    unsafe_code,
    reason = "libc FFI: `socket` and `FromRawFd` are the only way to hand a \
              non-listening descriptor to the adoption path this test must refuse"
)]
fn raw_socket(socket_type: libc::c_int) -> StdUnixListener {
    // SAFETY: `socket` has no preconditions but the constants it is given, and
    // the returned descriptor is owned by the returned listener.
    let descriptor = unsafe { libc::socket(libc::AF_UNIX, socket_type, 0) };
    assert!(descriptor >= 0, "create a raw unix socket");
    // SAFETY: `descriptor` is a fresh unix socket this test owns; moving it into
    // `StdUnixListener` makes the listener close it exactly once.
    unsafe { StdUnixListener::from_raw_fd(descriptor) }
}

#[tokio::test]
async fn adopt_refuses_a_descriptor_that_is_not_a_stream_socket() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);

    let error = adopt_daemon_listener(
        raw_socket(libc::SOCK_DGRAM),
        &directory,
        &adopted_spec(&scratch),
    )
    .await
    .expect_err("adopt must refuse a datagram descriptor");

    match error {
        DaemonSocketError::AdoptedSocketNotStream { path, socket_type } => {
            assert_eq!(path, scratch.join("agents.sock"));
            assert_eq!(socket_type, libc::SOCK_DGRAM);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        scratch.entries(),
        Vec::<PathBuf>::new(),
        "a refused descriptor must not create a socket file"
    );
}

#[tokio::test]
async fn adopt_refuses_a_stream_socket_that_is_not_listening() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);

    let error = adopt_daemon_listener(
        raw_socket(libc::SOCK_STREAM),
        &directory,
        &adopted_spec(&scratch),
    )
    .await
    .expect_err("adopt must refuse a stream socket that is not listening");

    match error {
        DaemonSocketError::AdoptedSocketNotListening { path } => {
            assert_eq!(path, scratch.join("agents.sock"));
        }
        other => panic!("unexpected error: {other}"),
    }
}

// --- the descriptors systemd passed in (C10) -------------------------------

const PID: u32 = 4242;

fn parse_inherited(
    descriptors: Option<&str>,
    pid: Option<&str>,
    names: Option<&str>,
) -> Result<InheritedSockets, DaemonSocketError> {
    InheritedSockets::parse(descriptors, pid, names, PID)
}

#[test]
fn inherited_sockets_are_selected_by_their_systemd_name() {
    let sockets = parse_inherited(Some("2"), Some("4242"), Some("operator:agent"))
        .expect("two named descriptors");

    assert_eq!(
        sockets.names(),
        ["operator".to_string(), "agent".to_string()]
    );
    assert_eq!(sockets.descriptor("operator").expect("operator"), 3);
    assert_eq!(sockets.descriptor("agent").expect("agent"), 4);
}

#[test]
fn inherited_sockets_refuse_a_listen_pid_that_is_another_process() {
    let error = parse_inherited(Some("1"), Some("1"), Some("agent"))
        .expect_err("a descriptor set of another process must be refused");

    match error {
        DaemonSocketError::ListenPidMismatch {
            listen_pid,
            process_pid,
        } => {
            assert_eq!(listen_pid, 1);
            assert_eq!(process_pid, PID);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn inherited_sockets_refuse_a_missing_or_invalid_listen_pid() {
    for pid in [None, Some(""), Some("not-a-pid"), Some("-1")] {
        let error = parse_inherited(Some("1"), pid, Some("agent"))
            .expect_err("a listener set without a usable LISTEN_PID must be refused");
        assert!(
            matches!(error, DaemonSocketError::ListenPidInvalid { .. }),
            "{pid:?} gave {error}"
        );
    }
}

#[test]
fn inherited_sockets_refuse_a_listen_pid_that_is_not_plain_digits() {
    // systemd writes the pid as decimal digits. A sign, padding or any other byte
    // means the value was not written by systemd, so it is not this process's set.
    for pid in ["+4242", " 4242", "4242 ", "0x1092", "4242\n", "٤٢٤٢"] {
        let error = parse_inherited(Some("1"), Some(pid), Some("agent"))
            .expect_err("only ASCII digits can be a pid");
        assert!(
            matches!(error, DaemonSocketError::ListenPidInvalid { .. }),
            "{pid:?} gave {error}"
        );
    }
}

/// Descriptors the kernel allocated, owned outright by this test.
///
/// Fixed high numbers are not reserved (`dup2` to them fails under a low
/// `RLIMIT_NOFILE`), and nothing else in a nextest process opens descriptors
/// concurrently, so the number of a closed descriptor is not reused between the
/// close and the check.
fn owned_scratch_descriptor(path: &Path) -> (std::os::unix::io::OwnedFd, RawFd) {
    let file = fs::File::create(path).expect("open a scratch descriptor");
    let number = file.as_raw_fd();
    (std::os::unix::io::OwnedFd::from(file), number)
}

#[test]
fn inherited_descriptors_are_closed_except_the_kept_ones_and_marked_close_on_exec() {
    let scratch = ScratchDirectory::create();
    let (agent, agent_number) = owned_scratch_descriptor(&scratch.join("agent-fd"));
    let (operator, operator_number) = owned_scratch_descriptor(&scratch.join("operator-fd"));
    let (other, other_number) = owned_scratch_descriptor(&scratch.join("other-fd"));

    let kept = prepare_inherited_fds(
        vec![agent, operator, other],
        &[agent_number, operator_number],
    )
    .expect("prepare the inherited descriptors");

    let kept_numbers: Vec<RawFd> = kept.iter().map(|fd| fd.as_raw_fd()).collect();
    assert_eq!(kept_numbers.len(), 2, "both channels are kept");
    for number in [&agent_number, &operator_number] {
        assert!(kept_numbers.contains(number), "channel {number} is kept");
        assert!(
            is_close_on_exec(*number),
            "a listener the daemon keeps must not leak into an exec'd child"
        );
    }
    assert!(
        !descriptor_is_open(other_number),
        "an unclaimed descriptor is closed instead of left open"
    );
    drop(kept);
}

#[test]
fn the_activation_variables_are_cleared_and_nothing_else_is() {
    // The rule is checked on a map instead of the process environment: mutating the
    // environment while other tests run is unsafe, and what matters is which names
    // are removed.
    let mut environment: BTreeSet<&str> = BTreeSet::from([
        "LISTEN_PID",
        "LISTEN_FDS",
        "LISTEN_FDNAMES",
        "PATH",
        "DBFLUX_TRACE",
    ]);

    clear_activation_variables(|name| {
        environment.remove(name);
    });

    assert_eq!(
        environment,
        BTreeSet::from(["PATH", "DBFLUX_TRACE"]),
        "the three activation variables are cleared and every other variable is kept"
    );
}

#[test]
fn the_activation_variable_names_are_the_ones_systemd_sets() {
    assert_eq!(
        ACTIVATION_VARIABLES,
        ["LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"]
    );
}

#[test]
fn transient_accept_failures_are_retried_and_others_are_not() {
    let transient = [
        libc::ECONNABORTED,
        libc::EINTR,
        libc::EMFILE,
        libc::ENFILE,
        libc::ENOBUFS,
        libc::ENOMEM,
    ];
    for code in transient {
        let error = accept_failure(code);
        assert!(
            error.is_transient_accept(),
            "errno {code} is a transient accept failure"
        );
    }

    let permanent = [libc::EBADF, libc::ENOTSOCK, libc::EACCES, libc::EINVAL];
    for code in permanent {
        let error = accept_failure(code);
        assert!(
            !error.is_transient_accept(),
            "errno {code} must stop the accept loop"
        );
    }

    // A failure that is not an accept at all is never transient.
    assert!(
        !DaemonSocketError::AdoptedSocketMissing {
            path: PathBuf::from("/run/dbflux/agent.sock")
        }
        .is_transient_accept()
    );
}

#[test]
fn a_group_name_resolves_to_its_gid_and_an_unknown_one_is_refused() {
    // The positive case uses a group this host actually names: gid 0 is `root` on
    // Linux but `wheel` on macOS, so the name is resolved from the process's own
    // primary group instead of being assumed.
    let (primary_name, primary_gid) = primary_group_name_and_gid();
    assert_eq!(
        resolve_group_gid(&primary_name).expect("the process's primary group exists"),
        primary_gid
    );

    let error = resolve_group_gid("dbflux-group-that-does-not-exist")
        .expect_err("an unknown group must be refused at startup");
    match error {
        DaemonSocketError::UnknownGroup { name } => {
            assert_eq!(name, "dbflux-group-that-does-not-exist");
        }
        other => panic!("unexpected error: {other}"),
    }
}

/// The name and number of the process's primary group, as this host resolves it.
fn primary_group_name_and_gid() -> (String, u32) {
    // SAFETY: `getgid` only reads the process's primary group id.
    #[expect(
        unsafe_code,
        reason = "libc FFI: `getgid` reads the process's primary group id"
    )]
    let gid = unsafe { libc::getgid() };
    // SAFETY: `getgrgid` returns a pointer into the NSS storage libc owns; the
    // name is copied out immediately, before any other group call can replace
    // the entry.
    #[expect(
        unsafe_code,
        reason = "libc FFI: `getgrgid` returns the group entry NSS storage owns; the name is \
                  copied out before another group lookup can replace it"
    )]
    let entry = unsafe { libc::getgrgid(gid) };
    assert!(!entry.is_null(), "the primary group of this process exists");
    // SAFETY: `entry` is non-null and `gr_name` is the entry's own name pointer.
    #[expect(
        unsafe_code,
        reason = "libc FFI: reading `gr_name` from the non-null entry `getgrgid` returned"
    )]
    let name = unsafe { std::ffi::CStr::from_ptr((*entry).gr_name) }
        .to_string_lossy()
        .into_owned();
    (name, gid)
}

#[test]
fn inherited_sockets_refuse_a_missing_agent_descriptor() {
    let sockets =
        parse_inherited(Some("1"), Some("4242"), Some("operator")).expect("one named descriptor");

    let error = sockets
        .descriptor(AGENT_SOCKET_NAME)
        .expect_err("nothing is named agent");

    match error {
        DaemonSocketError::InheritedSocketMissing { name } => assert_eq!(name, AGENT_SOCKET_NAME),
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn inherited_sockets_refuse_unnamed_descriptors() {
    for names in [None, Some("")] {
        let error = parse_inherited(Some("1"), Some("4242"), names)
            .expect_err("a descriptor without a name cannot be selected");
        assert!(
            matches!(error, DaemonSocketError::ListenFdNamesMissing),
            "{names:?} gave {error}"
        );
    }
}

#[test]
fn inherited_sockets_refuse_a_missing_or_invalid_descriptor_count() {
    for descriptors in [None, Some(""), Some("0"), Some("two")] {
        let error = parse_inherited(descriptors, Some("4242"), Some("agent"))
            .expect_err("a listener set without usable LISTEN_FDS must be refused");
        assert!(
            matches!(error, DaemonSocketError::ListenFdsInvalid { .. }),
            "{descriptors:?} gave {error}"
        );
    }
}

#[test]
fn inherited_sockets_refuse_names_that_do_not_match_the_descriptor_count() {
    let error = parse_inherited(Some("2"), Some("4242"), Some("agent"))
        .expect_err("one name cannot cover two descriptors");

    match error {
        DaemonSocketError::ListenFdNamesMismatch { descriptors, names } => {
            assert_eq!(descriptors, 2);
            assert_eq!(names, 1);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn inherited_sockets_refuse_a_name_that_appears_twice() {
    let error = parse_inherited(Some("2"), Some("4242"), Some("agent:agent"))
        .expect_err("a name that appears twice does not select one descriptor");

    match error {
        DaemonSocketError::DuplicateInheritedSocketName { name } => assert_eq!(name, "agent"),
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn inherited_sockets_refuse_an_empty_name() {
    let error = parse_inherited(Some("2"), Some("4242"), Some("agent:"))
        .expect_err("an empty name cannot be selected");

    match error {
        DaemonSocketError::InvalidInheritedSocketName { name } => assert_eq!(name, ""),
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn the_process_uid_is_the_owner_of_what_it_creates() {
    let scratch = ScratchDirectory::create();

    assert_eq!(current_uid(), scratch.current_uid());
}

// --- peer credentials (C2', C6) --------------------------------------------

#[tokio::test]
async fn allowlisted_peer_is_accepted_and_round_trips_a_frame() {
    let fixture = SocketFixture::start().await;

    let client = connect_daemon_socket(fixture.socket_path(), fixture.uid)
        .await
        .expect("connect to the daemon socket");
    let peer = authorized_peer(
        fixture
            .listener
            .accept_authorized(&fixture.policy)
            .await
            .expect("an allowlisted peer must be accepted"),
    );
    assert_eq!(peer.uid(), fixture.uid);

    let client = client.into_std().expect("client into std stream");
    let server = peer
        .into_stream()
        .into_std()
        .expect("accepted stream into std stream");
    framing::send_msg(&client, &"ping".to_string()).expect("send a frame to the daemon");
    let received: String = framing::recv_msg(&server).expect("receive the frame");
    assert_eq!(received, "ping");
    framing::send_msg(&server, &"pong".to_string()).expect("send a frame to the client");
    let reply: String = framing::recv_msg(&client).expect("receive the reply");
    assert_eq!(reply, "pong");
}

#[tokio::test]
async fn peer_outside_the_allowlist_is_refused_and_dropped() {
    let fixture = SocketFixture::start().await;

    let client = connect_daemon_socket(fixture.socket_path(), fixture.uid)
        .await
        .expect("connect to the daemon socket");
    let denying = denying_policy_for(fixture.uid);

    let outcome = fixture
        .listener
        .accept_authorized(&denying)
        .await
        .expect("refusing a peer is not an accept failure");

    let refusal = refused_peer(outcome);
    assert_eq!(refusal.socket_path(), fixture.socket_path());
    assert_eq!(refusal.peer_uid(), fixture.uid);
    assert!(!refusal.allowed_uids().contains(&fixture.uid));

    // The refused stream is dropped before any frame is read, so the client sees
    // end of stream instead of a readable connection.
    let mut client = client.into_std().expect("client into std stream");
    let mut buffer = [0u8; 8];
    assert_eq!(
        client.read(&mut buffer).expect("read on a closed stream"),
        0,
        "a refused peer must be closed without reading a frame"
    );
}

#[tokio::test]
async fn refused_peer_with_pending_bytes_gets_a_connection_reset() {
    let fixture = SocketFixture::start().await;

    let client = connect_daemon_socket(fixture.socket_path(), fixture.uid)
        .await
        .expect("connect to the daemon socket");
    let mut client = client.into_std().expect("client into std stream");
    framing::send_msg(&client, &"ping".to_string())
        .expect("send a frame the daemon must never read");

    let outcome = fixture
        .listener
        .accept_authorized(&denying_policy_for(fixture.uid))
        .await
        .expect("refusing a peer is not an accept failure");
    let refusal = refused_peer(outcome);
    assert_eq!(refusal.peer_uid(), fixture.uid);

    // Unread bytes plus a close end the connection. Linux resets a stream that is
    // closed while it still holds unread bytes — proof the daemon read nothing
    // before dropping the peer. Other unixes (macOS among them) can deliver a
    // clean end of stream instead, which still proves the connection closed
    // without a frame ever being answered.
    let mut buffer = [0u8; 8];
    #[cfg(target_os = "linux")]
    {
        let error = client
            .read(&mut buffer)
            .expect_err("a dropped peer with pending bytes must reset the connection");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    }
    #[cfg(not(target_os = "linux"))]
    {
        match client.read(&mut buffer) {
            Ok(0) => {}
            Err(error) if error.kind() == io::ErrorKind::ConnectionReset => {}
            other => panic!("the connection must close without exposing a stream: {other:?}"),
        }
    }
}

#[tokio::test]
async fn client_refuses_a_server_with_a_different_uid() {
    let fixture = SocketFixture::start().await;
    let expected_uid = unique_other_uid(fixture.uid);

    let error = connect_daemon_socket(fixture.socket_path(), expected_uid)
        .await
        .expect_err("the client must refuse a server with another uid");

    match error {
        DaemonSocketError::ServerUidMismatch {
            path,
            expected_uid: refused_expected,
            actual_uid,
        } => {
            assert_eq!(path, fixture.socket_path());
            assert_eq!(refused_expected, expected_uid);
            assert_eq!(actual_uid, fixture.uid);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        fixture.scratch.entries(),
        vec![fixture.socket_path().to_path_buf()],
        "a refused connection must not create or remove anything"
    );
}

// --- uid to client id (C2') -------------------------------------------------

#[test]
fn identity_map_maps_each_uid_to_its_client_id() {
    let map =
        UidIdentityMap::new([(1000u32, "alpha"), (1001, "beta")]).expect("valid identity map");

    assert_eq!(map.client_id_for(1000).expect("known uid"), "alpha");
    assert_eq!(map.client_id_for(1001).expect("known uid"), "beta");
    assert_eq!(map.len(), 2);
    assert!(!map.is_empty());
}

#[test]
fn identity_map_rejects_a_duplicate_uid() {
    let error = UidIdentityMap::new([(1000u32, "alpha"), (1000, "beta")])
        .expect_err("two client ids for one uid must be refused");

    match error {
        DaemonSocketError::DuplicateUid { uid } => assert_eq!(uid, 1000),
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn identity_map_rejects_a_duplicate_client_id() {
    let error = UidIdentityMap::new([(1000u32, "alpha"), (1001, "alpha")])
        .expect_err("one client id for two uids must be refused");

    match error {
        DaemonSocketError::DuplicateClientId { client_id } => assert_eq!(client_id, "alpha"),
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn identity_map_refuses_a_client_id_with_inner_whitespace() {
    // A client id is a name the daemon logs and audits. Whitespace inside it makes
    // one identity read as two, so it is refused like an empty one.
    for client_id in ["agent one", "agent\ttwo", "agent\u{a0}three", "agent\nfour"] {
        let error = UidIdentityMap::new([(1000u32, client_id)])
            .expect_err("whitespace inside a client id is refused");
        assert!(
            matches!(error, DaemonSocketError::InvalidClientId { .. }),
            "{client_id:?} gave {error}"
        );
    }

    // A plain name still registers, and a hyphen is not whitespace.
    let map = UidIdentityMap::new([(1000u32, "agent-one")]).expect("a valid client id");
    assert_eq!(map.client_id_for(1000).expect("known uid"), "agent-one");
}

#[test]
fn identity_map_refuses_empty_and_whitespace_client_ids() {
    for client_id in ["", " alpha", "alpha ", "alpha\n", "\talpha", "al pha\t"] {
        let error = UidIdentityMap::new([(1000u32, client_id)])
            .expect_err("an empty or padded client id must be refused");
        match error {
            DaemonSocketError::InvalidClientId {
                client_id: refused,
                problem,
            } => {
                assert_eq!(refused, client_id);
                assert!(!problem.is_empty());
            }
            other => panic!("unexpected error for '{client_id}': {other}"),
        }
    }
}

#[test]
fn identity_map_registration_refuses_a_second_client_for_the_same_uid() {
    let mut map = UidIdentityMap::new([(1000u32, "alpha")]).expect("valid identity map");

    let error = map
        .register(1000, "beta")
        .expect_err("registration must refuse a second id for one uid");

    match error {
        DaemonSocketError::DuplicateUid { uid } => assert_eq!(uid, 1000),
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(map.client_id_for(1000).expect("known uid"), "alpha");
    assert_eq!(
        map.len(),
        1,
        "a refused registration must not change the map"
    );
}

#[test]
fn identity_map_registration_refuses_an_invalid_id_and_keeps_the_map() {
    let mut map = UidIdentityMap::new([(1000u32, "alpha")]).expect("valid identity map");

    let error = map
        .register(1001, " beta")
        .expect_err("registration must refuse a padded client id");
    match error {
        DaemonSocketError::InvalidClientId { client_id, .. } => assert_eq!(client_id, " beta"),
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        map.len(),
        1,
        "a refused registration must not change the map"
    );
    assert!(
        map.client_id_for(1001).is_err(),
        "a refused registration must not add the uid"
    );

    let error = map
        .register(1001, "alpha")
        .expect_err("registration must refuse an id another uid already owns");
    match error {
        DaemonSocketError::DuplicateClientId { client_id } => assert_eq!(client_id, "alpha"),
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(
        map.len(),
        1,
        "a refused registration must not change the map"
    );
    assert!(map.client_id_for(1001).is_err());
}

#[test]
fn identity_map_lookup_of_an_unknown_uid_fails() {
    let map = UidIdentityMap::new([(1000u32, "alpha")]).expect("valid identity map");

    let error = map
        .client_id_for(4242)
        .expect_err("an unknown uid has no client id");

    match error {
        DaemonSocketError::UnknownUid { uid } => assert_eq!(uid, 4242),
        other => panic!("unexpected error: {other}"),
    }
}

// ---------------------------------------------------------------------------
// The operator socket (T6, C10')
// ---------------------------------------------------------------------------

fn operator_spec(scratch: &ScratchDirectory) -> AdoptedSocketSpec {
    AdoptedSocketSpec::new("operator", scratch.current_uid(), scratch.current_gid())
}

#[test]
fn the_operator_socket_lands_beside_the_agent_socket_in_the_checked_directory() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);

    let agent = socket_file_path(&directory, "agents").expect("agent socket path");
    let operator = socket_file_path(&directory, "operator").expect("operator socket path");

    assert_eq!(
        agent.file_name(),
        Some(std::ffi::OsStr::new("agents.sock")),
        "the agent socket keeps its name"
    );
    assert_eq!(
        operator.file_name(),
        Some(std::ffi::OsStr::new("operator.sock")),
        "the operator socket is its own file"
    );
    assert_eq!(
        agent.parent(),
        operator.parent(),
        "both channels live in the one checked directory"
    );
}

#[tokio::test]
async fn adopt_accepts_the_operator_socket_with_its_own_name() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "operator").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let listener = adopt_daemon_listener(inherited, &directory, &operator_spec(&scratch))
        .await
        .expect("adopt the operator socket");

    assert_eq!(listener.socket_path(), socket_path);
    assert!(
        matches!(
            listener.remove_bound_socket(),
            Ok(false) // an adopted socket belongs to the unit
        ),
        "the daemon never removes a socket it adopted"
    );
}

#[tokio::test]
async fn adopt_refuses_an_operator_socket_owned_by_another_uid() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let gid = scratch.current_gid();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "operator").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let error = adopt_daemon_listener(
        inherited,
        &directory,
        &AdoptedSocketSpec::new("operator", unique_other_uid(uid), gid),
    )
    .await
    .expect_err("the operator socket must be the daemon's own");

    match error {
        DaemonSocketError::AdoptedSocketOwnerMismatch {
            path, actual_uid, ..
        } => {
            assert_eq!(path, socket_path, "the refusal names operator.sock");
            assert_eq!(actual_uid, uid);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn adopt_refuses_an_operator_socket_in_another_group() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let foreign_gid = unique_other_uid(scratch.current_gid());
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "operator").expect("socket path");
    let inherited = bind_std_socket(&socket_path);

    let error = adopt_daemon_listener(
        inherited,
        &directory,
        &AdoptedSocketSpec::new("operator", uid, foreign_gid),
    )
    .await
    .expect_err("the operator socket must carry its dedicated group");

    match error {
        DaemonSocketError::AdoptedSocketGroupMismatch { path, .. } => {
            assert_eq!(path, socket_path, "the refusal names operator.sock");
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn adopt_refuses_an_operator_socket_with_another_mode() {
    let scratch = ScratchDirectory::create();
    let directory = verified_directory(&scratch);
    let socket_path = socket_file_path(&directory, "operator").expect("socket path");
    let inherited = bind_std_socket(&socket_path);
    set_mode(&socket_path, 0o666);

    let error = adopt_daemon_listener(inherited, &directory, &operator_spec(&scratch))
        .await
        .expect_err("the operator socket must be 0660");

    match error {
        DaemonSocketError::AdoptedSocketModeMismatch {
            path, actual_mode, ..
        } => {
            assert_eq!(path, socket_path, "the refusal names operator.sock");
            assert_eq!(actual_mode, 0o666);
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn inherited_sockets_refuse_a_missing_operator_descriptor() {
    let sockets =
        parse_inherited(Some("1"), Some("4242"), Some("agent")).expect("one named descriptor");

    let error = sockets
        .descriptor(OPERATOR_SOCKET_NAME)
        .expect_err("nothing is named operator");

    match error {
        DaemonSocketError::InheritedSocketMissing { name } => {
            assert_eq!(name, OPERATOR_SOCKET_NAME)
        }
        other => panic!("unexpected error: {other}"),
    }
}

#[test]
fn a_uid_policy_allows_exactly_its_own_uids() {
    let allowed = 4242u32;

    let policy = PeerPolicy::from_uids([allowed]);

    let refusal = policy
        .authorize(Path::new("/run/dbflux/operator.sock"), allowed + 1)
        .expect_err("a uid outside the allowlist is refused");
    assert_eq!(refusal.peer_uid(), allowed + 1);
    policy
        .authorize(Path::new("/run/dbflux/operator.sock"), allowed)
        .expect("the allowlisted uid is the operator");
}

/// A socket whose credentials cannot be read is one connection that is dropped,
/// not a reason to stop accepting: the next peer is still served.
#[tokio::test]
async fn a_failed_peer_credential_read_drops_that_connection_and_accepting_continues() {
    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect("bind the agent socket");

    let unlucky = connect_daemon_socket(listener.socket_path(), uid)
        .await
        .expect("connect the peer whose credentials fail");
    let lucky = connect_daemon_socket(listener.socket_path(), uid)
        .await
        .expect("connect the next peer");

    let reads = std::sync::atomic::AtomicUsize::new(0);
    let outcome = listener
        .accept_authorized_with(&peer_policy_for(uid), |stream| {
            if reads.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(io::Error::from_raw_os_error(libc::ENOTCONN))
            } else {
                stream.peer_cred().map(|credentials| credentials.uid())
            }
        })
        .await
        .expect("one unreadable peer must not fail the accept");

    assert_eq!(reads.load(Ordering::SeqCst), 2, "both peers were looked at");
    assert_eq!(authorized_peer(outcome).uid(), uid);
    drop((unlucky, lucky));
}

/// A forwarder drops the connections it queued while the daemon was starting.
/// The daemon passes over them and serves the one that is still open.
#[tokio::test]
async fn a_connection_dropped_before_it_was_accepted_is_passed_over() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let scratch = ScratchDirectory::create();
    let uid = scratch.current_uid();
    let directory = verified_directory(&scratch);
    let listener = bind_daemon_listener(&directory, &DaemonSocketOptions::new("agents", uid))
        .await
        .expect("bind the agent socket");
    for _ in 0..3 {
        drop(
            connect_daemon_socket(listener.socket_path(), uid)
                .await
                .expect("connect a peer that gives up"),
        );
    }
    let mut spoke_and_left = connect_daemon_socket(listener.socket_path(), uid)
        .await
        .expect("connect a peer that writes and leaves");
    spoke_and_left.write_all(b"a").await.expect("write");
    drop(spoke_and_left);
    let mut waiting = connect_daemon_socket(listener.socket_path(), uid)
        .await
        .expect("connect the peer that waits");
    let policy = peer_policy_for(uid);

    let first = listener.accept_authorized(&policy).await.expect("accept");
    let second = listener.accept_authorized(&policy).await.expect("accept");

    let mut read = Vec::new();
    authorized_peer(first)
        .into_stream()
        .read_to_end(&mut read)
        .await
        .expect("read");
    assert_eq!(read, b"a", "what a peer wrote is still served");
    waiting.write_all(b"b").await.expect("write");
    let mut byte = [0u8; 1];
    authorized_peer(second)
        .into_stream()
        .read_exact(&mut byte)
        .await
        .expect("read");
    assert_eq!(&byte, b"b", "the open connection is the next one");
}

#[test]
fn inherited_sockets_refuse_a_padded_or_signed_descriptor_count() {
    for descriptors in [" 2", "2 ", "+2", "99999999999999999999999"] {
        let error = parse_inherited(Some(descriptors), Some("4242"), Some("agent:operator"))
            .expect_err("only systemd's plain decimal is accepted");
        assert!(
            matches!(error, DaemonSocketError::ListenFdsInvalid { .. }),
            "{descriptors:?}"
        );
    }
}

#[test]
fn a_durable_copy_reply_has_no_warning_field_and_an_old_reply_still_parses() {
    let durable = serde_json::to_value(OperatorReply::ProfileCopied {
        profile_id: "p-1".to_string(),
        warning: None,
    })
    .expect("serialize the reply");
    assert_eq!(
        durable,
        serde_json::json!({"type": "profile_copied", "profile_id": "p-1"}),
        "a client that predates the warning sees the reply it always saw"
    );

    let old: OperatorReply =
        serde_json::from_str(r#"{"type":"profile_copied","profile_id":"p-1"}"#)
            .expect("a reply without the field parses");
    assert!(matches!(
        old,
        OperatorReply::ProfileCopied { warning: None, .. }
    ));

    let warned = serde_json::to_value(OperatorReply::ProfileCopied {
        profile_id: "p-1".to_string(),
        warning: Some("may not survive a crash".to_string()),
    })
    .expect("serialize the reply");
    assert_eq!(warned["warning"], "may not survive a crash");
}

#[test]
fn an_old_client_enum_ignores_the_copy_warning() {
    #[derive(Debug, serde::Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum OldReply {
        ProfileCopied { profile_id: String },
    }

    let warned = serde_json::to_string(&OperatorReply::ProfileCopied {
        profile_id: "p-1".to_string(),
        warning: Some("may not survive a crash".to_string()),
    })
    .expect("serialize the reply");

    let old: OldReply = serde_json::from_str(&warned).expect("an old client parses a new reply");
    let OldReply::ProfileCopied { profile_id } = old;
    assert_eq!(profile_id, "p-1");
}
