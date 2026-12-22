//! What the daemon does with the files a copy carried: where it writes them,
//! who can read them, when they go, and what it refuses to trust.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::sync::Arc;

use dbflux_core::{
    CarriedFileKind, ConnectionProfile, DbConfig, EgressFailure, StreamDialer, TransportKind,
    ValueRef,
};
use secrecy::SecretString;

use super::local_path::{DaemonDirectories, check_ancestors, validate_server_local};
use super::{CarriedContent, CarriedRoot, DirectDialer, LeasedDialer};
use crate::store::{Argon2Params, Passphrase, SecretStoreHandle, Store};

const CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----\nMIIBplanted\n-----END CERTIFICATE-----\n";
const PRIVATE_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIIEplanted\n-----END PRIVATE KEY-----\n";

fn mode_of(path: &std::path::Path) -> u32 {
    std::fs::metadata(path).expect("metadata").mode() & 0o7777
}

/// A root the way the unit's tmpfiles declaration makes it: owned by this
/// user, mode 0700.
fn private_directory(path: &std::path::Path) {
    std::fs::create_dir(path).expect("create the carried directory");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).expect("make it 0700");
}

fn root() -> (CarriedRoot, tempfile::TempDir) {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let directory = scratch.path().join("carried");
    private_directory(&directory);
    (CarriedRoot::at(directory), scratch)
}

fn passphrase() -> Passphrase {
    Passphrase::new(b"a passphrase for the carried tests".to_vec())
}

fn unlocked_store(scratch: &std::path::Path) -> SecretStoreHandle {
    let path = scratch.join("store.bin");
    Store::init(&path, &passphrase(), &Argon2Params::new(8, 1, 1)).expect("initialize the store");
    let handle = SecretStoreHandle::open(path);
    handle.unlock(&passphrase()).expect("unlock");
    handle
}

fn referencing(kinds: &[CarriedFileKind]) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("carried", DbConfig::default_postgres());
    for kind in kinds {
        profile.value_refs.insert(
            kind.secret_name().to_string(),
            ValueRef::Secret {
                provider: crate::store::STORE_PROVIDER_ID.to_string(),
                locator: format!("{}/{}", profile.id, kind.secret_name()),
                json_key: None,
            },
        );
    }
    profile
}

#[test]
fn materialized_files_are_0600_in_a_0700_directory_inside_a_0700_root() {
    let (root, _scratch) = root();

    let files = root
        .materialize(&[
            (CarriedFileKind::TlsRootCa, CERTIFICATE),
            (CarriedFileKind::TlsClientKey, PRIVATE_KEY),
        ])
        .expect("materialize");

    assert_eq!(mode_of(root.directory()), 0o700);
    assert_eq!(mode_of(files.directory()), 0o700);
    assert_eq!(
        files.directory().parent().expect("parent"),
        root.directory()
    );
    for (kind, path) in files.paths() {
        assert_eq!(mode_of(path), 0o600, "{kind:?}");
    }
    let (_, ca_path) = &files.paths()[0];
    assert_eq!(std::fs::read_to_string(ca_path).expect("read"), CERTIFICATE);
}

#[test]
fn the_files_and_their_directory_are_removed_when_the_connection_drops_them() {
    let (root, _scratch) = root();
    let files = root
        .materialize(&[(CarriedFileKind::TlsRootCa, CERTIFICATE)])
        .expect("materialize");
    let directory = files.directory().to_path_buf();
    assert!(directory.exists());

    drop(files);

    assert!(!directory.exists(), "the connection's files are gone");
    assert!(root.directory().exists(), "the root stays");
}

#[test]
fn every_connection_gets_its_own_directory() {
    let (root, _scratch) = root();
    let first = root
        .materialize(&[(CarriedFileKind::TlsRootCa, CERTIFICATE)])
        .expect("first");
    let second = root
        .materialize(&[(CarriedFileKind::TlsRootCa, CERTIFICATE)])
        .expect("second");

    assert_ne!(first.directory(), second.directory());
    drop(first);
    assert!(second.directory().exists(), "one drop leaves the other");
}

#[test]
fn starting_the_daemon_removes_what_an_earlier_run_left_and_never_follows_a_link() {
    let (root, scratch) = root();
    let leftover = root
        .materialize(&[(CarriedFileKind::TlsClientKey, PRIVATE_KEY)])
        .expect("materialize");
    let leftover_directory = leftover.directory().to_path_buf();
    std::mem::forget(leftover);
    let outside = scratch.path().join("outside");
    std::fs::create_dir(&outside).expect("outside directory");
    std::fs::write(outside.join("precious"), "keep").expect("write");
    symlink(&outside, root.directory().join("planted-link")).expect("symlink");
    std::fs::write(root.directory().join("stray-file"), "x").expect("stray file");

    let removed = root.sweep_stale().expect("sweep");

    assert_eq!(removed, 3);
    assert!(!leftover_directory.exists());
    assert_eq!(
        std::fs::read_dir(root.directory()).expect("list").count(),
        0
    );
    assert_eq!(
        std::fs::read_to_string(outside.join("precious")).expect("still there"),
        "keep",
        "a link is removed, never followed"
    );
}

#[test]
fn a_missing_directory_is_refused_and_nothing_is_created_for_it() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let directory = scratch.path().join("carried");
    let root = CarriedRoot::at(directory.clone());

    let reason = root
        .materialize(&[(CarriedFileKind::TlsClientKey, PRIVATE_KEY)])
        .expect_err("a missing directory is refused");

    assert!(reason.contains("does not exist"), "{reason}");
    assert!(
        reason.contains(&directory.display().to_string()),
        "{reason}"
    );
    assert!(!directory.exists(), "the daemon never creates it");
    assert_eq!(
        std::fs::read_dir(scratch.path()).expect("list").count(),
        0,
        "nothing is written beside it either"
    );
    assert!(root.sweep_stale().is_err(), "the startup sweep reports it");
}

#[test]
fn a_directory_open_to_group_or_others_is_refused_and_left_as_it_is() {
    for mode in [0o750, 0o770, 0o705, 0o755, 0o777] {
        let (root, _scratch) = root();
        std::fs::set_permissions(root.directory(), std::fs::Permissions::from_mode(mode))
            .expect("loosen");

        let reason = root
            .materialize(&[(CarriedFileKind::TlsClientKey, PRIVATE_KEY)])
            .expect_err("a loose directory is refused");

        assert!(
            reason.contains("accessible to group or others"),
            "{mode:o}: {reason}"
        );
        assert_eq!(
            mode_of(root.directory()),
            mode,
            "it is not tightened for us"
        );
        assert_eq!(
            std::fs::read_dir(root.directory()).expect("list").count(),
            0,
            "{mode:o}: nothing was written"
        );
        assert!(root.sweep_stale().is_err());
    }
}

#[test]
fn a_directory_owned_by_another_user_is_refused() {
    if dbflux_ipc::daemon_socket::current_uid() == 0 {
        return;
    }
    let root = CarriedRoot::at(std::path::PathBuf::from("/usr"));

    let reason = root
        .materialize(&[(CarriedFileKind::TlsClientKey, PRIVATE_KEY)])
        .expect_err("a directory of root is not ours");

    assert!(
        reason.contains("not a directory owned by the daemon's user"),
        "{reason}"
    );
}

#[test]
fn a_root_that_is_a_link_is_not_ours_and_is_refused() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let elsewhere = scratch.path().join("elsewhere");
    private_directory(&elsewhere);
    let link = scratch.path().join("carried");
    symlink(&elsewhere, &link).expect("symlink");
    let root = CarriedRoot::at(link);

    let sweep = root.sweep_stale().expect_err("a link is refused");
    let write = root
        .materialize(&[(CarriedFileKind::TlsClientKey, PRIVATE_KEY)])
        .expect_err("a link is refused");

    for reason in [sweep, write] {
        assert!(
            reason.contains("not a directory owned by the daemon"),
            "{reason}"
        );
    }
    assert_eq!(std::fs::read_dir(&elsewhere).expect("list").count(), 0);
}

#[test]
fn a_profile_that_references_nothing_reads_nothing_even_from_a_locked_store() {
    let scratch = tempfile::tempdir().expect("scratch");
    let locked = SecretStoreHandle::open(scratch.path().join("store.bin"));

    let content = CarriedContent::load(&locked, &referencing(&[])).expect("nothing to read");

    assert!(content.ssh_private_key.is_none());
}

#[test]
fn a_referenced_file_in_a_locked_store_refuses_with_the_unlock_guidance() {
    let scratch = tempfile::tempdir().expect("scratch");
    let path = scratch.path().join("store.bin");
    Store::init(&path, &passphrase(), &Argon2Params::new(8, 1, 1)).expect("initialize");
    let locked = SecretStoreHandle::open(path);

    let failure = CarriedContent::load(&locked, &referencing(&[CarriedFileKind::TlsRootCa]))
        .err()
        .expect("a locked store refuses");

    assert!(
        matches!(failure, EgressFailure::SecretsLocked(_)),
        "{failure}"
    );
}

#[test]
fn a_referenced_file_the_store_lost_is_refused_naming_it() {
    let scratch = tempfile::tempdir().expect("scratch");
    let store = unlocked_store(scratch.path());

    let failure = CarriedContent::load(&store, &referencing(&[CarriedFileKind::TlsClientCert]))
        .err()
        .expect("a missing entry refuses");

    assert!(
        matches!(&failure, EgressFailure::Failed(reason) if reason.contains("tls_client_cert")),
        "{failure}"
    );
}

#[test]
fn prepare_names_the_materialized_files_in_the_profile_and_keeps_them_until_dropped() {
    let (root, scratch) = root();
    let store = unlocked_store(scratch.path());
    let profile = referencing(&[CarriedFileKind::TlsRootCa, CarriedFileKind::TlsClientKey]);
    let id = profile.id.to_string();
    store
        .set(
            &id,
            "tls_root_ca",
            &SecretString::from(CERTIFICATE.to_string()),
        )
        .expect("store the CA");
    store
        .set(
            &id,
            "tls_client_key",
            &SecretString::from(PRIVATE_KEY.to_string()),
        )
        .expect("store the key");

    let content = CarriedContent::load(&store, &profile).expect("load");
    let (prepared, files) = content
        .prepare(&profile, &root, &Default::default())
        .expect("prepare");
    let files = files.expect("files were materialized");

    let ca_path = prepared
        .config
        .carried_file_path(CarriedFileKind::TlsRootCa)
        .expect("the CA path is set");
    assert_eq!(
        std::fs::read_to_string(&ca_path).expect("read"),
        CERTIFICATE
    );
    assert!(ca_path.starts_with(files.directory().to_str().expect("utf-8")));
    assert_eq!(
        prepared
            .config
            .carried_file_path(CarriedFileKind::TlsClientCert),
        None,
        "a kind with no content stays unset"
    );
    assert_eq!(
        profile.config.carried_file_path(CarriedFileKind::TlsRootCa),
        None,
        "the stored profile is untouched"
    );

    let directory = files.directory().to_path_buf();
    drop(files);
    assert!(!directory.exists());
}

#[test]
fn prepare_refuses_a_server_local_path_the_daemon_cannot_trust() {
    let (root, _scratch) = root();
    let mut profile = referencing(&[]);
    profile.config.set_carried_file_path(
        CarriedFileKind::TlsRootCa,
        Some("/no/such/dir/root".to_string()),
    );

    let failure = CarriedContent::default()
        .prepare(&profile, &root, &Default::default())
        .expect_err("an untrusted path is refused at connect too");

    assert!(
        matches!(&failure, EgressFailure::Unverifiable(reason)
            if reason.contains("tls_root_ca") && reason.contains("does not exist")),
        "{failure}"
    );
}

#[test]
fn prepare_changes_nothing_for_a_profile_with_no_files() {
    let (root, _scratch) = root();
    let profile = referencing(&[]);

    let (prepared, files) = CarriedContent::default()
        .prepare(&profile, &root, &Default::default())
        .expect("prepare");

    assert!(files.is_none());
    assert_eq!(prepared.config, profile.config);
}

#[test]
fn the_leased_dialer_keeps_the_files_for_as_long_as_the_connection_holds_it() {
    let (root, _scratch) = root();
    let files = root
        .materialize(&[(CarriedFileKind::TlsRootCa, CERTIFICATE)])
        .expect("materialize");
    let directory = files.directory().to_path_buf();

    let dialer: Arc<dyn StreamDialer> = Arc::new(LeasedDialer::new(None, files));
    let held_by_the_connection = Arc::clone(&dialer);
    drop(dialer);
    assert!(directory.exists(), "the connection still holds the dialer");
    assert_eq!(held_by_the_connection.route().kind, TransportKind::Direct);

    drop(held_by_the_connection);
    assert!(
        !directory.exists(),
        "closing the connection removes the files"
    );
}

#[test]
fn the_direct_dialer_connects_to_the_named_target() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
    let port = listener.local_addr().expect("address").port();

    let stream = DirectDialer.dial("127.0.0.1", port).expect("dial");

    assert!(matches!(stream, dbflux_core::ProvidedStream::Tcp(_)));
    assert!(listener.accept().is_ok());
}

#[test]
fn the_direct_dialer_names_the_failure_when_nothing_listens() {
    let free = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        listener.local_addr().expect("address").port()
    };

    let error = DirectDialer.dial("127.0.0.1", free).expect_err("refused");

    assert!(error.to_string().contains("cannot connect"), "{error}");
}

fn server_file(directory: &std::path::Path, name: &str) -> std::path::PathBuf {
    let path = directory.join(name);
    std::fs::write(&path, CERTIFICATE).expect("write the file");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("set the mode");
    path
}

fn naming_root_ca(config: DbConfig, path: &std::path::Path) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("carried", config);
    let named = path.to_str().expect("utf-8 path").to_string();
    match &mut profile.config {
        DbConfig::Postgres {
            ssl_root_cert_path, ..
        }
        | DbConfig::SqlServer {
            ssl_root_cert_path, ..
        } => *ssl_root_cert_path = Some(named),
        other => panic!("unexpected config {other:?}"),
    }
    profile
}

fn refusal_at_connect(profile: &ConnectionProfile, directories: &DaemonDirectories) -> String {
    let (root, _scratch) = root();
    match CarriedContent::default().prepare(profile, &root, directories) {
        Err(EgressFailure::Unverifiable(reason)) => reason,
        Err(other) => panic!("unexpected failure {other}"),
        Ok(_) => panic!("expected the connect to be refused"),
    }
}

#[test]
fn prepare_refuses_an_untrusted_sql_server_root_ca() {
    let profile = naming_root_ca(
        DbConfig::default_sqlserver(),
        std::path::Path::new("/no/such/dir/root-ca"),
    );

    let reason = refusal_at_connect(&profile, &Default::default());

    assert!(reason.contains("tls_root_ca"), "{reason}");
}

#[test]
fn every_materialized_file_is_named_as_pem() {
    let (root, _scratch) = root();
    let files = root
        .materialize(&[(CarriedFileKind::TlsRootCa, CERTIFICATE)])
        .expect("materialize");

    for (kind, path) in files.paths() {
        assert_eq!(
            path.extension().and_then(|extension| extension.to_str()),
            Some("pem"),
            "{kind:?}: the SQL Server driver picks the format by extension"
        );
    }
}

#[test]
fn prepare_refuses_a_uri_that_names_a_file() {
    let mut profile = ConnectionProfile::new("carried", DbConfig::default_postgres());
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some("postgres://u@h/db?sslmode=verify-full&ssl%72ootcert=/x/ca".to_string());
    }

    let reason = refusal_at_connect(&profile, &Default::default());

    assert!(reason.contains("file parameter"), "{reason}");
}

#[test]
fn prepare_connects_with_the_resolved_path_and_leaves_the_profile_as_named() {
    let (root, scratch) = root();
    let target = server_file(scratch.path(), "root-ca");
    let link = scratch.path().join("link");
    symlink(&target, &link).expect("symlink");
    let profile = naming_root_ca(DbConfig::default_postgres(), &link);

    let (prepared, _files) = CarriedContent::default()
        .prepare(&profile, &root, &Default::default())
        .expect("prepare");

    let resolved = std::fs::canonicalize(&target).expect("resolve");
    assert_eq!(
        prepared
            .config
            .carried_file_path(CarriedFileKind::TlsRootCa)
            .as_deref(),
        resolved.to_str()
    );
    assert_eq!(
        profile
            .config
            .carried_file_path(CarriedFileKind::TlsRootCa)
            .as_deref(),
        link.to_str()
    );
}

#[test]
fn a_daemon_directory_answers_the_same_whether_the_file_exists() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let own = scratch.path().join("state");
    private_directory(&own);
    server_file(&own, "present.txt");
    let directories = DaemonDirectories::new(vec![own.clone()]);

    let mut answers = Vec::new();
    for name in [
        "present.txt",
        "absent.txt",
        "absent/deeper.txt",
        "present.txt/below",
    ] {
        let path = own.join(name);
        let reason = validate_server_local(
            &directories,
            CarriedFileKind::TlsRootCa,
            path.to_str().expect("utf-8 path"),
        )
        .map(|_| ())
        .expect_err("the daemon's own directory");
        answers.push(reason.replace(path.to_str().expect("utf-8 path"), "<path>"));
    }

    assert!(answers[0].contains("own directories"), "{answers:?}");
    assert!(
        answers.iter().all(|answer| *answer == answers[0]),
        "{answers:?}"
    );
}

#[test]
fn a_missing_file_below_a_link_into_a_daemon_directory_answers_as_one_of_its_own() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let own = scratch.path().join("state");
    private_directory(&own);
    let link = scratch.path().join("link");
    std::os::unix::fs::symlink(&own, &link).expect("link to the directory");
    let directories = DaemonDirectories::new(vec![own]);

    let reason = validate_server_local(
        &directories,
        CarriedFileKind::TlsRootCa,
        link.join("absent.txt").to_str().expect("utf-8 path"),
    )
    .expect_err("the daemon's own directory");

    assert!(reason.contains("own directories"), "{reason}");
}

/// Climbing out of a daemon directory only resolves when the entry climbed
/// through exists, so the answer would show which ones do.
#[test]
fn a_path_that_climbs_answers_the_same_whether_the_directory_exists() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let own = scratch.path().join("state");
    private_directory(&own);
    private_directory(&own.join("present"));
    server_file(scratch.path(), "root-ca");
    let directories = DaemonDirectories::new(vec![own.clone()]);

    for name in ["present", "absent"] {
        let path = own.join(name).join("../../root-ca");
        let reason = validate_server_local(
            &directories,
            CarriedFileKind::TlsRootCa,
            path.to_str().expect("utf-8 path"),
        )
        .expect_err("a path that climbs is refused");

        assert!(reason.contains("'..'"), "{name}: {reason}");
    }
}

#[test]
fn a_bare_store_file_name_protects_the_directory_it_resolves_to() {
    let current = std::fs::canonicalize(std::env::current_dir().expect("current directory"))
        .expect("resolve");

    let directories = DaemonDirectories::of_daemon(
        std::path::Path::new("store.db"),
        std::path::Path::new("/nonexistent/carried"),
        None,
    );

    assert!(directories.contains(&current.join("store.db")));
}

#[test]
fn the_credentials_directory_is_one_of_the_daemons_own() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let credentials = std::fs::canonicalize(scratch.path()).expect("resolve");
    let file = credentials.join("credential.txt");

    let without = DaemonDirectories::of_daemon(
        std::path::Path::new("/nonexistent/store.db"),
        std::path::Path::new("/nonexistent/carried"),
        None,
    );
    let with = DaemonDirectories::of_daemon(
        std::path::Path::new("/nonexistent/store.db"),
        std::path::Path::new("/nonexistent/carried"),
        Some(&credentials),
    );

    assert!(!without.contains(&file));
    assert!(with.contains(&file));
}

#[test]
fn an_ancestor_of_another_owner_is_refused() {
    let scratch = tempfile::tempdir().expect("scratch directory");
    let file = std::fs::canonicalize(server_file(scratch.path(), "root-ca")).expect("resolve");
    let daemon_uid = std::fs::metadata(&file).expect("metadata").uid();

    let reason = check_ancestors(daemon_uid.wrapping_add(4242), &file, "root-ca")
        .expect_err("a directory of another user is not trusted");

    assert!(reason.contains("is below"), "{reason}");
    assert!(reason.contains(&format!("uid {daemon_uid}")), "{reason}");
}
