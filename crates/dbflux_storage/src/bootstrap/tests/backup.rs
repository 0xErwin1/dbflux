use std::path::Path;
use std::sync::Arc;

use crate::bootstrap::StorageRuntime;
use crate::bootstrap::backup::{discard_partial, publish};
use crate::error::StorageError;
use crate::test_support;

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("read dir")
        .map(|entry| entry.expect("entry").file_name().to_string_lossy().into())
        .collect();
    names.sort();
    names
}

fn seeded() -> StorageRuntime {
    let runtime = StorageRuntime::in_memory().expect("runtime");
    test_support::execute_batch(
        &runtime,
        "CREATE TABLE fixture (label TEXT); INSERT INTO fixture VALUES ('committed');",
    )
    .expect("seed");
    runtime
}

#[test]
fn a_backup_holds_what_is_committed_while_another_connection_writes() {
    let runtime = seeded();
    let writer = runtime.open_dbflux_db().expect("writer");
    writer
        .execute_batch(
            "PRAGMA wal_autocheckpoint = 0;
             INSERT INTO fixture VALUES ('in the wal');
             BEGIN IMMEDIATE;
             INSERT INTO fixture VALUES ('uncommitted');",
        )
        .expect("write");
    let dir = tempfile::tempdir().expect("dir");
    let destination = dir.path().join("backup.db");

    runtime.backup_to(&destination).expect("backup");

    assert_eq!(entries(dir.path()), vec!["backup.db".to_string()]);
    assert_eq!(
        test_support::query_column_at(&destination, "SELECT label FROM fixture ORDER BY 1", &[])
            .expect("read backup"),
        vec!["committed".into(), "in the wal".into()]
    );
    writer
        .execute_batch("COMMIT")
        .expect("the writer was not disturbed");
}

#[test]
fn change_tracking_backs_up_the_database_it_is_of() {
    let runtime = seeded();
    let tracking = runtime.change_tracking().expect("tracking");
    let dir = tempfile::tempdir().expect("dir");
    let destination = dir.path().join("backup.db");

    tracking.backup_to(&destination).expect("backup");

    assert_eq!(
        test_support::query_column_at(&destination, "SELECT label FROM fixture", &[])
            .expect("read backup"),
        vec!["committed".into()]
    );
    let error = tracking.backup_to(&destination).expect_err("exists");
    assert!(matches!(error, StorageError::Io { .. }), "{error:?}");
}

#[cfg(unix)]
#[test]
fn a_backup_is_readable_by_its_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().expect("dir");
    let destination = dir.path().join("backup.db");

    seeded().backup_to(&destination).expect("backup");

    let mode = std::fs::metadata(&destination)
        .expect("metadata")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[test]
fn a_backup_never_overwrites_an_existing_file() {
    let runtime = seeded();
    let dir = tempfile::tempdir().expect("dir");

    for (name, content) in [("full.db", "precious"), ("empty.db", "")] {
        let destination = dir.path().join(name);
        std::fs::write(&destination, content).expect("existing file");

        let error = runtime.backup_to(&destination).expect_err("refused");

        assert!(
            matches!(&error, StorageError::Io { source, .. }
                if source.kind() == std::io::ErrorKind::AlreadyExists),
            "{error}"
        );
        assert_eq!(
            std::fs::read_to_string(&destination).expect("read"),
            content
        );
    }
    assert_eq!(entries(dir.path()), ["empty.db", "full.db"]);
}

#[test]
fn a_failed_backup_leaves_no_file() {
    let runtime = seeded();
    test_support::execute_batch(&runtime, "CREATE TABLE big (bytes BLOB)").expect("table");
    test_support::execute_batch(&runtime, "INSERT INTO big VALUES (randomblob(100000))")
        .expect("fill");
    let damaged = std::fs::OpenOptions::new()
        .write(true)
        .open(runtime.dbflux_db_path())
        .expect("database file");
    test_support::execute_batch(&runtime, "PRAGMA wal_checkpoint(TRUNCATE)").expect("flush");
    let length = damaged.metadata().expect("metadata").len();
    damaged.set_len(length / 2).expect("truncate");
    let dir = tempfile::tempdir().expect("dir");

    runtime
        .backup_to(&dir.path().join("backup.db"))
        .expect_err("damaged source");

    assert_eq!(entries(dir.path()), Vec::<String>::new());
}

/// Closes the connection of `runtime` to its database, which Windows would
/// otherwise refuse to remove.
#[allow(clippy::arc_with_non_send_sync)]
fn release_database(runtime: &mut StorageRuntime) {
    runtime.dbflux_db = Arc::new(rusqlite::Connection::open_in_memory().expect("stand-in"));
}

#[test]
fn a_backup_never_creates_the_database_it_copies() {
    let mut runtime = seeded();
    release_database(&mut runtime);
    std::fs::remove_file(runtime.dbflux_db_path()).expect("remove the database");
    let dir = tempfile::tempdir().expect("dir");

    runtime
        .backup_to(&dir.path().join("backup.db"))
        .expect_err("nothing to copy");

    assert!(!runtime.dbflux_db_path().exists());
    assert_eq!(entries(dir.path()), Vec::<String>::new());
}

#[test]
fn a_copy_of_something_else_does_not_get_the_name() {
    let dir = tempfile::tempdir().expect("dir");
    let mut runtime = seeded();
    release_database(&mut runtime);
    for suffix in ["", "-wal", "-shm"] {
        let mut file = runtime.dbflux_db_path().as_os_str().to_owned();
        file.push(suffix);
        if let Err(error) = std::fs::remove_file(file) {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
    }
    std::fs::write(runtime.dbflux_db_path(), "").expect("an empty file in its place");

    let error = runtime
        .backup_to(&dir.path().join("backup.db"))
        .expect_err("not a database of DBFlux");

    assert!(matches!(error, StorageError::Data(_)), "{error}");
    assert_eq!(entries(dir.path()), Vec::<String>::new());
}

#[test]
fn discarding_a_partial_copy_takes_its_journal() {
    let dir = tempfile::tempdir().expect("dir");
    let partial = dir.path().join(".backup.partial");
    std::fs::write(&partial, "half").expect("partial");
    std::fs::write(dir.path().join(".backup.partial-journal"), "half").expect("journal");

    discard_partial(&partial);

    assert_eq!(entries(dir.path()), Vec::<String>::new());
}

fn no_hard_links(_: &Path, _: &Path) -> std::io::Result<()> {
    Err(std::io::ErrorKind::PermissionDenied.into())
}

#[test]
fn a_copy_gets_its_name_without_hard_links_and_replaces_no_file() {
    let dir = tempfile::tempdir().expect("dir");
    let partial = dir.path().join(".partial");
    let destination = dir.path().join("backup.db");
    std::fs::write(&partial, "copy").expect("partial");
    std::fs::write(&destination, "precious").expect("existing");

    let error = publish(&partial, &destination, no_hard_links).expect_err("taken");
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(
        std::fs::read_to_string(&destination).expect("read"),
        "precious"
    );

    std::fs::remove_file(&destination).expect("free the name");
    publish(&partial, &destination, no_hard_links).expect("publish");
    assert_eq!(std::fs::read_to_string(&destination).expect("read"), "copy");
    assert_eq!(entries(dir.path()), ["backup.db"]);
}

#[test]
fn a_fallback_that_cannot_rename_leaves_no_empty_file() {
    let dir = tempfile::tempdir().expect("dir");
    let destination = dir.path().join("backup.db");

    let error = publish(&dir.path().join("gone"), &destination, no_hard_links)
        .expect_err("nothing to rename");

    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    assert_eq!(entries(dir.path()), Vec::<String>::new());
}
