use std::path::Path;

use crate::bootstrap::StorageRuntime;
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
