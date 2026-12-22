use std::sync::Arc;

use super::*;
use crate::migrations::MigrationRegistry;
use crate::sqlite::open_database;

fn migrated_at(path: &std::path::Path) -> ServerIdentityRepository {
    let conn = open_database(path).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    #[allow(clippy::arc_with_non_send_sync)]
    let conn = Arc::new(conn);
    ServerIdentityRepository::new(conn)
}

#[test]
fn a_fresh_database_has_no_server_id_until_one_is_created() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated_at(&directory.path().join("dbflux.db"));

    assert_eq!(repository.get().expect("get"), None);
}

#[test]
fn the_created_id_is_a_random_uuid_and_never_changes() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated_at(&directory.path().join("dbflux.db"));

    let first = repository.get_or_create().expect("create");
    assert_eq!(first.get_version(), Some(uuid::Version::Random));
    assert_eq!(first.get_variant(), uuid::Variant::RFC4122);
    assert_eq!(repository.get_or_create().expect("again"), first);
    assert_eq!(repository.get().expect("get"), Some(first));
}

#[test]
fn the_id_survives_reopening_the_database() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("dbflux.db");
    let first = migrated_at(&path).get_or_create().expect("create");

    let reopened = ServerIdentityRepository::open_at(&path).expect("reopen");
    assert_eq!(reopened.get_or_create().expect("again"), first);
}

#[test]
fn two_databases_get_different_ids() {
    let directory = tempfile::tempdir().expect("temp dir");
    let one = migrated_at(&directory.path().join("one.db"));
    let other = migrated_at(&directory.path().join("other.db"));

    assert_ne!(
        one.get_or_create().expect("one"),
        other.get_or_create().expect("other")
    );
}

#[test]
fn a_corrupt_stored_id_is_an_error_not_a_new_id() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("dbflux.db");
    let repository = migrated_at(&path);
    repository
        .conn()
        .execute(
            "INSERT INTO cfg_server_identity (id, server_id) VALUES (1, 'not-a-uuid')",
            [],
        )
        .expect("seed");

    assert!(repository.get().is_err());
    assert!(repository.get_or_create().is_err());
}

#[test]
fn the_table_holds_at_most_one_row() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated_at(&directory.path().join("dbflux.db"));
    repository.get_or_create().expect("create");

    let second = repository.conn().execute(
        "INSERT INTO cfg_server_identity (id, server_id) VALUES (2, 'x')",
        [],
    );
    assert!(second.is_err());
}
