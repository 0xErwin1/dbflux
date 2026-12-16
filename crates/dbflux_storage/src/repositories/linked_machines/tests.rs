use std::sync::Arc;

use super::*;
use crate::migrations::MigrationRegistry;
use crate::sqlite::open_database;

fn migrated(directory: &tempfile::TempDir) -> LinkedMachinesRepository {
    let conn = open_database(&directory.path().join("dbflux.db")).expect("should open");
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("migrations should run");

    #[allow(clippy::arc_with_non_send_sync)]
    let conn = Arc::new(conn);
    LinkedMachinesRepository::new(conn)
}

fn machine(id: &str, name: &str) -> LinkedMachineDto {
    LinkedMachineDto {
        id: id.to_string(),
        display_name: name.to_string(),
        host: "vps.example.com".to_string(),
        port: 22,
        user: "operator".to_string(),
        identity_file: None,
        remote_socket_path: "/run/dbflux/operator.sock".to_string(),
        pinned_fingerprint: None,
        enrollment: "unenrolled".to_string(),
    }
}

#[test]
fn fresh_database_has_no_linked_machines() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated(&directory);

    assert_eq!(repository.list().expect("list"), Vec::new());
}

#[test]
fn machines_come_back_in_the_order_they_were_linked() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated(&directory);

    repository.upsert(&machine("b", "Second")).expect("first");
    repository.upsert(&machine("a", "First")).expect("second");

    let ids: Vec<String> = repository
        .list()
        .expect("list")
        .into_iter()
        .map(|machine| machine.id)
        .collect();
    assert_eq!(ids, ["b", "a"]);
}

#[test]
fn editing_a_machine_never_changes_its_pin() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated(&directory);
    repository.upsert(&machine("m", "Box")).expect("insert");
    assert!(repository.record_pin("m", "SHA256:confirmed").expect("pin"));

    let mut edited = machine("m", "Renamed");
    edited.host = "other.example.com".to_string();
    edited.pinned_fingerprint = Some("SHA256:smuggled".to_string());
    edited.enrollment = "pinned".to_string();
    repository.upsert(&edited).expect("update");

    let stored = repository.get("m").expect("get").expect("present");
    assert_eq!(stored.display_name, "Renamed");
    assert_eq!(stored.host, "other.example.com");
    assert_eq!(
        stored.pinned_fingerprint.as_deref(),
        Some("SHA256:confirmed")
    );
    assert_eq!(stored.enrollment, "pinned");
}

#[test]
fn recording_a_pin_on_an_unknown_machine_changes_nothing() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated(&directory);

    assert!(!repository.record_pin("ghost", "SHA256:x").expect("pin"));
    assert_eq!(repository.list().expect("list"), Vec::new());
}

#[test]
fn deleting_reports_whether_a_row_was_removed() {
    let directory = tempfile::tempdir().expect("temp dir");
    let repository = migrated(&directory);
    repository.upsert(&machine("m", "Box")).expect("insert");

    assert!(repository.delete("m").expect("delete"));
    assert!(!repository.delete("m").expect("delete again"));
    assert_eq!(repository.get("m").expect("get"), None);
}

#[test]
fn a_query_error_names_the_database_that_was_opened() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("linked-machines.db");
    let repository = LinkedMachinesRepository::open_at(&path).expect("open");

    let error = repository.list().expect_err("the table does not exist");

    let message = error.to_string();
    assert!(message.contains("linked-machines.db"), "{message}");
    assert!(!message.contains("dbflux.db"), "{message}");
}
