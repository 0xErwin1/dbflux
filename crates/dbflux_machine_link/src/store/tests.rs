use dbflux_storage::StorageRuntime;
use dbflux_storage::test_support::execute_at;

use super::*;
use crate::test_support::{sample_fields, sample_machine};

struct Fixture {
    // Fields drop in order: the runtime closes its SQLite files before the
    // directory holding them is removed, which Windows refuses otherwise.
    _runtime: StorageRuntime,
    _directory: tempfile::TempDir,
    store: SqliteMachineStore,
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let runtime = StorageRuntime::for_path(directory.path().join("dbflux.db")).expect("runtime");
    let store = SqliteMachineStore::new(runtime.dbflux_db_path().to_path_buf());
    Fixture {
        _runtime: runtime,
        _directory: directory,
        store,
    }
}

#[test]
fn a_machine_round_trips_through_the_database() {
    let fixture = fixture();
    let mut fields = sample_fields();
    fields.port = 2222;
    fields.identity_file = Some(PathBuf::from("/home/me/keys/id_dbflux"));
    let machine =
        MachineRecord::restore("m-1".to_string(), fields, None, EnrollmentState::Unenrolled)
            .expect("valid");

    fixture.store.upsert(&machine).expect("upsert");

    assert_eq!(
        fixture.store.get("m-1").expect("get"),
        Some(machine.clone())
    );
    assert_eq!(fixture.store.list().expect("list"), vec![machine]);
}

#[test]
fn a_recorded_pin_marks_the_machine_pinned() {
    let fixture = fixture();
    let machine = sample_machine();
    fixture.store.upsert(&machine).expect("upsert");

    assert!(
        fixture
            .store
            .record_pin("machine-1", "SHA256:abc")
            .expect("record")
    );

    let stored = fixture.store.get("machine-1").expect("get").expect("row");
    assert_eq!(stored.enrollment(), EnrollmentState::Pinned);
    assert_eq!(stored.pinned_fingerprint(), Some("SHA256:abc"));
}

#[test]
fn editing_a_machine_keeps_its_pin() {
    let fixture = fixture();
    fixture.store.upsert(&sample_machine()).expect("upsert");
    fixture
        .store
        .record_pin("machine-1", "SHA256:abc")
        .expect("record");
    let mut fields = sample_fields();
    fields.display_name = "Renamed".to_string();
    let edited = MachineRecord::restore(
        "machine-1".to_string(),
        fields,
        None,
        EnrollmentState::Unenrolled,
    )
    .expect("valid");

    fixture.store.upsert(&edited).expect("edit");

    let stored = fixture.store.get("machine-1").expect("get").expect("row");
    assert_eq!(stored.display_name(), "Renamed");
    assert_eq!(stored.pinned_fingerprint(), Some("SHA256:abc"));
    assert_eq!(stored.enrollment(), EnrollmentState::Pinned);
}

#[test]
fn a_row_claiming_to_be_pinned_without_a_fingerprint_is_unenrolled() {
    let fixture = fixture();
    fixture.store.upsert(&sample_machine()).expect("upsert");
    execute_at(
        fixture.store.database(),
        "UPDATE cfg_linked_machines SET enrollment = 'pinned', pinned_fingerprint = NULL",
        &[],
    )
    .expect("tamper");

    let stored = fixture.store.get("machine-1").expect("get").expect("row");

    assert_eq!(stored.enrollment(), EnrollmentState::Unenrolled);
    assert_eq!(stored.pinned_fingerprint(), None);
}

#[test]
fn a_row_that_fails_validation_is_skipped_from_the_list_and_refused_by_get() {
    let fixture = fixture();
    fixture.store.upsert(&sample_machine()).expect("upsert");
    execute_at(
        fixture.store.database(),
        "UPDATE cfg_linked_machines SET host = '-oProxyCommand=evil'",
        &[],
    )
    .expect("tamper");

    assert_eq!(fixture.store.list().expect("list"), Vec::new());
    assert!(fixture.store.get("machine-1").is_err());
}

#[test]
fn deleting_removes_the_row() {
    let fixture = fixture();
    fixture.store.upsert(&sample_machine()).expect("upsert");

    assert!(fixture.store.delete("machine-1").expect("delete"));
    assert!(!fixture.store.delete("machine-1").expect("delete again"));
    assert_eq!(fixture.store.get("machine-1").expect("get"), None);
}
