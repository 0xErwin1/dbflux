use std::{collections::BTreeMap, sync::Arc};

use dbflux_storage::{StorageRuntime, test_support};
use dbflux_sync_client::{CopyStore, FlowStore, Messages, Saved, SpaceMessages, StoreError};
use dbflux_sync_protocol::{
    AccountId, Author, Commit, DeviceId, Hash, IdentityEntry, IdentityOp, RecordId, RecordRef,
    Signature, Signer, SpaceEntry, SpaceId, space::SpaceOp,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::SyncStore;

struct Fixture {
    store: SyncStore,
    second: SyncStore,
    /// Last, so that the connections are closed when it removes its directory.
    runtime: StorageRuntime,
}

impl Fixture {
    fn new() -> Self {
        let runtime = StorageRuntime::in_memory().expect("runtime");
        let lock = runtime.try_sync_lock().expect("lock").expect("free");

        Self {
            store: SyncStore::open(&lock).expect("store"),
            second: SyncStore::open(&lock).expect("second"),
            runtime,
        }
    }

    fn messages(&self) -> Messages {
        CopyStore::load(&self.store).expect("load")
    }

    fn append(&self, added: &Messages) {
        self.store
            .append(&self.messages().marks(), added)
            .expect("append");
    }

    fn saved(&self) -> Saved {
        FlowStore::load(&self.store).expect("load")
    }

    fn save(&self, saved: &Saved) {
        self.store.save(&self.saved(), saved).expect("save");
    }

    fn sql(&self, sql: &str) {
        test_support::execute_batch(&self.runtime, sql).expect("sql");
    }

    fn tables(&self) -> i64 {
        test_support::query_i64(
            &self.runtime,
            "SELECT COUNT(*) FROM sqlite_master WHERE name IN ('syn_store', 'syn_store_messages')",
            &[],
        )
        .expect("tables")
    }

    fn flow_text(&self) -> String {
        match test_support::query_value(&self.runtime, "SELECT flow_state FROM syn_store", &[]) {
            Ok(Some(test_support::SqlValue::Text(text))) => text,
            other => panic!("no saved state: {other:?}"),
        }
    }

    fn set_flow_text(&self, text: &str) {
        test_support::execute(
            &self.runtime,
            "UPDATE syn_store SET flow_state = ?1",
            &[text.into()],
        )
        .expect("set the state");
    }
}

fn space(number: u128) -> SpaceId {
    SpaceId::new(Uuid::from_u128(number))
}

fn author() -> Author {
    Author {
        account_id: AccountId::new(Uuid::from_u128(1)),
        device_id: DeviceId::new(Uuid::from_u128(2)),
        identity_seq: 1,
        identity_head: Hash::new([3; 32]),
    }
}

fn identity(seq: u64) -> IdentityEntry {
    IdentityEntry {
        seq,
        prev: Hash::new([1; 32]),
        signer: Signer::Recovery,
        created_at_ms: 7,
        op: IdentityOp::RevokeDevice {
            device_id: DeviceId::new(Uuid::from_u128(2)),
            wipe: true,
            cutoffs: Vec::new(),
        },
        signature: Signature::new([4; 64]),
    }
}

fn entry(seq: u64) -> SpaceEntry {
    SpaceEntry {
        seq,
        prev: Hash::new([1; 32]),
        author: author(),
        created_at_ms: 7,
        op: SpaceOp::Create {},
        signature: Signature::new([4; 64]),
    }
}

fn commit(seq: u64) -> Commit {
    Commit {
        seq,
        prev: Hash::new([1; 32]),
        author: author(),
        space_seq: 1,
        space_head: Hash::new([2; 32]),
        created_at_ms: 7,
        records: vec![RecordRef {
            record_id: RecordId::new(Uuid::from_u128(u128::from(seq))),
            version: 1,
            envelope_hash: Hash::new([5; 32]),
        }],
        signature: Signature::new([4; 64]),
    }
}

fn pulled(identity_seqs: &[u64], spaces: &[(u128, &[u64], &[u64])]) -> Messages {
    Messages {
        identity: identity_seqs.iter().copied().map(identity).collect(),
        spaces: spaces
            .iter()
            .map(|(number, entries, commits)| {
                let messages = SpaceMessages {
                    entries: entries.iter().copied().map(entry).collect(),
                    commits: commits.iter().copied().map(commit).collect(),
                };
                (space(*number), messages)
            })
            .collect::<BTreeMap<_, _>>(),
    }
}

fn a_member() -> Saved {
    serde_json::from_value(a_member_json()).expect("a saved state")
}

fn a_member_json() -> Value {
    let mut value = serde_json::to_value(Saved::default()).expect("default");
    value["channel"] = json!("stable");
    value["member"] = json!({
        "account_id": Uuid::from_u128(1),
        "device_id": Uuid::from_u128(2),
    });
    value["notices"] = json!([{
        "RecoveryAbandoned": {
            "account_id": Uuid::from_u128(1),
            "device_id": Uuid::from_u128(3),
        }
    }]);
    value
}

/// A failure that another try may not meet.
fn failure(result: Result<impl std::fmt::Debug, StoreError>) -> String {
    match result {
        Err(error @ StoreError::Failed(_)) => format!("{error} {error:?}"),
        other => panic!("not a failure: {other:?}"),
    }
}

fn unreadable(result: Result<impl std::fmt::Debug, StoreError>) -> String {
    match result {
        Err(error @ StoreError::Unreadable(_)) => format!("{error} {error:?}"),
        other => panic!("not unreadable: {other:?}"),
    }
}

#[test]
fn the_stores_are_what_the_host_takes() {
    fn shared<T: Send + Sync + Clone + FlowStore + CopyStore + 'static>() {}
    shared::<SyncStore>();

    let fixture = Fixture::new();
    let _: Arc<dyn FlowStore> = Arc::new(fixture.store);
}

/// The flows that make a replica of their own clone the copy.
#[test]
fn a_clone_is_the_same_store_and_keeps_the_lock() {
    let Fixture {
        store,
        second,
        runtime,
    } = Fixture::new();
    let clone = store.clone();
    let added = pulled(&[1], &[]);
    clone
        .append(&Messages::default().marks(), &added)
        .expect("append");
    assert_eq!(CopyStore::load(&store).expect("load"), added);

    drop((store, second));
    assert!(runtime.try_sync_lock().expect("lock").is_none());

    drop(clone);
    assert!(runtime.try_sync_lock().expect("lock").is_some());
}

#[test]
fn a_copy_gives_back_everything_appended_in_its_order() {
    let fixture = Fixture::new();
    assert_eq!(fixture.messages(), Messages::default());

    let mut expected = Messages::default();
    for added in [
        pulled(&[1, 2], &[(9, &[1], &[1, 2]), (8, &[1], &[])]),
        pulled(&[3], &[(9, &[2], &[3]), (8, &[], &[1])]),
        pulled(&[], &[(7, &[1], &[1])]),
    ] {
        fixture.append(&added);
        expected.append(&added);
    }

    assert_eq!(fixture.messages(), expected);
    assert_eq!(CopyStore::load(&fixture.second).expect("load"), expected);
}

#[test]
fn an_append_from_another_base_changes_nothing() {
    let fixture = Fixture::new();
    let first = fixture.messages().marks();
    fixture.append(&pulled(&[1], &[(9, &[1], &[1])]));
    let held = fixture.messages();

    let mut behind = held.marks();
    behind.spaces.insert(space(9), (1, 0));
    let mut ahead = held.marks();
    ahead.identity = 2;
    let mut other_space = held.marks();
    other_space.spaces.insert(space(8), (1, 0));

    for base in [&first, &behind, &ahead, &other_space] {
        for added in [pulled(&[2], &[]), Messages::default()] {
            assert_eq!(
                fixture.second.append(base, &added),
                Err(StoreError::Changed),
                "{base:?}"
            );
        }
    }

    assert_eq!(fixture.messages(), held);
    assert_eq!(
        fixture.second.append(&held.marks(), &Messages::default()),
        Ok(())
    );
}

/// The replica keeps a space a pull named, also one with nothing in it.
#[test]
fn a_space_with_nothing_in_it_is_no_difference() {
    let fixture = Fixture::new();
    let added = pulled(&[1], &[(9, &[], &[])]);
    fixture.append(&added);

    let mut base = fixture.messages().marks();
    base.spaces.insert(space(9), (0, 0));

    assert_eq!(fixture.store.append(&base, &Messages::default()), Ok(()));
}

#[test]
fn a_second_writer_from_the_same_base_is_told_that_the_copy_changed() {
    let fixture = Fixture::new();
    let base = fixture.messages().marks();

    fixture
        .store
        .append(&base, &pulled(&[1], &[]))
        .expect("first");

    assert_eq!(
        fixture.second.append(&base, &pulled(&[1], &[])),
        Err(StoreError::Changed)
    );
    assert_eq!(fixture.messages(), pulled(&[1], &[]));
}

#[test]
fn an_append_that_fails_part_way_leaves_the_copy_as_it_was() {
    let fixture = Fixture::new();
    fixture.append(&pulled(&[1], &[]));
    fixture.sql(
        "CREATE TRIGGER fail BEFORE INSERT ON syn_store_messages WHEN NEW.list LIKE 'commits/%'
         BEGIN SELECT RAISE(ABORT, 'no room'); END",
    );

    let result = fixture.store.append(
        &fixture.messages().marks(),
        &pulled(&[2], &[(9, &[1], &[1])]),
    );

    failure(result);
    assert_eq!(fixture.messages(), pulled(&[1], &[]));
}

#[test]
fn clearing_removes_every_message() {
    let fixture = Fixture::new();
    fixture.append(&pulled(&[1], &[(9, &[1], &[1])]));

    fixture.second.clear().expect("clear");

    assert_eq!(fixture.messages(), Messages::default());
    assert_eq!(fixture.tables(), 0);
    fixture.append(&pulled(&[1], &[]));
    assert_eq!(fixture.messages(), pulled(&[1], &[]));
}

#[test]
fn a_message_that_cannot_be_read_is_told_by_its_place_and_not_shown() {
    let commit_of = format!("commit 2 of space {}", space(9));
    let entry_of = format!("space entry 1 of space {}", space(9));
    let identity_of = "identity entry 1".to_owned();

    for (list, place, named) in [
        ("commits/", 2, commit_of),
        ("entries/", 1, entry_of),
        ("identity", 1, identity_of),
    ] {
        let fixture = Fixture::new();
        fixture.append(&pulled(&[1], &[(9, &[1], &[1, 2])]));
        fixture.sql(&format!(
            r#"UPDATE syn_store_messages SET body = '{{"hunter2": "swordfish"}}'
               WHERE list LIKE '{list}%' AND place = {place}"#
        ));

        let told = unreadable(CopyStore::load(&fixture.store));

        assert!(told.contains(&named), "{told}");
        assert!(
            !told.contains("hunter2") && !told.contains("swordfish"),
            "{told}"
        );
    }
}

#[test]
fn a_list_of_another_build_is_an_error_not_left_out() {
    for list in [
        "audit".to_owned(),
        "entries/x".to_owned(),
        format!("audit/{}", space(9)),
    ] {
        let fixture = Fixture::new();
        fixture.append(&pulled(&[1], &[]));
        fixture.sql(&format!("UPDATE syn_store_messages SET list = '{list}'"));

        let told = unreadable(CopyStore::load(&fixture.store));

        assert!(told.contains("a list of the copy"), "{list}: {told}");
    }
}

#[test]
fn a_store_that_holds_nothing_holds_the_default() {
    let fixture = Fixture::new();
    assert_eq!(fixture.saved(), Saved::default());

    assert_eq!(
        fixture.store.save(&a_member(), &a_member()),
        Err(StoreError::Changed)
    );
    assert_eq!(
        fixture.store.save(&Saved::default(), &Saved::default()),
        Ok(())
    );
    assert_eq!(fixture.tables(), 0);

    assert_eq!(fixture.store.save(&Saved::default(), &a_member()), Ok(()));
    assert_eq!(fixture.saved(), a_member());
    assert_eq!(FlowStore::load(&fixture.second).expect("load"), a_member());
}

#[test]
fn a_save_from_another_base_changes_nothing() {
    let fixture = Fixture::new();
    fixture.save(&a_member());
    let mut next = a_member_json();
    next["approvals_ended"] = json!(4);
    let next: Saved = serde_json::from_value(next).expect("next");

    for base in [Saved::default(), next.clone()] {
        assert_eq!(fixture.second.save(&base, &next), Err(StoreError::Changed));
    }

    assert_eq!(fixture.saved(), a_member());
    assert_eq!(fixture.second.save(&a_member(), &next), Ok(()));
    assert_eq!(fixture.saved(), next);
}

#[test]
fn the_base_is_compared_as_a_value_not_as_text() {
    let fixture = Fixture::new();
    fixture.save(&a_member());
    let mut written = a_member_json();
    // Another build may leave out what is empty.
    written.as_object_mut().expect("object").remove("rotation");
    let text = serde_json::to_string_pretty(&written).expect("text");
    assert_ne!(text, fixture.flow_text());
    fixture.set_flow_text(&text);

    assert_eq!(fixture.store.save(&a_member(), &Saved::default()), Ok(()));
}

#[test]
fn a_saved_state_this_build_does_not_understand_is_never_replaced() {
    let mut new_field = a_member_json();
    new_field["hunter2"] = json!("swordfish");
    let mut new_in_a_notice = a_member_json();
    new_in_a_notice["notices"][0]["RecoveryAbandoned"]["hunter2"] = json!("swordfish");
    let mut new_notice = a_member_json();
    new_notice["notices"] = json!([{"Hunter2": {"swordfish": 1}}]);

    for text in [
        new_field.to_string(),
        new_in_a_notice.to_string(),
        new_notice.to_string(),
        // A newer build may also leave out what this one needs.
        "{}".to_owned(),
        "not json: hunter2 swordfish".to_owned(),
    ] {
        let fixture = Fixture::new();
        fixture.save(&a_member());
        fixture.set_flow_text(&text);

        let load = unreadable(FlowStore::load(&fixture.store));
        let replace = unreadable(fixture.store.save(&a_member(), &Saved::default()));
        let change = unreadable(fixture.store.save(&Saved::default(), &a_member()));

        assert_eq!(fixture.flow_text(), text);
        for told in [load, replace, change] {
            assert!(
                !told.contains("hunter2") && !told.contains("swordfish"),
                "{told}"
            );
        }
    }
}

#[test]
fn a_save_that_fails_keeps_what_was_there() {
    let fixture = Fixture::new();
    fixture.save(&a_member());
    fixture.sql(
        "CREATE TRIGGER fail BEFORE UPDATE ON syn_store
         BEGIN SELECT RAISE(ABORT, 'no room'); END",
    );

    failure(fixture.store.save(&a_member(), &Saved::default()));

    assert_eq!(fixture.saved(), a_member());
}

#[test]
fn what_a_newer_build_saved_is_unreadable_not_a_failure_to_try_again() {
    let fixture = Fixture::new();
    fixture.append(&pulled(&[1], &[]));
    fixture.save(&a_member());
    fixture.sql("UPDATE syn_store SET format = 2");

    unreadable(CopyStore::load(&fixture.store));
    unreadable(FlowStore::load(&fixture.store));
    unreadable(
        fixture
            .store
            .append(&Messages::default().marks(), &Messages::default()),
    );
    unreadable(fixture.store.clear());
    unreadable(fixture.store.save(&a_member(), &Saved::default()));
}

#[test]
fn stored_values_that_are_not_text_are_unreadable() {
    let fixture = Fixture::new();
    fixture.append(&pulled(&[1], &[]));
    fixture.save(&a_member());
    fixture.sql(
        "UPDATE syn_store_messages SET body = CAST(body AS BLOB);
         UPDATE syn_store SET flow_state = CAST(flow_state AS BLOB)",
    );

    unreadable(CopyStore::load(&fixture.store));
    unreadable(FlowStore::load(&fixture.store));
    unreadable(fixture.store.save(&a_member(), &Saved::default()));
}

#[test]
fn damaged_places_lists_and_formats_are_unreadable() {
    for damage in [
        "UPDATE syn_store_messages SET place = -1",
        "UPDATE syn_store_messages SET place = 0",
        "UPDATE syn_store_messages SET place = 'first'",
        "UPDATE syn_store_messages SET list = CAST(list AS BLOB)",
        "UPDATE syn_store SET format = 'one'",
    ] {
        let fixture = Fixture::new();
        fixture.append(&pulled(&[1], &[]));
        fixture.sql(damage);

        let loaded = CopyStore::load(&fixture.store);
        assert!(
            matches!(loaded, Err(StoreError::Unreadable(_))),
            "{damage}: {loaded:?}"
        );
    }
}

/// Devices hold states of the first format, so this text is never edited: a
/// build that cannot read it stops sync on all of them.
const FIRST_FORMAT: &str = r#"{"approval":null,"approvals_ended":0,"change":null,"channel":"stable","enrolling":null,"leaving":false,"member":{"account_id":"00000000-0000-0000-0000-000000000001","device_id":"00000000-0000-0000-0000-000000000002"},"notices":[{"RecoveryAbandoned":{"account_id":"00000000-0000-0000-0000-000000000001","device_id":"00000000-0000-0000-0000-000000000003"}}],"revocation":null,"rotation":null,"stopped":[]}"#;

#[test]
fn a_saved_state_of_the_first_format_still_reads() {
    let fixture = Fixture::new();
    fixture.save(&a_member());
    fixture.set_flow_text(FIRST_FORMAT);

    assert_eq!(FlowStore::load(&fixture.store), Ok(a_member()));
}

/// The order of `Leaving::finish`: the copy, then the record.
#[test]
fn leaving_the_account_leaves_no_table() {
    let fixture = Fixture::new();
    fixture.append(&pulled(&[1], &[(9, &[1], &[1])]));
    fixture.save(&a_member());

    fixture.store.clear().expect("clear");
    assert_ne!(fixture.tables(), 0, "the record names what is left");
    fixture.save(&Saved::default());

    assert_eq!(fixture.tables(), 0);
}
