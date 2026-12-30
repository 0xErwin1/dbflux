//! Auth profile writes: the row is stored by whoever runs the write, and the
//! keyring steps that depend on the row write run when it completes.
//!
//! A recording sink stands in for the background executor: a test decides when
//! each write runs, so the states between request and completion can be seen.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{AuthProfile, DbError, SecretStore, auth_field_secret_ref};
use uuid::Uuid;

use super::super::AppState;
use crate::access_write::{
    AccessWrite, AccessWriteSink, AuthProfileSave, AuthWriteCompletion, AuthWriteOutcome,
};
use crate::config_loader::load_config;

#[derive(Default)]
struct RecordingSink(Mutex<Vec<AccessWrite>>);

impl AccessWriteSink for RecordingSink {
    fn submit(&self, write: AccessWrite) {
        self.0.lock().expect("recorded writes").push(write);
    }
}

#[derive(Default)]
struct KeyringState {
    values: Mutex<HashMap<String, String>>,
    refuse_writes: AtomicBool,
}

impl KeyringState {
    /// The stored values; a poisoned lock still holds usable values.
    fn guard(&self) -> std::sync::MutexGuard<'_, HashMap<String, String>> {
        self.values
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

struct FakeKeyring(Arc<KeyringState>);

impl SecretStore for FakeKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(self
            .0
            .guard()
            .get(secret_ref)
            .map(|value| SecretString::from(value.clone())))
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        if self.0.refuse_writes.load(Ordering::SeqCst) {
            return Err(DbError::IoError(std::io::Error::other("keyring locked")));
        }
        self.0
            .guard()
            .insert(secret_ref.to_string(), value.expose_secret().to_string());
        Ok(())
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.0.guard().remove(secret_ref);
        Ok(())
    }
}

struct Fixture {
    state: AppState,
    sink: Arc<RecordingSink>,
    keyring: Arc<KeyringState>,
}

impl Fixture {
    /// An `AppState` whose auth writes wait in a sink until the test runs them.
    fn deferred() -> Self {
        let mut fixture = Self::synchronous();
        fixture.state.defer_access_writes(fixture.sink.clone());
        fixture
    }

    /// An `AppState` with no sink: writes run on the calling thread.
    fn synchronous() -> Self {
        let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage runtime");
        let state = AppState::new_with_storage_runtime(runtime).expect("build app state");
        let keyring = Arc::new(KeyringState::default());
        *state.secret_store().write().expect("secret store lock") =
            Box::new(FakeKeyring(keyring.clone()));

        Self {
            state,
            sink: Arc::new(RecordingSink::default()),
            keyring,
        }
    }

    fn db_path(&self) -> std::path::PathBuf {
        self.state.storage_runtime().dbflux_db_path().to_path_buf()
    }

    fn queued(&self) -> usize {
        self.sink.0.lock().expect("recorded writes").len()
    }

    /// Runs the oldest queued write the way the executor does, then completes
    /// it on the foreground.
    fn run_next(&mut self) -> Option<AuthWriteCompletion> {
        let write = {
            let mut queued = self.sink.0.lock().expect("recorded writes");
            if queued.is_empty() {
                return None;
            }
            queued.remove(0)
        };
        let result = write.apply_at(&self.db_path());

        self.state.finish_access_write(&write, &result)
    }

    fn run_all(&mut self) -> Vec<AuthWriteCompletion> {
        let mut completions = Vec::new();
        while self.queued() > 0 {
            completions.extend(self.run_next());
        }
        completions
    }

    fn reader(&self) -> dbflux_storage::bootstrap::StorageRuntime {
        dbflux_storage::bootstrap::StorageRuntime::for_path(self.db_path())
            .expect("reopen the database")
    }

    fn stored_profiles(&self) -> Vec<AuthProfile> {
        load_config(&self.reader())
            .expect("load configuration")
            .auth_profiles
    }

    fn stored_secret_names(&self, id: Uuid) -> Vec<String> {
        let mut names: Vec<String> = self
            .reader()
            .auth_profiles()
            .fields_repo()
            .get_for_profile(&id.to_string())
            .expect("field rows")
            .into_iter()
            .filter(|row| row.value_kind == "secret")
            .map(|row| row.field_key)
            .collect();
        names.sort();
        names
    }

    fn keyring_holds(&self, id: Uuid, field: &str, value: &str) -> bool {
        self.keyring
            .values
            .lock()
            .expect("keyring values")
            .get(&auth_field_secret_ref(&id, field))
            .is_some_and(|stored| stored == value)
    }

    fn keyring_has(&self, id: Uuid, field: &str) -> bool {
        self.keyring
            .values
            .lock()
            .expect("keyring values")
            .contains_key(&auth_field_secret_ref(&id, field))
    }

    fn keyring_is_empty(&self) -> bool {
        self.keyring
            .values
            .lock()
            .expect("keyring values")
            .is_empty()
    }

    fn refuse_rows(&self, table: &str) {
        dbflux_storage::test_support::execute_batch_at(
            &self.db_path(),
            &format!(
                "CREATE TRIGGER refuse_{table} BEFORE INSERT ON {table} \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END; \
                 CREATE TRIGGER refuse_{table}_edit BEFORE UPDATE ON {table} \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;"
            ),
        )
        .expect("install triggers");

        // Dropping a field only deletes its row. The cascade of a removed
        // profile is let through: its parent row is already gone.
        if table == "cfg_auth_profile_fields" {
            dbflux_storage::test_support::execute_batch_at(
                &self.db_path(),
                "CREATE TRIGGER refuse_field_delete BEFORE DELETE ON cfg_auth_profile_fields \
                 WHEN EXISTS (SELECT 1 FROM cfg_auth_profiles WHERE id = OLD.auth_profile_id) \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install delete trigger");
        }
    }

    fn refuse_row_deletes(&self) {
        dbflux_storage::test_support::execute_batch_at(
            &self.db_path(),
            "CREATE TRIGGER refuse_delete BEFORE DELETE ON cfg_auth_profiles \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");
    }
}

fn profile(name: &str, secrets: &[(&str, &str)]) -> AuthProfile {
    AuthProfile {
        id: Uuid::new_v4(),
        name: name.to_string(),
        provider_id: "custom".to_string(),
        fields: HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
        secret_fields: secrets
            .iter()
            .map(|(field, value)| (field.to_string(), SecretString::from(value.to_string())))
            .collect(),
        enabled: true,
        read_only: false,
        dangling_origin: None,
    }
}

fn deferred_ticket(save: AuthProfileSave) -> crate::access_write::AuthWriteTicket {
    match save {
        AuthProfileSave::Deferred(ticket) => ticket,
        AuthProfileSave::Finished(_) => panic!("the write should have been handed to the sink"),
    }
}

fn finished(save: AuthProfileSave) -> AuthWriteOutcome {
    match save {
        AuthProfileSave::Finished(outcome) => outcome,
        AuthProfileSave::Deferred(_) => panic!("the write should have run on the caller"),
    }
}

const STORED: AuthWriteOutcome = AuthWriteOutcome::Stored {
    secrets_persisted: true,
};

fn set_secret(profile: &mut AuthProfile, field: &str, value: &str) {
    profile
        .secret_fields
        .insert(field.to_string(), SecretString::from(value.to_string()));
}

#[test]
fn without_a_sink_an_add_stores_the_row_and_the_secrets_before_returning() {
    let mut fixture = Fixture::synchronous();
    let added = profile("corp", &[("token", "fake-one")]);

    let outcome = finished(fixture.state.add_auth_profile(added.clone()));

    assert_eq!(outcome, STORED);
    assert_eq!(fixture.stored_profiles().len(), 1);
    assert!(fixture.keyring_holds(added.id, "token", "fake-one"));
    assert_eq!(fixture.state.pending_auth_write_count(), 0);
}

#[test]
fn with_a_sink_the_list_changes_at_once_and_nothing_is_stored_until_it_runs() {
    let mut fixture = Fixture::deferred();
    let added = profile("corp", &[("token", "fake-one")]);

    let ticket = deferred_ticket(fixture.state.add_auth_profile(added.clone()));

    assert_eq!(fixture.state.list_auth_profiles().len(), 1);
    assert!(fixture.stored_profiles().is_empty(), "no row yet");
    assert!(fixture.keyring_is_empty(), "no secret before the row");
    assert_eq!(fixture.queued(), 1);

    let completions = fixture.run_all();

    assert_eq!(completions.len(), 1);
    assert_eq!(completions[0].ticket, ticket);
    assert_eq!(completions[0].outcome, STORED);
    assert_eq!(fixture.stored_profiles().len(), 1);
    assert_eq!(fixture.stored_secret_names(added.id), vec!["token"]);
    assert!(fixture.keyring_holds(added.id, "token", "fake-one"));
}

#[test]
fn a_failed_row_write_stores_no_secret_and_reports_the_row_as_not_stored() {
    let mut fixture = Fixture::deferred();
    fixture.refuse_rows("cfg_auth_profiles");
    let added = profile("corp", &[("token", "fake-one")]);
    let _ticket = deferred_ticket(fixture.state.add_auth_profile(added.clone()));

    let completions = fixture.run_all();

    assert_eq!(completions[0].outcome, AuthWriteOutcome::RowNotStored);
    assert!(!completions[0].outcome.secrets_persisted());
    assert!(fixture.stored_profiles().is_empty());
    assert!(fixture.keyring_is_empty(), "no secret without its row");
    assert_eq!(fixture.state.list_auth_profiles().len(), 1, "no rollback");
    assert_eq!(fixture.state.pending_auth_write_count(), 0);
}

#[test]
fn a_keyring_that_refuses_the_write_is_reported_in_the_outcome() {
    let mut fixture = Fixture::deferred();
    fixture.keyring.refuse_writes.store(true, Ordering::SeqCst);
    let added = profile("corp", &[("token", "fake-one")]);
    let _ticket = deferred_ticket(fixture.state.add_auth_profile(added.clone()));

    let completions = fixture.run_all();

    assert_eq!(
        completions[0].outcome,
        AuthWriteOutcome::Stored {
            secrets_persisted: false
        }
    );
    assert_eq!(fixture.stored_profiles().len(), 1, "the row is stored");
    assert!(fixture.keyring_is_empty());
}

#[test]
fn a_profile_without_secrets_reports_them_persisted() {
    let mut fixture = Fixture::deferred();
    fixture.keyring.refuse_writes.store(true, Ordering::SeqCst);
    let _ticket = deferred_ticket(fixture.state.add_auth_profile(profile("plain", &[])));

    let completions = fixture.run_all();

    assert_eq!(completions[0].outcome, STORED);
}

#[test]
fn an_update_deletes_the_orphaned_secret_only_after_its_row_is_stored() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one"), ("extra", "fake-two")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();

    let mut edited = original.clone();
    edited.secret_fields.remove("extra");
    set_secret(&mut edited, "token", "fake-three");
    let _ticket = deferred_ticket(fixture.state.update_auth_profile(edited));

    assert!(
        fixture.keyring_has(original.id, "extra"),
        "the orphan is still there while the row is unstored"
    );
    assert!(fixture.keyring_holds(original.id, "token", "fake-one"));

    let completions = fixture.run_all();

    assert_eq!(completions[0].outcome, STORED);
    assert!(!fixture.keyring_has(original.id, "extra"));
    assert!(fixture.keyring_holds(original.id, "token", "fake-three"));
    assert_eq!(fixture.stored_secret_names(original.id), vec!["token"]);
}

#[test]
fn an_update_whose_row_write_fails_leaves_the_previous_row_and_secrets_usable() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one"), ("extra", "fake-two")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();
    fixture.refuse_rows("cfg_auth_profile_fields");

    let mut edited = original.clone();
    edited.name = "renamed".to_string();
    edited.secret_fields.remove("extra");
    set_secret(&mut edited, "token", "fake-three");
    let _ticket = deferred_ticket(fixture.state.update_auth_profile(edited));
    let completions = fixture.run_all();

    assert_eq!(completions[0].outcome, AuthWriteOutcome::RowNotStored);
    let stored = fixture.stored_profiles();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].name, "corp", "the previous row is intact");
    assert_eq!(
        fixture.stored_secret_names(original.id),
        vec!["extra", "token"]
    );
    assert!(
        fixture.keyring_holds(original.id, "token", "fake-one"),
        "the secret the stored row refers to is unchanged"
    );
    assert!(
        fixture.keyring_holds(original.id, "extra", "fake-two"),
        "a secret the stored row refers to is not deleted"
    );
}

#[test]
fn a_remove_deletes_the_keyring_entries_after_the_row_is_deleted() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();

    let removed = fixture
        .state
        .remove_auth_profile(0)
        .expect("removed profile");

    assert_eq!(removed.id, original.id);
    assert!(fixture.state.list_auth_profiles().is_empty());
    assert_eq!(
        fixture.stored_profiles().len(),
        1,
        "the row waits for the executor"
    );
    assert!(
        fixture.keyring_has(original.id, "token"),
        "entries wait for the row"
    );

    fixture.run_all();

    assert!(fixture.stored_profiles().is_empty());
    assert!(fixture.keyring_is_empty());
    assert_eq!(fixture.state.pending_auth_write_count(), 0);
}

#[test]
fn a_remove_whose_row_delete_fails_keeps_the_keyring_entries() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();
    fixture.refuse_row_deletes();

    let _removed = fixture
        .state
        .remove_auth_profile(0)
        .expect("removed profile");
    fixture.run_all();

    assert_eq!(
        fixture.stored_profiles().len(),
        1,
        "the row is still stored"
    );
    assert!(
        fixture.keyring_holds(original.id, "token", "fake-one"),
        "the stored row still has its secret"
    );
    assert_eq!(fixture.state.pending_auth_write_count(), 0);
}

#[test]
fn two_updates_end_with_the_last_ones_row_and_secrets() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();

    let mut first = original.clone();
    first.name = "first".to_string();
    first.secret_fields.clear();
    let mut second = original.clone();
    second.name = "second".to_string();
    set_secret(&mut second, "token", "fake-two");
    let _saved = fixture.state.update_auth_profile(first);
    let _saved = fixture.state.update_auth_profile(second);

    let completions = fixture.run_all();

    assert_eq!(completions.len(), 2);
    let stored = fixture.stored_profiles();
    assert_eq!(stored[0].name, "second");
    assert_eq!(fixture.stored_secret_names(original.id), vec!["token"]);
    assert!(fixture.keyring_holds(original.id, "token", "fake-two"));
}

#[test]
fn an_update_followed_by_a_remove_ends_removed_with_no_keyring_entries() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();

    let mut edited = original.clone();
    edited.name = "edited".to_string();
    let _saved = fixture.state.update_auth_profile(edited);
    let _removed = fixture
        .state
        .remove_auth_profile(0)
        .expect("removed profile");

    fixture.run_all();

    assert!(fixture.stored_profiles().is_empty());
    assert!(fixture.keyring_is_empty());
}

#[test]
fn an_add_followed_by_a_remove_before_the_executor_runs_ends_removed() {
    let mut fixture = Fixture::deferred();
    let added = profile("corp", &[("token", "fake-one")]);
    let _saved = fixture.state.add_auth_profile(added);
    let _removed = fixture
        .state
        .remove_auth_profile(0)
        .expect("removed profile");

    fixture.run_all();

    assert!(fixture.stored_profiles().is_empty());
    assert!(fixture.keyring_is_empty());
}

#[test]
fn an_update_of_an_unknown_profile_writes_nothing() {
    let mut fixture = Fixture::deferred();

    let outcome = finished(
        fixture
            .state
            .update_auth_profile(profile("ghost", &[("token", "fake-one")])),
    );

    assert_eq!(outcome, STORED);
    assert_eq!(fixture.queued(), 0);
    assert!(fixture.keyring_is_empty());
}

#[test]
fn a_queued_write_holds_no_secret_value() {
    let mut fixture = Fixture::deferred();
    let _saved = fixture
        .state
        .add_auth_profile(profile("corp", &[("token", "fake-one-value")]));

    let writes = fixture.sink.0.lock().expect("recorded writes").clone();
    assert_eq!(writes.len(), 1);
    let crate::access_write::AccessWriteKind::SaveAuthProfile { row, .. } = writes[0].kind() else {
        panic!("the queued write saves an auth profile");
    };

    assert_eq!(
        row.fields,
        HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
        "the row holds only the plain fields"
    );
    assert_eq!(
        row.secret_field_names,
        std::collections::BTreeSet::from(["token".to_string()]),
        "the secret fields appear by name only"
    );

    // Nothing in the row, wherever it is held, carries the secret value.
    let held_values = row
        .fields
        .iter()
        .flat_map(|(name, value)| [name.as_str(), value.as_str()])
        .chain(row.secret_field_names.iter().map(String::as_str))
        .chain([row.name.as_str(), row.provider_id.as_str()]);
    for held in held_values {
        assert!(!held.contains("fake-one-value"), "{held:?} holds a secret");
    }

    // The Debug output is what reaches logs.
    let printed = format!("{writes:?}");
    assert!(
        !printed.contains("fake-one-value"),
        "the write prints no secret"
    );
    assert!(printed.contains("token"), "it names the field to reference");
}

#[test]
fn pending_secret_values_are_dropped_when_the_write_completes_or_fails() {
    let mut fixture = Fixture::deferred();
    let first = profile("first", &[("token", "fake-one")]);
    let second = profile("second", &[("token", "fake-two")]);
    let _saved = fixture.state.add_auth_profile(first);
    let _saved = fixture.state.add_auth_profile(second);
    assert_eq!(fixture.state.pending_auth_write_count(), 2);

    fixture.refuse_rows("cfg_auth_profiles");
    fixture.run_all();

    assert_eq!(fixture.state.pending_auth_write_count(), 0);
}

/// Connection profiles hold no foreign key to auth profile rows, so the
/// profile write is queued at once, behind the auth write in request order,
/// with nothing to wait for; both end up stored.
#[test]
fn an_auth_write_and_a_connection_profile_write_are_both_queued_at_once_and_both_stored() {
    let mut fixture = Fixture::deferred();
    let _saved = fixture.state.add_auth_profile(profile("corp", &[]));
    let connection =
        dbflux_core::ConnectionProfile::new("pg", dbflux_core::DbConfig::default_postgres());
    fixture.state.add_profile_in_folder(connection, None);

    assert_eq!(fixture.queued(), 2, "both writes were requested");
    assert!(
        load_config(&fixture.reader())
            .expect("load configuration")
            .profiles
            .is_empty()
    );

    fixture.run_all();

    let loaded = load_config(&fixture.reader()).expect("load configuration");
    assert_eq!(loaded.profiles.len(), 1);
    assert_eq!(loaded.auth_profiles.len(), 1);
}

impl Fixture {
    fn accept_rows(&self, table: &str) {
        dbflux_storage::test_support::execute_batch_at(
            &self.db_path(),
            &format!(
                "DROP TRIGGER refuse_{table}; DROP TRIGGER refuse_{table}_edit; \
                 DROP TRIGGER IF EXISTS refuse_field_delete;"
            ),
        )
        .expect("remove triggers");
    }

    /// A stored profile with two keyring fields, "token" and "extra", after
    /// which the fields table refuses writes.
    fn stored_with_two_fields() -> (Self, AuthProfile) {
        let mut fixture = Self::deferred();
        let original = profile("corp", &[("token", "fake-one"), ("extra", "fake-two")]);
        let _saved = fixture.state.add_auth_profile(original.clone());
        fixture.run_all();
        fixture.refuse_rows("cfg_auth_profile_fields");
        (fixture, original)
    }
}

#[test]
fn a_secret_dropped_by_a_failed_update_is_deleted_when_the_profile_is_removed() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut edited = original.clone();
    edited.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(edited);
    fixture.run_all();

    let _removed = fixture.state.remove_auth_profile(0).expect("removed");
    fixture.run_all();

    assert!(fixture.stored_profiles().is_empty());
    assert!(!fixture.keyring_has(original.id, "extra"));
    assert!(fixture.keyring_is_empty());
}

#[test]
fn a_secret_dropped_by_a_failed_update_is_deleted_by_the_next_stored_update() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut edited = original.clone();
    edited.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(edited.clone());
    fixture.run_all();
    fixture.accept_rows("cfg_auth_profile_fields");

    edited.name = "renamed".to_string();
    let _saved = fixture.state.update_auth_profile(edited);
    fixture.run_all();

    assert_eq!(fixture.stored_secret_names(original.id), vec!["token"]);
    assert!(!fixture.keyring_has(original.id, "extra"));
    assert!(fixture.keyring_holds(original.id, "token", "fake-one"));
}

#[test]
fn fields_dropped_by_two_failed_updates_are_all_deleted_by_a_stored_one() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut first = original.clone();
    first.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(first.clone());
    fixture.run_all();
    let mut second = first.clone();
    second.secret_fields.remove("token");
    let _saved = fixture.state.update_auth_profile(second.clone());
    fixture.run_all();
    fixture.accept_rows("cfg_auth_profile_fields");

    second.name = "renamed".to_string();
    let _saved = fixture.state.update_auth_profile(second);
    fixture.run_all();

    assert!(fixture.stored_secret_names(original.id).is_empty());
    assert!(fixture.keyring_is_empty());
}

#[test]
fn a_field_dropped_by_a_failed_update_and_brought_back_keeps_its_new_value() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut dropped = original.clone();
    dropped.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(dropped.clone());
    fixture.run_all();
    fixture.accept_rows("cfg_auth_profile_fields");

    set_secret(&mut dropped, "extra", "fake-new");
    let _saved = fixture.state.update_auth_profile(dropped);
    fixture.run_all();

    assert_eq!(
        fixture.stored_secret_names(original.id),
        vec!["extra", "token"]
    );
    assert!(fixture.keyring_holds(original.id, "extra", "fake-new"));
}

/// The unconfirmed set lives in memory only. After a restart the stored row
/// is the truth: it still references both fields and both entries are still
/// in the keyring, so nothing is orphaned and nothing needs persisting.
#[test]
fn after_a_failed_update_the_stored_row_still_references_every_field() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut edited = original.clone();
    edited.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(edited);
    fixture.run_all();

    assert_eq!(
        fixture.stored_secret_names(original.id),
        vec!["extra", "token"]
    );
    assert!(fixture.keyring_holds(original.id, "extra", "fake-two"));
    assert!(fixture.keyring_holds(original.id, "token", "fake-one"));
}

#[test]
fn a_field_dropped_by_a_failed_update_is_deleted_without_a_sink_too() {
    let mut fixture = Fixture::synchronous();
    let original = profile("corp", &[("token", "fake-one"), ("extra", "fake-two")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.refuse_rows("cfg_auth_profile_fields");
    let mut edited = original.clone();
    edited.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(edited.clone());
    fixture.accept_rows("cfg_auth_profile_fields");

    edited.name = "renamed".to_string();
    let _saved = fixture.state.update_auth_profile(edited);

    assert!(!fixture.keyring_has(original.id, "extra"));
    assert_eq!(fixture.stored_secret_names(original.id), vec!["token"]);
}

#[test]
fn a_field_dropped_by_an_update_that_fails_while_a_remove_is_queued_is_deleted() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut edited = original.clone();
    edited.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(edited);
    let _removed = fixture.state.remove_auth_profile(0).expect("removed");

    fixture.run_all();

    assert!(fixture.stored_profiles().is_empty());
    assert!(fixture.keyring_is_empty());
}

#[test]
fn a_field_dropped_by_an_update_that_fails_while_another_is_queued_is_deleted() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut first = original.clone();
    first.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(first.clone());
    first.name = "renamed".to_string();
    let _saved = fixture.state.update_auth_profile(first);

    let failed = fixture.run_next().expect("first completion");
    assert_eq!(failed.outcome, AuthWriteOutcome::RowNotStored);
    fixture.accept_rows("cfg_auth_profile_fields");
    fixture.run_next().expect("second completion");

    assert_eq!(fixture.stored_secret_names(original.id), vec!["token"]);
    assert!(!fixture.keyring_has(original.id, "extra"));
    assert!(fixture.keyring_holds(original.id, "token", "fake-one"));
}

/// A name the new row references is never deleted as an orphan, even when
/// its keyring write fails. Passes before and after the fix.
#[test]
fn a_kept_field_whose_keyring_write_fails_keeps_its_previous_value() {
    let mut fixture = Fixture::deferred();
    let original = profile("corp", &[("token", "fake-one")]);
    let _saved = fixture.state.add_auth_profile(original.clone());
    fixture.run_all();
    fixture.keyring.refuse_writes.store(true, Ordering::SeqCst);

    let mut edited = original.clone();
    set_secret(&mut edited, "token", "fake-new");
    let _saved = fixture.state.update_auth_profile(edited);
    fixture.run_all();

    assert!(fixture.keyring_holds(original.id, "token", "fake-one"));
}

#[test]
fn a_field_brought_back_after_a_failed_drop_keeps_its_entry_when_the_keyring_refuses() {
    let (mut fixture, original) = Fixture::stored_with_two_fields();
    let mut dropped = original.clone();
    dropped.secret_fields.remove("extra");
    let _saved = fixture.state.update_auth_profile(dropped.clone());
    fixture.run_all();
    fixture.accept_rows("cfg_auth_profile_fields");
    fixture.keyring.refuse_writes.store(true, Ordering::SeqCst);

    set_secret(&mut dropped, "extra", "fake-new");
    let _saved = fixture.state.update_auth_profile(dropped);
    let completions = fixture.run_all();

    assert_eq!(
        completions.last().map(|completion| completion.outcome),
        Some(AuthWriteOutcome::Stored {
            secrets_persisted: false
        })
    );
    assert_eq!(
        fixture.stored_secret_names(original.id),
        vec!["extra", "token"]
    );
    assert!(fixture.keyring_holds(original.id, "extra", "fake-two"));
}
