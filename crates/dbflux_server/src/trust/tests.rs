//! The pieces of `trust-client` the binary's own tests cannot reach: the root
//! refusal and the undo when an audit row cannot be written.

use std::sync::Mutex;

use dbflux_core::observability::types::EventRecord;
use dbflux_core::observability::{EventSink, EventSinkError};
use dbflux_storage::StorageRuntime;

use super::{
    AddOutcome, TrustError, TrustLock, add_trusted_client, check_client_id, refuse_root,
    remove_trusted_client,
};

/// A sink that keeps what it was given, or refuses everything.
struct Sink {
    fail: bool,
    events: Mutex<Vec<EventRecord>>,
}

impl Sink {
    fn recording() -> Self {
        Self {
            fail: false,
            events: Mutex::new(Vec::new()),
        }
    }

    fn failing() -> Self {
        Self {
            fail: true,
            events: Mutex::new(Vec::new()),
        }
    }

    fn actions(&self) -> Vec<String> {
        self.events
            .lock()
            .map(|events| events.iter().map(|event| event.action.clone()).collect())
            .unwrap_or_default()
    }
}

impl EventSink for Sink {
    fn record(&self, event: EventRecord) -> Result<EventRecord, EventSinkError> {
        if self.fail {
            return Err(EventSinkError::Storage(
                "the audit log is locked".to_string(),
            ));
        }
        if let Ok(mut events) = self.events.lock() {
            events.push(event.clone());
        }
        Ok(event)
    }
}

#[allow(clippy::expect_used, reason = "test fixture")]
fn runtime() -> StorageRuntime {
    StorageRuntime::in_memory().expect("an in-memory database")
}

#[allow(clippy::expect_used, reason = "test fixture")]
fn client_ids(runtime: &StorageRuntime) -> Vec<String> {
    runtime
        .governance_settings()
        .get_trusted_clients()
        .expect("read the trusted clients")
        .into_iter()
        .map(|client| client.client_id)
        .collect()
}

#[test]
fn root_is_refused_and_any_other_uid_is_not() {
    assert!(matches!(refuse_root(0), Err(TrustError::RunningAsRoot)));
    assert!(refuse_root(1).is_ok());
    assert!(refuse_root(1000).is_ok());
}

#[test]
fn client_ids_follow_the_rule_the_daemon_applies_to_its_identity_map() {
    assert!(check_client_id("claude").is_ok());
    assert!(check_client_id("claude-code.v2").is_ok());
    for refused in ["", "two words", "tab\there", "bell\u{7}"] {
        assert!(
            matches!(
                check_client_id(refused),
                Err(TrustError::InvalidClientId { .. })
            ),
            "{refused:?}"
        );
    }
}

#[test]
#[allow(clippy::expect_used, reason = "test body")]
fn an_audit_failure_on_add_restores_the_previous_list() {
    let runtime = runtime();
    let repository = runtime.governance_settings();
    let recording = Sink::recording();
    add_trusted_client(&repository, &recording, "first", None, 1000).expect("add the first");

    let error = add_trusted_client(&repository, &Sink::failing(), "second", None, 1000)
        .expect_err("the audit row cannot be written");

    assert!(
        matches!(error, TrustError::AuditFailed { restored: true, .. }),
        "{error}"
    );
    assert_eq!(client_ids(&runtime), ["first"]);
}

#[test]
#[allow(clippy::expect_used, reason = "test body")]
fn an_audit_failure_on_remove_puts_the_client_back() {
    let runtime = runtime();
    let repository = runtime.governance_settings();
    add_trusted_client(&repository, &Sink::recording(), "first", None, 1000).expect("add");

    let error = remove_trusted_client(&repository, &Sink::failing(), "first", 1000)
        .expect_err("the audit row cannot be written");

    assert!(matches!(
        error,
        TrustError::AuditFailed { restored: true, .. }
    ));
    assert_eq!(client_ids(&runtime), ["first"]);
}

#[test]
#[allow(clippy::expect_used, reason = "test body")]
fn an_unchanged_add_writes_no_audit_event() {
    let runtime = runtime();
    let repository = runtime.governance_settings();
    let sink = Sink::recording();
    assert_eq!(
        add_trusted_client(&repository, &sink, "first", None, 1000).expect("add"),
        AddOutcome::Created
    );

    let again = add_trusted_client(&repository, &sink, "first", None, 1000).expect("add again");

    assert_eq!(again, AddOutcome::Unchanged);
    assert_eq!(sink.actions(), ["config_create"]);
}

#[test]
#[allow(clippy::expect_used, reason = "test body")]
fn a_second_change_waits_until_the_first_has_finished() {
    use std::sync::mpsc;
    use std::time::Duration;

    let scratch = tempfile::tempdir().expect("a scratch directory");
    let database = scratch.path().join("dbflux.db");
    let first = TrustLock::acquire(&database).expect("the first lock");

    let (sender, receiver) = mpsc::channel();
    let waiter = std::thread::spawn({
        let database = database.clone();
        move || {
            let second = TrustLock::acquire(&database).expect("the second lock");
            sender.send(()).expect("report the second lock");
            drop(second);
        }
    });

    assert!(
        receiver.recv_timeout(Duration::from_millis(300)).is_err(),
        "the second change must not start while the first holds the lock"
    );
    drop(first);
    receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("the second change starts once the first is done");
    waiter.join().expect("the waiter finishes");
}
