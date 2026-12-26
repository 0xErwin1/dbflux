use std::any::Any;
use std::collections::HashMap;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use dbflux_sync_client::{KeyRef, Keyring, KeyringError};
use keyring::credential::CredentialApi;

use super::{CALL_BOUND, OpenEntry, SystemKeyring};

const ACCOUNT: &str = "dbflux:sync:stable:account:device";
const SECRET: &str = "very-secret-key-material";
const LONG: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(50);

/// What the fake answers instead of doing the call.
#[derive(Debug, Clone, Copy)]
enum Answer {
    NoEntry,
    NoStorageAccess,
    PlatformFailure,
    BadEncoding,
    TooLong,
    Invalid,
    Ambiguous,
    Panic,
}

impl Answer {
    fn error(self) -> keyring::Error {
        match self {
            Self::NoEntry => keyring::Error::NoEntry,
            Self::NoStorageAccess => keyring::Error::NoStorageAccess("locked".into()),
            Self::PlatformFailure => keyring::Error::PlatformFailure("no service".into()),
            Self::BadEncoding => keyring::Error::BadEncoding(SECRET.into()),
            Self::TooLong => keyring::Error::TooLong("user".into(), 1),
            Self::Invalid => keyring::Error::Invalid("user".into(), "empty".into()),
            Self::Ambiguous => keyring::Error::Ambiguous(Vec::new()),
            Self::Panic => panic!("the platform store panicked"),
        }
    }
}

#[derive(Default)]
struct State {
    entries: Mutex<HashMap<(String, String), Vec<u8>>>,
    calls: Mutex<Vec<&'static str>>,
    answer: Mutex<Option<Answer>>,
    /// A delete says that it worked and leaves the entry, as on macOS when the
    /// keychain refuses it.
    deletes_nothing: Mutex<bool>,
    /// The next call waits until the test sends, or drops the sender.
    gate: Mutex<Option<Receiver<()>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl State {
    fn enter(&self, call: &'static str) -> keyring::Result<()> {
        let gate = lock(&self.gate).take();
        if let Some(gate) = gate {
            // A dropped sender releases the call as well.
            gate.recv().ok();
        }

        lock(&self.calls).push(call);

        let answer = *lock(&self.answer);
        answer.map_or(Ok(()), |answer| Err(answer.error()))
    }

    fn block_next_call(&self) -> Sender<()> {
        let (release, gate) = channel();
        *lock(&self.gate) = Some(gate);
        release
    }

    fn answer_with(&self, answer: Option<Answer>) {
        *lock(&self.answer) = answer;
    }

    fn calls(&self) -> Vec<&'static str> {
        lock(&self.calls).clone()
    }
}

struct Fake {
    state: Arc<State>,
    entry_id: (String, String),
}

impl CredentialApi for Fake {
    fn set_secret(&self, secret: &[u8]) -> keyring::Result<()> {
        self.state.enter("store")?;
        let mut entries = lock(&self.state.entries);
        entries.insert(self.entry_id.clone(), secret.to_vec());
        Ok(())
    }

    fn get_secret(&self) -> keyring::Result<Vec<u8>> {
        self.state.enter("load")?;
        let entries = lock(&self.state.entries);
        entries
            .get(&self.entry_id)
            .cloned()
            .ok_or(keyring::Error::NoEntry)
    }

    fn delete_credential(&self) -> keyring::Result<()> {
        self.state.enter("delete")?;
        if *lock(&self.state.deletes_nothing) {
            return Ok(());
        }

        let mut entries = lock(&self.state.entries);
        entries
            .remove(&self.entry_id)
            .map(drop)
            .ok_or(keyring::Error::NoEntry)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A keyring over a store in memory: no test here reaches the one of the system.
fn fake(bound: Duration) -> (SystemKeyring, Arc<State>) {
    let state = Arc::new(State::default());
    let held = state.clone();
    let open: OpenEntry = Arc::new(move |service, account| {
        Ok(keyring::Entry::new_with_credential(Box::new(Fake {
            state: held.clone(),
            entry_id: (service.to_owned(), account.to_owned()),
        })))
    });

    (SystemKeyring::with_opener(bound, open), state)
}

fn every_call(keyring: &SystemKeyring) -> [KeyringError; 3] {
    [
        keyring.store_in(ACCOUNT, SECRET).expect_err("store"),
        keyring.load_from(ACCOUNT).expect_err("load"),
        keyring.delete_from(ACCOUNT).expect_err("delete"),
    ]
}

#[test]
fn keeps_reads_and_deletes_an_entry() {
    let (keyring, state) = fake(LONG);

    assert_eq!(keyring.store_in(ACCOUNT, SECRET), Ok(()));
    let entry_id = ("dbflux-sync".to_owned(), ACCOUNT.to_owned());
    assert_eq!(
        lock(&state.entries).get(&entry_id),
        Some(&SECRET.as_bytes().to_vec())
    );
    assert_eq!(*keyring.load_from(ACCOUNT).expect("load"), SECRET);
    assert_eq!(keyring.delete_from(ACCOUNT), Ok(()));
    assert_eq!(keyring.load_from(ACCOUNT), Err(KeyringError::NotFound));
    assert_eq!(keyring.delete_from(ACCOUNT), Err(KeyringError::NotFound));
}

#[test]
fn each_key_has_its_own_entry() {
    let (keyring, _state) = fake(LONG);
    let (one, other) = (KeyRef::sample("stable", 1), KeyRef::sample("stable", 2));

    keyring.store(&one, SECRET).expect("store");
    keyring.store(&other, "other").expect("store");

    assert_eq!(*keyring.load(&one).expect("load"), SECRET);
    assert_eq!(keyring.delete(&one), Ok(()));
    assert_eq!(keyring.load(&one), Err(KeyringError::NotFound));
    assert_eq!(*keyring.load(&other).expect("load"), "other");
}

#[test]
fn a_delete_that_leaves_the_entry_is_no_success() {
    let (keyring, state) = fake(LONG);
    keyring.store_in(ACCOUNT, SECRET).expect("store");
    *lock(&state.deletes_nothing) = true;

    assert_eq!(keyring.delete_from(ACCOUNT), Err(KeyringError::Failed));
    assert_eq!(*keyring.load_from(ACCOUNT).expect("load"), SECRET);
}

#[test]
fn maps_each_error_of_the_keyring() {
    let no_access = match cfg!(target_os = "macos") {
        true => KeyringError::Unavailable,
        false => KeyringError::Locked,
    };

    for (answer, expected) in [
        (Answer::NoEntry, KeyringError::NotFound),
        (Answer::NoStorageAccess, no_access),
        (Answer::PlatformFailure, KeyringError::Unavailable),
        (Answer::BadEncoding, KeyringError::Failed),
        (Answer::TooLong, KeyringError::Failed),
        (Answer::Invalid, KeyringError::Failed),
        (Answer::Ambiguous, KeyringError::Failed),
    ] {
        let (keyring, state) = fake(LONG);
        state.answer_with(Some(answer));

        assert_eq!(every_call(&keyring), [expected; 3], "{answer:?}");
    }
}

#[test]
fn an_entry_that_does_not_open_is_an_error() {
    let open: OpenEntry = Arc::new(|_, _| Err(Answer::PlatformFailure.error()));
    let keyring = SystemKeyring::with_opener(LONG, open);

    assert_eq!(every_call(&keyring), [KeyringError::Unavailable; 3]);
}

#[test]
fn the_mock_store_is_no_keyring() {
    let open: OpenEntry = Arc::new(|service, account| {
        let builder = keyring::mock::default_credential_builder();
        let credential = builder.build(None, service, account)?;
        Ok(keyring::Entry::new_with_credential(credential))
    });
    let keyring = SystemKeyring::with_opener(LONG, open);

    assert_eq!(every_call(&keyring), [KeyringError::Unavailable; 3]);
}

#[test]
fn a_call_that_does_not_answer_in_time_is_locked() {
    assert_eq!(CALL_BOUND, Duration::from_secs(5));
    // Building one opens no entry.
    let system = SystemKeyring::new();
    assert_eq!(system.bound, CALL_BOUND);
    assert!(Arc::ptr_eq(&system.turn, &SystemKeyring::new().turn));

    let (keyring, state) = fake(SHORT);
    let _release = state.block_next_call();

    assert_eq!(keyring.store_in(ACCOUNT, SECRET), Err(KeyringError::Locked));
}

#[test]
fn calls_behind_a_stuck_one_do_not_reach_the_keyring() {
    let (mut keyring, state) = fake(SHORT);
    let release = state.block_next_call();

    assert_eq!(keyring.load_from(ACCOUNT), Err(KeyringError::Locked));
    for _ in 0..3 {
        assert_eq!(every_call(&keyring), [KeyringError::Locked; 3]);
    }

    release.send(()).expect("the first call still waits");
    keyring.bound = LONG;

    assert_eq!(keyring.load_from(ACCOUNT), Err(KeyringError::NotFound));
    assert_eq!(state.calls(), ["load", "load"]);
}

#[test]
fn the_wait_for_the_turn_counts_toward_the_bound() {
    let bound = Duration::from_secs(1);
    let (keyring, state) = fake(bound);
    let first = state.block_next_call();

    std::thread::scope(|scope| {
        scope.spawn(|| keyring.load_from(ACCOUNT));
        while lock(&state.gate).is_some() {
            std::thread::yield_now();
        }
        let _second = state.block_next_call();

        let started = Instant::now();
        let store = scope.spawn(|| keyring.store_in(ACCOUNT, SECRET));
        std::thread::sleep(bound * 7 / 10);
        first.send(()).expect("the first call still waits");

        assert_eq!(store.join().expect("store"), Err(KeyringError::Locked));
        assert!(started.elapsed() < bound * 3 / 2);
    });
}

#[test]
fn a_delete_runs_after_a_store_that_ends_late() {
    let (mut keyring, state) = fake(SHORT);
    let release = state.block_next_call();

    assert_eq!(keyring.store_in(ACCOUNT, SECRET), Err(KeyringError::Locked));
    keyring.bound = LONG;

    std::thread::scope(|scope| {
        let delete = scope.spawn(|| keyring.delete_from(ACCOUNT));
        std::thread::sleep(SHORT);
        release.send(()).expect("the store still waits");

        assert_eq!(delete.join().expect("delete"), Ok(()));
    });

    assert_eq!(state.calls(), ["store", "delete", "load"]);
    assert_eq!(keyring.load_from(ACCOUNT), Err(KeyringError::NotFound));
}

#[test]
fn a_call_that_panics_fails_and_frees_the_next_one() {
    let (keyring, state) = fake(LONG);
    state.answer_with(Some(Answer::Panic));

    assert_eq!(keyring.load_from(ACCOUNT), Err(KeyringError::Failed));
    state.answer_with(None);
    assert_eq!(keyring.store_in(ACCOUNT, SECRET), Ok(()));
}

#[test]
fn debug_and_errors_do_not_show_the_secret() {
    let (keyring, state) = fake(LONG);
    keyring.store_in(ACCOUNT, SECRET).expect("store");

    assert_eq!(format!("{keyring:?}"), "SystemKeyring { .. }");

    state.answer_with(Some(Answer::BadEncoding));
    let error = keyring.load_from(ACCOUNT).expect_err("load");

    assert_eq!(format!("{error} {error:?}"), "the keyring failed Failed");
}
