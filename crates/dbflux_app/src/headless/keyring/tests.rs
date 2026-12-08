use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{DbError, SecretStore};

use super::{KeyringReadGuard, SharedStore};

struct FixedStore;

impl SecretStore for FixedStore {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(Some(SecretString::from("original".to_string())))
    }

    fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        Ok(())
    }

    fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
        Ok(())
    }
}

fn slot() -> SharedStore {
    Arc::new(RwLock::new(Box::new(FixedStore)))
}

fn read_original(slot: &SharedStore) -> String {
    slot.read()
        .expect("slot lock")
        .get("any")
        .expect("read")
        .expect("a value")
        .expose_secret()
        .to_string()
}

#[test]
fn sequential_guards_leave_no_wrapper_around_the_store() {
    let slot = slot();

    for _ in 0..5 {
        let guard = KeyringReadGuard::install(slot.clone(), Duration::from_secs(1));
        assert_eq!(read_original(&slot), "original");

        // Every wrapper a guard installs shares its flag, so the flag is
        // referenced only here once no wrapper is left in the slot.
        let flag = guard.unanswered.clone();
        drop(guard);

        assert_eq!(Arc::strong_count(&flag), 1, "a wrapper outlived its guard");
        assert!(!flag.load(Ordering::SeqCst));
        assert_eq!(read_original(&slot), "original");
    }
}

#[test]
fn reads_stay_unbounded_after_the_guard_drops() {
    let slot = slot();
    drop(KeyringReadGuard::install(
        slot.clone(),
        Duration::from_millis(1),
    ));

    assert_eq!(read_original(&slot), "original");
}

struct BlockedStore {
    release: Mutex<Receiver<()>>,
}

impl SecretStore for BlockedStore {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        let _released = self
            .release
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv();
        Ok(Some(SecretString::from("late".to_string())))
    }

    fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        Ok(())
    }

    fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
        Ok(())
    }
}

#[test]
fn a_worker_still_holding_the_store_keeps_it_reachable_after_the_guard_drops() {
    let (release, receiver) = mpsc::channel();
    let slot: SharedStore = Arc::new(RwLock::new(Box::new(BlockedStore {
        release: Mutex::new(receiver),
    })));

    let guard = KeyringReadGuard::install(slot.clone(), Duration::from_millis(50));
    let timed_out = slot.read().expect("slot lock").get("any");
    assert!(matches!(timed_out, Err(DbError::Timeout)));
    assert!(guard.unanswered());
    drop(guard);

    drop(release);
    assert_eq!(read_original(&slot), "late");
}
