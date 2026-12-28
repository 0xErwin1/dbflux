use std::cell::Cell;

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{DbError, SecretStore, stand_in_system_secret_store};
use dbflux_storage::bootstrap::StorageRuntime;

use super::super::AppState;

thread_local! {
    static REQUESTS: Cell<usize> = const { Cell::new(0) };
}

/// Stands in for the system keyring, answering every read with a marker.
struct StandInStore;

impl SecretStore for StandInStore {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(Some(SecretString::from("stand-in")))
    }

    fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        Ok(())
    }

    fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
        Ok(())
    }
}

fn counted_stand_in() -> Box<dyn SecretStore> {
    REQUESTS.set(REQUESTS.get() + 1);
    Box::new(StandInStore)
}

fn stored_secret(state: &AppState) -> Option<String> {
    state
        .secret_store()
        .read()
        .expect("secret store lock")
        .get("any")
        .expect("read the secret")
        .map(|secret| secret.expose_secret().to_string())
}

#[test]
fn a_state_over_a_storage_runtime_never_asks_for_the_system_keyring() {
    let _stand_in = stand_in_system_secret_store(counted_stand_in);
    let runtime = StorageRuntime::in_memory().expect("storage runtime");

    let state = AppState::new_with_storage_runtime(runtime).expect("app state");

    assert_eq!(REQUESTS.get(), 0);
    assert_eq!(stored_secret(&state), None);
    assert!(
        !state
            .secret_store()
            .read()
            .expect("secret store lock")
            .is_available()
    );
}

#[test]
fn the_production_state_asks_for_the_system_keyring_once_and_uses_it() {
    let _stand_in = stand_in_system_secret_store(counted_stand_in);
    let runtime = StorageRuntime::in_memory().expect("storage runtime");

    let state = AppState::new_with_system_secret_store(runtime).expect("app state");

    assert_eq!(REQUESTS.get(), 1);
    assert_eq!(stored_secret(&state).as_deref(), Some("stand-in"));
}
