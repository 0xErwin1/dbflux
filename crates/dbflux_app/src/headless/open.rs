use dbflux_storage::bootstrap::StorageRuntime;

use super::HeadlessError;
use crate::AppState;

/// Opens the user's storage and builds the same `AppState` the desktop app
/// builds, returning a storage failure instead of aborting.
pub fn open_app_state() -> Result<AppState, HeadlessError> {
    let runtime = dbflux_storage::bootstrap::initialize().map_err(storage_error)?;
    AppState::new_with_system_secret_store(runtime).map_err(storage_error)
}

/// Builds an `AppState` over an already opened storage runtime, without the
/// system keyring.
pub fn open_app_state_with_runtime(runtime: StorageRuntime) -> Result<AppState, HeadlessError> {
    AppState::new_with_storage_runtime(runtime).map_err(storage_error)
}

fn storage_error(error: dbflux_storage::error::StorageError) -> HeadlessError {
    HeadlessError::Storage(Box::new(error))
}
