//! The saved secrets of SSH tunnels that took another id.

use std::sync::{PoisonError, RwLock};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{DbError, SecretStore, ssh_tunnel_secret_ref};
use dbflux_storage::{ChangeTracking, bootstrap::StorageRuntime, error::StorageError};
use uuid::Uuid;

#[cfg(test)]
pub(crate) mod tests;

/// Why a secret still waits. Neither cause carries the secret.
#[derive(Debug, thiserror::Error)]
pub enum MoveError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Keyring(Box<DbError>),
}

/// Moves the secrets that wait, oldest first. Every step can be run again, so
/// one that fails leaves its row and those after it for the next call: a later
/// rename may start where an earlier one ends. Without a keyring all of them
/// wait.
///
/// It blocks on the keyring, so it does not run on the UI thread. The caller
/// holds the lock of the store for the whole call, which is what keeps
/// [`save_tunnel_secret`] from saving between a read and a write of a move.
pub fn move_tunnel_secrets(
    tracking: &ChangeTracking,
    store: &dyn SecretStore,
) -> Result<(), MoveError> {
    for waiting in tracking.secret_moves()? {
        // A store without a keyring answers that every call worked.
        if !store.is_available() {
            break;
        }

        // The application loads no tunnel with another kind of id, so none of
        // those has a secret.
        let ids = Uuid::parse_str(&waiting.from).ok();
        if let (Some(from), Ok(to)) = (ids, Uuid::parse_str(&waiting.to)) {
            let (from, to) = (ssh_tunnel_secret_ref(&from), ssh_tunnel_secret_ref(&to));
            match waiting.replaced {
                true => store.delete(&from),
                false => move_secret(store, &from, &to),
            }
            .map_err(|error| MoveError::Keyring(Box::new(error)))?;
        }

        tracking.finish_secret_move(&waiting)?;
    }

    Ok(())
}

/// Saves the secret of a tunnel. One that still waits to be moved to this id is
/// older, and does not replace it later. That is recorded first, and undone if
/// the keyring refuses: recorded after, a failure would leave the older one to
/// overwrite this.
pub fn save_tunnel_secret(
    runtime: &StorageRuntime,
    store: &RwLock<Box<dyn SecretStore>>,
    id: &Uuid,
    secret: &SecretString,
) -> Result<(), MoveError> {
    let store = store.write().unwrap_or_else(PoisonError::into_inner);

    if !store.is_available() {
        log::warn!("Secret store unavailable; SSH tunnel secret was NOT persisted");
        return Ok(());
    }

    let tracking = runtime.change_tracking()?;
    let older = tracking.replace_secret_moves_to(&id.to_string())?;

    if let Err(error) = store.set(&ssh_tunnel_secret_ref(id), secret) {
        if let Err(error) = tracking.keep_secret_moves(&older) {
            log::error!("An SSH tunnel secret that waited to be moved was dropped: {error}");
        }
        return Err(MoveError::Keyring(Box::new(error)));
    }

    Ok(())
}

#[allow(clippy::result_large_err)]
fn move_secret(store: &dyn SecretStore, from: &str, to: &str) -> Result<(), DbError> {
    let Some(secret) = store.get(from)? else {
        return Ok(());
    };

    store.set(to, &secret)?;
    store.delete(from)
}
