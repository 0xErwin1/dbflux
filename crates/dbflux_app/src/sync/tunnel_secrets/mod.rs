//! The saved secrets of SSH tunnels that took another id.

use dbflux_core::{DbError, SecretStore, ssh_tunnel_secret_ref};
use dbflux_storage::{ChangeTracking, error::StorageError};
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
/// It blocks on the keyring, so it does not run on the UI thread.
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
            move_secret(
                store,
                &ssh_tunnel_secret_ref(&from),
                &ssh_tunnel_secret_ref(&to),
            )
            .map_err(|error| MoveError::Keyring(Box::new(error)))?;
        }

        tracking.finish_secret_move(&waiting)?;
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
