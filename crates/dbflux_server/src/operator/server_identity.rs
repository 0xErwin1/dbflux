//! The daemon's own id, kept in its `dbflux.db`.
//!
//! The hello precedes the unlock, so the id cannot live in the sealed store.
//! It is random, created the first time the daemon opens its database and
//! never changes, and it is not derived from the host.

use std::path::Path;

use dbflux_storage::repositories::server_identity::ServerIdentityRepository;
use uuid::Uuid;

/// The id stored in the database at `path`, minted on the first call. `None`
/// when there is no database or it cannot give one: the hello then omits the
/// id, which the protocol allows, and the reason is logged.
pub(crate) fn load(path: Option<&Path>) -> Option<Uuid> {
    let path = path?;
    match ServerIdentityRepository::open_at(path).and_then(|repository| repository.get_or_create())
    {
        Ok(id) => Some(id),
        Err(error) => {
            log::warn!("the daemon could not read or create its server id: {error}");
            None
        }
    }
}
