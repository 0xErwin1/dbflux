//! The two choices of each kind on this desktop: whether what is created here
//! goes up, and whether what others created comes down. The choice is of this
//! desktop and is kept here, not in the account, so it stays while no kind is
//! synced and a build that does not know the table leaves it alone.

use rusqlite::{Connection, OptionalExtension, params};

use super::{ChangeTracking, SyncCollection, choice};
use crate::error::StorageError;

/// The choices of one kind on this desktop, both on until it chooses. They are
/// about items that are not shared yet: one that is already on both sides
/// moves in both directions whatever the choices say.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KindDirections {
    /// Whether what is created here goes up.
    pub upload: bool,
    /// Whether what others created comes down.
    pub download: bool,
}

impl Default for KindDirections {
    fn default() -> Self {
        Self {
            upload: true,
            download: true,
        }
    }
}

impl ChangeTracking {
    /// The choices of every kind this build knows, of this desktop. Readable
    /// while tracking is off: the choice is made before the first sync of a
    /// kind, so that nothing goes up or down before it. The rows of kinds a
    /// newer build chose are left alone.
    pub fn directions(&self) -> Result<Vec<(SyncCollection, KindDirections)>, StorageError> {
        let mut directions = Vec::new();
        for collection in SyncCollection::ALL {
            directions.push((collection, self.direction(collection)?));
        }

        Ok(directions)
    }

    /// The choices of one kind, both on until the desktop chooses.
    pub fn direction(&self, collection: SyncCollection) -> Result<KindDirections, StorageError> {
        Ok(stored(&self.conn, collection)?.unwrap_or_default())
    }

    /// Saves the choices of one kind, in one write with what they mean here:
    /// turning both off stops the kind on this desktop, keeping its items,
    /// and turning one on again makes the kind wait for the review of its
    /// first sync. A choice that changes nothing writes nothing.
    pub fn set_direction(
        &self,
        collection: SyncCollection,
        directions: KindDirections,
    ) -> Result<(), StorageError> {
        self.change_kinds(|conn| set_direction(conn, collection, directions, true))
    }

    /// Saves the choices of one kind without changing the kind here: for one
    /// that is being deleted from the server, which stopping the kind here
    /// would cancel, leaving the rest of its records on the server. The
    /// deletion turns the kind off here once it is done, and the choices
    /// hold from then on.
    pub fn set_direction_without_stopping(
        &self,
        collection: SyncCollection,
        directions: KindDirections,
    ) -> Result<(), StorageError> {
        self.change_kinds(|conn| set_direction(conn, collection, directions, false))
    }
}

/// One transaction: the record of the choice and what it means for the kind
/// here, so that a cut between them cannot leave a choice the round does not
/// follow.
fn set_direction(
    conn: &Connection,
    collection: SyncCollection,
    directions: KindDirections,
    may_stop_the_kind: bool,
) -> Result<(), StorageError> {
    let saved = stored(conn, collection)?.unwrap_or_default();
    if saved == directions {
        return Ok(());
    }

    conn.execute(
        "INSERT INTO cfg_sync_directions (collection, upload, download)
         VALUES (?1, ?2, ?3)
         ON CONFLICT (collection) DO UPDATE
         SET upload = excluded.upload, download = excluded.download",
        params![collection.name(), directions.upload, directions.download],
    )?;

    // Turning both off stops the kind here; turning one on again waits for
    // the review of a first sync, which is what turning the kind on does.
    // Neither happens while the kind is being deleted from the server.
    let both_off = !directions.upload && !directions.download;
    let again = (!saved.upload && directions.upload) || (!saved.download && directions.download);
    if may_stop_the_kind && (both_off || again) {
        choice::disable(conn, collection)?;
    }

    Ok(())
}

fn stored(
    conn: &Connection,
    collection: SyncCollection,
) -> Result<Option<KindDirections>, StorageError> {
    Ok(conn
        .query_row(
            "SELECT upload, download FROM cfg_sync_directions WHERE collection = ?1",
            [collection.name()],
            |row| {
                Ok(KindDirections {
                    upload: row.get(0)?,
                    download: row.get(1)?,
                })
            },
        )
        .optional()?)
}
