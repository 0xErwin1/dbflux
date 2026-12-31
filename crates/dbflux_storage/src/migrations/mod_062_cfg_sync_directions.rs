//! Migration 062: the table of the choices of this desktop for each kind of
//! synced items: whether it uploads and whether it downloads. Both are on
//! until the desktop chooses. The choice is of the desktop and not of the
//! account, so a build that does not know the table leaves it alone.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "062_cfg_sync_directions"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS cfg_sync_directions (
                 collection TEXT    NOT NULL PRIMARY KEY,
                 upload     INTEGER NOT NULL,
                 download   INTEGER NOT NULL
             );",
        )?;

        Ok(())
    }
}
