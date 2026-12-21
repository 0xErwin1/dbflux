//! Migration 059: the headless server's identity.
//!
//! Creates `cfg_server_identity`, a single-row table holding the random id the
//! daemon hands out in its hello and reports as its telemetry identity. It lives
//! in `dbflux.db` and not in the sealed secret store because the hello precedes
//! the unlock. The id is random and carries nothing about the host.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "059_cfg_server_identity"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS cfg_server_identity (
                id         INTEGER PRIMARY KEY CHECK (id = 1),
                server_id  TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            ",
        )
        .map_err(|source| MigrationError::Sqlite {
            path: std::path::PathBuf::from("<059_cfg_server_identity>"),
            source,
        })
    }
}
