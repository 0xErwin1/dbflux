//! Migration 058: linked machines.
//!
//! Creates `cfg_linked_machines`, one row per headless server the desktop
//! links to over SSH. A row carries the SSH destination and the fingerprint the
//! user confirmed at enrollment; it never carries a key, a password or a
//! secret. The pin file and its keyring copy are the trust anchor and live
//! outside this database.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "058_cfg_linked_machines"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS cfg_linked_machines (
                id                 TEXT PRIMARY KEY,
                display_name       TEXT NOT NULL,
                host               TEXT NOT NULL,
                port               INTEGER NOT NULL DEFAULT 22,
                user               TEXT NOT NULL,
                identity_file      TEXT,
                remote_socket_path TEXT NOT NULL,
                pinned_fingerprint TEXT,
                enrollment         TEXT NOT NULL DEFAULT 'unenrolled',
                position           INTEGER NOT NULL,
                created_at         TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at         TEXT NOT NULL DEFAULT (datetime('now'))
            );
            ",
        )
        .map_err(|source| MigrationError::Sqlite {
            path: std::path::PathBuf::from("<058_cfg_linked_machines>"),
            source,
        })
    }
}
