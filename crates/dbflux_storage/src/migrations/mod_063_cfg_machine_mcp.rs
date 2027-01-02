//! Migration 063: what this desktop lets its AI clients do on the connections
//! of a linked machine.
//!
//! A machine's connection has no profile row here, so its permissions hang from
//! the machine and the connection's id on it. Unlinking the machine deletes
//! them. A connection without a row is off.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "063_cfg_machine_mcp"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS cfg_machine_mcp_connections (
                machine_id    TEXT    NOT NULL,
                connection_id TEXT    NOT NULL,
                enabled       INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (machine_id, connection_id),
                FOREIGN KEY (machine_id)
                    REFERENCES cfg_linked_machines(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS cfg_machine_mcp_clients (
                machine_id    TEXT NOT NULL,
                connection_id TEXT NOT NULL,
                client_id     TEXT NOT NULL,
                PRIMARY KEY (machine_id, connection_id, client_id),
                FOREIGN KEY (machine_id, connection_id)
                    REFERENCES cfg_machine_mcp_connections(machine_id, connection_id)
                    ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS cfg_machine_mcp_grants (
                machine_id    TEXT NOT NULL,
                connection_id TEXT NOT NULL,
                client_id     TEXT NOT NULL,
                kind          TEXT NOT NULL CHECK (kind IN ('role', 'policy')),
                granted_id    TEXT NOT NULL,
                PRIMARY KEY (machine_id, connection_id, client_id, kind, granted_id),
                FOREIGN KEY (machine_id, connection_id, client_id)
                    REFERENCES cfg_machine_mcp_clients(machine_id, connection_id, client_id)
                    ON DELETE CASCADE
            );
            ",
        )?;

        Ok(())
    }
}
