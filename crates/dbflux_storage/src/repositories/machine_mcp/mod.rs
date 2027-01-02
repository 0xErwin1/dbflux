//! Repository for what this desktop lets its AI clients do on the connections
//! of linked machines (`cfg_machine_mcp_*` in dbflux.db).
//!
//! A permission is keyed by the machine and by the connection's id on that
//! machine, so two machines that share a connection id never share a
//! permission. The setting that turns MCP on by default is for local
//! connections and has no effect here: a connection nobody saved is off.

use dbflux_core::{ConnectionMcpGovernance, ConnectionMcpPolicyBinding};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

const ROLE: &str = "role";
const POLICY: &str = "policy";

pub struct MachineMcpRepository {
    conn: OwnedConnection,
}

impl MachineMcpRepository {
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Opens a repository over its own connection to the database at `path`,
    /// for a caller that has no [`crate::StorageRuntime`] on its thread.
    pub fn open_at(path: &std::path::Path) -> Result<Self, StorageError> {
        let connection = crate::sqlite::open_database(path)?;

        // The connection never leaves the thread that opened it.
        #[allow(clippy::arc_with_non_send_sync)]
        let connection = std::sync::Arc::new(connection);

        Ok(Self::new(connection))
    }

    fn conn(&self) -> &Connection {
        &self.conn
    }

    fn sqlite_error(&self, source: rusqlite::Error) -> StorageError {
        StorageError::Sqlite {
            path: self.conn().path().unwrap_or_default().into(),
            source,
        }
    }

    /// What was saved for a connection, also when it is turned off. `None`
    /// when nothing was saved.
    pub fn get(
        &self,
        machine_id: &str,
        connection_id: &str,
    ) -> Result<Option<ConnectionMcpGovernance>, StorageError> {
        self.read(machine_id, connection_id)
            .map_err(|source| self.sqlite_error(source))
    }

    /// The clients allowed on a connection right now. Empty when nothing was
    /// saved for it or it is turned off.
    pub fn allowed_clients(
        &self,
        machine_id: &str,
        connection_id: &str,
    ) -> Result<Vec<ConnectionMcpPolicyBinding>, StorageError> {
        let allowed = self
            .get(machine_id, connection_id)?
            .filter(|governance| governance.enabled)
            .map(|governance| governance.policy_bindings)
            .unwrap_or_default();

        Ok(allowed)
    }

    /// Replaces everything saved for a connection, or deletes it with `None`.
    /// Fails when the machine is not linked.
    pub fn set(
        &self,
        machine_id: &str,
        connection_id: &str,
        governance: Option<&ConnectionMcpGovernance>,
    ) -> Result<(), StorageError> {
        self.replace(machine_id, connection_id, governance)
            .map_err(|source| self.sqlite_error(source))
    }

    fn read(
        &self,
        machine_id: &str,
        connection_id: &str,
    ) -> rusqlite::Result<Option<ConnectionMcpGovernance>> {
        // One read transaction, so a save by another process between the
        // queries cannot mix two versions of the permissions.
        let transaction = self.conn().unchecked_transaction()?;

        let enabled = transaction
            .query_row(
                "SELECT enabled FROM cfg_machine_mcp_connections
                 WHERE machine_id = ?1 AND connection_id = ?2",
                params![machine_id, connection_id],
                |row| row.get::<_, bool>(0),
            )
            .optional()?;
        let Some(enabled) = enabled else {
            return Ok(None);
        };

        let clients = transaction
            .prepare(
                "SELECT client_id FROM cfg_machine_mcp_clients
                 WHERE machine_id = ?1 AND connection_id = ?2
                 ORDER BY rowid",
            )?
            .query_map(params![machine_id, connection_id], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;

        let mut policy_bindings = Vec::with_capacity(clients.len());
        for client_id in clients {
            let granted = |kind: &str| {
                transaction
                    .prepare_cached(
                        "SELECT granted_id FROM cfg_machine_mcp_grants
                         WHERE machine_id = ?1 AND connection_id = ?2
                           AND client_id = ?3 AND kind = ?4
                         ORDER BY rowid",
                    )?
                    .query_map(params![machine_id, connection_id, client_id, kind], |row| {
                        row.get(0)
                    })?
                    .collect::<rusqlite::Result<Vec<String>>>()
            };
            let role_ids = granted(ROLE)?;
            let policy_ids = granted(POLICY)?;

            policy_bindings.push(ConnectionMcpPolicyBinding {
                actor_id: client_id,
                role_ids,
                policy_ids,
            });
        }

        Ok(Some(ConnectionMcpGovernance {
            enabled,
            policy_bindings,
        }))
    }

    fn replace(
        &self,
        machine_id: &str,
        connection_id: &str,
        governance: Option<&ConnectionMcpGovernance>,
    ) -> rusqlite::Result<()> {
        let transaction = self.conn().unchecked_transaction()?;

        transaction.execute(
            "DELETE FROM cfg_machine_mcp_connections
             WHERE machine_id = ?1 AND connection_id = ?2",
            params![machine_id, connection_id],
        )?;

        if let Some(governance) = governance {
            transaction.execute(
                "INSERT INTO cfg_machine_mcp_connections (machine_id, connection_id, enabled)
                 VALUES (?1, ?2, ?3)",
                params![machine_id, connection_id, governance.enabled],
            )?;
            for binding in &governance.policy_bindings {
                insert_client(&transaction, machine_id, connection_id, binding)?;
            }
        }

        transaction.commit()
    }
}

fn insert_client(
    transaction: &Transaction<'_>,
    machine_id: &str,
    connection_id: &str,
    binding: &ConnectionMcpPolicyBinding,
) -> rusqlite::Result<()> {
    transaction.execute(
        "INSERT INTO cfg_machine_mcp_clients (machine_id, connection_id, client_id)
         VALUES (?1, ?2, ?3)",
        params![machine_id, connection_id, binding.actor_id],
    )?;

    let roles = binding.role_ids.iter().map(|id| (ROLE, id));
    let policies = binding.policy_ids.iter().map(|id| (POLICY, id));
    for (kind, granted_id) in roles.chain(policies) {
        transaction.execute(
            "INSERT INTO cfg_machine_mcp_grants
                 (machine_id, connection_id, client_id, kind, granted_id)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                machine_id,
                connection_id,
                binding.actor_id,
                kind,
                granted_id
            ],
        )?;
    }

    Ok(())
}

#[cfg(test)]
mod tests;
