//! Repository for connection profile governance binding policies in dbflux.db.

use rusqlite::{Connection, params, types::Value};
use serde::{Deserialize, Serialize};

use super::changed_rows::{self, Row, Table};
use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

const ROWS: Table = Table {
    name: "cfg_connection_profile_gov_binding_policies",
    owned_by: "binding_id = ?1",
    key: &["policy_id"],
    stamp: None,
};

pub struct ConnectionProfileGovernanceBindingPoliciesRepository {
    conn: OwnedConnection,
}

impl ConnectionProfileGovernanceBindingPoliciesRepository {
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn get_for_binding(
        &self,
        binding_id: &str,
    ) -> Result<Vec<ConnectionProfileGovernanceBindingPolicyDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, binding_id, policy_id
                FROM cfg_connection_profile_gov_binding_policies
                WHERE binding_id = ?1
                ORDER BY policy_id ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let policies = stmt
            .query_map([binding_id], |row| {
                Ok(ConnectionProfileGovernanceBindingPolicyDto {
                    id: row.get(0)?,
                    binding_id: row.get(1)?,
                    policy_id: row.get(2)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for policy in policies {
            match policy {
                Ok(p) => result.push(p),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    pub fn insert(
        &self,
        policy: &ConnectionProfileGovernanceBindingPolicyDto,
    ) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profile_gov_binding_policies
                    (id, binding_id, policy_id)
                VALUES (?1, ?2, ?3)
                "#,
                params![policy.id, policy.binding_id, policy.policy_id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    pub fn delete_for_binding(&self, binding_id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM cfg_connection_profile_gov_binding_policies WHERE binding_id = ?1",
                [binding_id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }
    /// Stores `policy_ids` as all of the binding, writing only what differs.
    pub fn replace_for_binding(
        &self,
        binding_id: &str,
        policy_ids: &[String],
    ) -> Result<(), StorageError> {
        let rows: Vec<Row> = policy_ids
            .iter()
            .map(|policy_id| {
                vec![
                    ("id", Value::from(uuid::Uuid::new_v4().to_string())),
                    ("binding_id", Value::from(binding_id.to_string())),
                    ("policy_id", Value::from(policy_id.clone())),
                ]
            })
            .collect();
        changed_rows::store(self.conn(), &ROWS, binding_id, &rows).map(|_| ())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionProfileGovernanceBindingPolicyDto {
    pub id: String,
    pub binding_id: String,
    pub policy_id: String,
}

impl ConnectionProfileGovernanceBindingPolicyDto {
    pub fn new(binding_id: String, policy_id: String) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            binding_id,
            policy_id,
        }
    }
}
