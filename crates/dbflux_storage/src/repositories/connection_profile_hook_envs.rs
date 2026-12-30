//! Repository for connection profile hook environment variables in dbflux.db.

use rusqlite::{Connection, params, types::Value};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::changed_rows::{self, Row, Table};
use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

const ROWS: Table = Table {
    name: "cfg_connection_profile_hook_envs",
    owned_by: "hook_id = ?1",
    key: &["key"],
    stamp: None,
};

pub struct ConnectionProfileHookEnvsRepository {
    conn: OwnedConnection,
}

impl ConnectionProfileHookEnvsRepository {
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    fn conn(&self) -> &Connection {
        &self.conn
    }

    pub fn get_for_hook(
        &self,
        hook_id: &str,
    ) -> Result<Vec<ConnectionProfileHookEnvDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, hook_id, key, value
                FROM cfg_connection_profile_hook_envs
                WHERE hook_id = ?1
                ORDER BY key ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let envs = stmt
            .query_map([hook_id], |row| {
                Ok(ConnectionProfileHookEnvDto {
                    id: row.get(0)?,
                    hook_id: row.get(1)?,
                    key: row.get(2)?,
                    value: row.get(3)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for env in envs {
            match env {
                Ok(e) => result.push(e),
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

    pub fn insert(&self, env: &ConnectionProfileHookEnvDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profile_hook_envs (id, hook_id, key, value)
                VALUES (?1, ?2, ?3, ?4)
                ON CONFLICT(hook_id, key) DO UPDATE SET value = excluded.value
                "#,
                params![env.id, env.hook_id, env.key, env.value],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    pub fn delete_for_hook(&self, hook_id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM cfg_connection_profile_hook_envs WHERE hook_id = ?1",
                [hook_id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    pub fn insert_batch(
        &self,
        hook_id: &str,
        env: &HashMap<String, String>,
    ) -> Result<(), StorageError> {
        for (key, value) in env {
            let dto = ConnectionProfileHookEnvDto {
                id: uuid::Uuid::new_v4().to_string(),
                hook_id: hook_id.to_string(),
                key: key.clone(),
                value: value.clone(),
            };
            self.insert(&dto)?;
        }
        Ok(())
    }
    /// Stores `values` as the environment of the hook, writing only what differs.
    pub fn replace_for_hook(
        &self,
        hook_id: &str,
        values: &HashMap<String, String>,
    ) -> Result<(), StorageError> {
        let rows: Vec<Row> = values
            .iter()
            .map(|(key, value)| {
                vec![
                    ("id", Value::from(uuid::Uuid::new_v4().to_string())),
                    ("hook_id", Value::from(hook_id.to_string())),
                    ("key", Value::from(key.clone())),
                    ("value", Value::from(value.clone())),
                ]
            })
            .collect();
        changed_rows::store(self.conn(), &ROWS, hook_id, &rows).map(|_| ())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionProfileHookEnvDto {
    pub id: String,
    pub hook_id: String,
    pub key: String,
    pub value: String,
}
