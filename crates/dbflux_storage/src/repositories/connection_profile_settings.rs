//! Repository for connection profile settings overrides in dbflux.db.
//!
//! This module provides CRUD operations for the cfg_connection_profile_settings child table,
//! which stores settings overrides for connection profiles.

use log::info;
use rusqlite::{Connection, params, types::Value};
use serde::{Deserialize, Serialize};

use super::changed_rows::{self, Row, Table};
use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

const SAVED_WITH_PROFILE: Table = Table {
    name: "cfg_connection_profile_settings",
    owned_by: "profile_id = ?1 AND (setting_key LIKE 'overrides.%' OR setting_key LIKE 'conn.%')",
    key: &["setting_key"],
    stamp: None,
};

/// Repository for managing connection profile settings overrides.
/// This is always used behind a ConnectionProfileRepository.
pub struct ConnectionProfileSettingsRepository {
    conn: OwnedConnection,
}

impl ConnectionProfileSettingsRepository {
    /// Creates a new repository instance.
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Borrows the underlying connection.
    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Fetches all settings for a connection profile.
    pub fn get_for_profile(
        &self,
        profile_id: &str,
    ) -> Result<Vec<ConnectionProfileSettingDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, profile_id, setting_key, setting_value
                FROM cfg_connection_profile_settings
                WHERE profile_id = ?1
                ORDER BY setting_key ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let settings = stmt
            .query_map([profile_id], |row| {
                Ok(ConnectionProfileSettingDto {
                    id: row.get(0)?,
                    profile_id: row.get(1)?,
                    setting_key: row.get(2)?,
                    setting_value: row.get(3)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for setting in settings {
            match setting {
                Ok(s) => result.push(s),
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

    /// Inserts a single setting.
    pub fn insert(&self, setting: &ConnectionProfileSettingDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profile_settings (
                    id, profile_id, setting_key, setting_value
                ) VALUES (?1, ?2, ?3, ?4)
                "#,
                params![
                    setting.id,
                    setting.profile_id,
                    setting.setting_key,
                    setting.setting_value,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Upserts a setting (insert or update by profile_id + setting_key).
    pub fn upsert(&self, setting: &ConnectionProfileSettingDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profile_settings (
                    id, profile_id, setting_key, setting_value
                ) VALUES (?1, ?2, ?3, ?4)
                ON CONFLICT(profile_id, setting_key) DO UPDATE SET
                    setting_value = excluded.setting_value
                "#,
                params![
                    setting.id,
                    setting.profile_id,
                    setting.setting_key,
                    setting.setting_value,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!(
            "Upserted connection profile setting: {} for profile: {}",
            setting.setting_key, setting.profile_id
        );
        Ok(())
    }

    /// Deletes all settings for a connection profile.
    pub fn delete_for_profile(&self, profile_id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM cfg_connection_profile_settings WHERE profile_id = ?1",
                [profile_id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Replaces all settings for a profile (delete old, insert new).
    pub fn replace_for_profile(
        &self,
        profile_id: &str,
        settings: &[ConnectionProfileSettingDto],
    ) -> Result<(), StorageError> {
        self.delete_for_profile(profile_id)?;
        for setting in settings {
            self.insert(setting)?;
        }
        Ok(())
    }
    /// Stores `rows` as all the `overrides.` and `conn.` settings, writing only
    /// what differs. Keys with another prefix are left alone.
    pub fn replace_saved_with_profile(
        &self,
        profile_id: &str,
        rows: &[ConnectionProfileSettingDto],
    ) -> Result<(), StorageError> {
        let rows: Vec<Row> = rows.iter().map(ConnectionProfileSettingDto::row).collect();
        changed_rows::store(self.conn(), &SAVED_WITH_PROFILE, profile_id, &rows).map(|_| ())
    }
}

/// DTO for connection profile settings overrides (child table).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionProfileSettingDto {
    pub id: String,
    pub profile_id: String,
    pub setting_key: String,
    pub setting_value: Option<String>,
}

impl ConnectionProfileSettingDto {
    /// Creates a new setting.
    pub fn new(profile_id: String, setting_key: String, setting_value: Option<String>) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            profile_id,
            setting_key,
            setting_value,
        }
    }
}

impl ConnectionProfileSettingDto {
    fn row(&self) -> Row {
        vec![
            ("id", Value::from(self.id.clone())),
            ("profile_id", Value::from(self.profile_id.clone())),
            ("setting_key", Value::from(self.setting_key.clone())),
            ("setting_value", Value::from(self.setting_value.clone())),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::repositories::connection_profiles::{
        ConnectionProfileDto, ConnectionProfileRepository,
    };
    use crate::sqlite::open_database;
    use std::sync::Arc;

    fn temp_db(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "dbflux_repo_profile_settings_{}_{}",
            name,
            std::process::id()
        ))
    }

    #[test]
    fn cfg_connection_profile_settings_insert_and_fetch() {
        let path = temp_db("settings_insert");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let profile = ConnectionProfileDto::new(uuid::Uuid::new_v4(), "Test Profile".to_string());
        #[allow(clippy::arc_with_non_send_sync)]
        let conn_arc = Arc::new(conn);
        let profile_repo = ConnectionProfileRepository::new(conn_arc.clone());
        profile_repo
            .insert(&profile)
            .expect("should insert profile");

        let repo = ConnectionProfileSettingsRepository::new(conn_arc);

        repo.insert(&ConnectionProfileSettingDto::new(
            profile.id.clone(),
            "refresh_policy".to_string(),
            Some("auto".to_string()),
        ))
        .expect("should insert");

        let fetched = repo.get_for_profile(&profile.id).expect("should fetch");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].setting_key, "refresh_policy");

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    }

    #[test]
    fn cfg_connection_profile_settings_replace() {
        let path = temp_db("settings_replace");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let profile = ConnectionProfileDto::new(uuid::Uuid::new_v4(), "Test Profile".to_string());
        #[allow(clippy::arc_with_non_send_sync)]
        let conn_arc = Arc::new(conn);
        let profile_repo = ConnectionProfileRepository::new(conn_arc.clone());
        profile_repo
            .insert(&profile)
            .expect("should insert profile");

        let repo = ConnectionProfileSettingsRepository::new(conn_arc);

        // Replace with multiple settings
        let settings = vec![
            ConnectionProfileSettingDto::new(
                profile.id.clone(),
                "key1".to_string(),
                Some("val1".to_string()),
            ),
            ConnectionProfileSettingDto::new(
                profile.id.clone(),
                "key2".to_string(),
                Some("val2".to_string()),
            ),
        ];
        repo.replace_for_profile(&profile.id, &settings)
            .expect("should replace");

        let fetched = repo.get_for_profile(&profile.id).expect("should fetch");
        assert_eq!(fetched.len(), 2);

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    }
}
