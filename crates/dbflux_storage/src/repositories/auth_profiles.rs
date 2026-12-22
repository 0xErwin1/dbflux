//! Repository for auth profiles in dbflux.db.
//!
//! Auth profiles store authentication configurations for connecting to
//! cloud-hosted databases (e.g., AWS SSO, Azure AD).
//!
//! This repository supports both legacy fields_json column and the normalized
//! auth_profile_fields child table with EAV pattern for the transition period.

use log::info;
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use uuid::Uuid;

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

use super::auth_profile_fields::{AuthProfileFieldDto, AuthProfileFieldsRepository};

/// Repository for managing auth profiles.
pub struct AuthProfileRepository {
    conn: OwnedConnection,
}

impl AuthProfileRepository {
    /// Creates a new repository instance.
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Opens a repository over a connection of its own to the database at
    /// `path`, for a caller that has no [`crate::StorageRuntime`] on its
    /// thread. The field rows are reached through [`Self::fields_repo`] over
    /// the same connection, so a profile and its fields are written together.
    pub fn open_at(path: &std::path::Path) -> Result<Self, StorageError> {
        let connection = crate::sqlite::open_database(path)?;

        // The connection never leaves the thread that opened it.
        #[allow(clippy::arc_with_non_send_sync)]
        let connection = std::sync::Arc::new(connection);

        Ok(Self::new(connection))
    }

    /// Borrows the underlying connection.
    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Stores a profile row (insert, or update when the id exists) together
    /// with its field rows in one transaction, so a failure part-way leaves
    /// the previously stored row and fields as they were.
    ///
    /// Non-secret values in `fields` are written as `text` rows. For each
    /// entry in `secret_refs` (field_key -> keyring reference) a `secret` row
    /// is written that stores ONLY the keyring reference. A key present in
    /// both maps is treated as a secret.
    pub fn save_with_fields(
        &self,
        profile: &AuthProfileDto,
        fields: &HashMap<String, String>,
        secret_refs: &HashMap<String, String>,
    ) -> Result<(), StorageError> {
        let sqlite_error = |source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        };

        let tx = Transaction::new_unchecked(self.conn(), TransactionBehavior::Immediate)
            .map_err(sqlite_error)?;

        tx.execute(
            r#"
            INSERT INTO cfg_auth_profiles (
                id, name, provider_id, enabled, dangling_origin, created_at, updated_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, datetime('now'), datetime('now')
            )
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                provider_id = excluded.provider_id,
                enabled = excluded.enabled,
                dangling_origin = excluded.dangling_origin,
                updated_at = datetime('now')
            "#,
            params![
                profile.id,
                profile.name,
                profile.provider_id,
                profile.enabled as i32,
                profile.dangling_origin,
            ],
        )
        .map_err(sqlite_error)?;

        // The field statements run on the connection the transaction owns.
        self.set_fields_and_secrets(&profile.id, fields, secret_refs)?;

        tx.commit().map_err(sqlite_error)?;

        info!("Saved auth profile: {}", profile.name);
        Ok(())
    }

    /// Returns an AuthProfileFieldsRepository for managing EAV field values.
    pub fn fields_repo(&self) -> AuthProfileFieldsRepository {
        AuthProfileFieldsRepository::new(self.conn.clone())
    }

    /// Gets the fields for a profile as a HashMap<String, String> (text values only).
    /// Reads from native auth_profile_fields table (fields_json column dropped in v10).
    pub fn get_fields(&self, id: &str) -> Result<HashMap<String, String>, StorageError> {
        let native_fields = self.fields_repo().get_for_profile(id)?;
        let mut result = HashMap::new();
        for field in native_fields {
            if field.value_kind == "text"
                && let Some(text) = field.value_text
            {
                result.insert(field.field_key, text);
            }
        }
        Ok(result)
    }

    /// Sets the fields for a profile from a HashMap.
    /// Writes to native auth_profile_fields table only (fields_json column dropped in v10).
    pub fn set_fields(
        &self,
        id: &str,
        fields: &HashMap<String, String>,
    ) -> Result<(), StorageError> {
        // Write to native child table - all values as text for simplicity
        let repo = self.fields_repo();
        repo.delete_for_profile(id)?;

        for (key, value) in fields.iter() {
            repo.insert(&AuthProfileFieldDto::new_text(
                id.to_string(),
                key.clone(),
                value.clone(),
            ))?;
        }

        Ok(())
    }

    /// Persists a profile's fields, splitting secret-kind fields from plaintext.
    ///
    /// Non-secret values in `fields` are written as `text` rows. For each entry
    /// in `secret_refs` (field_key -> keyring reference) a `secret` row is
    /// written that stores ONLY the keyring reference — the secret value itself
    /// never touches SQLite. A key present in both maps is treated as a secret
    /// (the text row is skipped) so the unique (profile, field_key) index can
    /// never be violated.
    pub fn set_fields_and_secrets(
        &self,
        id: &str,
        fields: &HashMap<String, String>,
        secret_refs: &HashMap<String, String>,
    ) -> Result<(), StorageError> {
        let repo = self.fields_repo();
        repo.delete_for_profile(id)?;

        for (key, value) in fields.iter() {
            if secret_refs.contains_key(key) {
                continue;
            }

            repo.insert(&AuthProfileFieldDto::new_text(
                id.to_string(),
                key.clone(),
                value.clone(),
            ))?;
        }

        for (key, secret_ref) in secret_refs.iter() {
            repo.insert(&AuthProfileFieldDto::new_secret(
                id.to_string(),
                key.clone(),
                secret_ref.clone(),
            ))?;
        }

        Ok(())
    }

    /// Fetches all auth profiles.
    pub fn all(&self) -> Result<Vec<AuthProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, provider_id, enabled, created_at, updated_at, dangling_origin
                FROM cfg_auth_profiles
                ORDER BY name ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let profiles = stmt
            .query_map([], |row| {
                Ok(AuthProfileDto {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    provider_id: row.get(2)?,
                    enabled: row.get::<_, i32>(3)? != 0,
                    created_at: row.get(4)?,
                    updated_at: row.get(5)?,
                    dangling_origin: row.get(6)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for profile in profiles {
            match profile {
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

    /// Fetches a single auth profile by ID.
    pub fn get(&self, id: &str) -> Result<Option<AuthProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, provider_id, enabled, created_at, updated_at, dangling_origin
                FROM cfg_auth_profiles
                WHERE id = ?1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let result = stmt.query_row([id], |row| {
            Ok(AuthProfileDto {
                id: row.get(0)?,
                name: row.get(1)?,
                provider_id: row.get(2)?,
                enabled: row.get::<_, i32>(3)? != 0,
                created_at: row.get(4)?,
                updated_at: row.get(5)?,
                dangling_origin: row.get(6)?,
            })
        });

        match result {
            Ok(profile) => Ok(Some(profile)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            }),
        }
    }

    /// Inserts a new auth profile.
    pub fn insert(&self, profile: &AuthProfileDto) -> Result<(), StorageError> {
        // Start transaction for atomic write
        let tx = self
            .conn()
            .unchecked_transaction()
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        tx.execute(
            r#"
                INSERT INTO cfg_auth_profiles (
                    id, name, provider_id, enabled, created_at, updated_at
                ) VALUES (
                    ?1, ?2, ?3, ?4, datetime('now'), datetime('now')
                )
                "#,
            params![
                profile.id,
                profile.name,
                profile.provider_id,
                profile.enabled as i32,
            ],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        tx.commit().map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        info!("Inserted auth profile: {}", profile.name);
        Ok(())
    }

    /// Updates an existing auth profile.
    pub fn update(&self, profile: &AuthProfileDto) -> Result<(), StorageError> {
        // Start transaction for atomic write
        let tx = self
            .conn()
            .unchecked_transaction()
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let rows_affected = tx
            .execute(
                r#"
                UPDATE cfg_auth_profiles SET
                    name = ?2,
                    provider_id = ?3,
                    enabled = ?4,
                    dangling_origin = ?5,
                    updated_at = datetime('now')
                WHERE id = ?1
                "#,
                params![
                    profile.id,
                    profile.name,
                    profile.provider_id,
                    profile.enabled as i32,
                    profile.dangling_origin,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        if rows_affected == 0 {
            tx.rollback().ok();
            info!("No auth profile found to update: {}", profile.id);
            return Ok(());
        }

        tx.commit().map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        info!("Updated auth profile: {}", profile.name);
        Ok(())
    }

    /// Marks a stored auth profile as dangling by setting its `dangling_origin`.
    ///
    /// This is a targeted update that leaves all other fields intact.
    pub fn set_dangling_origin(&self, id: &str, origin: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "UPDATE cfg_auth_profiles \
                 SET dangling_origin = ?2, updated_at = datetime('now') \
                 WHERE id = ?1",
                rusqlite::params![id, origin],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Inserts a new auth profile from the core AuthProfile type.
    pub fn insert_auth_profile(
        &self,
        profile: &dbflux_core::AuthProfile,
    ) -> Result<(), StorageError> {
        let dto = AuthProfileDto {
            id: profile.id.to_string(),
            name: profile.name.clone(),
            provider_id: profile.provider_id.clone(),
            enabled: profile.enabled,
            created_at: String::new(),
            updated_at: String::new(),
            dangling_origin: None,
        };

        // Insert the profile
        self.insert(&dto)?;

        // Then write the fields to the child table
        let repo = self.fields_repo();
        for (key, value) in profile.fields.iter() {
            repo.insert(&AuthProfileFieldDto::new_text(
                profile.id.to_string(),
                key.clone(),
                value.clone(),
            ))?;
        }

        Ok(())
    }

    /// Deletes an auth profile by ID.
    pub fn delete(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM cfg_auth_profiles WHERE id = ?1", [id])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!("Deleted auth profile: {}", id);
        Ok(())
    }

    /// Returns the count of profiles.
    pub fn count(&self) -> Result<i64, StorageError> {
        let count: i64 = self
            .conn()
            .query_row("SELECT COUNT(*) FROM cfg_auth_profiles", [], |row| {
                row.get(0)
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(count)
    }
}

/// DTO for auth profile storage.
/// Note: fields are stored in auth_profile_fields child table.
/// The fields_json column was dropped in migration v10.
///
/// `dangling_origin` is `None` for healthy profiles. When set, the profile is
/// dangling — the stored row exists but the backing credential source is gone.
/// See migration 010 for the allowed values (`"keyring-only"`, `"file-gone"`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthProfileDto {
    pub id: String,
    pub name: String,
    pub provider_id: String,
    pub enabled: bool,
    pub created_at: String,
    pub updated_at: String,
    /// When present, marks the profile as dangling; see migration 010 docs.
    pub dangling_origin: Option<String>,
}

impl AuthProfileDto {
    /// Creates a new DTO without a dangling origin (healthy profile).
    pub fn new(id: Uuid, name: String, provider_id: String) -> Self {
        Self {
            id: id.to_string(),
            name,
            provider_id,
            enabled: true,
            created_at: String::new(),
            updated_at: String::new(),
            dangling_origin: None,
        }
    }
}

/// Rebinds all `cfg_connection_profiles.auth_profile_id` rows that reference
/// `old_id` to `new_id`, then deletes the `cfg_auth_profiles` row for `old_id`.
///
/// All SQL operations are wrapped in a single transaction. If verification fails
/// (rebound count != referencing count before commit), the transaction is rolled
/// back and an error is returned.
///
/// Foreign key enforcement is temporarily disabled for this connection because
/// the new `auth_profile_id` values are deterministic UUIDs for virtual/reflected
/// profiles — they do not have rows in `cfg_auth_profiles`. FK enforcement is
/// restored after the commit (or rollback). This is safe because:
/// - The SQLite pragma applies only to this connection.
/// - The operation is atomic: either all rebinds + the delete commit, or nothing.
pub fn rebind_references_and_delete(
    runtime: &crate::bootstrap::StorageRuntime,
    old_id: &str,
    new_id: &str,
) -> Result<usize, StorageError> {
    // Use a fresh raw connection for the transaction to avoid shared-connection
    // contention with repository-level connections.
    let conn = runtime.open_dbflux_db()?;

    // Disable FK enforcement before the transaction (SQLite requires this to be
    // done outside any active transaction).
    conn.pragma_update(None, "foreign_keys", "OFF")
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

    let tx = conn
        .unchecked_transaction()
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

    // Count connections referencing the old auth-profile ID.
    let referencing_count: usize = tx
        .query_row(
            "SELECT COUNT(*) FROM cfg_connection_profiles WHERE auth_profile_id = ?1",
            [old_id],
            |row| row.get::<_, i64>(0),
        )
        .map(|n| n as usize)
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

    // Rebind connection profiles.
    let rebound = tx
        .execute(
            "UPDATE cfg_connection_profiles SET auth_profile_id = ?2 WHERE auth_profile_id = ?1",
            [old_id, new_id],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

    // Verify: rebound count must match referencing count before commit.
    if rebound != referencing_count {
        tx.rollback().ok();
        return Err(StorageError::Migration {
            kind: "aws_config_reflect_migration".to_string(),
            details: format!(
                "rebind count mismatch for old_id={}: expected {}, got {}",
                old_id, referencing_count, rebound
            ),
        });
    }

    // Also rebind access_params rows that reference the profile via the
    // `auth_profile_id` param (for Managed access kind). These are string
    // params in cfg_connection_profile_access_params; we update by value.
    tx.execute(
        "UPDATE cfg_connection_profile_access_params \
         SET param_value = ?2 \
         WHERE param_key = 'auth_profile_id' AND param_value = ?1",
        [old_id, new_id],
    )
    .map_err(|source| StorageError::Sqlite {
        path: "dbflux.db".into(),
        source,
    })?;

    // Delete the now-redundant stored auth-profile row.
    // Child fields in cfg_auth_profile_fields are deleted automatically via
    // the ON DELETE CASCADE foreign key defined in migration 001.
    tx.execute("DELETE FROM cfg_auth_profiles WHERE id = ?1", [old_id])
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

    tx.commit().map_err(|source| StorageError::Sqlite {
        path: "dbflux.db".into(),
        source,
    })?;

    // Re-enable FK enforcement after the transaction completes.
    // Failure here is non-fatal for the migration itself (the connection will
    // be dropped after this function returns), but log it for visibility.
    if let Err(e) = conn.pragma_update(None, "foreign_keys", "ON") {
        log::warn!(
            "aws_config_reflect_migration: failed to re-enable foreign_keys after rebind: {}",
            e
        );
    }

    Ok(rebound)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::sqlite::open_database;
    use std::sync::Arc;

    fn temp_db(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("dbflux_repo_auth_{}_{}", name, std::process::id()))
    }

    #[test]
    fn insert_and_fetch_auth_profile() {
        let path = temp_db("auth_insert_fetch");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = AuthProfileDto::new(Uuid::new_v4(), "AWS SSO".to_string(), "aws-sso".to_string());

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = AuthProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        let fetched = repo.all().expect("should fetch");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].name, "AWS SSO");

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
    fn set_fields_and_secrets_keeps_secret_value_off_disk() {
        let path = temp_db("auth_secret_split");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = AuthProfileDto::new(Uuid::new_v4(), "Static".to_string(), "custom".to_string());

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = AuthProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        let mut fields = HashMap::new();
        fields.insert("region".to_string(), "us-east-1".to_string());

        let mut secret_refs = HashMap::new();
        secret_refs.insert(
            "secret_access_key".to_string(),
            format!("dbflux:auth:{}:secret_access_key", dto.id),
        );

        repo.set_fields_and_secrets(&dto.id, &fields, &secret_refs)
            .expect("should persist split fields");

        // get_fields returns only non-secret text fields.
        let text_fields = repo.get_fields(&dto.id).expect("should read text fields");
        assert_eq!(
            text_fields.get("region").map(String::as_str),
            Some("us-east-1")
        );
        assert!(
            !text_fields.contains_key("secret_access_key"),
            "secret field must not surface as a plaintext field"
        );

        // The raw rows prove the secret value never reached SQLite.
        let rows = repo
            .fields_repo()
            .get_for_profile(&dto.id)
            .expect("should read raw rows");

        let secret_row = rows
            .iter()
            .find(|row| row.field_key == "secret_access_key")
            .expect("secret marker row must exist");

        assert_eq!(secret_row.value_kind, "secret");
        assert!(
            secret_row.value_text.is_none(),
            "secret row must not store plaintext"
        );
        assert_eq!(
            secret_row.value_secret_ref.as_deref(),
            Some(format!("dbflux:auth:{}:secret_access_key", dto.id).as_str())
        );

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

    fn migrated_database(directory: &tempfile::TempDir) -> std::path::PathBuf {
        let path = directory.path().join("dbflux.db");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        path
    }

    fn profile_dto(id: Uuid, name: &str) -> AuthProfileDto {
        AuthProfileDto::new(id, name.to_string(), "custom".to_string())
    }

    fn text_fields(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn secret_refs(id: Uuid, keys: &[&str]) -> HashMap<String, String> {
        keys.iter()
            .map(|key| (key.to_string(), format!("dbflux:auth:{id}:{key}")))
            .collect()
    }

    #[test]
    fn a_repository_opened_at_a_path_saves_a_profile_with_its_fields() {
        let directory = tempfile::tempdir().expect("a temp directory");
        let path = migrated_database(&directory);
        let id = Uuid::new_v4();

        let repo = AuthProfileRepository::open_at(&path).expect("open at the path");
        repo.save_with_fields(
            &profile_dto(id, "Static"),
            &text_fields(&[("region", "us-east-1")]),
            &secret_refs(id, &["token"]),
        )
        .expect("save the profile");

        let reader = AuthProfileRepository::open_at(&path).expect("open a second connection");
        let stored = reader.get(&id.to_string()).expect("read").expect("row");
        assert_eq!(stored.name, "Static");

        let rows = reader
            .fields_repo()
            .get_for_profile(&id.to_string())
            .expect("field rows");
        let kinds: Vec<(&str, &str)> = rows
            .iter()
            .map(|row| (row.field_key.as_str(), row.value_kind.as_str()))
            .collect();
        assert_eq!(kinds, vec![("region", "text"), ("token", "secret")]);
    }

    #[test]
    fn saving_a_profile_again_replaces_its_row_and_its_fields() {
        let directory = tempfile::tempdir().expect("a temp directory");
        let path = migrated_database(&directory);
        let id = Uuid::new_v4();
        let repo = AuthProfileRepository::open_at(&path).expect("open at the path");

        repo.save_with_fields(
            &profile_dto(id, "First"),
            &text_fields(&[("region", "us-east-1"), ("account", "1")]),
            &secret_refs(id, &["token"]),
        )
        .expect("first save");
        repo.save_with_fields(
            &profile_dto(id, "Second"),
            &text_fields(&[("region", "eu-west-1")]),
            &HashMap::new(),
        )
        .expect("second save");

        assert_eq!(repo.count().expect("count"), 1);
        assert_eq!(
            repo.get(&id.to_string()).expect("read").expect("row").name,
            "Second"
        );
        let rows = repo
            .fields_repo()
            .get_for_profile(&id.to_string())
            .expect("field rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].field_key, "region");
        assert_eq!(rows[0].value_text.as_deref(), Some("eu-west-1"));
    }

    #[test]
    fn a_failed_field_write_leaves_a_new_profile_unstored() {
        let directory = tempfile::tempdir().expect("a temp directory");
        let path = migrated_database(&directory);
        crate::test_support::execute_batch_at(
            &path,
            "CREATE TRIGGER refuse_fields BEFORE INSERT ON cfg_auth_profile_fields \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");
        let id = Uuid::new_v4();
        let repo = AuthProfileRepository::open_at(&path).expect("open at the path");

        let result = repo.save_with_fields(
            &profile_dto(id, "New"),
            &text_fields(&[("region", "us-east-1")]),
            &HashMap::new(),
        );

        assert!(result.is_err());
        assert_eq!(
            repo.count().expect("count"),
            0,
            "the row is not stored alone"
        );
    }

    #[test]
    fn a_failed_field_write_leaves_the_stored_profile_as_it_was() {
        let directory = tempfile::tempdir().expect("a temp directory");
        let path = migrated_database(&directory);
        let id = Uuid::new_v4();
        let repo = AuthProfileRepository::open_at(&path).expect("open at the path");
        repo.save_with_fields(
            &profile_dto(id, "Before"),
            &text_fields(&[("region", "us-east-1")]),
            &secret_refs(id, &["token"]),
        )
        .expect("first save");
        crate::test_support::execute_batch_at(
            &path,
            "CREATE TRIGGER refuse_fields BEFORE INSERT ON cfg_auth_profile_fields \
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("install trigger");

        let result = repo.save_with_fields(
            &profile_dto(id, "After"),
            &text_fields(&[("region", "eu-west-1")]),
            &HashMap::new(),
        );

        assert!(result.is_err());
        assert_eq!(
            repo.get(&id.to_string()).expect("read").expect("row").name,
            "Before"
        );
        let rows = repo
            .fields_repo()
            .get_for_profile(&id.to_string())
            .expect("field rows");
        let keys: Vec<&str> = rows.iter().map(|row| row.field_key.as_str()).collect();
        assert_eq!(keys, vec!["region", "token"], "the secret marker survives");
    }

    #[test]
    fn deleting_a_profile_removes_its_field_rows() {
        let directory = tempfile::tempdir().expect("a temp directory");
        let path = migrated_database(&directory);
        let id = Uuid::new_v4();
        let repo = AuthProfileRepository::open_at(&path).expect("open at the path");
        repo.save_with_fields(
            &profile_dto(id, "Gone"),
            &text_fields(&[("region", "us-east-1")]),
            &secret_refs(id, &["token"]),
        )
        .expect("save");

        repo.delete(&id.to_string()).expect("delete");

        assert_eq!(repo.count().expect("count"), 0);
        assert!(
            repo.fields_repo()
                .get_for_profile(&id.to_string())
                .expect("field rows")
                .is_empty()
        );
    }
}
