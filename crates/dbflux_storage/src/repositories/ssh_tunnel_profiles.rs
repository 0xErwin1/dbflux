//! Repository for SSH tunnel profiles in dbflux.db.
//!
//! SSH tunnel profiles store SSH tunnel configurations for secure database access.
//!
//! This repository uses native columns (host, port, user, auth_method, password_secret_ref)
//! and a cfg_ssh_tunnel_auth child table for key_path and passphrase. The config_json column
//! was dropped in migration v10. Column names were fixed in migration v13.

use log::info;
use rusqlite::{
    Connection, OptionalExtension, Transaction, TransactionBehavior, params, types::Value,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::changed_rows::{self, Row, Stamp, Table};
use crate::bootstrap::OwnedConnection;
use crate::change_tracking::{SyncCollection, renames};
use crate::error::StorageError;
use crate::sync_gate::SyncGate;

const AUTH_ROWS: Table = Table {
    name: "cfg_ssh_tunnel_auth",
    owned_by: "ssh_tunnel_profile_id = ?1",
    key: &[],
    stamp: None,
};

const ROWS: Table = Table {
    name: "cfg_ssh_tunnel_profiles",
    owned_by: "id = ?1",
    key: &[],
    stamp: Some(Stamp::Sqlite),
};

use super::ssh_tunnel_auth::{SshTunnelAuthDto, SshTunnelAuthRepository};

/// Repository for managing SSH tunnel profiles.
pub struct SshTunnelProfileRepository {
    conn: OwnedConnection,
    gate: SyncGate,
}

fn refuse_former_id(conn: &Connection, id: &str) -> Result<(), StorageError> {
    if renames::is_former_tunnel_id(conn, id)? {
        return Err(StorageError::Data(format!(
            "SSH tunnel {id} took another id in sync, open it again"
        )));
    }
    Ok(())
}

impl SshTunnelProfileRepository {
    /// Creates a new repository instance.
    #[cfg(test)]
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self::gated(conn, SyncGate::ungated())
    }

    pub(crate) fn gated(conn: OwnedConnection, gate: SyncGate) -> Self {
        Self { conn, gate }
    }

    /// Opens a repository over its own connection to the database at `path`,
    /// for a caller that has no [`crate::StorageRuntime`] on its thread. The
    /// auth rows are reached through [`Self::auth_repo`] over the same
    /// connection, so a profile and its auth row are written together. Writes
    /// ask the gate given for `path`
    /// (`StorageRuntime::gate_repositories_opened_by_path`).
    pub fn open_at(path: &std::path::Path) -> Result<Self, StorageError> {
        let connection = crate::sqlite::open_database(path)?;

        // The connection never leaves the thread that opened it.
        #[allow(clippy::arc_with_non_send_sync)]
        let connection = std::sync::Arc::new(connection);

        Ok(Self::gated(connection, SyncGate::for_path(path)))
    }

    /// Borrows the underlying connection.
    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Runs `write` in one transaction. It is refused when `id` is a former
    /// id of a tunnel, and when it changed a synced tunnel while the gate is
    /// closed.
    fn write<T>(
        &self,
        id: &str,
        write: impl FnOnce() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let tx = Transaction::new_unchecked(self.conn(), TransactionBehavior::Immediate)?;

        refuse_former_id(&tx, id)?;

        let changes = |conn: &Connection| {
            conn.query_row("SELECT total_changes()", [], |row| row.get::<_, i64>(0))
        };
        let before = changes(&tx)?;
        let value = write()?;
        if changes(&tx)? != before {
            self.gate.check(&tx, SyncCollection::SshTunnel)?;
        }

        tx.commit()?;
        Ok(value)
    }

    /// Refuses what a delete of `id` would be refused for now, so that nothing
    /// kept outside the database is removed for a tunnel that stays.
    pub fn check_delete(&self, id: &str) -> Result<(), StorageError> {
        let tx = self.conn().unchecked_transaction()?;
        refuse_former_id(&tx, id)?;
        self.gate.check(&tx, SyncCollection::SshTunnel)
    }

    /// Returns a SshTunnelAuthRepository for managing auth credentials.
    pub fn auth_repo(&self) -> SshTunnelAuthRepository {
        SshTunnelAuthRepository::new(self.conn.clone())
    }

    /// Fetches all SSH tunnel profiles.
    /// Reads from native columns.
    pub fn all(&self) -> Result<Vec<SshTunnelProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, host, port, user, auth_method, key_path, passphrase_secret_ref,
                       password_secret_ref, save_secret, ssh_config_host, created_at, updated_at
                FROM cfg_ssh_tunnel_profiles
                ORDER BY name ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let profiles = stmt
            .query_map([], SshTunnelProfileDto::read)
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

    /// Fetches a single SSH tunnel profile by ID.
    pub fn get(&self, id: &str) -> Result<Option<SshTunnelProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, host, port, user, auth_method, key_path, passphrase_secret_ref,
                       password_secret_ref, save_secret, ssh_config_host, created_at, updated_at
                FROM cfg_ssh_tunnel_profiles
                WHERE id = ?1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let result = stmt.query_row([id], SshTunnelProfileDto::read);

        match result {
            Ok(profile) => Ok(Some(profile)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            }),
        }
    }

    /// Gets auth credentials for an SSH tunnel profile (from child table).
    pub fn get_auth(
        &self,
        ssh_tunnel_profile_id: &str,
    ) -> Result<Option<SshTunnelAuthDto>, StorageError> {
        self.auth_repo().get(ssh_tunnel_profile_id)
    }

    /// Inserts a new SSH tunnel profile with auth credentials.
    /// Writes to cfg_ssh_tunnel_profiles (native columns) and cfg_ssh_tunnel_auth tables.
    pub fn insert(
        &self,
        profile: &SshTunnelProfileDto,
        auth: Option<&SshTunnelAuthDto>,
    ) -> Result<(), StorageError> {
        self.write(&profile.id, || self.insert_rows(profile, auth))?;

        info!("Inserted SSH tunnel profile: {}", profile.name);
        Ok(())
    }

    fn insert_rows(
        &self,
        profile: &SshTunnelProfileDto,
        auth: Option<&SshTunnelAuthDto>,
    ) -> Result<(), StorageError> {
        let tx = self.conn();
        tx.execute(
            r#"
            INSERT INTO cfg_ssh_tunnel_profiles (
                id, name, host, port, user, auth_method, key_path, passphrase_secret_ref,
                password_secret_ref, save_secret, ssh_config_host, created_at, updated_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, datetime('now'), datetime('now')
            )
            "#,
            params![
                profile.id,
                profile.name,
                profile.host,
                profile.port,
                profile.user,
                profile.auth_method,
                profile.key_path,
                profile.passphrase_secret_ref,
                profile.password_secret_ref,
                profile.save_secret as i32,
                profile.ssh_config_host,
            ],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        // Insert auth credentials if provided (into child table)
        if let Some(auth_data) = auth {
            let mut auth_dto = auth_data.clone();
            auth_dto.ssh_tunnel_profile_id = profile.id.clone();
            tx.execute(
                r#"
                INSERT INTO cfg_ssh_tunnel_auth (
                    ssh_tunnel_profile_id, key_path, password_secret_ref, passphrase_secret_ref
                ) VALUES (
                    ?1, ?2, ?3, ?4
                )
                "#,
                params![
                    auth_dto.ssh_tunnel_profile_id,
                    auth_dto.key_path,
                    auth_dto.password_secret_ref,
                    auth_dto.passphrase_secret_ref,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        }

        Ok(())
    }

    /// Updates an existing SSH tunnel profile and its auth credentials.
    pub fn update(
        &self,
        profile: &SshTunnelProfileDto,
        auth: Option<&SshTunnelAuthDto>,
    ) -> Result<(), StorageError> {
        self.write(&profile.id, || self.update_rows(profile, auth))
    }

    fn update_rows(
        &self,
        profile: &SshTunnelProfileDto,
        auth: Option<&SshTunnelAuthDto>,
    ) -> Result<(), StorageError> {
        let profile = &self.keeping_the_target(profile)?;
        let rows_affected = self
            .conn()
            .execute(
                r#"
                UPDATE cfg_ssh_tunnel_profiles SET
                    name = ?2,
                    host = ?3,
                    port = ?4,
                    user = ?5,
                    auth_method = ?6,
                    key_path = ?7,
                    passphrase_secret_ref = ?8,
                    password_secret_ref = ?9,
                    save_secret = ?10,
                    ssh_config_host = ?11,
                    updated_at = datetime('now')
                WHERE id = ?1
                "#,
                params![
                    profile.id,
                    profile.name,
                    profile.host,
                    profile.port,
                    profile.user,
                    profile.auth_method,
                    profile.key_path,
                    profile.passphrase_secret_ref,
                    profile.password_secret_ref,
                    profile.save_secret as i32,
                    profile.ssh_config_host,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        if rows_affected == 0 {
            info!("No SSH tunnel profile found to update: {}", profile.id);
            return Ok(());
        }

        // Update or delete auth credentials
        match auth {
            Some(auth_data) => {
                let mut auth_dto = auth_data.clone();
                auth_dto.ssh_tunnel_profile_id = profile.id.clone();
                self.auth_repo().upsert(&auth_dto)?;
            }
            None => {
                self.auth_repo().delete(&profile.id)?;
            }
        }

        info!("Updated SSH tunnel profile: {}", profile.name);
        Ok(())
    }

    /// The profile as its row is written. The forms save an alias with no host
    /// and no user, as it replaces them on this desktop. It does not on the
    /// others of a synced account, so the row keeps the target it has. Nothing
    /// dials it while the alias is set (`dbflux_ssh::resolve_for_dial`).
    fn keeping_the_target(
        &self,
        profile: &SshTunnelProfileDto,
    ) -> Result<SshTunnelProfileDto, StorageError> {
        let mut kept = profile.clone();
        let brings_a_target = !profile.host.is_empty() || !profile.user.is_empty();
        if profile.ssh_config_host.is_none() || brings_a_target {
            return Ok(kept);
        }

        let target = self
            .conn()
            .query_row(
                "SELECT host, port, user FROM cfg_ssh_tunnel_profiles WHERE id = ?1",
                [&profile.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        if let Some(target) = target {
            (kept.host, kept.port, kept.user) = target;
        }

        Ok(kept)
    }

    /// Upserts an SSH tunnel profile (insert or update) with auth credentials.
    pub fn upsert(
        &self,
        profile: &SshTunnelProfileDto,
        auth: Option<&SshTunnelAuthDto>,
    ) -> Result<(), StorageError> {
        self.write(&profile.id, || self.upsert_rows(profile, auth))?;

        info!("Saved SSH tunnel profile: {}", profile.name);
        Ok(())
    }

    fn upsert_rows(
        &self,
        profile: &SshTunnelProfileDto,
        auth: Option<&SshTunnelAuthDto>,
    ) -> Result<(), StorageError> {
        let existed = changed_rows::exists(self.conn(), &ROWS, &profile.id)?;
        let profile = &self.keeping_the_target(profile)?;
        changed_rows::store(self.conn(), &ROWS, &profile.id, &[profile.row()])?;

        if let Some(auth) = auth {
            let row = vec![
                ("ssh_tunnel_profile_id", Value::from(profile.id.clone())),
                ("key_path", Value::from(auth.key_path.clone())),
                (
                    "password_secret_ref",
                    Value::from(auth.password_secret_ref.clone()),
                ),
                (
                    "passphrase_secret_ref",
                    Value::from(auth.passphrase_secret_ref.clone()),
                ),
            ];
            changed_rows::dating(self.conn(), &ROWS, &profile.id, existed, || {
                changed_rows::store(self.conn(), &AUTH_ROWS, &profile.id, &[row])
            })?;
        }

        Ok(())
    }

    /// Deletes an SSH tunnel profile by ID (cascade deletes cfg_ssh_tunnel_auth).
    pub fn delete(&self, id: &str) -> Result<(), StorageError> {
        self.write(id, || {
            self.conn()
                .execute("DELETE FROM cfg_ssh_tunnel_profiles WHERE id = ?1", [id])
                .map_err(StorageError::from)
        })?;

        info!("Deleted SSH tunnel profile: {}", id);
        Ok(())
    }

    /// Deletes a SSH tunnel profile by ID and clears it from the connection profiles that
    /// name it, both or neither. This is the delete the person asks for here;
    /// [`Self::delete`] leaves the ids as they are, for a reference that may
    /// be missing.
    pub fn delete_and_clear_references(&self, id: &str) -> Result<(), StorageError> {
        self.write(id, || {
            self.conn().execute(
                "UPDATE cfg_connection_profiles SET ssh_tunnel_profile_id = NULL WHERE ssh_tunnel_profile_id = ?1",
                [id],
            )?;
            self.conn()
                .execute("DELETE FROM cfg_ssh_tunnel_profiles WHERE id = ?1", [id])?;
            Ok(())
        })?;

        info!("Deleted SSH tunnel profile and its references: {}", id);
        Ok(())
    }

    /// Returns the count of profiles.
    pub fn count(&self) -> Result<i64, StorageError> {
        let count: i64 = self
            .conn()
            .query_row("SELECT COUNT(*) FROM cfg_ssh_tunnel_profiles", [], |row| {
                row.get(0)
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(count)
    }
}

/// DTO for SSH tunnel profile storage.
/// Uses native columns instead of config_json.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SshTunnelProfileDto {
    pub id: String,
    pub name: String,
    pub host: String,
    pub port: i32,
    pub user: String,
    /// Auth method: 'password' or 'key'
    pub auth_method: String,
    pub key_path: Option<String>,
    pub passphrase_secret_ref: Option<String>,
    pub password_secret_ref: Option<String>,
    pub save_secret: bool,
    /// Alias of a host in the user's SSH config this tunnel references; `None`
    /// means the manual host, port and user fields are the source of the target.
    #[serde(default)]
    pub ssh_config_host: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl SshTunnelProfileDto {
    /// Creates a new DTO with default auth_method of 'password'.
    pub fn new(id: Uuid, name: String, host: String, port: i32, user: String) -> Self {
        Self {
            id: id.to_string(),
            name,
            host,
            port,
            user,
            auth_method: "password".to_string(),
            key_path: None,
            passphrase_secret_ref: None,
            password_secret_ref: None,
            save_secret: true,
            ssh_config_host: None,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    /// Creates a new DTO with explicit auth_method.
    pub fn with_auth_method(
        id: Uuid,
        name: String,
        host: String,
        port: i32,
        user: String,
        auth_method: String,
    ) -> Self {
        Self {
            id: id.to_string(),
            name,
            host,
            port,
            user,
            auth_method,
            key_path: None,
            passphrase_secret_ref: None,
            password_secret_ref: None,
            save_secret: true,
            ssh_config_host: None,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    /// Returns true if this profile uses key-based auth.
    pub fn is_key_auth(&self) -> bool {
        self.auth_method.eq_ignore_ascii_case("key")
    }

    /// Returns true if this profile uses password auth.
    pub fn is_password_auth(&self) -> bool {
        self.auth_method.eq_ignore_ascii_case("password")
    }
}

impl SshTunnelProfileDto {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            name: row.get(1)?,
            host: row.get(2)?,
            port: row.get(3)?,
            user: row.get(4)?,
            auth_method: row.get(5)?,
            key_path: row.get(6)?,
            passphrase_secret_ref: row.get(7)?,
            password_secret_ref: row.get(8)?,
            save_secret: row.get::<_, i32>(9)? != 0,
            ssh_config_host: row.get(10)?,
            created_at: row.get(11)?,
            updated_at: row.get(12)?,
        })
    }

    fn row(&self) -> Row {
        vec![
            ("id", Value::from(self.id.clone())),
            ("name", Value::from(self.name.clone())),
            ("host", Value::from(self.host.clone())),
            ("port", Value::from(self.port)),
            ("user", Value::from(self.user.clone())),
            ("auth_method", Value::from(self.auth_method.clone())),
            ("key_path", Value::from(self.key_path.clone())),
            (
                "passphrase_secret_ref",
                Value::from(self.passphrase_secret_ref.clone()),
            ),
            (
                "password_secret_ref",
                Value::from(self.password_secret_ref.clone()),
            ),
            ("save_secret", Value::from(self.save_secret)),
            ("ssh_config_host", Value::from(self.ssh_config_host.clone())),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::sqlite::open_database;
    use std::sync::Arc;

    fn temp_db(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("dbflux_repo_ssh_{}_{}", name, std::process::id()))
    }

    #[test]
    fn ssh_saved_tunnel_alias_roundtrips_through_repository() {
        let path = temp_db("ssh_alias_roundtrip");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let mut aliased = SshTunnelProfileDto::with_auth_method(
            Uuid::new_v4(),
            "Alias Tunnel".to_string(),
            "bastion.example.com".to_string(),
            22,
            "admin".to_string(),
            "password".to_string(),
        );
        aliased.ssh_config_host = Some("web-prod".to_string());

        let plain = SshTunnelProfileDto::with_auth_method(
            Uuid::new_v4(),
            "Manual Tunnel".to_string(),
            "manual.example.com".to_string(),
            22,
            "admin".to_string(),
            "password".to_string(),
        );

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SshTunnelProfileRepository::new(Arc::new(conn));
        repo.insert(&aliased, None).expect("should insert aliased");
        repo.insert(&plain, None).expect("should insert plain");

        let fetched = repo.all().expect("should fetch");
        assert_eq!(fetched.len(), 2);

        let aliased_row = fetched
            .iter()
            .find(|p| p.name == "Alias Tunnel")
            .expect("aliased row present");
        assert_eq!(aliased_row.ssh_config_host.as_deref(), Some("web-prod"));

        let plain_row = fetched
            .iter()
            .find(|p| p.name == "Manual Tunnel")
            .expect("manual row present");
        assert_eq!(plain_row.ssh_config_host, None);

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
    fn ssh_row_inserted_without_alias_column_reads_none() {
        let path = temp_db("ssh_alias_null_row");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        // Simulate a row written without naming the new column: it must read
        // back as `None` ("no alias"), not as an empty string or an error.
        conn.execute(
            r#"
            INSERT INTO cfg_ssh_tunnel_profiles (id, name, host, port, user, auth_method)
            VALUES ('legacy-id', 'Legacy Tunnel', 'legacy.example.com', 22, 'admin', 'password')
            "#,
            [],
        )
        .expect("legacy row insert");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SshTunnelProfileRepository::new(Arc::new(conn));
        let fetched = repo.get("legacy-id").expect("should fetch");
        let fetched = fetched.expect("legacy row present");
        assert_eq!(fetched.ssh_config_host, None);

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
    fn ssh_insert_and_fetch() {
        let path = temp_db("ssh_insert_fetch");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = SshTunnelProfileDto::with_auth_method(
            Uuid::new_v4(),
            "Jump Host".to_string(),
            "jump.example.com".to_string(),
            22,
            "admin".to_string(),
            "password".to_string(),
        );

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SshTunnelProfileRepository::new(Arc::new(conn));
        repo.insert(&dto, None).expect("should insert");

        let fetched = repo.all().expect("should fetch");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].name, "Jump Host");
        assert_eq!(fetched[0].auth_method, "password");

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
    fn ssh_insert_with_key_auth() {
        let path = temp_db("ssh_insert_key");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = SshTunnelProfileDto::with_auth_method(
            Uuid::new_v4(),
            "Jump Host Key".to_string(),
            "jump.example.com".to_string(),
            22,
            "admin".to_string(),
            "key".to_string(),
        );

        let auth_dto = SshTunnelAuthDto {
            ssh_tunnel_profile_id: dto.id.clone(),
            key_path: Some("/home/user/.ssh/id_rsa".to_string()),
            password_secret_ref: None,
            passphrase_secret_ref: Some("dbflux:secret:ssh:passphrase:test".to_string()),
        };

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SshTunnelProfileRepository::new(Arc::new(conn));
        repo.insert(&dto, Some(&auth_dto)).expect("should insert");

        let fetched = repo.get(&dto.id).expect("should fetch");
        assert!(fetched.is_some());
        assert_eq!(fetched.as_ref().unwrap().auth_method, "key");

        let auth_fetched = repo.get_auth(&dto.id).expect("should fetch auth");
        assert!(auth_fetched.is_some());
        assert_eq!(
            auth_fetched.as_ref().unwrap().key_path.as_deref(),
            Some("/home/user/.ssh/id_rsa")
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

    #[test]
    fn ssh_upsert_updates_auth() {
        let path = temp_db("ssh_upsert_auth");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = SshTunnelProfileDto::with_auth_method(
            Uuid::new_v4(),
            "Jump Host".to_string(),
            "jump.example.com".to_string(),
            22,
            "admin".to_string(),
            "key".to_string(),
        );

        let auth_dto = SshTunnelAuthDto {
            ssh_tunnel_profile_id: dto.id.clone(),
            key_path: Some("/home/user/.ssh/id_rsa".to_string()),
            password_secret_ref: None,
            passphrase_secret_ref: None,
        };

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SshTunnelProfileRepository::new(Arc::new(conn));
        repo.insert(&dto, Some(&auth_dto)).expect("should insert");

        // Upsert with password auth instead
        let updated_auth = SshTunnelAuthDto {
            ssh_tunnel_profile_id: dto.id.clone(),
            key_path: None,
            password_secret_ref: Some("dbflux:secret:ssh:password:test".to_string()),
            passphrase_secret_ref: None,
        };

        let mut updated_profile = dto.clone();
        updated_profile.auth_method = "password".to_string();
        repo.upsert(&updated_profile, Some(&updated_auth))
            .expect("should upsert");

        let auth_fetched = repo.get_auth(&dto.id).expect("should fetch auth");
        assert!(auth_fetched.is_some());
        assert!(auth_fetched.as_ref().unwrap().key_path.is_none());
        assert!(auth_fetched.as_ref().unwrap().password_secret_ref.is_some());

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
