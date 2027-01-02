//! Repository for proxy profiles in dbflux.db.
//!
//! Proxy profiles store SOCKS5/HTTP proxy configurations.
//!
//! This repository uses native auth_kind column and cfg_proxy_auth child table.
//! The auth_json column was dropped in migration v10.

use log::info;
use rusqlite::{Connection, Transaction, TransactionBehavior, params, types::Value};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::changed_rows::{self, Row, Stamp, Table};
use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

const AUTH_ROWS: Table = Table {
    name: "cfg_proxy_auth",
    owned_by: "proxy_profile_id = ?1",
    key: &[],
    stamp: None,
};

const ROWS: Table = Table {
    name: "cfg_proxy_profiles",
    owned_by: "id = ?1",
    key: &[],
    stamp: Some(Stamp::Sqlite),
};

use super::proxy_auth::{ProxyAuthDto, ProxyAuthRepository};

/// Repository for managing proxy profiles.
pub struct ProxyProfileRepository {
    conn: OwnedConnection,
}

impl ProxyProfileRepository {
    /// Creates a new repository instance.
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Opens a repository over its own connection to the database at `path`,
    /// for a caller that has no [`crate::StorageRuntime`] on its thread. The
    /// auth rows are reached through [`Self::auth_repo`] over the same
    /// connection, so a profile and its auth row are written together.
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

    /// Returns a ProxyAuthRepository for managing auth credentials.
    pub fn auth_repo(&self) -> ProxyAuthRepository {
        ProxyAuthRepository::new(self.conn.clone())
    }

    /// Fetches all proxy profiles.
    /// Reads from native auth_kind column when available, falls back to auth_json.
    pub fn all(&self) -> Result<Vec<ProxyProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, kind, host, port, auth_kind, no_proxy, enabled, save_secret, created_at, updated_at, ca_certificate_path
                FROM cfg_proxy_profiles
                ORDER BY name ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let profiles = stmt
            .query_map([], |row| {
                Ok(ProxyProfileDto {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    kind: row.get(2)?,
                    host: row.get(3)?,
                    port: row.get(4)?,
                    auth_kind: row.get(5)?,
                    no_proxy: row.get(6)?,
                    enabled: row.get::<_, i32>(7)? != 0,
                    save_secret: row.get::<_, i32>(8)? != 0,
                    created_at: row.get(9)?,
                    updated_at: row.get(10)?,
                    ca_certificate_path: row.get(11)?,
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

    /// Fetches a single proxy profile by ID.
    pub fn get(&self, id: &str) -> Result<Option<ProxyProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, kind, host, port, auth_kind, no_proxy, enabled, save_secret, created_at, updated_at, ca_certificate_path
                FROM cfg_proxy_profiles
                WHERE id = ?1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let result = stmt.query_row([id], |row| {
            Ok(ProxyProfileDto {
                id: row.get(0)?,
                name: row.get(1)?,
                kind: row.get(2)?,
                host: row.get(3)?,
                port: row.get(4)?,
                auth_kind: row.get(5)?,
                no_proxy: row.get(6)?,
                enabled: row.get::<_, i32>(7)? != 0,
                save_secret: row.get::<_, i32>(8)? != 0,
                created_at: row.get(9)?,
                updated_at: row.get(10)?,
                ca_certificate_path: row.get(11)?,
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

    /// Gets auth credentials for a proxy profile.
    pub fn get_auth(&self, proxy_profile_id: &str) -> Result<Option<ProxyAuthDto>, StorageError> {
        self.auth_repo().get(proxy_profile_id)
    }

    /// Inserts a new proxy profile with auth credentials.
    /// Writes to cfg_proxy_profiles (with auth_kind) and cfg_proxy_auth tables.
    /// Note: auth_json column dropped in migration v10.
    pub fn insert(
        &self,
        profile: &ProxyProfileDto,
        auth: Option<&ProxyAuthDto>,
    ) -> Result<(), StorageError> {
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
            INSERT INTO cfg_proxy_profiles (
                id, name, kind, host, port, auth_kind, no_proxy, enabled, save_secret, created_at, updated_at, ca_certificate_path
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, datetime('now'), datetime('now'), ?10
            )
            "#,
            params![
                profile.id,
                profile.name,
                profile.kind,
                profile.host,
                profile.port,
                profile.auth_kind,
                profile.no_proxy,
                profile.enabled as i32,
                profile.save_secret as i32,
                profile.ca_certificate_path,
            ],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        // Insert auth credentials if provided
        if let Some(auth_data) = auth {
            let mut auth_dto = auth_data.clone();
            auth_dto.proxy_profile_id = profile.id.clone();
            tx.execute(
                r#"
                INSERT INTO cfg_proxy_auth (
                    proxy_profile_id, username, domain, password_secret_ref
                ) VALUES (
                    ?1, ?2, ?3, ?4
                )
                "#,
                params![
                    auth_dto.proxy_profile_id,
                    auth_dto.username,
                    auth_dto.domain,
                    auth_dto.password_secret_ref,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        }

        tx.commit().map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        info!("Inserted proxy profile: {}", profile.name);
        Ok(())
    }

    /// Updates an existing proxy profile and its auth credentials.
    /// Note: auth_json column dropped in migration v10.
    pub fn update(
        &self,
        profile: &ProxyProfileDto,
        auth: Option<&ProxyAuthDto>,
    ) -> Result<(), StorageError> {
        let rows_affected = self
            .conn()
            .execute(
                r#"
                UPDATE cfg_proxy_profiles SET
                    name = ?2,
                    kind = ?3,
                    host = ?4,
                    port = ?5,
                    auth_kind = ?6,
                    no_proxy = ?7,
                    enabled = ?8,
                    save_secret = ?9,
                    ca_certificate_path = ?10,
                    updated_at = datetime('now')
                WHERE id = ?1
                "#,
                params![
                    profile.id,
                    profile.name,
                    profile.kind,
                    profile.host,
                    profile.port,
                    profile.auth_kind,
                    profile.no_proxy,
                    profile.enabled as i32,
                    profile.save_secret as i32,
                    profile.ca_certificate_path,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        if rows_affected == 0 {
            info!("No proxy profile found to update: {}", profile.id);
            return Ok(());
        }

        // Update or delete auth credentials
        match auth {
            Some(auth_data) => {
                let mut auth_dto = auth_data.clone();
                auth_dto.proxy_profile_id = profile.id.clone();
                self.auth_repo().upsert(&auth_dto)?;
            }
            None => {
                self.auth_repo().delete(&profile.id)?;
            }
        }

        info!("Updated proxy profile: {}", profile.name);
        Ok(())
    }

    /// Upserts a proxy profile (insert or update) with auth credentials.
    /// Note: auth_json column dropped in migration v10.
    pub fn upsert(
        &self,
        profile: &ProxyProfileDto,
        auth: Option<&ProxyAuthDto>,
    ) -> Result<(), StorageError> {
        let sqlite_error = |source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        };
        let tx = Transaction::new_unchecked(self.conn(), TransactionBehavior::Immediate)
            .map_err(sqlite_error)?;

        let existed = changed_rows::exists(self.conn(), &ROWS, &profile.id)?;
        changed_rows::store(self.conn(), &ROWS, &profile.id, &[profile.row()])?;

        if let Some(auth) = auth {
            let row = vec![
                ("proxy_profile_id", Value::from(profile.id.clone())),
                ("username", Value::from(auth.username.clone())),
                ("domain", Value::from(auth.domain.clone())),
                (
                    "password_secret_ref",
                    Value::from(auth.password_secret_ref.clone()),
                ),
            ];
            changed_rows::dating(self.conn(), &ROWS, &profile.id, existed, || {
                changed_rows::store(self.conn(), &AUTH_ROWS, &profile.id, &[row])
            })?;
        }

        tx.commit().map_err(sqlite_error)?;

        info!("Saved proxy profile: {}", profile.name);
        Ok(())
    }

    /// Deletes a proxy profile by ID (cascade deletes cfg_proxy_auth).
    pub fn delete(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM cfg_proxy_profiles WHERE id = ?1", [id])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!("Deleted proxy profile: {}", id);
        Ok(())
    }

    /// Deletes a proxy profile by ID and clears it from the connection profiles that
    /// name it, both or neither. This is the delete the person asks for here;
    /// [`Self::delete`] leaves the ids as they are, for a reference that may
    /// be missing.
    pub fn delete_and_clear_references(&self, id: &str) -> Result<(), StorageError> {
        let map_err = |source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        };

        let tx = self.conn().unchecked_transaction().map_err(map_err)?;

        tx.execute(
            "UPDATE cfg_connection_profiles SET proxy_profile_id = NULL WHERE proxy_profile_id = ?1",
            [id],
        )
        .map_err(map_err)?;
        tx.execute("DELETE FROM cfg_proxy_profiles WHERE id = ?1", [id])
            .map_err(map_err)?;

        tx.commit().map_err(map_err)?;

        info!("Deleted proxy profile and its references: {}", id);
        Ok(())
    }

    /// Returns the count of profiles.
    pub fn count(&self) -> Result<i64, StorageError> {
        let count: i64 = self
            .conn()
            .query_row("SELECT COUNT(*) FROM cfg_proxy_profiles", [], |row| {
                row.get(0)
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(count)
    }
}

/// DTO for proxy profile storage.
/// Uses native auth_kind column instead of auth_json.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxyProfileDto {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub host: String,
    pub port: i32,
    /// Auth kind: 'none', 'basic', 'ntlm'
    pub auth_kind: String,
    pub no_proxy: Option<String>,
    pub enabled: bool,
    pub save_secret: bool,
    /// CA file of an HTTPS proxy, as typed.
    pub ca_certificate_path: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

impl ProxyProfileDto {
    /// Creates a new DTO with default auth_kind of 'none'.
    pub fn new(id: Uuid, name: String, kind: String, host: String, port: i32) -> Self {
        Self {
            id: id.to_string(),
            name,
            kind,
            host,
            port,
            auth_kind: "none".to_string(),
            no_proxy: None,
            enabled: true,
            save_secret: false,
            ca_certificate_path: None,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    /// Creates a new DTO with auth_kind explicitly set.
    pub fn with_auth(
        id: Uuid,
        name: String,
        kind: String,
        host: String,
        port: i32,
        auth_kind: String,
    ) -> Self {
        Self {
            id: id.to_string(),
            name,
            kind,
            host,
            port,
            auth_kind,
            no_proxy: None,
            enabled: true,
            save_secret: false,
            ca_certificate_path: None,
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    /// Returns true if this profile uses Basic auth.
    pub fn is_basic_auth(&self) -> bool {
        self.auth_kind.eq_ignore_ascii_case("basic")
    }

    /// Returns true if this profile uses NTLM auth.
    pub fn is_ntlm_auth(&self) -> bool {
        self.auth_kind.eq_ignore_ascii_case("ntlm")
    }
}

impl ProxyProfileDto {
    fn row(&self) -> Row {
        vec![
            ("id", Value::from(self.id.clone())),
            ("name", Value::from(self.name.clone())),
            ("kind", Value::from(self.kind.clone())),
            ("host", Value::from(self.host.clone())),
            ("port", Value::from(self.port)),
            ("auth_kind", Value::from(self.auth_kind.clone())),
            ("no_proxy", Value::from(self.no_proxy.clone())),
            ("enabled", Value::from(self.enabled)),
            ("save_secret", Value::from(self.save_secret)),
            (
                "ca_certificate_path",
                Value::from(self.ca_certificate_path.clone()),
            ),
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
        std::env::temp_dir().join(format!("dbflux_repo_proxy_{}_{}", name, std::process::id()))
    }

    #[test]
    fn proxy_insert_and_fetch() {
        let path = temp_db("proxy_insert_fetch");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = ProxyProfileDto::with_auth(
            Uuid::new_v4(),
            "HTTP Proxy".to_string(),
            "Http".to_string(),
            "proxy.example.com".to_string(),
            8080,
            "none".to_string(),
        );

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ProxyProfileRepository::new(Arc::new(conn));
        repo.insert(&dto, None).expect("should insert");

        let fetched = repo.all().expect("should fetch");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].name, "HTTP Proxy");
        assert_eq!(fetched[0].auth_kind, "none");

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
    fn proxy_insert_with_auth() {
        let path = temp_db("proxy_insert_with_auth");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = ProxyProfileDto::with_auth(
            Uuid::new_v4(),
            "HTTP Proxy Basic".to_string(),
            "Http".to_string(),
            "proxy.example.com".to_string(),
            8080,
            "basic".to_string(),
        );

        let auth_dto = ProxyAuthDto {
            proxy_profile_id: dto.id.clone(),
            username: Some("testuser".to_string()),
            domain: None,
            password_secret_ref: Some("dbflux:secret:proxy:test".to_string()),
        };

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ProxyProfileRepository::new(Arc::new(conn));
        repo.insert(&dto, Some(&auth_dto)).expect("should insert");

        let fetched = repo.get(&dto.id).expect("should fetch");
        assert!(fetched.is_some());
        assert_eq!(fetched.as_ref().unwrap().auth_kind, "basic");

        let auth_fetched = repo.get_auth(&dto.id).expect("should fetch auth");
        assert!(auth_fetched.is_some());
        assert_eq!(
            auth_fetched.as_ref().unwrap().username.as_deref(),
            Some("testuser")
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
    fn proxy_upsert_updates_auth() {
        let path = temp_db("proxy_upsert_auth");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let dto = ProxyProfileDto::with_auth(
            Uuid::new_v4(),
            "HTTP Proxy".to_string(),
            "Http".to_string(),
            "proxy.example.com".to_string(),
            8080,
            "basic".to_string(),
        );

        let auth_dto = ProxyAuthDto {
            proxy_profile_id: dto.id.clone(),
            username: Some("original".to_string()),
            domain: None,
            password_secret_ref: None,
        };

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ProxyProfileRepository::new(Arc::new(conn));
        repo.insert(&dto, Some(&auth_dto)).expect("should insert");

        // Upsert with updated auth
        let updated_auth = ProxyAuthDto {
            proxy_profile_id: dto.id.clone(),
            username: Some("updated".to_string()),
            domain: None,
            password_secret_ref: Some("dbflux:secret:proxy:test".to_string()),
        };
        repo.upsert(&dto, Some(&updated_auth))
            .expect("should upsert");

        let auth_fetched = repo.get_auth(&dto.id).expect("should fetch auth");
        assert!(auth_fetched.is_some());
        assert_eq!(
            auth_fetched.as_ref().unwrap().username.as_deref(),
            Some("updated")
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
}
