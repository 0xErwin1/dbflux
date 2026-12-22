//! Repository for connection profiles in dbflux.db.
//!
//! Connection profiles store database connection configurations that users
//! create to connect to various databases.

use log::info;
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

pub use super::connection_driver_configs::ConnectionDriverConfigsRepository;
pub use super::connection_profile_access_params::ConnectionProfileAccessParamsRepository;
pub use super::connection_profile_configs::ConnectionProfileConfigsRepository;
pub use super::connection_profile_governance::ConnectionProfileGovernanceRepository;
pub use super::connection_profile_governance_binding_policies::ConnectionProfileGovernanceBindingPoliciesRepository;
pub use super::connection_profile_governance_binding_roles::ConnectionProfileGovernanceBindingRolesRepository;
pub use super::connection_profile_governance_bindings::ConnectionProfileGovernanceBindingsRepository;
pub use super::connection_profile_hook_args::ConnectionProfileHookArgsRepository;
pub use super::connection_profile_hook_bindings::ConnectionProfileHookBindingsRepository;
pub use super::connection_profile_hook_envs::ConnectionProfileHookEnvsRepository;
pub use super::connection_profile_hooks::ConnectionProfileHooksRepository;
pub use super::connection_profile_settings::ConnectionProfileSettingsRepository;
pub use super::connection_profile_value_refs::ConnectionProfileValueRefsRepository;

/// Repository for managing connection profiles.
pub struct ConnectionProfileRepository {
    conn: OwnedConnection,
}

impl ConnectionProfileRepository {
    /// Creates a new repository instance.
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

    /// Borrows the underlying connection.
    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Runs `write` in one immediate transaction on the connection every
    /// repository returned by this one shares: the statements of the child
    /// repositories made inside `write` all commit together, or none does when
    /// `write` fails. `write` must not start a transaction of its own.
    pub fn in_transaction<T>(
        &self,
        write: impl FnOnce() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let sqlite_error = |source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        };

        let transaction = Transaction::new_unchecked(self.conn(), TransactionBehavior::Immediate)
            .map_err(sqlite_error)?;

        let value = write()?;

        transaction.commit().map_err(sqlite_error)?;
        Ok(value)
    }

    /// Returns a configs repository for this profile.
    pub fn configs(&self) -> ConnectionProfileConfigsRepository {
        ConnectionProfileConfigsRepository::new(self.conn.clone())
    }

    /// Returns a driver configs repository for this profile (native columns for DbConfig).
    pub fn driver_configs(&self) -> ConnectionDriverConfigsRepository {
        ConnectionDriverConfigsRepository::new(self.conn.clone())
    }

    /// Returns a settings repository for this profile.
    pub fn settings(&self) -> ConnectionProfileSettingsRepository {
        ConnectionProfileSettingsRepository::new(self.conn.clone())
    }

    /// Returns a value refs repository for this profile.
    pub fn value_refs(&self) -> ConnectionProfileValueRefsRepository {
        ConnectionProfileValueRefsRepository::new(self.conn.clone())
    }

    /// Returns a hooks repository for this profile.
    pub fn hooks(&self) -> ConnectionProfileHooksRepository {
        ConnectionProfileHooksRepository::new(self.conn.clone())
    }

    /// Returns a hook bindings repository for this profile.
    pub fn hook_bindings(&self) -> ConnectionProfileHookBindingsRepository {
        ConnectionProfileHookBindingsRepository::new(self.conn.clone())
    }

    /// Returns a governance repository for this profile.
    pub fn governance(&self) -> ConnectionProfileGovernanceRepository {
        ConnectionProfileGovernanceRepository::new(self.conn.clone())
    }

    /// Returns a hook args repository for this profile.
    pub fn hook_args(&self) -> ConnectionProfileHookArgsRepository {
        ConnectionProfileHookArgsRepository::new(self.conn.clone())
    }

    /// Returns a hook envs repository for this profile.
    pub fn hook_envs(&self) -> ConnectionProfileHookEnvsRepository {
        ConnectionProfileHookEnvsRepository::new(self.conn.clone())
    }

    /// Returns an access params repository for this profile.
    pub fn access_params(&self) -> ConnectionProfileAccessParamsRepository {
        ConnectionProfileAccessParamsRepository::new(self.conn.clone())
    }

    /// Returns a governance bindings repository for this profile.
    pub fn governance_bindings(&self) -> ConnectionProfileGovernanceBindingsRepository {
        ConnectionProfileGovernanceBindingsRepository::new(self.conn.clone())
    }

    /// Returns a governance binding roles repository.
    pub fn governance_binding_roles(&self) -> ConnectionProfileGovernanceBindingRolesRepository {
        ConnectionProfileGovernanceBindingRolesRepository::new(self.conn.clone())
    }

    /// Returns a governance binding policies repository.
    pub fn governance_binding_policies(
        &self,
    ) -> ConnectionProfileGovernanceBindingPoliciesRepository {
        ConnectionProfileGovernanceBindingPoliciesRepository::new(self.conn.clone())
    }

    /// Fetches all connection profiles.
    pub fn all(&self) -> Result<Vec<ConnectionProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, driver_id, description, favorite, color, icon,
                       save_password, kind, access_kind, access_provider,
                       auth_profile_id, proxy_profile_id,
                       ssh_tunnel_profile_id,
                       created_at, updated_at, environment, navigator_view,
                       show_all_databases, read_only, custom_environment_id, environment_rule_override
                FROM cfg_connection_profiles
                ORDER BY name ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let profiles = stmt
            .query_map([], |row| {
                Ok(ConnectionProfileDto {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    driver_id: row.get(2)?,
                    description: row.get(3)?,
                    favorite: row.get::<_, i32>(4)? != 0,
                    color: row.get(5)?,
                    icon: row.get(6)?,
                    save_password: row.get::<_, i32>(7)? != 0,
                    kind: row.get(8)?,
                    access_kind: row.get(9)?,
                    access_provider: row.get(10)?,
                    auth_profile_id: row.get(11)?,
                    proxy_profile_id: row.get(12)?,
                    ssh_tunnel_profile_id: row.get(13)?,
                    created_at: row.get(14)?,
                    updated_at: row.get(15)?,
                    environment: row.get(16)?,
                    navigator_view: row.get(17)?,
                    show_all_databases: row.get::<_, i32>(18)? != 0,
                    read_only: row.get::<_, i32>(19)? != 0,
                    custom_environment_id: row.get(20)?,
                    environment_rule_override: row.get(21)?,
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

    /// Fetches a single connection profile by ID.
    pub fn get(&self, id: &str) -> Result<Option<ConnectionProfileDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, driver_id, description, favorite, color, icon,
                       save_password, kind, access_kind, access_provider,
                       auth_profile_id, proxy_profile_id,
                       ssh_tunnel_profile_id,
                       created_at, updated_at, environment, navigator_view,
                       show_all_databases, read_only, custom_environment_id, environment_rule_override
                FROM cfg_connection_profiles
                WHERE id = ?1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let result = stmt.query_row([id], |row| {
            Ok(ConnectionProfileDto {
                id: row.get(0)?,
                name: row.get(1)?,
                driver_id: row.get(2)?,
                description: row.get(3)?,
                favorite: row.get::<_, i32>(4)? != 0,
                color: row.get(5)?,
                icon: row.get(6)?,
                save_password: row.get::<_, i32>(7)? != 0,
                kind: row.get(8)?,
                access_kind: row.get(9)?,
                access_provider: row.get(10)?,
                auth_profile_id: row.get(11)?,
                proxy_profile_id: row.get(12)?,
                ssh_tunnel_profile_id: row.get(13)?,
                created_at: row.get(14)?,
                updated_at: row.get(15)?,
                environment: row.get(16)?,
                navigator_view: row.get(17)?,
                show_all_databases: row.get::<_, i32>(18)? != 0,
                read_only: row.get::<_, i32>(19)? != 0,
                custom_environment_id: row.get(20)?,
                environment_rule_override: row.get(21)?,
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

    /// Inserts a new connection profile.
    pub fn insert(&self, profile: &ConnectionProfileDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profiles (
                    id, name, driver_id, description, favorite, color, icon,
                    save_password, kind, access_kind, access_provider,
                    auth_profile_id, proxy_profile_id,
                    ssh_tunnel_profile_id, environment, navigator_view, show_all_databases,
                    read_only, custom_environment_id, environment_rule_override, created_at, updated_at
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18,
                    ?19, ?20,
                    datetime('now'), datetime('now')
                )
                "#,
                params![
                    profile.id,
                    profile.name,
                    profile.driver_id,
                    profile.description,
                    profile.favorite as i32,
                    profile.color,
                    profile.icon,
                    profile.save_password as i32,
                    profile.kind,
                    profile.access_kind,
                    profile.access_provider,
                    profile.auth_profile_id,
                    profile.proxy_profile_id,
                    profile.ssh_tunnel_profile_id,
                    profile.environment,
                    profile.navigator_view,
                    profile.show_all_databases as i32,
                    profile.read_only as i32,
                    profile.custom_environment_id,
                    profile.environment_rule_override,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!("Inserted connection profile: {}", profile.name);
        Ok(())
    }

    /// Updates an existing connection profile.
    pub fn update(&self, profile: &ConnectionProfileDto) -> Result<(), StorageError> {
        let rows_affected = self
            .conn()
            .execute(
                r#"
                UPDATE cfg_connection_profiles SET
                    name = ?2,
                    driver_id = ?3,
                    description = ?4,
                    favorite = ?5,
                    color = ?6,
                    icon = ?7,
                    save_password = ?8,
                    kind = ?9,
                    access_kind = ?10,
                    access_provider = ?11,
                    auth_profile_id = ?12,
                    proxy_profile_id = ?13,
                    ssh_tunnel_profile_id = ?14,
                    environment = ?15,
                    navigator_view = ?16,
                    show_all_databases = ?17,
                    read_only = ?18,
                    custom_environment_id = ?19,
                    environment_rule_override = ?20,
                    updated_at = datetime('now')
                WHERE id = ?1
                "#,
                params![
                    profile.id,
                    profile.name,
                    profile.driver_id,
                    profile.description,
                    profile.favorite as i32,
                    profile.color,
                    profile.icon,
                    profile.save_password as i32,
                    profile.kind,
                    profile.access_kind,
                    profile.access_provider,
                    profile.auth_profile_id,
                    profile.proxy_profile_id,
                    profile.ssh_tunnel_profile_id,
                    profile.environment,
                    profile.navigator_view,
                    profile.show_all_databases as i32,
                    profile.read_only as i32,
                    profile.custom_environment_id,
                    profile.environment_rule_override,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        if rows_affected == 0 {
            info!("No profile found to update: {}", profile.id);
        } else {
            info!("Updated connection profile: {}", profile.name);
        }

        Ok(())
    }

    /// Upserts a connection profile (insert or update).
    pub fn upsert(&self, profile: &ConnectionProfileDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profiles (
                    id, name, driver_id, description, favorite, color, icon,
                    save_password, kind, access_kind, access_provider,
                    auth_profile_id, proxy_profile_id,
                    ssh_tunnel_profile_id, environment, navigator_view, show_all_databases,
                    read_only, custom_environment_id, environment_rule_override, created_at, updated_at
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18,
                    ?19, ?20,
                    datetime('now'), datetime('now')
                )
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    driver_id = excluded.driver_id,
                    description = excluded.description,
                    favorite = excluded.favorite,
                    color = excluded.color,
                    icon = excluded.icon,
                    save_password = excluded.save_password,
                    kind = excluded.kind,
                    access_kind = excluded.access_kind,
                    access_provider = excluded.access_provider,
                    auth_profile_id = excluded.auth_profile_id,
                    proxy_profile_id = excluded.proxy_profile_id,
                    ssh_tunnel_profile_id = excluded.ssh_tunnel_profile_id,
                    environment = excluded.environment,
                    navigator_view = excluded.navigator_view,
                    show_all_databases = excluded.show_all_databases,
                    read_only = excluded.read_only,
                    custom_environment_id = excluded.custom_environment_id,
                    environment_rule_override = excluded.environment_rule_override,
                    updated_at = datetime('now')
                "#,
                params![
                    profile.id,
                    profile.name,
                    profile.driver_id,
                    profile.description,
                    profile.favorite as i32,
                    profile.color,
                    profile.icon,
                    profile.save_password as i32,
                    profile.kind,
                    profile.access_kind,
                    profile.access_provider,
                    profile.auth_profile_id,
                    profile.proxy_profile_id,
                    profile.ssh_tunnel_profile_id,
                    profile.environment,
                    profile.navigator_view,
                    profile.show_all_databases as i32,
                    profile.read_only as i32,
                    profile.custom_environment_id,
                    profile.environment_rule_override,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!("Upserted connection profile: {}", profile.name);
        Ok(())
    }

    /// Deletes a connection profile by ID.
    pub fn delete(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM cfg_connection_profiles WHERE id = ?1", [id])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        info!("Deleted connection profile: {}", id);
        Ok(())
    }

    /// Returns the count of profiles.
    pub fn count(&self) -> Result<i64, StorageError> {
        let count: i64 = self
            .conn()
            .query_row("SELECT COUNT(*) FROM cfg_connection_profiles", [], |row| {
                row.get(0)
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(count)
    }
}

/// DTO for connection profile storage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionProfileDto {
    pub id: String,
    pub name: String,
    pub driver_id: Option<String>,
    pub description: Option<String>,
    pub favorite: bool,
    pub color: Option<String>,
    pub icon: Option<String>,
    pub save_password: bool,
    pub kind: Option<String>,
    pub access_kind: Option<String>,
    pub access_provider: Option<String>,
    pub auth_profile_id: Option<String>,
    pub proxy_profile_id: Option<String>,
    pub ssh_tunnel_profile_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    /// Deployment environment identifier (`development`, `staging`,
    /// `production`), `None` when the user set none.
    pub environment: Option<String>,
    /// Sidebar layout of the connection: `advanced` or `simple`.
    pub navigator_view: String,
    /// Whether the sidebar lists every database on the server.
    pub show_all_databases: bool,
    /// Whether mutations are forbidden for this connection.
    pub read_only: bool,
    /// Custom environment (`cfg_environments.id`, a UUID) the connection is
    /// assigned to; takes precedence over `environment`.
    #[serde(default)]
    pub custom_environment_id: Option<String>,
    /// Profile safety rule id that tightens the environment's rule.
    #[serde(default)]
    pub environment_rule_override: Option<String>,
}

impl ConnectionProfileDto {
    /// Creates a new DTO with the given ID and name.
    pub fn new(id: Uuid, name: String) -> Self {
        Self {
            id: id.to_string(),
            name,
            driver_id: None,
            description: None,
            favorite: false,
            color: None,
            icon: None,
            save_password: false,
            kind: None,
            access_kind: None,
            access_provider: None,
            auth_profile_id: None,
            proxy_profile_id: None,
            ssh_tunnel_profile_id: None,
            created_at: String::new(),
            updated_at: String::new(),
            environment: None,
            navigator_view: "advanced".to_string(),
            show_all_databases: true,
            read_only: false,
            custom_environment_id: None,
            environment_rule_override: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::sqlite::open_database;
    use std::sync::Arc;

    fn temp_db(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "dbflux_repo_profiles_{}_{}",
            name,
            std::process::id()
        ))
    }

    #[test]
    fn insert_and_fetch_profile() {
        let path = temp_db("insert_fetch");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        // Insert a profile
        let dto = ConnectionProfileDto::new(Uuid::new_v4(), "Test Profile".to_string());

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ConnectionProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        // Fetch and verify
        let fetched = repo.all().expect("should fetch");
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].name, "Test Profile");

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
    fn update_and_delete_profile() {
        let path = temp_db("update_delete");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let id = Uuid::new_v4();
        let dto = ConnectionProfileDto::new(id, "Original".to_string());

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ConnectionProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        // Update
        let mut updated = dto.clone();
        updated.name = "Updated".to_string();
        repo.update(&updated).expect("should update");

        // Verify update
        let fetched = repo
            .get(&id.to_string())
            .expect("should fetch")
            .expect("should exist");
        assert_eq!(fetched.name, "Updated");

        // Delete
        repo.delete(&id.to_string()).expect("should delete");

        // Verify deletion
        let after_delete = repo.get(&id.to_string()).expect("should fetch");
        assert!(after_delete.is_none());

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
    fn environment_round_trips_through_insert_and_update() {
        let path = temp_db("environment");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let id = Uuid::new_v4();
        let mut dto = ConnectionProfileDto::new(id, "Env".to_string());
        dto.environment = Some("production".to_string());

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ConnectionProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        let fetched = repo
            .get(&id.to_string())
            .expect("should fetch")
            .expect("should exist");
        assert_eq!(fetched.environment.as_deref(), Some("production"));

        dto.environment = None;
        repo.upsert(&dto).expect("should upsert");

        let cleared = repo.all().expect("should fetch");
        assert_eq!(cleared[0].environment, None);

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
    fn read_only_round_trips_through_insert_update_and_upsert() {
        let path = temp_db("read_only");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let id = Uuid::new_v4();
        let mut dto = ConnectionProfileDto::new(id, "Locked".to_string());
        assert!(!dto.read_only, "new profiles default to not read-only");
        dto.read_only = true;

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ConnectionProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        let fetched = repo
            .get(&id.to_string())
            .expect("should fetch")
            .expect("should exist");
        assert!(fetched.read_only);

        dto.read_only = false;
        repo.update(&dto).expect("should update");
        assert!(!repo.all().expect("should fetch")[0].read_only);

        dto.read_only = true;
        repo.upsert(&dto).expect("should upsert");
        assert!(repo.all().expect("should fetch")[0].read_only);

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
    fn environment_assignment_round_trips_through_insert_update_and_upsert() {
        let path = temp_db("environment_assignment");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        let id = Uuid::new_v4();
        let custom = Uuid::new_v4().to_string();
        let mut dto = ConnectionProfileDto::new(id, "Assigned".to_string());
        assert_eq!(dto.custom_environment_id, None);
        assert_eq!(dto.environment_rule_override, None);
        dto.custom_environment_id = Some(custom.clone());
        dto.environment_rule_override = Some("read_only".to_string());

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ConnectionProfileRepository::new(Arc::new(conn));
        repo.insert(&dto).expect("should insert");

        let fetched = repo
            .get(&id.to_string())
            .expect("should fetch")
            .expect("should exist");
        assert_eq!(
            fetched.custom_environment_id.as_deref(),
            Some(custom.as_str())
        );
        assert_eq!(
            fetched.environment_rule_override.as_deref(),
            Some("read_only")
        );

        dto.custom_environment_id = None;
        dto.environment_rule_override = Some("warn_only".to_string());
        repo.update(&dto).expect("should update");
        let updated = &repo.all().expect("should fetch")[0];
        assert_eq!(updated.custom_environment_id, None);
        assert_eq!(
            updated.environment_rule_override.as_deref(),
            Some("warn_only")
        );

        dto.custom_environment_id = Some(custom.clone());
        dto.environment_rule_override = None;
        repo.upsert(&dto).expect("should upsert");
        let upserted = &repo.all().expect("should fetch")[0];
        assert_eq!(
            upserted.custom_environment_id.as_deref(),
            Some(custom.as_str())
        );
        assert_eq!(upserted.environment_rule_override, None);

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
    fn repository_count() {
        let path = temp_db("count");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");

        #[allow(clippy::arc_with_non_send_sync)]
        let repo = ConnectionProfileRepository::new(Arc::new(conn));

        // Empty initially
        assert_eq!(repo.count().expect("count should work"), 0);

        // After insert
        let dto = ConnectionProfileDto::new(Uuid::new_v4(), "Test".to_string());
        repo.insert(&dto).expect("should insert");
        assert_eq!(repo.count().expect("count should work"), 1);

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
