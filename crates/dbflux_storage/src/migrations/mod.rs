//! Dynamic migration system for DBFlux SQLite consolidation.
//!
//! This module provides a trait-based, dynamically-discovered migration system where each
//! migration is a separate file implementing the [`Migration`] trait. The [`MigrationRegistry`]
//! holds all migrations and runs them sequentially, tracking executed migrations in the
//! `sys_migrations` table.
//!
//! ## Architecture
//!
//! - **One file per migration** — e.g., `001_initial.rs`, `002_add_foo.rs`
//! - **Trait-based** — each migration implements [`Migration`] with `name()` and `run()`
//! - **Dynamic discovery** — registry collects all migrations and runs pending ones
//! - **Sequential execution** — migrations run in order, tracked in `sys_migrations`
//!
//! ## Domain Prefix Convention
//!
//! - `app_*` — Application runtime domain (pending approvals, transient runtime state)
//! - `cfg_*` — Config domain (profiles, auth, hooks, services, governance)
//! - `st_*`  — State domain (sessions, query history, UI state)
//! - `aud_*` — Audit domain (audit events)
//! - `sys_*` — System domain (migrations, metadata)
//! - `sch_*` — Schema domain (persisted schema snapshots)
//!
//! ## Usage
//!
//! ```ignore
//! let registry = MigrationRegistry::new();
//! registry.register(mod_001_initial::MigrationImpl);
//! registry.run_all(&conn)?;
//! ```

use log::info;
use rusqlite::{Connection, Transaction};

use crate::error::StorageError;
use crate::repositories::audit_chain;

// ---------------------------------------------------------------------------
// Migration trait and error types
// ---------------------------------------------------------------------------

/// Error type for migration-specific failures.
#[derive(Debug)]
pub enum MigrationError {
    /// The database returned an error during migration.
    Sqlite {
        path: std::path::PathBuf,
        source: rusqlite::Error,
    },
    /// A migration failed to apply.
    Failed { name: String, details: String },
}

impl std::fmt::Display for MigrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MigrationError::Sqlite { path, source } => {
                write!(
                    f,
                    "migration sqlite error for {}: {}",
                    path.display(),
                    source
                )
            }
            MigrationError::Failed { name, details } => {
                write!(f, "migration '{}' failed: {}", name, details)
            }
        }
    }
}

impl std::error::Error for MigrationError {}

impl From<MigrationError> for StorageError {
    fn from(err: MigrationError) -> Self {
        match err {
            MigrationError::Sqlite { path, source } => StorageError::Sqlite { path, source },
            MigrationError::Failed { name, details } => StorageError::Migration {
                kind: name,
                details,
            },
        }
    }
}

impl From<rusqlite::Error> for MigrationError {
    fn from(source: rusqlite::Error) -> Self {
        MigrationError::Sqlite {
            path: std::path::PathBuf::from("<unknown>"),
            source,
        }
    }
}

/// Trait implemented by each database migration.
///
/// Each migration is a self-contained file that:
/// - Has a unique name returned by `name()`
/// - Contains all DDL in `run()` that creates/modifies schema
///
/// Migrations are idempotent by nature (CREATE TABLE IF NOT EXISTS etc.).
pub(crate) trait Migration: Send {
    /// Returns the unique name of this migration.
    ///
    /// Must match the filename prefix (e.g., `001_initial` for `001_initial.rs`).
    fn name(&self) -> &str;

    /// Runs this migration against the given transaction.
    ///
    /// Implementations should use `CREATE TABLE IF NOT EXISTS` etc. to ensure
    /// idempotency. The transaction will be rolled back on error.
    fn run(&self, tx: &Transaction) -> Result<(), MigrationError>;
}

// ---------------------------------------------------------------------------
// MigrationRegistry
// ---------------------------------------------------------------------------

/// A registry that holds all migrations and can run them sequentially.
///
/// # Example
///
/// ```ignore
/// let registry = MigrationRegistry::new();
/// registry.run_all(&conn)?;
/// ```
pub(crate) struct MigrationRegistry {
    migrations: Vec<Box<dyn Migration>>,
}

impl MigrationRegistry {
    /// Creates a new registry with all registered migrations.
    pub(crate) fn new() -> Self {
        let mut registry = Self {
            migrations: Vec::new(),
        };
        registry.register(mod_001_initial::MigrationImpl);
        registry.register(mod_002_audit_extended::MigrationImpl);
        registry.register(mod_003_audit_settings::MigrationImpl);
        registry.register(mod_004_audit_saved_filters::MigrationImpl);
        registry.register(mod_005_rpc_service_kind::MigrationImpl);
        registry.register(mod_006_rpc_service_api_contract::MigrationImpl);
        registry.register(mod_007_session_exec_ctx_json::MigrationImpl);
        registry.register(mod_008_general_settings_style::MigrationImpl);
        registry.register(mod_009_mssql_instance::MigrationImpl);
        // The 010/011/014 file prefixes below were historically duplicated across two
        // parallel migration series merged from separate branches. The file-prefix
        // collision has been resolved by renaming the visualization-domain files to
        // the `b`-suffix variants (mod_010b_*, mod_011b_*, mod_014b_*). The `name()`
        // strings inside those files are frozen: `sys_migrations` keys rows by
        // `name()`, so renaming a `name()` string would re-run that migration on every
        // existing user database. Never change the `name()` return values.
        registry.register(mod_010_aws_reflect_migration_flag::MigrationImpl);
        registry.register(mod_011_connection_drop_auth_profile_fk::MigrationImpl);
        registry.register(mod_010b_viz_charts_and_dashboards::MigrationImpl);
        registry.register(mod_011b_viz_saved_chart_metric_source::MigrationImpl);
        registry.register(mod_012_viz_saved_chart_metric_series::MigrationImpl);
        registry.register(mod_013_viz_dashboard_panel_kind::MigrationImpl);
        registry.register(mod_014_audit_settings_log_capture_min_level::MigrationImpl);
        registry.register(mod_014b_viz_inspector_and_instance_metric::MigrationImpl);
        registry.register(mod_015_viz_inspector_saved_chart_id_constraint::MigrationImpl);
        registry.register(mod_016_viz_divider_saved_chart_id_constraint::MigrationImpl);
        registry.register(mod_017_qry_saved_queries::MigrationImpl);
        registry.register(mod_018_app_pending_executions::MigrationImpl);
        registry.register(mod_019_hook_env_denylist::MigrationImpl);
        registry.register(mod_020_sch_schema_snapshots::MigrationImpl);
        registry.register(mod_021_general_settings_schema_snapshot_retention::MigrationImpl);
        registry.register(mod_022_hook_kind_json::MigrationImpl);
        registry.register(mod_023_profile_hook_interpreter::MigrationImpl);
        registry.register(mod_024_s3_config_columns::MigrationImpl);
        registry.register(mod_025_general_settings_object_preview_limit::MigrationImpl);
        registry.register(mod_026_general_settings_language::MigrationImpl);
        registry.register(mod_027_general_settings_key_value_size_limit::MigrationImpl);
        registry.register(mod_028_redis_topology_columns::MigrationImpl);
        registry.register(mod_029_sch_snapshot_creation_metadata::MigrationImpl);
        registry.register(mod_030_general_settings_vim_mode::MigrationImpl);
        registry.register(mod_031_general_settings_editor_row_limit::MigrationImpl);
        registry.register(mod_032_cfg_update_settings::MigrationImpl);
        registry.register(mod_033_connection_profile_environment::MigrationImpl);
        registry.register(mod_034_cfg_tool_policy_approval_classes::MigrationImpl);
        registry.register(mod_035_cfg_keybinding_overrides::MigrationImpl);
        registry.register(mod_036_app_pending_execution_rejection_reason::MigrationImpl);
        registry.register(mod_037_qry_saved_document_queries::MigrationImpl);
        registry.register(mod_038_general_settings_vim_leader::MigrationImpl);
        registry.register(mod_039_cfg_script_roots::MigrationImpl);
        registry.register(mod_040_general_settings_fonts::MigrationImpl);
        registry.register(mod_041_general_settings_toast_timeout::MigrationImpl);
        registry.register(mod_042_connection_profile_navigator_view::MigrationImpl);
        registry.register(mod_043_connection_profile_show_all_databases::MigrationImpl);
        registry.register(mod_044_ssh_tunnel_config_host::MigrationImpl);
        registry.register(mod_045_general_settings_table_alias::MigrationImpl);
        registry.register(mod_046_connection_profile_read_only::MigrationImpl);
        registry.register(mod_047_general_settings_grid_fk_labels::MigrationImpl);
        registry.register(mod_048_general_settings_scrollbar_visibility::MigrationImpl);
        registry.register(mod_049_general_settings_inspector_width::MigrationImpl);
        registry.register(mod_050_cfg_telemetry::MigrationImpl);
        registry.register(mod_051_general_settings_accent_color::MigrationImpl);
        registry.register(mod_052_general_settings_mcp_approval_notifications::MigrationImpl);
        registry.register(mod_053_snp_snippets::MigrationImpl);
        registry.register(mod_054_general_settings_reduce_motion::MigrationImpl);
        registry.register(mod_055_general_settings_key_hints::MigrationImpl);
        registry.register(mod_056_cfg_environments::MigrationImpl);
        registry.register(mod_057_aud_audit_hash_chain::MigrationImpl);
        registry.register(mod_058_cfg_linked_machines::MigrationImpl);
        registry.register(mod_059_cfg_server_identity::MigrationImpl);
        registry.register(mod_060_cfg_proxy_ca_certificate::MigrationImpl);
        registry.register(mod_061_general_settings_error_toast_timeout::MigrationImpl);
        registry.register(mod_062_cfg_sync_directions::MigrationImpl);
        registry.register(mod_063_connection_soft_references::MigrationImpl);
        registry.register(mod_064_cfg_machine_mcp::MigrationImpl);
        registry
    }

    /// Registers a migration with the registry.
    ///
    /// Migrations are executed in the order they are registered.
    pub(crate) fn register<M: Migration + 'static>(&mut self, migration: M) {
        self.migrations.push(Box::new(migration));
    }

    /// Runs all pending migrations that have not yet been applied.
    ///
    /// Checks the `sys_migrations` table to determine which migrations have
    /// already been applied and skips them. Runs remaining migrations in
    /// registration order.
    ///
    /// The `sys_migrations` DDL and the first pending migration's body are committed
    /// as one atomic unit so there is no window in which the table exists but the
    /// first migration's record does not. Migrations 2..N each run in their own
    /// transaction, unchanged from the original behavior.
    ///
    /// # Errors
    ///
    /// Returns [`MigrationError`] if:
    /// - A database error occurs while checking applied migrations
    /// - A migration's `run()` method returns an error
    pub(crate) fn run_all(&self, conn: &Connection) -> Result<(), MigrationError> {
        if self.nothing_pending(conn)? {
            return finish_audit_backfill(conn);
        }

        let remaining_migrations = {
            let outer_tx = begin_immediate(conn).map_err(|source| MigrationError::Sqlite {
                path: conn_path(conn),
                source,
            })?;

            self.ensure_sys_migrations(&outer_tx)?;

            let applied = self.get_applied_migrations(&outer_tx).map_err(|source| {
                MigrationError::Sqlite {
                    path: conn_path(conn),
                    source,
                }
            })?;

            info!(
                "MigrationRegistry: {} migrations already applied, checking {} registered",
                applied.len(),
                self.migrations.len()
            );

            record_run_origin(&outer_tx, !applied.is_empty()).map_err(|source| {
                MigrationError::Sqlite {
                    path: conn_path(conn),
                    source,
                }
            })?;

            let mut pending: Vec<&dyn Migration> = self
                .migrations
                .iter()
                .filter(|m| !applied.contains(m.name()))
                .map(|m| m.as_ref())
                .collect();

            if let Some(first) = pending.first() {
                let name = first.name();
                info!("MigrationRegistry: applying migration '{}'", name);

                run_tracked(*first, &outer_tx)?;

                outer_tx
                    .execute(
                        "INSERT INTO sys_migrations (name, applied_at) VALUES (?1, datetime('now'))",
                        rusqlite::params![name],
                    )
                    .map_err(|source| MigrationError::Sqlite {
                        path: conn_path(conn),
                        source,
                    })?;

                outer_tx.commit().map_err(|source| MigrationError::Sqlite {
                    path: conn_path(conn),
                    source,
                })?;

                info!("MigrationRegistry: '{}' applied successfully", name);
                pending.remove(0);
            } else {
                outer_tx.commit().map_err(|source| MigrationError::Sqlite {
                    path: conn_path(conn),
                    source,
                })?;
            }

            pending
        };

        self.apply_remaining(conn, remaining_migrations)?;

        finish_audit_backfill(conn)
    }

    /// Applies `remaining` one migration per write transaction. The list was
    /// read before this connection held the lock, so each migration is looked
    /// up again under its own lock: another process may have recorded it in
    /// between, and running it twice fails on the unique name.
    fn apply_remaining(
        &self,
        connection: &Connection,
        remaining: Vec<&dyn Migration>,
    ) -> Result<(), MigrationError> {
        for migration in remaining {
            let name = migration.name();

            let tx = begin_immediate(connection).map_err(|source| MigrationError::Sqlite {
                path: conn_path(connection),
                source,
            })?;

            let applied =
                self.get_applied_migrations(&tx)
                    .map_err(|source| MigrationError::Sqlite {
                        path: conn_path(connection),
                        source,
                    })?;

            if applied.contains(name) {
                info!(
                    "MigrationRegistry: '{}' was applied by another process",
                    name
                );
                continue;
            }

            info!("MigrationRegistry: applying migration '{}'", name);

            run_tracked(migration, &tx)?;

            tx.execute(
                "INSERT INTO sys_migrations (name, applied_at) VALUES (?1, datetime('now'))",
                rusqlite::params![name],
            )
            .map_err(|source| MigrationError::Sqlite {
                path: conn_path(connection),
                source,
            })?;

            tx.commit().map_err(|source| MigrationError::Sqlite {
                path: conn_path(connection),
                source,
            })?;

            info!("MigrationRegistry: '{}' applied successfully", name);
        }

        Ok(())
    }

    /// Whether every registered migration is recorded, read without the write
    /// lock: opening a current database must not wait on, or fail because of,
    /// a writer that holds the lock. A migration that is pending is checked
    /// again once `run_all` holds the lock.
    fn nothing_pending(&self, connection: &Connection) -> Result<bool, MigrationError> {
        let sqlite_error = |source| MigrationError::Sqlite {
            path: conn_path(connection),
            source,
        };

        let table_exists: bool = connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master
                 WHERE type = 'table' AND name = 'sys_migrations')",
                [],
                |row| row.get(0),
            )
            .map_err(sqlite_error)?;

        if !table_exists {
            return Ok(false);
        }

        let applied = self
            .get_applied_migrations(connection)
            .map_err(sqlite_error)?;

        Ok(self
            .migrations
            .iter()
            .all(|migration| applied.contains(migration.name())))
    }

    /// Returns a list of migrations that have not yet been applied.
    #[cfg(test)]
    pub(crate) fn get_pending(
        &self,
        conn: &Connection,
    ) -> Result<Vec<&dyn Migration>, MigrationError> {
        self.ensure_sys_migrations(conn)?;

        let applied: std::collections::HashSet<String> = self
            .get_applied_migrations(conn)
            .map_err(|source| MigrationError::Sqlite {
                path: conn_path(conn),
                source,
            })?;

        Ok(self
            .migrations
            .iter()
            .filter(|m| !applied.contains(m.name()))
            .map(|m| m.as_ref())
            .collect())
    }

    /// Ensures the sys_migrations table exists.
    fn ensure_sys_migrations(&self, conn: &Connection) -> Result<(), MigrationError> {
        conn.execute(
            "CREATE TABLE IF NOT EXISTS sys_migrations (
                name TEXT PRIMARY KEY,
                applied_at TEXT NOT NULL DEFAULT (datetime('now'))
            )",
            [],
        )
        .map_err(|source| MigrationError::Sqlite {
            path: conn_path(conn),
            source,
        })?;

        Ok(())
    }

    /// Returns the set of migration names that have already been applied.
    fn get_applied_migrations(
        &self,
        conn: &Connection,
    ) -> Result<std::collections::HashSet<String>, rusqlite::Error> {
        let mut stmt = conn.prepare("SELECT name FROM sys_migrations")?;
        let names: std::collections::HashSet<String> = stmt
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<std::collections::HashSet<_>, _>>()?;
        Ok(names)
    }
}

/// Runs `migration` with the change tracking triggers in place on both sides:
/// before, so that they match the columns this build tracks when the migration
/// drops one, and after, so that a rebuilt table has them again at commit.
fn run_tracked(migration: &dyn Migration, tx: &Transaction) -> Result<(), MigrationError> {
    let failed = |error: StorageError| MigrationError::Failed {
        name: migration.name().to_string(),
        details: format!("change tracking: {error}"),
    };
    let restore = || crate::change_tracking::restore_triggers_in(tx).map_err(failed);

    restore()?;
    crate::change_tracking::renames::drop_triggers(tx).map_err(failed)?;
    migration.run(tx)?;
    restore()
}

/// Takes the write lock before the runner reads anything. A deferred
/// transaction that read `sys_migrations` and then writes fails with
/// `database is locked` when another process committed in between, because
/// SQLite cannot upgrade a stale WAL snapshot; migrations that inspect the
/// schema before altering it (057) need the lock held across both steps.
fn begin_immediate(connection: &Connection) -> rusqlite::Result<rusqlite::Transaction<'_>> {
    rusqlite::Transaction::new_unchecked(connection, rusqlite::TransactionBehavior::Immediate)
}

/// Chains the audit rows that predate the hash chain, a batch per write
/// transaction, when migration 057 or an earlier run left that unfinished.
fn finish_audit_backfill(connection: &Connection) -> Result<(), MigrationError> {
    let failed = |details: String| MigrationError::Failed {
        name: "057_aud_audit_hash_chain".to_string(),
        details,
    };

    if !audit_chain::backfill_in_progress(connection).map_err(|error| failed(error.to_string()))? {
        return Ok(());
    }

    info!("MigrationRegistry: chaining the audit rows that predate the hash chain");

    audit_chain::finish_backfill(connection, None).map_err(|error| failed(error.to_string()))
}

impl Default for MigrationRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) mod aud_schema;
mod mod_001_initial;
mod mod_002_audit_extended;
mod mod_003_audit_settings;
mod mod_004_audit_saved_filters;
mod mod_005_rpc_service_kind;
mod mod_006_rpc_service_api_contract;
mod mod_007_session_exec_ctx_json;
mod mod_008_general_settings_style;
mod mod_009_mssql_instance;
mod mod_010_aws_reflect_migration_flag;
mod mod_010b_viz_charts_and_dashboards;
mod mod_011_connection_drop_auth_profile_fk;
mod mod_011b_viz_saved_chart_metric_source;
mod mod_012_viz_saved_chart_metric_series;
mod mod_013_viz_dashboard_panel_kind;
mod mod_014_audit_settings_log_capture_min_level;
mod mod_014b_viz_inspector_and_instance_metric;
mod mod_015_viz_inspector_saved_chart_id_constraint;
mod mod_016_viz_divider_saved_chart_id_constraint;
mod mod_017_qry_saved_queries;
mod mod_018_app_pending_executions;
mod mod_019_hook_env_denylist;
mod mod_020_sch_schema_snapshots;
mod mod_021_general_settings_schema_snapshot_retention;
mod mod_022_hook_kind_json;
mod mod_023_profile_hook_interpreter;
mod mod_024_s3_config_columns;
mod mod_025_general_settings_object_preview_limit;
mod mod_026_general_settings_language;
mod mod_027_general_settings_key_value_size_limit;
mod mod_028_redis_topology_columns;
mod mod_029_sch_snapshot_creation_metadata;
mod mod_030_general_settings_vim_mode;
mod mod_031_general_settings_editor_row_limit;
mod mod_032_cfg_update_settings;
mod mod_033_connection_profile_environment;
mod mod_034_cfg_tool_policy_approval_classes;
mod mod_035_cfg_keybinding_overrides;
mod mod_036_app_pending_execution_rejection_reason;
mod mod_037_qry_saved_document_queries;
mod mod_038_general_settings_vim_leader;
mod mod_039_cfg_script_roots;
mod mod_040_general_settings_fonts;
mod mod_041_general_settings_toast_timeout;
mod mod_042_connection_profile_navigator_view;
mod mod_043_connection_profile_show_all_databases;
mod mod_044_ssh_tunnel_config_host;
mod mod_045_general_settings_table_alias;
mod mod_046_connection_profile_read_only;
mod mod_047_general_settings_grid_fk_labels;
mod mod_048_general_settings_scrollbar_visibility;
mod mod_049_general_settings_inspector_width;
mod mod_050_cfg_telemetry;
mod mod_051_general_settings_accent_color;
mod mod_052_general_settings_mcp_approval_notifications;
mod mod_053_snp_snippets;
mod mod_054_general_settings_reduce_motion;
mod mod_055_general_settings_key_hints;
mod mod_056_cfg_environments;
mod mod_057_aud_audit_hash_chain;
mod mod_058_cfg_linked_machines;
mod mod_059_cfg_server_identity;
mod mod_060_cfg_proxy_ca_certificate;
mod mod_061_general_settings_error_toast_timeout;
mod mod_062_cfg_sync_directions;
mod mod_063_connection_soft_references;
mod mod_064_cfg_machine_mcp;

// ---------------------------------------------------------------------------
// Database verification utilities
// ---------------------------------------------------------------------------

/// Records, for the migrations of the current run, whether the database
/// already held applied migrations when the run started, that is, whether this
/// is an existing install rather than a fresh one. Kept in a connection-local
/// `temp` table so it never reaches the database file.
fn record_run_origin(tx: &Transaction, preexisting: bool) -> Result<(), rusqlite::Error> {
    tx.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS sys_migration_run (preexisting_database INTEGER NOT NULL);
         DELETE FROM temp.sys_migration_run;",
    )?;
    tx.execute(
        "INSERT INTO temp.sys_migration_run (preexisting_database) VALUES (?1)",
        rusqlite::params![i32::from(preexisting)],
    )?;

    Ok(())
}

/// Whether the database this migration runs on already existed before the
/// current migration run, as recorded by [`MigrationRegistry::run_all`].
/// Outside a registry run (no record) the database counts as new.
pub(crate) fn is_preexisting_database(tx: &Transaction) -> Result<bool, rusqlite::Error> {
    let table_exists: i64 = tx.query_row(
        "SELECT COUNT(*) FROM sqlite_temp_master WHERE type = 'table' AND name = 'sys_migration_run'",
        [],
        |row| row.get(0),
    )?;
    if table_exists == 0 {
        return Ok(false);
    }

    let preexisting: Option<i64> = tx
        .query_row(
            "SELECT preexisting_database FROM temp.sys_migration_run LIMIT 1",
            [],
            |row| row.get(0),
        )
        .map(Some)
        .or_else(|error| match error {
            rusqlite::Error::QueryReturnedNoRows => Ok(None),
            other => Err(other),
        })?;

    Ok(preexisting == Some(1))
}

fn conn_path(conn: &Connection) -> std::path::PathBuf {
    conn.path()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from("<unknown>"))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    mod aud_schema_tests;
    mod audit_hash_chain_migration_057;
    mod audit_settings_migration_014;
    mod concurrent_pending_migrations;
    mod connection_soft_references_migration_063;
    mod editor_row_limit_migration;
    mod general_settings_error_toast_timeout_migration;
    mod general_settings_fonts_migration;
    mod general_settings_inspector_width_migration;
    mod general_settings_key_hints_migration;
    mod general_settings_scrollbar_visibility_migration;
    mod get_applied_migrations_tests;
    mod grid_fk_labels_migration;
    mod machine_mcp_migration;
    mod proxy_ca_certificate_migration;
    mod qry_saved_queries_migration;
    mod sync_directions_migration;
    use super::*;
    use rusqlite::Connection;

    fn column_names(conn: &Connection, table: &str) -> std::collections::HashSet<String> {
        let mut stmt = conn
            .prepare(&format!("PRAGMA table_info({table})"))
            .unwrap();

        stmt.query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .collect::<Result<_, _>>()
            .expect("every row reads")
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "dbflux_migration_{}_{}_{}",
            label,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ))
    }

    /// Helper to get all table names from sqlite_master.
    fn table_names(conn: &Connection) -> std::collections::HashSet<String> {
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table'")
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .expect("every row reads")
    }

    #[test]
    fn test_run_all_idempotent() {
        let temp_dir = temp_dir("idempotent");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();

        registry.run_all(&conn).unwrap();

        let count_first: i64 = conn
            .query_row("SELECT COUNT(*) FROM sys_migrations", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            count_first,
            registry.migrations.len() as i64,
            "expected all registered migrations after first run"
        );

        registry.run_all(&conn).unwrap();

        let count_second: i64 = conn
            .query_row("SELECT COUNT(*) FROM sys_migrations", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            count_second,
            registry.migrations.len() as i64,
            "expected same migration count after second run (idempotent)"
        );

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn test_run_all_creates_all_tables() {
        let temp_dir = temp_dir("tables");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry.run_all(&conn).unwrap();

        let tables = table_names(&conn);

        // Config domain tables
        assert!(
            tables.contains("cfg_auth_profiles"),
            "missing cfg_auth_profiles"
        );
        assert!(
            tables.contains("cfg_connection_profiles"),
            "missing cfg_connection_profiles"
        );
        assert!(
            tables.contains("cfg_proxy_profiles"),
            "missing cfg_proxy_profiles"
        );
        assert!(
            tables.contains("cfg_ssh_tunnel_profiles"),
            "missing cfg_ssh_tunnel_profiles"
        );
        assert!(
            tables.contains("cfg_hook_definitions"),
            "missing cfg_hook_definitions"
        );
        assert!(tables.contains("cfg_services"), "missing cfg_services");
        assert!(
            tables.contains("cfg_governance_settings"),
            "missing cfg_governance_settings"
        );
        assert!(
            tables.contains("cfg_trusted_clients"),
            "missing cfg_trusted_clients"
        );
        assert!(
            tables.contains("cfg_policy_roles"),
            "missing cfg_policy_roles"
        );
        assert!(
            tables.contains("cfg_tool_policies"),
            "missing cfg_tool_policies"
        );
        assert!(
            tables.contains("cfg_connection_folders"),
            "missing cfg_connection_folders"
        );
        assert!(
            tables.contains("cfg_driver_overrides"),
            "missing cfg_driver_overrides"
        );

        // State domain tables
        assert!(tables.contains("st_sessions"), "missing st_sessions");
        assert!(
            tables.contains("st_session_tabs"),
            "missing st_session_tabs"
        );
        assert!(
            tables.contains("st_query_history"),
            "missing st_query_history"
        );
        assert!(
            tables.contains("st_saved_queries"),
            "missing st_saved_queries"
        );
        assert!(tables.contains("st_ui_state"), "missing st_ui_state");
        assert!(
            tables.contains("st_recent_items"),
            "missing st_recent_items"
        );
        assert!(
            tables.contains("st_schema_cache"),
            "missing st_schema_cache"
        );
        assert!(tables.contains("st_event_log"), "missing st_event_log");

        // Audit domain tables
        assert!(
            tables.contains("aud_audit_events"),
            "missing aud_audit_events"
        );
        assert!(
            tables.contains("aud_audit_event_entities"),
            "missing aud_audit_event_entities"
        );
        assert!(
            tables.contains("aud_audit_event_attributes"),
            "missing aud_audit_event_attributes"
        );

        // System domain tables
        assert!(tables.contains("sys_migrations"), "missing sys_migrations");
        assert!(tables.contains("sys_app_meta"), "missing sys_app_meta");

        // Migration 010: dangling_origin column on cfg_auth_profiles
        let hook_columns = column_names(&conn, "cfg_hook_definitions");
        assert!(
            hook_columns.contains("kind_json"),
            "cfg_hook_definitions missing kind_json column"
        );

        let auth_columns = column_names(&conn, "cfg_auth_profiles");
        assert!(
            auth_columns.contains("dangling_origin"),
            "cfg_auth_profiles missing dangling_origin column"
        );

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_get_pending_returns_unapplied() {
        let temp_dir = temp_dir("pending");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();

        let pending_before = registry.get_pending(&conn).unwrap();
        assert_eq!(
            pending_before.len(),
            registry.migrations.len(),
            "expected all registered migrations pending before running"
        );
        assert_eq!(pending_before[0].name(), "001_initial");
        assert_eq!(pending_before[1].name(), "002_audit_extended");
        assert_eq!(pending_before[2].name(), "003_audit_settings");
        assert_eq!(pending_before[3].name(), "004_audit_saved_filters");
        assert_eq!(pending_before[4].name(), "005_rpc_service_kind");
        assert_eq!(pending_before[5].name(), "006_rpc_service_api_contract");
        assert_eq!(pending_before[6].name(), "007_session_exec_ctx_json");

        registry.run_all(&conn).unwrap();

        let pending_after = registry.get_pending(&conn).unwrap();
        assert!(
            pending_after.is_empty(),
            "expected no pending migrations after running"
        );

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_verification_passes() {
        let temp_dir = std::env::temp_dir().join("dbflux_migration_verify");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry.run_all(&conn).unwrap();

        // Verify PRAGMA integrity_check passes
        let integrity_result: String = conn
            .pragma_query_value(None, "integrity_check", |row| row.get(0))
            .unwrap();
        assert_eq!(
            integrity_result, "ok",
            "integrity_check did not return 'ok'"
        );

        // Verify PRAGMA foreign_key_check passes
        // foreign_key_check returns an empty result set when there are no violations
        // (it returns rows only when FK violations exist), so QueryReturnedNoRows = success
        let fk_check_result: Result<String, _> =
            conn.pragma_query_value(None, "foreign_key_check", |row| row.get(0));
        assert!(
            fk_check_result.is_err(),
            "foreign_key_check should return no rows (no violations)"
        );
        // The error being Err(QueryReturnedNoRows) means success - no FK violations
        if let Err(rusqlite::Error::QueryReturnedNoRows) = fk_check_result {
            // Expected: no FK violations
        } else {
            panic!(
                "foreign_key_check returned unexpected error: {:?}",
                fk_check_result
            );
        }

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_run_all_adds_service_kind_column_to_cfg_services() {
        let temp_dir = temp_dir("service_kind_column");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        MigrationRegistry::new().run_all(&conn).unwrap();

        let columns = column_names(&conn, "cfg_services");
        assert!(columns.contains("service_kind"));

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_pending_service_kind_migration_upgrades_legacy_rows_to_driver() {
        let temp_dir = temp_dir("service_kind_legacy");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "CREATE TABLE sys_migrations (name TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (datetime('now')))",
            [],
        )
        .unwrap();
        for migration in [
            "001_initial",
            "002_audit_extended",
            "003_audit_settings",
            "004_audit_saved_filters",
        ] {
            conn.execute("INSERT INTO sys_migrations (name) VALUES (?1)", [migration])
                .unwrap();
        }

        conn.execute_batch(
            r#"
            CREATE TABLE cfg_services (
                socket_id TEXT PRIMARY KEY,
                enabled INTEGER DEFAULT 1,
                command TEXT,
                startup_timeout_ms INTEGER,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            INSERT INTO cfg_services (socket_id, enabled, command, startup_timeout_ms)
            VALUES ('legacy-socket', 1, 'dbflux-driver-host', 5000);

            -- Pre-create the cfg_connection_profiles stub that migrations
            -- registered after 001_initial expect to exist. The test
            -- pretends 001_initial already ran without actually creating its
            -- tables, so subsequent migrations (mod_010+ in particular) that
            -- reference cfg_connection_profiles via FK fail when SQLite tries
            -- to resolve those references during table rebuilds.
            CREATE TABLE IF NOT EXISTS cfg_connection_profiles (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                driver_id TEXT,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            "#,
        )
        .unwrap();

        MigrationRegistry::new().run_all(&conn).unwrap();

        let service_kind: String = conn
            .query_row(
                "SELECT service_kind FROM cfg_services WHERE socket_id = ?1",
                ["legacy-socket"],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(service_kind, "driver");

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_session_exec_ctx_json_migration_skips_when_session_tabs_table_is_absent() {
        let temp_dir = temp_dir("exec_ctx_json_missing_table");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        conn.execute(
            "CREATE TABLE sys_migrations (name TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (datetime('now')))",
            [],
        )
        .unwrap();

        let registry = MigrationRegistry::new();
        registry.run_all(&conn).unwrap();

        let applied: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sys_migrations WHERE name = '007_session_exec_ctx_json'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(applied, 1);

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_010_all_viz_tables_present() {
        let temp_dir = temp_dir("010_viz_tables");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        MigrationRegistry::new().run_all(&conn).unwrap();

        let tables = table_names(&conn);

        for expected in &[
            "viz_saved_charts",
            "viz_saved_chart_series",
            "viz_saved_chart_binding_y",
            "viz_dashboards",
            "viz_dashboard_panels",
        ] {
            assert!(
                tables.contains(*expected),
                "table '{expected}' should exist after migration 010"
            );
        }

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_010_idempotent_rerun() {
        let temp_dir = temp_dir("010_idempotent");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();

        registry.run_all(&conn).unwrap();
        // Second run must not error and all viz tables must still be present.
        registry.run_all(&conn).unwrap();

        let tables = table_names(&conn);
        for expected in &[
            "viz_saved_charts",
            "viz_saved_chart_series",
            "viz_saved_chart_binding_y",
            "viz_dashboards",
            "viz_dashboard_panels",
        ] {
            assert!(
                tables.contains(*expected),
                "table '{expected}' must still be present after idempotent rerun"
            );
        }

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    struct FailingMigration;

    impl Migration for FailingMigration {
        fn name(&self) -> &str {
            "000_failing_test_migration"
        }

        fn run(&self, _tx: &Transaction) -> Result<(), MigrationError> {
            Err(MigrationError::Failed {
                name: self.name().to_owned(),
                details: "injected failure".to_owned(),
            })
        }
    }

    #[test]
    fn test_first_migration_failure_rolls_back_sys_table() {
        let temp_dir = temp_dir("first_fail_rollback");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            let mut registry = MigrationRegistry {
                migrations: Vec::new(),
            };
            registry.register(FailingMigration);

            assert!(
                registry.run_all(&conn).is_err(),
                "run_all must return Err when first migration fails"
            );
        }

        let conn2 = Connection::open(&db_path).unwrap();
        let tables = table_names(&conn2);
        assert!(
            !tables.contains("sys_migrations"),
            "sys_migrations must not exist after a rolled-back first migration"
        );

        drop(conn2);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_run_all_recovers_from_partial_first_migration_crash() {
        let temp_dir = temp_dir("partial_crash");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute(
                "CREATE TABLE sys_migrations (name TEXT PRIMARY KEY, \
                 applied_at TEXT NOT NULL DEFAULT (datetime('now')))",
                [],
            )
            .unwrap();
        }

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry
            .run_all(&conn)
            .expect("run_all must recover from empty sys_migrations");

        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM sys_migrations", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, registry.migrations.len() as i64);

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    /// Asserts that the full ordered `name()` sequence of the migration registry
    /// remains byte-for-byte identical after any refactoring of the source files.
    ///
    /// The `sys_migrations` table keys rows by `name()`, so renaming a `name()`
    /// string re-runs that migration on every existing user database. This test
    /// is the regression fence for that invariant: it is written against the
    /// current (pre-rename) state and must stay green through file renames.
    #[test]
    fn test_023_profile_hook_interpreter_upgrades_and_is_idempotent() {
        let temp_dir = temp_dir("023_profile_hook_interpreter");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry.run_all(&conn).expect("create pre-023 schema");
        conn.execute_batch(
            "ALTER TABLE cfg_connection_profile_hooks DROP COLUMN script_interpreter;
             DELETE FROM sys_migrations WHERE name = '023_profile_hook_interpreter';",
        )
        .expect("restore pre-023 profile hook schema");

        registry
            .run_all(&conn)
            .expect("upgrade profile hook schema");
        assert!(
            column_names(&conn, "cfg_connection_profile_hooks").contains("script_interpreter"),
            "migration 023 must add the profile hook interpreter column"
        );

        registry
            .run_all(&conn)
            .expect("rerun profile hook schema upgrade");
        let applied: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sys_migrations WHERE name = '023_profile_hook_interpreter'",
                [],
                |row| row.get(0),
            )
            .expect("count migration applications");
        assert_eq!(applied, 1);

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_046_existing_profiles_load_as_not_read_only() {
        let temp_dir = temp_dir("046_connection_profile_read_only");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry.run_all(&conn).expect("create schema");
        conn.execute_batch(
            "ALTER TABLE cfg_connection_profiles DROP COLUMN read_only;
             DELETE FROM sys_migrations WHERE name = '046_connection_profile_read_only';
             INSERT INTO cfg_connection_profiles (id, name) VALUES ('legacy', 'Legacy');",
        )
        .expect("restore pre-046 schema with an existing profile");

        registry.run_all(&conn).expect("upgrade profile schema");
        let read_only: i64 = conn
            .query_row(
                "SELECT read_only FROM cfg_connection_profiles WHERE id = 'legacy'",
                [],
                |row| row.get(0),
            )
            .expect("read the migrated flag");
        assert_eq!(read_only, 0, "existing profiles must load as not read-only");

        registry
            .run_all(&conn)
            .expect("rerun profile schema upgrade");

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_056_existing_profiles_keep_environment_and_no_override() {
        let temp_dir = temp_dir("056_cfg_environments");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry.run_all(&conn).expect("create schema");
        conn.execute_batch(
            "ALTER TABLE cfg_connection_profiles DROP COLUMN custom_environment_id;
             ALTER TABLE cfg_connection_profiles DROP COLUMN environment_rule_override;
             DROP TABLE cfg_environments;
             DELETE FROM sys_migrations WHERE name = '056_cfg_environments';
             INSERT INTO cfg_connection_profiles (id, name, environment)
                 VALUES ('legacy', 'Legacy', 'production');",
        )
        .expect("restore pre-056 schema with an existing profile");

        registry.run_all(&conn).expect("upgrade schema");
        let row: (Option<String>, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT environment, custom_environment_id, environment_rule_override
                 FROM cfg_connection_profiles WHERE id = 'legacy'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("read the migrated profile");
        assert_eq!(row, (Some("production".to_string()), None, None));

        let rules: Vec<(String, String)> = conn
            .prepare("SELECT id, rule FROM cfg_environments ORDER BY position")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            rules,
            [
                ("development".to_string(), "none".to_string()),
                ("staging".to_string(), "none".to_string()),
                ("production".to_string(), "none".to_string()),
            ]
        );

        registry.run_all(&conn).expect("rerun schema upgrade");

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_056_rerun_keeps_user_edited_built_in_rule() {
        let temp_dir = temp_dir("056_rerun_keeps_rule");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();
        registry.run_all(&conn).expect("create schema");
        conn.execute_batch(
            "UPDATE cfg_environments SET rule = 'read_only' WHERE id = 'production';
             DELETE FROM sys_migrations WHERE name = '056_cfg_environments';",
        )
        .expect("edit the production rule and forget the migration");

        registry.run_all(&conn).expect("rerun schema upgrade");
        let rule: String = conn
            .query_row(
                "SELECT rule FROM cfg_environments WHERE id = 'production'",
                [],
                |row| row.get(0),
            )
            .expect("read the production rule");
        assert_eq!(
            rule, "read_only",
            "a rerun must not reset a rule the user set"
        );

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }

    #[test]
    fn test_migration_name_order_invariant() {
        let temp_dir = temp_dir("name_order");
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).unwrap();
        let db_path = temp_dir.join("test.db");

        let conn = Connection::open(&db_path).unwrap();
        let registry = MigrationRegistry::new();

        let expected: Vec<&str> = vec![
            "001_initial",
            "002_audit_extended",
            "003_audit_settings",
            "004_audit_saved_filters",
            "005_rpc_service_kind",
            "006_rpc_service_api_contract",
            "007_session_exec_ctx_json",
            "008_general_settings_style",
            "009_mssql_instance",
            "010_aws_reflect_migration_flag",
            "011_connection_drop_auth_profile_fk",
            "010_viz_charts_and_dashboards",
            "011_viz_saved_chart_metric_source",
            "012_viz_saved_chart_metric_series",
            "013_viz_dashboard_panel_kind",
            "014_audit_settings_log_capture_min_level",
            "014_viz_inspector_and_instance_metric",
            "015_viz_inspector_saved_chart_id_constraint",
            "016_viz_divider_saved_chart_id_constraint",
            "017_qry_saved_queries",
            "018_app_pending_executions",
            "019_hook_env_denylist",
            "020_sch_schema_snapshots",
            "021_general_settings_schema_snapshot_retention",
            "022_hook_kind_json",
            "023_profile_hook_interpreter",
            "024_s3_config_columns",
            "025_general_settings_object_preview_limit",
            "026_general_settings_language",
            "027_general_settings_key_value_size_limit",
            "028_redis_topology_columns",
            "029_sch_snapshot_creation_metadata",
            "030_general_settings_vim_mode",
            "031_general_settings_editor_row_limit",
            "032_cfg_update_settings",
            "033_connection_profile_environment",
            "034_cfg_tool_policy_approval_classes",
            "035_cfg_keybinding_overrides",
            "036_app_pending_execution_rejection_reason",
            "037_qry_saved_document_queries",
            "038_general_settings_vim_leader",
            "039_cfg_script_roots",
            "040_general_settings_fonts",
            "041_general_settings_toast_timeout",
            "042_connection_profile_navigator_view",
            "043_connection_profile_show_all_databases",
            "044_ssh_tunnel_config_host",
            "045_general_settings_table_alias",
            "046_connection_profile_read_only",
            "047_general_settings_grid_fk_labels",
            "048_general_settings_scrollbar_visibility",
            "049_general_settings_inspector_width",
            "050_cfg_telemetry",
            "051_general_settings_accent_color",
            "052_general_settings_mcp_approval_notifications",
            "053_snp_snippets",
            "054_general_settings_reduce_motion",
            "055_general_settings_key_hints",
            "056_cfg_environments",
            "057_aud_audit_hash_chain",
            "058_cfg_linked_machines",
            "059_cfg_server_identity",
            "060_cfg_proxy_ca_certificate",
            "061_general_settings_error_toast_timeout",
            "062_cfg_sync_directions",
            "063_connection_soft_references",
            "064_cfg_machine_mcp",
        ];

        let pending = registry.get_pending(&conn).unwrap();
        let actual: Vec<&str> = pending.iter().map(|m| m.name()).collect();

        assert_eq!(
            actual, expected,
            "migration name() strings or registration order changed — \
             name() strings are frozen keys in sys_migrations and must never be renamed"
        );

        drop(conn);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(temp_dir);
    }
}
