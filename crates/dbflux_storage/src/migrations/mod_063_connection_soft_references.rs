//! Migration 063: drop the remaining foreign keys of `cfg_connection_profiles`,
//! the ones on `proxy_profile_id` and `ssh_tunnel_profile_id`.
//!
//! A connection profile names its SSH tunnel, its proxy, its auth profile and
//! its environments by id, and sync brings a profile that names a piece which
//! has not arrived on this desktop (odd/tasks/sync-connections.md, S4). A
//! reference is stored and read as an id that may not resolve:
//!
//! - With the foreign key enforced, writing a profile that names a tunnel or a
//!   proxy that is not stored aborts the whole write (`FOREIGN KEY constraint
//!   failed`), so the profile could not be kept at all. Migration 011 already
//!   dropped the `auth_profile_id` foreign key for the same reason (reflected
//!   AWS profiles have no row).
//! - `ON DELETE SET NULL` is a cascade into the items that name the deleted
//!   row: it rewrites every profile's stored id, so the reference could never
//!   resolve again when the piece arrived later, and the profile would not say
//!   what it lacks but silently lose it.
//!
//! SQLite cannot drop a single constraint in place, so the table is rebuilt
//! without those two foreign keys, exactly as migration 011 did. The rebuild
//! relies on the caller running migrations with `PRAGMA foreign_keys = OFF`
//! (see `StorageRuntime::for_path`), otherwise dropping the parent table would
//! cascade-delete every connection's child rows.

use rusqlite::Transaction;

use crate::migrations::{Migration, MigrationError};

pub(crate) struct MigrationImpl;

impl Migration for MigrationImpl {
    fn name(&self) -> &str {
        "063_connection_soft_references"
    }

    fn run(&self, tx: &Transaction) -> Result<(), MigrationError> {
        let map_err = |source| MigrationError::Sqlite {
            path: std::path::PathBuf::from("<unknown>"),
            source,
        };

        let table_exists: bool = tx
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master \
                 WHERE type='table' AND name='cfg_connection_profiles'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(map_err)?;
        if !table_exists {
            return Ok(());
        }

        // Idempotency: skip when neither foreign key is left.
        let named: Vec<String> = {
            let mut statement = tx
                .prepare("SELECT \"table\" FROM pragma_foreign_key_list('cfg_connection_profiles')")
                .map_err(map_err)?;
            let names = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(map_err)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(map_err)?;
            names
        };
        let soft = ["cfg_proxy_profiles", "cfg_ssh_tunnel_profiles"]
            .into_iter()
            .all(|table| !named.iter().any(|named| named == table));
        if soft {
            return Ok(());
        }

        // Columns are listed explicitly so the copy is independent of physical
        // column order. The constraints are the ones the table has today: the
        // ones migration 011 rebuilt it with, plus the columns migrations 033,
        // 042, 043, 046 and 056 added, minus the two foreign keys.
        tx.execute_batch(
            "CREATE TABLE cfg_connection_profiles_new (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                driver_id TEXT,
                description TEXT,
                kind TEXT,
                save_password INTEGER NOT NULL DEFAULT 0,
                access_kind TEXT,
                access_provider TEXT,
                favorite INTEGER DEFAULT 0,
                color TEXT,
                icon TEXT,
                auth_profile_id TEXT,
                proxy_profile_id TEXT,
                ssh_tunnel_profile_id TEXT,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at TEXT NOT NULL DEFAULT (datetime('now')),
                environment TEXT,
                navigator_view TEXT NOT NULL DEFAULT 'advanced',
                show_all_databases INTEGER NOT NULL DEFAULT 1,
                read_only INTEGER NOT NULL DEFAULT 0,
                custom_environment_id TEXT,
                environment_rule_override TEXT
            );

            INSERT INTO cfg_connection_profiles_new (
                id, name, driver_id, description, kind, save_password, access_kind,
                access_provider, favorite, color, icon, auth_profile_id,
                proxy_profile_id, ssh_tunnel_profile_id, created_at, updated_at,
                environment, navigator_view, show_all_databases, read_only,
                custom_environment_id, environment_rule_override
            )
            SELECT
                id, name, driver_id, description, kind, save_password, access_kind,
                access_provider, favorite, color, icon, auth_profile_id,
                proxy_profile_id, ssh_tunnel_profile_id, created_at, updated_at,
                environment, navigator_view, show_all_databases, read_only,
                custom_environment_id, environment_rule_override
            FROM cfg_connection_profiles;

            DROP TABLE cfg_connection_profiles;

            ALTER TABLE cfg_connection_profiles_new RENAME TO cfg_connection_profiles;",
        )
        .map_err(map_err)?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn fk_target_tables(conn: &Connection) -> Vec<String> {
        let mut statement = conn
            .prepare("SELECT \"table\" FROM pragma_foreign_key_list('cfg_connection_profiles')")
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .expect("every row reads")
    }

    /// The schema the migrations leave today: migration 011's rebuild with the
    /// columns of migrations 033, 042, 043, 046 and 056.
    fn seed_schema(conn: &Connection) {
        conn.execute_batch(
            "CREATE TABLE cfg_proxy_profiles (id TEXT PRIMARY KEY);
             CREATE TABLE cfg_ssh_tunnel_profiles (id TEXT PRIMARY KEY);
             CREATE TABLE cfg_connection_profiles (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                driver_id TEXT,
                description TEXT,
                kind TEXT,
                save_password INTEGER NOT NULL DEFAULT 0,
                access_kind TEXT,
                access_provider TEXT,
                favorite INTEGER DEFAULT 0,
                color TEXT,
                icon TEXT,
                auth_profile_id TEXT,
                proxy_profile_id TEXT,
                ssh_tunnel_profile_id TEXT,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at TEXT NOT NULL DEFAULT (datetime('now')),
                environment TEXT,
                navigator_view TEXT NOT NULL DEFAULT 'advanced',
                show_all_databases INTEGER NOT NULL DEFAULT 1,
                read_only INTEGER NOT NULL DEFAULT 0,
                custom_environment_id TEXT,
                environment_rule_override TEXT,
                FOREIGN KEY (proxy_profile_id) REFERENCES cfg_proxy_profiles(id) ON DELETE SET NULL,
                FOREIGN KEY (ssh_tunnel_profile_id) REFERENCES cfg_ssh_tunnel_profiles(id) ON DELETE SET NULL
             );",
        )
        .unwrap();
    }

    fn apply(conn: &Connection) {
        let tx = conn.unchecked_transaction().unwrap();
        MigrationImpl.run(&tx).unwrap();
        tx.commit().unwrap();
    }

    #[test]
    fn drops_the_two_foreign_keys_and_keeps_the_rows() {
        let conn = Connection::open_in_memory().unwrap();
        // Migrations run with enforcement OFF (see StorageRuntime::for_path).
        conn.pragma_update(None, "foreign_keys", "OFF").unwrap();
        seed_schema(&conn);

        // A profile that names a tunnel and a proxy that are not stored, kept
        // as ids that may not resolve.
        conn.execute(
            "INSERT INTO cfg_connection_profiles
                 (id, name, proxy_profile_id, ssh_tunnel_profile_id, environment, read_only)
             VALUES ('c1', 'conn', 'p-not-here', 't-not-here', 'staging', 1)",
            [],
        )
        .unwrap();

        apply(&conn);

        let named: (Option<String>, Option<String>, Option<String>, i64) = conn
            .query_row(
                "SELECT proxy_profile_id, ssh_tunnel_profile_id, environment, read_only
                 FROM cfg_connection_profiles WHERE id = 'c1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            named,
            (
                Some("p-not-here".to_string()),
                Some("t-not-here".to_string()),
                Some("staging".to_string()),
                1
            ),
            "the stored ids and every other column survive the rebuild"
        );
        assert!(
            fk_target_tables(&conn).is_empty(),
            "no foreign key is left on the profile"
        );
    }

    #[test]
    fn second_run_is_noop() {
        let conn = Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", "OFF").unwrap();
        seed_schema(&conn);

        apply(&conn);
        apply(&conn);

        assert!(fk_target_tables(&conn).is_empty());
    }
}
