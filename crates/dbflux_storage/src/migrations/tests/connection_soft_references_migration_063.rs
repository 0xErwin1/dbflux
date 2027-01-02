//! Migration 063 on a database that already holds connections: the rebuild of
//! `cfg_connection_profiles` keeps the rows of the tables that reference it.

use crate::bootstrap::StorageRuntime;
use crate::migrations::MigrationRegistry;

#[test]
fn upgrading_a_populated_database_keeps_the_children_of_each_profile() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("dbflux.db");
    let conn = crate::sqlite::open_database(&path).expect("open");
    crate::sqlite::set_foreign_keys(&conn, false).expect("foreign keys off");

    let mut before_063 = MigrationRegistry::new();
    let position = before_063
        .migrations
        .iter()
        .position(|migration| migration.name() == "063_connection_soft_references")
        .expect("063 is registered");
    before_063.migrations.truncate(position);
    before_063.run_all(&conn).expect("migrate to 062");

    crate::sqlite::set_foreign_keys(&conn, true).expect("foreign keys on");
    conn.execute_batch(
        "INSERT INTO cfg_connection_profiles (id, name) VALUES ('c1', 'one');
         INSERT INTO cfg_connection_profile_settings (id, profile_id, setting_key)
             VALUES ('i1', 'c1', 'k');
         INSERT INTO st_saved_queries (id, name, sql, connection_id)
             VALUES ('q1', 'q', 'SELECT 1', 'c1');",
    )
    .expect("seed");

    let _runtime = StorageRuntime::for_path(path).expect("upgrade");

    let kept: (i64, i64) = conn
        .query_row(
            "SELECT (SELECT COUNT(*) FROM cfg_connection_profile_settings WHERE profile_id = 'c1'),
                    (SELECT COUNT(*) FROM st_saved_queries WHERE connection_id = 'c1')",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("read");
    assert_eq!(kept, (1, 1));
}
