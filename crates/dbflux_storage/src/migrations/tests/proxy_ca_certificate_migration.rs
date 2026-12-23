use crate::migrations::MigrationRegistry;
use rusqlite::{Connection, Result as SqlResult};

#[test]
#[expect(
    clippy::unwrap_in_result,
    reason = "fixture setup uses expect() so a failure names the setup step that broke, not just a propagated error"
)]
fn ca_certificate_migration_leaves_old_proxy_rows_without_a_ca() -> SqlResult<()> {
    let connection = Connection::open_in_memory()?;
    let registry = MigrationRegistry::new();
    registry
        .run_all(&connection)
        .expect("migration chain must establish the fixture");

    connection
        .execute_batch("ALTER TABLE cfg_proxy_profiles DROP COLUMN ca_certificate_path;")
        .expect("SQLite must support dropping the added column for the pre-060 fixture");
    connection.execute(
        "DELETE FROM sys_migrations WHERE name = '060_cfg_proxy_ca_certificate'",
        [],
    )?;
    connection.execute(
        "INSERT INTO cfg_proxy_profiles (id, name, kind, host, port, auth_kind, enabled, save_secret) \
         VALUES ('old', 'old proxy', 'Https', 'proxy.local', 8080, 'none', 1, 0)",
        [],
    )?;

    registry
        .run_all(&connection)
        .expect("migration 060 must upgrade stored proxies");

    let stored: (String, Option<String>) = connection.query_row(
        "SELECT name, ca_certificate_path FROM cfg_proxy_profiles WHERE id = 'old'",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(stored, ("old proxy".to_string(), None));

    Ok(())
}
