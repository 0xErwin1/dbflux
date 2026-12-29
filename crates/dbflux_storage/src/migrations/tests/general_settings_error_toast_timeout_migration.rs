use crate::migrations::MigrationRegistry;
use rusqlite::{Connection, Result as SqlResult};

#[test]
#[expect(
    clippy::unwrap_in_result,
    reason = "fixture setup uses expect() so a failure names the setup step that broke, not just a propagated error"
)]
fn error_toast_timeout_migration_keeps_errors_on_existing_settings() -> SqlResult<()> {
    let connection = Connection::open_in_memory()?;
    let registry = MigrationRegistry::new();
    registry
        .run_all(&connection)
        .expect("migration chain must establish the fixture");

    connection
        .execute_batch(
            "ALTER TABLE cfg_general_settings DROP COLUMN error_toast_auto_dismiss_secs;",
        )
        .expect("SQLite must support dropping the added column for the pre-061 fixture");
    connection.execute(
        "DELETE FROM sys_migrations WHERE name = '061_general_settings_error_toast_timeout'",
        [],
    )?;
    connection.execute(
        "UPDATE cfg_general_settings SET toast_auto_dismiss_secs = 15 WHERE id = 1",
        [],
    )?;

    registry
        .run_all(&connection)
        .expect("migration 061 must upgrade populated settings");

    let delays: (i64, i64) = connection.query_row(
        "SELECT toast_auto_dismiss_secs, error_toast_auto_dismiss_secs \
         FROM cfg_general_settings WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(delays, (15, 0));

    Ok(())
}
