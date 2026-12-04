use dbflux_storage::migrations::MigrationRegistry;
use rusqlite::{Connection, Result as SqlResult};

fn read_key_hints(connection: &Connection) -> SqlResult<(i64, String, i64, String, String)> {
    connection.query_row(
        "SELECT key_hints_enabled, key_hints_style, key_hints_delay_ms, key_hints_order, \
         key_hints_scope FROM cfg_general_settings WHERE id = 1",
        [],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )
}

#[test]
#[expect(
    clippy::unwrap_in_result,
    reason = "fixture setup uses expect() so a failure names the setup step that broke, not just a propagated error"
)]
fn key_hints_migration_adds_the_five_defaults_and_persists_settings() -> SqlResult<()> {
    let connection = Connection::open_in_memory()?;
    MigrationRegistry::new()
        .run_all(&connection)
        .expect("migration chain must apply");

    assert_eq!(
        read_key_hints(&connection)?,
        (
            1,
            "island".to_string(),
            200,
            "keymap".to_string(),
            "leader_only".to_string()
        ),
    );

    connection.execute(
        "UPDATE cfg_general_settings SET key_hints_enabled = 0, key_hints_style = 'corner', \
         key_hints_delay_ms = 1500, key_hints_order = 'alphabetical', key_hints_scope = 'any_pending' \
         WHERE id = 1",
        [],
    )?;
    assert_eq!(
        read_key_hints(&connection)?,
        (
            0,
            "corner".to_string(),
            1500,
            "alphabetical".to_string(),
            "any_pending".to_string()
        ),
    );

    for column in [
        "key_hints_enabled",
        "key_hints_style",
        "key_hints_delay_ms",
        "key_hints_order",
        "key_hints_scope",
    ] {
        let null_value = connection.execute(
            &format!("UPDATE cfg_general_settings SET {column} = NULL WHERE id = 1"),
            [],
        );
        assert!(null_value.is_err(), "{column} must be NOT NULL");
    }

    Ok(())
}

#[test]
#[expect(
    clippy::unwrap_in_result,
    reason = "fixture setup uses expect() so a failure names the setup step that broke, not just a propagated error"
)]
fn key_hints_migration_upgrades_populated_settings() -> SqlResult<()> {
    let connection = Connection::open_in_memory()?;
    let registry = MigrationRegistry::new();
    registry
        .run_all(&connection)
        .expect("migration chain must establish the fixture");

    connection
        .execute_batch(
            "ALTER TABLE cfg_general_settings DROP COLUMN key_hints_enabled;
             ALTER TABLE cfg_general_settings DROP COLUMN key_hints_style;
             ALTER TABLE cfg_general_settings DROP COLUMN key_hints_delay_ms;
             ALTER TABLE cfg_general_settings DROP COLUMN key_hints_order;
             ALTER TABLE cfg_general_settings DROP COLUMN key_hints_scope;",
        )
        .expect("SQLite must support dropping the added columns for the pre-055 fixture");
    connection.execute(
        "DELETE FROM sys_migrations WHERE name = '055_general_settings_key_hints'",
        [],
    )?;
    connection.execute(
        "UPDATE cfg_general_settings SET theme = 'light', ui_font_size = 15.0 WHERE id = 1",
        [],
    )?;

    registry
        .run_all(&connection)
        .expect("migration 055 must upgrade populated settings");

    let (theme, ui_font_size): (String, f64) = connection.query_row(
        "SELECT theme, ui_font_size FROM cfg_general_settings WHERE id = 1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(theme, "light");
    assert_eq!(ui_font_size, 15.0);
    assert_eq!(
        read_key_hints(&connection)?,
        (
            1,
            "island".to_string(),
            200,
            "keymap".to_string(),
            "leader_only".to_string()
        ),
    );

    registry
        .run_all(&connection)
        .expect("rerunning the registry must be idempotent");
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM sys_migrations WHERE name = '055_general_settings_key_hints'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(count, 1, "055 must remain recorded once");

    Ok(())
}
