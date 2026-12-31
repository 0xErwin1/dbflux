use crate::change_tracking::{ChangeTracking, KindDirections, SyncCollection};
use crate::migrations::MigrationRegistry;
use rusqlite::Connection;
use std::path::Path;

/// What of the choices and the items the database holds.
fn counts(conn: &Connection) -> (i64, i64, i64) {
    conn.query_row(
        "SELECT (SELECT COUNT(*) FROM cfg_sync_directions),
                (SELECT COUNT(*) FROM st_saved_queries),
                (SELECT COUNT(*) FROM snp_snippets WHERE builtin_key IS NULL)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
    .expect("what the database holds")
}

/// A database of a build without the choices, with items and tracking on.
fn populated_pre_062(path: &Path) {
    let conn = Connection::open(path).expect("open the database");
    let registry = MigrationRegistry::new();
    registry
        .run_all(&conn)
        .expect("migration chain must establish the fixture");
    conn.execute_batch(
        "DROP TABLE cfg_sync_directions;
         DELETE FROM sys_migrations WHERE name = '062_cfg_sync_directions';
         INSERT INTO st_saved_queries (id, name, sql, is_favorite, created_at)
             VALUES ('q1', 'Report', 'SELECT 1', 0, '2026-01-01T00:00:00Z');
         INSERT INTO snp_snippets
             (id, name, prefix, language, body, created_at, updated_at)
             VALUES ('s1', 'Row', 'r', 'sql', 'SELECT 2', 0, 0);",
    )
    .expect("a populated pre-062 database");
    drop(conn);

    // Tracking on, as an older build leaves it: every item is pending as
    // never synced.
    let conn = Connection::open(path).expect("open the database");
    let tracking = ChangeTracking::new(conn);
    tracking
        .enable("space", SyncCollection::SavedSqlQuery, 3)
        .expect("enable the queries");
    tracking
        .enable("space", SyncCollection::Snippet, 3)
        .expect("enable the snippets");
}

/// The upgrade adds the table of the choices of this desktop without touching
/// anything else: the items and the tracking state are as the older build
/// left them, and the choices default to on, because no row says otherwise.
fn upgrade_keeps_everything_and_defaults_to_on(path: &Path) {
    let conn = Connection::open(path).expect("open the database");
    let registry = MigrationRegistry::new();
    registry
        .run_all(&conn)
        .expect("migration 062 must upgrade the populated database");
    let applied: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sys_migrations WHERE name = '062_cfg_sync_directions'",
            [],
            |row| row.get(0),
        )
        .expect("applied migrations");
    assert_eq!(applied, 1);
    let chosen: i64 = conn
        .query_row("SELECT COUNT(*) FROM cfg_sync_directions", [], |row| {
            row.get(0)
        })
        .expect("chosen directions");
    assert_eq!(
        chosen, 0,
        "no row chooses otherwise: both directions are on until the desktop chooses"
    );
    drop(conn);

    let conn = Connection::open(path).expect("open the database");
    let tracking = ChangeTracking::new(conn);
    let enabled: Vec<_> = tracking
        .enabled()
        .expect("enabled kinds")
        .into_iter()
        .map(|kind| (kind.collection, kind.generation, kind.first_sync_done))
        .collect();
    assert_eq!(
        enabled,
        [
            (SyncCollection::SavedSqlQuery, 3, false),
            (SyncCollection::Snippet, 3, false),
        ]
    );
    assert_eq!(tracking.snapshot(&[]).expect("snapshot").pending.len(), 2);
    let queries = tracking
        .rows(SyncCollection::SavedSqlQuery)
        .expect("saved queries");
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].id, "q1");
    let snippets = tracking.rows(SyncCollection::Snippet).expect("snippets");
    assert_eq!(snippets.len(), 1);
    assert_eq!(snippets[0].id, "s1");
    assert_eq!(
        tracking.directions().expect("directions"),
        SyncCollection::ALL
            .into_iter()
            .map(|kind| (kind, KindDirections::default()))
            .collect::<Vec<_>>()
    );
}

/// A populated database of a build without the choices upgrades without loss,
/// and rerunning the migrations changes nothing.
#[test]
fn sync_directions_migration_upgrades_a_populated_database_without_loss() {
    let dir = std::env::temp_dir().join(format!("dbflux_migration_062_{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("a place for the database");
    let path = dir.join("test.db");

    populated_pre_062(&path);
    upgrade_keeps_everything_and_defaults_to_on(&path);

    // Rerunning the migrations changes nothing.
    let conn = Connection::open(&path).expect("open the database");
    let before = counts(&conn);
    MigrationRegistry::new()
        .run_all(&conn)
        .expect("rerunning the migrations must change nothing");
    let after = counts(&conn);
    assert_eq!(before, after);
    assert_eq!(after, (0, 1, 1));
    drop(conn);

    if let Err(error) = std::fs::remove_dir_all(&dir) {
        eprintln!("the scratch database could not be removed: {error}");
    }
}
