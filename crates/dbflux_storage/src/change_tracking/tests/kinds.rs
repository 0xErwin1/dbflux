//! Format version, tracking by kind, built-in transitions and reading.

use super::*;

const FUTURE: i64 = 4;

fn schema(fixture: &Fixture) -> Vec<String> {
    test_support::query_column(
        &fixture.runtime,
        "SELECT type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_master ORDER BY name",
        &[],
    )
    .expect("schema")
    .into_iter()
    .map(|value| format!("{value:?}"))
    .collect()
}

fn newer(fixture: &Fixture) {
    fixture.sql(&format!(
        "UPDATE syn_meta SET format = {FUTURE};
         DROP TRIGGER syn_snippet_insert;
         CREATE TRIGGER syn_snippet_insert AFTER INSERT ON snp_snippets BEGIN SELECT 1; END;"
    ));
}

#[test]
fn a_newer_format_is_left_alone_at_open() {
    let fixture = Fixture::enabled();
    newer(&fixture);
    let before = schema(&fixture);

    let _reopened = fixture.reopen();

    assert_eq!(schema(&fixture), before);
}

#[test]
fn a_newer_format_refuses_every_operation_and_changes_nothing() {
    let fixture = Fixture::enabled();
    fixture.query();
    let pending = fixture.pending();
    newer(&fixture);
    let before = schema(&fixture);
    let states = "SELECT COUNT(*) FROM syn_records WHERE dirty = 1";

    let tracking = &fixture.tracking;
    let errors = [
        tracking.enable("space-a", SNIPPET, 0).err(),
        tracking.disable(SNIPPET).err(),
        tracking.forget(QUERY, 1).err(),
        tracking.enabled().err(),
        tracking.pending().err(),
        tracking.state(QUERY, "x").err(),
        tracking.feed_position().err(),
        tracking.mark_synced(&pending[0], 4, None).err(),
        tracking.apply(&RemoteBatch::default()).err(),
        tracking.choose("space-a", &[], None).err(),
        tracking.preferences().err(),
        tracking.unread(None, 1).err(),
        tracking.save_sent("commit", &[]).err(),
        tracking.sent().err(),
        tracking.settle_sent(1).err(),
        tracking.drop_sent(1).err(),
    ];

    for (index, error) in errors.into_iter().enumerate() {
        assert!(
            matches!(error, Some(StorageError::TrackingNewerFormat { found }) if found == FUTURE),
            "operation {index}: {error:?}"
        );
    }
    assert_eq!(schema(&fixture), before);
    assert_eq!(fixture.count(states), 1);
}

#[test]
fn opening_upgrades_an_older_format_and_keeps_every_state() {
    let fixture = Fixture::new();
    let query = fixture.query();
    fixture.sql(&format!(
        "CREATE TABLE syn_meta (
             id INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
             space_id TEXT NOT NULL,
             applying_remote INTEGER NOT NULL DEFAULT 0);
         CREATE TABLE syn_records (
             space_id TEXT NOT NULL, collection TEXT NOT NULL, record_id TEXT NOT NULL,
             synced_version INTEGER NOT NULL DEFAULT 0, dirty INTEGER NOT NULL,
             deleted INTEGER NOT NULL, change_counter INTEGER NOT NULL,
             PRIMARY KEY (space_id, collection, record_id));
         INSERT INTO syn_meta (id, space_id) VALUES (1, 'space-a');
         INSERT INTO syn_records VALUES ('space-a', 'saved_sql_query', '{}', 7, 0, 0, 4);
         INSERT INTO syn_records VALUES ('space-a', 'snippet', 'gone', 2, 1, 1, 3);",
        query.id
    ));

    let _reopened = fixture.reopen();

    assert_eq!(
        fixture.tracking.state(QUERY, &query.id).expect("state"),
        Some(RecordState {
            synced_version: 7,
            digest: None,
            dirty: false,
            deleted: false,
            change_counter: 4,
        })
    );
    assert_eq!(fixture.marked(), vec![change(SNIPPET, "gone", true)]);
    assert_eq!(
        fixture.tracking.enabled().expect("enabled"),
        SyncCollection::ALL.map(|collection| EnabledCollection {
            collection,
            generation: 0,
            first_sync_done: false,
        })
    );
    assert_eq!(fixture.count("SELECT format FROM syn_meta"), 3);
    fixture.queries.delete(&query.id).expect("delete");
    assert_eq!(fixture.pending().len(), 2);
}

#[test]
fn opening_upgrades_format_2_and_moves_the_saved_choice() {
    let fixture = Fixture::enabled();
    let state = PreferencesState {
        version: 4,
        digest: [0; 32],
        body: "the shared choice".into(),
    };
    fixture
        .tracking
        .choose("space-a", &[], Some(state.clone()))
        .expect("save");
    // Turn the tables back into format 2, where the choice lived in syn_meta.
    fixture.sql(
        "DROP TABLE syn_preferences;
         ALTER TABLE syn_meta ADD COLUMN preferences_version INTEGER;
         ALTER TABLE syn_meta ADD COLUMN preferences_digest BLOB;
         ALTER TABLE syn_meta ADD COLUMN preferences_body TEXT;
         UPDATE syn_meta SET format = 2;
         UPDATE syn_meta SET preferences_version = 4,
             preferences_digest = zeroblob(32), preferences_body = 'the shared choice';",
    );

    let _reopened = fixture.reopen();

    assert_eq!(fixture.count("SELECT format FROM syn_meta"), 3);
    assert_eq!(
        fixture.tracking.preferences().expect("preferences"),
        Some(state)
    );
    assert_eq!(
        fixture.count(
            "SELECT COUNT(*) FROM pragma_table_info('syn_meta') WHERE name LIKE 'preferences_%'"
        ),
        0
    );
}

#[test]
fn enabling_one_kind_tracks_only_that_kind() {
    let fixture = Fixture::new();
    let query = fixture.query();
    fixture.snippet();

    fixture
        .tracking
        .enable("space-a", QUERY, 5)
        .expect("enable");

    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);
    assert_eq!(
        fixture.tracking.enabled().expect("enabled"),
        vec![EnabledCollection {
            collection: QUERY,
            generation: 5,
            first_sync_done: false,
        }]
    );
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM sqlite_master WHERE name GLOB 'syn_snippet_*'"),
        0
    );
    let _reopened = fixture.reopen();
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM sqlite_master WHERE name GLOB 'syn_snippet_*'"),
        0
    );
}

#[test]
fn enabling_another_kind_keeps_the_first_and_refuses_another_space() {
    let fixture = Fixture::new();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    let query = fixture.query();
    let (snippet_id, _) = fixture.snippet();

    let error = fixture.tracking.enable("space-b", SNIPPET, 0);
    assert!(matches!(
        error,
        Err(StorageError::TrackingSpaceMismatch { .. })
    ));
    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);

    fixture
        .tracking
        .enable("space-a", SNIPPET, 0)
        .expect("enable");
    assert_eq!(
        fixture.marked(),
        vec![
            change(QUERY, &query.id, false),
            change(SNIPPET, &snippet_id, false)
        ]
    );
}

#[test]
fn disabling_removes_the_kind_and_the_last_one_leaves_nothing() {
    let fixture = Fixture::new();
    let untouched = schema(&fixture);
    fixture.enable("space-a").expect("enable");
    let query = fixture.query();
    fixture.snippet();

    fixture.tracking.disable(SNIPPET).expect("disable");

    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);
    assert_eq!(
        fixture.count("SELECT COUNT(*) FROM syn_records WHERE collection = 'snippet'"),
        0
    );
    fixture.snippets.delete(BUILT_IN_ID).expect("delete");
    assert_eq!(fixture.pending().len(), 1);

    fixture.tracking.disable(QUERY).expect("disable");
    fixture.tracking.disable(QUERY).expect("disable again");

    assert_eq!(fixture.tracking_objects(), 0);
    assert_eq!(schema(&fixture), untouched);
    fixture.enable("space-b").expect("another space afterwards");
}

#[test]
fn forgetting_drops_versions_and_deletes_and_records_the_rows_as_new() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let gone = fixture.query();
    let (snippet_id, _) = fixture.snippet();
    fixture.settle();
    fixture.queries.delete(&gone.id).expect("delete");

    fixture.tracking.forget(QUERY, 2).expect("forget");

    let pending = fixture.pending();
    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);
    assert_eq!(pending[0].synced_version, 0);
    assert_eq!(
        fixture.tracking.state(QUERY, &gone.id).expect("state"),
        None
    );
    assert_eq!(
        fixture
            .tracking
            .state(SNIPPET, &snippet_id)
            .expect("state")
            .expect("kept")
            .synced_version,
        1
    );
    assert_eq!(
        fixture.tracking.enabled().expect("enabled")[0].generation,
        2
    );
    let kept = fixture.state(QUERY, &query.id);
    assert_eq!(kept.change_counter, 2);
}

#[test]
fn forgetting_a_kind_that_is_off_does_nothing() {
    let fixture = Fixture::new();
    fixture.query();

    fixture.tracking.forget(QUERY, 1).expect("forget");

    assert_eq!(fixture.tracking_objects(), 0);
}

#[test]
fn a_snippet_that_becomes_built_in_loses_its_state_without_a_delete_mark() {
    let fixture = Fixture::enabled();
    let (snippet_id, _) = fixture.snippet();
    fixture.settle();

    fixture.sql(&format!(
        "UPDATE snp_snippets SET builtin_key = 'sql.mine' WHERE id = '{snippet_id}'"
    ));

    assert_eq!(fixture.pending(), Vec::new());
    assert_eq!(
        fixture.tracking.state(SNIPPET, &snippet_id).expect("state"),
        None
    );
}

#[test]
fn a_snippet_that_stops_being_built_in_is_recorded() {
    let fixture = Fixture::enabled();

    fixture.sql(&format!(
        "UPDATE snp_snippets SET builtin_key = NULL WHERE id = '{BUILT_IN_ID}'"
    ));

    assert_eq!(fixture.marked(), vec![change(SNIPPET, BUILT_IN_ID, false)]);
}

#[test]
fn rows_are_the_synced_fields_with_tracking_off() {
    let fixture = Fixture::new();
    let query = fixture.query();
    let (snippet_id, draft) = fixture.snippet();
    let created_at = fixture
        .queries
        .get(&query.id)
        .expect("get")
        .expect("row")
        .created_at;

    assert_eq!(
        fixture.tracking.rows(QUERY).expect("rows"),
        vec![Record {
            id: query.id,
            content: RecordContent::SavedSqlQuery(SavedQueryContent {
                name: "name".into(),
                sql: "SELECT 1".into(),
                is_favorite: false,
                created_at,
            }),
        }]
    );
    assert_eq!(
        fixture.tracking.rows(SNIPPET).expect("rows"),
        vec![Record {
            id: snippet_id,
            content: RecordContent::Snippet(draft),
        }]
    );
    assert_eq!(fixture.tracking_objects(), 0);
}

#[test]
fn a_migration_restores_the_triggers_in_its_own_transaction() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();
    let installed = fixture.tracking_objects();

    fixture.migrate(Rewrite(
        "CREATE TABLE rebuilt (
             id TEXT PRIMARY KEY, folder_id TEXT, name TEXT NOT NULL, sql TEXT NOT NULL,
             is_favorite INTEGER NOT NULL DEFAULT 0, connection_id TEXT,
             created_at TEXT NOT NULL DEFAULT (datetime('now')),
             last_used_at TEXT NOT NULL DEFAULT (datetime('now')));
         INSERT INTO rebuilt SELECT * FROM st_saved_queries;
         DROP TABLE st_saved_queries;
         ALTER TABLE rebuilt RENAME TO st_saved_queries;",
    ));

    assert_eq!(fixture.tracking_objects(), installed);
    fixture.queries.delete(&query.id).expect("delete");
    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, true)]);
}

#[test]
fn a_migration_can_drop_a_column_that_is_no_longer_tracked() {
    let fixture = Fixture::enabled();
    fixture.sql(
        "ALTER TABLE snp_snippets ADD COLUMN extra TEXT;
         DROP TRIGGER syn_snippet_update;
         CREATE TRIGGER syn_snippet_update AFTER UPDATE ON snp_snippets
             WHEN NEW.extra IS NOT OLD.extra BEGIN SELECT 1; END;",
    );

    fixture.migrate(Rewrite("ALTER TABLE snp_snippets DROP COLUMN extra"));

    let (snippet_id, _) = fixture.snippet();
    assert_eq!(fixture.marked(), vec![change(SNIPPET, &snippet_id, false)]);
}

#[test]
fn what_a_migration_writes_to_a_tracked_table_is_recorded() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();

    fixture.migrate(Rewrite("UPDATE st_saved_queries SET sql = 'SELECT 2'"));

    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);
}

#[test]
fn every_tracked_column_exists_after_all_migrations() {
    let fixture = Fixture::new();

    for collection in &COLLECTIONS {
        for column in collection.columns() {
            assert_eq!(
                fixture.count(&format!(
                    "SELECT COUNT(*) FROM pragma_table_info('{}') WHERE name = '{column}'",
                    collection.table
                )),
                1,
                "{}.{column} is tracked: a migration that drops or renames it must update \
                 change_tracking/collections.rs and raise the tracking FORMAT",
                collection.table
            );
        }
    }
}

/// An older build fails on a collection it does not know, unless the format
/// tells it to leave tracking alone.
#[test]
fn a_new_kind_raises_the_format() {
    assert_eq!(
        (FORMAT, SyncCollection::ALL.map(SyncCollection::name)),
        (3, ["saved_sql_query", "snippet"]),
        "raise FORMAT together with the collections or tables, and give the upgrade from the old one"
    );
}

#[test]
fn forgetting_records_the_items_that_had_no_state() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.snippet();
    fixture.sql("DELETE FROM syn_records");

    fixture.tracking.forget(QUERY, 1).expect("forget");

    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);
    assert_eq!(fixture.state(QUERY, &query.id).synced_version, 0);
}

#[test]
fn a_snapshot_gives_the_built_in_prefixes_while_snippets_are_tracked() {
    let fixture = Fixture::new();
    fixture.snippet();
    fixture
        .tracking
        .enable("space-a", QUERY, 0)
        .expect("enable");
    assert_eq!(
        fixture.tracking.snapshot(&[]).expect("snapshot").built_ins,
        Vec::new()
    );

    fixture
        .tracking
        .enable("space-a", SNIPPET, 0)
        .expect("enable");
    let built_ins = fixture.tracking.snapshot(&[]).expect("snapshot").built_ins;

    let mut expected: Vec<_> = fixture
        .snippets
        .list_all()
        .expect("snippets")
        .into_iter()
        .filter(|snippet| snippet.builtin_key.is_some())
        .map(|snippet| BuiltInPrefix {
            id: snippet.id,
            language: snippet.language,
            prefix: snippet.prefix,
        })
        .collect();
    expected.sort_by(|a, b| a.id.cmp(&b.id));
    assert!(!expected.is_empty());
    assert_eq!(built_ins, expected);
}

#[test]
fn the_count_of_a_kind_is_that_of_its_rows_without_the_built_ins() {
    let fixture = Fixture::new();
    fixture.query();
    fixture.query();
    fixture.snippet();

    for enabled in [false, true] {
        if enabled {
            fixture.enable("space-a").expect("enable");
        }
        for collection in SyncCollection::ALL {
            let rows = fixture.tracking.rows(collection).expect("rows").len();
            assert_eq!(fixture.tracking.count(collection).expect("count"), rows);
        }
        assert_eq!(fixture.tracking.count(QUERY).expect("count"), 2);
    }
}
