//! Applying what came from the server, and the cases of S9 and S10.

use super::*;

const PROFILE: &str = "0196a000-0000-7000-8000-0000000000aa";

fn query_content(name: &str, sql: &str) -> RecordContent {
    RecordContent::SavedSqlQuery(SavedQueryContent {
        name: name.into(),
        sql: sql.into(),
        is_favorite: true,
        created_at: "2020-01-02 03:04:05".into(),
    })
}

fn snippet_content(name: &str, prefix: &str, body: &str) -> RecordContent {
    RecordContent::Snippet(SnippetDraft {
        name: name.into(),
        prefix: prefix.into(),
        language: "sql".into(),
        body: body.into(),
    })
}

fn put(id: &str, version: i64, content: RecordContent) -> RemoteOp {
    RemoteOp::Put {
        id: id.into(),
        version,
        content,
        upload: false,
    }
}

fn upload(id: &str, version: i64, content: RecordContent) -> RemoteOp {
    RemoteOp::Put {
        id: id.into(),
        version,
        content,
        upload: true,
    }
}

impl Fixture {
    fn apply(&self, feed_position: i64, operations: Vec<RemoteOp>) -> Result<(), StorageError> {
        self.resolve(feed_position, operations, Vec::new())
    }

    fn resolve(
        &self,
        feed_position: i64,
        operations: Vec<RemoteOp>,
        resolved: Vec<PendingChange>,
    ) -> Result<(), StorageError> {
        self.tracking.apply(&RemoteBatch {
            feed_position,
            operations,
            resolved,
        })
    }

    fn contents(&self, collection: SyncCollection, id: &str) -> Option<RecordContent> {
        self.tracking
            .rows(collection)
            .expect("rows")
            .into_iter()
            .find(|record| record.id == id)
            .map(|record| record.content)
    }

    fn state(&self, collection: SyncCollection, id: &str) -> RecordState {
        self.tracking
            .state(collection, id)
            .expect("state")
            .expect("tracked")
    }

    fn placed_query(&self) -> SavedQueryDto {
        test_support::insert_connection_profile(&self.runtime, PROFILE, "p").expect("profile");
        self.queries
            .create_folder(&SavedQueryFolderDto {
                id: "folder".into(),
                parent_id: None,
                name: "f".into(),
                position: 0,
                created_at: String::new(),
                updated_at: String::new(),
            })
            .expect("folder");
        let mut dto = SavedQueryDto::new(
            "name".into(),
            "SELECT 1".into(),
            Some(PROFILE.parse().expect("uuid")),
        );
        dto.folder_id = Some("folder".into());
        self.queries.insert(&dto).expect("insert");
        dto
    }

    fn placement(&self, id: &str) -> (Option<String>, Option<String>) {
        let dto = self.queries.get(id).expect("get").expect("row");
        (dto.connection_id, dto.folder_id)
    }

    fn built_in_prefix(&self) -> String {
        self.snippets
            .get(BUILT_IN_ID)
            .expect("get")
            .expect("built-in")
            .prefix
    }
}

fn synced(version: i64, change_counter: i64) -> RecordState {
    RecordState {
        synced_version: version,
        dirty: false,
        deleted: false,
        change_counter,
    }
}

#[test]
fn remote_inserts_updates_and_deletes_leave_clean_states_and_the_position() {
    let fixture = Fixture::enabled();

    fixture
        .apply(
            10,
            vec![
                put("q", 3, query_content("a", "SELECT 1")),
                put("s", 4, snippet_content("n", "abc", "b")),
            ],
        )
        .expect("insert");

    assert_eq!(
        fixture.contents(QUERY, "q"),
        Some(query_content("a", "SELECT 1"))
    );
    assert_eq!(
        fixture.contents(SNIPPET, "s"),
        Some(snippet_content("n", "abc", "b"))
    );
    assert_eq!(fixture.state(QUERY, "q"), synced(3, 0));
    assert_eq!(fixture.pending(), Vec::new());
    assert_eq!(fixture.tracking.feed_position().expect("position"), 10);

    fixture
        .apply(
            11,
            vec![
                put("q", 5, query_content("b", "SELECT 2")),
                RemoteOp::Delete {
                    collection: SNIPPET,
                    id: "s".into(),
                    version: 6,
                },
                RemoteOp::Delete {
                    collection: SNIPPET,
                    id: "never-seen".into(),
                    version: 7,
                },
            ],
        )
        .expect("update and delete");

    assert_eq!(
        fixture.contents(QUERY, "q"),
        Some(query_content("b", "SELECT 2"))
    );
    assert_eq!(fixture.contents(SNIPPET, "s"), None);
    for (id, version) in [("s", 6), ("never-seen", 7)] {
        assert_eq!(
            fixture.state(SNIPPET, id),
            RecordState {
                deleted: true,
                ..synced(version, 0)
            }
        );
    }
    assert_eq!(fixture.pending(), Vec::new());

    let local = fixture.query();
    assert_eq!(fixture.marked(), vec![change(QUERY, &local.id, false)]);
}

#[test]
fn a_remote_change_keeps_the_connection_and_folder_of_an_existing_query() {
    let fixture = Fixture::enabled();
    let query = fixture.placed_query();
    fixture.settle();

    fixture
        .apply(1, vec![put(&query.id, 2, query_content("b", "SELECT 2"))])
        .expect("apply");

    assert_eq!(
        fixture.placement(&query.id),
        (Some(PROFILE.into()), Some("folder".into()))
    );
}

#[test]
fn an_unsynced_change_is_refused_and_nothing_of_the_batch_stays() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let before = fixture.contents(QUERY, &query.id);
    let pending = fixture.pending();

    let operations = [
        put(&query.id, 2, query_content("b", "SELECT 2")),
        RemoteOp::Delete {
            collection: QUERY,
            id: query.id.clone(),
            version: 2,
        },
        RemoteOp::Rename {
            collection: QUERY,
            from: query.id.clone(),
            to: "other".into(),
        },
    ];

    for operation in operations {
        let error = fixture.apply(9, vec![put("fresh", 1, query_content("x", "y")), operation]);

        assert!(
            matches!(&error, Err(StorageError::UnsyncedChange { id, .. }) if *id == query.id),
            "{error:?}"
        );
        assert_eq!(fixture.contents(QUERY, "fresh"), None);
        assert_eq!(fixture.contents(QUERY, &query.id), before);
        assert_eq!(fixture.pending(), pending);
        assert_eq!(fixture.tracking.feed_position().expect("position"), 0);
    }
}

#[test]
fn a_change_made_after_the_caller_looked_is_still_refused() {
    let fixture = Fixture::enabled();
    let mut query = fixture.query();
    let seen = fixture.pending();
    query.sql = "SELECT 3".into();
    fixture.queries.update(&query).expect("update");

    let error = fixture.resolve(1, vec![put(&query.id, 2, query_content("b", "s"))], seen);

    assert!(matches!(error, Err(StorageError::UnsyncedChange { .. })));
}

#[test]
fn equal_content_on_both_sides_becomes_clean() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let content = fixture.contents(QUERY, &query.id).expect("row");

    fixture
        .resolve(1, vec![put(&query.id, 2, content)], fixture.pending())
        .expect("apply");

    assert_eq!(fixture.pending(), Vec::new());
    assert_eq!(fixture.state(QUERY, &query.id).synced_version, 2);
}

#[test]
fn a_query_changed_on_both_sides_is_kept_twice() {
    let fixture = Fixture::enabled();
    let query = fixture.placed_query();

    fixture
        .resolve(
            1,
            vec![
                RemoteOp::Add {
                    id: "copy".into(),
                    content: query_content("name (laptop)", "SELECT 1"),
                    local_values_of: Some(query.id.clone()),
                },
                put(&query.id, 2, query_content("name", "SELECT 2")),
            ],
            fixture.pending(),
        )
        .expect("apply");

    assert_eq!(
        fixture.contents(QUERY, "copy"),
        Some(query_content("name (laptop)", "SELECT 1"))
    );
    assert_eq!(
        fixture.contents(QUERY, &query.id),
        Some(query_content("name", "SELECT 2"))
    );
    let local = (Some(PROFILE.into()), Some("folder".into()));
    assert_eq!(fixture.placement("copy"), local);
    assert_eq!(fixture.placement(&query.id), local);
    assert_eq!(fixture.marked(), vec![change(QUERY, "copy", false)]);
    assert_eq!(fixture.state(QUERY, "copy").synced_version, 0);
}

#[test]
fn a_snippet_changed_on_both_sides_keeps_the_prefix_on_the_local_copy() {
    let fixture = Fixture::enabled();
    let (snippet_id, _) = fixture.snippet();

    fixture
        .resolve(
            1,
            vec![
                upload(&snippet_id, 2, snippet_content("name", "pre-2", "feed")),
                RemoteOp::Add {
                    id: "copy".into(),
                    content: snippet_content("name (laptop)", "pre", "local"),
                    local_values_of: Some(snippet_id.clone()),
                },
            ],
            fixture.pending(),
        )
        .expect("apply");

    let mut marked = vec![
        change(SNIPPET, &snippet_id, false),
        change(SNIPPET, "copy", false),
    ];
    marked.sort();
    assert_eq!(fixture.marked(), marked);
    assert_eq!(fixture.state(SNIPPET, &snippet_id).synced_version, 2);
    assert_eq!(
        fixture.contents(SNIPPET, "copy"),
        Some(snippet_content("name (laptop)", "pre", "local"))
    );
}

#[test]
fn deleted_here_and_changed_there_the_changed_one_stays() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    fixture.settle();
    fixture.queries.delete(&query.id).expect("delete");

    fixture
        .resolve(
            1,
            vec![put(&query.id, 2, query_content("b", "SELECT 2"))],
            fixture.pending(),
        )
        .expect("apply");

    assert_eq!(
        fixture.contents(QUERY, &query.id),
        Some(query_content("b", "SELECT 2"))
    );
    assert_eq!(fixture.pending(), Vec::new());
    assert!(!fixture.state(QUERY, &query.id).deleted);
}

#[test]
fn changed_here_and_deleted_there_the_local_one_goes_up_over_the_delete() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let content = fixture.contents(QUERY, &query.id).expect("row");

    fixture
        .resolve(
            1,
            vec![upload(&query.id, 8, content.clone())],
            fixture.pending(),
        )
        .expect("apply");

    assert_eq!(fixture.contents(QUERY, &query.id), Some(content));
    let pending = fixture.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].synced_version, 8);
    assert!(!pending[0].deleted);
}

#[test]
fn a_prefix_in_the_way_is_typed_and_rolls_everything_back() {
    let fixture = Fixture::enabled();
    let (snippet_id, draft) = fixture.snippet();
    fixture.settle();

    let error = fixture.apply(
        4,
        vec![
            put("q", 1, query_content("a", "b")),
            put("incoming", 1, snippet_content("n", &draft.prefix, "b")),
        ],
    );

    assert!(
        matches!(
            &error,
            Err(StorageError::SnippetPrefixTaken { id, language, prefix, holder })
                if id == "incoming" && language == "sql" && *prefix == draft.prefix
                    && *holder == snippet_id
        ),
        "{error:?}"
    );
    assert_eq!(fixture.contents(QUERY, "q"), None);
    assert_eq!(fixture.tracking.state(QUERY, "q").expect("state"), None);
    assert_eq!(fixture.tracking.feed_position().expect("position"), 0);
}

#[test]
fn an_incoming_snippet_renamed_for_a_local_one_stays_pending() {
    let fixture = Fixture::enabled();
    let (snippet_id, _) = fixture.snippet();

    fixture
        .apply(
            1,
            vec![upload("incoming", 3, snippet_content("n", "pre-2", "b"))],
        )
        .expect("apply");

    let mut marked = vec![
        change(SNIPPET, "incoming", false),
        change(SNIPPET, &snippet_id, false),
    ];
    marked.sort();
    assert_eq!(fixture.marked(), marked);
    assert_eq!(fixture.state(SNIPPET, "incoming").synced_version, 3);
}

#[test]
fn a_built_in_gives_way_only_here() {
    let fixture = Fixture::enabled();

    fixture
        .apply(
            1,
            vec![
                put("incoming", 1, snippet_content("n", "sel", "b")),
                RemoteOp::RenameBuiltIn {
                    id: BUILT_IN_ID.into(),
                    prefix: "sel-2".into(),
                },
            ],
        )
        .expect("apply");

    assert_eq!(fixture.built_in_prefix(), "sel-2");
    assert_eq!(fixture.pending(), Vec::new());
    assert_eq!(
        fixture.tracking.state(SNIPPET, BUILT_IN_ID).expect("state"),
        None
    );
}

#[test]
fn built_in_snippets_take_no_remote_write() {
    let fixture = Fixture::enabled();
    let prefix = fixture.built_in_prefix();
    let operations = [
        put(BUILT_IN_ID, 1, snippet_content("n", "zzz", "b")),
        RemoteOp::Delete {
            collection: SNIPPET,
            id: BUILT_IN_ID.into(),
            version: 1,
        },
        RemoteOp::Rename {
            collection: SNIPPET,
            from: BUILT_IN_ID.into(),
            to: "other".into(),
        },
    ];

    for operation in operations {
        let error = fixture.apply(1, vec![operation]);
        assert!(
            matches!(error, Err(StorageError::BuiltInSnippet { .. })),
            "{error:?}"
        );
    }
    assert_eq!(fixture.built_in_prefix(), prefix);
    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn a_local_item_takes_the_id_of_the_account() {
    let fixture = Fixture::enabled();
    let query = fixture.placed_query();
    let content = fixture.contents(QUERY, &query.id).expect("row");

    fixture
        .resolve(
            1,
            vec![
                RemoteOp::Rename {
                    collection: QUERY,
                    from: query.id.clone(),
                    to: "theirs".into(),
                },
                put("theirs", 5, content),
            ],
            fixture.pending(),
        )
        .expect("apply");

    assert_eq!(fixture.contents(QUERY, &query.id), None);
    assert_eq!(
        fixture.placement("theirs"),
        (Some(PROFILE.into()), Some("folder".into()))
    );
    assert_eq!(
        fixture.tracking.state(QUERY, &query.id).expect("state"),
        None
    );
    assert_eq!(fixture.state(QUERY, "theirs"), synced(5, 1));
    assert_eq!(fixture.pending(), Vec::new());
}

#[test]
fn renaming_alone_keeps_the_record_tracked() {
    let fixture = Fixture::enabled();
    let query = fixture.query();

    fixture
        .resolve(
            1,
            vec![RemoteOp::Rename {
                collection: QUERY,
                from: query.id,
                to: "theirs".into(),
            }],
            fixture.pending(),
        )
        .expect("apply");

    assert_eq!(fixture.marked(), vec![change(QUERY, "theirs", false)]);
}

#[test]
fn snippets_that_swapped_their_prefixes_apply_together() {
    let fixture = Fixture::enabled();
    fixture
        .apply(
            1,
            vec![
                put("a", 1, snippet_content("a", "one", "a")),
                put("b", 1, snippet_content("b", "two", "b")),
            ],
        )
        .expect("insert");

    fixture
        .apply(
            2,
            vec![
                put("a", 2, snippet_content("a", "two", "a")),
                put("b", 2, snippet_content("b", "one", "b")),
            ],
        )
        .expect("swap");

    assert_eq!(
        fixture.contents(SNIPPET, "a"),
        Some(snippet_content("a", "two", "a"))
    );
    assert_eq!(
        fixture.contents(SNIPPET, "b"),
        Some(snippet_content("b", "one", "b"))
    );
}

#[test]
fn an_older_version_or_position_never_replaces_a_newer_one() {
    let fixture = Fixture::enabled();
    fixture
        .apply(9, vec![put("q", 5, query_content("new", "new"))])
        .expect("apply");

    let error = fixture.apply(10, vec![put("q", 4, query_content("old", "old"))]);
    assert!(
        matches!(
            error,
            Err(StorageError::StaleRemoteVersion {
                version: 4,
                applied: 5,
                ..
            })
        ),
        "{error:?}"
    );
    assert_eq!(
        fixture.contents(QUERY, "q"),
        Some(query_content("new", "new"))
    );

    fixture.apply(3, Vec::new()).expect("older position");
    assert_eq!(fixture.tracking.feed_position().expect("position"), 9);
}

#[test]
fn applying_to_a_kind_that_is_off_is_refused() {
    let fixture = Fixture::new();
    let off = fixture.apply(1, vec![put("q", 1, query_content("a", "b"))]);
    assert!(
        matches!(off, Err(StorageError::TrackingOff { .. })),
        "{off:?}"
    );

    fixture
        .tracking
        .enable("space-a", SNIPPET, 0)
        .expect("enable");
    let other = fixture.apply(1, vec![put("q", 1, query_content("a", "b"))]);
    assert!(
        matches!(other, Err(StorageError::TrackingOff { .. })),
        "{other:?}"
    );
    assert_eq!(fixture.tracking.rows(QUERY).expect("rows"), Vec::new());
}

#[test]
fn an_invalid_incoming_snippet_is_refused() {
    let fixture = Fixture::enabled();

    let error = fixture.apply(1, vec![put("s", 1, snippet_content("n", "  ", "b"))]);

    assert_eq!(
        error.expect_err("invalid").to_string(),
        "storage data error: a snippet needs a prefix"
    );
    assert_eq!(fixture.tracking.rows(SNIPPET).expect("rows"), Vec::new());
}

#[test]
fn an_operation_on_a_missing_or_taken_item_is_an_error() {
    let fixture = Fixture::enabled();
    let query = fixture.query();
    let operations = [
        RemoteOp::Rename {
            collection: QUERY,
            from: "missing".into(),
            to: "other".into(),
        },
        RemoteOp::RenameBuiltIn {
            id: "missing".into(),
            prefix: "zzz".into(),
        },
        RemoteOp::Add {
            id: query.id.clone(),
            content: query_content("over", "over"),
            local_values_of: None,
        },
    ];

    for operation in operations {
        let error = fixture.resolve(1, vec![operation], fixture.pending());
        assert!(matches!(error, Err(StorageError::Data(_))), "{error:?}");
    }
    assert_eq!(fixture.marked(), vec![change(QUERY, &query.id, false)]);
    assert_eq!(fixture.tracking.rows(QUERY).expect("rows").len(), 1);
}
