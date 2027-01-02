use super::*;
use crate::kind;

#[test]
fn a_conflict_copy_keeps_the_local_connection_and_folder_and_is_told() {
    let mut device = Device::on();
    device.sql(
        "INSERT INTO cfg_connection_profiles (id, name) VALUES ('c', 'c')",
        &[],
    );
    device.synced("x", 1, query_content("Name", "a"));
    device.sql(
        "UPDATE st_saved_queries SET connection_id = 'c', sql = 'b'",
        &[],
    );

    let plan = device.pull(&[record("x", 2, &query_body("Name", "c"))]);

    let connections = test_support::query_column(
        &device.runtime,
        "SELECT connection_id FROM st_saved_queries ORDER BY id",
        &[],
    )
    .expect("connections");
    assert_eq!(connections, vec![SqlValue::from("c"), SqlValue::from("c")]);
    assert_eq!(
        device.queries()["laptop-1"],
        ("Name (laptop)".into(), "b".into())
    );
    assert_eq!(
        plan.notices,
        [Notice::Conflict {
            collection: QUERY,
            id: "x".into(),
            copy_id: "laptop-1".into(),
            copy_name: "Name (laptop)".into(),
        }]
    );
    assert!(device.dirty(QUERY, "laptop-1"));
}

/// A local item of each kind, as the tests below store it.
fn kept(device: &Device, collection: SyncCollection, id: &str) {
    match collection {
        SyncCollection::SavedSqlQuery => device.query(id, "n", "a"),
        SyncCollection::Snippet => device.snippet(id, "s", "p", "body"),
        SyncCollection::SshTunnel => {
            device.enable_tunnels();
            device.tunnel(id, "t", "h");
        }
    }
}

/// The same tunnel on a desktop that does not keep its secret.
fn unsaved_secret(mut content: RecordContent) -> RecordContent {
    if let RecordContent::SshTunnel(tunnel) = &mut content {
        tunnel.save_secret = false;
    }
    content
}

/// How two items are equal is what the kind of their content says, and the
/// plan makes one item of what the kind says equal and nothing else.
#[test]
fn items_equal_as_their_kind_says_become_one_and_nothing_else() {
    let query_equal = RecordContent::SavedSqlQuery(SavedQueryContent {
        name: "n".into(),
        sql: "a".into(),
        is_favorite: true,
        created_at: "2020-01-01T00:00:00Z".into(),
    });
    let cases = [
        (
            QUERY,
            query_content("n", "a"),
            query_equal,
            query_content("n", "b"),
        ),
        (
            SNIPPET,
            snippet_content("s", "p", "body"),
            snippet_content("s", "p", "body"),
            snippet_content("s", "p", "other"),
        ),
        (
            SyncCollection::SshTunnel,
            tunnel_content("t", "h"),
            unsaved_secret(tunnel_content("t", "h")),
            tunnel_content("t", "other"),
        ),
    ];

    for (collection, local, equal, apart) in cases {
        // The descriptor of the kind says which items are equal.
        assert_eq!(
            kind::equal_by(&local),
            kind::equal_by(&equal),
            "equal by {collection:?}"
        );
        assert_ne!(
            kind::equal_by(&local),
            kind::equal_by(&apart),
            "apart by {collection:?}"
        );

        // The real plan makes one item of what the kind says equal, and the
        // values of the account are the ones that stay.
        let mut merged = Device::first_sync();
        kept(&merged, collection, "l");
        let plan = merged.pull(&[record("a", 1, &Body::Item(equal.clone()))]);
        assert_eq!(
            contents(&merged).keys().collect::<Vec<_>>(),
            [&(collection, "a".to_string())],
            "merged"
        );
        assert_eq!(plan.notices, Vec::new(), "merged");
        let counts = |plan: &Plan, collection: SyncCollection| {
            plan.first_sync
                .iter()
                .find(|(kind, _)| *kind == collection)
                .map(|(_, counts)| *counts)
        };
        assert_eq!(
            counts(&plan, collection),
            Some(FirstSyncCounts {
                equal: 1,
                ..FirstSyncCounts::default()
            }),
            "merged"
        );
        if collection == QUERY {
            let favorite = test_support::query_i64(
                &merged.runtime,
                "SELECT is_favorite FROM st_saved_queries WHERE id = 'a'",
                &[],
            )
            .expect("favorite");
            assert_eq!(favorite, 1, "the values of the account");
        }

        // The real plan keeps apart what the kind says apart.
        let mut separate = Device::first_sync();
        kept(&separate, collection, "l");
        let plan = separate.pull(&[record("a", 1, &Body::Item(apart.clone()))]);
        assert_eq!(contents(&separate).len(), 2, "apart");
        assert_eq!(
            counts(&plan, collection),
            Some(FirstSyncCounts {
                added_here: 1,
                added_to_account: 1,
                ..FirstSyncCounts::default()
            }),
            "apart"
        );
    }
}

/// What a conflict does is what the kind of the item says: the local copy
/// keeps its content and carries the name the kind gives it.
#[test]
fn a_conflict_copy_carries_the_name_its_kind_gives_it() {
    // The saved-query kind.
    let mut device = Device::on();
    device.synced("x", 1, query_content("Name", "a"));
    device.set_sql("x", "b");
    let plan = device.pull(&[record("x", 2, &query_body("Name", "c"))]);

    let mut copy = query_content("Name", "b");
    let copy_name = kind::conflicting_name(&mut copy, device.name);
    assert_eq!(
        plan.notices,
        [Notice::Conflict {
            collection: QUERY,
            id: "x".into(),
            copy_id: "laptop-1".into(),
            copy_name: copy_name.clone(),
        }]
    );
    assert_eq!(device.queries()["laptop-1"], (copy_name, "b".into()));

    // The snippet kind.
    let mut device = Device::on();
    device.synced("x", 1, snippet_content("s", "p", "a"));
    device.sql("UPDATE snp_snippets SET body = 'b' WHERE id = 'x'", &[]);
    let plan = device.pull(&[record("x", 2, &snippet_body("s", "p", "c"))]);

    let mut copy = snippet_content("s", "p", "b");
    let copy_name = kind::conflicting_name(&mut copy, device.name);
    assert_eq!(
        plan.notices,
        [
            Notice::Conflict {
                collection: SNIPPET,
                id: "x".into(),
                copy_id: "laptop-1".into(),
                copy_name: copy_name.clone(),
            },
            Notice::PrefixRenamed {
                id: "laptop-1".into(),
                from: "p".into(),
                to: "p-2".into(),
            },
        ]
    );
    assert_eq!(device.prefixes()["laptop-1"], "p-2");
    let copies = contents(&device);
    let Some(RecordContent::Snippet(copy)) = copies.get(&(SNIPPET, "laptop-1".to_string())) else {
        panic!("no conflict copy: {copies:?}");
    };
    assert_eq!(copy.name, copy_name);
}

#[test]
fn a_kept_and_a_restored_item_are_told() {
    let mut device = Device::on();
    device.synced("kept", 1, query_content("k", "a"));
    device.synced("back", 1, query_content("b", "a"));
    device.set_sql("kept", "b");
    device.delete_query("back");

    let plan = device.pull(&[
        record("back", 2, &query_body("b", "c")),
        tombstone(QUERY, "kept", 2),
    ]);

    assert_eq!(
        plan.notices,
        [
            Notice::Restored {
                collection: QUERY,
                id: "back".into(),
                name: "b".into(),
            },
            Notice::KeptOverDeletion {
                collection: QUERY,
                id: "kept".into(),
                name: "k".into(),
            },
        ]
    );
}

#[test]
fn what_is_not_understood_is_told_and_kept_unread_and_does_not_stop_the_rest() {
    let mut device = Device::on();
    device.built_in("builtin", "bi");
    device.synced("newer", 1, query_content("n", "a"));
    let good = query_body("n", "g");
    let good_bytes = good.encode().expect("encode");
    let unknown_field = br#"{"name":"n","sql":"s","is_favorite":false,"created_at":"c","x":1}"#;
    let records = [
        raw_record("saved_sql_query", "newer", 2, 2, Some(b"{}")),
        raw_record("saved_sql_query", "extra", FORMAT, 1, Some(unknown_field)),
        raw_record("saved_chart", "chart", FORMAT, 1, Some(b"{}")),
        raw_record("snippet", "builtin", FORMAT, 1, Some(&snippet_bytes("p"))),
        raw_record("snippet", "builtin", FORMAT, 1, None),
        raw_record("preferences", "other", FORMAT, 1, Some(b"{}")),
        raw_record("saved_sql_query", "good", FORMAT, 1, Some(&good_bytes)),
    ];

    let unread = [Unread {
        record_id: record_id("x", "withheld"),
        why: Why::Withheld,
    }];
    let plan = device.plan_of(&records, &unread, 9);
    device.apply(&plan.batch);

    assert_eq!(
        device.queries().keys().collect::<Vec<_>>(),
        ["good", "newer"]
    );
    assert_eq!(device.tracking.feed_position().expect("position"), 9);
    let mut kept = device.tracking.unread(None, 100).expect("unread");
    kept.sort();
    let mut expected = vec![
        record_of("saved_sql_query", "newer"),
        record_of("saved_sql_query", "extra"),
        record_of("saved_chart", "chart"),
        record_of("snippet", "builtin"),
        record_of("preferences", "other"),
        record_of("x", "withheld"),
    ];
    expected.sort();
    assert_eq!(kept, expected);

    let reasons: Vec<Option<NotUnderstood>> = plan
        .notices
        .iter()
        .map(|notice| match notice {
            Notice::NotUnderstood { why, .. } => Some(*why),
            Notice::Unread { why, .. } => {
                assert_eq!(*why, Why::Withheld);
                None
            }
            other => panic!("{other:?}"),
        })
        .collect();
    let count = |why| reasons.iter().filter(|seen| **seen == why).count();
    assert_eq!(count(None), 1);
    assert_eq!(count(Some(NotUnderstood::NewerFormat)), 1);
    assert_eq!(count(Some(NotUnderstood::UnknownCollection)), 1);
    assert_eq!(count(Some(NotUnderstood::Invalid)), 3);

    // Once it opens and is understood it is settled.
    device.pull(&[record("extra", 1, &good)]);
    assert!(
        !device
            .tracking
            .unread(None, 100)
            .expect("unread")
            .contains(&record_of("saved_sql_query", "extra"))
    );
}

fn snippet_bytes(prefix: &str) -> Vec<u8> {
    snippet_body("s", prefix, "b")
        .encode()
        .expect("encode")
        .to_vec()
}

#[test]
fn records_of_a_kind_that_is_off_change_nothing() {
    let mut device = Device::off("laptop");
    device.tracking.enable(SPACE, QUERY, 0).expect("enable");

    let plan = device.pull(&[record("s", 1, &snippet_body("s", "p", "b"))]);

    assert!(plan.batch.operations.is_empty());
    assert!(device.prefixes().is_empty());
}

#[test]
fn of_a_record_in_two_pieces_the_newest_version_counts() {
    let mut device = Device::on();

    device.pull(&[
        record("x", 2, &query_body("n", "new")),
        record("x", 1, &query_body("n", "old")),
    ]);

    assert_eq!(device.queries()["x"].1, "new");
}

#[test]
fn equal_items_with_other_ids_become_one_in_the_order_of_ids() {
    let mut device = Device::first_sync();
    device.query("l2", "n", "a");
    device.query("l1", "n", "a");
    device.query("l3", "n", "other");
    device.snippet("s1", "s", "p", "body");
    device.sql("UPDATE st_saved_queries SET is_favorite = 1", &[]);

    let plan = device.pull(&[
        record("a1", 1, &query_body("n", "a")),
        record("t1", 1, &snippet_body("s", "p", "body")),
    ]);

    assert_eq!(
        device.queries().keys().collect::<Vec<_>>(),
        ["a1", "l2", "l3"]
    );
    assert_eq!(device.prefixes().keys().collect::<Vec<_>>(), ["t1"]);
    assert!(!device.dirty(QUERY, "a1"));
    assert!(plan.notices.is_empty());
    let favorite = test_support::query_i64(
        &device.runtime,
        "SELECT is_favorite FROM st_saved_queries WHERE id = 'a1'",
        &[],
    )
    .expect("favorite");
    assert_eq!(favorite, 0, "the values of the account");
}

#[test]
fn equal_items_stay_apart_after_the_first_sync_or_when_they_differ() {
    let mut device = Device::on();
    device.query("l1", "n", "a");
    device.pull(&[record("a1", 1, &query_body("n", "a"))]);
    assert_eq!(device.queries().len(), 2);

    let mut device = Device::first_sync();
    device.query("l1", "n", "a");
    device.snippet("s1", "s", "p", "body");
    device.pull(&[
        record("a1", 1, &query_body("other", "a")),
        record("t1", 1, &snippet_body("s", "q", "body")),
    ]);
    assert_eq!(device.queries().len(), 2);
    assert_eq!(device.prefixes().len(), 2);
}

#[test]
fn a_local_item_whose_id_is_in_the_feed_is_not_taken_by_another_record() {
    let mut device = Device::first_sync();
    device.query("x", "n", "a");

    device.pull(&[
        record("a", 1, &query_body("n", "a")),
        record("x", 1, &query_body("n", "a")),
    ]);

    assert_eq!(device.queries().keys().collect::<Vec<_>>(), ["a", "x"]);
}

#[test]
fn an_incoming_snippet_takes_the_first_free_suffix_and_goes_up() {
    let mut device = Device::on();
    device.built_in("bi", "sel-3");
    device.synced("own", 1, snippet_content("o", "sel", "1"));
    device.synced("two", 1, snippet_content("t", "sel-2", "2"));

    let plan = device.pull(&[record("in", 1, &snippet_body("i", "sel", "3"))]);

    assert_eq!(device.prefixes()["in"], "sel-4");
    assert_eq!(device.prefixes()["own"], "sel");
    assert_eq!(device.prefixes()["bi"], "sel-3");
    assert!(device.dirty(SNIPPET, "in"));
    assert_eq!(
        plan.notices,
        [Notice::PrefixRenamed {
            id: "in".into(),
            from: "sel".into(),
            to: "sel-4".into(),
        }]
    );
    let pending = device.snapshot().pending;
    let digest = snippet_body("i", "sel", "3").digest().expect("digest");
    assert_eq!(pending[0].digest, Some(digest), "of what the feed holds");
}

#[test]
fn two_incoming_snippets_with_one_prefix_are_told_apart() {
    let mut device = Device::on();

    device.pull(&[
        record("b", 1, &snippet_body("b", "p", "2")),
        record("a", 1, &snippet_body("a", "p", "1")),
    ]);

    assert_eq!(device.prefixes()["a"], "p");
    assert_eq!(device.prefixes()["b"], "p-2");
}

#[test]
fn the_snippet_that_has_the_prefix_here_keeps_it_among_incoming_ones() {
    let mut device = Device::on();
    device.synced("z", 1, snippet_content("z", "p", "1"));

    device.pull(&[
        record("a", 1, &snippet_body("a", "p", "2")),
        record("z", 2, &snippet_body("z", "p", "3")),
    ]);

    assert_eq!(device.prefixes()["z"], "p");
    assert_eq!(device.prefixes()["a"], "p-2");
}

#[test]
fn prefixes_are_judged_on_the_state_after_the_whole_batch() {
    let mut device = Device::on();
    device.synced("gone", 1, snippet_content("g", "p", "1"));
    device.synced("moved", 1, snippet_content("m", "q", "2"));

    let plan = device.pull(&[
        record("a", 1, &snippet_body("a", "p", "3")),
        record("b", 1, &snippet_body("b", "q", "4")),
        tombstone(SNIPPET, "gone", 2),
        record("moved", 2, &snippet_body("m", "r", "2")),
    ]);

    assert_eq!(device.prefixes()["a"], "p");
    assert_eq!(device.prefixes()["b"], "q");
    assert!(plan.notices.is_empty());
}

#[test]
fn a_built_in_snippet_gives_its_prefix_to_an_incoming_one() {
    let mut device = Device::on();
    device.built_in("bi", "sel");
    device.synced("own", 1, snippet_content("o", "sel-2", "1"));

    let plan = device.pull(&[record("in", 1, &snippet_body("i", "sel", "3"))]);

    assert_eq!(device.prefixes()["in"], "sel");
    assert_eq!(device.prefixes()["bi"], "sel-3");
    assert!(!device.dirty(SNIPPET, "in"));
    assert_eq!(
        plan.notices,
        [Notice::BuiltInRenamed {
            id: "bi".into(),
            from: "sel".into(),
            to: "sel-3".into(),
        }]
    );
}

#[test]
fn a_built_in_snippet_takes_no_prefix_that_the_batch_frees() {
    let mut device = Device::on();
    device.built_in("bi", "p");
    device.synced("freed", 1, snippet_content("f", "p-2", "1"));

    device.pull(&[
        record("in", 1, &snippet_body("i", "p", "3")),
        tombstone(SNIPPET, "freed", 2),
    ]);

    assert_eq!(device.prefixes()["bi"], "p-3");
}

#[test]
fn a_conflict_copy_of_a_snippet_takes_a_free_prefix() {
    let mut device = Device::on();
    device.synced("x", 1, snippet_content("s", "p", "a"));
    device.sql("UPDATE snp_snippets SET body = 'b' WHERE id = 'x'", &[]);

    device.pull(&[record("x", 2, &snippet_body("s", "p", "c"))]);

    assert_eq!(device.prefixes()["x"], "p");
    assert_eq!(device.prefixes()["laptop-1"], "p-2");
}

#[test]
fn a_conflict_copy_keeps_its_prefix_when_the_feed_moved_to_another() {
    let mut device = Device::on();
    device.synced("x", 1, snippet_content("s", "p", "a"));
    device.sql("UPDATE snp_snippets SET body = 'b' WHERE id = 'x'", &[]);

    device.pull(&[record("x", 2, &snippet_body("s", "q", "a"))]);

    assert_eq!(device.prefixes()["x"], "q");
    assert_eq!(device.prefixes()["laptop-1"], "p");
}

#[test]
fn a_first_sync_is_counted_and_a_preview_needs_no_tracking() {
    let mut device = Device::off("laptop");
    device.query("same", "n", "a");
    device.query("other-id", "m", "b");
    device.query("clash", "c", "here");
    device.query("mine", "only", "d");

    let records = [
        record("same", 1, &query_body("n", "a")),
        record("acct", 1, &query_body("m", "b")),
        record("clash", 1, &query_body("c", "there")),
        record("new", 1, &query_body("new", "e")),
        // Deleted elsewhere and never synced here: it goes up all the same.
        tombstone(QUERY, "mine", 1),
    ];
    let snapshot = device.tracking.snapshot(&[QUERY]).expect("preview");
    let enabled = [dbflux_storage::EnabledCollection {
        collection: QUERY,
        generation: 0,
        first_sync_done: false,
    }];
    let preview = plan(
        &Incoming {
            space_id: SPACE,
            records: &records,
            unread: &[],
            position: 4,
            choice_understood: true,
            not_understood: &[],
        },
        &Local {
            snapshot: &snapshot,
            enabled: &enabled,
            preferences: &[],
            directions: &[],
            device_name: "laptop",
        },
        || "copy".into(),
    )
    .expect("plan");
    let counts = FirstSyncCounts {
        added_here: 1,
        added_to_account: 1,
        equal: 2,
        conflicts: 1,
    };
    assert_eq!(preview.first_sync, [(QUERY, counts)]);

    // The same once the kind is on, and applied.
    device.tracking.enable(SPACE, QUERY, 0).expect("enable");
    let plan = device.pull(&records);
    assert_eq!(plan.first_sync, [(QUERY, counts)]);
    assert_eq!(device.queries().len(), 6);
}

#[test]
fn debug_of_a_plan_says_no_content() {
    let mut device = Device::on();
    device.built_in("bi", "SECRET");
    device.synced("x", 1, snippet_content("SECRET", "p", "SECRET"));
    device.sql(
        "UPDATE snp_snippets SET body = 'SECRET2' WHERE id = 'x'",
        &[],
    );

    let plan = device.plan_of(
        &[
            record("x", 2, &snippet_body("SECRET", "p", "SECRET3")),
            record("y", 1, &snippet_body("SECRET", "SECRET", "SECRET")),
        ],
        &[],
        2,
    );

    let printed = format!("{plan:?} {:?}", snippet_body("SECRET", "SECRET", "SECRET"));
    assert!(!plan.notices.is_empty());
    assert!(!printed.contains("SECRET"), "{printed}");
}

#[test]
fn an_item_that_was_synced_is_never_taken_over_nor_counted_as_new() {
    let mut device = Device::first_sync();
    device.synced("old", 1, query_content("n", "a"));

    let plan = device.pull(&[record("a1", 1, &query_body("n", "a"))]);

    assert_eq!(device.queries().keys().collect::<Vec<_>>(), ["a1", "old"]);
    let added_here = FirstSyncCounts {
        added_here: 1,
        ..FirstSyncCounts::default()
    };
    assert_eq!(plan.first_sync[0], (QUERY, added_here));
}

/// `in` arrives with the prefix of `own`, so it is renamed here and not up yet.
fn renamed_by_sync(prefix: &str) -> Device {
    let mut device = Device::on();
    device.synced("own", 1, snippet_content("own", prefix, "mine"));
    device.pull(&[record("in", 1, &snippet_body("in", prefix, "v1"))]);
    assert_eq!(device.prefixes()["in"], format!("{prefix}-2"));
    device
}

#[test]
fn a_newer_version_is_written_over_a_rename_made_by_sync() {
    let mut device = renamed_by_sync("p");

    let plan = device.pull(&[record("in", 2, &snippet_body("in", "p", "v2"))]);

    assert_eq!(device.prefixes().len(), 2, "nobody edited `in` here");
    assert_eq!(device.prefixes()["in"], "p-2");
    assert!(device.dirty(SNIPPET, "in"));
    assert!(matches!(plan.notices[..], [Notice::PrefixRenamed { .. }]));
}

#[test]
fn a_deletion_deletes_a_snippet_that_only_sync_renamed() {
    let mut device = renamed_by_sync("p");

    let plan = device.pull(&[tombstone(SNIPPET, "in", 2)]);

    assert!(!device.prefixes().contains_key("in"));
    assert!(plan.notices.is_empty());
    assert!(!device.dirty(SNIPPET, "in"));
}

#[test]
fn a_suffix_on_a_suffix_is_a_rename_by_sync_too() {
    let mut device = renamed_by_sync("p-2");

    device.pull(&[record("in", 2, &snippet_body("in", "q", "v2"))]);

    assert_eq!(device.prefixes().len(), 2);
    assert_eq!(device.prefixes()["in"], "q");
    assert!(!device.dirty(SNIPPET, "in"));
}

#[test]
fn a_snippet_the_person_edited_or_renamed_is_not_a_rename_by_sync() {
    // The body as well as the prefix.
    let mut device = renamed_by_sync("p");
    device.sql(
        "UPDATE snp_snippets SET body = 'edited' WHERE id = 'in'",
        &[],
    );
    device.pull(&[record("in", 2, &snippet_body("in", "p", "v2"))]);
    assert_eq!(device.prefixes().len(), 3);

    // A prefix that had its suffix from the start, taken off by the person.
    let mut device = Device::on();
    device.synced("x", 1, snippet_content("s", "a-2", "b"));
    device.sql("UPDATE snp_snippets SET prefix = 'a' WHERE id = 'x'", &[]);
    device.pull(&[tombstone(SNIPPET, "x", 2)]);
    assert_eq!(device.prefixes()["x"], "a");

    // Suffixes that sync never gives.
    for typed in ["p-1", "p-02", "p-x", "p-"] {
        let mut device = Device::on();
        device.synced("x", 1, snippet_content("s", "p", "b"));
        device.sql("UPDATE snp_snippets SET prefix = ?1", &[typed]);
        device.pull(&[tombstone(SNIPPET, "x", 2)]);
        assert_eq!(device.prefixes()["x"], typed);
    }
}

#[test]
fn a_query_with_the_id_of_a_snippet_does_not_free_its_prefix() {
    let mut device = Device::on();
    device.synced("same", 1, snippet_content("s", "p", "a"));

    device.pull(&[
        record("same", 1, &query_body("n", "q")),
        record("in", 1, &snippet_body("in", "p", "x")),
    ]);

    assert_eq!(device.prefixes()["in"], "p-2");
}

#[test]
fn a_prefix_is_unique_in_its_language_only() {
    let mut device = Device::on();
    device.sql(
        "INSERT INTO snp_snippets (id, name, prefix, language, body, created_at, updated_at)
         VALUES ('own', 'o', 'p', 'lua', 'b', 0, 0)",
        &[],
    );

    let plan = device.pull(&[record("in", 1, &snippet_body("in", "p", "x"))]);

    assert_eq!(device.prefixes()["in"], "p");
    assert!(plan.notices.is_empty());
}

#[test]
fn a_suffix_leaves_alone_the_prefix_a_conflict_copy_keeps() {
    let mut device = Device::on();
    device.synced("own", 1, snippet_content("o", "p", "mine"));
    device.synced("x", 1, snippet_content("s", "p-2", "a"));
    device.sql("UPDATE snp_snippets SET body = 'b' WHERE id = 'x'", &[]);

    device.pull(&[
        record("in", 1, &snippet_body("in", "p", "y")),
        record("x", 2, &snippet_body("s", "q", "c")),
    ]);

    assert_eq!(device.prefixes()["laptop-1"], "p-2");
    assert_eq!(device.prefixes()["in"], "p-3");
}

#[test]
fn an_equal_item_that_takes_an_id_keeps_its_prefix() {
    let mut device = Device::first_sync();
    device.snippet("local", "s", "p", "body");

    device.pull(&[
        record("a", 1, &snippet_body("other", "p", "x")),
        record("z", 1, &snippet_body("s", "p", "body")),
    ]);

    assert_eq!(device.prefixes()["z"], "p");
    assert_eq!(device.prefixes()["a"], "p-2");
}
