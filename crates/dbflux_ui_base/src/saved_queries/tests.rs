use std::cell::RefCell;
use std::rc::Rc;

use dbflux_core::{Projection, SourceTable, VisualQuerySpec};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use dbflux_storage::{SavedQuerySummary, error::StorageError};
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{import_query, save_query};
use crate::app_state_entity::AppStateEntity;
use crate::saved_query_manager::TableProbe;

type Outcome = Result<SavedQuerySummary, String>;

fn spec(table: &str) -> VisualQuerySpec {
    VisualQuerySpec {
        source: SourceTable {
            schema: None,
            table: table.to_string(),
            alias: table.to_string(),
        },
        projection: Projection::All,
        joins: vec![],
        filter: None,
        group_by: vec![],
        aggregates: vec![],
        having: None,
        sort: vec![],
        limit: Some(100),
        offset: 0,
    }
}

fn app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
    cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    })
}

fn sync_save(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    profile: &str,
    name: &str,
    table: &str,
) -> SavedQuerySummary {
    app_state.update(cx, |state, _| {
        state
            .saved_queries
            .save(profile, name, &spec(table))
            .expect("save through the synchronous path")
    })
}

fn stored(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    profile: &str,
) -> Vec<String> {
    let repo = app_state.read_with(cx, |state, _| state.saved_queries.repo());

    repo.list_for_profile(profile)
        .expect("repository list")
        .into_iter()
        .map(|row| row.name)
        .collect()
}

fn set_updated_at(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    name: &str,
    at: i64,
) {
    app_state.read_with(cx, |state, _| {
        test_support::execute(
            state.storage_runtime(),
            "UPDATE qry_saved_queries SET updated_at = ?1 WHERE name = ?2",
            &[at.into(), name.into()],
        )
        .expect("force updated_at");
    });
}

fn start_save(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    profile: &str,
    name: &str,
    table: &str,
) -> Rc<RefCell<Vec<Outcome>>> {
    let outcomes: Rc<RefCell<Vec<Outcome>>> = Rc::default();
    let sink = outcomes.clone();

    cx.update(|cx| {
        save_query(
            app_state,
            profile.to_string(),
            name.to_string(),
            spec(table),
            cx,
            move |result, _| sink.borrow_mut().push(result.map_err(|e| e.to_string())),
        )
    });

    outcomes
}

fn cached(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    profile: &str,
) -> Vec<SavedQuerySummary> {
    app_state.update(cx, |state, _| state.saved_queries.list(profile))
}

fn fresh_rows(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    profile: &str,
) -> Vec<SavedQuerySummary> {
    let repo = app_state.read_with(cx, |state, _| state.saved_queries.repo());

    repo.list_for_profile(profile).expect("repository list")
}

// ---- save ------------------------------------------------------------------

#[gpui::test]
fn a_save_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let repo = app_state.read_with(cx, |state, _| state.saved_queries.repo());
    repo.upsert_by_name("p1", "Older", &spec("t0"))
        .expect("seed");
    set_updated_at(cx, &app_state, "Older", 1_000);
    assert_eq!(cached(cx, &app_state, "p1").len(), 1, "profile cached");

    let outcomes = start_save(cx, &app_state, "p1", "Newer", "t1");

    assert_eq!(
        stored(cx, &app_state, "p1"),
        ["Older"],
        "nothing written yet"
    );
    assert!(
        outcomes.borrow().is_empty(),
        "no result before the executor"
    );

    cx.run_until_parked();

    let outcomes = outcomes.borrow();
    assert_eq!(outcomes.len(), 1);
    let summary = outcomes[0].as_ref().expect("saved");
    assert_eq!(summary.name, "Newer");
    assert_eq!(stored(cx, &app_state, "p1"), ["Newer", "Older"]);
    assert_eq!(
        cached(cx, &app_state, "p1"),
        fresh_rows(cx, &app_state, "p1"),
        "cache equals a fresh repository read, order included"
    );
}

#[gpui::test]
fn a_failed_save_reports_the_synchronous_error_and_leaves_the_cache(cx: &mut TestAppContext) {
    let broken = |cx: &mut TestAppContext| {
        let state = app_state(cx);
        sync_save(cx, &state, "p1", "Kept", "t0");
        state.read_with(cx, |s, _| {
            test_support::execute_batch(
                s.storage_runtime(),
                "ALTER TABLE qry_saved_queries RENAME TO qry_saved_queries_gone",
            )
            .expect("break the table");
        });
        state
    };

    let sync_state = broken(cx);
    let expected = sync_state
        .update(cx, |state, _| {
            state.saved_queries.save("p1", "Other", &spec("t1"))
        })
        .expect_err("the synchronous save fails on the broken table")
        .to_string();

    let async_state = app_state(cx);
    sync_save(cx, &async_state, "p1", "Kept", "t0");
    let before = cached(cx, &async_state, "p1");
    async_state.read_with(cx, |s, _| {
        test_support::execute_batch(
            s.storage_runtime(),
            "ALTER TABLE qry_saved_queries RENAME TO qry_saved_queries_gone",
        )
        .expect("break the table");
    });

    let outcomes = start_save(cx, &async_state, "p1", "Other", "t1");
    cx.run_until_parked();

    assert_eq!(outcomes.borrow().as_slice(), [Err(expected)]);
    assert_eq!(cached(cx, &async_state, "p1"), before, "cache as it was");
}

#[gpui::test]
fn two_saves_for_one_name_store_the_one_asked_last(cx: &mut TestAppContext) {
    let app_state = app_state(cx);

    let first = start_save(cx, &app_state, "p1", "Untitled", "first_table");
    let second = start_save(cx, &app_state, "p1", "Untitled", "second_table");
    cx.run_until_parked();

    let first = first.borrow()[0].clone().expect("first saved");
    let second = second.borrow()[0].clone().expect("second saved");
    assert_eq!(first.id, second.id, "one row, not a duplicate");
    assert_eq!(stored(cx, &app_state, "p1"), ["Untitled"]);
    assert_eq!(
        fresh_rows(cx, &app_state, "p1")[0].table_name,
        "second_table"
    );
}

// ---- cache rules -----------------------------------------------------------

fn summary(id: &str, profile: &str, name: &str, at: i64) -> SavedQuerySummary {
    SavedQuerySummary {
        id: id.to_string(),
        profile_id: profile.to_string(),
        name: name.to_string(),
        table_name: "t".to_string(),
        updated_at: at,
    }
}

#[gpui::test]
fn a_write_applied_to_an_uncached_profile_leaves_it_uncached(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let repo = app_state.read_with(cx, |state, _| state.saved_queries.repo());
    repo.upsert_by_name("p1", "Already there", &spec("t0"))
        .expect("seed");

    let written = repo
        .upsert_by_name("p1", "Written", &spec("t1"))
        .expect("write");
    app_state.update(cx, |state, _| state.saved_queries.apply_saved(&written));

    let names: Vec<_> = cached(cx, &app_state, "p1")
        .into_iter()
        .map(|r| r.name)
        .collect();
    assert_eq!(
        names.len(),
        2,
        "the first list reads the whole profile: {names:?}"
    );
}

#[gpui::test]
fn two_writes_applied_out_of_order_keep_both(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    cached(cx, &app_state, "p1");
    let repo = app_state.read_with(cx, |state, _| state.saved_queries.repo());

    let first = repo
        .upsert_by_name("p1", "First", &spec("t1"))
        .expect("first");
    let second = repo
        .upsert_by_name("p1", "Second", &spec("t2"))
        .expect("second");
    set_updated_at(cx, &app_state, "First", 1_000);
    set_updated_at(cx, &app_state, "Second", 2_000);
    let (first, second) = (
        SavedQuerySummary {
            updated_at: 1_000,
            ..first
        },
        SavedQuerySummary {
            updated_at: 2_000,
            ..second
        },
    );

    app_state.update(cx, |state, _| {
        state.saved_queries.apply_saved(&second);
        state.saved_queries.apply_saved(&first);
    });

    assert_eq!(
        cached(cx, &app_state, "p1"),
        fresh_rows(cx, &app_state, "p1")
    );
    assert_eq!(cached(cx, &app_state, "p1").len(), 2);
}

#[gpui::test]
fn a_stale_summary_does_not_replace_a_newer_one_for_the_same_row(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    sync_save(cx, &app_state, "p1", "Same", "t1");
    let newer = cached(cx, &app_state, "p1")[0].clone();
    let older = SavedQuerySummary {
        updated_at: newer.updated_at - 10,
        table_name: "stale".into(),
        ..newer.clone()
    };

    app_state.update(cx, |state, _| state.saved_queries.apply_saved(&older));

    assert_eq!(cached(cx, &app_state, "p1"), vec![newer]);
}

#[gpui::test]
fn a_write_replacing_a_row_with_the_same_name_drops_the_replaced_row(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    sync_save(cx, &app_state, "p1", "Name", "t1");
    cached(cx, &app_state, "p1");

    app_state.update(cx, |state, _| {
        state
            .saved_queries
            .apply_saved(&summary("new-id", "p1", "Name", i64::MAX));
    });

    let rows = cached(cx, &app_state, "p1");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "new-id");
}

// ---- import ----------------------------------------------------------------

struct FixedProbe(bool);

impl TableProbe for FixedProbe {
    fn check_table_exists(&self, _: Option<&str>, _: &str) -> Result<(), StorageError> {
        if self.0 {
            Ok(())
        } else {
            Err(StorageError::Data("table not found".into()))
        }
    }
}

fn start_import(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    source_id: &str,
    target: &str,
    probe_passes: bool,
) -> Rc<RefCell<Vec<Outcome>>> {
    let outcomes: Rc<RefCell<Vec<Outcome>>> = Rc::default();
    let sink = outcomes.clone();

    cx.update(|cx| {
        import_query(
            app_state,
            source_id.to_string(),
            target.to_string(),
            move |spec| {
                FixedProbe(probe_passes)
                    .check_table_exists(spec.source.schema.as_deref(), &spec.source.table)
            },
            cx,
            move |result, _| sink.borrow_mut().push(result.map_err(|e| e.to_string())),
        )
    });

    outcomes
}

/// Builds the same state twice: one source query in `source`, and optionally
/// a row already named like it in `target`.
fn import_state(cx: &mut TestAppContext, with_collision: bool) -> (Entity<AppStateEntity>, String) {
    let state = app_state(cx);
    let source = sync_save(cx, &state, "source", "Report", "orders");

    if with_collision {
        sync_save(cx, &state, "target", "Report", "other_table");
    }

    (state, source.id)
}

fn import_sync(
    cx: &mut TestAppContext,
    state: &Entity<AppStateEntity>,
    source_id: &str,
    probe_passes: bool,
) -> Result<SavedQuerySummary, String> {
    state.update(cx, |s, _| {
        s.saved_queries
            .import_to(source_id, "target", &FixedProbe(probe_passes))
            .map_err(|e| e.to_string())
    })
}

fn same_result(
    sync: &Result<SavedQuerySummary, String>,
    asynchronous: &Result<SavedQuerySummary, String>,
) {
    match (sync, asynchronous) {
        (Ok(a), Ok(b)) => {
            assert_eq!(
                (&a.name, &a.profile_id, &a.table_name),
                (&b.name, &b.profile_id, &b.table_name)
            );
        }
        (Err(a), Err(b)) => assert_eq!(a, b),
        other => panic!("results differ: {other:?}"),
    }
}

fn rows_of(
    cx: &mut TestAppContext,
    state: &Entity<AppStateEntity>,
    profile: &str,
) -> Vec<(String, String)> {
    fresh_rows(cx, state, profile)
        .into_iter()
        .map(|r| (r.name, r.table_name))
        .collect()
}

#[gpui::test]
fn importing_a_missing_source_ends_as_the_synchronous_import_does(cx: &mut TestAppContext) {
    let (sync_state, _) = import_state(cx, false);
    let expected = import_sync(cx, &sync_state, "no-such-id", true);
    let (state, _) = import_state(cx, false);

    let outcome = start_import(cx, &state, "no-such-id", "target", true);
    cx.run_until_parked();

    same_result(&expected, &outcome.borrow()[0]);
    assert_eq!(
        rows_of(cx, &state, "target"),
        rows_of(cx, &sync_state, "target")
    );
    assert!(rows_of(cx, &state, "target").is_empty());
}

#[gpui::test]
fn importing_when_the_probe_says_the_table_is_missing_writes_nothing(cx: &mut TestAppContext) {
    let (sync_state, sync_id) = import_state(cx, true);
    let expected = import_sync(cx, &sync_state, &sync_id, false);
    let (state, id) = import_state(cx, true);

    let outcome = start_import(cx, &state, &id, "target", false);
    cx.run_until_parked();

    same_result(&expected, &outcome.borrow()[0]);
    assert!(expected.is_err());
    assert_eq!(
        rows_of(cx, &state, "target"),
        rows_of(cx, &sync_state, "target")
    );
}

#[gpui::test]
fn importing_over_a_name_collision_ends_as_the_synchronous_import_does(cx: &mut TestAppContext) {
    let (sync_state, sync_id) = import_state(cx, true);
    cached(cx, &sync_state, "target");
    let expected = import_sync(cx, &sync_state, &sync_id, true);
    let (state, id) = import_state(cx, true);
    cached(cx, &state, "target");

    let outcome = start_import(cx, &state, &id, "target", true);
    cx.run_until_parked();

    same_result(&expected, &outcome.borrow()[0]);
    assert_eq!(
        rows_of(cx, &state, "target"),
        rows_of(cx, &sync_state, "target")
    );
    assert_eq!(
        rows_of(cx, &state, "target"),
        [("Report".to_string(), "orders".to_string())]
    );
    assert_eq!(
        cached(cx, &state, "target"),
        fresh_rows(cx, &state, "target"),
        "collision replaced in the cache"
    );
}

#[gpui::test]
fn a_successful_import_ends_as_the_synchronous_import_does(cx: &mut TestAppContext) {
    let (sync_state, sync_id) = import_state(cx, false);
    let expected = import_sync(cx, &sync_state, &sync_id, true);
    let (state, id) = import_state(cx, false);
    cached(cx, &state, "target");

    let outcome = start_import(cx, &state, &id, "target", true);
    assert!(
        rows_of(cx, &state, "target").is_empty(),
        "nothing written before the executor runs"
    );
    cx.run_until_parked();

    same_result(&expected, &outcome.borrow()[0]);
    assert_eq!(
        rows_of(cx, &state, "target"),
        rows_of(cx, &sync_state, "target")
    );
    assert_eq!(
        cached(cx, &state, "target"),
        fresh_rows(cx, &state, "target")
    );
}

// ---- write order -----------------------------------------------------------

#[gpui::test]
fn a_write_waits_for_every_write_requested_before_it(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let (first, mut second) = app_state.update(cx, |state, _| {
        (
            state.saved_queries.next_write_turn(),
            state.saved_queries.next_write_turn(),
        )
    });
    let went: Rc<RefCell<bool>> = Rc::default();
    let flag = went.clone();

    cx.update(|cx| {
        cx.spawn(async move |_| {
            second.wait().await;
            *flag.borrow_mut() = true;
        })
        .detach();
    });
    cx.run_until_parked();
    assert!(
        !*went.borrow(),
        "the second write holds back while the first runs"
    );

    drop(first);
    cx.run_until_parked();
    assert!(
        *went.borrow(),
        "the second write goes once the first is over"
    );
}
