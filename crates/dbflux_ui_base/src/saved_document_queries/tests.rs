#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::cell::RefCell;
use std::rc::Rc;

use dbflux_core::DocumentQuerySpec;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use dbflux_storage::{DocumentQueryScope, SavedDocumentQuerySummary};
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{SaveOutcome, SavedDocumentQueriesWarmed, delete_query, load_query, save_query, warm};
use crate::app_state_entity::AppStateEntity;

type Saved = Rc<RefCell<Vec<Result<SaveOutcome, String>>>>;

fn app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
    cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    })
}

fn orders() -> DocumentQueryScope {
    DocumentQueryScope::new("profile-1", "shop", "orders")
}

fn customers() -> DocumentQueryScope {
    DocumentQueryScope::new("profile-1", "shop", "customers")
}

fn spec(limit: u64) -> DocumentQuerySpec {
    DocumentQuerySpec {
        limit: Some(limit),
        ..DocumentQuerySpec::default()
    }
}

fn seed(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    scope: &DocumentQueryScope,
    name: &str,
) -> SavedDocumentQuerySummary {
    let repo = app_state.read_with(cx, |state, _| state.saved_document_queries.repo());

    repo.upsert_by_name(scope, name, &spec(1)).expect("seed")
}

fn cached(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    scope: &DocumentQueryScope,
) -> Vec<SavedDocumentQuerySummary> {
    app_state.read_with(cx, |state, _| state.saved_document_queries.cached(scope))
}

fn fresh(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    scope: &DocumentQueryScope,
) -> Vec<SavedDocumentQuerySummary> {
    let repo = app_state.read_with(cx, |state, _| state.saved_document_queries.repo());

    repo.list_for_scope(scope).expect("repository list")
}

fn names(rows: &[SavedDocumentQuerySummary]) -> Vec<&str> {
    rows.iter().map(|row| row.name.as_str()).collect()
}

fn break_table(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) {
    app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE qry_saved_document_queries RENAME TO qry_saved_document_queries_gone",
        )
        .expect("break the table");
    });
}

fn start_save(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    scope: &DocumentQueryScope,
    name: &str,
) -> Saved {
    let outcomes: Saved = Rc::default();
    let sink = outcomes.clone();

    cx.update(|cx| {
        save_query(
            app_state,
            scope.clone(),
            name,
            spec(10),
            cx,
            move |result, _| sink.borrow_mut().push(result.map_err(|e| e.to_string())),
        )
    })
    .expect("a valid name is requested");

    outcomes
}

fn start_delete(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    scope: &DocumentQueryScope,
    id: &str,
) -> Rc<RefCell<Vec<Result<bool, String>>>> {
    let outcomes: Rc<RefCell<Vec<Result<bool, String>>>> = Rc::default();
    let sink = outcomes.clone();

    cx.update(|cx| {
        delete_query(
            app_state,
            scope.clone(),
            id.to_string(),
            cx,
            move |result, _| sink.borrow_mut().push(result.map_err(|e| e.to_string())),
        )
    });

    outcomes
}

fn count_warmed_events(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
) -> Rc<RefCell<usize>> {
    let count = Rc::new(RefCell::new(0));
    let sink = count.clone();

    cx.update(|cx| {
        cx.subscribe(app_state, move |_, _: &SavedDocumentQueriesWarmed, _| {
            *sink.borrow_mut() += 1;
        })
        .detach();
    });

    count
}

// ---- warm-up ---------------------------------------------------------------

#[gpui::test]
fn the_warm_up_fills_every_scope_and_reads_empty_until_it_runs(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    seed(cx, &app_state, &orders(), "adults");
    seed(cx, &app_state, &orders(), "minors");
    seed(cx, &app_state, &customers(), "vip");
    let warmed = count_warmed_events(cx, &app_state);

    cx.update(|cx| warm(&app_state, cx));

    assert!(
        cached(cx, &app_state, &orders()).is_empty(),
        "empty, not an error, before the executor runs"
    );
    assert_eq!(*warmed.borrow(), 0);

    cx.run_until_parked();

    let expected_orders = fresh(cx, &app_state, &orders());
    assert_eq!(expected_orders.len(), 2);
    break_table(cx, &app_state);
    assert_eq!(
        cached(cx, &app_state, &orders()),
        expected_orders,
        "the cache answers without the repository"
    );
    assert_eq!(names(&cached(cx, &app_state, &customers())), ["vip"]);
    assert!(
        cached(cx, &app_state, &DocumentQueryScope::new("p", "d", "none")).is_empty(),
        "a scope absent after the warm-up has no saved queries"
    );
    assert_eq!(*warmed.borrow(), 1, "the warm-up announces itself once");
}

#[gpui::test]
fn the_warm_up_runs_once(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let warmed = count_warmed_events(cx, &app_state);

    cx.update(|cx| warm(&app_state, cx));
    cx.update(|cx| warm(&app_state, cx));
    cx.run_until_parked();

    assert_eq!(*warmed.borrow(), 1);
}

#[gpui::test]
fn a_failed_warm_up_is_reported_and_leaves_the_cache_empty(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    seed(cx, &app_state, &orders(), "adults");
    break_table(cx, &app_state);
    let warmed = count_warmed_events(cx, &app_state);
    cx.update(|cx| {
        let host = cx.new(|_| crate::toast::ToastHost::new());
        cx.set_global(crate::toast::ToastGlobal { host });
        cx.set_global(crate::app_state_entity::AppStateGlobal {
            entity: app_state.clone(),
        });
    });

    cx.update(|cx| warm(&app_state, cx));
    cx.run_until_parked();

    assert_eq!(
        app_state.read_with(cx, |state, _| state.unread_error_count),
        1
    );
    assert_eq!(*warmed.borrow(), 0);
    assert!(cached(cx, &app_state, &orders()).is_empty());
}

#[gpui::test]
fn a_warm_up_that_lands_after_a_newer_write_keeps_it(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let old = seed(cx, &app_state, &orders(), "old");

    cx.update(|cx| warm(&app_state, cx));
    let saved = start_save(cx, &app_state, &orders(), "new");
    let deleted = start_delete(cx, &app_state, &customers(), "nothing");
    cx.run_until_parked();

    assert!(saved.borrow()[0].is_ok());
    assert_eq!(deleted.borrow()[0], Ok(false));
    assert_eq!(names(&cached(cx, &app_state, &orders())).len(), 2);
    assert_eq!(
        cached(cx, &app_state, &orders()),
        fresh(cx, &app_state, &orders())
    );
    assert!(
        cached(cx, &app_state, &orders())
            .iter()
            .any(|row| row.id == old.id)
    );
}

#[gpui::test]
fn a_stale_snapshot_never_replaces_a_list_from_a_later_operation(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let old = seed(cx, &app_state, &orders(), "old");

    // The snapshot (sequence 1) still holds `old`; the later operation
    // (sequence 2) saw it deleted and the scope empty.
    app_state.update(cx, |state, _| {
        let manager = &mut state.saved_document_queries;
        assert!(manager.apply_scope(2, &orders(), vec![]));
        manager.apply_warm_up(1, vec![old.clone()]);
        assert_eq!(manager.cached(&orders()), vec![], "the delete is kept");

        assert!(
            !manager.apply_scope(2, &orders(), vec![old.clone()]),
            "a list is adopted only from a strictly later operation"
        );
        manager.apply_warm_up(3, vec![old.clone()]);
        assert_eq!(manager.cached(&orders()), vec![old.clone()]);

        manager.apply_warm_up(4, vec![]);
        assert_eq!(
            manager.cached(&orders()),
            vec![],
            "a later snapshot that no longer holds a scope empties it"
        );
    });
}

// ---- save ------------------------------------------------------------------

#[gpui::test]
fn a_save_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let app_state = app_state(cx);

    let outcomes = start_save(cx, &app_state, &orders(), "  adults ");

    assert!(
        fresh(cx, &app_state, &orders()).is_empty(),
        "nothing stored yet"
    );
    assert!(
        outcomes.borrow().is_empty(),
        "no result before the executor"
    );

    cx.run_until_parked();

    let outcomes = outcomes.borrow();
    assert_eq!(outcomes.len(), 1);
    let saved = outcomes[0].as_ref().expect("saved");
    assert_eq!(saved.summary.name, "adults", "the name is trimmed");
    assert!(!saved.existed);
    assert_eq!(names(&fresh(cx, &app_state, &orders())), ["adults"]);
    assert_eq!(
        cached(cx, &app_state, &orders()),
        fresh(cx, &app_state, &orders()),
        "cache equals a fresh repository read, order included"
    );
    assert!(cached(cx, &app_state, &customers()).is_empty());
}

#[gpui::test]
fn saving_an_existing_name_says_it_existed(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let first = seed(cx, &app_state, &orders(), "adults");

    let outcomes = start_save(cx, &app_state, &orders(), "adults");
    cx.run_until_parked();

    let outcomes = outcomes.borrow();
    let saved = outcomes[0].as_ref().expect("saved");
    assert!(saved.existed);
    assert_eq!(saved.summary.id, first.id, "the row keeps its id");
    assert_eq!(fresh(cx, &app_state, &orders()).len(), 1);
}

#[gpui::test]
fn whether_a_name_existed_is_decided_at_write_time(cx: &mut TestAppContext) {
    let app_state = app_state(cx);

    let first = start_save(cx, &app_state, &orders(), "adults");
    let second = start_save(cx, &app_state, &orders(), "adults");
    cx.run_until_parked();

    assert!(!first.borrow()[0].as_ref().expect("first").existed);
    assert!(second.borrow()[0].as_ref().expect("second").existed);
    assert_eq!(fresh(cx, &app_state, &orders()).len(), 1);
    assert_eq!(
        cached(cx, &app_state, &orders()),
        fresh(cx, &app_state, &orders())
    );
}

#[gpui::test]
fn a_blank_name_is_refused_before_anything_is_requested(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    break_table(cx, &app_state);
    let called = Rc::new(RefCell::new(false));
    let flag = called.clone();

    let refused = cx.update(|cx| {
        save_query(&app_state, orders(), "   ", spec(1), cx, move |_, _| {
            *flag.borrow_mut() = true
        })
    });
    cx.run_until_parked();

    assert_eq!(
        refused.expect_err("refused").to_string(),
        "storage data error: a saved document query needs a name"
    );
    assert!(
        !*called.borrow(),
        "no result, and the broken table was never read"
    );
    assert_eq!(
        app_state.read_with(cx, |state, _| state.unread_error_count),
        0
    );
}

#[gpui::test]
fn a_failed_save_reports_the_repository_error_and_leaves_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    seed(cx, &app_state, &orders(), "kept");
    cx.update(|cx| warm(&app_state, cx));
    cx.run_until_parked();
    let before = cached(cx, &app_state, &orders());
    break_table(cx, &app_state);

    let outcomes = start_save(cx, &app_state, &orders(), "other");
    cx.run_until_parked();

    assert!(outcomes.borrow()[0].is_err());
    assert_eq!(cached(cx, &app_state, &orders()), before);
}

// ---- delete ----------------------------------------------------------------

#[gpui::test]
fn a_delete_removes_the_row_and_updates_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let gone = seed(cx, &app_state, &orders(), "recent");
    seed(cx, &app_state, &orders(), "older");
    cx.update(|cx| warm(&app_state, cx));
    cx.run_until_parked();
    assert_eq!(cached(cx, &app_state, &orders()).len(), 2);

    let outcomes = start_delete(cx, &app_state, &orders(), &gone.id);
    assert_eq!(
        fresh(cx, &app_state, &orders()).len(),
        2,
        "nothing deleted yet"
    );
    cx.run_until_parked();

    assert_eq!(outcomes.borrow()[0], Ok(true));
    assert_eq!(names(&fresh(cx, &app_state, &orders())), ["older"]);
    assert_eq!(names(&cached(cx, &app_state, &orders())), ["older"]);
}

#[gpui::test]
fn deleting_an_id_that_no_longer_exists_reports_false_and_keeps_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    seed(cx, &app_state, &orders(), "kept");
    cx.update(|cx| warm(&app_state, cx));
    cx.run_until_parked();

    let outcomes = start_delete(cx, &app_state, &orders(), "missing");
    cx.run_until_parked();

    assert_eq!(outcomes.borrow()[0], Ok(false));
    assert_eq!(names(&cached(cx, &app_state, &orders())), ["kept"]);
}

// ---- load ------------------------------------------------------------------

#[gpui::test]
fn a_load_reads_the_row_on_the_executor(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let saved = seed(cx, &app_state, &orders(), "adults");

    let found = cx.update(|cx| load_query(&app_state, orders(), saved.id.clone(), cx));
    let missing = cx.update(|cx| load_query(&app_state, orders(), "missing".into(), cx));
    let elsewhere = cx.update(|cx| load_query(&app_state, customers(), saved.id.clone(), cx));
    cx.run_until_parked();

    let found = cx.update(|_| found);
    let loaded = cx.foreground_executor().block_test(found).expect("load");
    assert_eq!(loaded.expect("exists").spec, spec(1));
    let missing = cx.foreground_executor().block_test(missing);
    assert_eq!(missing.expect("no error"), None);
    let elsewhere = cx.foreground_executor().block_test(elsewhere);
    assert_eq!(elsewhere.expect("no error"), None, "a row of another scope");
}

#[gpui::test]
fn a_load_of_a_broken_repository_returns_its_error(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    break_table(cx, &app_state);

    let load = cx.update(|cx| load_query(&app_state, orders(), "any".into(), cx));
    cx.run_until_parked();

    assert!(cx.foreground_executor().block_test(load).is_err());
}

// ---- write order -----------------------------------------------------------

#[gpui::test]
fn an_operation_waits_for_every_operation_requested_before_it(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let (first, second) = app_state.update(cx, |state, _| {
        (
            state.saved_document_queries.next_operation(),
            state.saved_document_queries.next_operation(),
        )
    });
    assert!(first.sequence < second.sequence);
    let (first, mut second) = (first.turn, second.turn);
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
        "the second holds back while the first runs"
    );

    drop(first);
    cx.run_until_parked();
    assert!(*went.borrow(), "the second goes once the first is over");
}
