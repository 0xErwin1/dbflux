#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use dbflux_storage::{SnippetDraft, SnippetError, SnippetRecord};
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{create_snippet, delete_snippet, ensure_loaded, reload, update_snippet, warm};
use crate::SavedItemsReloaded;
use crate::app_state_entity::AppStateEntity;

type Done<T> = Rc<RefCell<Vec<Result<T, String>>>>;

fn app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
    cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    })
}

fn draft(prefix: &str) -> SnippetDraft {
    SnippetDraft {
        name: format!("Snippet {prefix}"),
        prefix: prefix.to_string(),
        language: "sql".to_string(),
        body: "SELECT $0".to_string(),
    }
}

fn cached(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) -> Vec<SnippetRecord> {
    app_state.read_with(cx, |state, _| state.snippets.all())
}

fn fresh(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) -> Vec<SnippetRecord> {
    let repo = app_state.read_with(cx, |state, _| state.snippets.repo());

    repo.list_all().expect("repository list")
}

fn prefixes(rows: &[SnippetRecord]) -> Vec<&str> {
    rows.iter().map(|row| row.prefix.as_str()).collect()
}

fn break_table(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) {
    app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE snp_snippets RENAME TO snp_snippets_gone",
        )
        .expect("break the table");
    });
}

fn repair_table(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) {
    app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE snp_snippets_gone RENAME TO snp_snippets",
        )
        .expect("repair the table");
    });
}

/// A write that commits and then cannot be re-read: the insert leaves an
/// unlistable row behind.
fn poison_after_insert(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) {
    app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "CREATE TRIGGER poison_after_insert AFTER INSERT ON snp_snippets
             WHEN NEW.id != 'unlistable'
             BEGIN
                 INSERT INTO snp_snippets
                     (id, name, prefix, language, body, builtin_key, created_at, updated_at)
                 VALUES ('unlistable', 'bad', 'bad', 'sql', 'x', NULL, 1, 'not a timestamp');
             END",
        )
        .expect("install the trigger");
    });
}

fn heal(cx: &mut TestAppContext, app_state: &Entity<AppStateEntity>) {
    app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "DROP TRIGGER IF EXISTS poison_after_insert;
             DELETE FROM snp_snippets WHERE id = 'unlistable'",
        )
        .expect("remove the unlistable row");
    });
}

fn counter() -> Rc<Cell<usize>> {
    Rc::new(Cell::new(0))
}

/// A failure callback that counts the attempts that reported.
fn reporter(count: &Rc<Cell<usize>>) -> impl FnOnce(&SnippetError, &mut gpui::App) + use<> {
    let count = count.clone();

    move |_, _| count.set(count.get() + 1)
}

fn count_warmed_events(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
) -> Rc<Cell<usize>> {
    let count = Rc::new(Cell::new(0));
    let sink = count.clone();

    cx.update(|cx| {
        cx.subscribe(app_state, move |_, _: &SavedItemsReloaded, _| {
            sink.set(sink.get() + 1);
        })
        .detach();
    });

    count
}

fn start_create(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    prefix: &str,
) -> Done<SnippetRecord> {
    let done: Done<SnippetRecord> = Rc::default();
    let sink = done.clone();
    let draft = draft(prefix);

    cx.update(|cx| {
        create_snippet(app_state, draft, cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    });

    done
}

fn missing_record(id: &str) -> SnippetRecord {
    SnippetRecord {
        id: id.to_string(),
        name: "gone".to_string(),
        prefix: "gone".to_string(),
        language: "sql".to_string(),
        body: "SELECT 1".to_string(),
        builtin_key: None,
        created_at: 0,
        updated_at: 0,
    }
}

fn start_update(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    id: &str,
    prefix: &str,
) -> Done<SnippetRecord> {
    let done: Done<SnippetRecord> = Rc::default();
    let sink = done.clone();
    let draft = draft(prefix);
    let previous = fresh(cx, app_state)
        .into_iter()
        .find(|row| row.id == id)
        .unwrap_or_else(|| missing_record(id));

    cx.update(|cx| {
        update_snippet(app_state, previous, draft, cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    });

    done
}

fn start_delete(
    cx: &mut TestAppContext,
    app_state: &Entity<AppStateEntity>,
    id: &str,
) -> Done<bool> {
    let done: Done<bool> = Rc::default();
    let sink = done.clone();
    let id = id.to_string();

    cx.update(|cx| {
        delete_snippet(app_state, id, cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    });

    done
}

// ---- warm-up ---------------------------------------------------------------

#[gpui::test]
fn the_warm_up_fills_the_cache_and_reads_empty_until_it_runs(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    let warmed = count_warmed_events(cx, &app_state);

    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));

    assert!(
        cached(cx, &app_state).is_empty(),
        "empty, not an error, before the executor runs"
    );
    app_state.read_with(cx, |state, _| {
        assert!(state.snippets.snippets_for_language("sql").is_empty());
        assert!(!state.snippets.is_loaded());
    });
    assert_eq!(failed.get(), 0, "nothing is reported");
    assert_eq!(warmed.get(), 0);

    cx.run_until_parked();

    let expected = fresh(cx, &app_state);
    assert_eq!(expected.len(), 6, "the seeded built-ins, bodies included");
    break_table(cx, &app_state);
    assert_eq!(
        cached(cx, &app_state),
        expected,
        "the cache answers without the repository"
    );
    app_state.read_with(cx, |state, _| {
        assert_eq!(state.snippets.snippets_for_language(" SQL ").len(), 6);
        assert!(state.snippets.snippets_for_language("lua").is_empty());
    });
    assert_eq!(warmed.get(), 1, "the warm-up announces itself once");
    assert_eq!(failed.get(), 0);
}

#[gpui::test]
fn the_warm_up_runs_once(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    let warmed = count_warmed_events(cx, &app_state);

    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    assert_eq!(warmed.get(), 1);
}

#[gpui::test]
fn a_read_request_on_a_cold_cache_touches_no_repository(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    break_table(cx, &app_state);

    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    assert!(cached(cx, &app_state).is_empty());
    assert_eq!(failed.get(), 0, "no attempt was made, so none failed");
}

#[gpui::test]
fn a_failed_warm_up_is_retried_by_a_read_and_reported_once_per_attempt(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    let warmed = count_warmed_events(cx, &app_state);
    break_table(cx, &app_state);

    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    assert_eq!(failed.get(), 1);
    assert!(cached(cx, &app_state).is_empty());

    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    assert_eq!(
        failed.get(),
        2,
        "two requests while one retry is in flight make one attempt"
    );

    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    assert_eq!(failed.get(), 3, "each failed attempt is reported");

    repair_table(cx, &app_state);
    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    assert!(
        cached(cx, &app_state).is_empty(),
        "the retry runs on the executor"
    );
    cx.run_until_parked();

    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));
    assert_eq!(failed.get(), 3, "the successful attempt reports nothing");
    assert_eq!(warmed.get(), 1, "the lists refresh when it lands");

    break_table(cx, &app_state);
    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    assert_eq!(failed.get(), 3, "a loaded cache is not asked for again");
    assert_eq!(cached(cx, &app_state).len(), 6);
}

#[gpui::test]
fn a_warm_up_that_fails_after_a_newer_operation_loaded_the_cache_reports_nothing(
    cx: &mut TestAppContext,
) {
    let app_state = app_state(cx);
    let failed = counter();
    let loaded = fresh(cx, &app_state);
    break_table(cx, &app_state);

    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    app_state.update(cx, |state, _| {
        let newer = state.snippets.next_operation();
        assert!(state.snippets.apply_rows(newer.sequence, loaded.clone()));
    });
    cx.run_until_parked();

    assert_eq!(failed.get(), 0, "the cache is loaded, so nothing failed");
    assert!(app_state.read_with(cx, |state, _| state.snippets.is_loaded()));
    assert_eq!(cached(cx, &app_state), loaded);
}

#[gpui::test]
fn a_warm_up_that_lands_after_a_newer_write_keeps_it(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();

    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    let created = start_create(cx, &app_state, "top");
    cx.run_until_parked();

    assert!(created.borrow()[0].is_ok());
    assert!(prefixes(&cached(cx, &app_state)).contains(&"top"));
    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));
}

// ---- writes ----------------------------------------------------------------

#[gpui::test]
fn a_create_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    let created = start_create(cx, &app_state, "top");

    assert!(created.borrow().is_empty(), "nothing finished yet");
    assert_eq!(fresh(cx, &app_state).len(), 6, "nothing stored yet");
    assert_eq!(cached(cx, &app_state).len(), 6);

    cx.run_until_parked();

    let record = created.borrow()[0].clone().expect("created");
    assert_eq!(record.prefix, "top");
    assert_eq!(fresh(cx, &app_state).len(), 7);
    assert_eq!(
        cached(cx, &app_state),
        fresh(cx, &app_state),
        "the cache equals a fresh list, order included"
    );
}

#[gpui::test]
fn an_update_replaces_the_row_and_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    let first = start_create(cx, &app_state, "top");
    cx.run_until_parked();
    let id = first.borrow()[0].clone().expect("created").id;

    let updated = start_update(cx, &app_state, &id, "zzz");
    assert!(
        prefixes(&cached(cx, &app_state)).contains(&"top"),
        "the cache moves when the executor runs"
    );
    cx.run_until_parked();

    assert_eq!(updated.borrow()[0].clone().expect("updated").prefix, "zzz");
    let rows = cached(cx, &app_state);
    assert!(!prefixes(&rows).contains(&"top"));
    assert_eq!(rows, fresh(cx, &app_state));
    assert_eq!(rows.last().map(|row| row.prefix.as_str()), Some("zzz"));
}

#[gpui::test]
fn a_delete_removes_the_row_and_updates_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    let first = start_create(cx, &app_state, "top");
    cx.run_until_parked();
    let id = first.borrow()[0].clone().expect("created").id;

    let deleted = start_delete(cx, &app_state, &id);
    assert_eq!(
        fresh(cx, &app_state).len(),
        7,
        "stored until the executor runs"
    );
    cx.run_until_parked();

    assert_eq!(deleted.borrow()[0], Ok(true));
    assert_eq!(fresh(cx, &app_state).len(), 6);
    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));

    let again = start_delete(cx, &app_state, &id);
    cx.run_until_parked();
    assert_eq!(again.borrow()[0], Ok(false), "a missing id reports false");
    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));
}

#[gpui::test]
fn a_rejected_write_reports_its_error_and_leaves_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    let before = cached(cx, &app_state);

    let duplicate = start_create(cx, &app_state, "sel");
    let blank = start_create(cx, &app_state, " ");
    let missing = start_update(cx, &app_state, "missing", "x");
    cx.run_until_parked();

    assert_eq!(
        duplicate.borrow()[0],
        Err(SnippetError::DuplicatePrefix {
            language: "sql".to_string(),
            prefix: "sel".to_string(),
        }
        .to_string())
    );
    assert_eq!(
        blank.borrow()[0],
        Err(SnippetError::EmptyPrefix.to_string())
    );
    assert_eq!(
        missing.borrow()[0],
        Err(SnippetError::NotFound("missing".to_string()).to_string())
    );
    assert_eq!(cached(cx, &app_state), before);
    assert_eq!(fresh(cx, &app_state), before);
}

#[gpui::test]
fn writes_reach_the_repository_in_request_order(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    let first = start_create(cx, &app_state, "dup");
    let second = start_create(cx, &app_state, "dup");
    cx.run_until_parked();

    assert!(
        first.borrow()[0].is_ok(),
        "the first request wins the prefix"
    );
    assert!(second.borrow()[0].is_err());
    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));
}

#[gpui::test]
fn a_write_whose_reread_fails_reads_empty_until_a_read_request_retries(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    let warmed = count_warmed_events(cx, &app_state);
    poison_after_insert(cx, &app_state);

    let created = start_create(cx, &app_state, "top");
    cx.run_until_parked();

    assert!(created.borrow()[0].is_ok(), "the write committed");
    assert!(
        cached(cx, &app_state).is_empty(),
        "empty, not the stale list"
    );

    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    assert!(cached(cx, &app_state).is_empty(), "still unreadable");
    assert_eq!(failed.get(), 1, "the failed re-read is reported");

    heal(cx, &app_state);
    cx.update(|cx| ensure_loaded(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    assert!(prefixes(&cached(cx, &app_state)).contains(&"top"));
    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));
    assert_eq!(failed.get(), 1);
    assert_eq!(warmed.get(), 1);
}

#[gpui::test]
fn a_write_finishes_and_updates_the_cache_when_its_caller_is_gone(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    let caller = cx.update(|cx| cx.new(|_| ()));
    let weak_caller = caller.downgrade();
    let reached = Rc::new(Cell::new(false));
    let reached_flag = reached.clone();
    let draft = draft("top");
    cx.update(|cx| {
        create_snippet(&app_state, draft, cx, move |_, _| {
            // A caller that is gone by now finds nothing to update.
            reached_flag.set(weak_caller.upgrade().is_none());
        })
    });
    drop(caller);
    cx.run_until_parked();

    assert!(reached.get());
    assert_eq!(fresh(cx, &app_state).len(), 7);
    assert_eq!(cached(cx, &app_state), fresh(cx, &app_state));
}

// ---- reading again ---------------------------------------------------------

#[gpui::test]
fn reading_again_lists_a_snippet_another_writer_stored(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    let warmed = count_warmed_events(cx, &app_state);
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    let repo = app_state.read_with(cx, |state, _| state.snippets.repo());
    repo.insert(&draft("elsewhere")).expect("insert");

    cx.update(|cx| reload(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    assert!(prefixes(&cached(cx, &app_state)).contains(&"elsewhere"));
    assert_eq!((warmed.get(), failed.get()), (2, 0));
}

#[gpui::test]
fn a_failed_reread_is_told_and_keeps_the_cache(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let failed = counter();
    let warmed = count_warmed_events(cx, &app_state);
    cx.update(|cx| warm(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();
    let before = cached(cx, &app_state);
    break_table(cx, &app_state);

    cx.update(|cx| reload(&app_state, cx, reporter(&failed)));
    cx.run_until_parked();

    assert_eq!(cached(cx, &app_state), before);
    assert_eq!((warmed.get(), failed.get()), (1, 1));
}

#[gpui::test]
fn an_update_from_a_record_that_changed_meanwhile_overwrites_nothing(cx: &mut TestAppContext) {
    let app_state = app_state(cx);
    let repo = app_state.read_with(cx, |state, _| state.snippets.repo());
    let opened = repo.insert(&draft("mine")).expect("insert");
    repo.update(&opened.id, &draft("theirs")).expect("newer");
    let done: Done<SnippetRecord> = Rc::default();
    let sink = done.clone();

    cx.update(|cx| {
        update_snippet(&app_state, opened, draft("stale"), cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    });
    cx.run_until_parked();

    assert!(
        matches!(done.borrow().as_slice(), [Err(error)] if error.contains("changed since")),
        "{done:?}"
    );
    assert!(prefixes(&fresh(cx, &app_state)).contains(&"theirs"));
    assert!(!prefixes(&fresh(cx, &app_state)).contains(&"stale"));
}
