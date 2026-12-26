#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::cell::Cell;
use std::rc::Rc;

use dbflux_core::SavedQuery;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::state::saved_queries::SavedQueryDto;
use dbflux_storage::test_support;
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{SavedItemsReloaded, reload_saved_sql_queries};
use crate::app_state_entity::AppStateEntity;

struct Watched {
    app_state: Entity<AppStateEntity>,
    events: Rc<Cell<usize>>,
    failures: Rc<Cell<usize>>,
}

fn watched(cx: &mut TestAppContext) -> Watched {
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    let events = Rc::new(Cell::new(0));
    let sink = events.clone();
    cx.update(|cx| {
        cx.subscribe(&app_state, move |_, _: &SavedItemsReloaded, _| {
            sink.set(sink.get() + 1);
        })
        .detach();
    });

    Watched {
        app_state,
        events,
        failures: Rc::default(),
    }
}

impl Watched {
    fn store_elsewhere(&self, cx: &mut TestAppContext, name: &str) {
        let dto = SavedQueryDto::new(name.into(), "SELECT 1".into(), None);
        self.app_state.read_with(cx, |state, _| {
            state
                .storage_runtime()
                .saved_queries()
                .insert(&dto)
                .expect("insert");
        });
    }

    fn start_reload(&self, cx: &mut TestAppContext) {
        let failures = self.failures.clone();
        cx.update(|cx| {
            reload_saved_sql_queries(&self.app_state, cx, move |_, _| {
                failures.set(failures.get() + 1);
            })
        });
    }

    fn names(&self, cx: &mut TestAppContext) -> Vec<String> {
        self.app_state.read_with(cx, |state, _| {
            state
                .saved_queries()
                .iter()
                .map(|query| query.name.clone())
                .collect()
        })
    }
}

#[gpui::test]
fn reading_again_lists_a_query_another_writer_stored(cx: &mut TestAppContext) {
    let watched = watched(cx);
    watched.store_elsewhere(cx, "elsewhere");

    watched.start_reload(cx);
    assert!(
        watched.names(cx).is_empty(),
        "the read is off the foreground"
    );
    cx.run_until_parked();

    assert_eq!(watched.names(cx), ["elsewhere"]);
    assert_eq!((watched.events.get(), watched.failures.get()), (1, 0));
}

#[gpui::test]
fn a_write_made_while_reading_is_not_lost(cx: &mut TestAppContext) {
    let watched = watched(cx);
    watched.store_elsewhere(cx, "elsewhere");

    watched.start_reload(cx);
    cx.update(|cx| {
        watched.app_state.update(cx, |state, _| {
            state
                .add_saved_query(SavedQuery::new("mine".into(), "SELECT 2".into(), None))
                .expect("save");
        })
    });
    cx.run_until_parked();

    let mut names = watched.names(cx);
    names.sort();
    assert_eq!(names, ["elsewhere", "mine"]);
}

#[gpui::test]
fn a_failed_read_is_told_and_keeps_the_cache(cx: &mut TestAppContext) {
    let watched = watched(cx);
    cx.update(|cx| {
        watched.app_state.update(cx, |state, _| {
            state
                .add_saved_query(SavedQuery::new("mine".into(), "SELECT 2".into(), None))
                .expect("save");
        })
    });
    watched.app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE st_saved_queries RENAME TO st_saved_queries_gone",
        )
        .expect("break the table");
    });

    watched.start_reload(cx);
    cx.run_until_parked();

    assert_eq!(watched.names(cx), ["mine"]);
    assert_eq!((watched.events.get(), watched.failures.get()), (0, 1));
}
