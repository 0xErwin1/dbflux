//! The builder's Save and Import reach the saved-query repository off the
//! foreground and apply their result afterwards.

use super::*;
use dbflux_storage::SavedQuerySummary;
use dbflux_storage::test_support;
use dbflux_ui_base::toast::ToastGlobal;

struct Fixture<'a> {
    app_state: gpui::Entity<AppStateEntity>,
    profile_id: Uuid,
    window: &'a mut VisualTestContext,
    grid: gpui::Entity<DataGridPanel>,
}

fn open_builder(cx: &mut TestAppContext) -> Fixture<'_> {
    let (app_state, profile_id) = register_builder_stub_connection(
        cx,
        dbflux_core::DatabaseCategory::Relational,
        dbflux_core::QueryLanguage::Sql,
        None,
    );
    let grid_holder = Rc::new(RefCell::new(None));
    let holder = grid_holder.clone();
    let state = app_state.clone();

    let (_, window) = cx.add_window_view(|window, cx| {
        let grid = cx.new(|cx| {
            let source = DataSource::Table {
                profile_id,
                database: Some("app".to_string()),
                table: TableRef::with_schema("public", "users"),
                pagination: Pagination::default(),
                order_by: Vec::new(),
                total_rows: Some(0),
            };
            let mut grid = DataGridPanel::new_internal(source, state.clone(), vec![], window, cx);
            grid.set_result(zero_row_result(), cx);
            grid
        });

        holder.replace(Some(grid.clone()));
        Root::new(grid, window, cx)
    });
    let grid = grid_holder.borrow().clone().expect("grid");

    window.update(|window, cx| grid.update(cx, |grid, cx| grid.open_query_builder(window, cx)));
    window.update(|_, cx| {
        grid.update(cx, |grid, _| {
            grid.builder.builder_draft_spec = Some(spec_for("users"));
        })
    });

    Fixture {
        app_state,
        profile_id,
        window,
        grid,
    }
}

fn spec_for(table: &str) -> VisualQuerySpec {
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

impl Fixture<'_> {
    fn rows(&mut self) -> Vec<SavedQuerySummary> {
        let profile = self.profile_id.to_string();

        self.window.update(|_, cx| {
            self.app_state
                .read(cx)
                .saved_queries
                .repo()
                .list_for_profile(&profile)
                .expect("repository list")
        })
    }

    fn cached(&mut self) -> Vec<SavedQuerySummary> {
        let profile = self.profile_id.to_string();

        self.window.update(|_, cx| {
            self.app_state
                .update(cx, |state, _| state.saved_queries.list(&profile))
        })
    }

    fn save(&mut self, name: &str) {
        self.window.update(|_, cx| {
            self.grid
                .update(cx, |grid, cx| grid.save_builder_query(name.to_string(), cx))
        });
    }

    fn loaded_id(&mut self) -> Option<String> {
        self.window.update(|_, cx| {
            let builder = self.grid.read(cx).builder.builder_panel.clone()?;

            builder.read(cx).loaded_id().map(str::to_string)
        })
    }

    fn toasts(&mut self) -> usize {
        self.window.update(|_, cx| {
            cx.try_global::<ToastGlobal>()
                .map(|global| global.host.read(cx).toast_count())
                .unwrap_or_default()
        })
    }
}

#[gpui::test]
fn save_writes_after_the_handler_returns_and_applies_the_result(cx: &mut TestAppContext) {
    let mut fixture = open_builder(cx);
    assert!(
        fixture.cached().is_empty(),
        "profile cached before the save"
    );

    fixture.save("Mine");

    assert!(fixture.rows().is_empty(), "no row before the executor runs");
    assert_eq!(fixture.loaded_id(), None);
    assert_eq!(fixture.toasts(), 0);

    fixture.window.run_until_parked();

    let rows = fixture.rows();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].name, "Mine");
    assert_eq!(fixture.cached(), rows, "cache equals the repository");
    assert_eq!(fixture.loaded_id(), Some(rows[0].id.clone()));
    assert_eq!(fixture.toasts(), 1, "the success toast");
}

#[gpui::test]
fn a_failed_save_shows_one_error_and_changes_nothing(cx: &mut TestAppContext) {
    let mut fixture = open_builder(cx);
    fixture.window.update(|_, cx| {
        test_support::execute_batch(
            fixture.app_state.read(cx).storage_runtime(),
            "ALTER TABLE qry_saved_queries RENAME TO qry_saved_queries_gone",
        )
        .expect("break the table");
    });

    fixture.save("Mine");
    fixture.window.run_until_parked();

    assert_eq!(fixture.loaded_id(), None);
    assert!(fixture.cached().is_empty());
    assert_eq!(fixture.toasts(), 1, "the error toast, not a success one");
}

#[gpui::test]
fn a_second_save_while_the_first_is_in_flight_updates_the_same_row(cx: &mut TestAppContext) {
    let mut fixture = open_builder(cx);

    fixture.save("Untitled");
    fixture.window.update(|_, cx| {
        fixture.grid.update(cx, |grid, _| {
            grid.builder.builder_draft_spec = Some(spec_for("orders"));
        })
    });
    fixture.save("Untitled");
    fixture.window.run_until_parked();

    let rows = fixture.rows();
    assert_eq!(rows.len(), 1, "no duplicate row");
    assert_eq!(
        rows[0].table_name, "orders",
        "the later edit is the one stored"
    );
    assert_eq!(fixture.loaded_id(), Some(rows[0].id.clone()));
}

#[gpui::test]
fn dropping_the_view_with_a_save_in_flight_still_stores_and_caches_it(cx: &mut TestAppContext) {
    let mut fixture = open_builder(cx);
    assert!(fixture.cached().is_empty());
    let app_state = fixture.app_state.clone();
    let profile = fixture.profile_id.to_string();

    fixture.save("Mine");
    let Fixture { window, grid, .. } = fixture;
    drop(grid);
    window.update(|_, _| {});
    window.run_until_parked();

    let (rows, cached) = window.update(|_, cx| {
        let rows = app_state
            .read(cx)
            .saved_queries
            .repo()
            .list_for_profile(&profile)
            .expect("repository list");
        let cached = app_state.update(cx, |state, _| state.saved_queries.list(&profile));

        (rows, cached)
    });
    assert_eq!(rows.len(), 1);
    assert_eq!(cached, rows);
}

#[gpui::test]
fn importing_with_a_table_the_connection_lacks_writes_nothing_and_reports(cx: &mut TestAppContext) {
    let mut fixture = open_builder(cx);
    let repo = fixture
        .window
        .update(|_, cx| fixture.app_state.read(cx).saved_queries.repo());
    let source = repo
        .upsert_by_name("other-profile", "Report", &spec_for("users"))
        .expect("seed a query of another profile");

    fixture.window.update(|_, cx| {
        fixture.grid.update(cx, |grid, cx| {
            grid.import_builder_query(source.id.clone(), cx)
        })
    });
    assert_eq!(fixture.toasts(), 0, "nothing reported before the executor");
    fixture.window.run_until_parked();

    assert!(fixture.rows().is_empty(), "the stub has no table: no write");
    assert_eq!(fixture.toasts(), 1, "the import-failed error");
}
