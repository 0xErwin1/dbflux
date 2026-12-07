//! GPUI tests of the schema diagram's Edit mode: gating by capability data,
//! the designer built from loaded details, add table / column, foreign key by
//! pointer and by keyboard, Discard, and the keyboard coverage registry.

use std::path::PathBuf;
use std::sync::Arc;

use dbflux_components::theme;
use dbflux_core::{
    CodeGenCapabilities, ColumnInfo, ConnectedProfile, Connection, ConnectionProfile,
    DatabaseCategory, DbConfig, DbKind, IndexData, MutationPolicy, TableInfo,
};
use dbflux_schema_viz::graph::SchemaGraph;
use dbflux_schema_viz::layout::{NODE_HEADER_PX, NODE_ROW_PX};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_test_support::fake_driver::{FakeDriver, FakeTableDetails};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keymap::{WORKSPACE_KEY_CONTEXT, init_keymap, root_key_context};
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    AppContext as _, Context, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    Point, Render, Styled as _, TestAppContext, VisualTestContext, Window, div,
};
use petgraph::graph::NodeIndex;
use uuid::Uuid;

use super::{EditUnavailable, evaluate_edit_access, unique_name};
use crate::schema_viz::context_menu::{SchemaVizContextMenuState, ViewToggles};
use crate::schema_viz::edit::{EdgeMark, FkInteraction};
use crate::schema_viz::{LoadStatus, SchemaVizDocument, SchemaVizMode};

pub(in crate::schema_viz::edit) const FULL: CodeGenCapabilities = CodeGenCapabilities::SQL_FULL
    .union(CodeGenCapabilities::ADD_COLUMN)
    .union(CodeGenCapabilities::RENAME_COLUMN)
    .union(CodeGenCapabilities::CONSTRAINTS);

/// Stands in for the workspace root, which reports the diagram's key context.
pub(in crate::schema_viz::edit) struct Host {
    document: Entity<SchemaVizDocument>,
    /// The inspector the rail would mount, for tests that draw it.
    pub(in crate::schema_viz::edit) inspector: Option<gpui::AnyView>,
    /// The inspector sits to the right of the diagram, inside the window, as in
    /// the rail, so a test can click it. Otherwise it is laid out below the
    /// diagram, where bounds can be read but nothing can be clicked.
    pub(in crate::schema_viz::edit) beside: bool,
}

impl Render for Host {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let context = self.document.read(cx).active_context();

        div()
            .size_full()
            .when(self.beside, |host| host.flex())
            .key_context(root_key_context(WORKSPACE_KEY_CONTEXT, context, &[]))
            .child(if self.beside {
                div()
                    .flex_1()
                    .min_w_0()
                    .h_full()
                    .child(self.document.clone())
                    .into_any_element()
            } else {
                self.document.clone().into_any_element()
            })
            .children(self.inspector.clone().map(|inspector| {
                // The width the rail gives the edit inspector (03: 460 px).
                div().w(gpui::px(460.0)).h(gpui::px(700.0)).child(inspector)
            }))
    }
}

pub(in crate::schema_viz::edit) fn table(name: &str, columns: &[(&str, &str, bool)]) -> TableInfo {
    TableInfo {
        name: name.to_owned(),
        schema: None,
        columns: Some(
            columns
                .iter()
                .map(|(column, type_name, primary)| ColumnInfo {
                    name: (*column).to_owned(),
                    type_name: (*type_name).to_owned(),
                    nullable: !primary,
                    is_primary_key: *primary,
                    default_value: None,
                    enum_values: None,
                })
                .collect(),
        ),
        indexes: Some(IndexData::Relational(Vec::new())),
        foreign_keys: Some(Vec::new()),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: dbflux_core::CollectionPresentation::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

pub(in crate::schema_viz::edit) fn customers() -> TableInfo {
    table(
        "customers",
        &[("id", "bigint", true), ("email", "text", false)],
    )
}

pub(in crate::schema_viz::edit) fn orders() -> TableInfo {
    table(
        "orders",
        &[
            ("id", "bigint", true),
            ("customer_id", "bigint", false),
            ("ref", "text", false),
        ],
    )
}

pub(in crate::schema_viz::edit) struct Harness<'a> {
    pub(in crate::schema_viz::edit) document: Entity<SchemaVizDocument>,
    pub(in crate::schema_viz::edit) host: Entity<Host>,
    pub(in crate::schema_viz::edit) window: &'a mut VisualTestContext,
    #[allow(dead_code)]
    pub(in crate::schema_viz::edit) driver: FakeDriver,
    pub(in crate::schema_viz::edit) profile_id: Uuid,
}

/// A diagram of `tables` on a fake relational connection with `policy` and a
/// code generator that offers `caps`, focused on its viewport.
pub(in crate::schema_viz::edit) fn harness(
    cx: &mut TestAppContext,
    policy: MutationPolicy,
    caps: CodeGenCapabilities,
    tables: Vec<TableInfo>,
) -> Harness<'_> {
    let mut driver = FakeDriver::new(DbKind::SQLite);
    for details in &tables {
        driver = driver.with_table_details(
            details.name.clone(),
            FakeTableDetails::Info(Box::new(details.clone())),
        );
    }
    let connecting = driver.clone();
    harness_on(cx, policy, caps, tables, driver, move |profile| {
        connecting.connect_arc(profile).expect("fake connection")
    })
}

/// [`harness`] on a connection of the caller's: `connect` receives the profile
/// the diagram is registered under and returns the connection to use.
pub(in crate::schema_viz::edit) fn harness_on(
    cx: &mut TestAppContext,
    policy: MutationPolicy,
    caps: CodeGenCapabilities,
    tables: Vec<TableInfo>,
    driver: FakeDriver,
    connect: impl FnOnce(&ConnectionProfile) -> Arc<dyn Connection>,
) -> Harness<'_> {
    // `theme::init` initializes gpui-component; doing it twice binds every
    // input key twice and each Enter would reach the input twice.
    cx.update(theme::init);
    cx.update(init_keymap);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let storage_runtime = StorageRuntime::in_memory().expect("isolated storage runtime");
            AppStateEntity::new_with_storage_runtime(storage_runtime).expect("test storage setup")
        })
    });

    let profile_id = Uuid::new_v4();
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            let mut profile = ConnectionProfile::new(
                "fake",
                DbConfig::SQLite {
                    path: PathBuf::from(":memory:"),
                    connection_id: None,
                },
            );
            profile.id = profile_id;
            let connection = connect(&profile);
            state.connections_mut().insert(
                profile_id,
                ConnectedProfile {
                    profile,
                    connection,
                    schema: None,
                    mutation_policy: policy,
                    read_only_reason: None,
                    database_schemas: Default::default(),
                    table_details: Default::default(),
                    collection_children: Default::default(),
                    schema_types: Default::default(),
                    schema_columns: Default::default(),
                    schema_indexes: Default::default(),
                    schema_foreign_keys: Default::default(),
                    schema_routines: Default::default(),
                    dependents_cache: Default::default(),
                    active_database: None,
                    redis_key_cache: Default::default(),
                    database_connections: Default::default(),
                    proxy_tunnel: None,
                },
            );
        });
    });

    let (host, window) = cx.add_window_view(|window, cx| Host {
        inspector: None,
        beside: false,
        document: cx.new(|cx| {
            SchemaVizDocument::new(
                profile_id,
                Some("main".to_owned()),
                SchemaVizMode::Global,
                app_state,
                #[cfg(feature = "telemetry")]
                None,
                window,
                cx,
            )
        }),
    });
    window.run_until_parked();
    let document = window.update(|_, cx| host.read(cx).document.clone());

    // The document's own load settled (the fake has no schema); the canvas is
    // installed directly.
    window.update(|window, cx| {
        document.update(cx, |document, cx| {
            document.graph = Some(SchemaGraph::build(&tables));
            document.tables = tables;
            document.recompute_layout();
            document.load_status = LoadStatus::Ready;
            document.edit.caps_override = Some(caps);
            document.focus_handle.focus(window, cx);
            cx.notify();
        });
    });
    window.run_until_parked();

    Harness {
        document,
        host,
        window,
        driver,
        profile_id,
    }
}

impl Harness<'_> {
    pub(in crate::schema_viz::edit) fn with<R>(
        &mut self,
        run: impl FnOnce(&mut SchemaVizDocument, &mut Window, &mut Context<SchemaVizDocument>) -> R,
    ) -> R {
        let document = self.document.clone();
        self.window
            .update(|window, cx| document.update(cx, |document, cx| run(document, window, cx)))
    }

    pub(in crate::schema_viz::edit) fn read<R>(
        &mut self,
        run: impl FnOnce(&SchemaVizDocument) -> R,
    ) -> R {
        let document = self.document.clone();
        self.window.update(|_, cx| run(document.read(cx)))
    }

    pub(in crate::schema_viz::edit) fn enter_edit(&mut self) {
        self.with(|document, _, cx| document.set_edit_mode(true, cx));
        self.window.run_until_parked();
    }

    pub(in crate::schema_viz::edit) fn pending(&mut self) -> usize {
        self.read(|document| document.edit.summary.pending)
    }

    pub(in crate::schema_viz::edit) fn node_count(&mut self) -> usize {
        self.read(|document| document.graph.as_ref().map_or(0, SchemaGraph::node_count))
    }

    pub(in crate::schema_viz::edit) fn edge_count(&mut self) -> usize {
        self.read(|document| document.graph.as_ref().map_or(0, SchemaGraph::edge_count))
    }

    pub(in crate::schema_viz::edit) fn select(&mut self, node: usize) {
        self.with(|document, _, cx| {
            document.selected_node = Some(NodeIndex::new(node));
            cx.notify();
        });
    }

    /// A point of graph space over a row of a table.
    pub(in crate::schema_viz::edit) fn row_point(&mut self, node: usize, row: usize) -> (f32, f32) {
        self.read(|document| {
            let (x, y, _, _) = document
                .node_rect(NodeIndex::new(node))
                .expect("node is laid out");
            (
                x + 12.0,
                y + NODE_HEADER_PX + row as f32 * NODE_ROW_PX + NODE_ROW_PX / 2.0,
            )
        })
    }

    pub(in crate::schema_viz::edit) fn column_names(&mut self, table_name: &str) -> Vec<String> {
        let table_name = table_name.to_owned();
        self.read(move |document| {
            document
                .edit
                .designer
                .as_ref()
                .expect("designer")
                .desired_tables()
                .into_iter()
                .find(|table| table.name == table_name)
                .and_then(|table| table.columns)
                .unwrap_or_default()
                .into_iter()
                .map(|column| column.name)
                .collect()
        })
    }
}

#[test]
fn access_is_decided_from_capability_data() {
    assert_eq!(
        evaluate_edit_access(
            MutationPolicy::ReadOnly,
            DatabaseCategory::Relational,
            FULL,
            false
        ),
        Err(EditUnavailable::ReadOnly)
    );
    assert_eq!(
        evaluate_edit_access(
            MutationPolicy::Allowed,
            DatabaseCategory::Document,
            FULL,
            false
        ),
        Err(EditUnavailable::NotRelational)
    );
    assert_eq!(
        evaluate_edit_access(
            MutationPolicy::Allowed,
            DatabaseCategory::Relational,
            CodeGenCapabilities::empty(),
            false
        ),
        Err(EditUnavailable::NoDdl)
    );
    assert!(
        evaluate_edit_access(
            MutationPolicy::ApprovalRequired,
            DatabaseCategory::Relational,
            FULL,
            false
        )
        .is_ok(),
        "approval only queues the apply, so editing stays available"
    );
}

#[test]
fn each_action_is_gated_by_its_own_capability() {
    let caps = evaluate_edit_access(
        MutationPolicy::Allowed,
        DatabaseCategory::Relational,
        CodeGenCapabilities::CREATE_TABLE,
        false,
    )
    .expect("creating tables is enough to edit");

    assert!(caps.can_create_table());
    assert!(!caps.can_add_column_to_existing());
    assert!(!caps.can_add_foreign_key_to_existing());
}

#[test]
fn a_taken_name_gets_the_next_free_suffix() {
    let taken = vec!["New_Table".to_owned(), "new_table_2".to_owned()];

    assert_eq!(unique_name("new_table", &[]), "new_table");
    assert_eq!(unique_name("new_table", &taken), "new_table_3");
}

#[gpui::test]
fn edit_is_refused_on_a_read_only_connection_with_its_reason(cx: &mut TestAppContext) {
    let mut harness = harness(cx, MutationPolicy::ReadOnly, FULL, vec![orders()]);
    let reason = dbflux_i18n::t!("document.schema_viz.edit.unavailable.read_only");

    harness.with(|document, _, cx| document.set_edit_mode(true, cx));
    harness.window.run_until_parked();

    assert!(!harness.read(|document| document.edit.editing));
    assert!(harness.read(|document| document.edit.designer.is_none()));
    assert_eq!(
        harness.driver.table_details_calls(),
        0,
        "nothing was loaded"
    );

    let items = harness.with(|document, _, cx| document.mode_switch_items(cx));
    assert_eq!(items[1].unavailable.as_deref(), Some(reason.as_str()));
}

#[gpui::test]
fn edit_is_refused_when_the_driver_generates_no_ddl(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        CodeGenCapabilities::empty(),
        vec![orders()],
    );

    harness.with(|document, _, cx| document.set_edit_mode(true, cx));

    assert!(!harness.read(|document| document.edit.editing));
    let items = harness.with(|document, _, cx| document.mode_switch_items(cx));
    assert_eq!(
        items[1].unavailable,
        Some(dbflux_i18n::t!(
            "document.schema_viz.edit.unavailable.no_ddl"
        ))
    );
}

#[gpui::test]
fn entering_edit_loads_the_details_and_builds_the_designer(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );

    harness.with(|document, _, cx| document.set_edit_mode(true, cx));
    assert!(
        harness.read(|document| document.edit.loading),
        "the details load in the background"
    );
    harness.window.run_until_parked();

    assert!(!harness.read(|document| document.edit.loading));
    assert!(harness.read(|document| document.is_editing()));
    assert_eq!(harness.driver.table_details_calls(), 2);
    let before = harness.read(|document| {
        document
            .edit
            .designer
            .as_ref()
            .map(|designer| designer.before().len())
    });
    assert_eq!(before, Some(2), "the designer starts from both tables");
    assert_eq!(harness.pending(), 0, "opening Edit stages nothing");
}

#[gpui::test]
fn a_failed_details_load_leaves_edit_off(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.driver.set_table_details(
        "orders",
        FakeTableDetails::Failure("connection reset".to_owned()),
    );

    harness.enter_edit();

    assert!(!harness.read(|document| document.edit.editing));
    assert!(harness.read(|document| document.edit.designer.is_none()));
    assert!(!harness.read(|document| document.edit.loading));
}

#[gpui::test]
fn add_table_stages_a_new_selected_table_beside_the_others(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();

    harness.with(|document, _, cx| document.add_table(cx));

    assert_eq!(harness.pending(), 1);
    assert_eq!(harness.node_count(), 3);
    let (selected, marker) = harness.read(|document| {
        let selected = document.selected_node.expect("the new table is selected");
        let table = document.node_table_ref(selected).expect("a table");
        (
            table.name.clone(),
            document.edit.summary.table_marker(&table),
        )
    });
    assert_eq!(selected, "new_table");
    assert_eq!(
        marker,
        Some(dbflux_schema_viz::designer::PendingMarker::New)
    );

    let overlaps = harness.read(|document| {
        let rects: Vec<_> = (0..3)
            .filter_map(|index| document.node_rect(NodeIndex::new(index)))
            .collect();
        rects.iter().enumerate().any(|(index, a)| {
            rects
                .iter()
                .skip(index + 1)
                .any(|b| a.0 < b.0 + b.2 && b.0 < a.0 + a.2 && a.1 < b.1 + b.3 && b.1 < a.1 + a.3)
        })
    });
    assert!(!overlaps, "the new table does not overlap another");

    harness.with(|document, _, cx| document.add_table(cx));
    assert_eq!(harness.pending(), 2);
    assert!(
        harness
            .read(|document| document.node_table_ref(document.selected_node.expect("selected")))
            .is_some_and(|table| table.name == "new_table_2"),
        "the second table gets a distinct name"
    );
}

#[gpui::test]
fn add_column_goes_to_the_selected_table_and_marks_it(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();

    harness.with(|document, _, cx| document.add_column(cx));
    assert_eq!(
        harness.pending(),
        0,
        "no table is selected, nothing is added"
    );

    harness.select(1);
    harness.with(|document, _, cx| document.add_column(cx));

    assert_eq!(harness.pending(), 1);
    assert_eq!(
        harness.column_names("orders"),
        ["id", "customer_id", "ref", "new_column"]
    );
    let marked = harness.read(|document| {
        let table = document.node_table_ref(NodeIndex::new(1)).expect("orders");
        document.edit.summary.markers.column(&table, "new_column")
    });
    assert_eq!(
        marked,
        [dbflux_schema_viz::designer::PendingMarker::New],
        "the new column carries the NEW marker"
    );
}

#[gpui::test]
fn existing_tables_refuse_what_the_driver_cannot_generate(cx: &mut TestAppContext) {
    let create_only = CodeGenCapabilities::CREATE_TABLE;
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        create_only,
        vec![customers(), orders()],
    );
    harness.enter_edit();

    harness.select(1);
    harness.with(|document, _, cx| document.add_column(cx));
    assert_eq!(harness.pending(), 0, "ADD COLUMN is not offered");

    let gates = harness.with(|document, _, cx| {
        (
            document.add_column_gate(document.edit_access(cx)),
            document.foreign_key_gate(document.edit_access(cx)),
        )
    });
    assert_eq!(
        gates.0,
        Err(dbflux_i18n::t!(
            "document.schema_viz.edit.unavailable.columns_existing"
        ))
    );
    assert_eq!(
        gates.1,
        Err(dbflux_i18n::t!(
            "document.schema_viz.edit.unavailable.constraints_existing"
        ))
    );

    harness.with(|document, _, cx| document.add_table(cx));
    let gates = harness.with(|document, _, cx| {
        (
            document.add_column_gate(document.edit_access(cx)),
            document.foreign_key_gate(document.edit_access(cx)),
        )
    });
    assert_eq!(gates, (Ok(()), Ok(())), "a new table declares its own");
}

#[gpui::test]
fn dragging_a_column_onto_a_primary_key_stages_the_foreign_key(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    let target = harness.row_point(0, 0);

    let started = harness.with(|document, _, cx| {
        document.begin_fk_drag(
            NodeIndex::new(1),
            "customer_id".into(),
            Point::default(),
            (0.0, 0.0),
            cx,
        )
    });
    assert!(started);
    harness.with(|document, _, cx| document.move_fk_drag(Point::default(), target, cx));

    let verdict = harness.read(|document| match &document.edit.fk {
        Some(FkInteraction::Drag { verdict, .. }) => verdict.clone(),
        _ => None,
    });
    let verdict = verdict.expect("hovering a column asks the designer");
    assert!(verdict.accepted);
    assert_eq!(
        verdict.message,
        dbflux_i18n::t!(
            "document.schema_viz.edit.fk.ok_primary_key",
            from = "bigint",
            to = "bigint",
            column = "id"
        )
    );
    assert_eq!(harness.pending(), 0, "nothing is staged before the release");

    harness.with(|document, _, cx| document.finish_fk_drag(cx));

    assert_eq!(harness.pending(), 1);
    assert_eq!(
        harness.edge_count(),
        1,
        "the foreign key is drawn as an edge"
    );
    assert!(harness.read(|document| document.edit.fk.is_none()));
    let mark = harness.read(|document| {
        let table = document.node_table_ref(NodeIndex::new(1)).expect("orders");
        document
            .edit
            .summary
            .edge_mark(&table, "orders_customer_id_fkey")
    });
    assert_eq!(mark, Some(EdgeMark::New));
}

#[gpui::test]
fn a_refused_drop_shows_the_designers_reason_and_stages_nothing(cx: &mut TestAppContext) {
    let mut mismatched = orders();
    if let Some(columns) = mismatched.columns.as_mut()
        && let Some(column) = columns
            .iter_mut()
            .find(|column| column.name == "customer_id")
    {
        column.type_name = "integer".to_owned();
    }
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), mismatched],
    );
    harness.enter_edit();

    let id_row = harness.row_point(0, 0);
    let email_row = harness.row_point(0, 1);

    // integer -> bigint.
    harness.with(|document, _, cx| {
        document.begin_fk_drag(
            NodeIndex::new(1),
            "customer_id".into(),
            Point::default(),
            (0.0, 0.0),
            cx,
        )
    });
    harness.with(|document, _, cx| document.move_fk_drag(Point::default(), id_row, cx));
    let verdict = harness.read(|document| match &document.edit.fk {
        Some(FkInteraction::Drag { verdict, .. }) => verdict.clone(),
        _ => None,
    });
    assert_eq!(
        verdict.map(|verdict| (verdict.accepted, verdict.message)),
        Some((
            false,
            dbflux_i18n::t!(
                "document.schema_viz.edit.fk.err_type",
                from = "integer",
                to = "bigint"
            )
        ))
    );
    harness.with(|document, _, cx| document.finish_fk_drag(cx));
    assert_eq!(harness.pending(), 0);
    assert_eq!(harness.edge_count(), 0);

    // text -> a column that is not unique.
    harness.with(|document, _, cx| {
        document.begin_fk_drag(
            NodeIndex::new(1),
            "ref".into(),
            Point::default(),
            (0.0, 0.0),
            cx,
        )
    });
    harness.with(|document, _, cx| document.move_fk_drag(Point::default(), email_row, cx));
    let verdict = harness.read(|document| match &document.edit.fk {
        Some(FkInteraction::Drag { verdict, .. }) => verdict.clone(),
        _ => None,
    });
    assert_eq!(
        verdict.map(|verdict| (verdict.accepted, verdict.message)),
        Some((
            false,
            dbflux_i18n::t!(
                "document.schema_viz.edit.fk.err_not_unique",
                table = "customers",
                column = "email"
            )
        ))
    );
    harness.with(|document, _, cx| document.finish_fk_drag(cx));
    assert_eq!(harness.pending(), 0, "a refused drop stages nothing");
}

#[gpui::test]
fn releasing_off_a_column_or_pressing_escape_cancels_the_drag(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    let target = harness.row_point(0, 0);

    harness.with(|document, _, cx| {
        document.begin_fk_drag(
            NodeIndex::new(1),
            "customer_id".into(),
            Point::default(),
            (0.0, 0.0),
            cx,
        )
    });
    harness.with(|document, _, cx| document.finish_fk_drag(cx));
    assert_eq!(harness.pending(), 0, "released over no column");
    assert!(harness.read(|document| document.edit.fk.is_none()));

    harness.with(|document, _, cx| {
        document.begin_fk_drag(
            NodeIndex::new(1),
            "customer_id".into(),
            Point::default(),
            (0.0, 0.0),
            cx,
        )
    });
    harness.with(|document, _, cx| document.move_fk_drag(Point::default(), target, cx));
    harness.window.simulate_keystrokes("escape");

    assert!(harness.read(|document| document.edit.fk.is_none()));
    assert_eq!(harness.pending(), 0, "Esc stages nothing");
}

#[gpui::test]
fn keys_switch_mode_add_undo_and_discard(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );

    harness.window.simulate_keystrokes("n");
    assert_eq!(harness.node_count(), 2, "n does nothing in View mode");

    harness.window.simulate_keystrokes("e");
    harness.window.run_until_parked();
    assert!(
        harness.read(|document| document.is_editing()),
        "e enters Edit"
    );

    harness.window.simulate_keystrokes("n");
    assert_eq!(harness.node_count(), 3);
    assert_eq!(harness.pending(), 1);
    assert!(
        harness.read(|document| document
            .edit
            .inspector
            .editing
            .as_ref()
            .is_some_and(|edit| edit.field == super::inspector::CellField::TableName)),
        "the new table's name is open for editing"
    );
    harness.window.simulate_keystrokes("escape");

    harness.window.simulate_keystrokes("a");
    assert_eq!(harness.column_names("new_table"), ["new_column"]);
    assert!(
        harness.read(|document| document.edit.inspector.editing.is_some()),
        "the new column's name is open for editing"
    );
    harness.window.simulate_keystrokes("escape");

    harness.window.simulate_keystrokes("ctrl-z");
    assert!(
        harness.column_names("new_table").is_empty(),
        "Ctrl+Z undoes the column"
    );
    harness.window.simulate_keystrokes("ctrl-z");
    assert_eq!(harness.node_count(), 2, "and then the table");
    assert_eq!(harness.pending(), 0);

    harness.window.simulate_keystrokes("shift-d");
    assert!(
        !harness.read(|document| document.edit.confirm_discard),
        "nothing to discard, nothing to confirm"
    );

    harness
        .window
        .simulate_keystrokes("n escape escape shift-d");
    assert!(harness.read(|document| document.edit.confirm_discard));
    harness.window.simulate_keystrokes("escape");
    assert!(!harness.read(|document| document.edit.confirm_discard));
    assert_eq!(harness.pending(), 1, "Esc keeps the changes");

    harness.window.simulate_keystrokes("shift-d enter");
    assert_eq!(harness.pending(), 0, "Enter confirms the discard");
    assert_eq!(harness.node_count(), 2);

    harness.window.simulate_keystrokes("e");
    assert!(
        !harness.read(|document| document.edit.editing),
        "e leaves Edit"
    );
}

#[gpui::test]
fn the_keyboard_picker_creates_a_foreign_key_without_the_mouse(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();

    harness.window.simulate_keystrokes("f");
    assert!(
        harness.read(|document| document.edit.fk.is_none()),
        "no table is selected, so f says so instead of starting"
    );

    harness.select(1);
    harness.window.simulate_keystrokes("f");
    assert!(harness.read(|document| document.edit.fk.is_some()));

    // Source column: id -> customer_id, locked with Enter.
    harness.window.simulate_keystrokes("down enter");
    // Target column: customers.id is the first candidate.
    harness.window.simulate_keystrokes("enter");

    assert!(harness.read(|document| document.edit.fk.is_none()));
    assert_eq!(harness.pending(), 1);
    assert_eq!(harness.edge_count(), 1);

    harness.window.simulate_keystrokes("f escape");
    assert!(
        harness.read(|document| document.edit.fk.is_none()),
        "Esc cancels the picker"
    );
    assert_eq!(harness.pending(), 1);
}

#[gpui::test]
fn the_keyboard_picker_refuses_a_key_the_designer_refuses(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    harness.select(1);

    // orders.ref (text) -> customers.id (bigint): the types differ.
    harness
        .window
        .simulate_keystrokes("f down down enter enter");

    assert!(
        harness.read(|document| document.edit.fk.is_some()),
        "a refused key keeps the picker open"
    );
    assert_eq!(harness.pending(), 0);
    let message = harness.read(|document| document.fk_tooltip().and_then(|tip| tip.verdict));
    assert!(message.is_some_and(|verdict| !verdict.accepted));
}

#[gpui::test]
fn an_empty_schema_offers_to_create_the_first_table(cx: &mut TestAppContext) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut harness = harness(cx, MutationPolicy::Allowed, FULL, Vec::new());
    let capture = FrameCapture::observe(harness.window);

    let frame = capture.frame(harness.window);
    assert!(
        dbflux_components::accessibility::accessibility_node(
            &frame,
            "schema-edit-create-first-table"
        )
        .is_none(),
        "View mode offers no edit action"
    );

    harness.enter_edit();
    let frame = capture.frame(harness.window);
    assert!(
        dbflux_components::accessibility::accessibility_node(
            &frame,
            "schema-edit-create-first-table"
        )
        .is_some(),
        "Edit mode offers the one action that makes sense"
    );

    harness.window.simulate_keystrokes("n");
    assert_eq!(harness.node_count(), 1);
    assert_eq!(harness.pending(), 1);
}

#[gpui::test]
fn the_diagram_chrome_is_covered_in_every_edit_state(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SCHEMA_DESIGNER;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let menu: Vec<&str> = SchemaVizContextMenuState::build_main_actions(
        true,
        ViewToggles {
            show_types: true,
            show_indexes: false,
        },
    )
    .iter()
    .filter_map(|action| action.coverage_id())
    .collect();
    let coverage = || Coverage::new(SCHEMA_DESIGNER).with_menu_entries(menu.iter().copied());
    let capture = FrameCapture::observe(harness.window);

    let checked = coverage().assert_covered(&capture.frame(harness.window));
    assert!(
        checked.iter().any(|id| id == "schema-viz-mode-edit"),
        "{checked:?}"
    );
    assert!(
        !checked.iter().any(|id| id == "schema-edit-add-table"),
        "View mode draws no edit bar"
    );

    harness.enter_edit();
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    assert!(
        !checked.iter().any(|id| id == "schema-edit-add-column"),
        "Add column is disabled, so it takes no click, until a table is selected"
    );
    harness.select(0);
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    for id in [
        "schema-edit-add-table",
        "schema-edit-add-column",
        "schema-edit-foreign-key",
    ] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }

    harness.window.simulate_keystrokes("n");
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    assert!(
        checked.iter().any(|id| id == "schema-edit-discard"),
        "{checked:?}"
    );

    harness.window.simulate_keystrokes("escape escape shift-d");
    let checked = coverage().assert_covered(&capture.frame(harness.window));
    for id in ["schema-edit-discard-confirm", "schema-edit-discard-cancel"] {
        assert!(
            checked.iter().any(|checked| checked == id),
            "{id} in {checked:?}"
        );
    }
}

#[gpui::test]
fn the_review_button_carries_the_pending_count(cx: &mut TestAppContext) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let capture = FrameCapture::observe(harness.window);
    harness.enter_edit();

    let frame = capture.frame(harness.window);
    assert!(
        dbflux_components::accessibility::accessibility_node(&frame, "schema-edit-review-key")
            .is_none(),
        "nothing pending, no count in the button"
    );

    harness.window.simulate_keystrokes("n");
    assert_eq!(harness.pending(), 1);
    let frame = capture.frame(harness.window);
    let (_, count) = frame
        .nodes()
        .find(|(_, node)| node.id() == "schema-edit-review-key")
        .expect("the count sits inside the Review button");
    assert_eq!(count.content_text(), "1");
    assert!(
        dbflux_components::accessibility::accessibility_node(&frame, "schema-edit-review")
            .is_some()
    );
}

#[gpui::test]
fn table_names_drop_the_schema_when_it_is_the_only_one(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    assert!(!harness.read(|document| document.shows_schema_prefix()));

    harness.window.simulate_keystrokes("n");
    assert!(
        !harness.read(|document| document.shows_schema_prefix()),
        "a new table in the same schema keeps the names bare"
    );
}

#[gpui::test]
fn a_renamed_column_shows_its_whole_new_name_and_the_old_one_gives_way(cx: &mut TestAppContext) {
    use dbflux_core::TableRef;
    use dbflux_schema_viz::designer::DesignOperation;

    let accounts = table(
        "accounts",
        &[
            ("id", "bigint", true),
            ("legacy_email_address", "text", false),
        ],
    );
    let mut harness = harness(cx, MutationPolicy::Allowed, FULL, vec![accounts]);
    harness.enter_edit();
    harness.with(|document, _, cx| {
        document.designer_apply(
            DesignOperation::RenameColumn {
                table: TableRef {
                    schema: None,
                    name: "accounts".to_owned(),
                },
                from: "legacy_email_address".to_owned(),
                to: "email_address".to_owned(),
            },
            None,
            cx,
        );
    });
    harness.window.run_until_parked();

    let row = harness
        .window
        .debug_bounds("schema-col-0-email_address")
        .expect("the renamed column is drawn");
    let name = harness
        .window
        .debug_bounds("schema-col-name-0-email_address")
        .expect("its name is drawn");
    let old = harness
        .window
        .debug_bounds("schema-col-from-0-email_address")
        .expect("its old name is drawn");

    // "email_address" is 13 characters of a monospace font of about 6.6 px.
    assert!(
        name.size.width >= gpui::px(13.0 * 6.0),
        "03: the new name is whole: {name:?}"
    );
    assert!(
        old.right() <= row.right() && old.left() >= name.right(),
        "the old name sits after the new one and inside the row: {old:?} {name:?} {row:?}"
    );
}

#[gpui::test]
fn the_selected_table_in_edit_ends_with_a_dashed_add_column_row(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.select(1);
    harness.window.run_until_parked();
    assert!(
        harness
            .window
            .debug_bounds("schema-node-add-column-1")
            .is_none(),
        "View mode draws no row to add a column"
    );

    harness.enter_edit();
    harness.select(1);
    harness.window.run_until_parked();
    let row = harness
        .window
        .debug_bounds("schema-node-add-column-1")
        .expect("03: the selected node ends with an Add column row");
    let node = harness
        .window
        .debug_bounds("schema-node-1")
        .expect("the node is drawn");
    assert!(
        row.left() >= node.left() && row.right() <= node.right() && row.bottom() <= node.bottom(),
        "the row is inside the node: {row:?} in {node:?}"
    );
    assert!(
        harness
            .window
            .debug_bounds("schema-node-add-column-0")
            .is_none(),
        "only the selected table has it"
    );

    let columns = harness.column_names("orders").len();
    harness
        .window
        .simulate_click(row.center(), gpui::Modifiers::none());
    harness.window.run_until_parked();
    assert_eq!(
        harness.column_names("orders").len(),
        columns + 1,
        "a click on the row is the `a` key"
    );
}
