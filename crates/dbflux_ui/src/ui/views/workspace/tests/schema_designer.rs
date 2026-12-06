//! The sidebar's "Edit structure…" and "Design schema…" entries open the schema
//! diagram in Edit mode, reusing a diagram tab that already shows what they
//! name instead of opening a second one.

use super::new_workspace_with;
use crate::ui::document::{DocumentId, DocumentKey};
use crate::ui::views::workspace::Workspace;
use dbflux_core::{
    ConnectedProfile, ConnectionProfile, DatabaseInfo, DbConfig, DbKind, DbSchemaInfo,
    MutationPolicy, RelationalSchema, SchemaSnapshot, TableInfo,
};
use dbflux_test_support::fake_driver::{FakeDriver, FakeTableDetails};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_document::schema_viz::schema_viz_document;
use dbflux_ui_sidebar::SidebarEvent;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

const DATABASE: &str = "shop";

struct Opened {
    workspace: Entity<Workspace>,
    profile_id: uuid::Uuid,
}

fn orders_table() -> TableInfo {
    TableInfo {
        name: "orders".to_owned(),
        schema: Some("public".to_owned()),
        columns: Some(Vec::new()),
        indexes: None,
        foreign_keys: Some(Vec::new()),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: dbflux_core::CollectionPresentation::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn open_workspace(cx: &mut TestAppContext) -> (Opened, &mut VisualTestContext) {
    let snapshot = SchemaSnapshot::relational(RelationalSchema {
        databases: vec![DatabaseInfo {
            name: DATABASE.to_owned(),
            is_current: true,
        }],
        current_database: Some(DATABASE.to_owned()),
        schemas: vec![DbSchemaInfo {
            name: "public".to_owned(),
            tables: vec![orders_table()],
            views: Vec::new(),
            custom_types: None,
        }],
        tables: Vec::new(),
        views: Vec::new(),
    });
    let driver = FakeDriver::new(DbKind::SQLite)
        .with_schema(snapshot)
        .with_table_details("orders", FakeTableDetails::Info(Box::new(orders_table())));
    let profile = ConnectionProfile::new(
        "shop-db",
        DbConfig::SQLite {
            path: std::path::PathBuf::from(":memory:"),
            connection_id: None,
        },
    );
    let profile_id = profile.id;
    let connection = driver.connect_arc(&profile).expect("fake connection");

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime =
                dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    cx.update(|cx| {
        app_state.update(cx, |state, _| {
            state.connections_mut().insert(
                profile_id,
                ConnectedProfile {
                    profile,
                    connection,
                    schema: None,
                    mutation_policy: MutationPolicy::default(),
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

    let (workspace, _, window) = new_workspace_with(cx, app_state);
    window.simulate_resize(gpui::size(gpui::px(1500.0), gpui::px(1000.0)));
    window.run_until_parked();
    (
        Opened {
            workspace,
            profile_id,
        },
        window,
    )
}

fn emit(opened: &Opened, window: &mut VisualTestContext, event: SidebarEvent) {
    window.update(|_, cx| {
        let sidebar = opened.workspace.read(cx).sidebar.clone();
        sidebar.update(cx, |_, cx| cx.emit(event));
    });
    window.run_until_parked();
}

fn edit_structure(opened: &Opened) -> SidebarEvent {
    SidebarEvent::EditTableStructure {
        profile_id: opened.profile_id,
        database: Some(DATABASE.to_owned()),
        schema: "public".to_owned(),
        table: "orders".to_owned(),
    }
}

fn design_schema(opened: &Opened) -> SidebarEvent {
    SidebarEvent::DesignSchema {
        profile_id: opened.profile_id,
        database: DATABASE.to_owned(),
    }
}

fn focused_key(opened: &Opened) -> DocumentKey {
    DocumentKey::SchemaViz {
        profile_id: opened.profile_id,
        database: Some(DATABASE.to_owned()),
        schema: Some("public".to_owned()),
        table: Some("orders".to_owned()),
    }
}

fn global_key(opened: &Opened) -> DocumentKey {
    DocumentKey::SchemaViz {
        profile_id: opened.profile_id,
        database: Some(DATABASE.to_owned()),
        schema: None,
        table: None,
    }
}

fn tab_count(opened: &Opened, window: &mut VisualTestContext) -> usize {
    window.update(|_, cx| {
        opened
            .workspace
            .read(cx)
            .tab_manager
            .read(cx)
            .documents()
            .len()
    })
}

fn tab_for(
    opened: &Opened,
    window: &mut VisualTestContext,
    key: &DocumentKey,
) -> Option<DocumentId> {
    window.update(|_, cx| {
        opened
            .workspace
            .read(cx)
            .tab_manager
            .read(cx)
            .find_by_key(key, cx)
    })
}

fn active_tab(opened: &Opened, window: &mut VisualTestContext) -> Option<DocumentId> {
    window.update(|_, cx| opened.workspace.read(cx).tab_manager.read(cx).active_id())
}

#[gpui::test]
fn edit_structure_opens_the_global_diagram_of_the_schema_once(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    emit(&opened, window, edit_structure(&opened));
    assert_eq!(tab_count(&opened, window), 1);
    let tab = tab_for(&opened, window, &global_key(&opened)).expect("the global diagram tab");
    assert_eq!(
        tab_for(&opened, window, &focused_key(&opened)),
        None,
        "a table never gets a designer of its own"
    );
    assert_eq!(active_tab(&opened, window), Some(tab));
    assert!(window.update(|_, cx| schema_viz_document(tab, cx).is_some()));

    emit(&opened, window, edit_structure(&opened));
    assert_eq!(tab_count(&opened, window), 1, "the same tab is reused");
    assert_eq!(active_tab(&opened, window), Some(tab));
}

#[gpui::test]
fn edit_structure_and_design_schema_share_one_designer_tab(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    emit(&opened, window, design_schema(&opened));
    let tab = tab_for(&opened, window, &global_key(&opened)).expect("the global diagram tab");
    emit(&opened, window, edit_structure(&opened));

    assert_eq!(tab_count(&opened, window), 1, "one changeset per schema");
    assert_eq!(active_tab(&opened, window), Some(tab));
}

#[gpui::test]
fn edit_structure_without_a_database_uses_the_schema_as_the_database(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    emit(
        &opened,
        window,
        SidebarEvent::EditTableStructure {
            profile_id: opened.profile_id,
            database: None,
            schema: DATABASE.to_owned(),
            table: "orders".to_owned(),
        },
    );

    assert_eq!(tab_count(&opened, window), 1);
    assert!(tab_for(&opened, window, &global_key(&opened)).is_some());
}

#[gpui::test]
fn an_open_focused_diagram_stays_view_only_and_refuses_edit(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    emit(
        &opened,
        window,
        SidebarEvent::OpenSchemaViz {
            profile_id: opened.profile_id,
            database: Some(DATABASE.to_owned()),
            schema: Some("public".to_owned()),
            table: "orders".to_owned(),
        },
    );
    let focused = tab_for(&opened, window, &focused_key(&opened)).expect("the focused tab");

    emit(&opened, window, edit_structure(&opened));

    assert_eq!(tab_count(&opened, window), 2, "the focused tab stays");
    let global = tab_for(&opened, window, &global_key(&opened)).expect("the global tab");
    assert_eq!(active_tab(&opened, window), Some(global));
    window.update(|_, cx| {
        let document = schema_viz_document(focused, cx).expect("the focused diagram");
        document.update(cx, |document, cx| document.open_in_edit(None, cx));
        assert!(
            !document.read(cx).editing(),
            "a focused diagram does not keep a changeset of its own"
        );
    });
}

#[gpui::test]
fn design_schema_opens_the_global_diagram_once(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    emit(&opened, window, design_schema(&opened));
    assert_eq!(tab_count(&opened, window), 1);
    let tab = tab_for(&opened, window, &global_key(&opened)).expect("the global diagram tab");

    emit(&opened, window, design_schema(&opened));
    assert_eq!(tab_count(&opened, window), 1, "the same tab is reused");
    assert_eq!(active_tab(&opened, window), Some(tab));
}

#[gpui::test]
fn edit_structure_reuses_a_global_diagram_that_is_still_loading(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    window.update(|_, cx| {
        let sidebar = opened.workspace.read(cx).sidebar.clone();
        sidebar.update(cx, |_, cx| cx.emit(design_schema(&opened)));
        sidebar.update(cx, |_, cx| cx.emit(edit_structure(&opened)));
    });
    window.run_until_parked();

    assert_eq!(tab_count(&opened, window), 1, "no second diagram");
    assert_eq!(tab_for(&opened, window, &focused_key(&opened)), None);
    let global = tab_for(&opened, window, &global_key(&opened)).expect("global tab");
    assert_eq!(active_tab(&opened, window), Some(global));
}

#[gpui::test]
fn edit_structure_stays_on_the_global_diagram_even_when_it_failed_to_load(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    // The fake driver lists no schema for the database, so the global diagram
    // settles in its error state and shows no table.
    emit(&opened, window, design_schema(&opened));
    emit(&opened, window, edit_structure(&opened));

    assert_eq!(tab_count(&opened, window), 1, "no second designer");
    assert_eq!(tab_for(&opened, window, &focused_key(&opened)), None);
}

fn palette_action_ids(opened: &Opened, window: &mut VisualTestContext) -> Vec<&'static str> {
    use crate::ui::overlays::command_palette::PaletteItem;

    window.update(|_, cx| {
        opened.workspace.update(cx, |workspace, cx| {
            workspace
                .build_palette_items(cx)
                .into_iter()
                .filter_map(|item| match item {
                    PaletteItem::Action { id, .. } => Some(id),
                    _ => None,
                })
                .collect()
        })
    })
}

#[gpui::test]
fn the_palette_hides_the_diagram_entries_without_a_diagram(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    let ids = palette_action_ids(&opened, window);
    for id in [
        "schema_toggle_edit",
        "schema_find_table",
        "schema_add_table",
        "schema_add_column",
        "schema_foreign_key",
        "schema_rename_table",
        "schema_review_changes",
        "schema_apply_changes",
        "schema_discard_changes",
    ] {
        assert!(!ids.contains(&id), "{id} needs an active diagram");
    }
    assert!(ids.contains(&"new_query_tab"), "other commands stay");
}

#[gpui::test]
fn design_schema_targets_the_connection_of_the_open_diagram(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);
    assert_eq!(
        window.update(|_, cx| opened.workspace.read(cx).schema_design_candidate(cx)),
        None,
        "no diagram and no connected schema to design"
    );

    emit(&opened, window, design_schema(&opened));
    assert_eq!(
        window.update(|_, cx| opened.workspace.read(cx).schema_design_candidate(cx)),
        Some((opened.profile_id, DATABASE.to_owned()))
    );
}

#[gpui::test]
fn the_palette_hides_design_schema_on_a_connection_that_cannot_be_edited(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);
    emit(&opened, window, design_schema(&opened));

    // The fake connection generates no DDL, so the same rule the sidebar
    // and the Edit switch apply refuses it.
    assert!(!palette_action_ids(&opened, window).contains(&"schema_design"));
}

fn schema_loaded(opened: &Opened, window: &mut VisualTestContext) -> bool {
    window.update(|_, cx| {
        opened
            .workspace
            .read(cx)
            .app_state
            .read(cx)
            .connections()
            .get(&opened.profile_id)
            .is_some_and(|connected| connected.schema.is_some())
    })
}

fn announce_schema_change(opened: &Opened, window: &mut VisualTestContext) {
    emit(opened, window, design_schema(opened));
    let tab = tab_for(opened, window, &global_key(opened)).expect("the designer tab");
    window.update(|_, cx| {
        let document = schema_viz_document(tab, cx).expect("the designer document");
        document.update(cx, |_, cx| {
            cx.emit(dbflux_ui_document::DocumentEvent::SchemaChanged {
                profile_id: opened.profile_id,
                database: Some(DATABASE.to_owned()),
            });
        });
    });
    window.run_until_parked();
}

#[gpui::test]
fn a_schema_change_announced_by_a_designer_reloads_the_connection_schema(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);
    window.update(|_, cx| {
        let app_state = opened.workspace.read(cx).app_state.clone();
        app_state.update(cx, |state, _| {
            if let Some(connected) = state.connections_mut().get_mut(&opened.profile_id) {
                connected.schema = None;
            }
        });
    });
    let loaded_before = schema_loaded(&opened, window);

    announce_schema_change(&opened, window);

    assert!(!loaded_before, "the listing starts stale");
    assert!(
        schema_loaded(&opened, window),
        "the sidebar and the palette read the reloaded schema, not a manual refresh"
    );
}

#[gpui::test]
fn a_schema_change_for_a_connection_that_is_gone_is_ignored(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);
    emit(&opened, window, design_schema(&opened));
    let tab = tab_for(&opened, window, &global_key(&opened)).expect("the designer tab");
    window.update(|_, cx| {
        let app_state = opened.workspace.read(cx).app_state.clone();
        app_state.update(cx, |state, _| {
            state.connections_mut().remove(&opened.profile_id);
        });
        let document = schema_viz_document(tab, cx).expect("the designer document");
        document.update(cx, |_, cx| {
            cx.emit(dbflux_ui_document::DocumentEvent::SchemaChanged {
                profile_id: opened.profile_id,
                database: None,
            });
        });
    });
    window.run_until_parked();

    assert!(!schema_loaded(&opened, window));
}
