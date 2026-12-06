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
fn edit_structure_opens_the_focused_diagram_once(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    emit(&opened, window, edit_structure(&opened));
    assert_eq!(tab_count(&opened, window), 1);
    let tab = tab_for(&opened, window, &focused_key(&opened)).expect("the focused diagram tab");
    assert_eq!(active_tab(&opened, window), Some(tab));
    assert!(window.update(|_, cx| schema_viz_document(tab, cx).is_some()));

    emit(&opened, window, edit_structure(&opened));
    assert_eq!(tab_count(&opened, window), 1, "the same tab is reused");
    assert_eq!(active_tab(&opened, window), Some(tab));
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
fn edit_structure_opens_its_own_diagram_when_the_open_one_failed_to_load(cx: &mut TestAppContext) {
    let (opened, window) = open_workspace(cx);

    // The fake driver lists no schema for the database, so the global diagram
    // settles in its error state and shows no table.
    emit(&opened, window, design_schema(&opened));
    emit(&opened, window, edit_structure(&opened));

    assert_eq!(tab_count(&opened, window), 2);
    assert!(tab_for(&opened, window, &focused_key(&opened)).is_some());
}
