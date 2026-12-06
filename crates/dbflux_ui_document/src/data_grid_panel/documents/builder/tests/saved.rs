//! The saved-queries paths of the document builder rail: every repository
//! call runs on the background executor and the grid applies the results.

use std::cell::RefCell;
use std::rc::Rc;

use dbflux_audit::query::AuditQueryFilter;
use dbflux_core::{DatabaseCategory, DocumentQueryMode, DocumentQuerySpec};
use dbflux_storage::repositories::audit::AuditEventDto;
use dbflux_storage::test_support;
use dbflux_storage::{DocumentQueryScope, SavedDocumentQuerySummary};
use dbflux_ui_base::app_state_entity::{AppStateGlobal, UserErrorReported};
use dbflux_ui_base::{AppStateEntity, saved_document_queries};
use gpui::{Entity, TestAppContext, VisualTestContext};

use super::{
    StubDocumentConnection, builder, builder_features, collection_panel, open_builder,
    set_query_name, set_slot_texts,
};
use crate::data_grid_panel::DataGridPanel;
use crate::document_builder::{DocumentBuilderEvent, DocumentBuilderPanel};

type Panel = Entity<DataGridPanel>;
type Rail = Entity<DocumentBuilderPanel>;
type ReportedErrors = Rc<RefCell<Vec<(String, Option<String>)>>>;

fn rail_panel(cx: &mut TestAppContext) -> (Panel, &mut VisualTestContext, Rail) {
    let (panel, window) = collection_panel(
        cx,
        StubDocumentConnection::new(DatabaseCategory::Document, builder_features(), true),
    );
    set_slot_texts(&panel, window, r#"{ age: { $gt: 30 } }"#, "");
    open_builder(&panel, window);
    let rail = builder(&panel, window);

    (panel, window, rail)
}

fn app_state(panel: &Panel, window: &mut VisualTestContext) -> Entity<AppStateEntity> {
    window.update(|_, cx| panel.read(cx).app_state.clone())
}

fn scope(panel: &Panel, window: &mut VisualTestContext) -> DocumentQueryScope {
    window.update(|_, cx| {
        panel
            .read(cx)
            .document_query_scope()
            .expect("a collection tab")
    })
}

fn spec(limit: u64) -> DocumentQuerySpec {
    DocumentQuerySpec {
        limit: Some(limit),
        ..DocumentQuerySpec::default()
    }
}

fn seed(
    panel: &Panel,
    window: &mut VisualTestContext,
    name: &str,
    spec: &DocumentQuerySpec,
) -> SavedDocumentQuerySummary {
    let scope = scope(panel, window);
    let state = app_state(panel, window);
    let repo = window.update(|_, cx| state.read(cx).saved_document_queries.repo());

    repo.upsert_by_name(&scope, name, spec).expect("seed")
}

fn fresh(panel: &Panel, window: &mut VisualTestContext) -> Vec<SavedDocumentQuerySummary> {
    let scope = scope(panel, window);
    let state = app_state(panel, window);
    let repo = window.update(|_, cx| state.read(cx).saved_document_queries.repo());

    repo.list_for_scope(&scope).expect("repository list")
}

fn cached(panel: &Panel, window: &mut VisualTestContext) -> Vec<SavedDocumentQuerySummary> {
    let scope = scope(panel, window);
    let state = app_state(panel, window);

    window.update(|_, cx| state.read(cx).saved_document_queries.cached(&scope))
}

fn rail_names(rail: &Rail, window: &mut VisualTestContext) -> Vec<String> {
    window.update(|_, cx| {
        rail.read(cx)
            .saved_queries()
            .iter()
            .map(|entry| entry.name.clone())
            .collect()
    })
}

fn loaded_id(rail: &Rail, window: &mut VisualTestContext) -> Option<String> {
    window.update(|_, cx| rail.read(cx).loaded_id().map(str::to_string))
}

fn clear_rail_list(rail: &Rail, window: &mut VisualTestContext) {
    window.update(|_, cx| rail.update(cx, |rail, cx| rail.set_saved_queries(vec![], cx)));
}

fn request_save(rail: &Rail, window: &mut VisualTestContext, name: &str) {
    set_query_name(rail, window, name);
    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_save(cx)));
}

fn audit_events(panel: &Panel, window: &mut VisualTestContext) -> Vec<AuditEventDto> {
    let state = app_state(panel, window);
    let mut events = window.update(|_, cx| {
        state
            .read(cx)
            .audit_service()
            .query_extended(&AuditQueryFilter::default())
            .expect("audit query")
    });
    events.retain(|event| event.object_type.as_deref() == Some("saved_document_query"));
    events.sort_by_key(|event| event.id);

    events
}

fn actions(events: &[AuditEventDto]) -> Vec<&str> {
    events
        .iter()
        .map(|event| event.action.as_deref().unwrap_or_default())
        .collect()
}

fn break_table(panel: &Panel, window: &mut VisualTestContext) {
    let state = app_state(panel, window);
    window.update(|_, cx| {
        test_support::execute_batch(
            state.read(cx).storage_runtime(),
            "ALTER TABLE qry_saved_document_queries RENAME TO qry_saved_document_queries_gone",
        )
        .expect("break the table");
    });
}

/// Routes `report_error` to the app state and collects what it reports, as
/// `(summary, cause)`.
fn collect_errors(panel: &Panel, window: &mut VisualTestContext) -> ReportedErrors {
    let state = app_state(panel, window);
    let errors: ReportedErrors = Rc::default();
    let sink = errors.clone();
    let owner = state.clone();

    window.update(|_, cx| {
        cx.set_global(AppStateGlobal {
            entity: state.clone(),
        });
        cx.subscribe(&state, move |_, event: &UserErrorReported, cx| {
            let notification = owner
                .read(cx)
                .notifications
                .error(event.correlation_id)
                .expect("a recorded error");
            sink.borrow_mut()
                .push((notification.summary.clone(), notification.cause.clone()));
        })
        .detach();
    });

    errors
}

// ---- the saved list --------------------------------------------------------

#[gpui::test]
fn the_rail_list_is_sent_again_when_the_warm_up_lands(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    seed(&panel, window, "adults", &spec(10));
    seed(&panel, window, "minors", &spec(5));
    let errors = collect_errors(&panel, window);
    let state = app_state(&panel, window);

    window.update(|_, cx| rail.update(cx, |rail, cx| rail.toggle_saved_menu(cx)));
    window.run_until_parked();
    assert!(
        rail_names(&rail, window).is_empty(),
        "cold: empty, no error"
    );

    window.update(|_, cx| saved_document_queries::warm(&state, cx));
    assert!(rail_names(&rail, window).is_empty());
    window.run_until_parked();

    let expected: Vec<String> = fresh(&panel, window)
        .into_iter()
        .map(|row| row.name)
        .collect();
    assert_eq!(expected.len(), 2);
    assert_eq!(rail_names(&rail, window), expected);
    assert!(errors.borrow().is_empty());
}

#[gpui::test]
fn the_rail_list_is_sent_again_after_a_save_and_a_delete(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);

    request_save(&rail, window, "adults");
    window.run_until_parked();
    assert_eq!(rail_names(&rail, window), ["adults"], "sent after the save");

    clear_rail_list(&rail, window);
    let id = fresh(&panel, window)[0].id.clone();
    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_delete_saved(&id, cx)));
    window.run_until_parked();

    assert!(rail_names(&rail, window).is_empty());
    assert!(fresh(&panel, window).is_empty());
    assert!(cached(&panel, window).is_empty());

    seed(&panel, window, "kept", &spec(1));
    window.update(|_, cx| {
        rail.update(cx, |rail, cx| rail.request_delete_saved("missing", cx));
    });
    window.run_until_parked();
    assert_eq!(
        rail_names(&rail, window),
        ["kept"],
        "an Ok(false) delete still sends the list, read fresh after it"
    );
}

// ---- save ------------------------------------------------------------------

#[gpui::test]
fn a_save_is_stored_marked_listed_and_audited_once_the_executor_runs(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let errors = collect_errors(&panel, window);

    request_save(&rail, window, "  adults ");

    assert!(fresh(&panel, window).is_empty(), "nothing stored yet");
    assert_eq!(loaded_id(&rail, window), None);
    assert!(audit_events(&panel, window).is_empty());

    window.run_until_parked();

    let stored = fresh(&panel, window);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].name, "adults");
    assert_eq!(stored[0].mode, DocumentQueryMode::Find);
    assert_eq!(cached(&panel, window), stored, "cache equals a fresh read");
    assert_eq!(loaded_id(&rail, window), Some(stored[0].id.clone()));
    assert_eq!(rail_names(&rail, window), ["adults"]);

    let events = audit_events(&panel, window);
    assert_eq!(actions(&events), ["config_create"]);
    let event = &events[0];
    assert_eq!(event.category.as_deref(), Some("config"));
    assert_eq!(
        event.summary.as_deref(),
        Some("Saved document query \"adults\"")
    );
    assert_eq!(event.object_id.as_deref(), Some(stored[0].id.as_str()));
    assert_eq!(
        event.connection_id.as_deref(),
        Some(scope(&panel, window).profile_id.as_str())
    );
    assert_eq!(event.database_name.as_deref(), Some("shop"));
    assert_eq!(event.driver_id.as_deref(), Some("stub-documents"));
    assert_eq!(
        event.details_json.as_deref(),
        Some(r#"{"collection":"orders"}"#)
    );
    assert!(errors.borrow().is_empty());
}

#[gpui::test]
fn saving_an_existing_name_audits_an_update(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let existing = seed(&panel, window, "adults", &spec(1));

    request_save(&rail, window, "adults");
    window.run_until_parked();

    let events = audit_events(&panel, window);
    assert_eq!(actions(&events), ["config_update"]);
    assert_eq!(events[0].object_id.as_deref(), Some(existing.id.as_str()));
    assert_eq!(fresh(&panel, window).len(), 1);
    assert_eq!(loaded_id(&rail, window), Some(existing.id));
}

#[gpui::test]
fn two_saves_of_a_new_name_audit_one_create_and_one_update(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);

    request_save(&rail, window, "adults");
    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_save(cx)));
    window.run_until_parked();

    assert_eq!(
        actions(&audit_events(&panel, window)),
        ["config_create", "config_update"]
    );
    assert_eq!(fresh(&panel, window).len(), 1);
    assert_eq!(cached(&panel, window), fresh(&panel, window));
}

#[gpui::test]
fn a_blank_name_reports_the_same_error_and_requests_nothing(cx: &mut TestAppContext) {
    let (panel, window, _rail) = rail_panel(cx);
    let errors = collect_errors(&panel, window);
    break_table(&panel, window);

    window.update(|window, cx| {
        panel.update(cx, |grid, cx| {
            grid.handle_document_builder_event(
                &DocumentBuilderEvent::SaveRequested {
                    name: "   ".to_string(),
                    spec: Box::new(spec(1)),
                },
                window,
                cx,
            );
        });
    });
    window.run_until_parked();

    assert_eq!(
        *errors.borrow(),
        [(
            dbflux_i18n::t!("document.collection.builder.saved.error.save_failed"),
            Some("storage data error: a saved document query needs a name".to_string()),
        )]
    );
    assert!(audit_events(&panel, window).is_empty());
}

#[gpui::test]
fn a_failed_save_reports_the_repository_error_and_audits_nothing(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let errors = collect_errors(&panel, window);
    break_table(&panel, window);

    request_save(&rail, window, "adults");
    window.run_until_parked();

    let errors = errors.borrow();
    assert_eq!(errors.len(), 1);
    assert_eq!(
        errors[0].0,
        dbflux_i18n::t!("document.collection.builder.saved.error.save_failed")
    );
    assert!(errors[0].1.is_some());
    assert!(audit_events(&panel, window).is_empty());
    assert_eq!(loaded_id(&rail, window), None);
}

#[gpui::test]
fn a_save_in_flight_survives_the_panel_being_dropped(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let state = app_state(&panel, window);
    let scope = scope(&panel, window);

    request_save(&rail, window, "adults");
    let weak = panel.downgrade();
    drop(rail);
    drop(panel);
    window.run_until_parked();
    assert!(weak.upgrade().is_none(), "the panel is gone");

    let repo = window.update(|_, cx| state.read(cx).saved_document_queries.repo());
    let stored = repo.list_for_scope(&scope).expect("list");
    assert_eq!(stored.len(), 1);
    assert_eq!(
        window.update(|_, cx| state.read(cx).saved_document_queries.cached(&scope)),
        stored
    );

    let events = window.update(|_, cx| {
        state
            .read(cx)
            .audit_service()
            .query_extended(&AuditQueryFilter::default())
            .expect("audit query")
    });
    let saved: Vec<_> = events
        .iter()
        .filter(|event| event.object_type.as_deref() == Some("saved_document_query"))
        .collect();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[0].action.as_deref(), Some("config_create"));
}

// ---- delete ----------------------------------------------------------------

#[gpui::test]
fn a_delete_audits_only_a_row_that_existed(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let existing = seed(&panel, window, "adults", &spec(1));

    window.update(|_, cx| {
        rail.update(cx, |rail, cx| rail.request_delete_saved("missing", cx));
    });
    window.run_until_parked();
    assert!(
        audit_events(&panel, window).is_empty(),
        "Ok(false): no event"
    );
    assert_eq!(fresh(&panel, window).len(), 1);

    window.update(|_, cx| {
        rail.update(cx, |rail, cx| rail.request_delete_saved(&existing.id, cx));
    });
    assert_eq!(fresh(&panel, window).len(), 1, "nothing deleted yet");
    window.run_until_parked();

    let events = audit_events(&panel, window);
    assert_eq!(actions(&events), ["config_delete"]);
    assert_eq!(events[0].object_id.as_deref(), Some(existing.id.as_str()));
    assert_eq!(
        events[0].summary.as_deref(),
        Some("Deleted a saved document query")
    );
    assert!(fresh(&panel, window).is_empty());
}

#[gpui::test]
fn a_failed_delete_reports_the_repository_error(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let errors = collect_errors(&panel, window);
    break_table(&panel, window);

    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_delete_saved("any", cx)));
    window.run_until_parked();

    let errors = errors.borrow();
    assert_eq!(errors.len(), 1);
    assert_eq!(
        errors[0].0,
        dbflux_i18n::t!("document.collection.builder.saved.error.delete_failed")
    );
    assert!(audit_events(&panel, window).is_empty());
}

// ---- open ------------------------------------------------------------------

#[gpui::test]
fn an_open_reads_on_the_executor_then_loads_the_rail(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let saved = seed(&panel, window, "limited", &spec(7));

    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_open_saved(&saved.id, cx)));
    assert_eq!(
        loaded_id(&rail, window),
        None,
        "nothing before the executor"
    );
    window.run_until_parked();

    assert_eq!(loaded_id(&rail, window), Some(saved.id));
    window.update(|_, cx| assert_eq!(rail.read(cx).query_name(cx), "limited"));
}

#[gpui::test]
fn opening_a_missing_query_reports_not_found_and_sends_the_list(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let errors = collect_errors(&panel, window);
    request_save(&rail, window, "adults");
    window.run_until_parked();
    clear_rail_list(&rail, window);

    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_open_saved("missing", cx)));
    window.run_until_parked();

    assert_eq!(
        *errors.borrow(),
        [(
            dbflux_i18n::t!("document.collection.builder.saved.error.not_found"),
            None
        )]
    );
    assert_eq!(
        rail_names(&rail, window),
        ["adults"],
        "the list is sent again"
    );
}

#[gpui::test]
fn a_storage_error_on_open_is_reported_and_changes_nothing(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let errors = collect_errors(&panel, window);
    let before = loaded_id(&rail, window);
    break_table(&panel, window);

    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_open_saved("any", cx)));
    window.run_until_parked();

    let errors = errors.borrow();
    assert_eq!(errors.len(), 1);
    assert_eq!(
        errors[0].0,
        dbflux_i18n::t!("document.collection.builder.saved.error.open_failed")
    );
    assert!(errors[0].1.is_some());
    assert_eq!(loaded_id(&rail, window), before);
}

#[gpui::test]
fn the_last_open_requested_is_the_only_one_applied(cx: &mut TestAppContext) {
    let (panel, window, rail) = rail_panel(cx);
    let first = seed(&panel, window, "first", &spec(1));
    let second = seed(&panel, window, "second", &spec(2));
    let applied = Rc::new(RefCell::new(0));
    let counter = applied.clone();
    window.update(|_, cx| {
        cx.subscribe(&rail, move |_, event: &DocumentBuilderEvent, _| {
            if matches!(event, DocumentBuilderEvent::ModeChanged) {
                *counter.borrow_mut() += 1;
            }
        })
        .detach();
    });

    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_open_saved(&first.id, cx)));
    window.update(|_, cx| rail.update(cx, |rail, cx| rail.request_open_saved(&second.id, cx)));
    window.run_until_parked();

    assert_eq!(loaded_id(&rail, window), Some(second.id));
    assert_eq!(
        *applied.borrow(),
        1,
        "the older read never reached the rail"
    );
}
