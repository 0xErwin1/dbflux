//! The environment safety rules on key-value writes: a refused write reports
//! the rule and goes no further, a warned or unruled one goes on to the
//! connection step. The document has no connection, so a write that goes on
//! ends in its "connection is no longer active" error.

use crate::key_value::new_key_modal::{NewKeyCreatedEvent, NewKeyType, NewKeyValue};
use crate::key_value::{KeyValueDocument, PendingKeyDelete};
use dbflux_core::{
    ConnectionEnvironment, ConnectionProfile, DbConfig, EnvironmentCatalog, EnvironmentRef,
    EnvironmentRule, KeyEntry,
};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

fn open(
    cx: &mut TestAppContext,
    rule: EnvironmentRule,
) -> (Entity<KeyValueDocument>, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let mut profile = ConnectionProfile::new(
        "redis",
        DbConfig::SQLite {
            path: std::path::PathBuf::from(":memory:"),
            connection_id: None,
        },
    );
    profile.environment = Some(ConnectionEnvironment::Production);
    let profile_id = profile.id;

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime =
                dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    cx.update(|cx| {
        app_state.update(cx, |app, _| {
            let mut catalog = EnvironmentCatalog::default();
            catalog.set_rule(
                EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                rule,
            );
            app.set_environment_catalog(catalog);
            app.profiles_mut().push(profile);
        })
    });

    cx.add_window_view(move |window, cx| {
        KeyValueDocument::new(profile_id, "0".to_string(), app_state, window, cx)
    })
}

fn create_key(window: &mut VisualTestContext, document: &Entity<KeyValueDocument>) {
    window.update(|_, cx| {
        document.update(cx, |document, cx| {
            document.last_error = None;
            document.handle_new_key_created(
                NewKeyCreatedEvent {
                    key_name: "session:1".to_string(),
                    key_type: NewKeyType::String,
                    ttl: None,
                    value: NewKeyValue::Simple("on".to_string()),
                },
                cx,
            )
        })
    });
    window.run_until_parked();
}

fn delete_key(window: &mut VisualTestContext, document: &Entity<KeyValueDocument>) {
    window.update(|_, cx| {
        document.update(cx, |document, cx| {
            document.keys = vec![KeyEntry::new("session:1")];
            document.rebuild_key_rows();
            document.pending_key_delete = Some(PendingKeyDelete {
                key: "session:1".to_string(),
                index: 0,
            });
            document.confirm_delete_key(cx)
        })
    });
    window.run_until_parked();
}

fn last_toast(window: &mut VisualTestContext) -> Option<String> {
    window.update(|_, cx| cx.global::<ToastGlobal>().host.read(cx).last_toast_title())
}

fn went_on(window: &mut VisualTestContext, document: &Entity<KeyValueDocument>) -> bool {
    window.update(|_, cx| document.read(cx).last_error.is_some())
}

fn refused_with(window: &mut VisualTestContext) -> bool {
    last_toast(window) == Some(dbflux_i18n::t!("environment_safety.not_run_title"))
}

#[gpui::test]
fn a_read_only_environment_refuses_a_key_write(cx: &mut TestAppContext) {
    let (document, window) = open(cx, EnvironmentRule::ReadOnly);

    create_key(window, &document);

    assert!(refused_with(window));
    assert!(
        !went_on(window, &document),
        "nothing reaches the connection"
    );
}

#[gpui::test]
fn a_destructive_block_refuses_a_key_delete_but_not_a_write(cx: &mut TestAppContext) {
    let (document, window) = open(cx, EnvironmentRule::BlockDestructive);

    delete_key(window, &document);
    assert!(refused_with(window));

    create_key(window, &document);
    assert!(went_on(window, &document), "a plain write still goes on");
}

#[gpui::test]
fn a_typed_confirmation_environment_refuses_a_key_write_that_shows_no_dialog(
    cx: &mut TestAppContext,
) {
    let (document, window) = open(cx, EnvironmentRule::TypedConfirmation);

    delete_key(window, &document);

    assert_eq!(
        last_toast(window),
        Some(dbflux_i18n::t!("environment_safety.not_run_title"))
    );
    create_key(window, &document);
    assert!(!went_on(window, &document));
}

#[gpui::test]
fn an_approval_environment_refuses_a_key_write_because_it_has_no_approval_path(
    cx: &mut TestAppContext,
) {
    let (document, window) = open(cx, EnvironmentRule::RequireApproval);

    create_key(window, &document);

    assert!(refused_with(window));
    assert!(!went_on(window, &document));
}

#[gpui::test]
fn a_warn_only_environment_lets_a_key_write_go_on(cx: &mut TestAppContext) {
    let (document, window) = open(cx, EnvironmentRule::WarnOnly);

    create_key(window, &document);

    assert!(!refused_with(window));
    assert!(went_on(window, &document));
}

#[gpui::test]
fn an_environment_without_a_rule_leaves_key_writes_as_they_were(cx: &mut TestAppContext) {
    let (document, window) = open(cx, EnvironmentRule::None);

    create_key(window, &document);
    assert!(went_on(window, &document));

    delete_key(window, &document);
    assert_eq!(last_toast(window), None, "no rule, no message");
}
