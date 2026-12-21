use super::*;

#[test]
fn new_defaults_to_error_severity() {
    let err = UserFacingError::new(ErrorKind::Driver, "something failed");
    assert_eq!(err.severity, EventSeverity::Error);
    assert_eq!(err.kind, ErrorKind::Driver);
    assert_eq!(err.summary, "something failed");
    assert!(err.cause.is_none());
    assert!(err.suggested_action.is_none());
}

#[test]
fn with_correlation_id_overrides_generated_uuid() {
    let known = Uuid::nil();
    let err = UserFacingError::new(ErrorKind::Storage, "io error").with_correlation_id(known);
    assert_eq!(err.correlation_id, known);
}

#[test]
fn with_severity_round_trips() {
    let err =
        UserFacingError::new(ErrorKind::User, "mild problem").with_severity(EventSeverity::Warn);
    assert_eq!(err.severity, EventSeverity::Warn);
}

#[test]
fn from_formatted_sets_driver_kind_and_populates_cause() {
    let fe = FormattedError::new("connection refused")
        .with_detail("no route to host")
        .with_code("08006");
    let err = UserFacingError::from_formatted(ErrorKind::Driver, fe);
    assert_eq!(err.kind, ErrorKind::Driver);
    assert_eq!(err.summary, "connection refused");
    assert!(
        err.cause.is_some(),
        "cause must be populated from detail/code"
    );
}

#[test]
fn from_formatted_no_extras_has_no_cause() {
    let fe = FormattedError::new("simple error");
    let err = UserFacingError::from_formatted(ErrorKind::Network, fe);
    assert!(
        err.cause.is_none(),
        "cause must be None when no detail/hint/code"
    );
}

/// Collects the string fields of every event emitted while it is the
/// default subscriber.
#[derive(Default)]
struct FieldCapture {
    fields: std::sync::Mutex<std::collections::BTreeMap<String, String>>,
}

impl tracing::field::Visit for &FieldCapture {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if let Ok(mut fields) = self.fields.lock() {
            fields.insert(field.name().to_owned(), value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if let Ok(mut fields) = self.fields.lock() {
            fields.insert(field.name().to_owned(), format!("{value:?}"));
        }
    }
}

impl tracing::Subscriber for FieldCapture {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = self;
        event.record(&mut visitor);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

fn traced_fields(err: &UserFacingError) -> std::collections::BTreeMap<String, String> {
    let capture = std::sync::Arc::new(FieldCapture::default());

    tracing::subscriber::with_default(capture.clone(), || trace_user_error(err));

    capture
        .fields
        .lock()
        .map(|fields| fields.clone())
        .unwrap_or_default()
}

#[test]
fn traced_event_carries_the_cause_and_suggested_action() {
    let err = UserFacingError::new(ErrorKind::Network, "Failed to load the database list")
        .with_cause("Connection failed: error sending request")
        .with_suggested_action("Check that the server is reachable");

    let fields = traced_fields(&err);

    assert_eq!(
        fields.get("cause").map(String::as_str),
        Some("Connection failed: error sending request")
    );
    assert_eq!(
        fields.get("suggested_action").map(String::as_str),
        Some("Check that the server is reachable")
    );
    assert_eq!(fields.get("kind").map(String::as_str), Some("network"));
}

#[test]
fn traced_event_omits_an_unset_cause() {
    let err = UserFacingError::new(ErrorKind::Storage, "Export failed");

    let fields = traced_fields(&err);

    assert!(!fields.contains_key("cause"));
    assert!(!fields.contains_key("suggested_action"));
}

/// An app with the app-state global and a toast host installed, which is
/// all reporting touches.
fn reporting_app(
    cx: &mut gpui::TestAppContext,
) -> (
    gpui::Entity<crate::AppStateEntity>,
    gpui::Entity<bolt::toast::ToastHost>,
) {
    use gpui::AppContext as _;

    cx.update(|cx| {
        let app_state = cx.new(|_| {
            crate::AppStateEntity::new_with_storage_runtime(
                dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        });
        let host = cx.new(|_| bolt::toast::ToastHost::new());

        cx.set_global(crate::app_state_entity::AppStateGlobal {
            entity: app_state.clone(),
        });
        cx.set_global(bolt::toast::ToastGlobal { host: host.clone() });

        (app_state, host)
    })
}

fn recorded_summaries(
    app_state: &gpui::Entity<crate::AppStateEntity>,
    cx: &mut gpui::TestAppContext,
) -> Vec<String> {
    use crate::notifications::{NotificationKey, NotificationSources};

    cx.update(|cx| {
        let state = app_state.read(cx);

        state
            .notifications
            .snapshot(&NotificationSources::default())
            .entries
            .iter()
            .filter_map(|entry| match &entry.key {
                NotificationKey::Error(id) => state
                    .notifications
                    .error(*id)
                    .map(|error| error.summary.clone()),
                _ => None,
            })
            .collect()
    })
}

#[gpui::test]
fn record_error_keeps_the_notification_and_the_audit_event_but_queues_no_toast(
    cx: &mut gpui::TestAppContext,
) {
    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (app_state, host) = reporting_app(cx);
    let err =
        UserFacingError::new(ErrorKind::Driver, "history refused").with_cause("denied by policy");
    let capture = std::sync::Arc::new(FieldCapture::default());

    tracing::subscriber::with_default(capture.clone(), || {
        cx.update(|cx| record_error(err.clone(), cx));
    });

    let fields = capture
        .fields
        .lock()
        .map(|fields| fields.clone())
        .unwrap_or_default();
    assert_eq!(
        fields.get("correlation_id"),
        Some(&err.correlation_id.to_string())
    );
    assert_eq!(fields.get("action").map(String::as_str), Some("user_error"));
    assert_eq!(
        fields.get("cause").map(String::as_str),
        Some("denied by policy")
    );
    assert_eq!(recorded_summaries(&app_state, cx), ["history refused"]);
    assert_eq!(
        app_state.read_with(cx, |state, _| state.unread_error_count),
        1
    );
    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 0);
}

#[gpui::test]
fn report_error_still_queues_a_toast_next_to_the_same_record(cx: &mut gpui::TestAppContext) {
    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (app_state, host) = reporting_app(cx);
    let err = UserFacingError::new(ErrorKind::Driver, "save refused");
    let capture = std::sync::Arc::new(FieldCapture::default());

    tracing::subscriber::with_default(capture.clone(), || {
        cx.update(|cx| report_error(err.clone(), cx));
    });

    let fields = capture
        .fields
        .lock()
        .map(|fields| fields.clone())
        .unwrap_or_default();
    assert_eq!(
        fields.get("correlation_id"),
        Some(&err.correlation_id.to_string())
    );
    assert_eq!(recorded_summaries(&app_state, cx), ["save refused"]);
    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 1);
}

fn latest_toast_action_ids(
    host: &gpui::Entity<bolt::toast::ToastHost>,
    cx: &mut gpui::TestAppContext,
) -> Vec<String> {
    host.read_with(cx, |host, _| {
        let id = host.latest_toast_id().expect("a toast is on screen");
        host.toast_controls(id)
            .expect("the toast has controls")
            .actions
            .into_iter()
            .map(|action| action.id.to_string())
            .collect()
    })
}

#[gpui::test]
fn a_toast_for_a_profile_offers_diagnose_that_requests_its_diagnostics(
    cx: &mut gpui::TestAppContext,
) {
    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (app_state, host) = reporting_app(cx);
    let profile_id = Uuid::new_v4();
    let requested: std::rc::Rc<std::cell::RefCell<Vec<Uuid>>> = Default::default();
    cx.update(|cx| {
        let sink = requested.clone();
        cx.subscribe(
            &app_state,
            move |_, event: &crate::OpenDiagnosticsRequested, _| {
                sink.borrow_mut().push(event.profile_id);
            },
        )
        .detach();
        report_error(
            UserFacingError::new(ErrorKind::Network, "connect refused")
                .with_diagnose_profile(profile_id),
            cx,
        );
    });

    let actions = latest_toast_action_ids(&host, cx);
    assert_eq!(actions, ["copy-error", "view-in-audit", "diagnose"]);

    let toast_id = host.read_with(cx, |host, _| host.latest_toast_id().expect("toast"));
    cx.update(|cx| bolt::toast::ToastHost::run_action(&host, toast_id, 2, cx));

    assert_eq!(*requested.borrow(), [profile_id]);
}

#[gpui::test]
fn a_toast_without_a_profile_offers_no_diagnose(cx: &mut gpui::TestAppContext) {
    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (_app_state, host) = reporting_app(cx);
    cx.update(|cx| report_error(UserFacingError::new(ErrorKind::Storage, "disk full"), cx));

    assert_eq!(
        latest_toast_action_ids(&host, cx),
        ["copy-error", "view-in-audit"]
    );
}

#[test]
fn error_kind_as_str_returns_lowercase() {
    assert_eq!(ErrorKind::Storage.as_str(), "storage");
    assert_eq!(ErrorKind::Network.as_str(), "network");
    assert_eq!(ErrorKind::Auth.as_str(), "auth");
    assert_eq!(ErrorKind::Hook.as_str(), "hook");
    assert_eq!(ErrorKind::Driver.as_str(), "driver");
    assert_eq!(ErrorKind::User.as_str(), "user");
    assert_eq!(ErrorKind::Config.as_str(), "config");
}

fn environment_audit(rule: dbflux_core::EnvironmentRule) -> dbflux_core::EnvironmentAudit {
    let mut catalog = dbflux_core::EnvironmentCatalog::default();
    let production =
        dbflux_core::EnvironmentRef::BuiltIn(dbflux_core::ConnectionEnvironment::Production);
    catalog.set_rule(production, rule);

    catalog
        .audit(
            Some(production),
            None,
            Some(dbflux_core::ExecutionClassification::Write),
        )
        .expect("production is an environment")
}

#[test]
fn traced_event_carries_the_environment_and_the_rule_that_applied() {
    let err = UserFacingError::new(ErrorKind::User, "Not run").with_environment(Some(
        environment_audit(dbflux_core::EnvironmentRule::ReadOnly),
    ));

    let fields = traced_fields(&err);

    assert_eq!(
        fields.get("environment").map(String::as_str),
        Some("production")
    );
    assert_eq!(
        fields.get("environment_name").map(String::as_str),
        Some("Production")
    );
    assert_eq!(
        fields.get("environment_rule").map(String::as_str),
        Some("read_only")
    );
    assert_eq!(
        fields.get("environment_decision").map(String::as_str),
        Some("refuse")
    );
}

#[test]
fn traced_event_without_an_environment_adds_no_environment_fields() {
    let err = UserFacingError::new(ErrorKind::User, "Not run");

    let fields = traced_fields(&err);

    assert!(fields.keys().all(|key| !key.starts_with("environment")));
}

#[test]
fn an_action_without_an_audit_row_is_a_warning_that_names_the_machine() {
    let warning = audit_unavailable_error("vps-agents", "the audit row was not written");

    assert_eq!(warning.kind, ErrorKind::Driver);
    assert_eq!(warning.severity, EventSeverity::Warn);
    assert_eq!(
        warning.summary,
        "vps-agents: the action ran, but it is not in its audit log"
    );
    let cause = warning.cause.expect("the machine's own words are kept");
    assert!(cause.contains("vps-agents"), "{cause}");
    assert!(cause.contains("not in that machine's audit log"), "{cause}");
    assert!(cause.ends_with("the audit row was not written"), "{cause}");
}

#[test]
fn the_audit_notice_strings_exist_in_every_shipped_language() {
    for locale in ["en", "es", "ko", "zh_Hans"] {
        for key in [
            "machines.audit_unavailable.summary",
            "machines.audit_unavailable.cause",
            "machines.audit_unavailable.footer",
        ] {
            let text = dbflux_i18n::t!(key, locale = locale);

            assert_ne!(text, format!("{locale}.{key}"), "{locale} lacks {key}");
            assert!(
                text.contains("%{machine}"),
                "{locale} {key} names no machine"
            );
        }
        let cause = dbflux_i18n::t!("machines.audit_unavailable.cause", locale = locale);
        assert!(
            cause.contains("%{detail}"),
            "{locale} cause keeps no detail"
        );
    }
}

use gpui::AppContext as _;

struct Host;

#[gpui::test]
fn an_action_a_machine_did_not_audit_becomes_a_warning_toast(cx: &mut gpui::TestAppContext) {
    use dbflux_app::machine_links::{AuditNoticeSink as _, AuditUnavailable};

    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (app_state, host) = reporting_app(cx);
    let notices = dbflux_app::machine_links::AuditNotices::new();
    let entity = cx.new(|_| Host);
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));

    notices.audit_unavailable(AuditUnavailable {
        machine: "vps-agents".to_string(),
        profile_name: "shop-eu".to_string(),
        detail: "the audit row was not written".to_string(),
    });
    cx.run_until_parked();

    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 1);
    assert_eq!(
        recorded_summaries(&app_state, cx),
        ["vps-agents: the action ran, but it is not in its audit log"]
    );
}

#[gpui::test]
fn nothing_is_shown_before_anyone_listens_and_nothing_twice(cx: &mut gpui::TestAppContext) {
    use dbflux_app::machine_links::{AuditNoticeSink as _, AuditUnavailable};

    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (_app_state, host) = reporting_app(cx);
    let notices = dbflux_app::machine_links::AuditNotices::new();
    let notice = AuditUnavailable {
        machine: "vps-agents".to_string(),
        profile_name: "shop-eu".to_string(),
        detail: "not written".to_string(),
    };

    notices.audit_unavailable(notice.clone());
    cx.run_until_parked();
    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 0);

    let entity = cx.new(|_| Host);
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));
    notices.audit_unavailable(notice);
    cx.run_until_parked();

    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 1);
}

fn gap(machine: &str, detail: &str) -> dbflux_app::machine_links::AuditUnavailable {
    dbflux_app::machine_links::AuditUnavailable {
        machine: machine.to_string(),
        profile_name: "shop-eu".to_string(),
        detail: detail.to_string(),
    }
}

#[test]
fn several_actions_without_an_audit_row_say_how_many_and_keep_the_latest_words() {
    let warning = audit_unavailable_error_counted("vps-agents", "disk full", 3);

    assert_eq!(warning.severity, EventSeverity::Warn);
    assert_eq!(
        warning.summary,
        "vps-agents: 3 actions ran, but they are not in its audit log"
    );
    let cause = warning.cause.expect("the machine's own words are kept");
    assert!(cause.contains("vps-agents"), "{cause}");
    assert!(cause.ends_with("disk full"), "{cause}");
}

#[test]
fn one_action_without_an_audit_row_reads_as_before() {
    let one = audit_unavailable_error_counted("vps-agents", "disk full", 1);
    let plain = audit_unavailable_error("vps-agents", "disk full");

    assert_eq!(one.summary, plain.summary);
    assert_eq!(one.cause, plain.cause);
}

#[test]
fn the_counted_audit_notice_strings_exist_in_every_shipped_language() {
    for locale in ["en", "es", "ko", "zh_Hans"] {
        for key in [
            "machines.audit_unavailable.summary_many",
            "machines.audit_unavailable.cause_many",
        ] {
            let text = dbflux_i18n::t!(key, locale = locale);

            assert_ne!(text, format!("{locale}.{key}"), "{locale} lacks {key}");
            assert!(
                text.contains("%{machine}"),
                "{locale} {key} names no machine"
            );
        }
        let summary = dbflux_i18n::t!("machines.audit_unavailable.summary_many", locale = locale);
        assert!(
            summary.contains("%{count}"),
            "{locale} summary has no count"
        );
        let cause = dbflux_i18n::t!("machines.audit_unavailable.cause_many", locale = locale);
        assert!(
            cause.contains("%{detail}"),
            "{locale} cause keeps no detail"
        );
    }
}

#[gpui::test]
fn repeated_gaps_from_one_machine_update_one_toast_instead_of_stacking(
    cx: &mut gpui::TestAppContext,
) {
    use dbflux_app::machine_links::AuditNoticeSink as _;

    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (_app_state, host) = reporting_app(cx);
    let notices = dbflux_app::machine_links::AuditNotices::new();
    let entity = cx.new(|_| Host);
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));

    for _ in 0..3 {
        notices.audit_unavailable(gap("vps-agents", "not written"));
    }
    cx.run_until_parked();

    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 1);
    assert_eq!(
        host.read_with(cx, |host, _| host.last_toast_title()),
        Some("vps-agents: 3 actions ran, but they are not in its audit log".to_string())
    );
}

#[gpui::test]
fn different_words_from_one_machine_still_make_one_toast(cx: &mut gpui::TestAppContext) {
    use dbflux_app::machine_links::AuditNoticeSink as _;

    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (_app_state, host) = reporting_app(cx);
    let notices = dbflux_app::machine_links::AuditNotices::new();
    let entity = cx.new(|_| Host);
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));

    notices.audit_unavailable(gap("vps-agents", "disk full"));
    notices.audit_unavailable(gap("vps-agents", "database locked"));
    cx.run_until_parked();

    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 1);
}

#[gpui::test]
fn each_machine_keeps_its_own_toast(cx: &mut gpui::TestAppContext) {
    use dbflux_app::machine_links::AuditNoticeSink as _;

    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (_app_state, host) = reporting_app(cx);
    let notices = dbflux_app::machine_links::AuditNotices::new();
    let entity = cx.new(|_| Host);
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));

    notices.audit_unavailable(gap("vps-agents", "not written"));
    notices.audit_unavailable(gap("other-box", "not written"));
    cx.run_until_parked();

    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 2);
}

#[gpui::test]
fn a_toast_the_operator_closed_is_not_brought_back_by_the_next_gap(cx: &mut gpui::TestAppContext) {
    use dbflux_app::machine_links::AuditNoticeSink as _;

    let _keymap_state = crate::keymap::keymap_state_test_guard();
    let (_app_state, host) = reporting_app(cx);
    let notices = dbflux_app::machine_links::AuditNotices::new();
    let entity = cx.new(|_| Host);
    entity.update(cx, |_, cx| show_unaudited_actions(&notices, cx));

    notices.audit_unavailable(gap("vps-agents", "not written"));
    cx.run_until_parked();
    let toast_id = host.read_with(cx, |host, _| host.latest_toast_id().expect("toast"));
    host.update(cx, |host, cx| host.dismiss(toast_id, cx));

    notices.audit_unavailable(gap("vps-agents", "not written"));
    cx.run_until_parked();

    assert_eq!(host.read_with(cx, |host, _| host.toast_count()), 0);
}

#[test]
fn a_gap_after_the_window_starts_a_new_count() {
    use super::unaudited::{GapToasts, WINDOW};
    use std::time::Instant;

    let start = Instant::now();
    let mut toasts = GapToasts::default();

    let first = toasts.note("vps-agents", start, |_| false);
    toasts.shown("vps-agents", Some(7));
    let within = toasts.note("vps-agents", start + WINDOW / 2, |_| false);
    let after = toasts.note("vps-agents", start + WINDOW * 4, |_| false);

    assert_eq!((first.count, first.show), (1, true));
    assert_eq!((within.count, within.show), (2, false));
    assert_eq!((after.count, after.show), (1, true));
}

#[test]
fn a_gap_while_the_toast_is_on_screen_replaces_it_even_after_the_window() {
    use super::unaudited::{GapToasts, WINDOW};
    use std::time::Instant;

    let start = Instant::now();
    let mut toasts = GapToasts::default();

    toasts.note("vps-agents", start, |_| false);
    toasts.shown("vps-agents", Some(7));
    let later = toasts.note("vps-agents", start + WINDOW * 4, |id| id == 7);

    assert_eq!((later.count, later.show, later.dismiss), (2, true, Some(7)));
}
