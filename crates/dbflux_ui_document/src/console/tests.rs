//! The console against a fake Redis connection: activation, execution
//! routing, the governance ceiling of a confirmed command, audit rows and
//! the shared history Up/Down recalls from.

use super::{NativeConsole, NativeConsoleEvent, NativeConsoleTarget};
use dbflux_app::keymap::ContextId;
use dbflux_audit::query::AuditQueryFilter;
use dbflux_core::{DbKind, ExecutionClassification, HistoryEntry, QueryResult};
use dbflux_test_support::fake_driver::FakeDriver;
use dbflux_ui_base::AppStateEntity;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;
use uuid::Uuid;

const CONNECTION_NAME: &str = "cache";

struct Harness {
    driver: FakeDriver,
    app_state: Entity<AppStateEntity>,
    console: Entity<NativeConsole>,
    events: Rc<RefCell<Vec<NativeConsoleEvent>>>,
}

/// A console over a connected fake Redis profile, database `0`.
fn open(cx: &mut TestAppContext) -> (Harness, &mut VisualTestContext) {
    let driver = FakeDriver::new(DbKind::Redis)
        .with_query_result(
            "GET greeting",
            QueryResult::text("hello".to_string(), Duration::ZERO),
        )
        .with_default_result(QueryResult::text("(integer) 2".to_string(), Duration::ZERO));

    open_with(cx, driver, Some("0"))
}

/// A console over a connected profile of `driver`, running against
/// `database`, with the presentation the driver's metadata declares.
fn open_with<'a>(
    cx: &'a mut TestAppContext,
    driver: FakeDriver,
    database: Option<&str>,
) -> (Harness, &'a mut VisualTestContext) {
    let database = database.map(str::to_string);
    crate::keyboard_test_support::init_keyboard_runtime(cx);

    let profile = {
        use dbflux_core::DbDriver as _;
        driver
            .metadata()
            .native_console()
            .expect("the fake driver offers a console")
    };
    let (app_state, profile_id) =
        crate::keyboard_test_support::connected_app_state(cx, &driver, CONNECTION_NAME);

    let events = Rc::new(RefCell::new(Vec::new()));
    let console_holder: Rc<RefCell<Option<Entity<NativeConsole>>>> = Rc::new(RefCell::new(None));

    let (_, window) = cx.add_window_view({
        let app_state = app_state.clone();
        let events = events.clone();
        let console_holder = console_holder.clone();

        move |window, cx| {
            let console = cx.new(|cx| {
                NativeConsole::new(
                    NativeConsoleTarget {
                        profile_id,
                        label: database.clone().unwrap_or_default(),
                        database,
                    },
                    profile,
                    ContextId::KeyValue,
                    app_state,
                    window,
                    cx,
                )
            });

            cx.subscribe(&console, move |_, _, event: &NativeConsoleEvent, _| {
                events.borrow_mut().push(event.clone());
            })
            .detach();

            *console_holder.borrow_mut() = Some(console.clone());
            ConsoleHost { console }
        }
    });

    let console = console_holder.borrow().clone().expect("console created");

    (
        Harness {
            driver,
            app_state,
            console,
            events,
        },
        window,
    )
}

struct ConsoleHost {
    console: Entity<NativeConsole>,
}

impl gpui::Render for ConsoleHost {
    fn render(
        &mut self,
        _window: &mut gpui::Window,
        _cx: &mut gpui::Context<Self>,
    ) -> impl gpui::IntoElement {
        self.console.clone()
    }
}

fn type_and_submit(harness: &Harness, window: &mut VisualTestContext, command: &str) {
    window.update(|window, cx| {
        harness.console.update(cx, |console, cx| {
            console.input.update(cx, |state, cx| {
                state.set_value(command.to_string(), window, cx)
            });
            console.submit(window, cx);
        })
    });
    window.run_until_parked();
}

fn audit_actions(harness: &Harness, window: &mut VisualTestContext) -> Vec<String> {
    window.update(|_, cx| {
        harness
            .app_state
            .read(cx)
            .audit_service()
            .query_extended(&AuditQueryFilter::default())
            .expect("audit query")
            .into_iter()
            .filter_map(|event| event.action)
            .collect()
    })
}

#[gpui::test]
fn toggling_opens_the_console_with_focus_in_its_input(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    let open = window.update(|window, cx| {
        harness
            .console
            .update(cx, |console, cx| console.toggle(window, cx))
    });

    assert!(open);
    assert!(window.update(|_, cx| harness.console.read(cx).input_has_focus()));

    let open = window.update(|window, cx| {
        harness
            .console
            .update(cx, |console, cx| console.toggle(window, cx))
    });
    assert!(!open);
    assert!(!window.update(|_, cx| harness.console.read(cx).input_has_focus()));
}

#[gpui::test]
fn a_command_runs_through_execute_and_is_audited_and_remembered(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    type_and_submit(&harness, window, "GET greeting");

    let requests = harness.driver.stats().executed_requests;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].sql, "GET greeting");
    assert_eq!(requests[0].database.as_deref(), Some("0"));
    assert_eq!(
        requests[0].confirmed_ceiling, None,
        "an ordinary command authorises nothing"
    );

    let last_output = window.update(|_, cx| {
        harness
            .console
            .read(cx)
            .transcript
            .last()
            .map(|entry| (entry.prompt.clone(), entry.output[0].text.clone()))
    });
    assert_eq!(last_output, Some(("0>".to_string(), "hello".to_string())));

    assert!(
        audit_actions(&harness, window)
            .iter()
            .any(|action| action == "query_execute"),
        "the execution is audited as an editor query is"
    );

    let recorded = window.update(|_, cx| {
        harness
            .app_state
            .read(cx)
            .history_entries()
            .iter()
            .any(|entry| {
                entry.sql == "GET greeting"
                    && entry.connection_name.as_deref() == Some(CONNECTION_NAME)
            })
    });
    assert!(recorded, "the command lands in the shared history");

    let events = harness.events.borrow().clone();
    assert!(
        events.contains(&NativeConsoleEvent::Executed {
            succeeded: true,
            classification: ExecutionClassification::Read,
        }),
        "{events:?}"
    );
}

#[gpui::test]
fn a_confirmed_command_carries_the_ceiling_it_authorised(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    type_and_submit(&harness, window, "DEL user:1 user:2");

    assert!(
        window.update(|_, cx| harness.console.read(cx).has_pending()),
        "a multi-key delete asks first"
    );
    assert!(harness.driver.stats().executed_requests.is_empty());

    window.update(|_, cx| {
        harness
            .console
            .update(cx, |console, cx| console.confirm_pending(cx))
    });
    window.run_until_parked();

    let requests = harness.driver.stats().executed_requests;
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].confirmed_ceiling,
        Some(ExecutionClassification::Destructive)
    );

    let actions = audit_actions(&harness, window);
    assert!(
        actions
            .iter()
            .any(|action| action == "dangerous_query_confirmed"),
        "{actions:?}"
    );
}

#[gpui::test]
fn enter_in_the_empty_input_answers_a_pending_confirmation(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    window.update(|window, cx| {
        harness
            .console
            .update(cx, |console, cx| console.toggle(window, cx))
    });

    type_and_submit(&harness, window, "DEL user:1 user:2");
    type_and_submit(&harness, window, "");

    assert!(!window.update(|_, cx| harness.console.read(cx).has_pending()));
    assert_eq!(harness.driver.stats().executed_requests.len(), 1);
}

#[gpui::test]
fn up_recalls_shared_history_and_cancelled_commands(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    window.update(|_, cx| {
        harness.app_state.update(cx, |state, _| {
            state.add_history_entry(HistoryEntry::new(
                "DBSIZE".to_string(),
                Some("0".to_string()),
                Some(CONNECTION_NAME.to_string()),
                Duration::ZERO,
                None,
            ));
            state.add_history_entry(HistoryEntry::new(
                "SELECT 1".to_string(),
                None,
                Some("another connection".to_string()),
                Duration::ZERO,
                None,
            ));
        })
    });

    type_and_submit(&harness, window, "DEL user:1 user:2");
    window.update(|_, cx| {
        harness
            .console
            .update(cx, |console, cx| console.cancel_pending(cx))
    });

    let recalled = |window: &mut VisualTestContext| {
        window.update(|window, cx| {
            harness.console.update(cx, |console, cx| {
                console.recall_history(true, window, cx);
                console.input.read(cx).value().to_string()
            })
        })
    };

    assert_eq!(recalled(window), "DEL user:1 user:2");
    assert_eq!(recalled(window), "DBSIZE");
    assert_eq!(
        recalled(window),
        "DBSIZE",
        "another connection's history is not offered"
    );
}

/// The open console with a command waiting for confirmation: its header and
/// both buttons have a keyboard path.
#[gpui::test]
fn the_native_console_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::NATIVE_CONSOLE;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let (harness, window) = open(cx);

    window.update(|window, cx| {
        harness
            .console
            .update(cx, |console, cx| console.toggle(window, cx))
    });
    type_and_submit(&harness, window, "DEL user:1 user:2");
    assert!(window.update(|_, cx| harness.console.read(cx).has_pending()));

    let capture = FrameCapture::observe(window);
    let checked = Coverage::new(NATIVE_CONSOLE).assert_covered(&capture.frame(window));

    for id in [
        "native-console-header",
        "native-console-run-anyway",
        "native-console-cancel",
    ] {
        assert!(checked.iter().any(|checked| checked == id), "{checked:?}");
    }
}

/// The docked header folds the console away, so it says whether the console is
/// currently open.
#[gpui::test]
fn the_docked_header_reports_whether_the_console_is_open(cx: &mut TestAppContext) {
    use dbflux_components::accessibility::{FrameCapture, accessibility_node};
    use gpui::Role;

    let (harness, window) = open(cx);
    let capture = FrameCapture::observe(window);

    let frame = capture.frame(window);
    let header = accessibility_node(&frame, "native-console-header")
        .expect("the header is an accessible node");
    assert_eq!(header.role(), Role::Button);
    assert_eq!(
        header.is_expanded(),
        Some(false),
        "the console starts closed"
    );

    window.update(|window, cx| {
        harness
            .console
            .update(cx, |console, cx| console.toggle(window, cx))
    });
    let frame = capture.frame(window);
    let header = accessibility_node(&frame, "native-console-header")
        .expect("the header is an accessible node");

    assert_eq!(
        header.is_expanded(),
        Some(true),
        "an open console reports that it is open"
    );
}

#[gpui::test]
fn drivers_that_enforce_a_row_limit_get_the_editor_limit(cx: &mut TestAppContext) {
    let driver = FakeDriver::new(DbKind::Postgres)
        .with_default_result(QueryResult::text("ok".to_string(), Duration::ZERO));
    let (harness, window) = open_with(cx, driver, None);

    type_and_submit(&harness, window, "SELECT * FROM orders");

    let editor_limit = window.update(|_, cx| {
        harness
            .app_state
            .read(cx)
            .general_settings()
            .editor_row_limit
    });
    let requests = harness.driver.stats().executed_requests;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].limit, Some(editor_limit as u32));
}

#[gpui::test]
fn drivers_that_refuse_a_row_limit_get_none(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    type_and_submit(&harness, window, "GET greeting");

    let requests = harness.driver.stats().executed_requests;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].limit, None);
}

/// With the completion menu open, Up moves in the menu instead of recalling
/// history; with it closed, Up recalls.
#[gpui::test]
fn up_leaves_an_open_completion_menu_alone(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    window.update(|window, cx| {
        harness
            .console
            .update(cx, |console, cx| console.toggle(window, cx))
    });
    type_and_submit(&harness, window, "GET greeting");
    window.run_until_parked();

    window.simulate_input("HG");
    window.run_until_parked();
    let menu_open = window.update(|_, cx| {
        harness
            .console
            .read(cx)
            .input
            .read(cx)
            .completion_menu_state()
            .open
    });
    assert!(
        menu_open,
        "typing a command prefix opens the completion menu"
    );

    window.simulate_keystrokes("up");
    window.run_until_parked();
    let value = window.update(|_, cx| harness.console.read(cx).input.read(cx).value().to_string());
    assert_eq!(value, "HG", "Up stays in the menu");

    window.simulate_keystrokes("escape");
    window.run_until_parked();
    window.simulate_keystrokes("up");
    window.run_until_parked();
    let value = window.update(|_, cx| harness.console.read(cx).input.read(cx).value().to_string());
    assert_eq!(value, "GET greeting", "with the menu closed, Up recalls");
}

#[gpui::test]
fn the_console_completion_menu_cap_follows_the_ui_font_size(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    let cap = |cx: &gpui::App| {
        harness
            .console
            .read(cx)
            .input
            .read(cx)
            .lsp()
            .completion_menu
            .max_width
    };

    let default_cap = window.update(|_, cx| cap(cx));
    assert_eq!(default_cap, gpui::px(640.));

    window.update(|_, cx| {
        let mut fonts = dbflux_components::fonts::current(cx);
        fonts.ui_size = 16.;
        dbflux_components::fonts::set(cx, fonts);
    });
    window.run_until_parked();

    let scaled_cap = window.update(|_, cx| cap(cx));
    let expected = default_cap * (16. / 13.);
    assert!(
        (scaled_cap - expected).abs() < gpui::px(0.5),
        "the cap scales with the UI font size: {scaled_cap:?} vs {expected:?}"
    );
}

#[gpui::test]
fn mongodb_run_command_script_always_prompts_for_admin_confirmation(cx: &mut TestAppContext) {
    use dbflux_core::DangerousQueryKind;

    let driver = FakeDriver::new(DbKind::MongoDB)
        .with_default_result(QueryResult::text("ok".to_string(), Duration::ZERO));
    let (harness, window) = open_with(cx, driver, Some("app"));
    let script = r#"const coll = "users"; db.runCommand({ ping: 1 });"#;

    type_and_submit(&harness, window, script);

    let pending = window
        .update(|_, cx| harness.console.read(cx).pending.clone())
        .expect("runCommand script asks for admin confirmation");
    assert_eq!(pending.kind, Some(DangerousQueryKind::AdminScript));
    assert_eq!(pending.ceiling, ExecutionClassification::AdminDestructive);
    assert!(harness.driver.stats().executed_requests.is_empty());

    window.update(|_, cx| {
        harness
            .console
            .update(cx, |console, cx| console.confirm_pending(cx))
    });
    window.run_until_parked();

    let requests = harness.driver.stats().executed_requests;
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].confirmed_ceiling,
        Some(ExecutionClassification::AdminDestructive)
    );

    window.update(|_, cx| {
        harness.app_state.update(cx, |state, _| {
            state
                .dangerous_query_suppressions_mut()
                .set_suppressed(DangerousQueryKind::AdminScript);
            let mut settings = state.general_settings().clone();
            settings.confirm_dangerous_queries = false;
            state.update_general_settings(settings);
        });
    });

    type_and_submit(&harness, window, script);

    let pending = window
        .update(|_, cx| harness.console.read(cx).pending.clone())
        .expect("AdminScript still prompts after suppression and disabling confirmations");
    assert_eq!(pending.kind, Some(DangerousQueryKind::AdminScript));
    assert_eq!(harness.driver.stats().executed_requests.len(), 1);
}

fn set_production_rule(
    harness: &Harness,
    window: &mut VisualTestContext,
    rule: dbflux_core::EnvironmentRule,
) {
    use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef};

    window.update(|_, cx| {
        harness.app_state.update(cx, |state, _| {
            let mut catalog = EnvironmentCatalog::default();
            catalog.set_rule(
                EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                rule,
            );
            state.set_environment_catalog(catalog);
            for connected in state.connections_mut().values_mut() {
                connected.profile.environment = Some(ConnectionEnvironment::Production);
            }
        })
    });
}

#[gpui::test]
fn environment_rules_stop_a_console_write_before_it_reaches_the_driver(cx: &mut TestAppContext) {
    use dbflux_core::EnvironmentRule;

    for rule in [
        EnvironmentRule::ReadOnly,
        EnvironmentRule::TypedConfirmation,
        EnvironmentRule::RequireApproval,
    ] {
        let (harness, window) = open(cx);
        set_production_rule(&harness, window, rule);

        type_and_submit(&harness, window, "SET greeting hi");

        assert!(
            harness.driver.stats().executed_requests.is_empty(),
            "{rule:?} must stop the write"
        );
    }
}

#[gpui::test]
fn environment_rules_let_a_console_read_and_a_warned_write_through(cx: &mut TestAppContext) {
    use dbflux_core::EnvironmentRule;

    let (harness, window) = open(cx);
    set_production_rule(&harness, window, EnvironmentRule::ReadOnly);
    type_and_submit(&harness, window, "GET greeting");
    assert_eq!(harness.driver.stats().executed_requests.len(), 1);

    let (harness, window) = open(cx);
    set_production_rule(&harness, window, EnvironmentRule::WarnOnly);
    type_and_submit(&harness, window, "SET greeting hi");
    assert_eq!(harness.driver.stats().executed_requests.len(), 1);
}
