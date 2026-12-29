//! Unanswered creates, cancelled tests, what another window does, and the
//! machine's auth profile picked by its row.

use std::time::Duration;

use dbflux_core::{TaskKind, TaskStatus};
use dbflux_ui_base::AuthProfileCreated;
use gpui::{Modifiers, VisualTestContext};

use super::*;

const MAY_HAVE: &str =
    "vps-agents may have copied the connection without replying: its list shows whether it did.";

fn plain(cx: &mut TestAppContext) -> (Rig, Answers) {
    let answers = answers(&postgres(), &[]);
    let rig = rig(cx, scripted(answers.clone(), ALL_CAPABILITIES.to_vec()));
    (rig, answers)
}

fn toasts(cx: &mut TestAppContext) -> usize {
    cx.update(|cx| cx.global::<ToastGlobal>().host.read(cx).toast_count())
}

fn open_filled_new(cx: &mut TestAppContext, rig: &Rig) -> WindowHandle<ConnectionManagerWindow> {
    let (app_state, target) = (rig.app_state.clone(), rig.target.clone());
    let window = open_window(cx, move |window, cx| {
        let drivers = ["postgres".to_string()];
        ConnectionManagerWindow::new_on_machine(app_state, target, &drivers, window, cx)
    });
    window
        .update(cx, |manager, window, cx| {
            manager.select_driver("postgres", window, cx);
            for (field, value) in [("host", "db.new"), ("database", "shop"), ("user", "app")] {
                manager.form.driver_inputs[field]
                    .update(cx, |input, cx| input.set_value(value, window, cx));
            }
            manager
                .form
                .input_name
                .update(cx, |input, cx| input.set_value("shop-new", window, cx));
        })
        .expect("fill");
    window
}

fn creates(machine: &ScriptedMachine) -> usize {
    machine
        .requests()
        .iter()
        .filter(|op| matches!(op, OperatorOp::CopyProfile { .. }))
        .count()
}

fn wait_connected(cx: &mut TestAppContext, rig: &Rig) {
    wait_until(cx, |_| {
        rig.target
            .host
            .advertises(&rig.target.machine_id, OperatorCapability::Sessions)
    });
}

fn save_settles(cx: &mut TestAppContext, window: WindowHandle<ConnectionManagerWindow>) {
    wait_until(cx, |cx| {
        window
            .update(cx, |manager, _, _| !manager.profile_save_in_flight)
            .unwrap_or(true)
    });
}

/// Saves a new connection and loses the link before the machine answers.
fn save_unanswered(cx: &mut TestAppContext, rig: &Rig) -> WindowHandle<ConnectionManagerWindow> {
    let window = open_filled_new(cx, rig);
    rig.machine
        .hold(|op| matches!(op, OperatorOp::CopyProfile { .. }));
    save(cx, window);
    wait_until(cx, |_| creates(&rig.machine) == 1);
    rig.machine.drop_connections();
    save_settles(cx, window);
    wait_connected(cx, rig);
    window
}

#[gpui::test]
fn an_unanswered_create_says_the_machine_may_have_it(cx: &mut TestAppContext) {
    let (rig, _answers) = plain(cx);

    let window = save_unanswered(cx, &rig);

    assert_eq!(
        read(cx, window, |manager| manager
            .validation_errors
            .first()
            .cloned()),
        Some(MAY_HAVE.to_string())
    );
    assert_eq!(rig.changed.borrow().len(), 1, "the list is read again");
}

#[gpui::test]
fn a_second_save_does_not_create_what_the_machine_already_lists(cx: &mut TestAppContext) {
    let (rig, answers) = plain(cx);
    let window = save_unanswered(cx, &rig);
    *answers.listed.lock().expect("listed") = vec![ProfileSummary {
        id: "remote-9".to_string(),
        name: "shop-new".to_string(),
        driver: "postgres".to_string(),
        environment: None,
        read_only: false,
        secret_source: "store".to_string(),
        driver_metadata: None,
    }];

    save(cx, window);
    save_settles(cx, window);

    assert_eq!(creates(&rig.machine), 1);
    assert_eq!(
        read(cx, window, |manager| manager
            .validation_errors
            .first()
            .cloned()),
        Some(MAY_HAVE.to_string())
    );
}

#[gpui::test]
fn a_second_save_creates_what_the_machine_does_not_list(cx: &mut TestAppContext) {
    let (rig, _answers) = plain(cx);
    let window = save_unanswered(cx, &rig);
    rig.machine.hold(|_| false);

    save(cx, window);
    wait_closed(cx, window);

    assert_eq!(creates(&rig.machine), 2);
}

fn test_task(cx: &mut TestAppContext, rig: &Rig) -> (dbflux_core::TaskId, TaskStatus) {
    cx.read(|cx| {
        rig.app_state
            .read(cx)
            .tasks()
            .recent_tasks(10)
            .into_iter()
            .find(|task| task.kind == TaskKind::TestConnection)
            .map(|task| (task.id, task.status))
            .expect("a test task")
    })
}

fn request_cancel(cx: &mut TestAppContext, rig: &Rig) {
    let (task, _) = test_task(cx, rig);
    rig.app_state.update(cx, |state, _| {
        state.request_cancel_task(task);
    });
}

#[gpui::test]
fn a_cancel_stays_pending_until_the_machine_answers(cx: &mut TestAppContext) {
    let (rig, _answers) = plain(cx);
    let window = open_edit(cx, &rig);
    rig.machine.hold(|op| {
        matches!(
            op,
            OperatorOp::TestProfile { .. } | OperatorOp::CancelProfileTest { .. }
        )
    });
    start_test(cx, window);
    wait_until(cx, |_| test_ids(&rig.machine).0.len() == 1);

    request_cancel(cx, &rig);
    wait_until(cx, |_| test_ids(&rig.machine).1.len() == 1);
    cx.run_until_parked();
    assert_eq!(test_task(cx, &rig).1, TaskStatus::Cancelling);

    rig.machine.release(OperatorReply::ProfileTestCancelled {
        test_id: "any".to_string(),
    });
    wait_until(cx, |cx| test_task(cx, &rig).1 == TaskStatus::Cancelled);
    assert!(read(cx, window, |manager| {
        manager.test_status == TestStatus::None && manager.test_error.is_none()
    }));
}

#[gpui::test]
fn a_cancel_that_arrived_before_the_test_is_sent_again(cx: &mut TestAppContext) {
    let (rig, answers) = plain(cx);
    *answers.cancels.lock().expect("cancels") =
        vec![error(error_code::SESSION_NOT_FOUND, "no test with that id")];
    let window = open_edit(cx, &rig);
    rig.machine
        .hold(|op| matches!(op, OperatorOp::TestProfile { .. }));
    start_test(cx, window);
    wait_until(cx, |_| test_ids(&rig.machine).0.len() == 1);

    request_cancel(cx, &rig);
    wait_until(cx, |cx| {
        cx.executor().advance_clock(Duration::from_secs(1));
        test_ids(&rig.machine).1.len() == 2
    });
    wait_until(cx, |cx| test_task(cx, &rig).1 == TaskStatus::Cancelled);
}

#[gpui::test]
fn dismissing_the_sign_in_dialog_cancels_the_test(cx: &mut TestAppContext) {
    let (rig, answers) = plain(cx);
    answers
        .login_waits
        .store(true, std::sync::atomic::Ordering::SeqCst);
    *answers.tests.lock().expect("tests") = vec![OperatorReply::LoginRequired {
        code: "login_required".to_string(),
        message: "sign in".to_string(),
        auth_profile: "eu-sso".to_string(),
    }];
    let window = open_edit(cx, &rig);
    start_test(cx, window);
    wait_until(cx, |_| !rig.sign_ins.borrow().is_empty());
    let profile = rig.sign_ins.borrow()[0];

    rig.app_state.update(cx, |state, _| {
        state.dismiss_sign_in_dialog(profile);
    });

    test_finished(cx, window);
    assert_eq!(test_task(cx, &rig).1, TaskStatus::Cancelled);
    assert!(read(cx, window, |manager| {
        manager.test_status == TestStatus::None && manager.test_error.is_none()
    }));
}

#[gpui::test]
fn a_typed_name_is_never_taken_for_a_stand_in(cx: &mut TestAppContext) {
    let mut profile = postgres();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some(String::new());
    }
    let rig = rig(
        cx,
        scripted(answers(&profile, &["uri"]), ALL_CAPABILITIES.to_vec()),
    );
    let window = open_edit(cx, &rig);
    window
        .update(cx, |manager, window, cx| {
            manager.form.input_name.update(cx, |input, cx| {
                input.set_value("dbflux-kept-on-machine", window, cx)
            });
        })
        .expect("name it");

    save(cx, window);
    wait_closed(cx, window);

    let update = updates(&rig.machine).remove(0);
    assert_eq!(update.profile["name"], "dbflux-kept-on-machine");
    assert_eq!(update.profile["config"]["Postgres"]["uri"], "");
}

#[gpui::test]
fn a_refused_save_is_reported_once_while_the_window_is_open(cx: &mut TestAppContext) {
    let (rig, answers) = plain(cx);
    *answers.update.lock().expect("update") = error(error_code::SECRETS_LOCKED, "locked");
    let window = open_edit(cx, &rig);

    save(cx, window);
    save_settles(cx, window);

    assert_eq!(toasts(cx), 1);
    assert!(!read(cx, window, |manager| manager
        .validation_errors
        .is_empty()));
}

#[gpui::test]
fn a_profile_created_elsewhere_keeps_this_forms_selection(cx: &mut TestAppContext) {
    let (rig, _answers) = plain(cx);
    let window = open_edit(cx, &rig);
    let created = uuid::Uuid::new_v4();

    rig.app_state.update(cx, |_, cx| {
        cx.emit(AuthProfileCreated {
            profile_id: created,
        });
    });
    cx.run_until_parked();
    assert_eq!(
        read(cx, window, |manager| manager
            .auth_profile
            .selected_auth_profile_id),
        None
    );

    window
        .update(cx, |manager, _, _| {
            manager.auth_profile.pending_wizard_auth_profile_selection = true;
        })
        .expect("asked");
    rig.app_state.update(cx, |_, cx| {
        cx.emit(AuthProfileCreated {
            profile_id: created,
        });
    });
    cx.run_until_parked();
    assert_eq!(
        read(cx, window, |manager| manager
            .auth_profile
            .selected_auth_profile_id),
        Some(created)
    );
}

/// The form on the Access tab with "None" picked over the machine's profile.
/// Returns the profile and the row it sits on.
fn open_on_access(
    cx: &mut TestAppContext,
) -> (
    Rig,
    WindowHandle<ConnectionManagerWindow>,
    uuid::Uuid,
    usize,
) {
    cx.update(dbflux_ui_base::keymap::init_keymap);
    let auth = uuid::Uuid::new_v4();
    let mut profile = postgres();
    profile.auth_profile_id = Some(auth);
    let rig = rig(
        cx,
        scripted(answers(&profile, &[]), ALL_CAPABILITIES.to_vec()),
    );
    let window = open_edit(cx, &rig);
    let row = window
        .update(cx, |manager, window, cx| {
            manager.active_tab = ActiveTab::Access;
            manager.auth_profile.selected_auth_profile_id = None;
            manager.populate_auth_profile_dropdown(cx);
            manager.form_focus = FormFocus::SsmAuthProfile;
            window.focus(&manager.focus_handle, cx);
            cx.notify();
            let position = manager
                .auth_profile
                .auth_profile_uuids
                .iter()
                .position(|id| *id == auth)
                .expect("listed");
            position + 1
        })
        .expect("show");
    cx.run_until_parked();
    (rig, window, auth, row)
}

#[gpui::test]
fn the_mouse_picks_the_machines_auth_profile_on_its_row(cx: &mut TestAppContext) {
    let (_rig, window, auth, row) = open_on_access(cx);
    window
        .update(cx, |manager, _, cx| {
            manager
                .auth_profile
                .auth_profile_dropdown
                .update(cx, |dropdown, cx| dropdown.open(cx));
        })
        .expect("open");
    let mut visual = VisualTestContext::from_window(window.into(), cx);
    visual.run_until_parked();
    let selector: &'static str =
        Box::leak(format!("auth-profile-dropdown-item-{row}").into_boxed_str());
    let bounds = visual.debug_bounds(selector).expect("the row is drawn");

    visual.simulate_click(bounds.center(), Modifiers::default());
    visual.run_until_parked();

    assert_eq!(
        read(cx, window, |manager| manager
            .auth_profile
            .selected_auth_profile_id),
        Some(auth)
    );
}

#[gpui::test]
fn the_keyboard_picks_the_machines_auth_profile_on_its_row(cx: &mut TestAppContext) {
    let (_rig, window, auth, row) = open_on_access(cx);

    cx.simulate_keystrokes(window.into(), "enter");
    for _ in 0..row {
        cx.simulate_keystrokes(window.into(), "j");
    }
    cx.simulate_keystrokes(window.into(), "enter");
    cx.run_until_parked();

    assert_eq!(
        read(cx, window, |manager| manager
            .auth_profile
            .selected_auth_profile_id),
        Some(auth)
    );
}
