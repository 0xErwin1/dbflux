use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use dbflux_app::machine_links::{PendingConfirmation, RemoteConfirmations};
use dbflux_core::ConnectionEnvironment;
use dbflux_driver_remote::{ConfirmationPrompter, ConfirmationRequest};
use dbflux_ui_base::app_state_entity::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use futures::StreamExt as _;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::RemoteConfirmationModal;

struct Harness<'a> {
    modal: Entity<RemoteConfirmationModal>,
    questions:
        futures::channel::mpsc::UnboundedReceiver<dbflux_app::machine_links::PendingConfirmation>,
    confirmations: Arc<RemoteConfirmations>,
    window: &'a mut VisualTestContext,
}

fn open(cx: &mut TestAppContext) -> Harness<'_> {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(dbflux_ui_base::keymap::init_keymap);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime =
                dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    let confirmations = RemoteConfirmations::new();
    let questions = confirmations.take_questions().expect("the questions");
    let (modal, window) = cx.add_window_view(|_, cx| RemoteConfirmationModal::new(app_state, cx));
    window.run_until_parked();

    Harness {
        modal,
        questions,
        confirmations,
        window,
    }
}

fn request(operation: &str, reasons: &[&str]) -> ConfirmationRequest {
    ConfirmationRequest {
        machine: "vps-agents".to_string(),
        profile_name: "shop-eu".to_string(),
        environment: Some(ConnectionEnvironment::Production),
        operation: operation.to_string(),
        phrase: "shop-eu".to_string(),
        reasons: reasons.iter().map(|reason| reason.to_string()).collect(),
        expires_in: Duration::from_secs(30),
    }
}

impl Harness<'_> {
    /// A driver call that asks and waits, as one does on its thread, and the
    /// moment the dialog is handed the question.
    fn ask(&mut self, asked: ConfirmationRequest) -> JoinHandle<Option<String>> {
        let confirmations = self.confirmations.clone();
        let asking = std::thread::spawn(move || confirmations.confirm(asked));
        let pending = futures::executor::block_on(self.questions.next()).expect("a question");
        let modal = self.modal.clone();
        self.window.update(|window, cx| {
            modal.update(cx, |modal, cx| modal.ask(pending, window, cx));
        });
        self.window.run_until_parked();
        asking
    }

    /// Hands the dialog a question directly, with no asking thread.
    fn show(&mut self, pending: PendingConfirmation) {
        let modal = self.modal.clone();
        self.window.update(|window, cx| {
            modal.update(cx, |modal, cx| modal.ask(pending, window, cx));
        });
        self.window.run_until_parked();
    }

    fn end_challenge(&mut self) {
        let modal = self.modal.clone();
        self.window.update(|_, cx| {
            modal.update(cx, |modal, _| {
                modal
                    .shown
                    .as_mut()
                    .expect("a question on screen")
                    .pending
                    .end_challenge();
            });
        });
    }

    fn type_text(&mut self, text: &str) {
        let modal = self.modal.clone();
        self.window.update(|window, cx| {
            let input = modal
                .read(cx)
                .shown
                .as_ref()
                .expect("a question on screen")
                .input
                .clone();
            input.update(cx, |input, cx| input.set_value(text, window, cx));
        });
        self.window.run_until_parked();
    }

    fn confirm(&mut self) {
        let modal = self.modal.clone();
        self.window.update(|window, cx| {
            modal.update(cx, |modal, cx| modal.confirm(window, cx));
        });
        self.window.run_until_parked();
    }

    fn cancel(&mut self) {
        let modal = self.modal.clone();
        self.window.update(|window, cx| {
            modal.update(cx, |modal, cx| modal.cancel(window, cx));
        });
        self.window.run_until_parked();
    }

    fn toasts(&mut self) -> usize {
        self.window.update(|_, cx| {
            cx.global::<ToastGlobal>()
                .host
                .clone()
                .read(cx)
                .toast_count()
        })
    }

    fn visible(&mut self) -> bool {
        let modal = self.modal.clone();
        self.window.update(|_, cx| modal.read(cx).is_visible())
    }
}

#[gpui::test]
fn a_question_opens_the_dialog_with_the_machine_line_the_rule_and_the_tag(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    assert!(!harness.visible());

    let asking = harness.ask(request(
        "DELETE FROM sessions",
        &["environment_confirm_typed", "dangerous:delete_no_where"],
    ));

    assert!(harness.visible());
    for id in [
        "remote-confirm-machine-line",
        "remote-confirm-rule",
        "remote-confirm-environment",
        "remote-confirm-typed",
        "remote-confirm-typed-field",
    ] {
        assert!(harness.window.debug_bounds(id).is_some(), "{id} is drawn");
    }
    harness.cancel();
    assert_eq!(asking.join().unwrap(), None);
}

#[gpui::test]
fn the_dialog_names_no_rule_when_the_machine_gave_none(cx: &mut TestAppContext) {
    let mut harness = open(cx);

    let asking = harness.ask(request(
        "DELETE FROM sessions",
        &["dangerous:delete_no_where"],
    ));

    assert!(harness.window.debug_bounds("remote-confirm-rule").is_none());
    assert!(
        harness
            .window
            .debug_bounds("remote-confirm-machine-line")
            .is_some()
    );
    harness.cancel();
    asking.join().unwrap();
}

#[gpui::test]
fn only_the_phrase_confirms_and_the_thread_that_asked_gets_it(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let asking = harness.ask(request(
        "UPDATE users SET a = 1",
        &["environment_confirm_typed"],
    ));

    harness.confirm();
    assert!(harness.visible(), "nothing typed: nothing confirmed");

    harness.type_text("shop-us");
    harness.confirm();
    assert!(harness.visible(), "another text confirms nothing");
    assert!(
        harness
            .window
            .debug_bounds("remote-confirm-mismatch")
            .is_some()
    );

    harness.type_text("shop-eu");
    harness.confirm();

    assert!(!harness.visible());
    assert_eq!(asking.join().unwrap(), Some("shop-eu".to_string()));
}

#[gpui::test]
fn cancelling_declines_and_closes_the_dialog(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let asking = harness.ask(request("DROP TABLE t", &["dangerous:drop"]));

    harness.cancel();

    assert!(!harness.visible());
    assert_eq!(asking.join().unwrap(), None);
}

#[gpui::test]
fn a_second_question_waits_for_the_first(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let first = harness.ask(request("DELETE FROM a", &["dangerous:delete_no_where"]));
    let second = harness.ask(request("DELETE FROM b", &["dangerous:delete_no_where"]));

    let shown = {
        let modal = harness.modal.clone();
        harness.window.update(|_, cx| {
            modal
                .read(cx)
                .shown
                .as_ref()
                .map(|shown| shown.pending.request.operation.clone())
        })
    };
    assert_eq!(shown.as_deref(), Some("DELETE FROM a"));

    harness.cancel();
    assert_eq!(first.join().unwrap(), None);
    assert!(harness.visible(), "the second question takes the dialog");

    harness.type_text("shop-eu");
    harness.confirm();
    assert_eq!(second.join().unwrap(), Some("shop-eu".to_string()));
    assert!(!harness.visible());
}

#[gpui::test]
fn the_typed_phrase_is_entered_in_the_field_that_carries_the_stable_id(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let asking = harness.ask(request("DROP TABLE t", &["dangerous:drop"]));

    let input_bounds = harness.window.debug_bounds("remote-confirm-typed");
    let wrapper_bounds = harness.window.debug_bounds("remote-confirm-typed-field");
    let (input_bounds, wrapper_bounds) = (
        input_bounds.expect("the field is drawn"),
        wrapper_bounds.expect("the wrapper is drawn"),
    );
    assert!(
        input_bounds.size.height < wrapper_bounds.size.height + gpui::px(1.0)
            && input_bounds.size.width <= wrapper_bounds.size.width + gpui::px(1.0),
        "the stable id sits on the input frame inside the wrapper"
    );

    harness.cancel();
    assert_eq!(asking.join().unwrap(), None);
}

#[gpui::test]
fn the_rule_is_a_warning_banner_with_the_environment_rule(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let asking = harness.ask(request(
        "DELETE FROM sessions",
        &["environment_confirm_typed", "dangerous:delete_no_where"],
    ));

    let banner = harness.window.debug_bounds("remote-confirm-rule");
    assert!(banner.is_some(), "the rule is drawn as the banner");

    harness.cancel();
    assert_eq!(asking.join().unwrap(), None);
}

#[gpui::test]
fn a_dialog_open_when_the_challenge_expires_closes_and_says_so(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let asking = harness.ask(request(
        "DELETE FROM sessions",
        &["dangerous:delete_no_where"],
    ));
    harness.type_text("shop-eu");
    assert!(harness.visible());
    assert_eq!(harness.toasts(), 0);

    harness
        .window
        .executor()
        .advance_clock(Duration::from_secs(31));
    harness.window.run_until_parked();

    assert!(!harness.visible(), "no Run button outlives the challenge");
    assert_eq!(harness.toasts(), 1, "the operator is told it expired");
    assert_eq!(asking.join().unwrap(), None);
}

#[gpui::test]
fn the_next_question_takes_the_dialog_when_the_shown_one_expires(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let first = harness.ask(request("DELETE FROM a", &["dangerous:delete_no_where"]));
    let second = harness.ask(request("DELETE FROM b", &["dangerous:delete_no_where"]));

    harness
        .window
        .executor()
        .advance_clock(Duration::from_secs(31));
    harness.window.run_until_parked();

    assert_eq!(first.join().unwrap(), None);
    assert!(harness.visible(), "the queued question is shown in turn");
    harness.cancel();
    assert_eq!(second.join().unwrap(), None);
}

#[gpui::test]
fn an_answered_question_never_fires_its_expiry(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let asking = harness.ask(request("DROP TABLE t", &["dangerous:drop"]));
    harness.type_text("shop-eu");
    harness.confirm();
    assert_eq!(asking.join().unwrap(), Some("shop-eu".to_string()));

    harness
        .window
        .executor()
        .advance_clock(Duration::from_secs(31));
    harness.window.run_until_parked();

    assert_eq!(harness.toasts(), 0, "nothing expired: it was answered");
}

#[gpui::test]
fn a_phrase_typed_after_the_challenge_ended_is_never_sent(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    // The deadline is far away while the question is shown and typed into, so
    // no runner speed can expire it early; the test then ends it explicitly.
    let (pending, answered) = PendingConfirmation::new(
        request("DELETE FROM sessions", &["dangerous:delete_no_where"]),
        Instant::now() + Duration::from_secs(3600),
    );
    harness.show(pending);
    harness.type_text("shop-eu");

    // The challenge ended; the dialog's own clock is paused, so it is still
    // open and its Run button still looks live.
    harness.end_challenge();
    assert!(harness.visible());
    harness.confirm();

    assert!(!harness.visible());
    assert_eq!(harness.toasts(), 1, "the operator is told it expired");
    assert_eq!(
        answered.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Disconnected),
        "nothing was delivered: the phrase is never sent"
    );
}

#[gpui::test]
fn a_question_that_expired_in_the_queue_is_never_shown(cx: &mut TestAppContext) {
    let mut harness = open(cx);
    let first = harness.ask(request("DELETE FROM a", &["dangerous:delete_no_where"]));
    let mut short = request("DELETE FROM b", &["dangerous:delete_no_where"]);
    short.expires_in = Duration::from_millis(40);
    let second = harness.ask(short);
    assert_eq!(second.join().unwrap(), None, "its thread stopped waiting");

    harness.cancel();

    assert_eq!(first.join().unwrap(), None);
    assert!(
        !harness.visible(),
        "the dead question is dropped, not shown"
    );
    assert_eq!(harness.toasts(), 1);
}
