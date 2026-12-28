#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
// The keyring double implements a trait whose methods return a `Result`.
#![allow(clippy::unwrap_in_result)]

use std::sync::Arc;

use dbflux_app::sync::worker::{
    Answer, FlowKind, FlowStep, Reason, Request, RequestId, Secret, Status, Step, StoppedReason,
    SyncEvent, SyncState,
};
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use dbflux_ui_base::sync::{SyncDialog, Words};
use dbflux_ui_base::user_error::capture::capture_user_error_events;
use gpui::{ClipboardItem, TestAppContext};

use super::DialogKind;
use crate::settings::sync_section::tests::{Rig, member, off, open, open_with};

const WORDS: [&str; 24] = [
    "orbit", "velvet", "canyon", "ladder", "mimic", "pepper", "tunnel", "anchor", "fossil",
    "glimpse", "harbor", "juice", "kitten", "lemon", "marble", "nephew", "olive", "puzzle",
    "quantum", "ribbon", "saddle", "timber", "umbrella", "walnut",
];

fn phrase() -> String {
    WORDS.join(" ")
}

impl Rig<'_> {
    pub(in crate::settings) fn settle(&mut self) {
        self.window.run_until_parked();
        self.window.update(|window, _| window.refresh());
        self.window.run_until_parked();
    }

    pub(super) fn press(&mut self, keys: &str) {
        self.window.simulate_keystrokes(keys);
        self.settle();
    }

    pub(super) fn type_into(&mut self, id: &str, text: &str) {
        self.click(id);
        self.window.simulate_input(text);
        self.settle();
    }

    pub(super) fn paste_into(&mut self, id: &str, text: &str) {
        self.window
            .update(|_, cx| cx.write_to_clipboard(ClipboardItem::new_string(text.to_owned())));
        self.click(id);
        self.press("ctrl-v");
    }

    /// The text drawn inside the element `id`.
    pub(in crate::settings) fn text_of(&mut self, capture: &Arc<FrameCapture>, id: &str) -> String {
        self.settle();
        let frame = capture.frame(self.window);
        frame
            .nodes()
            .find(|(_, node)| node.id() == id)
            .map(|(_, node)| node.content_text().to_owned())
            .unwrap_or_else(|| panic!("{id} is not drawn"))
    }

    /// Everything a tool that reads the window gets.
    pub(super) fn exposed(&mut self, capture: &Arc<FrameCapture>) -> String {
        self.settle();
        let frame = capture.frame(self.window);
        frame
            .nodes()
            .map(|(_, node)| {
                let accessible = frame.accessibility_node(node);
                format!(
                    "{} {} {:?} {accessible:?}\n",
                    node.id(),
                    node.content_text(),
                    node.metadata()
                )
            })
            .collect()
    }

    pub(super) fn open_from(&mut self, button: &str) {
        self.click(button);
        self.settle();
    }

    pub(super) fn last_id(&mut self) -> RequestId {
        self.window
            .update(|_, cx| self.sync.read(cx).sent().last().expect("a request").0)
    }

    pub(super) fn flow(&mut self, flow: RequestId, step: FlowStep) {
        self.tell(SyncEvent::Flow(flow, step));
        self.settle();
    }

    pub(super) fn answer(&mut self, request: RequestId, answer: Answer) {
        self.tell(SyncEvent::Answer(request, answer));
        self.settle();
    }

    /// The flow and the answer of a request that failed and can be run again.
    pub(super) fn working(&mut self, flow: RequestId, request: RequestId, reason: Reason) {
        self.flow(flow, FlowStep::Working);
        self.answer(request, Answer::Failed(reason));
    }

    /// Every field is gone or holds nothing.
    pub(super) fn all_empty(
        &mut self,
        fields: &[gpui::WeakEntity<gpui_component::input::InputState>],
    ) -> bool {
        self.settle();
        self.window.update(|_, cx| {
            fields
                .iter()
                .filter_map(gpui::WeakEntity::upgrade)
                .all(|field| field.read(cx).value().is_empty())
        })
    }

    /// Enter on whatever has the focus: a button clicks on the key up.
    pub(super) fn enter_on_focused(&mut self) {
        let keystroke = gpui::Keystroke::parse("enter").expect("keystroke");
        self.window.simulate_event(gpui::KeyDownEvent {
            keystroke: keystroke.clone(),
            is_held: false,
            prefer_character_input: false,
        });
        self.window.simulate_event(gpui::KeyUpEvent { keystroke });
        self.settle();
    }

    pub(super) fn open_now(&mut self) -> bool {
        self.settle();
        self.drawn("sync-dialog")
    }
}

/// A create dialog filled in and sent: the flow's id.
fn create_sent(rig: &mut Rig<'_>) -> RequestId {
    rig.state(off());
    rig.open_from("sync-create");
    rig.type_into("sync-server", "https://sync.example.com");
    rig.type_into("sync-email", "ana@example.com");
    rig.type_into("sync-invite", "DBF-7Q2M-XKLD");
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

/// The create flow at the step that asks three words back.
fn create_asked(rig: &mut Rig<'_>) -> RequestId {
    let flow = create_sent(rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    rig.click("sync-primary");
    let written = rig.last_id();
    rig.flow(flow, FlowStep::AskWords([3, 11, 19]));
    rig.answer(written, Answer::Done);

    flow
}

fn answer_words(rig: &mut Rig<'_>) -> RequestId {
    rig.type_into("sync-word-0", "canyon");
    rig.type_into("sync-word-1", "harbor");
    rig.type_into("sync-word-2", "quantum");
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

#[gpui::test]
fn create_takes_the_four_fields_with_tab_and_enter(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(off());
    rig.open_from("sync-create");
    assert!(rig.open_now());

    rig.click("sync-primary");
    assert!(rig.sent().is_empty(), "disabled until all is filled");

    // The server has the focus when the dialog opens; Tab goes down the form,
    // through the "?" of the invite. The name is filled in.
    rig.press("escape");
    rig.open_from("sync-create");
    rig.window.simulate_input("https://sync.example.com");
    rig.press("tab");
    rig.window.simulate_input("ana@example.com");
    rig.press("tab");
    rig.press("tab");
    rig.window.simulate_input("DBF-7Q2M-XKLD");
    rig.settle();
    rig.press("enter");

    let sent = rig.sent();
    let [
        Request::Create {
            server,
            email,
            invite,
            name,
        },
    ] = sent.as_slice()
    else {
        panic!("one create: {sent:?}");
    };
    assert_eq!(server, "https://sync.example.com");
    assert_eq!(email.expose(), "ana@example.com");
    assert_eq!(invite.expose(), "DBF-7Q2M-XKLD");
    assert!(!name.is_empty());
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Checking\u{2026}");
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Cancel"));
    let exposed = rig.exposed(&capture);
    assert!(!exposed.contains("DBF-7Q2M-XKLD"), "{exposed}");

    rig.click("sync-primary");
    assert_eq!(rig.sent().len(), 1, "busy");
}

#[gpui::test]
fn typing_in_the_dialog_does_not_run_the_keys_of_the_settings(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    rig.open_from("sync-create");

    rig.type_into("sync-server", "jkndirh /");
    rig.type_into("sync-email", "x");
    rig.click("sync-invite");
    rig.window.simulate_input("y");
    rig.press("tab");
    rig.press("ctrl-a");
    rig.window.simulate_input("z");
    rig.press("enter");

    let sent = rig.sent();
    let [Request::Create { server, name, .. }] = sent.as_slice() else {
        panic!("{sent:?}");
    };
    assert_eq!(server, "jkndirh /");
    assert_eq!(name, "z");
    assert!(rig.open_now());
}

#[gpui::test]
fn the_words_are_shown_copied_and_asked_back(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(off());
    let before = rig.exposed(&capture);
    let flow = create_sent(&mut rig);
    let typed = held(&mut rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    assert!(rig.drawn("sync-word-grid"));
    assert!(rig.all_empty(&typed), "cleared");
    let exposed = rig.exposed(&capture);
    for word in WORDS {
        assert!(
            exposed.matches(word).count() <= before.matches(word).count(),
            "{word} is exposed"
        );
    }

    rig.click("sync-copy-words");
    let copied = rig
        .window
        .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()));
    assert_eq!(copied, Some(phrase()));

    rig.click("sync-primary");
    let written = rig.last_id();
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::WordsWritten)) if *id == flow
    ));
    rig.flow(flow, FlowStep::AskWords([3, 11, 19]));
    rig.answer(written, Answer::Done);
    assert!(!rig.drawn("sync-word-grid"));
    rig.assert_drawn(&["sync-word-0", "sync-word-1", "sync-word-2"], &[]);

    let sent_before = rig.sent().len();
    rig.click("sync-primary");
    assert_eq!(rig.sent().len(), sent_before, "disabled while empty");

    let asked = answer_words(&mut rig);
    let sent = rig.sent();
    let Some(Request::Step(id, Step::AskedWords(words))) = sent.last() else {
        panic!("{sent:?}");
    };
    assert_eq!(*id, flow);
    assert_eq!(
        [words[0].expose(), words[1].expose(), words[2].expose()],
        ["canyon", "harbor", "quantum"]
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Creating\u{2026}");
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Close"));
    assert!(!rig.exposed(&capture).contains("canyon"));

    rig.answer(asked, Answer::Failed(Reason::WrongWords(vec![11])));
    assert_eq!(
        rig.text_of(&capture, "sync-word-1-error"),
        "This is not word 11."
    );

    let asked = answer_again(&mut rig);
    rig.working(flow, asked, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The connection was lost. Keep your 24 words."
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    rig.click("sync-primary");
    let retried = rig.last_id();
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::TryAgain)) if *id == flow
    ));

    rig.flow(flow, FlowStep::Closed);
    rig.answer(retried, Answer::Done);
    assert!(!rig.open_now(), "success closes without a message");
}

pub(super) fn answer_again(rig: &mut Rig<'_>) -> RequestId {
    rig.click("sync-primary");
    rig.settle();
    rig.last_id()
}

fn held(rig: &mut Rig<'_>) -> Vec<gpui::WeakEntity<gpui_component::input::InputState>> {
    let section = rig.section();
    rig.window.update(|_, cx| {
        let dialog = section.read(cx).dialog.clone().expect("a dialog");
        dialog.read(cx).held()
    })
}

#[gpui::test]
fn a_bad_invite_is_said_under_it_and_sent_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = create_asked(&mut rig);
    let asked = answer_words(&mut rig);

    rig.working(flow, asked, Reason::InviteInvalid);

    rig.assert_drawn(
        &["sync-server", "sync-email", "sync-invite", "sync-name"],
        &["sync-word-0"],
    );
    assert_eq!(
        rig.text_of(&capture, "sync-invite-error"),
        "This invite is not valid or was already used."
    );

    rig.type_into("sync-email", "ana@example.com");
    rig.type_into("sync-invite", "DBF-0000-0000");
    rig.click("sync-primary");
    let sent = rig.sent();
    let Some(Request::Step(id, Step::Details { email, invite })) = sent.last() else {
        panic!("{sent:?}");
    };
    assert_eq!(*id, flow);
    assert_eq!(email.expose(), "ana@example.com");
    assert_eq!(invite.expose(), "DBF-0000-0000");
}

#[gpui::test]
fn a_server_that_is_not_reached_and_other_failures_are_one_banner(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = create_sent(&mut rig);

    rig.answer(flow, Answer::Failed(Reason::Offline));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not reach the server"
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");

    rig.click("sync-primary");
    let again = rig.last_id();
    assert!(matches!(rig.sent().last(), Some(Request::Create { .. })));
    rig.answer(again, Answer::Failed(Reason::Server(Some(503))));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The server answered 503."
    );
    assert!(rig.open_now());
}

#[gpui::test]
fn answers_for_another_request_or_a_closed_dialog_change_nothing(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = create_sent(&mut rig);
    rig.click("sync-cancel");
    assert!(!rig.open_now());
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));

    rig.open_from("sync-create");
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    rig.flow(flow, FlowStep::Closed);
    rig.assert_drawn(&["sync-server"], &["sync-word-grid"]);

    rig.type_into("sync-server", "https://sync.example.com");
    rig.type_into("sync-email", "ana@example.com");
    rig.type_into("sync-invite", "DBF-7Q2M-XKLD");
    rig.click("sync-primary");
    let second = rig.last_id();
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Failed(Reason::Offline));
    rig.assert_drawn(&["sync-server"], &["sync-word-grid", "sync-dialog-banner"]);
    rig.flow(second, FlowStep::Words(Secret::new(phrase())));
    rig.assert_drawn(&["sync-word-grid"], &[]);
}

/// Escape, the cross and Cancel send `Cancel` and keep nothing.
#[gpui::test]
fn closing_at_each_step_cancels_the_flow_and_clears_it(cx: &mut TestAppContext) {
    let mut rig = open(cx);

    for (step, how) in [(0, "escape"), (1, "modal-close"), (2, "sync-cancel")] {
        let flow = match step {
            0 => create_sent(&mut rig),
            1 => {
                let flow = create_sent(&mut rig);
                rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
                flow
            }
            _ => create_asked(&mut rig),
        };
        let typed = held(&mut rig);

        if how == "escape" {
            rig.press(how);
        } else {
            rig.click(how);
        }

        assert!(!rig.open_now(), "{how}");
        assert!(matches!(
            rig.sent().last(),
            Some(Request::Cancel(id)) if *id == flow
        ));
        assert!(rig.all_empty(&typed), "{how}");
    }
}

#[gpui::test]
fn closing_the_window_cancels_the_flow(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = create_sent(&mut rig);
    let sync = rig.sync.clone();

    rig.window.update(|window, _| window.remove_window());
    let Rig {
        window, settings, ..
    } = rig;
    drop(settings);
    let cx: &mut TestAppContext = window;
    cx.run_until_parked();
    // Releases are flushed with the next update.
    cx.update(|_| {});
    cx.run_until_parked();

    cx.update(|cx| {
        assert!(matches!(
            sync.read(cx).sent().last(),
            Some((_, Request::Cancel(id))) if *id == flow
        ));
    });
}

#[gpui::test]
fn a_worker_that_crashed_closes_the_dialog(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    create_sent(&mut rig);

    rig.state(SyncState {
        status: Status::Stopped(StoppedReason::Crashed),
        ..SyncState::default()
    });

    assert!(!rig.open_now());
}

#[gpui::test]
fn an_unfinished_creation_goes_on_at_the_step_the_worker_says(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Creating],
        ..off()
    });
    rig.open_from("sync-continue-creating");
    let flow = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::Continue(FlowKind::Creating)]
    ));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Creating\u{2026}");

    rig.working(flow, flow, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The connection was lost. Keep your 24 words."
    );
    rig.click("sync-primary");
    let retried = rig.last_id();
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::TryAgain)) if *id == flow
    ));

    rig.working(flow, retried, Reason::NeedsDetails);
    rig.assert_drawn(
        &["sync-email", "sync-invite"],
        &["sync-server", "sync-name", "sync-dialog-banner"],
    );
}

fn recover_form(rig: &mut Rig<'_>, words: &str) -> RequestId {
    rig.state(off());
    rig.open_from("sync-recover");
    rig.type_into("sync-server", "https://sync.example.com");
    rig.type_into("sync-email", "ana@example.com");
    rig.paste_into("sync-words-input", words);
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

#[gpui::test]
fn recover_takes_pasted_words_and_places_each_error(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let spaced = format!(
        "  {}\n\n\t{}  \n",
        WORDS[..12].join("   "),
        WORDS[12..].join("\n")
    );
    let first = recover_form(&mut rig, &spaced);

    let sent = rig.sent();
    let [
        Request::Recover {
            server,
            email,
            words,
            name,
        },
    ] = sent.as_slice()
    else {
        panic!("{sent:?}");
    };
    assert_eq!(server, "https://sync.example.com");
    assert_eq!(email.expose(), "ana@example.com");
    assert_eq!(words.expose(), phrase());
    assert!(!name.is_empty());
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Recovering\u{2026}");
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Close"));
    assert!(!rig.exposed(&capture).contains("velvet"));

    rig.answer(first, Answer::Failed(Reason::UnknownWords(vec![11])));
    assert_eq!(
        rig.text_of(&capture, "sync-words-error"),
        "Word 11 is not in the word list"
    );

    let second = answer_again(&mut rig);
    rig.answer(second, Answer::Failed(Reason::WordsRefused));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "These words do not open this account"
    );
    assert!(!rig.drawn("sync-words-error"));

    let third = answer_again(&mut rig);
    rig.working(third, third, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The connection was lost"
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    let retried = answer_again(&mut rig);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::TryAgain)) if *id == third
    ));

    rig.flow(third, FlowStep::Closed);
    rig.answer(retried, Answer::Done);
    assert!(!rig.open_now());
}

#[gpui::test]
fn a_recovery_that_was_cut_takes_its_words_or_starts_over(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Recovering],
        ..off()
    });
    rig.open_from("sync-continue-recovering");
    let flow = rig.last_id();
    rig.flow(flow, FlowStep::NeedsWords);
    rig.answer(flow, Answer::Done);
    rig.assert_drawn(
        &["sync-words-input"],
        &["sync-server", "sync-email", "sync-name", "sync-start-over"],
    );

    rig.paste_into("sync-words-input", &phrase());
    let given = answer_again(&mut rig);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::Words(words))) if *id == flow && words.expose() == phrase()
    ));
    rig.answer(given, Answer::Failed(Reason::OtherWords));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Use the words this recovery started with, or start over."
    );

    rig.click("sync-start-over");
    rig.settle();
    let sent = rig.sent();
    assert!(matches!(
        &sent[sent.len() - 2..],
        [
            Request::Cancel(id),
            Request::Discard(FlowKind::Recovering)
        ] if *id == flow
    ));
    rig.assert_drawn(
        &["sync-server", "sync-email", "sync-name", "sync-words-input"],
        &["sync-dialog-banner", "sync-start-over"],
    );
}

fn change_sent(rig: &mut Rig<'_>) -> RequestId {
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-change-words");
    rig.paste_into("sync-words-input", &phrase());
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

/// The change at the step that shows the new words and asks three back.
fn change_answered(rig: &mut Rig<'_>) -> (RequestId, RequestId) {
    let flow = change_sent(rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    rig.click("sync-primary");
    let written = rig.last_id();
    rig.flow(flow, FlowStep::AskWords([3, 11, 19]));
    rig.answer(written, Answer::Done);

    (flow, answer_words(rig))
}

#[gpui::test]
fn change_sends_the_present_words_and_shows_the_new_ones(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-change-words");
    rig.paste_into("sync-words-input", &phrase());
    rig.press("tab");
    rig.enter_on_focused();
    assert!(rig.sent().is_empty(), "Tab left the field for the checkbox");
    rig.click("sync-seen");
    rig.click("sync-seen");
    rig.settle();
    rig.click("sync-primary");
    rig.settle();
    let flow = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::ChangeWords { words, seen_by_others: true }] if words.expose() == phrase()
    ));

    rig.answer(flow, Answer::Failed(Reason::WordsRefused));
    assert_eq!(
        rig.text_of(&capture, "sync-words-error"),
        "These are not your present words"
    );

    let flow = answer_again(&mut rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    assert!(
        rig.text_of(&capture, "sync-dialog")
            .contains("Your new 24 words")
    );
    rig.click("sync-primary");
    let written = rig.last_id();
    rig.flow(flow, FlowStep::AskWords([3, 11, 19]));
    rig.answer(written, Answer::Done);
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Change the words");

    answer_words(&mut rig);
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Changing\u{2026}");
}

#[gpui::test]
fn missing_keys_keep_the_focus_on_cancel(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = change_sent(&mut rig);
    rig.flow(flow, FlowStep::LoseKeys(2));
    rig.answer(flow, Answer::Done);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "This device does not hold some keys: the new words will not recover what they protect. \
         Another device may have them."
    );

    rig.enter_on_focused();
    assert!(!rig.open_now());
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));

    let flow = change_sent(&mut rig);
    rig.flow(flow, FlowStep::LoseKeys(2));
    rig.answer(flow, Answer::Done);
    rig.click("sync-primary");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::GiveUpKeys)) if *id == flow
    ));
}

#[gpui::test]
fn how_a_change_ends_stays_on_the_screen_unless_it_was_made(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);

    let (flow, asked) = change_answered(&mut rig);
    rig.working(flow, asked, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Keep both sets of words until this is confirmed."
    );
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Not now"));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    let retried = answer_again(&mut rig);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::TryAgain)) if *id == flow
    ));
    rig.flow(flow, FlowStep::WordsOutcome(Words::New));
    rig.flow(flow, FlowStep::Closed);
    rig.answer(retried, Answer::Done);
    assert!(!rig.open_now());

    let (flow, asked) = change_answered(&mut rig);
    rig.flow(flow, FlowStep::WordsOutcome(Words::Old));
    rig.flow(flow, FlowStep::Closed);
    rig.answer(asked, Answer::Done);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The change was not made. The old words still work; destroy the new ones."
    );
    rig.assert_drawn(&["sync-primary"], &["sync-cancel"]);
    rig.click("sync-primary");
    assert!(!rig.open_now());

    let (flow, asked) = change_answered(&mut rig);
    rig.flow(flow, FlowStep::WordsOutcome(Words::Neither));
    rig.flow(flow, FlowStep::Closed);
    rig.answer(asked, Answer::Done);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The words were changed from another device. If it was not you, turn off sync here and \
         create a new account."
    );
    rig.click("sync-turn-off-here");
    rig.settle();
    assert_eq!(rig.requested(), Some(SyncDialog::TurnOff));
    rig.assert_drawn(&["sync-delete-local"], &["sync-turn-off-here"]);
}

#[gpui::test]
fn every_control_of_the_dialogs_has_a_keyboard_path(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use crate::settings::keyboard_tests::{SYNC_DIALOG_SURFACE, SYNC_SURFACE};
    use dbflux_ui_base::keyboard_coverage::{Coverage, MODAL_CHROME};

    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let check = |rig: &mut Rig<'_>, expected: &str| {
        rig.settle();
        let covered = Coverage::new(SETTINGS)
            .with_surface(SYNC_SURFACE)
            .with_surface(SYNC_DIALOG_SURFACE)
            .with_surface(MODAL_CHROME)
            .assert_covered(&capture.frame(rig.window));
        assert!(
            covered.iter().any(|id| id == expected),
            "{expected} in {covered:?}"
        );
    };

    let flow = create_sent(&mut rig);
    check(&mut rig, "sync-invite-help");
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    check(&mut rig, "sync-copy-words");
    check(&mut rig, "sync-words-help");
    rig.press("escape");

    rig.state(member(Status::UpToDate));
    rig.open_from("sync-change-words");
    check(&mut rig, "sync-seen");
    check(&mut rig, "sync-seen-help");
    rig.press("escape");

    let (flow, asked) = change_answered(&mut rig);
    rig.flow(flow, FlowStep::WordsOutcome(Words::Neither));
    rig.flow(flow, FlowStep::Closed);
    rig.answer(asked, Answer::Done);
    check(&mut rig, "sync-turn-off-here");
}

/// A keyring in memory: never the one of the system.
#[derive(Default)]
struct MemoryRing(std::sync::Mutex<std::collections::BTreeMap<String, String>>);

impl dbflux_sync_client::Keyring for MemoryRing {
    fn store(
        &self,
        key: &dbflux_sync_client::KeyRef,
        secret: &str,
    ) -> Result<(), dbflux_sync_client::KeyringError> {
        let mut entries = self.0.lock().expect("ring");
        entries.insert(key.name(), secret.to_owned());
        Ok(())
    }

    fn load(
        &self,
        key: &dbflux_sync_client::KeyRef,
    ) -> Result<zeroize::Zeroizing<String>, dbflux_sync_client::KeyringError> {
        let held = self.0.lock().expect("ring").get(&key.name()).cloned();
        held.map(zeroize::Zeroizing::new)
            .ok_or(dbflux_sync_client::KeyringError::NotFound)
    }

    fn delete(
        &self,
        key: &dbflux_sync_client::KeyRef,
    ) -> Result<(), dbflux_sync_client::KeyringError> {
        let held = self.0.lock().expect("ring").remove(&key.name());
        held.map(drop)
            .ok_or(dbflux_sync_client::KeyringError::NotFound)
    }
}

/// The section over the real worker, whose server is a double.
pub(super) fn open_live(cx: &mut TestAppContext) -> Rig<'_> {
    open_with(cx, |app_state, cx| {
        dbflux_ui_base::sync::test_support::start_live(
            app_state,
            Arc::new(MemoryRing::default()),
            cx,
        )
    })
}

impl Rig<'_> {
    /// Waits for what the worker does on its own thread.
    pub(super) fn until(&mut self, what: &str, holds: impl Fn(&mut Self) -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        loop {
            self.settle();
            if holds(self) {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "never: {what}");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }

    /// The words the dialog asks back.
    pub(super) fn asked_positions(&mut self) -> [usize; 3] {
        let section = self.section();
        self.window.update(|_, cx| {
            let dialog = section.read(cx).dialog.clone().expect("a dialog");
            match &dialog.read(cx).screen {
                super::screen::Screen::Ask(form) => form.positions,
                _ => unreachable!("the words are asked"),
            }
        })
    }

    /// Nothing of the worker moves the section under a click any more.
    pub(super) fn wait_until_synced(&mut self) {
        self.until("up to date", |rig| {
            rig.window.update(|_, cx| {
                let state = rig.sync.read(cx).state();
                state.status == Status::UpToDate && state.kinds.iter().all(|kind| !kind.waiting)
            })
        });
    }

    pub(super) fn has_account(&mut self) -> bool {
        self.window
            .update(|_, cx| self.sync.read(cx).state().account.is_some())
    }
}

#[gpui::test]
fn an_account_is_created_through_the_worker(cx: &mut TestAppContext) {
    let world = dbflux_sync_client::test_support::World::empty();
    let mut rig = open_live(cx);
    rig.until("off", |rig| rig.drawn("sync-create"));

    rig.open_from("sync-create");
    rig.window.simulate_input(world.origin().as_str());
    rig.type_into("sync-email", "bo@example.com");
    rig.type_into("sync-invite", "DBF-7Q2M-XKLD");
    rig.click("sync-primary");
    rig.until("the words", |rig| rig.drawn("sync-word-grid"));

    rig.click("sync-copy-words");
    let words = rig
        .window
        .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()))
        .expect("the copied words");
    let words: Vec<&str> = words.split(' ').collect();
    assert_eq!(words.len(), 24);

    rig.click("sync-primary");
    rig.until("the positions", |rig| rig.drawn("sync-word-2"));
    let section = rig.section();
    let positions = rig.window.update(|_, cx| {
        let dialog = section.read(cx).dialog.clone().expect("a dialog");
        match &dialog.read(cx).screen {
            super::screen::Screen::Ask(form) => form.positions,
            _ => unreachable!("the words are asked"),
        }
    });
    for (field, position) in ["sync-word-0", "sync-word-1", "sync-word-2"]
        .into_iter()
        .zip(positions)
    {
        rig.type_into(field, words[position - 1]);
    }
    rig.click("sync-primary");

    rig.until("an account", |rig| {
        !rig.drawn("sync-dialog") && rig.has_account()
    });
    rig.until("the section", |rig| rig.drawn("sync-devices"));
}

#[gpui::test]
fn an_account_is_recovered_through_the_worker(cx: &mut TestAppContext) {
    let (world, _laptop, words) = dbflux_sync_client::test_support::account();
    let mut rig = open_live(cx);
    rig.until("off", |rig| rig.drawn("sync-recover"));

    rig.open_from("sync-recover");
    rig.window.simulate_input(world.origin().as_str());
    rig.type_into("sync-email", "ana@example.com");
    rig.paste_into("sync-words-input", &words);
    rig.click("sync-primary");

    rig.until("an account", |rig| {
        !rig.drawn("sync-dialog") && rig.has_account()
    });
    rig.until("the section", |rig| rig.drawn("sync-devices"));
}

#[gpui::test]
fn the_endings_no_request_asks_for_are_told(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);

    let flow = change_sent(&mut rig);
    rig.answer(flow, Answer::Failed(Reason::WordsChanged));
    assert!(
        rig.text_of(&capture, "sync-dialog-banner")
            .starts_with("The words were changed from another device.")
    );
    rig.press("escape");

    let (flow, asked) = change_answered(&mut rig);
    rig.flow(flow, FlowStep::WordsOutcome(Words::Earlier));
    rig.flow(flow, FlowStep::Closed);
    rig.answer(asked, Answer::Done);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Only the words of an earlier change open the account now."
    );
    rig.click("sync-primary");
    assert!(!rig.open_now());

    let flow = create_sent(&mut rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    let (_, reported) = dbflux_ui_base::user_error::capture::capture_user_error_events(|| {
        rig.flow(flow, FlowStep::Ended(Reason::Revoked));
        rig.flow(flow, FlowStep::Closed);
    });
    assert_eq!(reported.len(), 1);
    assert!(!rig.open_now());

    rig.state(SyncState {
        unfinished: vec![FlowKind::Creating],
        ..off()
    });
    rig.open_from("sync-continue-creating");
    let flow = rig.last_id();
    rig.working(flow, flow, Reason::NeedsDetails);
    rig.type_into("sync-email", "ana@example.com");
    rig.type_into("sync-invite", "DBF-7Q2M-XKLD");
    let given = answer_again(&mut rig);
    rig.working(flow, given, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The connection was lost. Keep your 24 words."
    );
}

/// W2: the server and the name of the device are refused under their fields.
#[gpui::test]
fn a_bad_address_or_name_is_said_under_its_field(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let first = create_sent(&mut rig);

    rig.answer(first, Answer::Failed(Reason::ServerAddress));
    assert_eq!(
        rig.text_of(&capture, "sync-server-error"),
        "This is not a server address"
    );
    assert!(!rig.drawn("sync-dialog-banner"));

    let second = answer_again(&mut rig);
    rig.answer(second, Answer::Failed(Reason::DeviceName));
    assert_eq!(
        rig.text_of(&capture, "sync-name-error"),
        "This name is too long"
    );
}

/// W3: the server's answer, or the verb of the dialog.
#[gpui::test]
fn any_other_failure_says_the_answer_of_the_server_or_what_was_not_done(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = create_sent(&mut rig);
    rig.answer(flow, Answer::Failed(Reason::Server(Some(503))));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The server answered 503."
    );
    let again = answer_again(&mut rig);
    rig.answer(again, Answer::Failed(Reason::TryAgain));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not create the account"
    );
    rig.press("escape");

    let flow = recover_form(&mut rig, &phrase());
    rig.answer(flow, Answer::Failed(Reason::TryAgain));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not recover the account"
    );
    rig.press("escape");

    let flow = change_sent(&mut rig);
    rig.answer(flow, Answer::Failed(Reason::Server(None)));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not change the words"
    );
}

/// W4: any text can be sent, and a wrong number of words is said.
#[gpui::test]
fn a_wrong_number_of_words_is_said_under_the_field(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let short = WORDS[..23].join(" ");
    rig.state(off());
    rig.open_from("sync-recover");
    rig.type_into("sync-server", "https://sync.example.com");
    rig.type_into("sync-email", "ana@example.com");
    rig.paste_into("sync-words-input", &short);
    rig.click("sync-primary");
    rig.settle();

    assert!(rig.sent().is_empty());
    assert_eq!(rig.text_of(&capture, "sync-words-error"), "23 of 24 words");

    rig.paste_into("sync-words-input", " walnut");
    assert!(!rig.drawn("sync-words-error"), "it goes as they are edited");
    rig.click("sync-primary");
    assert!(matches!(rig.sent().as_slice(), [Request::Recover { .. }]));
}

/// W1: a click outside closes only a first form.
#[gpui::test]
fn a_click_outside_does_not_close_a_dialog_past_its_first_form(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let outside = gpui::point(gpui::px(4.0), gpui::px(4.0)); // guardrail-allow: a click
    let click_outside = |rig: &mut Rig<'_>| {
        rig.window
            .simulate_click(outside, gpui::Modifiers::default());
        rig.settle();
    };

    rig.state(off());
    rig.open_from("sync-create");
    click_outside(&mut rig);
    assert!(!rig.open_now(), "a first form closes");

    let flow = create_sent(&mut rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    click_outside(&mut rig);
    assert!(rig.open_now(), "the words are shown once");
    rig.press("escape");
    assert!(!rig.open_now());
}

#[gpui::test]
fn what_goes_on_with_nothing_to_show_yet_is_not_an_empty_dialog(cx: &mut TestAppContext) {
    for (button, kind) in [
        ("sync-continue-joining", FlowKind::Joining),
        ("sync-continue-creating", FlowKind::Creating),
    ] {
        let mut rig = open(cx);
        let mut state = off();
        state.unfinished = vec![kind];
        rig.state(state);

        rig.click(button);
        rig.settle();

        rig.assert_drawn(&["sync-dialog", "sync-dialog-working"], &[]);
    }
}

#[gpui::test]
fn a_wrong_word_is_not_said_any_more_once_its_field_changes(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    create_asked(&mut rig);
    let step = answer_words(&mut rig);
    rig.answer(step, Answer::Failed(Reason::WrongWords(vec![3, 11])));
    rig.assert_drawn(&["sync-word-0-error", "sync-word-1-error"], &[]);

    rig.type_into("sync-word-0", "x");

    rig.assert_drawn(&["sync-word-1-error"], &["sync-word-0-error"]);
}

/// Rests the pointer on `id` until its "?" opens.
fn rest_on(rig: &mut Rig<'_>, id: &'static str) {
    // One that was closed under the pointer waits for it to leave.
    rig.window.simulate_mouse_move(
        gpui::point(gpui::px(1.0), gpui::px(1.0)),
        None,
        gpui::Modifiers::default(),
    );
    // A dialog is still coming in just after it opens.
    rig.window
        .executor()
        .advance_clock(std::time::Duration::from_secs(1));
    rig.settle();
    let position = rig
        .window
        .debug_bounds(id)
        .expect("the trigger is drawn")
        .center();
    rig.window
        .simulate_mouse_move(position, None, gpui::Modifiers::default());
    rig.window
        .executor()
        .advance_clock(std::time::Duration::from_secs(1));
    rig.settle();
}

#[gpui::test]
fn escape_on_an_open_help_closes_only_it_in_a_dialog(cx: &mut TestAppContext) {
    let body = "sync-invite-help-help-body";
    let mut rig = open(cx);
    rig.state(off());
    rig.open_from("sync-create");

    rig.click("sync-invite-help");
    rig.settle();
    assert!(rig.drawn(body), "open after the click");
    rig.press("escape");
    rig.assert_drawn(&["sync-dialog"], &[body]);

    rest_on(&mut rig, "sync-invite-help");
    assert!(rig.drawn(body), "open by hover");
    rig.press("escape");
    rig.assert_drawn(&["sync-dialog"], &[body]);

    rig.press("escape");
    rig.assert_drawn(&[], &["sync-dialog"]);
}

#[gpui::test]
fn escape_on_an_open_help_closes_only_it_in_the_section(cx: &mut TestAppContext) {
    let body = "sync-title-help-help-body";
    let mut rig = open(cx);
    rig.state(off());

    rig.click("sync-title-help");
    rig.settle();
    rig.assert_drawn(&[body], &[]);
    rig.press("escape");
    rig.assert_drawn(&["sync-create"], &[body]);

    rest_on(&mut rig, "sync-title-help");
    rig.assert_drawn(&[body], &[]);
    rig.press("escape");
    rig.assert_drawn(&["sync-create"], &[body]);
}

#[gpui::test]
fn what_is_refused_goes_when_its_field_changes(cx: &mut TestAppContext) {
    for (reason, error, field) in [
        (Reason::ServerAddress, "sync-server-error", "sync-server"),
        (Reason::DeviceName, "sync-name-error", "sync-name"),
        (Reason::Offline, "sync-dialog-banner", "sync-server"),
    ] {
        let mut rig = open(cx);
        let create = create_sent(&mut rig);
        rig.answer(create, Answer::Failed(reason));
        rig.assert_drawn(&[error], &[]);

        rig.type_into("sync-email", "x");
        rig.assert_drawn(&[error], &[]);
        rig.type_into(field, "x");
        rig.assert_drawn(&[], &[error]);
    }

    let mut rig = open(cx);
    let change = change_sent(&mut rig);
    rig.answer(change, Answer::Failed(Reason::WordsRefused));
    rig.assert_drawn(&["sync-words-error"], &[]);
    rig.type_into("sync-words-input", " x");
    rig.assert_drawn(&[], &["sync-words-error"]);
}

fn clipboard(rig: &mut Rig<'_>) -> String {
    rig.window
        .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()))
        .unwrap_or_default()
}

/// The new words of a creation or of a change, copied.
fn copied_words(rig: &mut Rig<'_>, change: bool) -> RequestId {
    let flow = if change {
        change_sent(rig)
    } else {
        create_sent(rig)
    };
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    rig.click("sync-copy-words");
    rig.settle();
    assert_eq!(clipboard(rig), phrase());

    flow
}

#[gpui::test]
fn the_copied_words_leave_the_clipboard_with_the_dialog(cx: &mut TestAppContext) {
    for change in [false, true] {
        for way in ["escape", "modal-close", "sync-cancel", "the end"] {
            let mut rig = open(cx);
            let flow = copied_words(&mut rig, change);

            // Past the words, the dialog still holds them on the clipboard.
            rig.click("sync-primary");
            let written = rig.last_id();
            rig.flow(flow, FlowStep::AskWords([3, 11, 19]));
            rig.answer(written, Answer::Done);
            assert_eq!(clipboard(&mut rig), phrase(), "{way}");

            match way {
                "escape" => rig.press("escape"),
                "the end" => {
                    let step = answer_words(&mut rig);
                    rig.flow(flow, FlowStep::Closed);
                    rig.answer(step, Answer::Done);
                }
                button => rig.click(button),
            }
            rig.settle();

            rig.assert_drawn(&[], &["sync-dialog"]);
            assert_eq!(clipboard(&mut rig), "", "{way}, change: {change}");
        }
    }
}

#[gpui::test]
fn closing_the_window_empties_the_copied_words(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    copied_words(&mut rig, false);

    rig.window.update(|window, _| window.remove_window());
    let Rig {
        window, settings, ..
    } = rig;
    drop(settings);
    let cx: &mut TestAppContext = window;
    cx.run_until_parked();
    // Releases are flushed with the next update.
    cx.update(|_| {});
    cx.run_until_parked();

    let left = cx.update(|cx| cx.read_from_clipboard().and_then(|item| item.text()));
    assert_eq!(left.unwrap_or_default(), "");
}

#[gpui::test]
fn what_was_copied_after_the_words_stays(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    copied_words(&mut rig, false);
    rig.window
        .update(|_, cx| cx.write_to_clipboard(ClipboardItem::new_string("mine".to_owned())));

    rig.press("escape");

    assert_eq!(clipboard(&mut rig), "mine");
}

/// A keyring that cannot be used, as `KeyringError` says it.
struct Unusable(dbflux_sync_client::KeyringError);

impl dbflux_sync_client::Keyring for Unusable {
    fn store(
        &self,
        _key: &dbflux_sync_client::KeyRef,
        _secret: &str,
    ) -> Result<(), dbflux_sync_client::KeyringError> {
        Err(self.0)
    }

    fn load(
        &self,
        _key: &dbflux_sync_client::KeyRef,
    ) -> Result<zeroize::Zeroizing<String>, dbflux_sync_client::KeyringError> {
        Err(self.0)
    }

    fn delete(
        &self,
        _key: &dbflux_sync_client::KeyRef,
    ) -> Result<(), dbflux_sync_client::KeyringError> {
        Err(self.0)
    }
}

fn without_a_keyring(cx: &mut TestAppContext, fault: dbflux_sync_client::KeyringError) {
    for button in ["sync-create", "sync-join", "sync-recover"] {
        let world = dbflux_sync_client::test_support::World::empty();
        let mut rig = open_with(cx, |app_state, cx| {
            dbflux_ui_base::sync::test_support::start_live(app_state, Arc::new(Unusable(fault)), cx)
        });
        let capture = FrameCapture::observe(rig.window);
        rig.until("off", |rig| rig.drawn(button));

        rig.open_from(button);
        rig.window.simulate_input(world.origin().as_str());
        match button {
            "sync-create" => {
                rig.type_into("sync-email", "bo@example.com");
                rig.type_into("sync-invite", "DBF-7Q2M-XKLD");
            }
            "sync-recover" => {
                rig.type_into("sync-email", "bo@example.com");
                rig.paste_into("sync-words-input", &phrase());
            }
            _ => rig.settle(),
        }
        rig.click("sync-primary");
        rig.until("the answer", |rig| !rig.drawn("sync-dialog"));

        let said = match fault {
            dbflux_sync_client::KeyringError::Locked => {
                "Sync stopped: the system keyring is locked"
            }
            _ => "Sync needs a system keyring",
        };
        assert_eq!(rig.text_of(&capture, "sync-status"), said, "{button}");
        rig.assert_drawn(
            &["sync-check-again"],
            &["sync-create", "sync-join", "sync-recover"],
        );

        rig.click("sync-check-again");
        rig.settle();
        rig.assert_drawn(
            &["sync-create", "sync-join", "sync-recover"],
            &["sync-status"],
        );
    }
}

#[gpui::test]
fn without_a_keyring_nothing_starts_and_the_section_says_it(cx: &mut TestAppContext) {
    without_a_keyring(cx, dbflux_sync_client::KeyringError::Unavailable);
}

#[gpui::test]
fn with_a_locked_keyring_nothing_starts_and_the_section_says_it(cx: &mut TestAppContext) {
    without_a_keyring(cx, dbflux_sync_client::KeyringError::Locked);
}

/// The second click of a double click on whatever `id` now is.
fn click_again(rig: &mut Rig<'_>, id: &'static str) {
    let position = rig
        .window
        .debug_bounds(id)
        .expect("the button is drawn")
        .center();
    rig.window.simulate_event(gpui::MouseDownEvent {
        button: gpui::MouseButton::Left,
        position,
        modifiers: gpui::Modifiers::default(),
        click_count: 2,
        first_mouse: false,
    });
    rig.window.simulate_event(gpui::MouseUpEvent {
        button: gpui::MouseButton::Left,
        position,
        modifiers: gpui::Modifiers::default(),
        click_count: 2,
    });
    rig.settle();
}

#[gpui::test]
fn a_double_click_never_confirms_what_the_first_click_brought_up(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-turn-off");
    rig.click("sync-primary");
    let asked = rig.last_id();
    rig.answer(asked, Answer::Failed(Reason::Offline));
    assert_eq!(rig.sent().len(), 1);

    click_again(&mut rig, "sync-primary");

    assert_eq!(rig.sent().len(), 1, "turn off anyway");
}

#[gpui::test]
fn a_double_click_on_continue_does_not_skip_the_words(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = create_sent(&mut rig);
    rig.flow(flow, FlowStep::Words(Secret::new(phrase())));
    rig.answer(flow, Answer::Done);
    assert_eq!(rig.sent().len(), 1);

    click_again(&mut rig, "sync-primary");

    assert_eq!(rig.sent().len(), 1);
    rig.assert_drawn(&["sync-word-grid"], &[]);
}

#[gpui::test]
fn what_to_delete_does_not_change_while_sync_is_turned_off(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-turn-off");
    rig.click("sync-delete-local");
    rig.click("sync-primary");
    let asked = rig.last_id();

    rig.click("sync-delete-local");
    rig.answer(asked, Answer::Failed(Reason::Offline));
    rig.click("sync-primary");

    assert!(matches!(
        rig.sent().last(),
        Some(Request::TurnOff {
            delete_local: true,
            without_server: true
        })
    ));
}

#[gpui::test]
fn what_to_delete_does_not_change_while_a_kind_is_stopped(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-kind-snippet");
    rig.click("sync-delete-kind");
    rig.click("sync-primary");
    let asked = rig.last_id();

    rig.click("sync-delete-kind");
    rig.answer(asked, Answer::Failed(Reason::Offline));
    rig.click("sync-primary");

    assert!(matches!(
        rig.sent().last(),
        Some(Request::SetKind {
            choice: dbflux_ui_base::sync::Choice::OffAndDelete,
            ..
        })
    ));
}

#[gpui::test]
fn a_failure_after_the_dialog_was_closed_is_still_told(cx: &mut TestAppContext) {
    for button in ["sync-turn-off", "sync-kind-snippet"] {
        let mut rig = open(cx);
        rig.state(member(Status::UpToDate));
        rig.open_from(button);
        rig.click("sync-primary");
        let asked = rig.last_id();
        rig.press("escape");
        rig.assert_drawn(&[], &["sync-dialog"]);

        let (_, reported) =
            capture_user_error_events(|| rig.answer(asked, Answer::Failed(Reason::Offline)));

        assert_eq!(reported.len(), 1, "{button}: {reported:?}");
    }
}

#[gpui::test]
fn a_dialog_that_cannot_send_as_it_opens_is_not_left_over_the_settings(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::Stopped(StoppedReason::Crashed)));
    let stopped = rig.window.update(|_, cx| dbflux_ui_base::sync::stop(cx));
    stopped.detach();
    rig.settle();
    let revoke: &'static str = Box::leak(
        format!(
            "sync-revoke-{}",
            crate::settings::sync_section::tests::device(2)
        )
        .into_boxed_str(),
    );

    rig.click(revoke);
    rig.settle();

    rig.assert_drawn(&[], &["sync-dialog"]);
}

#[gpui::test]
fn trying_a_recovery_again_takes_the_words_as_they_are_now(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let sent = recover_form(&mut rig, &phrase());
    rig.working(sent, sent, Reason::Offline);

    // Another phrase of as many words.
    rig.click("sync-words-input");
    let other = phrase().replace("walnut", "zebra");
    rig.window
        .update(|_, cx| cx.write_to_clipboard(ClipboardItem::new_string(other)));
    rig.press("ctrl-a");
    rig.press("ctrl-v");
    rig.click("sync-primary");

    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(_, Step::Words(_)))
    ));
}

#[gpui::test]
fn starting_over_a_recovery_that_is_already_gone_says_nothing(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let sent = recover_form(&mut rig, &phrase());
    rig.working(sent, sent, Reason::OtherWords);
    rig.click("sync-start-over");
    rig.settle();
    let discard = rig.last_id();

    rig.answer(
        discard,
        Answer::Refused(dbflux_app::sync::worker::Refused::NotNow),
    );

    rig.assert_drawn(&["sync-server"], &["sync-dialog-banner"]);
}

impl Rig<'_> {
    /// What the open dialog was asked for.
    pub(in crate::settings) fn requested(&mut self) -> Option<SyncDialog> {
        let section = self.section();
        self.window.update(|_, cx| {
            let dialog = section.read(cx).dialog.clone()?;
            let dialog = dialog.read(cx);
            let asked = match (dialog.kind, dialog.continuing) {
                (kind, true) => SyncDialog::Continue(kind.flow()?),
                (DialogKind::Create, _) => SyncDialog::CreateAccount,
                (DialogKind::Recover, _) => SyncDialog::Recover,
                (DialogKind::Change, _) => SyncDialog::ChangeWords,
                (DialogKind::Join, _) => SyncDialog::AddThisDevice,
                (DialogKind::Approve, _) => SyncDialog::AddDevice,
                (DialogKind::Revoke(device), _) => SyncDialog::Revoke(device?),
                (DialogKind::TurnOff, _) => SyncDialog::TurnOff,
                (DialogKind::FirstSync(kind), _) => SyncDialog::Kind {
                    kind: kind?,
                    turn_on: true,
                },
                (DialogKind::KindOff(kind), _) => SyncDialog::Kind {
                    kind,
                    turn_on: false,
                },
            };

            Some(asked)
        })
    }
}

#[gpui::test]
fn refused_words_are_not_said_any_more_once_they_change(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let sent = recover_form(&mut rig, &phrase());
    rig.working(sent, sent, Reason::WordsRefused);
    rig.assert_drawn(&["sync-dialog-banner"], &[]);

    rig.type_into("sync-words-input", "x");

    rig.assert_drawn(&[], &["sync-dialog-banner"]);
}

/// What the fields of the dialog hold.
fn values(rig: &mut Rig<'_>) -> Vec<String> {
    let fields = held(rig);
    rig.window.update(|_, cx| {
        fields
            .iter()
            .filter_map(gpui::WeakEntity::upgrade)
            .map(|field| field.read(cx).value().to_string())
            .collect()
    })
}

fn holds_still(rig: &mut Rig<'_>, ids: &[&str]) {
    for id in ids {
        let before = values(rig);
        rig.type_into(id, "x");
        assert_eq!(values(rig), before, "{id} moved while its request ran");
    }
}

#[gpui::test]
fn the_fields_of_a_create_do_not_move_while_it_runs(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    create_sent(&mut rig);

    holds_still(
        &mut rig,
        &["sync-server", "sync-email", "sync-invite", "sync-name"],
    );
}

#[gpui::test]
fn the_other_fields_of_a_form_do_not_move_while_it_runs(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = create_asked(&mut rig);
    answer_words(&mut rig);
    assert!(rig.sent().len() > 1, "{flow:?}");
    holds_still(&mut rig, &["sync-word-0"]);

    let mut rig = open(cx);
    rig.state(off());
    rig.open_from("sync-join");
    rig.type_into("sync-server", "https://sync.example.com");
    rig.click("sync-primary");
    rig.settle();
    holds_still(&mut rig, &["sync-server", "sync-name"]);

    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-add-device");
    rig.type_into("sync-code-input", "ABCD");
    rig.click("sync-primary");
    rig.settle();
    holds_still(&mut rig, &["sync-code-input"]);

    let mut rig = open(cx);
    recover_form(&mut rig, &phrase());
    holds_still(&mut rig, &["sync-server", "sync-email", "sync-name"]);
}

#[gpui::test]
fn the_words_and_their_box_do_not_move_while_a_change_runs(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = change_sent(&mut rig);

    rig.click("sync-seen");
    rig.type_into("sync-words-input", "x");
    rig.answer(flow, Answer::Failed(Reason::Offline));
    rig.click("sync-primary");
    rig.settle();

    assert_ne!(rig.last_id(), flow, "it was sent again");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::ChangeWords { words, seen_by_others: false }) if words.expose() == phrase()
    ));
}
