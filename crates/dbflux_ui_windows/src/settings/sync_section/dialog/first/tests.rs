#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
// The keyring double implements a trait whose methods return a `Result`.
#![allow(clippy::unwrap_in_result)]

use std::path::PathBuf;

use dbflux_app::sync::worker::{
    Answer, FlowStep, KindInfo, PreviewView, Reason, Request, RequestId, Status, Step,
    StoppedReason, SyncState,
};
use dbflux_storage::{GateReason, SnippetDraft, SyncCollection};
use dbflux_sync_client::test_support::{Reply, World};
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use dbflux_ui_base::sync::{Difference, FirstSyncCounts, KindState};
use dbflux_ui_base::toast::ToastGlobal;
use gpui::{AppContext as _, TestAppContext};

use crate::settings::snippets_section::SnippetsSection;

use crate::settings::sync_section::dialog::tests::{answer_again, open_live};
use crate::settings::sync_section::tests::{Rig, member, off, open};

const BOX: &str = "sync-kind-snippet";

/// An account that has snippets on and this device not yet.
fn waiting() -> SyncState {
    let mut state = member(Status::UpToDate);
    for kind in &mut state.kinds {
        if kind.kind == SyncCollection::Snippet {
            *kind = KindInfo {
                kind: SyncCollection::Snippet,
                items: 3,
                state: KindState::Off,
                waiting: true,
            };
        }
    }

    state
}

fn view(here: usize, account: usize, differences: Vec<Difference>) -> FlowStep {
    let counts = FirstSyncCounts {
        added_here: here,
        added_to_account: account,
        equal: 9,
        conflicts: differences.len(),
    };

    FlowStep::Preview(Box::new(PreviewView {
        kinds: vec![(SyncCollection::Snippet, counts)],
        differences,
        stays_here: Vec::new(),
        unreadable: 0,
        backup: PathBuf::from("/tmp/dbflux/backups/before-sync-2026-12-24.db"),
    }))
}

fn differences() -> Vec<Difference> {
    vec![
        Difference::Prefix {
            kept: Some("Select active users".to_owned()),
            renamed: "Select latest orders".to_owned(),
            renamed_here: false,
            from: "sel".to_owned(),
            to: "sel-2".to_owned(),
        },
        Difference::Both {
            collection: SyncCollection::SavedSqlQuery,
            here: "Monthly churn".to_owned(),
            account: "Monthly churn (desk-pc)".to_owned(),
            here_becomes: "Monthly churn (thinkpad)".to_owned(),
        },
    ]
}

/// The box of a kind that waits, checked.
fn turned_on(rig: &mut Rig<'_>) -> RequestId {
    rig.state(waiting());
    rig.click(BOX);
    rig.settle();

    rig.last_id()
}

fn reviewing(rig: &mut Rig<'_>) -> RequestId {
    let flow = turned_on(rig);
    rig.flow(flow, view(12, 4, differences()));
    rig.answer(flow, Answer::Done);

    flow
}

fn accepted(rig: &mut Rig<'_>) -> Vec<RequestId> {
    rig.window.update(|_, cx| {
        rig.sync
            .read(cx)
            .sent()
            .iter()
            .filter(|(_, request)| matches!(request, Request::Step(_, Step::Accept)))
            .map(|(id, _)| *id)
            .collect()
    })
}

fn toast(rig: &mut Rig<'_>) -> Option<String> {
    rig.window
        .update(|_, cx| cx.global::<ToastGlobal>().host.read(cx).last_toast_title())
}

#[gpui::test]
fn a_kind_with_nothing_to_review_is_accepted_without_a_word(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = turned_on(&mut rig);
    assert!(matches!(rig.sent().as_slice(), [Request::Preview]));
    assert!(!rig.drawn("sync-dialog"));

    rig.flow(flow, view(12, 0, Vec::new()));
    assert!(!rig.drawn("sync-dialog"));
    let accept = accepted(&mut rig);
    assert_eq!(accept.len(), 1);

    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept[0], Answer::Done);
    assert!(!rig.drawn("sync-dialog"));
    assert_eq!(toast(&mut rig), None, "accepted, not finished");
    rig.state(synced_snippets(KindState::FirstSync));
    assert_eq!(toast(&mut rig), None, "at work");
    rig.state(synced_snippets(KindState::On));
    assert_eq!(toast(&mut rig).as_deref(), Some("First sync finished"));
}

#[gpui::test]
fn what_is_to_be_decided_is_reviewed_before_it_is_done(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = reviewing(&mut rig);
    assert!(accepted(&mut rig).is_empty());

    let shown = rig.text_of(&capture, "sync-dialog");
    for text in [
        "Review the first sync",
        "Added to this device",
        "12",
        "Added to your account",
        "The same on both",
        "Conflicts",
        "Your snippet, prefix",
        "Select active users",
        "Select latest orders",
        "incoming renamed to sel-2",
        "Saved query",
        "Monthly churn (desk-pc)",
        "both kept",
        "before-sync-2026-12-24.db",
    ] {
        assert!(shown.contains(text), "{text} in {shown}");
    }
    rig.assert_drawn(&["sync-conflicts-help"], &[]);
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Back up and sync");
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Not now"));

    let accept = answer_again(&mut rig);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::Accept)) if *id == flow
    ));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Syncing\u{2026}");

    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Done);
    assert!(!rig.open_now());
    assert_eq!(toast(&mut rig), None, "accepted, not finished");
    rig.state(synced_snippets(KindState::On));
    assert_eq!(toast(&mut rig).as_deref(), Some("First sync finished"));
}

#[gpui::test]
fn not_now_leaves_the_kinds_waiting(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = reviewing(&mut rig);

    rig.click("sync-cancel");

    assert!(!rig.open_now());
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));
    assert!(accepted(&mut rig).is_empty());
}

#[gpui::test]
fn a_backup_that_fails_is_said_with_the_error_of_the_system(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let error = "No space left on device (os error 28)";

    for silent in [false, true] {
        let flow = turned_on(&mut rig);
        if silent {
            rig.flow(flow, view(1, 0, Vec::new()));
            rig.answer(flow, Answer::Done);
        } else {
            rig.flow(flow, view(1, 1, differences()));
            rig.answer(flow, Answer::Done);
            rig.click("sync-primary");
        }
        let accept = *accepted(&mut rig).last().expect("accept");
        rig.flow(flow, view(1, 1, differences()));
        rig.answer(accept, Answer::Failed(Reason::Backup(error.to_owned())));

        assert_eq!(
            rig.text_of(&capture, "sync-dialog-banner"),
            format!("Could not save the backup: {error}")
        );
        assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
        rig.click("sync-primary");
        assert!(matches!(
            rig.sent().last(),
            Some(Request::Step(id, Step::Accept)) if *id == flow
        ));
        rig.press("escape");
    }
}

#[gpui::test]
fn a_review_that_is_out_of_date_says_the_general_line_and_looks_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = reviewing(&mut rig);
    let accept = answer_again(&mut rig);

    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Failed(Reason::ChangedElsewhere));

    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not finish the first sync"
    );
    rig.click("sync-primary");
    assert!(matches!(rig.sent().last(), Some(Request::Preview)));
}

/// Something of this device that would go up is to be shown too.
#[gpui::test]
fn what_this_device_would_add_is_reviewed(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = turned_on(&mut rig);

    rig.flow(flow, view(0, 2, Vec::new()));
    rig.answer(flow, Answer::Done);

    assert!(rig.drawn("sync-dialog"));
    assert!(accepted(&mut rig).is_empty());
}

#[gpui::test]
fn a_kind_the_account_has_off_is_turned_on_first(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let mut state = waiting();
    for kind in &mut state.kinds {
        kind.waiting = false;
    }
    rig.state(state.clone());
    rig.click(BOX);
    rig.settle();
    let asked = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::SetKind {
            kind: SyncCollection::Snippet,
            choice: dbflux_ui_base::sync::Choice::On
        }]
    ));
    assert!(!rig.drawn("sync-dialog"));

    rig.answer(asked, Answer::Done);
    assert!(matches!(rig.sent().last(), Some(Request::Preview)));
    let flow = rig.last_id();
    rig.flow(flow, view(0, 0, Vec::new()));
    let accept = accepted(&mut rig)[0];
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Done);

    rig.click(BOX);
    rig.settle();
    let asked = rig.last_id();
    assert!(matches!(rig.sent().last(), Some(Request::SetKind { .. })));
    rig.answer(asked, Answer::Failed(Reason::SpaceFull));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The space is full: delete some items first."
    );
}

#[gpui::test]
fn the_review_is_the_next_step_of_becoming_a_member(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    rig.open_from("sync-recover");
    rig.type_into("sync-server", "https://sync.example.com");
    rig.type_into("sync-email", "ana@example.com");
    rig.paste_into("sync-words-input", &["word"; 24].join(" "));
    rig.click("sync-primary");
    let flow = rig.last_id();

    // The kinds may wait before the dialog is closed.
    rig.state(waiting());
    assert!(!matches!(rig.sent().last(), Some(Request::Preview)));
    rig.flow(flow, FlowStep::Closed);
    rig.answer(flow, Answer::Done);
    assert!(matches!(rig.sent().last(), Some(Request::Preview)));

    let preview = rig.last_id();
    rig.flow(preview, view(1, 1, Vec::new()));
    rig.answer(preview, Answer::Done);
    rig.press("escape");
    let asked = rig.sent().len();
    rig.state(waiting());
    assert_eq!(rig.sent().len(), asked, "once");
}

fn words_of_the_new_account(rig: &mut Rig<'_>, world: &World) -> String {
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
    let listed: Vec<&str> = words.split(' ').collect();

    rig.click("sync-primary");
    rig.until("the positions", |rig| rig.drawn("sync-word-2"));
    let positions = rig.asked_positions();
    for (field, position) in ["sync-word-0", "sync-word-1", "sync-word-2"]
        .into_iter()
        .zip(positions)
    {
        rig.type_into(field, listed[position - 1]);
    }
    rig.click("sync-primary");

    words
}

fn add_snippet(rig: &mut Rig<'_>, name: &str, prefix: &str) {
    let draft = SnippetDraft {
        name: name.to_owned(),
        prefix: prefix.to_owned(),
        language: "sql".to_owned(),
        body: format!("select '{name}'"),
    };
    rig.window.update(|_, cx| {
        rig.app_state.update(cx, |state, _| {
            state.snippets.create(&draft).expect("snippet")
        });
    });
}

/// The user's own snippets, by name and prefix.
fn snippets(rig: &mut Rig<'_>) -> Vec<(String, String)> {
    rig.window.update(|_, cx| {
        rig.app_state.update(cx, |state, _| {
            state.snippets.load().expect("snippets");
            let mut own: Vec<(String, String)> = state
                .snippets
                .all()
                .into_iter()
                .filter(|snippet| snippet.builtin_key.is_none())
                .map(|snippet| (snippet.name, snippet.prefix))
                .collect();
            own.sort();
            own
        })
    })
}

fn snippets_on(rig: &mut Rig<'_>) -> bool {
    rig.window.update(|_, cx| {
        rig.sync
            .read(cx)
            .state()
            .kinds
            .iter()
            .any(|kind| kind.kind == SyncCollection::Snippet && kind.state == KindState::On)
    })
}

/// Recovers the account on a device with what `local` adds to it.
fn recover_with(rig: &mut Rig<'_>, world: &World, words: &str) {
    rig.until("off", |rig| rig.drawn("sync-recover"));
    rig.open_from("sync-recover");
    rig.window.simulate_input(world.origin().as_str());
    rig.type_into("sync-email", "bo@example.com");
    rig.paste_into("sync-words-input", words);
    rig.click("sync-primary");
}

/// An account with one snippet, made by a first device, and its words.
fn an_account_with_a_snippet(cx: &mut TestAppContext, world: &World) -> String {
    let mut rig = open_live(cx);
    add_snippet(&mut rig, "Select active users", "zz");
    let words = words_of_the_new_account(&mut rig, world);
    // What this device has goes up, so it is shown.
    rig.until("the review", |rig| {
        rig.drawn("sync-result-table") && rig.drawn("sync-primary")
    });
    rig.click("sync-primary");
    rig.until("synced", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
    rig.wait_until_synced();
    words
}

#[gpui::test]
fn a_first_sync_with_differences_is_reviewed_and_accepted_through_the_worker(
    cx: &mut TestAppContext,
) {
    let world = World::empty();
    let words = an_account_with_a_snippet(cx, &world);

    let mut rig = open_live(cx);
    let capture = FrameCapture::observe(rig.window);
    add_snippet(&mut rig, "Select latest orders", "zz");
    recover_with(&mut rig, &world, &words);
    rig.until("the conflicts", |rig| rig.drawn("sync-conflict-table"));
    let shown = rig.text_of(&capture, "sync-conflict-table");
    assert!(
        shown.contains("Select latest orders Select active users incoming renamed to zz-2"),
        "this device keeps its prefix: {shown}"
    );

    rig.click("sync-primary");
    rig.until("synced", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
    rig.until("both", |rig| {
        snippets(rig)
            == [
                ("Select active users".to_owned(), "zz-2".to_owned()),
                ("Select latest orders".to_owned(), "zz".to_owned()),
            ]
    });
}

#[gpui::test]
fn a_first_sync_that_only_adds_here_asks_nothing_through_the_worker(cx: &mut TestAppContext) {
    let world = World::empty();
    let words = an_account_with_a_snippet(cx, &world);

    let mut rig = open_live(cx);
    recover_with(&mut rig, &world, &words);

    rig.until("synced", |rig| {
        assert!(!rig.drawn("sync-result-table"), "nothing to review");
        snippets_on(rig) && snippets(rig).len() == 1
    });
}

#[gpui::test]
fn a_kind_is_deleted_from_the_server_and_turned_on_again_through_the_worker(
    cx: &mut TestAppContext,
) {
    let world = World::empty();
    let mut rig = open_live(cx);
    add_snippet(&mut rig, "Count rows", "cr");
    words_of_the_new_account(&mut rig, &world);
    rig.until("the review", |rig| {
        rig.drawn("sync-result-table") && rig.drawn("sync-primary")
    });
    rig.click("sync-primary");
    rig.until("synced", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
    rig.wait_until_synced();

    rig.click(BOX);
    rig.settle();
    rig.click("sync-delete-kind");
    rig.click("sync-primary");
    rig.until("off", |rig| !rig.drawn("sync-dialog") && !snippets_on(rig));
    rig.wait_until_synced();
    assert_eq!(snippets(&mut rig).len(), 1, "this device keeps its copy");

    // The server has none any more, so it goes up again and is shown.
    rig.click(BOX);
    rig.until("the review", |rig| {
        rig.drawn("sync-result-table") && rig.drawn("sync-primary")
    });
    rig.click("sync-primary");
    rig.until("on again", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
}

/// A first sync that draws nothing does not keep the person from anything.
#[gpui::test]
fn what_the_person_asks_for_replaces_a_silent_first_sync(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = turned_on(&mut rig);

    rig.click("sync-turn-off");
    rig.settle();

    assert!(rig.drawn("sync-delete-local"));
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));
}

/// A new form open while the server goes and comes back.
#[gpui::test]
fn the_real_worker_closes_and_opens_the_gate_under_an_open_form(cx: &mut TestAppContext) {
    let world = World::empty();
    let mut rig = open_live(cx);
    add_snippet(&mut rig, "Count rows", "cr");
    words_of_the_new_account(&mut rig, &world);
    rig.until("the review", |rig| {
        rig.drawn("sync-result-table") && rig.drawn("sync-primary")
    });
    rig.click("sync-primary");
    rig.until("synced", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
    rig.wait_until_synced();

    let app_state = rig.app_state.clone();
    let (section, monitor) = rig.window.update(|window, cx| {
        let section = cx.new(|cx| SnippetsSection::new(app_state.clone(), window, cx));
        let monitor = dbflux_ui_base::sync::read_only(&app_state, cx);
        (section, monitor)
    });
    rig.window.run_until_parked();
    rig.window.update(|window, cx| {
        section.update(cx, |section, cx| section.begin_new_snippet(window, cx));
    });

    let reasons = |rig: &mut Rig<'_>| {
        rig.window.update(|_, cx| {
            (
                section.read(cx).form_read_only(cx),
                monitor.read(cx).reason(SyncCollection::SavedSqlQuery),
            )
        })
    };
    assert_eq!(reasons(&mut rig), (None, None));

    world.answer_instead(|_| Some(Reply::dropped()));
    rig.click("sync-now");
    rig.until("read-only", |rig| {
        reasons(rig) == (Some(GateReason::Offline), Some(GateReason::Offline))
    });

    world.answer_instead(|_| None);
    rig.until("the way to try again", |rig| rig.drawn("sync-retry"));
    rig.click("sync-retry");
    rig.until("editable", |rig| reasons(rig) == (None, None));
}

#[gpui::test]
fn conflicts_counts_the_rows_of_the_table_under_it(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = turned_on(&mut rig);
    // A renamed prefix is a row, and no item differs.
    let counts = FirstSyncCounts {
        added_here: 4,
        added_to_account: 3,
        equal: 1,
        conflicts: 0,
    };
    rig.flow(
        flow,
        FlowStep::Preview(Box::new(PreviewView {
            kinds: vec![(SyncCollection::Snippet, counts)],
            differences: differences(),
            stays_here: Vec::new(),
            unreadable: 0,
            backup: PathBuf::from("/tmp/before-sync.db"),
        })),
    );
    rig.answer(flow, Answer::Done);

    let shown = rig.text_of(&capture, "sync-result-table");
    assert!(shown.contains("Conflicts 2"), "{shown}");
}

#[gpui::test]
fn leaving_and_recovering_in_the_same_window_syncs_again(cx: &mut TestAppContext) {
    let world = World::empty();
    let words = an_account_with_a_snippet(cx, &world);
    let mut rig = open_live(cx);
    add_snippet(&mut rig, "Select latest orders", "lo");
    recover_with(&mut rig, &world, &words);
    rig.until("the review", |rig| rig.drawn("sync-result-table"));
    rig.click("sync-primary");
    rig.until("synced", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
    rig.wait_until_synced();

    rig.click("sync-turn-off");
    rig.settle();
    rig.click("sync-primary");
    rig.until("off", |rig| {
        !rig.drawn("sync-dialog") && rig.drawn("sync-recover")
    });

    // What is here is in the account, so it is accepted without a word.
    recover_with(&mut rig, &world, &words);
    rig.until("synced again", |rig| {
        !rig.drawn("sync-dialog") && snippets_on(rig)
    });
}

#[gpui::test]
fn each_name_of_a_prefix_row_is_in_the_column_of_its_device(cx: &mut TestAppContext) {
    for (renamed_here, renamed, row) in [
        (
            false,
            "Theirs renamed",
            "Mine kept Theirs renamed incoming renamed to sel-2",
        ),
        (
            true,
            "Mine renamed",
            "Mine renamed Theirs kept renamed to sel-2",
        ),
    ] {
        let kept = if renamed_here {
            "Theirs kept"
        } else {
            "Mine kept"
        };
        let mut rig = open(cx);
        let capture = FrameCapture::observe(rig.window);
        let flow = turned_on(&mut rig);
        let difference = Difference::Prefix {
            kept: Some(kept.to_owned()),
            renamed: renamed.to_owned(),
            renamed_here,
            from: "sel".to_owned(),
            to: "sel-2".to_owned(),
        };
        rig.flow(flow, view(1, 1, vec![difference]));
        rig.answer(flow, Answer::Done);

        let shown = rig.text_of(&capture, "sync-conflict-table");
        assert!(shown.contains(row), "{renamed_here}: {shown}");
    }
}

/// Whether the box of the snippets is checked.
fn ticked(rig: &mut Rig<'_>, capture: &std::sync::Arc<FrameCapture>) -> bool {
    checked(rig, capture, BOX)
}

const QUERY_BOX: &str = "sync-kind-saved_sql_query";

fn checked(rig: &mut Rig<'_>, capture: &std::sync::Arc<FrameCapture>, id: &str) -> bool {
    rig.settle();
    let frame = capture.frame(rig.window);
    let node = frame
        .nodes()
        .find(|(_, node)| node.id() == id)
        .map(|(_, node)| format!("{:?}", frame.accessibility_node(node)))
        .expect("the box");

    node.contains("toggled: True")
}

/// The account has snippets off.
fn snippets_off() -> SyncState {
    let mut state = waiting();
    for kind in &mut state.kinds {
        kind.waiting = false;
    }

    state
}

fn synced_snippets(state: KindState) -> SyncState {
    let mut synced = waiting();
    for kind in &mut synced.kinds {
        kind.waiting = false;
        kind.state = state;
    }

    synced
}

#[gpui::test]
fn a_ticked_kind_is_shown_as_going_on_until_it_is_syncing(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(snippets_off());
    assert!(!ticked(&mut rig, &capture));

    rig.click(BOX);
    let set = rig.last_id();
    assert!(ticked(&mut rig, &capture));
    assert!(rig.text_of(&capture, "sync-status").starts_with("Syncing"));

    rig.state(waiting());
    rig.answer(set, Answer::Done);
    let flow = rig.last_id();
    rig.flow(flow, view(12, 0, Vec::new()));
    let accept = accepted(&mut rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept[0], Answer::Done);
    // The state has not said it yet.
    assert!(ticked(&mut rig, &capture));
    assert!(rig.text_of(&capture, "sync-status").starts_with("Syncing"));

    rig.state(synced_snippets(KindState::On));
    assert!(ticked(&mut rig, &capture));
    assert!(
        rig.text_of(&capture, "sync-status")
            .starts_with("Up to date")
    );
}

#[gpui::test]
fn a_ticked_kind_that_is_not_accepted_is_unticked_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(snippets_off());
    rig.click(BOX);
    let set = rig.last_id();
    rig.answer(set, Answer::Done);
    let flow = rig.last_id();
    rig.flow(flow, view(1, 1, differences()));
    rig.answer(flow, Answer::Done);
    rig.assert_drawn(&["sync-dialog"], &[]);
    // A round that ends while the person decides does not undo the tick.
    rig.state(waiting());
    assert!(ticked(&mut rig, &capture));

    rig.press("escape");
    // The worker closes the review that was cancelled.
    rig.flow(flow, FlowStep::Closed);

    assert!(!ticked(&mut rig, &capture));
    assert!(
        rig.text_of(&capture, "sync-status")
            .starts_with("Not synced")
    );
}

#[gpui::test]
fn review_shows_that_it_works_until_the_kinds_are_synced(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(waiting());
    assert_eq!(rig.text_of(&capture, "sync-review"), "Review");

    rig.click("sync-review");
    let flow = rig.last_id();
    assert_eq!(rig.text_of(&capture, "sync-review"), "Syncing…");
    rig.click("sync-review");
    assert_eq!(rig.sent().len(), 1, "it cannot be pressed again");

    rig.flow(flow, view(12, 0, Vec::new()));
    let accept = accepted(&mut rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept[0], Answer::Done);
    // Accepted: the banner says it until the first round ends.
    assert!(rig.text_of(&capture, "sync-status").starts_with("Syncing"));
    rig.assert_drawn(&[], &["sync-review"]);

    rig.state(synced_snippets(KindState::FirstSync));
    assert!(rig.text_of(&capture, "sync-status").starts_with("Syncing"));
    rig.state(synced_snippets(KindState::On));
    assert!(
        rig.text_of(&capture, "sync-status")
            .starts_with("Up to date")
    );
}

#[gpui::test]
fn the_help_of_the_conflicts_says_which_one_is_renamed(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    reviewing(&mut rig);

    rig.click("sync-conflicts-help");
    rig.settle();

    let shown = rig.text_of(&capture, "sync-conflicts-help-help-body");
    assert_eq!(
        shown,
        "Different on each side. Both copies stay, and the one that is renamed keeps its content."
    );
}

#[gpui::test]
fn after_back_up_and_sync_the_section_says_that_it_works(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = reviewing(&mut rig);
    let accept = answer_again(&mut rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Done);

    assert!(rig.text_of(&capture, "sync-status").starts_with("Syncing"));
    rig.state(synced_snippets(KindState::FirstSync));
    assert!(rig.text_of(&capture, "sync-status").starts_with("Syncing"));
    rig.state(synced_snippets(KindState::On));
    assert!(
        rig.text_of(&capture, "sync-status")
            .starts_with("Up to date")
    );
}

#[gpui::test]
fn the_row_of_a_query_says_what_the_one_of_this_device_becomes(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = turned_on(&mut rig);
    let both = Difference::Both {
        collection: SyncCollection::SavedSqlQuery,
        here: "Monthly churn".to_owned(),
        account: "Monthly churn".to_owned(),
        here_becomes: "Monthly churn (thinkpad)".to_owned(),
    };
    rig.flow(flow, view(1, 1, vec![both]));
    rig.answer(flow, Answer::Done);

    let shown = rig.text_of(&capture, "sync-conflict-table");
    assert!(
        shown
            .contains("Saved query Monthly churn Monthly churn (thinkpad) Monthly churn both kept"),
        "{shown}"
    );
}

/// What the status bar is told, beside the state.
fn starting(rig: &mut Rig<'_>) -> Option<dbflux_ui_base::sync::Starting> {
    rig.window.update(|_, cx| rig.sync.read(cx).starting())
}

/// Leaves Sync for another section, which drops it as closing Settings does.
fn leave(rig: &mut Rig<'_>) {
    let settings = rig.settings.clone();
    rig.window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.set_active_section(crate::settings::SettingsSectionId::General, window, cx)
        })
    });
    rig.settle();
}

/// What the status bar shows now.
fn bar(rig: &mut Rig<'_>) -> Option<dbflux_ui_base::sync::StatusItem> {
    rig.window.update(|_, cx| {
        let sync = rig.sync.read(cx);
        dbflux_ui_base::sync::status_item(sync.state(), sync.starting())
    })
}

#[gpui::test]
fn what_was_ticked_holds_until_the_worker_says_it_waits(cx: &mut TestAppContext) {
    use dbflux_ui_base::sync::StatusItem;

    let mut rig = open(cx);
    rig.state(snippets_off());
    rig.click(BOX);
    let set = rig.last_id();

    leave(&mut rig);
    assert_eq!(bar(&mut rig), Some(StatusItem::Syncing), "left");
    rig.answer(set, Answer::Done);
    assert_eq!(bar(&mut rig), Some(StatusItem::Syncing), "answered");
    // Another kind waits, and says nothing of this one.
    let mut other = snippets_off();
    for kind in &mut other.kinds {
        kind.waiting = kind.kind != SyncCollection::Snippet;
        if kind.waiting {
            kind.state = KindState::Off;
        }
    }
    rig.state(other);
    assert_eq!(bar(&mut rig), Some(StatusItem::Syncing), "another kind");

    rig.state(waiting());
    assert_eq!(bar(&mut rig), Some(StatusItem::Review));
    assert_eq!(starting(&mut rig), None);
}

#[gpui::test]
fn what_was_ticked_does_not_stick_when_it_cannot_go_on(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(snippets_off());
    rig.click(BOX);
    let set = rig.last_id();
    leave(&mut rig);
    rig.answer(set, Answer::Failed(Reason::Offline));
    assert_eq!(starting(&mut rig), None, "the request failed");

    let mut rig = open(cx);
    rig.state(snippets_off());
    rig.click(BOX);
    leave(&mut rig);
    let mut stopped = snippets_off();
    stopped.status = Status::Stopped(StoppedReason::Crashed);
    rig.state(stopped);
    assert_eq!(starting(&mut rig), None, "the worker is gone");
}

/// Another device turned the kind off before this one's next round.
#[gpui::test]
fn what_was_ticked_ends_with_a_round_that_does_not_show_it(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(snippets_off());
    rig.click(BOX);
    let set = rig.last_id();
    leave(&mut rig);
    rig.answer(set, Answer::Done);

    let mut later = snippets_off();
    rig.state(later.clone());
    assert!(starting(&mut rig).is_some(), "no round ended yet");
    let before = later.last_sync.unwrap_or(std::time::UNIX_EPOCH);
    later.last_sync = Some(before + std::time::Duration::from_secs(30));
    rig.state(later);

    assert_eq!(starting(&mut rig), None);
}

#[gpui::test]
fn what_was_accepted_holds_until_it_is_synced(cx: &mut TestAppContext) {
    use dbflux_ui_base::sync::Starting;

    let mut rig = open(cx);
    rig.state(snippets_off());
    rig.click(BOX);
    let set = rig.last_id();
    rig.state(waiting());
    rig.answer(set, Answer::Done);
    let flow = rig.last_id();
    rig.flow(flow, view(12, 0, Vec::new()));
    let accept = accepted(&mut rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(*accept.last().expect("accept"), Answer::Done);
    leave(&mut rig);
    assert_eq!(starting(&mut rig), Some(Starting::GoingOn));

    rig.state(synced_snippets(KindState::On));
    assert_eq!(starting(&mut rig), None);
}

#[gpui::test]
fn with_the_server_away_the_end_of_a_first_sync_is_told_later(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = reviewing(&mut rig);
    let accept = answer_again(&mut rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Done);

    let mut away = synced_snippets(KindState::FirstSync);
    away.status = Status::Offline;
    rig.state(away);
    leave(&mut rig);
    assert_eq!(toast(&mut rig), None);

    rig.state(synced_snippets(KindState::On));
    assert_eq!(toast(&mut rig).as_deref(), Some("First sync finished"));
}

#[gpui::test]
fn a_first_sync_that_is_turned_off_before_it_ends_is_not_told(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = reviewing(&mut rig);
    let accept = answer_again(&mut rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Done);

    rig.state(off());
    rig.state(synced_snippets(KindState::On));

    assert_eq!(toast(&mut rig), None);
}

// Q4
#[gpui::test]
fn two_boxes_ticked_one_after_the_other_both_stay_ticked(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let mut both_off = snippets_off();
    for kind in &mut both_off.kinds {
        kind.state = KindState::Off;
    }
    rig.state(both_off.clone());

    rig.click(BOX);
    let first = rig.last_id();
    rig.settle();
    rig.click(QUERY_BOX);
    rig.settle();
    assert!(checked(&mut rig, &capture, BOX), "the first one");
    assert!(checked(&mut rig, &capture, QUERY_BOX), "the second one");

    // The first one waits for a review, which the second one will bring.
    let second = rig.last_id();
    let mut waits = both_off;
    for kind in &mut waits.kinds {
        kind.waiting = kind.kind == SyncCollection::Snippet;
    }
    rig.state(waits);
    rig.answer(first, Answer::Done);
    assert!(checked(&mut rig, &capture, BOX), "the second is under way");
    assert!(checked(&mut rig, &capture, QUERY_BOX), "still under way");

    // Nothing is under way for the one that waits any more.
    rig.answer(second, Answer::Failed(Reason::Offline));
    assert!(!checked(&mut rig, &capture, BOX), "it waits");
    assert!(!checked(&mut rig, &capture, QUERY_BOX), "it failed");
}

/// Another device turned it off, so the review of the second one does not take
/// it in.
#[gpui::test]
fn a_kind_that_went_off_unticks_although_another_is_under_way(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let mut both_off = snippets_off();
    for kind in &mut both_off.kinds {
        kind.state = KindState::Off;
    }
    rig.state(both_off.clone());
    rig.click(BOX);
    let first = rig.last_id();
    rig.settle();
    rig.click(QUERY_BOX);
    rig.settle();
    rig.answer(first, Answer::Done);
    assert!(checked(&mut rig, &capture, BOX), "no round ended yet");

    let mut later = both_off;
    later.last_sync = later
        .last_sync
        .map(|at| at + std::time::Duration::from_secs(30));
    rig.state(later);

    assert!(!checked(&mut rig, &capture, BOX), "it is off");
    assert!(checked(&mut rig, &capture, QUERY_BOX), "still under way");
}

#[gpui::test]
fn what_fails_after_the_section_went_is_told(cx: &mut TestAppContext) {
    use dbflux_ui_base::user_error::capture::capture_user_error_events;

    // A request of the section, and one of a dialog that is open.
    for button in ["sync-now", "sync-turn-off"] {
        let mut rig = open(cx);
        rig.state(member(Status::UpToDate));
        rig.click(button);
        rig.settle();
        if button == "sync-turn-off" {
            rig.click("sync-primary");
        }
        let asked = rig.last_id();
        leave(&mut rig);

        let (_, reported) =
            capture_user_error_events(|| rig.answer(asked, Answer::Failed(Reason::Offline)));

        assert_eq!(reported.len(), 1, "{button}: {reported:?}");
    }
}

/// Both kinds are on for the account and wait here: "Not now" was answered.
fn both_waiting() -> SyncState {
    let mut state = waiting();
    for kind in &mut state.kinds {
        kind.state = KindState::Off;
        kind.waiting = true;
    }

    state
}

/// A preview of both kinds with nothing to review.
fn both_to_add() -> FlowStep {
    let FlowStep::Preview(mut preview) = view(12, 0, Vec::new()) else {
        unreachable!("a preview");
    };
    let counts = preview.kinds[0].1;
    preview.kinds.push((SyncCollection::SavedSqlQuery, counts));

    FlowStep::Preview(preview)
}

#[gpui::test]
fn ticking_one_kind_does_not_start_another_that_waits_without_a_review(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(both_waiting());
    rig.click(BOX);
    rig.settle();
    let flow = rig.last_id();

    rig.flow(flow, both_to_add());

    assert!(accepted(&mut rig).is_empty(), "the other was not ticked");
    rig.assert_drawn(&["sync-dialog"], &[]);
}

#[gpui::test]
fn kinds_ticked_one_after_the_other_are_accepted_without_a_review(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(both_waiting());
    rig.click(BOX);
    rig.settle();
    // While the preview of the first one is under way.
    rig.click(QUERY_BOX);
    rig.settle();
    let flow = rig.last_id();

    rig.flow(flow, both_to_add());

    assert_eq!(accepted(&mut rig).len(), 1);
    rig.assert_drawn(&[], &["sync-dialog"]);
}

#[gpui::test]
fn review_for_all_accepts_every_kind_without_a_review(cx: &mut TestAppContext) {
    // Asked with the button, and then a box ticked while it is under way.
    for tick in [false, true] {
        let mut rig = open(cx);
        rig.state(both_waiting());
        rig.click("sync-review");
        rig.settle();
        if tick {
            rig.click(BOX);
            rig.settle();
        }
        let flow = rig.last_id();

        rig.flow(flow, both_to_add());

        assert_eq!(accepted(&mut rig).len(), 1, "ticked: {tick}");
        rig.assert_drawn(&[], &["sync-dialog"]);
    }
}

/// Accepts the review of snippets and asks to stop them before it ends.
fn stopped_while_it_syncs(rig: &mut Rig<'_>) -> RequestId {
    let flow = reviewing(rig);
    let accept = answer_again(rig);
    rig.flow(flow, FlowStep::Closed);
    rig.answer(accept, Answer::Done);
    rig.state(synced_snippets(KindState::FirstSync));
    rig.click(BOX);
    rig.settle();
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

#[gpui::test]
fn a_first_sync_whose_turning_off_failed_is_still_told(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let stop = stopped_while_it_syncs(&mut rig);

    rig.answer(stop, Answer::Failed(Reason::Offline));
    rig.state(synced_snippets(KindState::On));

    assert_eq!(toast(&mut rig).as_deref(), Some("First sync finished"));
}

#[gpui::test]
fn a_first_sync_whose_kind_was_turned_off_is_not_told(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let stop = stopped_while_it_syncs(&mut rig);

    rig.state(synced_snippets(KindState::On));
    assert_eq!(toast(&mut rig), None, "not while it is being turned off");
    rig.answer(stop, Answer::Done);
    rig.state(synced_snippets(KindState::On));

    assert_eq!(toast(&mut rig), None);
}

/// Both kinds as the worker tells them while they are turned on one after the
/// other: `waiting` of the ones that are on for the account.
fn turning_both(waiting_kinds: &[SyncCollection]) -> SyncState {
    let mut state = snippets_off();
    for kind in &mut state.kinds {
        kind.state = KindState::Off;
        kind.waiting = waiting_kinds.contains(&kind.kind);
    }

    state
}

/// Snippets ticked and then saved queries, before the first answer or while
/// the preview of the first is under way, up to where the worker previews both.
fn both_ticked_together(
    rig: &mut Rig<'_>,
    capture: &std::sync::Arc<FrameCapture>,
    first_previews: bool,
) -> RequestId {
    use SyncCollection::{SavedSqlQuery, Snippet};

    rig.state(turning_both(&[]));
    rig.click(BOX);
    rig.settle();
    let first = rig.last_id();
    if first_previews {
        rig.state(turning_both(&[Snippet]));
        rig.answer(first, Answer::Done);
    }
    let first_preview = rig.last_id();
    rig.click(QUERY_BOX);
    rig.settle();
    let second = rig.last_id();

    if first_previews {
        // The worker closes the review that was replaced.
        rig.flow(first_preview, FlowStep::Closed);
    } else {
        rig.state(turning_both(&[Snippet]));
        rig.answer(first, Answer::Done);
    }
    assert!(checked(rig, capture, BOX), "second under way");

    rig.state(turning_both(&[Snippet, SavedSqlQuery]));
    rig.answer(second, Answer::Done);
    // A round ends while both are previewed.
    let mut round = turning_both(&[Snippet, SavedSqlQuery]);
    round.last_sync = Some(std::time::SystemTime::now());
    rig.state(round);
    assert!(checked(rig, capture, BOX), "previewing");
    assert!(checked(rig, capture, QUERY_BOX), "previewing");

    rig.last_id()
}

#[gpui::test]
fn a_kind_ticked_with_another_stays_ticked_until_both_are_on(cx: &mut TestAppContext) {
    for first_previews in [false, true] {
        let mut rig = open(cx);
        let capture = FrameCapture::observe(rig.window);
        let flow = both_ticked_together(&mut rig, &capture, first_previews);

        rig.flow(flow, both_to_add());
        let accept = accepted(&mut rig);
        rig.flow(flow, FlowStep::Closed);
        rig.answer(accept[0], Answer::Done);
        assert!(checked(&mut rig, &capture, BOX), "accepted");

        rig.state(synced_snippets(KindState::On));
        assert!(checked(&mut rig, &capture, BOX), "on");
        assert!(checked(&mut rig, &capture, QUERY_BOX), "on");
        assert_eq!(starting(&mut rig), None, "nothing is left under way");
    }
}

#[gpui::test]
fn the_review_of_both_that_is_refused_unticks_both(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = both_ticked_together(&mut rig, &capture, false);
    rig.flow(flow, view(1, 1, differences()));
    rig.answer(flow, Answer::Done);
    rig.assert_drawn(&["sync-dialog"], &[]);

    rig.press("escape");
    rig.flow(flow, FlowStep::Closed);

    assert!(!checked(&mut rig, &capture, BOX), "not now");
    assert!(!checked(&mut rig, &capture, QUERY_BOX), "not now");
    assert_eq!(starting(&mut rig), None);
}
