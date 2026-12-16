use std::cell::RefCell;
use std::rc::Rc;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_machine_link::LinkState;
use dbflux_ui_base::keyboard_coverage::{
    Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
};
use dbflux_ui_base::modals::test_host::host_modal;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::{Kind, PinProblemDialog};
use crate::machines::panel::{MachinesPanel, MachinesPanelEvent};
use crate::machines::test_support::{
    Behavior, KEY_FINGERPRINT, enrolled_machine, test_host_with, wait_until,
};

const PIN_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "pin problem dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        ("pin-problem-copy", KeyboardPath::TabStop),
        ("pin-problem-close", KeyboardPath::Command(Command::Cancel)),
        ("pin-problem-unlink", KeyboardPath::TabStop),
    ],
};

struct Stopped {
    dialog: Entity<PinProblemDialog>,
    panel: Entity<MachinesPanel>,
    machine_id: String,
    _directory: tempfile::TempDir,
}

/// A machine pinned for the fixed key whose link has stopped on a pin
/// problem, the dialog over it still closed.
fn stopped_link(
    cx: &mut TestAppContext,
    behavior: Behavior,
    tamper: impl FnOnce(&crate::machines::test_support::MemoryKeyring, &str),
) -> (Stopped, &mut VisualTestContext) {
    let (host, directory, keyring) = test_host_with(behavior);
    let panel_host = host.clone();
    let (dialog, _outside, window) = host_modal(cx, move |_, cx| {
        let panel = cx.new(|cx| MachinesPanel::with_host(Ok(panel_host), cx));
        PinProblemDialog::new(panel, cx)
    });
    let machine = enrolled_machine(&host, window);
    tamper(&keyring, machine.id());
    let panel = dialog.read_with(window, |dialog, _| dialog.panel.clone());
    panel.update(window, |panel, cx| panel.refresh(cx));
    wait_until(window, |window| {
        panel.read_with(window, |panel, _| panel.record(machine.id()).is_some())
            && matches!(
                host.link_state(machine.id()),
                Some(LinkState::PinMismatch(_))
            )
    });
    (
        Stopped {
            dialog,
            panel,
            machine_id: machine.id().to_string(),
            _directory: directory,
        },
        window,
    )
}

#[gpui::test]
fn a_refused_host_key_opens_the_changed_dialog_with_the_pinned_fingerprint(
    cx: &mut TestAppContext,
) {
    let (stopped, window) = stopped_link(cx, Behavior::HostKeyRefused, |_, _| {});

    stopped
        .dialog
        .update(window, |dialog, cx| dialog.open(&stopped.machine_id, cx));

    stopped.dialog.read_with(window, |dialog, _| {
        let shown = dialog.shown.as_ref().expect("shown");
        assert_eq!(shown.kind, Kind::HostKeyChanged);
        assert_eq!(shown.pinned_fingerprint.as_deref(), Some(KEY_FINGERPRINT));
        assert_eq!(
            shown.problem,
            "the server's host key is not the pinned one; possible man-in-the-middle"
        );
    });
}

#[gpui::test]
fn an_altered_pin_opens_the_altered_variant(cx: &mut TestAppContext) {
    use dbflux_core::SecretStore as _;
    use dbflux_core::secrecy::SecretString;
    let (stopped, window) = stopped_link(cx, Behavior::Unreachable, |keyring, id| {
        keyring
            .set(
                &format!("machine-link-pin:{id}"),
                &SecretString::from("tampered".to_string()),
            )
            .expect("keyring write");
    });

    stopped
        .dialog
        .update(window, |dialog, cx| dialog.open(&stopped.machine_id, cx));

    stopped.dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.shown.as_ref().expect("shown").kind, Kind::PinAltered);
    });
}

#[gpui::test]
fn unlinking_from_the_dialog_closes_it_and_asks_for_the_confirmation(cx: &mut TestAppContext) {
    let (stopped, window) = stopped_link(cx, Behavior::HostKeyRefused, |_, _| {});
    let events: Rc<RefCell<Vec<MachinesPanelEvent>>> = Rc::default();
    window.update(|_, cx| {
        let sink = events.clone();
        cx.subscribe(&stopped.panel, move |_, event: &MachinesPanelEvent, _| {
            sink.borrow_mut().push(event.clone());
        })
        .detach();
    });
    stopped
        .dialog
        .update(window, |dialog, cx| dialog.open(&stopped.machine_id, cx));

    stopped
        .dialog
        .update(window, |dialog, cx| dialog.unlink(cx));

    assert!(
        !stopped
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    );
    assert_eq!(
        events.borrow().as_slice(),
        [MachinesPanelEvent::UnlinkRequested {
            machine_id: stopped.machine_id.clone()
        }]
    );
}

#[gpui::test]
fn every_button_of_the_dialog_has_a_keyboard_path(cx: &mut TestAppContext) {
    let (stopped, window) = stopped_link(cx, Behavior::HostKeyRefused, |_, _| {});
    stopped
        .dialog
        .update(window, |dialog, cx| dialog.open(&stopped.machine_id, cx));
    window.run_until_parked();
    let capture = FrameCapture::observe(window);

    let checked = Coverage::new(PIN_DIALOG)
        .with_surface(MODAL_CHROME)
        .assert_covered(&capture.frame(window));

    for expected in [
        "pin-problem-copy",
        "pin-problem-close",
        "pin-problem-unlink",
    ] {
        assert!(
            checked.iter().any(|id| id == expected),
            "{expected} in {checked:?}"
        );
    }
}

#[test]
fn every_text_of_the_changed_dialog_exists_in_every_shipped_locale() {
    let keys = [
        "machines.changed.title",
        "machines.changed.body",
        "machines.changed.pinned_label",
        "machines.changed.hard_stop_title",
        "machines.changed.hard_stop_body",
        "machines.changed.advice",
        "machines.changed.altered_title",
        "machines.changed.altered_body",
        "machines.changed.altered_advice",
        "machines.changed.copy",
        "machines.changed.close",
        "machines.changed.unlink",
    ];

    for key in keys {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(!text.is_empty() && text != key, "{locale} lacks {key}");
        }
    }
}
