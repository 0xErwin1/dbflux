use dbflux_app::keymap::{Command, ContextId};
use dbflux_machine_link::{DEFAULT_REMOTE_SOCKET, LinksError, NewMachine, StoreError};
use dbflux_ui_base::keyboard_coverage::{
    Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
};
use dbflux_ui_base::modals::test_host::host_modal;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::UnlinkMachineDialog;
use crate::machines::panel::MachinesPanel;
use crate::machines::test_support::{test_host, wait_until};

const UNLINK_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "unlink a machine dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "unlink-machine-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "unlink-machine-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
    ],
};

struct Opened {
    dialog: Entity<UnlinkMachineDialog>,
    host: std::sync::Arc<dbflux_app::machine_links::MachinesHost>,
    _directory: tempfile::TempDir,
}

fn open_dialog(cx: &mut TestAppContext) -> (Opened, &mut VisualTestContext) {
    let (host, directory) = test_host();
    let machine = host
        .add_machine(NewMachine {
            display_name: "vps-agents".to_string(),
            host: "203.0.113.42".to_string(),
            port: 22,
            user: "dbflux-operator".to_string(),
            identity_file: None,
            remote_socket_path: DEFAULT_REMOTE_SOCKET.to_string(),
        })
        .expect("add");
    let panel_host = host.clone();
    let (dialog, _outside, window) = host_modal(cx, move |_, cx| {
        let panel = cx.new(|cx| MachinesPanel::with_host(Ok(panel_host), cx));
        UnlinkMachineDialog::new(panel, cx)
    });
    let panel = dialog.read_with(window, |dialog, _| dialog.panel.clone());
    wait_until(window, |window| {
        panel.read_with(window, |panel, _| panel.record(machine.id()).is_some())
    });
    dialog.update(window, |dialog, cx| dialog.open(machine.id(), cx));
    window.run_until_parked();
    (
        Opened {
            dialog,
            host,
            _directory: directory,
        },
        window,
    )
}

#[gpui::test]
fn confirming_removes_the_machine_and_closes_the_dialog(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx);

    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });

    assert!(opened.host.machines().expect("list").is_empty());
}

#[gpui::test]
fn cancelling_keeps_the_machine(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx);

    opened.dialog.update(window, |dialog, cx| dialog.cancel(cx));

    assert!(
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    );
    assert_eq!(opened.host.machines().expect("list").len(), 1);
}

#[gpui::test]
fn a_failure_keeps_the_dialog_open_with_the_cores_message_and_offers_another_try(
    cx: &mut TestAppContext,
) {
    let (opened, window) = open_dialog(cx);

    opened.dialog.update(window, |dialog, cx| {
        dialog.finish(
            Err(LinksError::Store(StoreError(
                "database is locked".to_string(),
            ))),
            cx,
        )
    });

    opened.dialog.read_with(window, |dialog, _| {
        assert!(dialog.is_visible());
        let failure = dialog.failure.as_ref().expect("a failure");
        assert_eq!(failure.detail, "machine store: database is locked");
    });
    assert_eq!(opened.host.machines().expect("list").len(), 1);

    opened
        .dialog
        .update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        !opened
            .dialog
            .read_with(window, |dialog, _| dialog.is_visible())
    });
    assert!(opened.host.machines().expect("list").is_empty());
}

#[gpui::test]
fn the_confirmation_and_the_failure_have_a_keyboard_path_for_each_button(cx: &mut TestAppContext) {
    let (opened, window) = open_dialog(cx);
    let capture = FrameCapture::observe(window);
    let coverage = || Coverage::new(UNLINK_DIALOG).with_surface(MODAL_CHROME);

    let mut checked = coverage().assert_covered(&capture.frame(window));
    opened.dialog.update(window, |dialog, cx| {
        dialog.finish(
            Err(LinksError::Store(StoreError("disk full".to_string()))),
            cx,
        )
    });
    window.run_until_parked();
    checked.extend(coverage().assert_covered(&capture.frame(window)));

    assert!(checked.iter().any(|id| id == "unlink-machine-cancel"));
    assert!(checked.iter().any(|id| id == "unlink-machine-confirm"));
}

#[test]
fn every_text_of_the_unlink_dialog_exists_in_every_shipped_locale() {
    let keys = [
        "machines.unlink.title",
        "machines.unlink.intro",
        "machines.unlink.removed_title",
        "machines.unlink.removed_record",
        "machines.unlink.removed_pin",
        "machines.unlink.kept_title",
        "machines.unlink.kept",
        "machines.unlink.note_title",
        "machines.unlink.note_body",
        "machines.unlink.cancel",
        "machines.unlink.confirm",
        "machines.unlink.failed_title",
        "machines.unlink.failed_body",
        "machines.unlink.failed_banner",
        "machines.unlink.keyring_note",
        "machines.unlink.close",
        "machines.unlink.retry",
    ];

    for key in keys {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(!text.is_empty() && text != key, "{locale} lacks {key}");
        }
    }
}

#[gpui::test]
fn cancel_carries_the_escape_keycap(cx: &mut TestAppContext) {
    let hint = cx.update(|cx| crate::machines::escape_hint(cx));

    assert_eq!(hint.as_deref(), Some("Esc"));
}
