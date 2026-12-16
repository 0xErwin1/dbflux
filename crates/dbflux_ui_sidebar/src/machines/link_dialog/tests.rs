use dbflux_app::keymap::{Command, ContextId};
use dbflux_machine_link::{EnrollmentError, InvalidRecord, LinksError, PinWriteError, ScanError};
use dbflux_ui_base::keyboard_coverage::{
    Coverage, FrameCapture, KeyboardPath, MODAL_CHROME, SurfaceRegistry,
};
use dbflux_ui_base::modals::test_host::host_modal;
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};

use super::{LinkMachineDialog, ScanOutcome, Step};
use crate::machines::failure::FormField;
use crate::machines::panel::MachinesPanel;
use crate::machines::test_support::{KEY_FINGERPRINT, test_host, wait_until};

const LINK_DIALOG: SurfaceRegistry = SurfaceRegistry {
    name: "link a machine dialog",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "link-machine-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
        (
            "link-machine-read-key",
            KeyboardPath::Command(Command::Execute),
        ),
        ("link-machine-pin", KeyboardPath::Command(Command::Execute)),
        ("link-machine-back", KeyboardPath::TabStop),
        ("link-machine-copy-command", KeyboardPath::TabStop),
    ],
};

fn open_dialog(cx: &mut TestAppContext) -> (Entity<LinkMachineDialog>, &mut VisualTestContext) {
    let (dialog, _outside, window) = host_modal(cx, |window, cx| {
        let panel =
            cx.new(|cx| MachinesPanel::with_host(Err("no host in this test".to_string()), cx));
        LinkMachineDialog::new(panel, window, cx)
    });
    dialog.update_in(window, |dialog, window, cx| dialog.open_new(window, cx));
    window.run_until_parked();
    (dialog, window)
}

fn set(
    dialog: &Entity<LinkMachineDialog>,
    window: &mut VisualTestContext,
    field: impl Fn(&LinkMachineDialog) -> Entity<dbflux_components::controls::InputState>,
    value: &str,
) {
    let state = dialog.read_with(window, |dialog, _| field(dialog));
    state.update_in(window, |state, window, cx| {
        state.set_value(value, window, cx)
    });
}

#[gpui::test]
fn a_port_that_is_not_a_number_is_marked_and_the_wizard_stays_on_the_form(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);
    set(&dialog, window, |dialog| dialog.port.clone(), "twenty-two");

    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.step(), Step::Machine);
        assert_eq!(
            dialog
                .field_errors
                .get(&FormField::Port)
                .map(String::as_str),
            Some("the machine's port: must be a number from 1 to 65535")
        );
        assert!(dialog.banner.is_none());
    });
}

#[gpui::test]
fn without_a_host_the_wizard_says_why_linked_machines_are_unavailable(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);
    set(&dialog, window, |dialog| dialog.name.clone(), "vps-agents");
    set(
        &dialog,
        window,
        |dialog| dialog.host.clone(),
        "203.0.113.42",
    );
    set(
        &dialog,
        window,
        |dialog| dialog.user.clone(),
        "dbflux-operator",
    );

    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.step(), Step::Machine);
        let banner = dialog.banner.as_ref().expect("a banner");
        assert_eq!(banner.title_key, "machines.failure.unavailable.title");
        assert_eq!(banner.detail, "no host in this test");
    });
}

#[gpui::test]
fn the_unavailable_host_failure_is_recorded_as_well_as_shown(cx: &mut TestAppContext) {
    let state = crate::table_loading::object_tree_adapter_tests::test_app_state(cx);
    let (dialog, window) = open_dialog(cx);
    set(&dialog, window, |dialog| dialog.name.clone(), "vps-agents");
    set(
        &dialog,
        window,
        |dialog| dialog.host.clone(),
        "203.0.113.42",
    );
    set(
        &dialog,
        window,
        |dialog| dialog.user.clone(),
        "dbflux-operator",
    );

    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));

    assert_eq!(
        state.read_with(window, |state, _| state.unread_error_count),
        1,
        "the failure reaches the audit trail, the notification center and the badge"
    );
    dialog.read_with(window, |dialog, _| assert!(dialog.banner.is_some()));
}

#[gpui::test]
fn a_refused_field_is_shown_under_its_input(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);
    let refused = LinksError::Invalid(InvalidRecord {
        field: "identity file",
        reason: "must be an absolute path",
    });

    dialog.update(window, |dialog, cx| {
        dialog.finish_scan(ScanOutcome::Refused(refused), cx)
    });

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.step(), Step::Machine);
        assert_eq!(
            dialog
                .field_errors
                .get(&FormField::IdentityFile)
                .map(String::as_str),
            Some("the machine's identity file: must be an absolute path")
        );
    });
}

#[gpui::test]
fn a_failed_scan_returns_to_the_form_with_the_banner_and_no_saved_machine(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);

    dialog.update(window, |dialog, cx| {
        dialog.finish_scan(
            ScanOutcome::Failed(EnrollmentError::Scan(ScanError::TimedOut)),
            cx,
        )
    });

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.step(), Step::Machine);
        let banner = dialog.banner.as_ref().expect("a banner");
        assert_eq!(banner.title_key, "machines.failure.scan_failed.title");
        assert!(dialog.machine.is_none());
    });
}

#[gpui::test]
fn cancel_closes_the_dialog_and_tells_the_workspace(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);
    let closed = std::rc::Rc::new(std::cell::Cell::new(false));
    window.update(|_, cx| {
        let closed = closed.clone();
        cx.subscribe(&dialog, move |_, _: &super::LinkMachineClosed, _| {
            closed.set(true)
        })
        .detach();
    });

    dialog.update(window, |dialog, cx| dialog.cancel(cx));

    assert!(closed.get());
    assert!(!dialog.read_with(window, |dialog, _| dialog.is_visible()));
}

#[gpui::test]
fn every_step_has_a_keyboard_path_for_each_control(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);
    let capture = FrameCapture::observe(window);
    let coverage = || Coverage::new(LINK_DIALOG).with_surface(MODAL_CHROME);
    let mut checked = Vec::new();

    checked.extend(coverage().assert_covered(&capture.frame(window)));

    dialog.update(window, |dialog, cx| {
        dialog.show_host_key_for_test("SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ", cx)
    });
    window.run_until_parked();
    checked.extend(coverage().assert_covered(&capture.frame(window)));

    for expected in [
        "link-machine-read-key",
        "link-machine-cancel",
        "link-machine-back",
        "link-machine-copy-command",
    ] {
        assert!(
            checked.iter().any(|id| id == expected),
            "{expected} in {checked:?}"
        );
    }
}

/// A dialog over a host whose scanner presents a fixed key. The directory
/// holding the pins lives as long as the test.
fn open_dialog_with_host(
    cx: &mut TestAppContext,
) -> (
    Entity<LinkMachineDialog>,
    std::sync::Arc<dbflux_app::machine_links::MachinesHost>,
    tempfile::TempDir,
    &mut VisualTestContext,
) {
    let (host, directory) = test_host();
    let panel_host = host.clone();
    let (dialog, _outside, window) = host_modal(cx, move |window, cx| {
        let panel = cx.new(|cx| MachinesPanel::with_host(Ok(panel_host), cx));
        LinkMachineDialog::new(panel, window, cx)
    });
    dialog.update_in(window, |dialog, window, cx| dialog.open_new(window, cx));
    window.run_until_parked();
    (dialog, host, directory, window)
}

fn fill_form(dialog: &Entity<LinkMachineDialog>, window: &mut VisualTestContext) {
    set(dialog, window, |dialog| dialog.name.clone(), "vps-agents");
    set(dialog, window, |dialog| dialog.host.clone(), "203.0.113.42");
    set(
        dialog,
        window,
        |dialog| dialog.user.clone(),
        "dbflux-operator",
    );
}

fn step_of(dialog: &Entity<LinkMachineDialog>, window: &mut VisualTestContext) -> Step {
    dialog.read_with(window, |dialog, _| dialog.step())
}

#[gpui::test]
fn reading_the_host_key_presents_the_servers_fingerprint_without_pinning(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);

    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.presented, KEY_FINGERPRINT);
        assert!(dialog.pending.is_some());
    });
    assert!(
        host.machines().expect("list").is_empty(),
        "nothing is stored until the pin is"
    );
}

#[gpui::test]
fn a_different_fingerprint_writes_nothing_and_shows_the_server_again(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);
    set(
        &dialog,
        window,
        |dialog| dialog.typed.clone(),
        "SHA256:LXEWQrcmsEQBYnyp+6wy9chTD7GQPMTbAiWHF5IaSIE",
    );

    dialog.update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        dialog.read_with(window, |dialog, _| !dialog.busy)
    });

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.step(), Step::HostKey);
        assert!(dialog.is_visible());
        assert_eq!(
            dialog.typed_error.as_deref(),
            Some("The fingerprint was not confirmed: it differs from the fingerprint the server presented.")
        );
        let banner = dialog.banner.as_ref().expect("a banner");
        assert_eq!(banner.title_key, "machines.host_key.nothing_written_title");
        assert_eq!(banner.guidance_key, Some("machines.failure.not_confirmed.differs"));
        assert_eq!(dialog.presented, KEY_FINGERPRINT);
        assert!(dialog.pending.is_some(), "the key is asked for again");
    });
    assert!(host.machines().expect("list").is_empty());
}

#[gpui::test]
fn text_that_is_not_a_fingerprint_is_refused_with_its_own_guidance(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);
    set(
        &dialog,
        window,
        |dialog| dialog.typed.clone(),
        "not a fingerprint",
    );

    dialog.update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        dialog.read_with(window, |dialog, _| !dialog.busy)
    });

    dialog.read_with(window, |dialog, _| {
        let banner = dialog.banner.as_ref().expect("a banner");
        assert_eq!(
            banner.guidance_key,
            Some("machines.failure.not_confirmed.format")
        );
        assert_eq!(
            dialog.typed_error, None,
            "the banner explains it; the input says nothing more"
        );
    });
    assert!(host.machines().expect("list").is_empty());
}

#[gpui::test]
fn the_fingerprint_typed_back_pins_the_key_and_closes_the_dialog(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);
    set(
        &dialog,
        window,
        |dialog| dialog.typed.clone(),
        KEY_FINGERPRINT,
    );

    dialog.update(window, |dialog, cx| dialog.confirm(cx));
    wait_until(window, |window| {
        !dialog.read_with(window, |dialog, _| dialog.is_visible())
    });

    let machines = host.machines().expect("list");
    assert_eq!(machines.len(), 1);
    assert_eq!(machines[0].pinned_fingerprint(), Some(KEY_FINGERPRINT));
}

#[gpui::test]
fn dismissing_while_the_pin_is_committed_still_refreshes_the_panel(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);
    set(
        &dialog,
        window,
        |dialog| dialog.typed.clone(),
        KEY_FINGERPRINT,
    );
    let panel = dialog.read_with(window, |dialog, _| dialog.panel.clone());

    dialog.update(window, |dialog, cx| dialog.confirm(cx));
    dialog.update(window, |dialog, cx| dialog.cancel(cx));
    wait_until(window, |window| {
        !dialog.read_with(window, |dialog, _| dialog.is_visible())
    });

    let machines = host.machines().expect("list");
    assert_eq!(machines.len(), 1);
    wait_until(window, |window| {
        panel.read_with(window, |panel, _| panel.record(machines[0].id()).is_some())
    });
}

#[gpui::test]
fn a_failed_rescan_keeps_the_confirmation_failure_on_screen(cx: &mut TestAppContext) {
    let (dialog, window) = open_dialog(cx);
    let confirmation = EnrollmentError::Pin(PinWriteError::KeyringUnavailable);

    dialog.update(window, |dialog, cx| {
        dialog.confirm_failed(
            confirmation,
            Err(EnrollmentError::Scan(ScanError::TimedOut)),
            cx,
        )
    });

    dialog.read_with(window, |dialog, _| {
        assert_eq!(dialog.step(), Step::ScanFailed);
        let banner = dialog.banner.as_ref().expect("a banner");
        assert_eq!(banner.title_key, "machines.failure.pin_not_saved.title");
        assert_eq!(
            banner.guidance_key,
            Some("machines.failure.pin_not_saved.keyring")
        );
        assert!(
            banner.detail.contains("keyring is unavailable")
                && banner.detail.contains("did not present a host key"),
            "{}",
            banner.detail
        );
    });
}

#[gpui::test]
fn back_returns_to_the_form_and_nothing_was_stored(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);

    dialog.update(window, |dialog, cx| dialog.back(cx));
    window.run_until_parked();
    assert!(host.machines().expect("list").is_empty());

    assert_eq!(step_of(&dialog, window), Step::Machine);
    dialog.read_with(window, |dialog, cx| {
        assert_eq!(dialog.name.read(cx).value().as_ref(), "vps-agents");
    });
}

#[gpui::test]
fn cancelling_on_the_host_key_step_writes_nothing(cx: &mut TestAppContext) {
    let (dialog, host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);

    dialog.update(window, |dialog, cx| dialog.cancel(cx));
    window.run_until_parked();
    assert!(host.machines().expect("list").is_empty());

    assert!(!dialog.read_with(window, |dialog, _| dialog.is_visible()));
}

#[gpui::test]
fn an_enabled_pin_button_is_covered_on_the_host_key_step(cx: &mut TestAppContext) {
    let (dialog, _host, _directory, window) = open_dialog_with_host(cx);
    fill_form(&dialog, window);
    dialog.update(window, |dialog, cx| dialog.read_host_key(cx));
    wait_until(window, |window| step_of(&dialog, window) == Step::HostKey);
    let capture = FrameCapture::observe(window);
    window.run_until_parked();

    let checked = Coverage::new(LINK_DIALOG)
        .with_surface(MODAL_CHROME)
        .assert_covered(&capture.frame(window));

    assert!(
        checked.iter().any(|id| id == "link-machine-pin"),
        "{checked:?}"
    );
}

#[test]
fn every_text_of_the_wizard_exists_in_every_shipped_locale() {
    let keys = [
        "machines.link.title",
        "machines.link.step_machine",
        "machines.link.step_host_key",
        "machines.link.name",
        "machines.link.port",
        "machines.link.host",
        "machines.link.user",
        "machines.link.identity",
        "machines.link.identity_hint",
        "machines.link.socket",
        "machines.link.bridge_note",
        "machines.link.cancel",
        "machines.link.read_key",
        "machines.host_key.title",
        "machines.host_key.intro",
        "machines.host_key.console_label",
        "machines.host_key.copy_command",
        "machines.host_key.presented",
        "machines.host_key.warning_title",
        "machines.host_key.warning_body",
        "machines.host_key.typed_label",
        "machines.host_key.typed_placeholder",
        "machines.host_key.note",
        "machines.host_key.fetching_title",
        "machines.host_key.fetching_body",
        "machines.host_key.fetching_note",
        "machines.host_key.back",
        "machines.host_key.pin",
        "machines.failure.scan_failed.title",
        "machines.failure.scan_failed.guidance",
        "machines.failure.no_ed25519.title",
        "machines.failure.no_ed25519.guidance",
        "machines.failure.keyscan_missing.title",
        "machines.failure.keyscan_missing.guidance",
        "machines.failure.not_confirmed.title",
        "machines.failure.not_confirmed.differs",
        "machines.failure.not_confirmed.format",
        "machines.failure.stale.title",
        "machines.failure.stale.guidance",
        "machines.failure.already_enrolled.title",
        "machines.failure.unknown_machine.title",
        "machines.failure.not_enrolled.title",
        "machines.failure.already_connected.title",
        "machines.failure.invalid.title",
        "machines.failure.pin_not_saved.title",
        "machines.failure.pin_not_saved.keyring",
        "machines.failure.pin_not_saved.other",
        "machines.failure.unavailable.title",
        "machines.failure.store.title",
        "machines.failure.store.guidance",
    ];

    for key in keys {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(!text.is_empty() && text != key, "{locale} lacks {key}");
        }
    }
}

mod look {
    use dbflux_components::icons::AppIcon;

    use super::super::view::{
        banner_icon, banner_variant, field_icon, field_is_mono, primary_icon, stepper_items,
        title_icon,
    };
    use super::{FormField, Step};
    use crate::machines::failure::{FailureIcon, FailureTone};
    use dbflux_components::primitives::BannerVariant;

    #[test]
    fn the_title_wears_a_link_for_the_machine_and_a_fingerprint_for_its_key() {
        assert_eq!(title_icon(Step::Machine), AppIcon::Link);
        for step in [Step::Fetching, Step::HostKey, Step::ScanFailed] {
            assert_eq!(title_icon(step), AppIcon::FingerprintPattern, "{step:?}");
        }
    }

    #[test]
    fn the_primary_button_goes_on_with_an_arrow_and_pins_with_a_check() {
        assert_eq!(primary_icon(Step::Machine), AppIcon::ArrowRight);
        assert_eq!(primary_icon(Step::ScanFailed), AppIcon::ArrowRight);
        assert_eq!(primary_icon(Step::HostKey), AppIcon::Check);
    }

    #[test]
    fn the_inputs_carry_the_glyph_of_what_they_hold_and_the_socket_reads_in_mono() {
        assert_eq!(field_icon(FormField::Host), Some(AppIcon::Server));
        assert_eq!(field_icon(FormField::User), Some(AppIcon::Terminal));
        assert_eq!(field_icon(FormField::IdentityFile), Some(AppIcon::KeyRound));
        assert_eq!(field_icon(FormField::Socket), Some(AppIcon::Plug));
        assert_eq!(field_icon(FormField::Name), None);
        assert_eq!(field_icon(FormField::Port), None);
        assert!(field_is_mono(FormField::Socket));
        assert!(!field_is_mono(FormField::Host));
    }

    #[test]
    fn the_stepper_marks_the_machine_step_done_once_the_key_step_is_reached() {
        let form = stepper_items(Step::Machine);
        assert_eq!(
            (form[0].current, form[0].completed, form[1].current),
            (true, false, false)
        );

        for step in [Step::Fetching, Step::HostKey, Step::ScanFailed] {
            let items = stepper_items(step);
            assert_eq!(
                (items[0].completed, items[0].current, items[1].current),
                (true, false, true),
                "{step:?}"
            );
        }
        assert_eq!(form[0].label.as_ref(), "Machine");
        assert_eq!(form[1].label.as_ref(), "Host key");
    }

    #[test]
    fn a_banner_takes_its_variant_and_glyph_from_the_failure() {
        assert_eq!(banner_variant(FailureTone::Danger), BannerVariant::Danger);
        assert_eq!(banner_variant(FailureTone::Warning), BannerVariant::Warning);
        assert_eq!(banner_icon(FailureIcon::Alert), AppIcon::TriangleAlert);
        assert_eq!(banner_icon(FailureIcon::Rejected), AppIcon::CircleX);
        assert_eq!(banner_icon(FailureIcon::Lock), AppIcon::Lock);
        assert_eq!(banner_icon(FailureIcon::Key), AppIcon::KeyRound);
    }
}
