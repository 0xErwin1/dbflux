//! The workspace hosts one bolt `KeyHints` entity per window and renders
//! its two slots, so the bolt entity owns the visibility state machine and
//! the workspace just repaints when it notifies.
//!
//! Typing a pending sequence here would need Vim Normal focus, which the
//! test harness cannot set up reliably, so these tests cover the wiring
//! instead of the hint's visibility rules (those are bolt's own tests).

use super::new_workspace;
use gpui::TestAppContext;

/// A fresh workspace owns one `KeyHints` entity whose slots are both empty:
/// nothing is pending, so neither the document overlay nor the bar draws.
#[gpui::test]
fn the_workspace_owns_key_hints_with_nothing_to_show(cx: &mut TestAppContext) {
    let (workspace, _, window) = new_workspace(cx);

    window.update(|window, cx| {
        let hints = workspace
            .read(cx)
            .key_hints_document_slot
            .read(cx)
            .hints()
            .clone();

        assert!(
            hints.read(cx).document_overlay(window, cx).is_none(),
            "no pending input means no overlay"
        );
        assert!(
            hints.read(cx).bar(window, cx).is_none(),
            "no pending input means no bar"
        );
    });
}

/// With the hints disabled, neither slot draws anything with the
/// `key-hints` id, however the settings change.
#[gpui::test]
fn disabled_key_hints_render_nothing(cx: &mut TestAppContext) {
    let (_, _, window) = new_workspace(cx);

    window.update(|_, cx| {
        let mut settings = bolt::key_hints::settings(cx);
        settings.enabled = false;
        bolt::key_hints::set_settings(settings, cx);
    });
    window.run_until_parked();
    window.update(|window, _| window.refresh());
    window.run_until_parked();

    assert!(
        window.debug_bounds("key-hints").is_none(),
        "disabled hints must not draw the overlay or the bar"
    );
}
