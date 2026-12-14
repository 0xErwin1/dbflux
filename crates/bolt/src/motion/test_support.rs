//! Helpers for tests that play an entrance to its end.

use std::time::Duration;

use gpui::VisualTestContext;

/// Room past the entrance's duration for scheduling jitter.
const SETTLE_MARGIN: Duration = Duration::from_millis(60);

/// Lets an entrance of `duration` run out and draws the window again.
///
/// gpui animations measure their progress with the executor clock
/// (`background_executor().now()` when the element mounts and on each draw),
/// so the test moves that clock instead of waiting in real time. A test window
/// has no frame loop to deliver the animation's frame requests, so the test
/// asks for the final draw itself.
pub(crate) fn finish_entrance(window: &mut VisualTestContext, duration: Duration) {
    window.executor().advance_clock(duration + SETTLE_MARGIN);
    window.update(|window, _| window.refresh());
    window.run_until_parked();
}
