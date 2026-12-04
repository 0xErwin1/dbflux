//! Helpers for tests that play an entrance to its end.

use std::time::Duration;

use gpui::VisualTestContext;

/// Room past the entrance's duration for scheduling jitter.
const SETTLE_MARGIN: Duration = Duration::from_millis(60);

/// Lets an entrance of `duration` run out and draws the window again.
///
/// gpui animations measure their progress with the wall clock
/// (`Instant::now()` when the element mounts, `elapsed()` on each draw), not
/// with the executor clock, so `advance_clock` does not move them. The test
/// has to wait in real time, and because a test window has no frame loop to
/// deliver the animation's frame requests, it asks for the final draw itself.
pub(crate) fn finish_entrance(window: &mut VisualTestContext, duration: Duration) {
    std::thread::sleep(duration + SETTLE_MARGIN);
    window.update(|window, _| window.refresh());
    window.run_until_parked();
}
