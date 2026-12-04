use std::collections::HashSet;
use std::f32::consts::TAU;
use std::time::{Duration, Instant};

use gpui::{App, EntityId, Global, Styled, Window};

use crate::tokens::Motion;

#[derive(Default)]
struct LiveClock {
    started: Option<Instant>,
    pending: HashSet<(EntityId, Duration)>,
}

impl Global for LiveClock {}

/// Position inside the current period, in 0..1. Computed on integer
/// nanoseconds so a long uptime keeps its precision. A zero period gives 0.
pub fn phase_at(elapsed: Duration, period: Duration) -> f32 {
    let period_nanos = period.as_nanos();
    if period_nanos == 0 {
        return 0.0;
    }
    let within = elapsed.as_nanos() % period_nanos;
    (within as f64 / period_nanos as f64) as f32
}

/// Index of the current step, advancing once per `interval` and wrapping at
/// `steps`. A zero interval or zero steps give 0.
pub fn step_at(elapsed: Duration, interval: Duration, steps: usize) -> usize {
    let interval_nanos = interval.as_nanos();
    if interval_nanos == 0 || steps == 0 {
        return 0;
    }
    ((elapsed.as_nanos() / interval_nanos) % steps as u128) as usize
}

/// Opacity of a pulse at `phase`: full at 0, the floor at one half.
pub fn pulse_opacity(phase: f32) -> f32 {
    let floor = Motion::PULSE_MIN_OPACITY;
    floor + (1.0 - floor) * (0.5 + 0.5 * (TAU * phase).cos())
}

/// Time since the first indicator read the clock, on the executor's clock so
/// tests drive it with `advance_clock`.
pub fn live_elapsed(cx: &mut App) -> Duration {
    let now = cx.background_executor().now();
    let started = *cx.default_global::<LiveClock>().started.get_or_insert(now);
    now.saturating_duration_since(started)
}

/// Position of the shared clock inside `period`, in 0..1. Every indicator
/// with the same period shows the same phase, so they stay in step.
pub fn live_phase(period: Duration, cx: &mut App) -> f32 {
    phase_at(live_elapsed(cx), period)
}

/// Asks for a redraw of the current view after `delay`.
///
/// Requests are coalesced per view and delay: any number of indicators in one
/// view at the same cadence cost one timer. Does nothing under reduced motion.
/// Call it while rendering, prepainting or painting a view.
pub fn request_live_frame(delay: Duration, window: &Window, cx: &mut App) {
    if cx.reduce_motion() {
        return;
    }

    let view = window.current_view();
    let key = (view, delay);
    if !cx.default_global::<LiveClock>().pending.insert(key) {
        return;
    }

    cx.spawn(async move |cx| {
        cx.background_executor().timer(delay).await;
        cx.update(|cx| {
            cx.default_global::<LiveClock>().pending.remove(&key);
            cx.notify(view);
        });
    })
    .detach();
}

/// Number of live frames waiting for their timer, for tests and diagnostics.
pub fn pending_live_frames(cx: &App) -> usize {
    cx.try_global::<LiveClock>()
        .map_or(0, |clock| clock.pending.len())
}

/// Breathes `element`'s opacity on the shared clock and keeps its view
/// redrawing at the live frame rate. Unchanged under reduced motion.
pub fn pulse<E: Styled>(element: E, window: &Window, cx: &mut App) -> E {
    if cx.reduce_motion() {
        return element;
    }
    let opacity = pulse_opacity(live_phase(Motion::PULSE_PERIOD, cx));
    request_live_frame(Motion::LIVE_FRAME, window, cx);
    element.opacity(opacity)
}
