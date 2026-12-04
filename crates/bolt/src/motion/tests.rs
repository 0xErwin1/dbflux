use std::time::{Duration, Instant};

use gpui::{
    Context, IntoElement, ParentElement, Render, Styled, TestAppContext, VisualTestContext, Window,
    div, px,
};

use super::{
    EntranceFrame, FirstSeen, Slide, ease_out_quint, overshoot, pending_live_frames, phase_at,
    pulse, pulse_opacity, step_at,
};
use crate::primitives::Spinner;
use crate::tokens::Motion;

fn install_theme(cx: &mut gpui::App) {
    gpui_component::init(cx);
    crate::theme::install(
        crate::brand::Brand::neutral(),
        crate::palette::PaletteMode::Dark,
        crate::density::Density::Default,
        cx,
    );
}

fn millis(value: u64) -> Duration {
    Duration::from_millis(value)
}

#[test]
fn ease_out_quint_runs_from_zero_to_one_and_decelerates() {
    assert_eq!(ease_out_quint(0.0), 0.0);
    assert_eq!(ease_out_quint(1.0), 1.0);
    assert!(
        ease_out_quint(0.5) > 0.9,
        "most of the travel happens in the first half"
    );
    assert_eq!(ease_out_quint(-1.0), 0.0, "progress is clamped below");
    assert_eq!(ease_out_quint(2.0), 1.0, "progress is clamped above");
}

#[test]
fn overshoot_passes_the_target_slightly_and_settles_on_it() {
    assert_eq!(overshoot(0.0), 0.0);
    assert_eq!(overshoot(1.0), 1.0);

    let peak = (0..=100)
        .map(|step| overshoot(step as f32 / 100.0))
        .fold(0.0_f32, f32::max);
    assert!(peak > 1.0, "the curve passes its target");
    assert!(peak < 1.05, "the overshoot stays subtle, got {peak}");
}

#[test]
fn phase_wraps_every_period_and_survives_long_uptimes() {
    let period = millis(800);

    assert_eq!(phase_at(Duration::ZERO, period), 0.0);
    assert_eq!(phase_at(millis(200), period), 0.25);
    assert_eq!(phase_at(millis(1000), period), 0.25);
    assert_eq!(
        phase_at(Duration::from_secs(30 * 24 * 3600) + millis(200), period),
        0.25,
        "a month of uptime keeps millisecond precision"
    );
    assert_eq!(phase_at(millis(200), Duration::ZERO), 0.0);
}

#[test]
fn step_advances_once_per_interval_and_wraps() {
    let interval = millis(100);

    assert_eq!(step_at(Duration::ZERO, interval, 8), 0);
    assert_eq!(step_at(millis(99), interval, 8), 0);
    assert_eq!(step_at(millis(100), interval, 8), 1);
    assert_eq!(step_at(millis(850), interval, 8), 0);
    assert_eq!(step_at(millis(100), Duration::ZERO, 8), 0);
    assert_eq!(step_at(millis(100), interval, 0), 0);
}

#[test]
fn pulse_opacity_breathes_between_the_floor_and_full() {
    assert_eq!(pulse_opacity(0.0), 1.0);
    assert!((pulse_opacity(0.5) - Motion::PULSE_MIN_OPACITY).abs() < 1e-6);
    assert!((pulse_opacity(1.0) - 1.0).abs() < 1e-6);
}

#[test]
fn appear_rises_into_place_while_fading_in() {
    assert_eq!(
        EntranceFrame::appear(0.0),
        EntranceFrame {
            opacity: 0.0,
            rise: Motion::RISE
        }
    );
    assert_eq!(
        EntranceFrame::appear(1.0),
        EntranceFrame {
            opacity: 1.0,
            rise: px(0.0)
        }
    );
}

#[test]
fn pop_in_overshoots_its_place_but_never_its_opacity() {
    assert_eq!(
        EntranceFrame::pop_in(0.0),
        EntranceFrame {
            opacity: 0.0,
            rise: Motion::POP_RISE
        }
    );
    assert_eq!(
        EntranceFrame::pop_in(1.0),
        EntranceFrame {
            opacity: 1.0,
            rise: px(0.0)
        }
    );

    let frames: Vec<_> = (0..=100)
        .map(|step| EntranceFrame::pop_in(step as f32 / 100.0))
        .collect();
    assert!(
        frames.iter().any(|frame| frame.rise < px(0.0)),
        "the surface passes its resting place before settling"
    );
    assert!(frames.iter().all(|frame| frame.opacity <= 1.0));
}

#[test]
fn fade_moves_nothing() {
    assert_eq!(EntranceFrame::fade(0.0).opacity, 0.0);
    assert_eq!(EntranceFrame::fade(1.0).opacity, 1.0);
    assert_eq!(EntranceFrame::fade(0.3).rise, px(0.0));
}

#[test]
fn first_seen_reports_a_key_as_entering_only_inside_its_window() {
    let start = Instant::now();
    let mut seen = FirstSeen::new();

    assert!(seen.is_entering("row-1", start));
    assert!(seen.is_entering("row-1", start + millis(100)));
    assert!(
        !seen.is_entering("row-1", start + Motion::FIRST_SEEN_WINDOW),
        "the window is over"
    );
    assert!(
        !seen.is_entering("row-1", start + Duration::from_secs(60)),
        "a row scrolled back into view does not enter again"
    );
    assert!(
        seen.is_entering("row-2", start + Duration::from_secs(60)),
        "each key has its own window"
    );
}

#[test]
fn first_seen_forgets_keys_on_request() {
    let start = Instant::now();
    let later = start + Duration::from_secs(60);
    let mut seen = FirstSeen::new();
    seen.is_entering("kept", start);
    seen.is_entering("dropped", start);

    seen.retain(|key| *key == "kept");
    assert!(!seen.is_entering("kept", later));
    assert!(
        seen.is_entering("dropped", later),
        "a forgotten key enters again"
    );

    seen.clear();
    assert!(seen.is_entering("kept", later + Duration::from_secs(60)));
}

#[test]
fn slide_starts_settled_and_moves_to_its_new_target() {
    let start = Instant::now();
    let mut slide = Slide::settled(false);
    assert_eq!(slide.fraction(start), 0.0);
    assert!(!slide.is_running(start));

    slide.retarget(true, start, false);
    assert!(slide.is_open());
    assert_eq!(slide.fraction(start), 0.0);
    assert!(slide.is_running(start));

    let midway = slide.fraction(start + Motion::SLIDE / 2);
    assert!(
        midway > 0.5 && midway < 1.0,
        "ease-out is past half, got {midway}"
    );

    assert_eq!(slide.fraction(start + Motion::SLIDE), 1.0);
    assert!(!slide.is_running(start + Motion::SLIDE));
}

#[test]
fn slide_reverses_from_where_it_is() {
    let start = Instant::now();
    let turn = start + Motion::SLIDE / 4;
    let mut slide = Slide::settled(false);
    slide.retarget(true, start, false);
    let reached = slide.fraction(turn);

    slide.retarget(false, turn, false);

    assert!(!slide.is_open());
    assert_eq!(slide.fraction(turn), reached, "no jump at the turn");
    assert!(slide.fraction(turn + millis(30)) < reached);
    assert_eq!(slide.fraction(turn + Motion::SLIDE), 0.0);
}

#[test]
fn slide_keeps_its_progress_when_asked_for_the_same_target() {
    let start = Instant::now();
    let later = start + Motion::SLIDE / 2;
    let mut slide = Slide::settled(false);
    slide.retarget(true, start, false);
    let reached = slide.fraction(later);

    slide.retarget(true, later, false);

    assert_eq!(slide.fraction(later), reached);
    assert_eq!(slide.fraction(start + Motion::SLIDE), 1.0);
}

#[test]
fn slide_jumps_under_reduced_motion() {
    let start = Instant::now();
    let mut slide = Slide::settled(false);

    slide.retarget(true, start, true);

    assert_eq!(slide.fraction(start), 1.0);
    assert!(!slide.is_running(start));
}

#[derive(Clone, Copy, PartialEq)]
enum Indicator {
    None,
    Spinner,
    Pulse,
}

struct Host {
    indicator: Indicator,
    renders: usize,
}

impl Render for Host {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.renders += 1;

        let content = match self.indicator {
            Indicator::None => div(),
            Indicator::Spinner => div().child(Spinner::live()),
            Indicator::Pulse => pulse(div(), window, cx),
        };
        div().size_full().child(content)
    }
}

fn open_host(
    indicator: Indicator,
    cx: &mut TestAppContext,
) -> (gpui::Entity<Host>, &mut VisualTestContext) {
    cx.update(install_theme);
    let (host, window) = cx.add_window_view(|_, _| Host {
        indicator,
        renders: 0,
    });
    window.run_until_parked();
    (host, window)
}

fn pending(window: &mut VisualTestContext) -> usize {
    window.update(|_, cx| pending_live_frames(cx))
}

fn renders(host: &gpui::Entity<Host>, window: &mut VisualTestContext) -> usize {
    window.update(|_, cx| host.read(cx).renders)
}

#[gpui::test]
fn an_idle_view_asks_for_no_frames(cx: &mut TestAppContext) {
    let (host, window) = open_host(Indicator::None, cx);
    let drawn = renders(&host, window);

    window.executor().advance_clock(Duration::from_secs(2));
    window.run_until_parked();

    assert_eq!(pending(window), 0);
    assert_eq!(
        renders(&host, window),
        drawn,
        "nothing redraws an idle view"
    );
}

#[gpui::test]
fn a_live_spinner_redraws_its_view_once_per_step(cx: &mut TestAppContext) {
    let (host, window) = open_host(Indicator::Spinner, cx);
    assert_eq!(pending(window), 1, "one frame is scheduled");
    let drawn = renders(&host, window);

    window
        .executor()
        .advance_clock(millis(Spinner::INTERVAL_MS));
    window.run_until_parked();

    assert_eq!(
        renders(&host, window),
        drawn + 1,
        "the view redraws once when the step is due"
    );
    assert_eq!(pending(window), 1, "and schedules the next step");
}

#[gpui::test]
fn several_indicators_in_one_view_share_one_frame(cx: &mut TestAppContext) {
    cx.update(install_theme);
    struct Many;
    impl Render for Many {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div()
                .child(Spinner::live())
                .child(Spinner::live())
                .child(Spinner::live())
        }
    }
    let (_, window) = cx.add_window_view(|_, _| Many);
    window.run_until_parked();

    assert_eq!(pending(window), 1);
}

#[gpui::test]
fn a_pulsing_element_keeps_its_view_alive_at_the_live_frame_rate(cx: &mut TestAppContext) {
    let (host, window) = open_host(Indicator::Pulse, cx);
    assert_eq!(pending(window), 1);
    let drawn = renders(&host, window);

    window.executor().advance_clock(Motion::LIVE_FRAME);
    window.run_until_parked();

    assert_eq!(renders(&host, window), drawn + 1);
}

#[gpui::test]
fn reduced_motion_stops_live_indicators_from_asking_for_frames(cx: &mut TestAppContext) {
    cx.update(|cx| cx.set_reduce_motion(true));

    for indicator in [Indicator::Spinner, Indicator::Pulse] {
        let (host, window) = open_host(indicator, cx);
        let drawn = renders(&host, window);

        window.executor().advance_clock(Duration::from_secs(2));
        window.run_until_parked();

        assert_eq!(pending(window), 0);
        assert_eq!(renders(&host, window), drawn);
    }
}

#[gpui::test]
fn a_view_that_drops_its_indicator_goes_quiet(cx: &mut TestAppContext) {
    let (host, window) = open_host(Indicator::Spinner, cx);

    window.update(|_, cx| {
        host.update(cx, |host, cx| {
            host.indicator = Indicator::None;
            cx.notify();
        })
    });
    window.run_until_parked();
    window.executor().advance_clock(Duration::from_secs(2));
    window.run_until_parked();

    assert_eq!(pending(window), 0);
}
