//! Tests for `key_hints`: the pure model rules first, then the window-level
//! visibility contract against gpui's real pending-input machinery.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use gpui::prelude::*;
use gpui::{
    Action, App, Bounds, Entity, KeyBinding, Keystroke, Modifiers, Pixels, Render, SharedString,
    Subscription, TestAppContext, VisualTestContext, Window, div, px,
};

use super::*;
use crate::strings::Strings;
use crate::tokens::{BASE_REM, KeyHintMetrics};

gpui::actions!(key_hints_test, [TestRun, TestShort, TestA, TestB, TestC]);

// ---------------------------------------------------------------------------
// Model rules
// ---------------------------------------------------------------------------

/// The model test label resolver: Alpha, Beta and Gamma; the other actions
/// carry no label.
fn test_labels() -> impl Fn(&dyn Action) -> Option<SharedString> {
    |action| {
        if action.as_any().downcast_ref::<TestA>().is_some() {
            Some("Alpha".into())
        } else if action.as_any().downcast_ref::<TestB>().is_some() {
            Some("Beta".into())
        } else if action.as_any().downcast_ref::<TestC>().is_some() {
            Some("Gamma".into())
        } else {
            None
        }
    }
}

/// A test keystroke: every input here is a literal key the parser accepts,
/// so the fallback branch only keeps the helper total.
fn keystroke(source: &str) -> Keystroke {
    match super::parse_keystroke(source) {
        Ok(keystroke) => keystroke,
        Err(_) => Keystroke {
            modifiers: Modifiers::default(),
            key: source.to_string(),
            key_char: None,
        },
    }
}

fn parse_keystrokes(source: &str) -> Vec<Keystroke> {
    source.split_whitespace().map(keystroke).collect()
}

fn binding(keystrokes: &'static str, action: impl Action) -> KeyBinding {
    KeyBinding::new(keystrokes, action, None)
}

fn model(
    pending: &str,
    bindings: &[KeyBinding],
    settings: &KeyHintSettings,
) -> Option<KeyHintModel> {
    build_hint(
        &parse_keystrokes(pending),
        bindings,
        settings,
        &test_labels(),
    )
}

fn caps(keys: &[&str]) -> Vec<SharedString> {
    keys.iter().map(|key| (*key).into()).collect()
}

fn entry(keycaps: &[&str], label: &str, group_size: Option<usize>) -> KeyHintEntry {
    KeyHintEntry {
        keycaps: caps(keycaps),
        label: label.into(),
        group_size,
    }
}

#[test]
fn the_default_settings_enable_the_island_after_the_default_delay() {
    let settings = KeyHintSettings::default();
    assert!(settings.enabled);
    assert_eq!(settings.style, KeyHintStyle::Island);
    assert_eq!(settings.delay, KeyHintMetrics::DEFAULT_DELAY);
    assert_eq!(settings.order, KeyHintOrder::Keymap);
    assert_eq!(settings.scope, KeyHintScope::LeaderOnly);
    assert_eq!(settings.leader, None);
}

#[test]
fn disabled_settings_build_no_model() {
    let settings = KeyHintSettings {
        enabled: false,
        scope: KeyHintScope::AnyPending,
        ..KeyHintSettings::default()
    };
    let bindings = [binding("d d", TestA {})];

    assert_eq!(model("d", &bindings, &settings), None);
}

#[test]
fn an_empty_pending_sequence_builds_no_model() {
    let settings = KeyHintSettings {
        scope: KeyHintScope::AnyPending,
        ..KeyHintSettings::default()
    };
    let bindings = [binding("d d", TestA {})];

    assert_eq!(model("", &bindings, &settings), None);
}

#[test]
fn the_leader_only_scope_without_a_leader_builds_no_model() {
    let settings = KeyHintSettings::default();
    let bindings = [binding("space r", TestA {})];

    assert_eq!(model("space", &bindings, &settings), None);
}

#[test]
fn the_leader_only_scope_ignores_a_sequence_that_does_not_start_with_the_leader() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    let bindings = [binding("d d", TestA {})];

    assert_eq!(model("d", &bindings, &settings), None);
}

#[test]
fn the_any_pending_scope_shows_a_sequence_without_the_leader() {
    let settings = KeyHintSettings {
        scope: KeyHintScope::AnyPending,
        ..KeyHintSettings::default()
    };
    let bindings = [binding("d d", TestA {})];

    // The continuation is what the user has not typed yet: after `d` the
    // remaining key of `d d` is one `d`, the artboard 02 state 3 entry.
    assert_eq!(
        model("d", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["d"])],
            entries: vec![entry(&["d"], "Alpha", None)],
        })
    );
}

#[test]
fn an_entry_holds_the_remaining_keystrokes_and_the_action_label() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    let bindings = [binding("space r", TestA {})];

    assert_eq!(
        model("space", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["Space"])],
            entries: vec![entry(&["r"], "Alpha", None)],
        })
    );
}

#[test]
fn the_first_labeled_binding_for_a_keystroke_wins() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    let bindings = [
        binding("space r", TestA {}),
        binding("space r", TestB {}),
        binding("space s", TestC {}),
    ];

    assert_eq!(
        model("space", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["Space"])],
            // `r` keeps its highest-precedence label; the keymap order lists
            // the slice (gpui order) reversed.
            entries: vec![entry(&["s"], "Gamma", None), entry(&["r"], "Alpha", None)],
        })
    );
}

#[test]
fn a_binding_without_a_label_is_skipped_and_the_next_one_claims_the_key() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    // TestRun carries no label in the model test resolver.
    let bindings = [binding("space r", TestRun {}), binding("space r", TestA {})];

    assert_eq!(
        model("space", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["Space"])],
            entries: vec![entry(&["r"], "Alpha", None)],
        })
    );
}

#[test]
fn the_keymap_order_lists_entries_in_definition_order() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    // gpui returns continuations highest precedence first: the binding
    // defined last comes first.
    let bindings = [
        binding("space c", TestC {}),
        binding("space b", TestB {}),
        binding("space a", TestA {}),
    ];

    let entries = model("space", &bindings, &settings).map(|model| model.entries);
    assert_eq!(
        entries,
        Some(vec![
            entry(&["a"], "Alpha", None),
            entry(&["b"], "Beta", None),
            entry(&["c"], "Gamma", None),
        ])
    );
}

#[test]
fn bindings_with_a_longer_continuation_group_under_their_next_keystroke() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    let bindings = [
        binding("space t n", TestA {}),
        binding("space t w", TestB {}),
        binding("space t l", TestC {}),
        binding("space t h", TestRun {}),
        binding("space r", TestA {}),
    ];

    assert_eq!(
        model("space", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["Space"])],
            // The slice is in gpui's order, highest precedence first, so the
            // keymap order shows it reversed.
            entries: vec![
                entry(&["r"], "Alpha", None),
                KeyHintEntry {
                    keycaps: caps(&["t"]),
                    label: SharedString::default(),
                    group_size: Some(4),
                },
            ],
        })
    );
}

#[test]
fn a_group_counts_every_binding_under_its_key_even_unlabeled_ones() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    let bindings = [
        binding("space t n", TestA {}),
        binding("space t w", TestRun {}),
    ];

    assert_eq!(
        model("space", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["Space"])],
            entries: vec![KeyHintEntry {
                keycaps: caps(&["t"]),
                label: SharedString::default(),
                group_size: Some(2),
            }],
        })
    );
}

#[test]
fn alphabetical_order_sorts_entries_by_the_keystroke_display_text() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        order: KeyHintOrder::Alphabetical,
        ..KeyHintSettings::default()
    };
    let bindings = [
        binding("space z", TestA {}),
        binding("space a", TestB {}),
        binding("space m", TestC {}),
    ];

    assert_eq!(
        model("space", &bindings, &settings),
        Some(KeyHintModel {
            pending: vec![caps(&["Space"])],
            entries: vec![
                entry(&["a"], "Beta", None),
                entry(&["m"], "Gamma", None),
                entry(&["z"], "Alpha", None),
            ],
        })
    );
}

#[test]
fn bindings_not_longer_than_the_pending_sequence_leave_no_entries() {
    let settings = KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    };
    let bindings = [binding("space", TestA {}), binding("space r", TestB {})];

    // The completed `space` binding leaves no continuation, and `space r`
    // no longer extends the full sequence: nothing to show.
    assert_eq!(model("space r", &bindings, &settings), None);
}

#[test]
fn keystroke_caps_print_one_keycap_per_key_with_named_keys_titled() {
    assert_eq!(keystroke_caps(&keystroke("space")), caps(&["Space"]));
    assert_eq!(
        keystroke_caps(&keystroke("ctrl-shift-2")),
        caps(&["Ctrl", "Shift", "2"])
    );
    assert_eq!(keystroke_caps(&keystroke("escape")), caps(&["Esc"]));
    assert_eq!(keystroke_caps(&keystroke("d")), caps(&["d"]));
}

#[test]
fn the_leader_match_ignores_the_character_the_key_typed() {
    let leader = keystroke("space");
    let typed_with_character = Keystroke {
        key_char: Some(" ".into()),
        ..keystroke("space")
    };

    assert!(matches_leader(&typed_with_character, &leader));
    assert!(!matches_leader(&keystroke("x"), &leader));
}

// ---------------------------------------------------------------------------
// Layout arithmetic
// ---------------------------------------------------------------------------

#[test]
fn the_island_columns_follow_the_pane_width_and_cap_at_four() {
    let rem = px(BASE_REM);
    assert_eq!(island_columns(px(1500.0), rem), 4);
    assert_eq!(island_columns(px(2000.0), rem), 4);
    assert_eq!(island_columns(px(680.0), rem), 3);
    assert_eq!(island_columns(px(480.0), rem), 2);
    assert_eq!(island_columns(px(300.0), rem), 1);
}

#[test]
fn a_larger_interface_font_widens_the_columns() {
    let doubled = px(BASE_REM * 2.0);
    assert_eq!(island_columns(px(1000.0), px(BASE_REM)), 4);
    assert_eq!(
        island_columns(px(1000.0), doubled),
        2,
        "the text column scales with the interface font size"
    );
    assert!(bar_columns(px(1920.0), doubled) < bar_columns(px(1920.0), px(BASE_REM)));
}

#[test]
fn a_chord_in_the_pending_sequence_stays_one_step() {
    let settings = KeyHintSettings {
        scope: KeyHintScope::AnyPending,
        ..KeyHintSettings::default()
    };
    let bindings = [binding("ctrl-k ctrl-c", TestA {})];

    let pending = model("ctrl-k", &bindings, &settings).map(|model| model.pending);
    assert_eq!(
        pending,
        Some(vec![keystroke_caps(&keystroke("ctrl-k"))]),
        "one keycap group per pending keystroke"
    );
}

#[test]
fn the_bar_columns_fill_the_band_between_its_fixed_slots() {
    let rem = px(BASE_REM);
    assert_eq!(bar_columns(px(1920.0), rem), 8);
    assert_eq!(bar_columns(px(880.0), rem), 2);
    assert_eq!(bar_columns(px(300.0), rem), 1);
}

#[test]
fn the_corner_rows_follow_the_document_height_fraction() {
    let rem = px(BASE_REM);
    assert_eq!(corner_rows(px(1040.0), rem), 23);
    assert_eq!(corner_rows(px(600.0), rem), 12);
    assert_eq!(corner_rows(px(100.0), rem), 1);
}

#[test]
fn the_last_slot_becomes_the_more_cell_past_the_capacity() {
    assert_eq!(split_entries(8, 12), (8, None));
    assert_eq!(split_entries(12, 12), (12, None));
    assert_eq!(split_entries(15, 12), (11, Some(4)));
    assert_eq!(split_entries(30, 24), (23, Some(7)));
}

#[gpui::test]
fn group_labels_come_from_the_text_seam(cx: &mut TestAppContext) {
    cx.update(|cx| crate::strings::install(cx, test_strings()));

    cx.update(|cx| {
        let mut model = KeyHintModel {
            pending: vec![caps(&["t"])],
            entries: vec![
                entry(&["n"], "Alpha", None),
                KeyHintEntry {
                    keycaps: caps(&["t"]),
                    label: SharedString::default(),
                    group_size: Some(4),
                },
            ],
        };

        fill_group_labels(&mut model, cx);

        assert_eq!(
            model.entries,
            vec![
                entry(&["n"], "Alpha", None),
                entry(&["t"], "key_hints.group count=4", Some(4)),
            ]
        );
    });
}

// ---------------------------------------------------------------------------
// Window-level visibility
// ---------------------------------------------------------------------------

/// The window test label resolver: Run and Short; the other actions carry
/// no label.
fn window_labels() -> impl Fn(&dyn Action, &App) -> Option<SharedString> {
    |action, _| {
        if action.as_any().downcast_ref::<TestRun>().is_some() {
            Some("Run".into())
        } else if action.as_any().downcast_ref::<TestShort>().is_some() {
            Some("Short".into())
        } else {
            None
        }
    }
}

/// A translator the window tests read: the key back as text, with arguments
/// appended so the interpolation path is observable.
fn test_strings() -> Strings {
    Strings {
        text: |key| key.to_string().into(),
        text_with: |key, args| {
            let mut text = key.to_string();
            for (name, value) in args {
                text.push_str(&format!(" {name}={value}"));
            }
            text.into()
        },
    }
}

/// The host window: the two slots every product renders.
struct Host {
    hints: Entity<KeyHints>,
    _hints_subscription: Subscription,
}

impl Host {
    fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let hints = cx.new(|cx| KeyHints::new(window, cx));
        let subscription = cx.observe(&hints, |_, _, cx| cx.notify());
        Self {
            hints,
            _hints_subscription: subscription,
        }
    }
}

impl Render for Host {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let overlay = self.hints.read(cx).document_overlay(window, cx);
        let bar = self.hints.read(cx).bar(window, cx);

        div()
            .id("document-area")
            .debug_selector(|| "document-area".to_string())
            .relative()
            .size_full()
            .children(overlay)
            .children(bar)
    }
}

fn leader_settings() -> KeyHintSettings {
    KeyHintSettings {
        leader: Some(keystroke("space")),
        ..KeyHintSettings::default()
    }
}

fn set_up_window(
    cx: &mut TestAppContext,
    bindings: Vec<KeyBinding>,
    hint_settings: KeyHintSettings,
) -> (&mut VisualTestContext, Rc<Cell<usize>>, Rc<Cell<usize>>) {
    let run_count = Rc::new(Cell::new(0));
    let short_count = Rc::new(Cell::new(0));

    cx.update(|cx| {
        cx.bind_keys(bindings);
        cx.set_reduce_motion(true);
        gpui_component::init(cx);
        set_settings(hint_settings, cx);
        install_labels(window_labels(), cx);
        crate::strings::install(cx, test_strings());

        let count = run_count.clone();
        cx.on_action(move |_: &TestRun, _| count.set(count.get() + 1));
        let count = short_count.clone();
        cx.on_action(move |_: &TestShort, _| count.set(count.get() + 1));
    });

    let (_host, window) = cx.add_window_view(Host::new);
    (window, run_count, short_count)
}

fn show_the_hint(window: &mut VisualTestContext) {
    window
        .executor()
        .advance_clock(KeyHintMetrics::DEFAULT_DELAY);
    window.run_until_parked();
}

fn hint_bounds(window: &mut VisualTestContext) -> Option<Bounds<Pixels>> {
    window.debug_bounds("key-hints")
}

#[gpui::test]
fn the_hint_appears_after_the_delay_and_completes_the_sequence(cx: &mut TestAppContext) {
    let (window, run_count, _) =
        set_up_window(cx, vec![binding("space r", TestRun {})], leader_settings());
    window.run_until_parked();
    assert!(hint_bounds(window).is_none());

    window.simulate_keystrokes("space");
    assert!(
        hint_bounds(window).is_none(),
        "the hint waits out its delay"
    );

    show_the_hint(window);
    assert!(
        hint_bounds(window).is_some(),
        "the hint shows after the delay"
    );
    assert!(
        window.debug_bounds("key-hints-entry-0").is_some(),
        "the entry cells carry stable ids"
    );
    assert_eq!(run_count.get(), 0);

    window.simulate_keystrokes("r");
    assert_eq!(
        run_count.get(),
        1,
        "the second stroke completes the binding"
    );
    assert!(
        hint_bounds(window).is_none(),
        "the hint hides when the sequence completes"
    );
}

#[gpui::test]
fn disabled_settings_never_show_the_hint(cx: &mut TestAppContext) {
    let settings = KeyHintSettings {
        enabled: false,
        ..leader_settings()
    };
    let (window, _, _) = set_up_window(cx, vec![binding("space r", TestRun {})], settings);
    window.run_until_parked();

    window.simulate_keystrokes("space");
    show_the_hint(window);
    assert!(hint_bounds(window).is_none());
}

#[gpui::test]
fn an_exact_binding_of_higher_precedence_dispatches_at_once_with_nothing_pending(
    cx: &mut TestAppContext,
) {
    // gpui resolves a prefix against the keymap's precedence: when the
    // exact match is bound after the longer binding it outranks it, the
    // first key dispatches at once and no pending sequence ever exists for
    // a hint to pause. The pause tests below bind the shorter binding
    // first, the order the product keymap compiles its layers in.
    let bindings = vec![
        binding("space r", TestRun {}),
        binding("space", TestShort {}),
    ];
    let (window, _, short_count) = set_up_window(cx, bindings, leader_settings());
    window.run_until_parked();

    window.simulate_keystrokes("space");
    show_the_hint(window);

    assert_eq!(short_count.get(), 1, "the exact binding wins at once");
    assert!(
        !window.update(|window, _| window.has_pending_keystrokes()),
        "no sequence stays pending for the hint"
    );
    assert!(hint_bounds(window).is_none());
}

#[gpui::test]
fn a_visible_hint_pauses_the_pending_input_timeout(cx: &mut TestAppContext) {
    let bindings = vec![
        // The shorter binding is bound first, so it holds the lower keymap
        // precedence, the way the product keymap binds the plain `space`
        // chord before its leader sequences (`space r`). gpui keeps a prefix
        // pending only when the exact match does not outrank it; with a
        // shorter binding that also matches, gpui would flush the sequence
        // after one second without the hint's pause.
        binding("space", TestShort {}),
        binding("space r", TestRun {}),
    ];
    let (window, run_count, short_count) = set_up_window(cx, bindings, leader_settings());
    window.run_until_parked();

    window.simulate_keystrokes("space");
    show_the_hint(window);
    assert!(hint_bounds(window).is_some());

    window.executor().advance_clock(Duration::from_secs(3));
    window.run_until_parked();
    assert_eq!(short_count.get(), 0, "the paused sequence is not flushed");
    assert!(
        hint_bounds(window).is_some(),
        "the hint stays while the sequence is pending"
    );

    window.simulate_keystrokes("r");
    assert_eq!(run_count.get(), 1);
    assert_eq!(short_count.get(), 0);
    assert!(hint_bounds(window).is_none());
}

#[gpui::test]
fn the_paused_sequence_is_still_pending_after_its_flush_deadline(cx: &mut TestAppContext) {
    let bindings = vec![
        // Bound before the longer binding for the same reason as in
        // `a_visible_hint_pauses_the_pending_input_timeout`.
        binding("space", TestShort {}),
        binding("space r", TestRun {}),
    ];
    let (window, _, short_count) = set_up_window(cx, bindings, leader_settings());
    window.run_until_parked();

    window.simulate_keystrokes("space");
    show_the_hint(window);
    window.executor().advance_clock(Duration::from_secs(3));
    window.run_until_parked();

    assert_eq!(short_count.get(), 0);
    let still_pending = window.update(|window, _| window.pending_input_keystrokes().is_some());
    assert!(still_pending, "the sequence is still pending");
}

#[gpui::test]
fn a_newer_keystroke_restarts_the_delay(cx: &mut TestAppContext) {
    let bindings = vec![
        binding("space t n", TestRun {}),
        binding("space t w", TestShort {}),
    ];
    let (window, _, _) = set_up_window(cx, bindings, leader_settings());
    window.run_until_parked();

    window.simulate_keystrokes("space");
    window.executor().advance_clock(Duration::from_millis(100));
    window.simulate_keystrokes("t");

    // The second keystroke cancelled the first timer: at the original
    // deadline nothing shows yet.
    window.executor().advance_clock(Duration::from_millis(100));
    window.run_until_parked();
    assert!(
        hint_bounds(window).is_none(),
        "the restarted delay keeps the hint hidden"
    );

    window.executor().advance_clock(Duration::from_millis(100));
    window.run_until_parked();
    assert!(
        hint_bounds(window).is_some(),
        "the hint shows at the new deadline"
    );
}

#[gpui::test]
fn a_key_without_a_continuation_hides_the_hint_at_once(cx: &mut TestAppContext) {
    let (window, run_count, _) =
        set_up_window(cx, vec![binding("space r", TestRun {})], leader_settings());
    window.run_until_parked();

    window.simulate_keystrokes("space");
    show_the_hint(window);
    assert!(hint_bounds(window).is_some());

    window.simulate_keystrokes("x");
    assert!(hint_bounds(window).is_none());
    assert_eq!(run_count.get(), 0);
}

#[gpui::test]
fn disabling_the_hint_while_visible_hides_it_and_resumes_the_timeout(cx: &mut TestAppContext) {
    let bindings = vec![
        // Bound before the longer binding for the same reason as in
        // `a_visible_hint_pauses_the_pending_input_timeout`.
        binding("space", TestShort {}),
        binding("space r", TestRun {}),
    ];
    let (window, _, short_count) = set_up_window(cx, bindings, leader_settings());
    window.run_until_parked();

    window.simulate_keystrokes("space");
    show_the_hint(window);
    assert!(hint_bounds(window).is_some());

    let mut settings = leader_settings();
    settings.enabled = false;
    window.update(|_, cx| set_settings(settings, cx));
    window.run_until_parked();
    assert!(
        hint_bounds(window).is_none(),
        "disabling hides the hint at once"
    );

    // The pause was released: the sequence flushes after its deadline and
    // the shorter binding runs.
    window.executor().advance_clock(Duration::from_secs(3));
    window.run_until_parked();
    assert_eq!(short_count.get(), 1);
}

#[gpui::test]
fn each_style_renders_in_its_slot_with_its_geometry(cx: &mut TestAppContext) {
    // Island: centered, capped at four columns. The island sizes to its
    // entries, so the test binds two rows of entries: eight labeled
    // bindings fill the four columns the 1920 px test display allows.
    let (window, _, _) = set_up_window(
        cx,
        vec![
            binding("space a", TestRun {}),
            binding("space b", TestRun {}),
            binding("space c", TestRun {}),
            binding("space d", TestRun {}),
            binding("space e", TestRun {}),
            binding("space f", TestRun {}),
            binding("space g", TestRun {}),
            binding("space h", TestRun {}),
        ],
        leader_settings(),
    );
    window.run_until_parked();
    window.simulate_keystrokes("space");
    show_the_hint(window);

    let expected_island_width = KeyHintMetrics::COLUMN_WIDTH.to_pixels(px(BASE_REM)) * 4.0
        + KeyHintMetrics::COLUMN_GAP * 3.0
        + KeyHintMetrics::SURFACE_PADDING_X * 2.0;
    assert_eq!(
        hint_bounds(window).map(|bounds| bounds.size.width),
        Some(expected_island_width),
        "the island draws four 200 px columns"
    );

    // Corner: anchored bottom-right, at most 300 px wide.
    let corner_settings = KeyHintSettings {
        style: KeyHintStyle::Corner,
        ..leader_settings()
    };
    window.update(|_, cx| set_settings(corner_settings, cx));
    window.run_until_parked();
    assert_eq!(
        hint_bounds(window).map(|bounds| bounds.size.width),
        Some(KeyHintMetrics::CORNER_WIDTH.to_pixels(px(BASE_REM))),
        "the corner draws its 300 px column"
    );

    // Bar: full width in the slot above the status bar.
    let bar_settings = KeyHintSettings {
        style: KeyHintStyle::Bar,
        ..leader_settings()
    };
    window.update(|_, cx| set_settings(bar_settings, cx));
    window.run_until_parked();
    let area_width = window
        .debug_bounds("document-area")
        .map(|bounds| bounds.size.width);
    assert_eq!(
        hint_bounds(window).map(|bounds| bounds.size.width),
        area_width,
        "the bar spans the full width"
    );
}
