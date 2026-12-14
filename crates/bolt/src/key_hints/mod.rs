//! The key-hint surface: a passive overlay that lists the live keymap's
//! bindings that continue the pending keystrokes, in one of three styles.
//!
//! The product supplies two seams and one entity per window:
//!
//! - [`set_settings`] publishes the product's key-hint settings; [`settings`]
//!   reads them back (the defaults, before the first call).
//! - [`install_labels`] publishes the product's action-label resolver, the
//!   only way an action gets a name here; a binding without a label is
//!   skipped.
//! - [`KeyHints`] observes the window's pending input. The host renders
//!   [`KeyHints::document_overlay`] as the last child of the document area
//!   (Island and Corner styles) and [`KeyHints::bar`] above the status bar
//!   (Bar style), and observes the entity so every visibility change
//!   re-renders it.
//!
//! Visibility: a model appears after the settings' delay, restarted by every
//! newer keystroke, and hides at once when the sequence clears or has no
//! continuation. While visible, the hint pauses gpui's pending-input timeout
//! so the sequence never flushes under the reader, and resumes it on hide.
//! The hint is passive — no focus, no click handlers — and enters with the
//! opacity-only popover entrance.

mod model;
#[cfg(test)]
mod tests;

pub use model::{
    KeyHintEntry, KeyHintModel, KeyHintOrder, KeyHintScope, KeyHintSettings, KeyHintStyle,
    build_hint, host_operating_system, keystroke_caps, matches_leader, parse_keystroke,
};

use std::sync::Arc;

use gpui::prelude::*;
use gpui::{
    Action, AnyElement, App, Context, Div, Entity, FontWeight, Global, Keystroke, Pixels, Render,
    SharedString, Stateful, Subscription, Task, Window, div, px,
};
use gpui_component::{ActiveTheme, IconName};

use crate::fonts;
use crate::motion::Entrance;
use crate::primitives::{Chamfer, Icon, Kbd, SurfaceRole, surface};
use crate::strings;
use crate::tokens::{Borders, ChamferCut, ChromeColors, KbdMetrics, KeyHintMetrics};

/// The product-published settings every window's hints read.
struct KeyHintSettingsGlobal(KeyHintSettings);

impl Global for KeyHintSettingsGlobal {}

/// The product-installed action-label resolver.
struct KeyHintLabels(Arc<dyn Fn(&dyn Action, &App) -> Option<SharedString>>);

impl Global for KeyHintLabels {}

/// Publishes the key-hint settings and refreshes every window, so the hints
/// pick the change up immediately.
pub fn set_settings(settings: KeyHintSettings, cx: &mut App) {
    cx.set_global(KeyHintSettingsGlobal(settings));
    cx.refresh_windows();
}

/// The published settings, or the defaults before the product publishes any.
pub fn settings(cx: &App) -> KeyHintSettings {
    match cx.try_global::<KeyHintSettingsGlobal>() {
        Some(global) => global.0.clone(),
        None => KeyHintSettings::default(),
    }
}

/// Installs the product's action-label resolver. Call once at startup,
/// before the first window; installing again replaces the value.
pub fn install_labels(
    label: impl Fn(&dyn Action, &App) -> Option<SharedString> + 'static,
    cx: &mut App,
) {
    cx.set_global(KeyHintLabels(Arc::new(label)));
}

/// The words of the surface, through the text seam.
const KEY_LEADER: &str = "key_hints.leader";
const KEY_CANCEL: &str = "key_hints.cancel";
const KEY_MORE: &str = "key_hints.more";
const KEY_GROUP: &str = "key_hints.group";

/// One window's key hints.
///
/// The entity owns the visibility state machine: it rebuilds the model from
/// the window's pending input and the live keymap on every change, shows the
/// model after the settings' delay through a generation-keyed timer, and
/// pauses the window's pending-input timeout while visible. The host
/// observes the entity and renders its two slots.
pub struct KeyHints {
    pending: Vec<Keystroke>,
    model: Option<KeyHintModel>,
    visible: bool,
    generation: u64,
    _pending_subscription: Subscription,
    _settings_subscription: Subscription,
    _delay_task: Option<Task<()>>,
}

impl KeyHints {
    /// Creates the hints for a window and observes its pending input and the
    /// published settings.
    pub fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        let pending_subscription = cx.observe_pending_input(window, Self::pending_input_changed);
        let settings_subscription =
            cx.observe_global_in::<KeyHintSettingsGlobal>(window, Self::settings_changed);

        Self {
            pending: Vec::new(),
            model: None,
            visible: false,
            generation: 0,
            _pending_subscription: pending_subscription,
            _settings_subscription: settings_subscription,
            _delay_task: None,
        }
    }

    /// The Island and Corner hints, absolutely positioned for the document
    /// area. `None` for the Bar style, when disabled, or while hidden.
    pub fn document_overlay(&self, window: &Window, cx: &App) -> Option<AnyElement> {
        let hint_settings = settings(cx);

        if !hint_settings.enabled || !self.visible || hint_settings.style == KeyHintStyle::Bar {
            return None;
        }

        let model = self.model.as_ref()?;
        let viewport = window.viewport_size();
        let rem_size = window.rem_size();

        let (columns, width, capacity, max_height, narrow) = match hint_settings.style {
            KeyHintStyle::Island => {
                let columns = island_columns(viewport.width, rem_size);
                let capacity = columns * KeyHintMetrics::MAX_ROWS;
                (columns, None, capacity, None, false)
            }
            KeyHintStyle::Corner => {
                let width = KeyHintMetrics::CORNER_WIDTH
                    .to_pixels(rem_size)
                    .min((viewport.width - KeyHintMetrics::CORNER_EDGE_INSET * 2.0).max(px(0.0)));
                let available_height = document_height_allowance(viewport.height);
                let capacity = corner_rows(viewport.height, rem_size);
                let narrow = width < KeyHintMetrics::CANCEL_MIN_WIDTH;
                (1, Some(width), capacity, Some(available_height), narrow)
            }
            KeyHintStyle::Bar => return None,
        };

        let surface = self.render_surface(
            &hint_settings,
            model,
            SurfaceLayout {
                columns,
                width,
                capacity,
                max_height,
                narrow,
            },
            cx,
        );

        let overlay = div()
            .absolute()
            .inset_0()
            .flex()
            .items_end()
            .pb(KeyHintMetrics::ISLAND_INSET);

        let overlay = match hint_settings.style {
            KeyHintStyle::Island => overlay.justify_center(),
            KeyHintStyle::Corner => overlay.justify_end().pr(KeyHintMetrics::CORNER_EDGE_INSET),
            KeyHintStyle::Bar => overlay,
        };

        Some(overlay.child(surface).into_any_element())
    }

    /// The Bar hint, a full-width band for the slot above the status bar.
    /// `None` for the other styles, when disabled, or while hidden.
    pub fn bar(&self, window: &Window, cx: &App) -> Option<AnyElement> {
        let hint_settings = settings(cx);

        if !hint_settings.enabled || !self.visible || hint_settings.style != KeyHintStyle::Bar {
            return None;
        }

        let model = self.model.as_ref()?;
        let theme = cx.theme();
        let viewport = window.viewport_size();
        let rem_size = window.rem_size();
        let columns = bar_columns(viewport.width, rem_size);
        let capacity = columns * KeyHintMetrics::MAX_ROWS;
        let grid = self.render_grid(&hint_settings, model, columns, capacity, cx);

        let band = div()
            .id("key-hints")
            .debug_selector(|| "key-hints".to_string())
            .flex()
            .items_start()
            .gap(KeyHintMetrics::BAR_GAP)
            .py(KeyHintMetrics::BAR_PADDING_Y)
            .px(KeyHintMetrics::BAR_PADDING_X)
            .w_full()
            .border_t_1()
            .border_color(theme.border)
            .bg(theme.background)
            .child(
                div()
                    .flex()
                    .items_center()
                    .flex_shrink_0()
                    .w(KeyHintMetrics::BAR_TITLE_WIDTH)
                    .h(KeyHintMetrics::ROW_HEIGHT)
                    .overflow_hidden()
                    .child(self.render_pending_chips(&hint_settings, model, cx)),
            )
            .child(div().flex_1().min_w_0().flex_col().children(grid))
            .child(
                div()
                    .flex()
                    .items_center()
                    .justify_end()
                    .flex_shrink_0()
                    .w(KeyHintMetrics::BAR_CANCEL_WIDTH)
                    .h(KeyHintMetrics::ROW_HEIGHT)
                    .child(
                        div()
                            .text_size(KeyHintMetrics::TITLE_FONT)
                            .text_color(theme.muted_foreground)
                            .whitespace_nowrap()
                            .child(strings::text(cx, KEY_CANCEL)),
                    ),
            );

        Some(band.popover_in("key-hints-enter").into_any_element())
    }

    /// The popup surface shared by the Island and Corner styles: the title
    /// row, the divider and the entry grid over the overlay surface.
    fn render_surface(
        &self,
        hint_settings: &KeyHintSettings,
        model: &KeyHintModel,
        layout: SurfaceLayout,
        cx: &App,
    ) -> AnyElement {
        let SurfaceLayout {
            columns,
            width,
            capacity,
            max_height,
            narrow,
        } = layout;
        let theme = cx.theme();
        let grid = self.render_grid(hint_settings, model, columns, capacity, cx);

        let mut card = surface(SurfaceRole::Overlay, cx)
            .id("key-hints")
            .debug_selector(|| "key-hints".to_string())
            .relative()
            .flex()
            .flex_col()
            .gap(KeyHintMetrics::SURFACE_GAP)
            .py(KeyHintMetrics::SURFACE_PADDING_Y)
            .px(KeyHintMetrics::SURFACE_PADDING_X);

        if let Some(width) = width {
            card = card.w(width);
        }

        if let Some(max_height) = max_height {
            card = card.max_h(max_height).overflow_hidden();
        }

        let card = card
            .child(self.render_title_row(hint_settings, model, narrow, cx))
            .child(div().h(Borders::THIN).bg(theme.border))
            .child(div().flex_col().children(grid));

        div()
            .child(card)
            .popover_in("key-hints-enter")
            .into_any_element()
    }

    /// The title row: the pending keycaps, the leader word while the
    /// sequence is exactly the leader, and the cancel hint on the right.
    fn render_title_row(
        &self,
        hint_settings: &KeyHintSettings,
        model: &KeyHintModel,
        narrow: bool,
        cx: &App,
    ) -> Div {
        let theme = cx.theme();

        let mut row = div()
            .flex()
            .items_center()
            .gap(KeyHintMetrics::TITLE_GAP)
            .h(KeyHintMetrics::TITLE_HEIGHT)
            .child(self.render_pending_chips(hint_settings, model, cx))
            .child(div().flex_1());

        if !narrow {
            row = row.child(
                div()
                    .text_size(KeyHintMetrics::TITLE_FONT)
                    .text_color(theme.muted_foreground)
                    .whitespace_nowrap()
                    .child(strings::text(cx, KEY_CANCEL)),
            );
        }

        row
    }

    /// The pending keycaps, joined by chevrons, and the leader word when the
    /// sequence is exactly the leader.
    fn render_pending_chips(
        &self,
        hint_settings: &KeyHintSettings,
        model: &KeyHintModel,
        cx: &App,
    ) -> Div {
        let leader_shown = matches!(
            self.pending.first(),
            Some(first) if hint_settings
                .leader
                .as_ref()
                .is_some_and(|leader| matches_leader(first, leader))
        );

        let mut chips = div().flex().items_center().gap(KeyHintMetrics::TITLE_GAP);

        // One group per pending keystroke, so a chord such as `Ctrl K`
        // reads as one step and chevrons only separate steps.
        for (index, keycaps) in model.pending.iter().enumerate() {
            if index > 0 {
                chips = chips.child(
                    Icon::new(IconName::ChevronRight)
                        .size(KeyHintMetrics::CHEVRON)
                        .muted(),
                );
            }

            chips = chips.child(
                div()
                    .flex()
                    .items_center()
                    .gap(KeyHintMetrics::KEYCAP_GAP)
                    .children(
                        keycaps
                            .iter()
                            .map(|keycap| pending_keycap(keycap.clone(), cx)),
                    ),
            );
        }

        if leader_shown {
            chips = chips.child(
                div()
                    .text_size(KeyHintMetrics::TITLE_FONT)
                    .text_color(cx.theme().muted_foreground)
                    .child(strings::text(cx, KEY_LEADER)),
            );
        }

        chips
    }

    /// The entry grid: rows of entry cells, and the "+N more" cell that
    /// replaces the last slot when the entries exceed the capacity.
    fn render_grid(
        &self,
        hint_settings: &KeyHintSettings,
        model: &KeyHintModel,
        columns: usize,
        capacity: usize,
        cx: &App,
    ) -> Vec<AnyElement> {
        let (shown, more) = split_entries(model.entries.len(), capacity);
        let fixed_column = hint_settings.style != KeyHintStyle::Corner;
        let gap = if hint_settings.style == KeyHintStyle::Bar {
            KeyHintMetrics::BAR_COLUMN_GAP
        } else {
            KeyHintMetrics::COLUMN_GAP
        };

        let mut cells: Vec<(usize, GridCell<'_>)> = model
            .entries
            .iter()
            .take(shown)
            .enumerate()
            .map(|(index, entry)| (index, GridCell::Entry(entry)))
            .collect();

        if let Some(count) = more {
            cells.push((shown, GridCell::More(count)));
        }

        let mut rows = Vec::new();

        for row in cells.chunks(columns.max(1)) {
            let mut row_div = div().flex().items_start().gap(gap);

            for (index, cell) in row {
                match cell {
                    GridCell::Entry(entry) => {
                        row_div = row_div.child(entry_cell(entry, *index, fixed_column, cx))
                    }
                    GridCell::More(count) => {
                        row_div = row_div.child(more_cell(*count, *index, fixed_column, cx))
                    }
                }
            }

            rows.push(row_div.into_any_element());
        }

        rows
    }

    fn pending_input_changed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending = window
            .pending_input_keystrokes()
            .map(|keystrokes| keystrokes.to_vec())
            .unwrap_or_default();
        self.rebuild(window, cx);
    }

    fn settings_changed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.rebuild(window, cx);
    }

    /// Rebuilds the model and restarts the visibility state machine: a new
    /// model cancels any in-flight delay timer and either updates the
    /// visible hint in place or arms a fresh one; no model hides at once.
    fn rebuild(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.generation += 1;
        let generation = self.generation;
        self._delay_task = None;
        let model = self.build_model(window, cx);
        let already_visible = self.visible;
        self.model = model;

        if self.model.is_none() {
            self.hide(window, cx);
            return;
        }

        if already_visible {
            cx.notify();
            return;
        }

        let delay = settings(cx).delay;

        if delay.is_zero() {
            self.show(window, cx);
            return;
        }

        self._delay_task = Some(cx.spawn_in(window, async move |this, cx| {
            cx.background_executor().timer(delay).await;

            if let Err(error) = this.update_in(cx, |this, window, cx| {
                if this.generation == generation && this.model.is_some() {
                    this.show(window, cx);
                }
            }) {
                log::debug!("the window closed before the key-hint delay fired: {error}");
            }
        }));
        cx.notify();
    }

    /// Builds the model from the stored pending keystrokes and the live
    /// keymap, resolving labels through the installed seam and group labels
    /// through the strings seam.
    fn build_model(&self, window: &Window, cx: &App) -> Option<KeyHintModel> {
        let hint_settings = settings(cx);
        let bindings = window.possible_bindings_for_input(&self.pending);
        let label = |action: &dyn Action| {
            cx.try_global::<KeyHintLabels>()
                .and_then(|labels| (labels.0)(action, cx))
        };
        let mut model = build_hint(&self.pending, &bindings, &hint_settings, &label)?;
        fill_group_labels(&mut model, cx);
        Some(model)
    }

    fn show(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.visible || self.model.is_none() {
            return;
        }

        self.visible = true;
        let entity = cx.entity();
        window.set_pending_input_timeout_paused(&entity, true, cx);
        cx.notify();
    }

    fn hide(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.visible {
            return;
        }

        self.visible = false;
        let entity = cx.entity();
        window.set_pending_input_timeout_paused(&entity, false, cx);
        cx.notify();
    }
}

/// Which of the hints' two slots a [`KeyHintsView`] draws.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyHintSlot {
    /// The Island and Corner surface, laid over the document area.
    Document,
    /// The Bar band, above the status bar.
    Bar,
}

/// A view that draws one slot of a [`KeyHints`] entity.
///
/// It observes the hints and notifies itself, so a hint change re-renders
/// this view alone instead of the view that hosts the slot.
pub struct KeyHintsView {
    hints: Entity<KeyHints>,
    slot: KeyHintSlot,
    _subscription: Subscription,
}

impl KeyHintsView {
    /// Draws `slot` of `hints`, re-rendering whenever `hints` notifies.
    pub fn new(hints: Entity<KeyHints>, slot: KeyHintSlot, cx: &mut Context<Self>) -> Self {
        let subscription = cx.observe(&hints, |_, _, cx| cx.notify());
        Self {
            hints,
            slot,
            _subscription: subscription,
        }
    }

    /// The hints this view draws a slot of.
    pub fn hints(&self) -> &Entity<KeyHints> {
        &self.hints
    }
}

impl Render for KeyHintsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let hints = self.hints.read(cx);
        match self.slot {
            // The overlay stretches over its parent with `inset_0`, so it
            // needs a sized parent of its own: the host lays this view out
            // from a fixed box and gives it no parent to stretch to.
            KeyHintSlot::Document => div()
                .size_full()
                .children(hints.document_overlay(window, cx))
                .into_any_element(),
            KeyHintSlot::Bar => hints
                .bar(window, cx)
                .unwrap_or_else(|| div().into_any_element()),
        }
    }
}

/// One slot of the entry grid.
enum GridCell<'a> {
    Entry(&'a KeyHintEntry),
    More(usize),
}

/// Fills the grouped entries' labels from the strings seam: a group names
/// the number of bindings under its key, never an action.
/// How the Island and Corner surface lays out its entries.
struct SurfaceLayout {
    columns: usize,
    width: Option<Pixels>,
    capacity: usize,
    max_height: Option<Pixels>,
    narrow: bool,
}

fn fill_group_labels(model: &mut KeyHintModel, cx: &App) {
    for entry in &mut model.entries {
        if let Some(count) = entry.group_size {
            entry.label = strings::text_with(cx, KEY_GROUP, &[("count", &count.to_string())]);
        }
    }
}

/// One entry cell: its keycaps and label; a grouped entry adds a trailing
/// chevron after the group text.
fn entry_cell(entry: &KeyHintEntry, index: usize, fixed_column: bool, cx: &App) -> Stateful<Div> {
    let theme = cx.theme();

    let mut cell = div()
        .flex()
        .items_center()
        .gap(KeyHintMetrics::ENTRY_GAP)
        .h(KeyHintMetrics::ROW_HEIGHT)
        .px(KeyHintMetrics::ENTRY_PADDING_X)
        .text_size(KeyHintMetrics::ENTRY_FONT)
        .min_w_0();

    if fixed_column {
        cell = cell.w(KeyHintMetrics::COLUMN_WIDTH).flex_shrink_0();
    } else {
        cell = cell.w_full();
    }

    cell = cell.child(
        div()
            .flex_shrink_0()
            .min_w(KeyHintMetrics::KEYCAP_MIN_WIDTH)
            .justify_center()
            .child(Kbd::chord(entry.keycaps.clone())),
    );

    let cell = if entry.group_size.is_some() {
        cell.child(div().truncate().child(entry.label.clone()))
            .child(div().flex_1())
            .child(
                Icon::new(IconName::ChevronRight)
                    .size(KeyHintMetrics::CHEVRON)
                    .color(theme.muted_foreground),
            )
    } else {
        cell.child(div().truncate().child(entry.label.clone()))
    };

    cell.id(("key-hints-entry", index))
        .debug_selector(move || format!("key-hints-entry-{index}"))
}

/// The "+N more" cell that replaces the last slot past the capacity.
fn more_cell(count: usize, index: usize, fixed_column: bool, cx: &App) -> Stateful<Div> {
    let theme = cx.theme();

    let mut cell = div()
        .flex()
        .items_center()
        .gap(KeyHintMetrics::ENTRY_GAP)
        .h(KeyHintMetrics::ROW_HEIGHT)
        .px(KeyHintMetrics::ENTRY_PADDING_X)
        .text_size(KeyHintMetrics::ENTRY_FONT)
        .text_color(theme.muted_foreground);

    if fixed_column {
        cell = cell.w(KeyHintMetrics::COLUMN_WIDTH).flex_shrink_0();
    } else {
        cell = cell.w_full();
    }

    cell.child(
        div()
            .flex_shrink_0()
            .w(KeyHintMetrics::MORE_ELLIPSIS_WIDTH)
            .justify_center()
            .font_family(fonts::editor_family(cx))
            .text_size(KbdMetrics::FONT)
            .child("…"),
    )
    .child(strings::text_with(
        cx,
        KEY_MORE,
        &[("count", &count.to_string())],
    ))
    .id(("key-hints-entry", index))
    .debug_selector(move || format!("key-hints-entry-{index}"))
}

/// A pending keycap: the keycap chrome with the tint wash, the tint text and
/// the tint bottom edge, the way the title row marks the sequence's keys.
fn pending_keycap(keycap: SharedString, cx: &App) -> Div {
    let theme = cx.theme();
    let tint = ChromeColors::tint(theme);

    div()
        .relative()
        .flex()
        .items_center()
        .flex_shrink_0()
        .font_family(fonts::editor_family(cx))
        .text_size(KbdMetrics::FONT)
        .line_height(KbdMetrics::LINE_HEIGHT)
        .font_weight(FontWeight::MEDIUM)
        .px(KbdMetrics::PADDING_X)
        .py(KbdMetrics::PADDING_Y)
        .text_color(tint)
        .child(
            Chamfer::new(ChamferCut::KEYCAP)
                .fill(tint.opacity(KeyHintMetrics::PENDING_FILL_ALPHA))
                .bottom_edge(tint, Borders::THIN),
        )
        .child(keycap)
}

/// The Island's column count: as many 200 px columns as the pane holds with
/// its margins and padding, capped at [`KeyHintMetrics::ISLAND_MAX_COLUMNS`].
fn island_columns(pane_width: Pixels, rem_size: Pixels) -> usize {
    let column = KeyHintMetrics::COLUMN_WIDTH.to_pixels(rem_size);
    let available = (pane_width - KeyHintMetrics::ISLAND_MARGIN_X * 2.0).max(px(0.0));
    let inner = (available - KeyHintMetrics::SURFACE_PADDING_X * 2.0 - column).max(px(0.0));
    let per_column = column + KeyHintMetrics::COLUMN_GAP;
    let columns = (inner / per_column).floor() as usize + 1;
    columns.clamp(1, KeyHintMetrics::ISLAND_MAX_COLUMNS)
}

/// The Bar's column count: as many 200 px columns as the band holds between
/// its fixed title and cancel slots.
fn bar_columns(viewport_width: Pixels, rem_size: Pixels) -> usize {
    let fixed = KeyHintMetrics::BAR_PADDING_X * 2.0
        + KeyHintMetrics::BAR_TITLE_WIDTH.to_pixels(rem_size)
        + KeyHintMetrics::BAR_CANCEL_WIDTH.to_pixels(rem_size)
        + KeyHintMetrics::BAR_GAP * 2.0;
    let available = (viewport_width - fixed).max(px(0.0));
    let column = KeyHintMetrics::COLUMN_WIDTH.to_pixels(rem_size);
    let per_column = column + KeyHintMetrics::BAR_COLUMN_GAP;
    let fit = ((available - column).max(px(0.0)) / per_column).floor() as usize;
    fit + 1
}

/// The Corner's row capacity: how many 28 px rows fit into the allowed
/// fraction of the document height, after the surface's chrome.
fn corner_rows(viewport_height: Pixels, rem_size: Pixels) -> usize {
    let available = document_height_allowance(viewport_height);
    let row_height = KeyHintMetrics::ROW_HEIGHT.to_pixels(rem_size);
    let chrome = KeyHintMetrics::SURFACE_PADDING_Y * 2.0
        + KeyHintMetrics::TITLE_HEIGHT.to_pixels(rem_size)
        + KeyHintMetrics::SURFACE_GAP * 2.0
        + Borders::THIN;
    let rows = ((available - chrome).max(px(0.0)) / row_height).floor() as usize;
    rows.max(1)
}

/// The height the corner may grow to: the allowed fraction of the viewport,
/// minus the host chrome below the document area the hint cannot see.
fn document_height_allowance(viewport_height: Pixels) -> Pixels {
    (viewport_height - KeyHintMetrics::BOTTOM_CHROME_ALLOWANCE).max(px(0.0))
        * KeyHintMetrics::CORNER_MAX_HEIGHT_FRACTION
}

/// Splits the entries into the number shown and the count the "+N more"
/// cell reports, which replaces the last slot.
fn split_entries(total: usize, capacity: usize) -> (usize, Option<usize>) {
    if total <= capacity {
        (total, None)
    } else {
        let shown = capacity.saturating_sub(1);
        (shown, Some(total - shown))
    }
}
