//! `SegmentedControl` — a horizontal row of mutually-exclusive option segments.
//!
//! A chamfered track (ground fill, 1 px line, 2 px padding) holding 26 px
//! segments. The active segment is a raised thumb with a 4 px cut; each
//! segment shows an optional icon before its label.

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use gpui::prelude::*;
use gpui::{
    AccessibleAction, App, Bounds, ElementId, FontWeight, Pixels, Role, SharedString, Toggled,
    Window, canvas, div,
};
use gpui_component::ActiveTheme;
use gpui_component::tooltip::Tooltip;

use crate::icon::IconSource;
use crate::primitives::{Chamfer, Icon, Text, focus_underline};
use crate::selector::id_selector;
use crate::tokens::{ChamferCut, ChromeColors, Fields, FontSizes, TabMetrics};

/// A single option within a `SegmentedControl`.
#[derive(Debug, Clone)]
pub struct SegmentedItem {
    pub id: SharedString,
    pub label: SharedString,
    pub icon: Option<IconSource>,
    /// Element id of the segment; `None` uses [`segmented_item_id`].
    pub element_id: Option<SharedString>,
    /// Count or short trailing label drawn after the label.
    pub count: Option<SharedString>,
    /// Draws at the disabled look and cannot be selected.
    pub disabled: bool,
    /// Tooltip shown while the segment is disabled, and why it is.
    pub disabled_reason: Option<SharedString>,
}

impl SegmentedItem {
    pub fn new(id: impl Into<SharedString>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            icon: None,
            element_id: None,
            count: None,
            disabled: false,
            disabled_reason: None,
        }
    }

    /// Sets the element (and accessibility) id of the segment, replacing the
    /// default `segmented-<group>-<id>`. It must be unique in the window.
    pub fn element_id(mut self, id: impl Into<SharedString>) -> Self {
        self.element_id = Some(id.into());
        self
    }

    /// Draws `count` after the label, as a document or result tab draws its
    /// row count: small mono, muted. For counts and short trailing labels.
    pub fn count(mut self, count: impl Into<SharedString>) -> Self {
        self.count = Some(count.into());
        self
    }

    /// Draws `icon` before the label.
    pub fn icon(mut self, icon: impl Into<IconSource>) -> Self {
        self.icon = Some(icon.into());
        self
    }

    /// Draws the segment at the disabled look and stops it being selected: a
    /// click never lands on it, and its accessibility node is disabled with
    /// no click action. Stepping over it with the arrow keys is
    /// [`stepped_enabled_segment`]'s job.
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// Draws the segment disabled and shows `reason` in a tooltip on hover,
    /// for an option the owner keeps visible but cannot offer. Same as
    /// [`Self::disabled`] together with the text that explains it.
    pub fn disabled_reason(mut self, reason: impl Into<SharedString>) -> Self {
        self.disabled = true;
        self.disabled_reason = Some(reason.into());
        self
    }

    /// The tooltip the segment draws: its reason, while the segment is
    /// disabled, whether the segment's own flag or the control around it
    /// disables it.
    fn resolved_tooltip(&self, disabled: bool) -> Option<&SharedString> {
        self.disabled_reason.as_ref().filter(|_| disabled)
    }
}

/// Selects the next active id given the current items, the current active id,
/// and the id of the segment that was clicked.
///
/// This is a pure helper so it can be unit-tested without a GPUI context.
pub fn new_active_id(items: &[SegmentedItem], _current: &str, clicked: &str) -> SharedString {
    items
        .iter()
        .find(|item| item.id.as_ref() == clicked)
        .map(|item| item.id.clone())
        .unwrap_or_else(|| SharedString::from(clicked.to_string()))
}

/// The segment `step` places away from `active` in `ids` (negative steps go
/// left), stopping at either end. `None` when `active` is not one of `ids`
/// or the step does not move off it.
///
/// A segmented field that is a single stop in a form moves its choice with
/// Left and Right through this, the way a radio group does.
// Attribute on the function: the only indexing is the ids[target] inside
// the call-chain tail expression.
#[expect(
    clippy::indexing_slicing,
    reason = "current comes from ids.iter().position(), last == ids.len() - 1 (checked_sub), and target = current.saturating_add_signed(step).min(last) stays in 0..=last, which is below ids.len()"
)]
pub fn stepped_segment<'a>(ids: &[&'a str], active: &str, step: isize) -> Option<&'a str> {
    let current = ids.iter().position(|id| *id == active)?;
    let last = ids.len().checked_sub(1)?;
    let target = current.saturating_add_signed(step).min(last);

    (target != current).then(|| ids[target])
}

/// The enabled segment `step` places away from `active` in `items` (negative
/// steps go left), counting the enabled segments the way [`stepped_segment`]
/// counts ids with the disabled ones removed. `None` when `active` is not one
/// of `items`, when `step` is zero, or when the enabled segments run out in
/// that direction before the step is spent.
///
/// A disabled segment costs no step, and an active segment that is disabled
/// costs none either: from `A` with `B` disabled and `C` and `D` enabled, a
/// step of two lands on `D`. The step stops rather than clamping onto the last
/// segment, because there is no segment past the end to land on.
pub fn stepped_enabled_segment<'a>(
    items: &'a [SegmentedItem],
    active: &str,
    step: isize,
) -> Option<&'a str> {
    let current = items.iter().position(|item| item.id.as_ref() == active)?;

    if step == 0 {
        return None;
    }

    let mut remaining = step.unsigned_abs();
    let mut index = current;

    loop {
        let next = index.checked_add_signed(step.signum())?;
        let item = items.get(next)?;
        index = next;

        if item.disabled {
            continue;
        }

        remaining -= 1;

        if remaining == 0 {
            return Some(item.id.as_ref());
        }
    }
}

/// Where a [`SegmentedControl`] last painted its segments, in window
/// coordinates. Share one with [`SegmentedControl::segment_bounds`]; a host
/// scrolling the control into view reads it to reveal a segment exactly.
#[derive(Clone, Default)]
pub struct SegmentBounds(Rc<RefCell<HashMap<SharedString, Bounds<Pixels>>>>);

impl SegmentBounds {
    /// The bounds the segment `id` was last painted at, or `None` before the
    /// first paint.
    pub fn get(&self, id: &str) -> Option<Bounds<Pixels>> {
        self.0.borrow().get(id).copied()
    }

    /// Records `bounds` for `id`; `true` when they differ from the last paint.
    fn record(&self, id: SharedString, bounds: Bounds<Pixels>) -> bool {
        self.0.borrow_mut().insert(id, bounds) != Some(bounds)
    }
}

/// A horizontal row of mutually-exclusive segments.
///
/// - Track: `ChamferCut::CONTROL`, `theme.background` fill, 1 px `theme.border`
///   line, `Fields::SEGMENT_TRACK_PADDING` inside.
/// - Segment: `Fields::SEGMENT_HEIGHT` tall, icon, label and optional count
///   6 px apart, `FontSizes::XS` in the interface face. The count is drawn
///   like a result tab's row count (`TabMetrics::RESULT_META_SIZE` mono,
///   muted).
/// - Active segment: raised thumb (`theme.secondary`, `ChamferCut::KEYCAP`),
///   strong text.
/// - Inactive segment: muted text; hover lays the hover wash under it.
/// - Keyboard focus: the track never rings. While focus is visible, the
///   focused segment carries a 2 px tint underline inside it; selection is
///   shown only by the raised thumb.
/// - Disabled: a segment marked with [`SegmentedItem::disabled`], or every
///   segment of a control marked with [`Self::disabled`], draws at
///   `Fields::DISABLED_OPACITY` (fill and content together, like a disabled
///   button) with the not-allowed cursor, no hover wash, no click handler and
///   a disabled accessibility node. The reason set with
///   [`SegmentedItem::disabled_reason`] shows as its tooltip, whether the
///   segment's own flag or the control around it disables it.
/// - Semantics: a control named with [`Self::group`] is a radio group
///   `segmented-<group>` whose segments are radio buttons
///   `segmented-<group>-<id>` (element id and accessibility id, unless the
///   item sets its own with [`SegmentedItem::element_id`]), named by
///   their label and toggled when active, so automation and assistive
///   technology can target one option of one control. An unnamed control
///   stays out of the accessibility tree: its segment ids repeat across
///   controls, and duplicate accessible nodes are dropped.
/// - Tab list: a named control marked with [`Self::tabs`] is a tab list
///   whose segments are tabs, selected when active, for a segmented control
///   that switches views. The look and ids are the same.
#[derive(IntoElement)]
pub struct SegmentedControl {
    items: Vec<SegmentedItem>,
    active_id: SharedString,
    focused: bool,
    focused_id: Option<SharedString>,
    group: Option<SharedString>,
    track_id: Option<SharedString>,
    aria_label: Option<SharedString>,
    tabs: bool,
    disabled: bool,
    segment_bounds: Option<SegmentBounds>,
    on_select: Arc<dyn Fn(&SharedString, &mut Window, &mut App)>,
}

/// Element and accessibility id of the track of the control named `group`.
pub fn segmented_group_id(group: &str) -> SharedString {
    SharedString::from(format!("segmented-{group}"))
}

/// Element and accessibility id of the segment `item` of the control named
/// `group`, or a group-less id when the control has no name.
pub fn segmented_item_id(group: Option<&str>, item: &str) -> SharedString {
    match group {
        Some(group) => SharedString::from(format!("segmented-{group}-{item}")),
        None => SharedString::from(format!("seg-ctl-item-{item}")),
    }
}

impl SegmentedControl {
    pub fn new(
        items: Vec<SegmentedItem>,
        active_id: impl Into<SharedString>,
        on_select: impl Fn(&SharedString, &mut Window, &mut App) + 'static,
    ) -> Self {
        Self {
            items,
            active_id: active_id.into(),
            focused: false,
            focused_id: None,
            group: None,
            track_id: None,
            aria_label: None,
            tabs: false,
            disabled: false,
            segment_bounds: None,
            on_select: Arc::new(on_select),
        }
    }

    /// Records where each segment paints into `bounds`, keyed by the item
    /// id, and asks for one more frame when a segment moved. A host that
    /// scrolls the control reads it to reveal a segment exactly.
    pub fn segment_bounds(mut self, bounds: &SegmentBounds) -> Self {
        self.segment_bounds = Some(bounds.clone());
        self
    }

    /// Gives a named control the tab list role and its segments the tab role
    /// (selected rather than toggled), for a control used as a tab list.
    /// Off by default: the control is a radio group.
    pub fn tabs(mut self, tabs: bool) -> Self {
        self.tabs = tabs;
        self
    }

    /// Marks the control as holding the keyboard cursor. The focused segment
    /// is the one set with [`Self::focused_item`], or the active one.
    pub fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// The segment the keyboard cursor is on, for owners that move it with
    /// the arrow keys independently of the selection.
    pub fn focused_item(mut self, id: impl Into<SharedString>) -> Self {
        self.focused_id = Some(id.into());
        self
    }

    /// Names the control, which gives it and each of its segments a stable
    /// id (see [`segmented_group_id`] and [`segmented_item_id`]). Use a short
    /// kebab-case name that is unique in the window, such as `theme`.
    pub fn group(mut self, group: impl Into<SharedString>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Element and accessibility id of the track instead of
    /// `segmented-<group>`; the segment ids keep the group. Unique in the
    /// window.
    pub fn track_id(mut self, id: impl Into<SharedString>) -> Self {
        self.track_id = Some(id.into());
        self
    }

    /// Accessible name of the track (the radio group or tab list). Only a
    /// control named with [`Self::group`] has an accessibility node to carry
    /// it.
    pub fn aria_label(mut self, label: impl Into<SharedString>) -> Self {
        self.aria_label = Some(label.into());
        self
    }

    /// Draws every segment at the disabled look and ignores every click, for
    /// a control the owner cannot accept a choice for right now. A segment
    /// marked with [`SegmentedItem::disabled`] keeps its own state, and its
    /// reason still shows as its tooltip.
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
}

impl RenderOnce for SegmentedControl {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        if self.items.is_empty() {
            return div().into_any_element();
        }

        let theme = cx.theme().clone();
        let tint = ChromeColors::tint(&theme);
        let active_id = self.active_id.clone();
        let focused_id = self
            .focused
            .then(|| self.focused_id.clone().unwrap_or_else(|| active_id.clone()));
        let on_select = self.on_select;
        let group = self.group;
        let is_named = group.is_some();
        let is_tab_list = self.tabs;
        let control_disabled = self.disabled;
        let segment_bounds = self.segment_bounds;

        let segments = self.items.into_iter().map(|item| {
            let is_active = item.id == active_id;
            let is_focused = focused_id.as_ref() == Some(&item.id);
            let disabled = control_disabled || item.disabled;
            let segment_id = item
                .element_id
                .clone()
                .unwrap_or_else(|| segmented_item_id(group.as_deref(), item.id.as_ref()));

            let thumb = if is_active {
                Chamfer::new(ChamferCut::KEYCAP).fill(theme.secondary)
            } else if disabled {
                Chamfer::new(ChamferCut::KEYCAP)
            } else {
                Chamfer::new(ChamferCut::KEYCAP)
                    .fill_hover(theme.accent)
                    .interactive(SharedString::from(format!("{segment_id}-thumb")))
            };

            let text_color = if is_active {
                theme.accent_foreground
            } else {
                theme.muted_foreground
            };

            let clicked_id = item.id.clone();
            let on_select = on_select.clone();
            let accessible_id = item.id.clone();
            let on_accessible_select = on_select.clone();
            let accessible_label = item.label.clone();
            let count_owner = segment_id.clone();
            let tooltip = item.resolved_tooltip(disabled).cloned();

            let segment_element_id = ElementId::from(segment_id.clone());
            let measured = segment_bounds
                .clone()
                .map(|segments| (segments, item.id.clone()));

            div()
                .debug_selector(id_selector(&segment_element_id))
                .id(segment_element_id)
                .when(is_named, |segment| {
                    let segment = if is_tab_list {
                        segment.role(Role::Tab).aria_selected(is_active)
                    } else {
                        segment.role(Role::RadioButton).aria_toggled(if is_active {
                            Toggled::True
                        } else {
                            Toggled::False
                        })
                    };

                    let segment = segment
                        .accessibility_id(segment_id)
                        .aria_label(accessible_label);

                    if disabled {
                        segment
                    } else {
                        segment.on_a11y_action(AccessibleAction::Click, move |_, window, cx| {
                            on_accessible_select(&accessible_id, window, cx);
                        })
                    }
                })
                .relative()
                .flex()
                .items_center()
                .justify_center()
                .gap(Fields::SEGMENT_GAP)
                .h(Fields::SEGMENT_HEIGHT)
                .px(Fields::SEGMENT_PADDING_X)
                .when(disabled, |segment| {
                    segment
                        .aria_disabled(true)
                        .cursor_not_allowed()
                        .opacity(Fields::DISABLED_OPACITY)
                })
                .when(!disabled, |segment| segment.cursor_pointer())
                .text_color(text_color)
                .child(thumb)
                .when_some(measured, |this, (segments, item_id)| {
                    this.child(
                        canvas(
                            move |bounds, window, cx| {
                                // The change shows in the next frame; an
                                // unchanged bounds must not ask for one, or
                                // the window redraws forever.
                                if segments.record(item_id.clone(), bounds) {
                                    // Only the view that holds the control reads
                                    // the bounds; `window.refresh()` would drop
                                    // every cached view.
                                    let view = window.current_view();
                                    window.defer(cx, move |_, cx| cx.notify(view));
                                }
                            },
                            |_, _, _, _| {},
                        )
                        .absolute()
                        .size_full(),
                    )
                })
                .when_some(item.icon, |this, icon| {
                    this.child(Icon::new(icon).size(Fields::SEGMENT_ICON).color(text_color))
                })
                .child(item.label)
                .when_some(item.count, |this, count| {
                    this.child(
                        div()
                            .debug_selector(move || format!("{count_owner}-count"))
                            .child(
                                Text::code(count)
                                    .font_size(TabMetrics::RESULT_META_SIZE)
                                    .font_weight(FontWeight::NORMAL)
                                    .muted_foreground(),
                            ),
                    )
                })
                .when(is_focused, |this| this.child(focus_underline(tint)))
                .when_some(tooltip, |segment, tip| {
                    segment.tooltip(move |window, cx| Tooltip::new(tip.clone()).build(window, cx))
                })
                .when(!disabled, |segment| {
                    segment.on_click(move |_, window, cx| {
                        on_select(&clicked_id, window, cx);
                    })
                })
                .into_any_element()
        });

        let track_label = self.aria_label;
        let track_id = self.track_id.unwrap_or_else(|| {
            group
                .as_deref()
                .map(segmented_group_id)
                .unwrap_or_else(|| SharedString::from("seg-ctl-track"))
        });

        let track_element_id = ElementId::from(track_id.clone());

        div()
            .debug_selector(id_selector(&track_element_id))
            .id(track_element_id)
            .when(is_named, |track| {
                track
                    .role(if is_tab_list {
                        Role::TabList
                    } else {
                        Role::RadioGroup
                    })
                    .accessibility_id(track_id)
                    .when_some(track_label, |track, label| track.aria_label(label))
            })
            .relative()
            .flex()
            .flex_none()
            .items_center()
            .p(Fields::SEGMENT_TRACK_PADDING)
            .font_family(crate::fonts::ui_family(cx))
            .text_size(FontSizes::XS)
            .child(
                Chamfer::new(ChamferCut::CONTROL)
                    .fill(theme.background)
                    .border(theme.border),
            )
            .children(segments)
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::primitives::{FOCUS_MARKER_SELECTOR, FOCUS_RING_SELECTOR};
    use crate::tokens::BASE_REM;
    use gpui::{
        Context, Entity, FocusHandle, Modifiers, Render, TestAppContext, VisualTestContext, point,
        px,
    };

    struct SegmentsHost {
        focus_handle: FocusHandle,
        active: SharedString,
        focused_item: Option<SharedString>,
        disabled_item: Option<SharedString>,
        control_disabled: bool,
    }

    impl Render for SegmentsHost {
        fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
            let entity = cx.entity();
            let disabled_item = self.disabled_item.clone();
            let items = items()
                .into_iter()
                .map(|item| {
                    let disabled = disabled_item.as_deref() == Some(item.id.as_ref());
                    item.disabled(disabled)
                })
                .collect();
            let control = SegmentedControl::new(items, self.active.clone(), move |id, _, cx| {
                let id = id.clone();
                entity.update(cx, |host, cx| {
                    host.active = id;
                    cx.notify();
                });
            })
            .focused(true)
            .disabled(self.control_disabled);

            let control = match self.focused_item.clone() {
                Some(id) => control.focused_item(id),
                None => control,
            };

            div().track_focus(&self.focus_handle).size_full().child(
                div()
                    .flex()
                    .debug_selector(|| "segments".to_string())
                    .child(control),
            )
        }
    }

    fn open_segments<'a>(
        focused_item: Option<&str>,
        cx: &'a mut TestAppContext,
    ) -> (Entity<SegmentsHost>, &'a mut VisualTestContext) {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let focused_item = focused_item.map(|id| SharedString::from(id.to_string()));
        let (host, window) = cx.add_window_view(move |_, cx| SegmentsHost {
            focus_handle: cx.focus_handle(),
            active: SharedString::from("prefer"),
            focused_item,
            disabled_item: None,
            control_disabled: false,
        });
        window.update(|window, cx| host.read(cx).focus_handle.clone().focus(window, cx));
        window.run_until_parked();

        (host, window)
    }

    fn open_segments_disabling<'a>(
        disabled_item: Option<&str>,
        control_disabled: bool,
        cx: &'a mut TestAppContext,
    ) -> (Entity<SegmentsHost>, &'a mut VisualTestContext) {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let disabled_item = disabled_item.map(|id| SharedString::from(id.to_string()));
        let (host, window) = cx.add_window_view(move |_, cx| SegmentsHost {
            focus_handle: cx.focus_handle(),
            active: SharedString::from("prefer"),
            focused_item: None,
            disabled_item,
            control_disabled,
        });
        window.update(|window, cx| host.read(cx).focus_handle.clone().focus(window, cx));
        window.run_until_parked();

        (host, window)
    }

    /// Clicks the middle of the segment `id` and returns the active id after
    /// the click.
    fn click_segment(
        host: &Entity<SegmentsHost>,
        window: &mut VisualTestContext,
        id: &'static str,
    ) -> SharedString {
        let center = window
            .debug_bounds(id)
            .unwrap_or_else(|| panic!("{id} is laid out"))
            .center();
        window.simulate_click(center, Modifiers::default());
        window.run_until_parked();

        window.update(|_, cx| host.read(cx).active.clone())
    }

    #[gpui::test]
    fn a_disabled_segment_ignores_clicks(cx: &mut TestAppContext) {
        let (host, window) = open_segments_disabling(Some("allow"), false, cx);

        let active = click_segment(&host, window, "seg-ctl-item-allow");
        assert_eq!(
            active.as_ref(),
            "prefer",
            "a disabled segment cannot be selected"
        );

        let active = click_segment(&host, window, "seg-ctl-item-require");
        assert_eq!(
            active.as_ref(),
            "require",
            "an enabled segment still takes the click"
        );
    }

    #[gpui::test]
    fn a_disabled_control_ignores_every_click(cx: &mut TestAppContext) {
        let (host, window) = open_segments_disabling(None, true, cx);

        for id in [
            "seg-ctl-item-disable",
            "seg-ctl-item-allow",
            "seg-ctl-item-require",
        ] {
            let active = click_segment(&host, window, id);
            assert_eq!(
                active.as_ref(),
                "prefer",
                "{id} is dimmed and takes no click"
            );
        }
    }

    #[gpui::test]
    fn a_control_that_disables_nothing_keeps_every_segment_clickable(cx: &mut TestAppContext) {
        let (host, window) = open_segments_disabling(None, false, cx);

        let active = click_segment(&host, window, "seg-ctl-item-allow");
        assert_eq!(active.as_ref(), "allow");
    }

    #[gpui::test]
    fn focused_segment_is_underlined_after_keys_only(cx: &mut TestAppContext) {
        let (host, window) = open_segments(None, cx);

        window.simulate_keystrokes("right");
        assert!(window.debug_bounds(FOCUS_MARKER_SELECTOR).is_some());
        assert!(
            window.debug_bounds(FOCUS_RING_SELECTOR).is_none(),
            "the track never draws a ring"
        );

        let track = window
            .debug_bounds("segments")
            .expect("the control is laid out");
        let first_segment = point(track.left() + px(10.0), track.center().y);
        window.simulate_click(first_segment, Modifiers::default());
        window.run_until_parked();

        assert_eq!(
            window.update(|_, cx| host.read(cx).active.clone()).as_ref(),
            "disable"
        );
        assert!(
            window.debug_bounds(FOCUS_MARKER_SELECTOR).is_none(),
            "a click leaves no focus marker"
        );
        assert!(window.debug_bounds(FOCUS_RING_SELECTOR).is_none());

        window.simulate_keystrokes("tab");
        assert!(window.debug_bounds(FOCUS_MARKER_SELECTOR).is_some());
        assert!(window.debug_bounds(FOCUS_RING_SELECTOR).is_none());
    }

    #[gpui::test]
    fn control_is_as_tall_as_a_field(cx: &mut TestAppContext) {
        assert_eq!(
            Fields::SEGMENT_HEIGHT + Fields::SEGMENT_TRACK_PADDING * 2.0,
            Fields::HEIGHT
        );

        let (_host, window) = open_segments(None, cx);
        let track = window
            .debug_bounds("segments")
            .expect("the control is laid out");

        assert_eq!(
            track.size.height,
            Fields::HEIGHT.to_pixels(gpui::px(BASE_REM))
        );
    }

    #[gpui::test]
    fn marker_follows_the_roving_item_not_the_selection(cx: &mut TestAppContext) {
        let (_host, window) = open_segments(None, cx);
        window.simulate_keystrokes("right");
        let on_active = window
            .debug_bounds(FOCUS_MARKER_SELECTOR)
            .expect("the active segment is marked");

        let (_host, window) = open_segments(Some("require"), cx);
        window.simulate_keystrokes("right");
        let on_roving = window
            .debug_bounds(FOCUS_MARKER_SELECTOR)
            .expect("the roving segment is marked");

        assert!(
            on_roving.left() > on_active.left(),
            "the marker sits on `require`, right of the active `prefer`"
        );
    }

    #[derive(Default)]
    struct FrameCapture(std::sync::Mutex<Option<gpui::AccessibilityFrame>>);

    impl gpui::FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &gpui::AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    struct NamedSegments;

    impl Render for NamedSegments {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                SegmentedControl::new(
                    vec![
                        SegmentedItem::new("dark", "Dark"),
                        SegmentedItem::new("light", "Light"),
                    ],
                    "dark",
                    |_, _, _| {},
                )
                .group("theme"),
            )
        }
    }

    #[gpui::test]
    fn named_segments_are_radio_buttons_with_stable_ids(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let capture = std::sync::Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (_view, window) = cx.add_window_view(move |window, _cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            NamedSegments
        });
        window.run_until_parked();

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");

        let node_named = |id: &str| {
            let (_, node) = frame
                .nodes()
                .find(|(_, node)| node.id() == id)
                .unwrap_or_else(|| panic!("{id} is in the frame"));
            frame
                .accessibility_node(node)
                .unwrap_or_else(|| panic!("{id} is an accessible node"))
                .clone()
        };

        assert_eq!(node_named("segmented-theme").role(), Role::RadioGroup);

        let dark = node_named("segmented-theme-dark");
        assert_eq!(dark.role(), Role::RadioButton);
        assert_eq!(dark.label(), Some("Dark"));
        assert_eq!(dark.toggled(), Some(Toggled::True));
        assert!(dark.supports_action(AccessibleAction::Click));

        let light = node_named("segmented-theme-light");
        assert_eq!(light.toggled(), Some(Toggled::False));
    }

    struct TabSegments;

    impl Render for TabSegments {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                SegmentedControl::new(
                    vec![
                        SegmentedItem::new("body", "Body"),
                        SegmentedItem::new("headers", "Headers"),
                    ],
                    "body",
                    |_, _, _| {},
                )
                .group("response")
                .tabs(true),
            )
        }
    }

    fn capture_frame<V: Render>(
        build: impl FnOnce() -> V + 'static,
        cx: &mut TestAppContext,
    ) -> gpui::AccessibilityFrame {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let capture = std::sync::Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (_view, window) = cx.add_window_view(move |window, _cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            build()
        });
        window.run_until_parked();

        capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame")
    }

    fn accessible_node(frame: &gpui::AccessibilityFrame, id: &str) -> gpui::accesskit::Node {
        let (_, node) = frame
            .nodes()
            .find(|(_, node)| node.id() == id)
            .unwrap_or_else(|| panic!("{id} is in the frame"));
        frame
            .accessibility_node(node)
            .unwrap_or_else(|| panic!("{id} is an accessible node"))
            .clone()
    }

    #[gpui::test]
    fn a_tab_control_is_a_tab_list_of_selected_tabs(cx: &mut TestAppContext) {
        let frame = capture_frame(|| TabSegments, cx);

        assert_eq!(
            accessible_node(&frame, "segmented-response").role(),
            Role::TabList
        );

        let body = accessible_node(&frame, "segmented-response-body");
        assert_eq!(body.role(), Role::Tab);
        assert_eq!(body.label(), Some("Body"));
        assert_eq!(body.is_selected(), Some(true));
        assert_eq!(body.toggled(), None, "a tab is selected, not toggled");
        assert!(body.supports_action(AccessibleAction::Click));

        let headers = accessible_node(&frame, "segmented-response-headers");
        assert_eq!(headers.role(), Role::Tab);
        assert_eq!(headers.is_selected(), Some(false));
    }

    #[gpui::test]
    fn a_named_control_stays_a_radio_group_by_default(cx: &mut TestAppContext) {
        let frame = capture_frame(|| NamedSegments, cx);

        assert_eq!(
            accessible_node(&frame, "segmented-theme").role(),
            Role::RadioGroup
        );
        assert_eq!(
            accessible_node(&frame, "segmented-theme-dark").is_selected(),
            None
        );
    }

    struct CountedSegments;

    impl Render for CountedSegments {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                SegmentedControl::new(
                    vec![
                        SegmentedItem::new("form", "Form data")
                            .element_id("request-body-form")
                            .count("4"),
                        SegmentedItem::new("headers", "Headers").count("2"),
                        SegmentedItem::new("raw", "Raw"),
                    ],
                    "form",
                    |_, _, _| {},
                )
                .group("body"),
            )
        }
    }

    fn open_counted(cx: &mut TestAppContext) -> &mut VisualTestContext {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let (_view, window) = cx.add_window_view(|_, _| CountedSegments);
        window.run_until_parked();
        window
    }

    #[gpui::test]
    fn a_segment_takes_the_element_id_its_caller_sets(cx: &mut TestAppContext) {
        let window = open_counted(cx);

        assert!(window.debug_bounds("request-body-form").is_some());
        assert!(
            window.debug_bounds("segmented-body-form").is_none(),
            "the caller's id replaces the default"
        );
        assert!(
            window.debug_bounds("segmented-body-headers").is_some(),
            "segments without one keep the default id"
        );
    }

    #[gpui::test]
    fn a_count_follows_the_label_inside_its_segment(cx: &mut TestAppContext) {
        let window = open_counted(cx);

        let segment = window
            .debug_bounds("segmented-body-headers")
            .expect("the segment is laid out");
        let count = window
            .debug_bounds("segmented-body-headers-count")
            .expect("the count is drawn");

        assert!(segment.contains(&count.center()));
        assert!(
            count.center().x > segment.center().x,
            "the count trails the label"
        );
        assert!(window.debug_bounds("request-body-form-count").is_some());
        assert!(
            window.debug_bounds("segmented-body-raw-count").is_none(),
            "a segment without a count draws none"
        );
    }

    #[test]
    fn item_ids_are_scoped_by_group() {
        assert_eq!(
            segmented_item_id(Some("density"), "compact").as_ref(),
            "segmented-density-compact"
        );
        assert_eq!(segmented_group_id("density").as_ref(), "segmented-density");
        assert_eq!(
            segmented_item_id(None, "compact").as_ref(),
            "seg-ctl-item-compact"
        );
    }

    fn items() -> Vec<SegmentedItem> {
        vec![
            SegmentedItem::new("disable", "disable"),
            SegmentedItem::new("allow", "allow"),
            SegmentedItem::new("prefer", "prefer"),
            SegmentedItem::new("require", "require"),
        ]
    }

    #[test]
    fn clicking_another_item_returns_its_id() {
        let result = new_active_id(&items(), "prefer", "require");
        assert_eq!(result.as_ref(), "require");
    }

    #[test]
    fn clicking_current_active_returns_same_id() {
        let result = new_active_id(&items(), "prefer", "prefer");
        assert_eq!(result.as_ref(), "prefer");
    }

    #[test]
    fn clicking_first_item_returns_first_id() {
        let result = new_active_id(&items(), "require", "disable");
        assert_eq!(result.as_ref(), "disable");
    }

    #[test]
    fn empty_items_list_returns_clicked_id_without_panic() {
        let empty: Vec<SegmentedItem> = vec![];
        let result = new_active_id(&empty, "", "require");
        assert_eq!(result.as_ref(), "require");
    }

    #[test]
    fn active_id_not_in_items_returns_id_unchanged() {
        let result = new_active_id(&items(), "unknown", "allow");
        assert_eq!(result.as_ref(), "allow");
    }

    struct DisabledSegments;

    impl Render for DisabledSegments {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                SegmentedControl::new(
                    vec![
                        SegmentedItem::new("pdf", "PDF"),
                        SegmentedItem::new("csv", "CSV"),
                        SegmentedItem::new("api", "API docs")
                            .disabled_reason("Only a whole collection can be exported"),
                    ],
                    "pdf",
                    |_, _, _| {},
                )
                .group("format"),
            )
        }
    }

    #[gpui::test]
    fn a_disabled_segment_is_disabled_in_the_accessibility_tree(cx: &mut TestAppContext) {
        let frame = capture_frame(|| DisabledSegments, cx);

        let api = accessible_node(&frame, "segmented-format-api");
        assert_eq!(api.role(), Role::RadioButton);
        assert_eq!(api.label(), Some("API docs"));
        assert!(api.is_disabled(), "a disabled segment says so");
        assert!(
            !api.supports_action(AccessibleAction::Click),
            "and carries no click action"
        );

        let pdf = accessible_node(&frame, "segmented-format-pdf");
        assert!(!pdf.is_disabled());
        assert!(pdf.supports_action(AccessibleAction::Click));
    }

    #[test]
    fn a_segment_carries_its_reason_only_while_disabled() {
        let reason = SharedString::from("Only a whole collection can be exported");
        let disabled = SegmentedItem::new("api", "API docs").disabled_reason(reason.clone());
        assert!(disabled.disabled, "a reason marks the segment disabled");
        assert_eq!(
            disabled.resolved_tooltip(true).map(SharedString::as_ref),
            Some(reason.as_ref())
        );

        let muted = SegmentedItem::new("api", "API docs").disabled(true);
        assert_eq!(muted.resolved_tooltip(true), None, "no reason, no tooltip");

        let plain = SegmentedItem::new("pdf", "PDF");
        assert_eq!(plain.resolved_tooltip(false), None);

        let enabled = SegmentedItem::new("api", "API docs")
            .disabled_reason(reason.clone())
            .disabled(false);
        assert_eq!(
            enabled.resolved_tooltip(false),
            None,
            "an enabled one shows none"
        );
        assert_eq!(
            enabled.resolved_tooltip(true).map(SharedString::as_ref),
            Some(reason.as_ref()),
            "a locked control dims the segment and still says why"
        );
    }

    const REPORT_REASON: &str = "Only a whole collection can be exported";

    struct ReasonedSegments;

    impl Render for ReasonedSegments {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child(
                SegmentedControl::new(
                    vec![
                        SegmentedItem::new("pdf", "PDF"),
                        // The reason is carried, and the segment's own flag is
                        // clear: the locked control is what disables it.
                        SegmentedItem::new("api", "API docs")
                            .disabled_reason(REPORT_REASON)
                            .disabled(false),
                    ],
                    "pdf",
                    |_, _, _| {},
                )
                .group("report")
                .disabled(true),
            )
        }
    }

    #[gpui::test]
    fn a_locked_control_still_shows_a_segment_reason_on_hover(cx: &mut TestAppContext) {
        use std::time::Duration;

        use crate::accessibility::{FrameCapture, accessibility_node};

        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let capture = std::sync::Arc::new(FrameCapture::default());
        let observed = capture.clone();
        let (_view, window) = cx.add_window_view(move |window, _cx| {
            window.observe_frames(&observed);
            window.refresh();
            ReasonedSegments
        });
        window.run_until_parked();

        let segment = window
            .debug_bounds("segmented-report-api")
            .expect("the segment is laid out");
        window.simulate_mouse_move(segment.center(), None, Modifiers::default());
        window.executor().advance_clock(Duration::from_millis(600));
        window.run_until_parked();

        let frame = capture.frame(window);

        let (_node, tooltip) = frame
            .nodes()
            .find(|(_, node)| node.id() == "tooltip-popup")
            .expect("hovering a disabled segment draws a tooltip");
        assert_eq!(
            accessibility_node(&frame, "tooltip-popup").map(gpui::accesskit::Node::role),
            Some(Role::Tooltip)
        );
        assert_eq!(
            tooltip.content_text(),
            REPORT_REASON,
            "the tooltip says why the segment is disabled"
        );
    }

    #[test]
    fn the_arrow_step_counts_enabled_segments() {
        let stepping = |items: &[SegmentedItem], active: &str, step: isize| {
            stepped_enabled_segment(items, active, step).map(str::to_owned)
        };
        let items = [
            SegmentedItem::new("json", "JSON"),
            SegmentedItem::new("csv", "CSV").disabled(true),
            SegmentedItem::new("api", "API docs"),
        ];

        assert_eq!(stepping(&items, "json", 1), Some("api".to_owned()));
        assert_eq!(stepping(&items, "api", -1), Some("json".to_owned()));
        assert_eq!(stepping(&items, "api", 1), None, "it stops at the end");
        assert_eq!(
            stepping(&items, "csv", 1),
            Some("api".to_owned()),
            "the disabled active segment costs no step"
        );
        assert_eq!(stepping(&items, "json", 0), None);
        assert_eq!(stepping(&items, "missing", 1), None);

        let all_disabled = [
            SegmentedItem::new("json", "JSON").disabled(true),
            SegmentedItem::new("csv", "CSV").disabled(true),
        ];
        assert_eq!(
            stepping(&all_disabled, "json", 1),
            None,
            "nothing enabled to step to"
        );
    }

    #[test]
    fn a_step_of_two_lands_two_enabled_segments_away() {
        let stepping = |items: &[SegmentedItem], active: &str, step: isize| {
            stepped_enabled_segment(items, active, step).map(str::to_owned)
        };
        let items = [
            SegmentedItem::new("a", "A"),
            SegmentedItem::new("b", "B").disabled(true),
            SegmentedItem::new("c", "C"),
            SegmentedItem::new("d", "D"),
        ];

        assert_eq!(
            stepping(&items, "a", 2),
            Some("d".to_owned()),
            "B costs no step"
        );
        assert_eq!(stepping(&items, "d", -2), Some("a".to_owned()));
        assert_eq!(
            stepping(&items, "a", 3),
            None,
            "there are only three enabled segments"
        );
        assert_eq!(stepping(&items, "c", 2), None);

        assert_eq!(
            stepping(&items, "b", 1),
            Some("c".to_owned()),
            "a disabled active segment starts at C"
        );
        assert_eq!(stepping(&items, "b", 2), Some("d".to_owned()));
        assert_eq!(stepping(&items, "b", -1), Some("a".to_owned()));
        assert_eq!(stepping(&items, "b", -2), None);
    }

    #[test]
    fn stepping_moves_within_the_ends() {
        let ids = ["blocking", "detached"];

        assert_eq!(
            super::stepped_segment(&ids, "blocking", 1),
            Some("detached")
        );
        assert_eq!(
            super::stepped_segment(&ids, "detached", -1),
            Some("blocking")
        );
        assert_eq!(super::stepped_segment(&ids, "detached", 1), None);
        assert_eq!(super::stepped_segment(&ids, "blocking", -1), None);
        assert_eq!(super::stepped_segment(&ids, "missing", 1), None);
    }

    fn tracks(_cx: &mut App) -> gpui::AnyElement {
        div()
            .child(
                SegmentedControl::new(items(), "prefer", |_, _, _| {})
                    .group("ssl")
                    .track_id("request-tabs")
                    .aria_label("Request sections"),
            )
            .child(SegmentedControl::new(items(), "prefer", |_, _, _| {}).group("mode"))
            .into_any_element()
    }

    #[gpui::test]
    fn the_track_takes_the_id_and_name_its_caller_sets(cx: &mut TestAppContext) {
        use crate::accessibility::{accessibility_node, accessible_name, render_frame};

        let frame = render_frame(cx, tracks);

        let track = accessibility_node(&frame, "request-tabs").expect("track node");
        assert_eq!(track.role(), Role::RadioGroup);
        assert_eq!(
            accessible_name(&frame, "request-tabs").as_deref(),
            Some("Request sections")
        );
        assert!(accessibility_node(&frame, "segmented-ssl").is_none());
        assert!(
            accessibility_node(&frame, "segmented-ssl-allow").is_some(),
            "segment ids keep the group"
        );
        assert!(
            accessibility_node(&frame, "segmented-mode").is_some(),
            "the default track id is unchanged"
        );
    }
}
