use bolt::motion::Slide;
use dbflux_components::composites::Island;
use dbflux_components::tokens::{IslandMetrics, ShellMetrics};
use dbflux_ui_sidebar::Sidebar;
use gpui::prelude::FluentBuilder;
use gpui::*;
use gpui_component::ActiveTheme;
use std::time::{Duration, Instant};

pub enum SidebarDockEvent {
    Collapsed,
    Expanded,
}

/// A collapsed sidebar leaves no island behind: the activity rail stays on
/// screen and reopens it.
#[cfg(test)]
const COLLAPSED_WIDTH: Pixels = px(0.0);
const DEFAULT_EXPANDED_WIDTH: Pixels = ShellMetrics::SIDEBAR_WIDTH;
const MIN_WIDTH: Pixels = px(200.0);
const MAX_WIDTH: Pixels = px(800.0);
/// How far the grip reaches into the island, left of its right edge. The
/// rest of the grip is the desk gutter between the island and the document.
const GRIP_INSET: Pixels = px(13.0);
/// Width of the line drawn at the middle of the gutter while the grip is
/// hovered or dragged.
const GRIP_LINE_WIDTH: Pixels = px(2.0);

/// The default width at the current interface size: the sidebar's rows and
/// header grow with the interface font, so its default width grows with them.
fn scaled_default_width(cx: &App) -> Pixels {
    (DEFAULT_EXPANDED_WIDTH * dbflux_components::fonts::ui_scale(cx)).clamp(MIN_WIDTH, MAX_WIDTH)
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum SidebarState {
    #[default]
    Expanded,
    Collapsed,
}

pub struct SidebarDock {
    sidebar: Entity<Sidebar>,
    _sidebar_subscription: Subscription,
    state: SidebarState,
    transient_reveal: bool,
    /// Drives how much of `width` is on screen. Its target always equals
    /// `!is_collapsed()`; `width` and `last_expanded_width` are never
    /// interpolated.
    slide: Slide,
    pointer_inside: bool,
    sidebar_focused: bool,
    hover_deadline: Option<Instant>,
    hover_generation: u64,
    width: Pixels,
    last_expanded_width: Pixels,
    /// Set once the user drags the sidebar; until then its width follows
    /// the default width at the current interface size.
    user_resized: bool,

    is_resizing: bool,
    resize_start_x: Option<Pixels>,
    resize_start_width: Option<Pixels>,
}

impl SidebarDock {
    pub fn new(sidebar: Entity<Sidebar>, cx: &mut Context<Self>) -> Self {
        let subscription = cx.observe(&sidebar, |dock, _, cx| dock.dismiss_if_idle(cx));
        let default_width = scaled_default_width(cx);
        Self {
            sidebar,
            _sidebar_subscription: subscription,
            state: SidebarState::Expanded,
            transient_reveal: false,
            slide: Slide::settled(true),
            pointer_inside: false,
            sidebar_focused: false,
            hover_deadline: None,
            hover_generation: 0,
            width: default_width,
            last_expanded_width: default_width,
            user_resized: false,
            is_resizing: false,
            resize_start_x: None,
            resize_start_width: None,
        }
    }

    pub fn toggle(&mut self, cx: &mut Context<Self>) {
        let closing_transient = self.state == SidebarState::Collapsed && self.transient_reveal;
        self.finish_resize(cx);
        self.cancel_hover();
        if closing_transient {
            self.transient_reveal = false;
            self.retarget_slide(cx);
            cx.emit(SidebarDockEvent::Collapsed);
            cx.notify();
            return;
        }

        match self.state {
            SidebarState::Expanded => {
                self.last_expanded_width = self.width;
                self.state = SidebarState::Collapsed;
                self.transient_reveal = false;
                cx.emit(SidebarDockEvent::Collapsed);
            }
            SidebarState::Collapsed => {
                self.state = SidebarState::Expanded;
                self.transient_reveal = false;
                self.width = self.last_expanded_width;
                cx.emit(SidebarDockEvent::Expanded);
            }
        }
        self.retarget_slide(cx);
        cx.notify();
    }

    pub fn expand(&mut self, cx: &mut Context<Self>) {
        if self.state == SidebarState::Collapsed {
            self.finish_resize(cx);
            self.state = SidebarState::Expanded;
            self.width = self.last_expanded_width;
            self.retarget_slide(cx);
            cx.notify();
        }
    }

    /// Points the slide at whether the dock now shows. Called after every
    /// change to `state` or `transient_reveal`, so a reversal mid-slide
    /// continues from the width already reached.
    fn retarget_slide(&mut self, cx: &App) {
        let now = cx.background_executor().now();
        self.slide
            .retarget(!self.is_collapsed(), now, cx.reduce_motion());
    }

    fn cancel_hover(&mut self) {
        self.hover_deadline = None;
        self.hover_generation = self.hover_generation.wrapping_add(1);
    }

    pub fn pointer_enter(&mut self, now: Instant, cx: &mut Context<Self>) {
        if self.pointer_inside {
            return;
        }
        self.pointer_inside = true;
        if self.state == SidebarState::Collapsed && !self.transient_reveal {
            self.hover_deadline = Some(now + Duration::from_millis(250));
            self.hover_generation = self.hover_generation.wrapping_add(1);
            let generation = self.hover_generation;
            let entity = cx.entity().clone();
            cx.spawn(async move |_, cx| {
                cx.background_executor()
                    .timer(Duration::from_millis(250))
                    .await;
                entity.update(cx, |dock, cx| {
                    if dock.hover_generation == generation {
                        dock.process_hover_deadline(Instant::now(), cx);
                    }
                })
            })
            .detach();
        }
    }

    pub fn pointer_leave(&mut self, cx: &mut Context<Self>) {
        self.pointer_inside = false;
        self.cancel_hover();
        self.dismiss_if_idle(cx);
    }

    pub fn set_sidebar_focused(&mut self, focused: bool, cx: &mut Context<Self>) {
        self.sidebar_focused = focused;
        if focused {
            self.cancel_hover();
            self.reveal_transiently(cx);
        } else {
            self.dismiss_if_idle(cx);
        }
    }

    pub fn process_hover_deadline(&mut self, now: Instant, cx: &mut Context<Self>) {
        if self.pointer_inside && self.hover_deadline.is_some_and(|deadline| now >= deadline) {
            self.cancel_hover();
            self.reveal_transiently(cx);
        }
    }

    pub fn dismiss_if_idle(&mut self, cx: &mut Context<Self>) {
        if !self.pointer_inside
            && !self.sidebar_focused
            && !self.is_resizing
            && !self.sidebar.read(cx).has_transient_interaction()
        {
            self.dismiss_transient(cx);
        }
    }

    pub fn reveal_transiently(&mut self, cx: &mut Context<Self>) {
        if self.state == SidebarState::Collapsed && !self.transient_reveal {
            self.transient_reveal = true;
            self.width = self.last_expanded_width;
            self.retarget_slide(cx);
            cx.notify();
        }
    }

    pub fn dismiss_transient(&mut self, cx: &mut Context<Self>) {
        if self.transient_reveal {
            self.transient_reveal = false;
            self.retarget_slide(cx);
            cx.notify();
        }
    }

    /// Whether the dock is shown or heading there; true from the moment a
    /// collapse is requested even though the slide is still closing.
    pub fn is_collapsed(&self) -> bool {
        self.state == SidebarState::Collapsed && !self.transient_reveal
    }

    pub fn is_resizing(&self) -> bool {
        self.is_resizing
    }

    pub(crate) fn begin_resize(&mut self, position_x: Pixels, cx: &mut Context<Self>) {
        self.is_resizing = true;
        self.user_resized = true;
        self.resize_start_x = Some(position_x);
        self.resize_start_width = Some(self.width);
        cx.notify();
    }

    pub fn finish_resize(&mut self, cx: &mut Context<Self>) {
        if self.is_resizing {
            self.is_resizing = false;
            self.resize_start_x = None;
            self.resize_start_width = None;
            self.last_expanded_width = self.width;
            self.dismiss_if_idle(cx);
            cx.notify();
        }
    }

    pub fn handle_resize_move(&mut self, position_x: Pixels, cx: &mut Context<Self>) {
        if !self.is_resizing {
            return;
        }

        let Some(start_x) = self.resize_start_x else {
            return;
        };
        let Some(start_width) = self.resize_start_width else {
            return;
        };

        let delta = position_x - start_x;
        let new_width = (start_width + delta).clamp(MIN_WIDTH, MAX_WIDTH);
        self.width = new_width;
        cx.notify();
    }

    /// Width of the sidebar when shown: the live width while expanded, the
    /// width it reopens at while collapsed. The title bar's left block
    /// follows it.
    pub fn expanded_width(&self) -> Pixels {
        if self.state == SidebarState::Collapsed && !self.transient_reveal {
            self.last_expanded_width
        } else {
            self.width
        }
    }

    /// Moves an undragged sidebar to the default width at the current
    /// interface size, so an interface font change resizes it without a
    /// restart.
    fn follow_default_width(&mut self, cx: &App) {
        if self.user_resized {
            return;
        }

        let default_width = scaled_default_width(cx);
        self.width = default_width;
        self.last_expanded_width = default_width;
    }

    /// The width the dock settles at, not the width on screen mid-slide.
    #[cfg(test)]
    pub(crate) fn current_width(&self) -> Pixels {
        if self.is_collapsed() {
            COLLAPSED_WIDTH
        } else {
            self.width
        }
    }

    /// The width the dock lays out at `now`, as the host needs it to size the
    /// cached dock: what `rendered_width` returns once `render` has applied the
    /// default width, computed without mutating the dock.
    pub fn layout_width(&self, now: Instant, cx: &App) -> Pixels {
        let open_width = if self.user_resized {
            self.width
        } else {
            scaled_default_width(cx)
        };
        open_width * self.slide.fraction(now)
    }

    /// The width drawn at `now`: `width` scaled by how far the slide has
    /// opened.
    pub(crate) fn rendered_width(&self, now: Instant) -> Pixels {
        self.width * self.slide.fraction(now)
    }

    /// How far open the dock is drawn right now, from 0 to 1. Chrome that
    /// belongs to the open dock, such as the gap beside it, scales with this
    /// so it never steps while the dock slides.
    pub fn open_fraction(&self, cx: &App) -> f32 {
        self.slide.fraction(cx.background_executor().now())
    }
}

impl Render for SidebarDock {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.follow_default_width(cx);
        let now = cx.background_executor().now();
        if cx.reduce_motion() && self.slide.is_running(now) {
            // Reduce motion turned on mid-slide: finish where it was heading.
            self.slide = Slide::settled(!self.is_collapsed());
        }
        let fraction = self.slide.fraction(now);
        let sliding = self.slide.is_running(now);
        if sliding {
            window.request_animation_frame();
        }
        let show_island = fraction > 0.0;
        // The hit area is the open width as soon as the dock is heading
        // there, so a reveal that grows under a stationary pointer is not
        // read as the pointer leaving.
        let pointer_hit_width = (!self.is_collapsed()).then_some(self.width);

        let pointer_entity = cx.entity().clone();
        let pointer_listeners = canvas(
            |_, _, _| {},
            move |bounds, _, window, _| {
                let bounds = match pointer_hit_width {
                    Some(width) => Bounds::new(bounds.origin, size(width, bounds.size.height)),
                    None => bounds,
                };
                window.on_mouse_event({
                    let entity = pointer_entity.clone();
                    move |event: &MouseMoveEvent, phase, _, cx| {
                        if phase.bubble() {
                            entity.update(cx, |dock, cx| {
                                if bounds.contains(&event.position) {
                                    dock.pointer_enter(Instant::now(), cx);
                                } else if dock.pointer_inside {
                                    dock.pointer_leave(cx);
                                }
                            });
                        }
                    }
                });
                window.on_mouse_event({
                    let entity = pointer_entity.clone();
                    move |_: &MouseExitEvent, phase, _, cx| {
                        if phase.bubble() {
                            entity.update(cx, |dock, cx| dock.pointer_leave(cx));
                        }
                    }
                });
            },
        )
        .absolute()
        .size_full();

        let resize_listeners = (self.is_resizing && !sliding).then(|| {
            let entity = cx.entity().clone();

            // Element-level mouse listeners stop seeing the drag as soon as
            // the cursor leaves the grip, and children that swallow mouse
            // moves break the workspace-level fallback. Window-level
            // listeners must be registered during paint, hence the canvas.
            canvas(
                |_, _, _| {},
                move |_, _, window, _| {
                    window.on_mouse_event({
                        let entity = entity.clone();
                        move |event: &MouseMoveEvent, phase, _, cx| {
                            if phase.bubble() {
                                entity.update(cx, |dock, cx| {
                                    dock.handle_resize_move(event.position.x, cx);
                                });
                            }
                        }
                    });

                    window.on_mouse_event({
                        let entity = entity.clone();
                        move |_: &MouseUpEvent, phase, _, cx| {
                            if phase.bubble() {
                                entity.update(cx, |dock, cx| dock.finish_resize(cx));
                            }
                        }
                    });
                },
            )
            .absolute()
            .size_full()
        });

        let island = Island::new().size_full().child(
            div()
                .h_full()
                .w_full()
                .min_w_0()
                .overflow_hidden()
                .child(self.sidebar.clone()),
        );
        let open_width = self.width;

        div()
            .id("sidebar-dock")
            .debug_selector(|| "sidebar-dock".to_string())
            .relative()
            .h_full()
            .w(self.rendered_width(now))
            .flex()
            .flex_row()
            // Clipping only while sliding keeps the grip, which hangs past
            // the island, reachable once settled.
            .when(sliding, |el| el.overflow_hidden())
            .child(pointer_listeners)
            .when_some(resize_listeners, |el, listeners| el.child(listeners))
            .when(show_island, |el| {
                // Full open width inside the clipped box, so the sidebar's
                // content never reflows while the dock grows or shrinks.
                el.child(if sliding {
                    div()
                        .h_full()
                        .w(open_width)
                        .flex_none()
                        .child(island)
                        .into_any_element()
                } else {
                    island.into_any_element()
                })
                .when(!sliding, |el| el.child(self.render_grip(window, cx)))
            })
    }
}

impl EventEmitter<SidebarDockEvent> for SidebarDock {}

impl SidebarDock {
    /// The seam between the sidebar and the document is the handle: it covers
    /// the island's last `GRIP_INSET` and the desk gutter after it. It hangs
    /// off the dock rather than the island, because the island clips what it
    /// paints and hit-tests, and it comes after the island so nothing in the
    /// sidebar sits above it.
    fn render_grip(&self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let line_color = cx.theme().accent.opacity(0.6);
        let line_left = GRIP_INSET + (IslandMetrics::GAP - GRIP_LINE_WIDTH) / 2.0;
        let dragging = self.is_resizing;

        div()
            .id("sidebar-grip")
            .group("sidebar-grip")
            .absolute()
            .top_0()
            .bottom_0()
            .right(-IslandMetrics::GAP)
            .w(GRIP_INSET + IslandMetrics::GAP)
            .cursor_col_resize()
            .child(
                div()
                    .absolute()
                    .top_0()
                    .bottom_0()
                    .left(line_left)
                    .w(GRIP_LINE_WIDTH)
                    .group_hover("sidebar-grip", move |line| line.bg(line_color))
                    .when(dragging, move |line| line.bg(line_color)),
            )
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, event: &MouseDownEvent, _, cx| {
                    this.begin_resize(event.position.x, cx);
                }),
            )
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, _, cx| {
                if !this.is_resizing {
                    return;
                }

                let Some(start_x) = this.resize_start_x else {
                    return;
                };
                let Some(start_width) = this.resize_start_width else {
                    return;
                };

                let delta = event.position.x - start_x;
                let new_width = (start_width + delta).clamp(MIN_WIDTH, MAX_WIDTH);
                this.width = new_width;
                cx.notify();
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| this.finish_resize(cx)),
            )
    }
}

#[cfg(test)]
mod tests;
