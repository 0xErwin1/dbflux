use crate::controls::Button;
use crate::icon::IconSource;
use crate::motion::Entrance;
use crate::primitives::{Chamfer, Icon, Kbd, SurfaceRole, Text, inspect_surface_role, overlay_bg};
use crate::selector::id_selector;
use crate::tokens::{ChamferCut, ChromeColors, ModalMetrics};
use gpui::prelude::*;
use gpui::{
    AbsoluteLength, AnyElement, AnyWindowHandle, App, Div, ElementId, FocusHandle, Hsla,
    KeyContext, MouseButton, Pixels, ScrollHandle, SharedString, Stateful, Window, div, point, px,
};
use gpui_component::scroll::ScrollableElement;
use gpui_component::{ActiveTheme, FocusTrapElement, IconName};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

type CloseHandler = Arc<dyn Fn(&mut Window, &mut App) + Send + Sync + 'static>;
type ConfirmHandler = Box<dyn Fn(&mut Window, &mut App) + 'static>;

/// Element id of the modal's close button.
pub const MODAL_CLOSE_ID: &str = "modal-close";

/// Default element id of the modal's backdrop.
pub const MODAL_BACKDROP_ID: &str = "modal-backdrop";

/// Debug selector of the padded body content, for layout tests.
pub const MODAL_BODY_SELECTOR: &str = "modal-body";

/// Debug selector of the footer, for layout tests.
pub const MODAL_FOOTER_SELECTOR: &str = "modal-footer";

/// Share of the viewport height a modal without a fixed height may take.
const MAX_VIEWPORT_HEIGHT: f32 = 0.9;

/// Share of the viewport width a modal may take.
const MAX_VIEWPORT_WIDTH: f32 = 0.95;

/// Key context identifier every modal backdrop carries. The keymap's modal
/// keys are bound in it, and `!Modal` in a predicate keeps a binding away from
/// the panels behind an open modal.
pub const MODAL_KEY_CONTEXT: &str = "Modal";

/// Distance one arrow key press scrolls a [`Modal::scroll_with_keys`] region.
const KEY_SCROLL_STEP: Pixels = px(40.0);

/// A key the product's keymap delivers to an open modal, through the
/// [`ModalSeams::attach_keys`] hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModalKey {
    /// Closes the modal through its `on_close` handler.
    Cancel,
    /// Confirms the modal through its `on_confirm` handler.
    Execute,
    /// Scrolls the [`Modal::scroll_with_keys`] region.
    Scroll(ScrollKey),
}

/// Runs a [`ModalKey`] on the modal being rendered.
pub type ModalKeyHandler = Rc<dyn Fn(ModalKey, &mut Window, &mut App)>;

/// The type of [`ModalSeams::attach_keys`].
pub type AttachModalKeys = fn(Stateful<Div>, ModalKeyHandler) -> Stateful<Div>;

/// What a product supplies to its modals: the keymap actions they answer,
/// the Escape keycap, and the close button's icon and accessible name.
///
/// Install it once at startup, before the first window. A modal rendered
/// without it answers no keys, draws no Escape keycap, and uses a generic
/// close icon and name.
pub struct ModalSeams {
    /// Registers the backdrop's handlers for the product's keymap actions,
    /// each forwarding its [`ModalKey`] to the handler; monomorphized on the
    /// product's action types so the element stays non-generic.
    pub attach_keys: AttachModalKeys,
    /// Runs the product's own Cancel or Execute command, for a modal built
    /// with [`Modal::defer_keys_to_owner`].
    pub defer_to_owner: fn(ModalKey, &mut Window, &mut App),
    /// The label of the keys that cancel a modal, or `None` when the product
    /// has no shortcut for it.
    pub escape_label: fn(&App) -> Option<SharedString>,
    /// The close button's icon.
    pub close_icon: IconSource,
    /// The close button's accessible name.
    pub close_label: fn() -> SharedString,
}

impl gpui::Global for ModalSeams {}

/// A scroll a key asks of a [`Modal::scroll_with_keys`] region, from the
/// scroll actions the keymap binds in the modal's key context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrollKey {
    LineUp,
    LineDown,
    PageUp,
    PageDown,
    Top,
    Bottom,
}

/// The vertical offset `key` moves a region to, clamped to its content.
///
/// Offsets follow gpui: `0` is the top and scrolling down makes the offset
/// more negative, down to `-max_offset`. A page is the viewport height less
/// one step, so a line of context stays in view.
fn scrolled_offset(key: ScrollKey, offset: Pixels, max_offset: Pixels, viewport: Pixels) -> Pixels {
    let page = (viewport - KEY_SCROLL_STEP).max(KEY_SCROLL_STEP);

    let target = match key {
        ScrollKey::LineUp => offset + KEY_SCROLL_STEP,
        ScrollKey::LineDown => offset - KEY_SCROLL_STEP,
        ScrollKey::PageUp => offset + page,
        ScrollKey::PageDown => offset - page,
        ScrollKey::Top => Pixels::ZERO,
        ScrollKey::Bottom => -max_offset,
    };

    target.min(Pixels::ZERO).max(-max_offset)
}

/// Key context of a modal backdrop: `Modal`, plus the owner's identifier.
fn modal_key_context(owner: Option<&SharedString>) -> KeyContext {
    let mut context = KeyContext::default();
    context.add(MODAL_KEY_CONTEXT);

    if let Some(owner) = owner {
        match KeyContext::parse(owner) {
            Ok(owner_context) => context.extend(&owner_context),
            Err(error) => log::error!("Invalid modal key context `{owner}`: {error}"),
        }
    }

    context
}

/// Scrolls the [`Modal::scroll_with_keys`] region by `key`, or lets the key
/// through when the modal has no such region.
fn scroll_by_key(key: ScrollKey, scroll: Option<&ScrollHandle>, window: &mut Window, cx: &mut App) {
    let Some(scroll) = scroll else {
        cx.propagate();
        return;
    };

    let offset = scroll.offset();
    let target = scrolled_offset(
        key,
        offset.y,
        scroll.max_offset().y,
        scroll.bounds().size.height,
    );

    if target != offset.y {
        scroll.set_offset(point(offset.x, target));
        window.refresh();
    }
}

/// Tone of a modal.
///
/// - `Default`: tint header icon.
/// - `Danger`: red 2 px edge along the top of the card and a red header icon,
///   for destructive or critical actions. Pair it with a `Button::danger`
///   primary and, when the action cannot be undone, a `TypeToConfirm` body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModalVariant {
    Default,
    Danger,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum ModalHeight {
    /// Fits the content, up to 90% of the viewport; the padded body scrolls.
    Auto,
    Fixed(Pixels),
    Max(Pixels),
    Fraction(f32),
}

/// Vertical placement of the card inside the backdrop.
#[derive(Clone, Copy, Debug, PartialEq)]
enum ModalPlacement {
    Centered,
    Top(Pixels),
}

/// The modal dialog of the design system.
///
/// A cut-18 card on the panel fill with a line-2 border, over the per-theme
/// scrim. The header holds the icon, the title, optional extra content, the
/// Esc keycap and the close button; the body comes next; the footer holds the
/// actions, primary last.
///
/// Content goes in one of two ways:
/// - [`Modal::body`] and [`Modal::footer`]: a padded body that fits its
///   content and scrolls once the card reaches 90% of the viewport, then a
///   right-aligned footer. Use this for dialogs.
/// - [`Modal::child`]: raw children laid out in the card's column, for
///   editors and wizards that size and scroll their own content.
///
/// Dismissal and confirmation are owned by the modal:
/// - `on_close` is the cancel path. The close button and a click on the
///   backdrop call it; so does Escape while focus is inside the modal.
/// - `on_confirm` is the primary action. Enter calls it while
///   `confirm_enabled` is true, the same condition that should enable the
///   primary button. A multi-line editor keeps Enter for itself.
///
/// Keyboard handling needs focus inside the modal, which is why it is tied to
/// [`Modal::focus_handle`]; [`ModalFocus`] moves focus in when a modal opens
/// and hands it back when it closes. A modal with a [`Modal::key_context`]
/// leaves Escape to the keymap of that context, which dispatches the
/// product's cancel action, and the modal closes on that action instead.
///
/// The keys themselves come from the product through [`ModalSeams`].
#[derive(IntoElement)]
pub struct Modal {
    id: ElementId,
    title: SharedString,
    icon: Option<IconSource>,
    icon_color: Option<Hsla>,
    variant: ModalVariant,
    width: AbsoluteLength,
    height: ModalHeight,
    placement: ModalPlacement,
    header_extra: Option<AnyElement>,
    body: Option<AnyElement>,
    footer: Option<AnyElement>,
    children: Vec<AnyElement>,
    on_close: Option<CloseHandler>,
    on_confirm: Option<ConfirmHandler>,
    confirm_enabled: bool,
    focus_handle: Option<FocusHandle>,
    key_context: Option<SharedString>,
    defer_keys: bool,
    block_scroll: bool,
    fit_body: bool,
    keep_on_backdrop: bool,
    cut: Pixels,
    fill: Option<Hsla>,
    border: Option<Hsla>,
    show_header: bool,
    key_scroll: Option<ScrollHandle>,
}

impl Modal {
    pub fn new(title: impl Into<SharedString>) -> Self {
        Self {
            id: MODAL_BACKDROP_ID.into(),
            title: title.into(),
            icon: None,
            icon_color: None,
            variant: ModalVariant::Default,
            width: ModalMetrics::WIDTH.into(),
            height: ModalHeight::Auto,
            placement: ModalPlacement::Centered,
            header_extra: None,
            body: None,
            footer: None,
            children: Vec::new(),
            on_close: None,
            on_confirm: None,
            confirm_enabled: true,
            focus_handle: None,
            key_context: None,
            defer_keys: false,
            block_scroll: false,
            fit_body: false,
            keep_on_backdrop: false,
            cut: ChamferCut::MODAL,
            fill: None,
            border: None,
            show_header: true,
            key_scroll: None,
        }
    }

    /// Element id of the backdrop (default: [`MODAL_BACKDROP_ID`]).
    pub fn id(mut self, id: impl Into<ElementId>) -> Self {
        self.id = id.into();
        self
    }

    pub fn variant(mut self, variant: ModalVariant) -> Self {
        self.variant = variant;
        self
    }

    pub fn danger(self) -> Self {
        self.variant(ModalVariant::Danger)
    }

    /// Leading header icon, tinted for `Default` and red for `Danger`.
    pub fn icon(mut self, icon: impl Into<IconSource>) -> Self {
        self.icon = Some(icon.into());
        self
    }

    /// Replace the variant color of the header icon (for example warning).
    pub fn icon_color(mut self, color: impl Into<Hsla>) -> Self {
        self.icon_color = Some(color.into());
        self
    }

    /// Card width (default: `ModalMetrics::WIDTH`), capped at 95% of the viewport.
    pub fn width(mut self, width: impl Into<AbsoluteLength>) -> Self {
        self.width = width.into();
        self
    }

    pub fn height(mut self, height: Pixels) -> Self {
        self.height = ModalHeight::Fixed(height);
        self
    }

    pub fn max_height(mut self, height: Pixels) -> Self {
        self.height = ModalHeight::Max(height);
        self
    }

    /// Size the card as a fraction of the viewport height (e.g. `0.8` = 80%).
    pub fn height_fraction(mut self, fraction: f32) -> Self {
        self.height = ModalHeight::Fraction(fraction);
        self
    }

    /// Anchor the card `offset` below the top of the backdrop instead of
    /// centering it.
    pub fn top_offset(mut self, offset: Pixels) -> Self {
        self.placement = ModalPlacement::Top(offset);
        self
    }

    /// Extra header content placed after the title (a type badge, a count).
    pub fn header_extra(mut self, element: impl IntoElement) -> Self {
        self.header_extra = Some(element.into_any_element());
        self
    }

    /// The padded, scrolling body.
    pub fn body(mut self, body: impl IntoElement) -> Self {
        self.body = Some(body.into_any_element());
        self
    }

    /// The footer, right-aligned; put the primary action last.
    pub fn footer(mut self, footer: impl IntoElement) -> Self {
        self.footer = Some(footer.into_any_element());
        self
    }

    /// Raw content laid out in the card's column after the header.
    pub fn child(mut self, child: impl IntoElement) -> Self {
        self.children.push(child.into_any_element());
        self
    }

    /// Attach the cancel handler, called by the close button, a backdrop
    /// click and Escape. Without it the modal draws no close button.
    pub fn on_close(mut self, f: impl Fn(&mut Window, &mut App) + Send + Sync + 'static) -> Self {
        self.on_close = Some(Arc::new(f));
        self
    }

    /// A click on the backdrop does nothing, for a dialog whose content would
    /// be lost with it. Escape and the close button still cancel.
    pub fn keep_on_backdrop_click(mut self) -> Self {
        self.keep_on_backdrop = true;
        self
    }

    /// Attach the confirm handler that Enter calls while `confirm_enabled`.
    pub fn on_confirm(mut self, f: impl Fn(&mut Window, &mut App) + 'static) -> Self {
        self.on_confirm = Some(Box::new(f));
        self
    }

    /// Whether Enter may confirm right now (default: `true`). Pass the same
    /// condition that enables the primary button.
    pub fn confirm_enabled(mut self, enabled: bool) -> Self {
        self.confirm_enabled = enabled;
        self
    }

    /// Track `handle` on the backdrop so Escape and Enter reach the modal
    /// whenever focus is inside it, and trap focus there: Tab and Shift+Tab
    /// cycle through the modal's controls and never leave it.
    pub fn focus_handle(mut self, handle: &FocusHandle) -> Self {
        self.focus_handle = Some(handle.clone());
        self
    }

    /// Extra key context identifier of the backdrop, next to `Modal`, for
    /// keymap bindings that belong to this modal only.
    pub fn key_context(mut self, key_context: impl Into<SharedString>) -> Self {
        self.key_context = Some(key_context.into());
        self
    }

    /// Leave Escape and Enter to the owner: instead of closing or confirming,
    /// the modal runs the product's Cancel or Execute command
    /// ([`ModalSeams::defer_to_owner`]), so the owner
    /// can first leave a field or a nested state before closing.
    pub fn defer_keys_to_owner(mut self) -> Self {
        self.defer_keys = true;
        self
    }

    /// Lets the body be as short as its content, without the smallest height.
    pub fn fit_body(mut self) -> Self {
        self.fit_body = true;
        self
    }

    /// Stop scroll-wheel events from reaching what is behind the modal.
    pub fn block_scroll(mut self) -> Self {
        self.block_scroll = true;
        self
    }

    /// Corner cut of the card (default: `ChamferCut::MODAL`), for boards that
    /// draw a dialog with a different cut.
    pub fn cut(mut self, cut: Pixels) -> Self {
        self.cut = cut;
        self
    }

    /// Replace the card fill (default: the modal surface fill).
    pub fn fill(mut self, fill: impl Into<Hsla>) -> Self {
        self.fill = Some(fill.into());
        self
    }

    /// Replace the card border (default: the modal surface border), for
    /// boards whose dialog shows no outline.
    pub fn border(mut self, border: impl Into<Hsla>) -> Self {
        self.border = Some(border.into());
        self
    }

    /// Leave out the header bar, for dialogs whose content brings its own
    /// head. Escape and the backdrop still call `on_close`.
    pub fn without_header(mut self) -> Self {
        self.show_header = false;
        self
    }

    /// Scroll the region tracked by `handle` with the arrow keys, Page Up,
    /// Page Down, Home and End while focus is inside the modal and nothing
    /// inside it handled the key first. Needs [`Modal::focus_handle`].
    pub fn scroll_with_keys(mut self, handle: &ScrollHandle) -> Self {
        self.key_scroll = Some(handle.clone());
        self
    }
}

/// Keyboard focus for a modal rendered in a [`Modal`].
///
/// The modal only hears its keys while focus is inside it, so a modal
/// moves focus in when it opens and gives it back when it closes. Without the
/// hand-back, closing the modal would leave focus on an element that is no
/// longer rendered and the keyboard would stop responding until a click.
pub struct ModalFocus {
    handle: FocusHandle,
    focus_pending: bool,
    open: Rc<Cell<bool>>,
    previous: Option<(AnyWindowHandle, FocusHandle)>,
}

impl ModalFocus {
    pub fn new(cx: &mut App) -> Self {
        Self {
            handle: cx.focus_handle(),
            focus_pending: false,
            open: Rc::new(Cell::new(false)),
            previous: None,
        }
    }

    /// The handle to pass to [`Modal::focus_handle`].
    pub fn handle(&self) -> &FocusHandle {
        &self.handle
    }

    /// Moves focus into the modal on its next render. For modals that are
    /// opened without access to the window.
    pub fn focus_on_next_render(&mut self) {
        self.focus_pending = true;
    }

    /// Applies a request made with [`Self::focus_on_next_render`]. Call it at
    /// the start of the modal's `render`.
    pub fn apply_pending(&mut self, window: &mut Window, cx: &mut App) {
        if std::mem::take(&mut self.focus_pending) {
            self.focus(None, window, cx);
        }
    }

    /// Moves focus to `target`, or to the modal itself, and remembers what
    /// had focus before the modal opened.
    pub fn focus(&mut self, target: Option<&FocusHandle>, window: &mut Window, cx: &mut App) {
        self.focus_pending = false;
        self.open.set(true);

        if self.previous.is_none() {
            self.previous = window
                .focused(cx)
                .filter(|focused| focused != &self.handle)
                .map(|focused| (window.window_handle(), focused));
        }

        target.unwrap_or(&self.handle).focus(window, cx);
    }

    /// Gives focus back to what had it before the modal opened.
    ///
    /// Runs deferred, after the outcome the modal emitted has been handled,
    /// and only while focus is still inside the modal: a host that moved
    /// focus somewhere else in response to the outcome keeps its choice, and a
    /// modal reopened in the meantime keeps its focus.
    pub fn restore(&mut self, cx: &mut App) {
        self.focus_pending = false;
        self.open.set(false);

        let Some((window_handle, previous)) = self.previous.take() else {
            return;
        };

        let modal = self.handle.clone();
        let open = self.open.clone();

        cx.defer(move |cx| {
            if open.get() {
                return;
            }

            let restored = window_handle.update(cx, |_, window, cx| {
                if modal.contains_focused(window, cx) {
                    previous.focus(window, cx);
                }
            });

            if let Err(error) = restored {
                log::error!("Restoring focus after a modal closed failed: {error}");
            }
        });
    }
}

/// Marks that a modal without [`ModalSeams`] has been reported, so the report
/// is logged once per application rather than on every frame.
struct MissingSeamsReported;

impl gpui::Global for MissingSeamsReported {}

/// Logs, once, that a modal rendered before the product installed
/// [`ModalSeams`]: such a modal answers neither Escape, Enter nor the scroll
/// keys, which would otherwise fail silently.
fn report_missing_seams(cx: &mut App) {
    if cx.has_global::<ModalSeams>() || cx.has_global::<MissingSeamsReported>() {
        return;
    }

    log::error!(
        "A modal was rendered before `ModalSeams` was installed: it answers no keys. \
         Install the product's modal seams at startup, before the first window."
    );
    cx.set_global(MissingSeamsReported);
}

impl RenderOnce for Modal {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        report_missing_seams(cx);

        let theme = cx.theme();
        let line = theme.border;
        let surface = inspect_surface_role(SurfaceRole::Modal);
        let is_danger = self.variant == ModalVariant::Danger;
        let icon_color = self.icon_color.unwrap_or(if is_danger {
            theme.danger
        } else {
            ChromeColors::tint(theme)
        });

        // Cap the card to the viewport so a tall body scrolls inside the modal
        // instead of pushing the footer off-screen, and so a wide card shrinks
        // on narrow windows.
        let viewport = window.viewport_size();

        let close_handler = self.on_close;
        let seams = cx.try_global::<ModalSeams>();
        let escape_label = seams.and_then(|seams| (seams.escape_label)(cx));
        let close_icon = seams.map_or(IconSource::Named(IconName::CircleX), |seams| {
            seams.close_icon.clone()
        });
        let close_label = seams.map_or(SharedString::new_static("Close"), |seams| {
            (seams.close_label)()
        });
        let attach_keys = seams.map(|seams| seams.attach_keys);
        let defer_to_owner = seams.map(|seams| seams.defer_to_owner);

        let close_control = close_handler.as_ref().map(|handler| {
            let handler = handler.clone();

            div()
                .flex()
                .items_center()
                .gap(ModalMetrics::FOOTER_GAP)
                .when_some(escape_label.clone(), |control, label| {
                    control.child(Kbd::new(label))
                })
                .child(
                    Button::new(MODAL_CLOSE_ID, "")
                        .ghost()
                        .inline()
                        .icon(close_icon)
                        .icon_size(ModalMetrics::CLOSE_ICON)
                        .icon_only()
                        .aria_label(close_label)
                        .on_click(move |_, window, cx| (handler)(window, cx)),
                )
        });

        let header = div()
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(ModalMetrics::HEADER_GAP)
            .h(ModalMetrics::HEADER_HEIGHT)
            .px(ModalMetrics::PADDING)
            .border_b_1()
            .border_color(line)
            .when_some(self.icon, |header, icon| {
                header.child(Icon::new(icon).size(ModalMetrics::ICON).color(icon_color))
            })
            .child(
                div()
                    .min_w_0()
                    .truncate()
                    .child(Text::heading(self.title).font_size(ModalMetrics::TITLE_SIZE)),
            )
            .when_some(self.header_extra, |header, extra| header.child(extra))
            .child(div().flex_1())
            .when_some(close_control, |header, close| header.child(close));

        let mut shape = Chamfer::new(self.cut)
            .fill(self.fill.unwrap_or_else(|| surface.fill.resolve(theme)))
            .border(self.border.unwrap_or_else(|| surface.border.resolve(theme)));

        if is_danger {
            shape = shape.top_edge(theme.danger, ModalMetrics::DANGER_EDGE);
        }

        let mut card = div()
            .relative()
            .w(self.width)
            .max_w(viewport.width * MAX_VIEWPORT_WIDTH)
            .flex()
            .flex_col()
            .overflow_hidden()
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
            .child(shape)
            .when(self.show_header, |card| card.child(header))
            .children(self.children);

        card = match self.height {
            ModalHeight::Auto => card.max_h(viewport.height * MAX_VIEWPORT_HEIGHT),
            ModalHeight::Fixed(height) => card.h(height),
            ModalHeight::Max(height) => card.max_h(height),
            ModalHeight::Fraction(fraction) => card.h(gpui::relative(fraction)),
        };

        // `flex_1` lets the body take its content height and shrink to scroll
        // once the card reaches its maximum height. The minimum height sits on
        // an inner wrapper: on the scroll region itself, the scrollbar wrapper
        // sizes the region to that minimum instead of its content, and the
        // footer then covers the rest of the body.
        if let Some(body) = self.body {
            card = card.child(
                div()
                    .flex_1()
                    .p(ModalMetrics::PADDING)
                    .debug_selector(|| MODAL_BODY_SELECTOR.to_string())
                    .overflow_y_scrollbar()
                    .child(
                        div()
                            .when(!self.fit_body, |body| {
                                body.min_h(
                                    ModalMetrics::BODY_MIN_HEIGHT - ModalMetrics::PADDING * 2.0,
                                )
                            })
                            .child(body),
                    ),
            );
        }

        if let Some(footer) = self.footer {
            card = card.child(
                div()
                    .flex()
                    .flex_shrink_0()
                    .items_center()
                    .justify_end()
                    .gap(ModalMetrics::FOOTER_GAP)
                    .px(ModalMetrics::PADDING)
                    .py(ModalMetrics::FOOTER_PADDING_Y)
                    .border_t_1()
                    .border_color(line)
                    .debug_selector(|| MODAL_FOOTER_SELECTOR.to_string())
                    .child(footer),
            );
        }

        let close_for_backdrop = close_handler.clone().filter(|_| !self.keep_on_backdrop);
        let close_for_keys = close_handler;
        let confirm_for_keys: Option<Rc<ConfirmHandler>> = self.on_confirm.map(Rc::new);
        let confirm_enabled = self.confirm_enabled;
        let defer_keys = self.defer_keys;
        let key_scroll = self.key_scroll;

        let trap_id = self.id.clone();
        // Derived from the modal's own id so two modals never share an
        // entrance.
        let scrim_id = ElementId::NamedChild(Arc::new(self.id.clone()), "scrim".into());
        let card_id = ElementId::NamedChild(Arc::new(self.id.clone()), "card".into());
        let mut backdrop = div()
            .debug_selector(id_selector(&self.id))
            .id(self.id)
            .absolute()
            .inset_0()
            .bg(overlay_bg(theme))
            .flex()
            .justify_center()
            .key_context(modal_key_context(self.key_context.as_ref()))
            .on_mouse_down(MouseButton::Left, move |_, window, cx| {
                // Nothing behind the modal may react to a click on the scrim.
                cx.stop_propagation();

                if let Some(handler) = close_for_backdrop.as_ref() {
                    (handler)(window, cx);
                }
            });

        backdrop = match self.placement {
            ModalPlacement::Centered => backdrop.items_center(),
            ModalPlacement::Top(offset) => backdrop.items_start().pt(offset),
        };

        // The keymap binds Escape, Enter and the scroll keys in the `Modal`
        // key context. The backdrop sits below the window root, so these
        // bindings win over the panels behind the modal, and a focused input
        // inside the modal still answers its own keys first: a multi-line
        // editor keeps its Enter, a single-line input lets it through.
        if let Some(attach_keys) = attach_keys {
            let keys = ModalKeys {
                close: close_for_keys,
                confirm: confirm_for_keys,
                confirm_enabled,
                defer_to_owner: defer_to_owner.filter(|_| defer_keys),
                scroll: key_scroll,
            };
            backdrop = attach_keys(backdrop, keys.into_handler());
        }

        if self.block_scroll {
            backdrop = backdrop.on_scroll(|_, _, cx| {
                cx.stop_propagation();
            });
        }

        // Every placement lays the card out as a flex child of the backdrop,
        // and the card is already `relative`, so the spring's offset moves it
        // without touching the layout.
        let backdrop = backdrop.child(card.pop_in(card_id));

        // The trap tracks the modal's focus handle and keeps Tab and Shift+Tab
        // cycling inside the modal, so they never reach the view behind it.
        match self.focus_handle {
            Some(handle) => backdrop
                .focus_trap(trap_id, &handle)
                .scrim_in(scrim_id)
                .into_any_element(),
            None => backdrop.scrim_in(scrim_id).into_any_element(),
        }
    }
}

/// What a rendered modal does with each [`ModalKey`].
struct ModalKeys {
    close: Option<CloseHandler>,
    confirm: Option<Rc<ConfirmHandler>>,
    confirm_enabled: bool,
    /// Set when the modal leaves Cancel and Execute to its owner.
    defer_to_owner: Option<fn(ModalKey, &mut Window, &mut App)>,
    scroll: Option<ScrollHandle>,
}

impl ModalKeys {
    fn into_handler(self) -> ModalKeyHandler {
        Rc::new(move |key, window, cx| match key {
            ModalKey::Cancel | ModalKey::Execute if self.defer_to_owner.is_some() => {
                if let Some(defer_to_owner) = self.defer_to_owner {
                    defer_to_owner(key, window, cx);
                }
            }
            ModalKey::Cancel => match self.close.as_ref() {
                Some(handler) => (handler)(window, cx),
                None => cx.propagate(),
            },
            ModalKey::Execute => match self.confirm.as_ref() {
                Some(handler) => {
                    if self.confirm_enabled {
                        (handler)(window, cx);
                    }
                }
                None => cx.propagate(),
            },
            ModalKey::Scroll(scroll_key) => {
                scroll_by_key(scroll_key, self.scroll.as_ref(), window, cx);
            }
        })
    }
}

/// Registers the backdrop handler of the product action `A`, forwarding
/// `key` to the modal. A product's [`ModalSeams::attach_keys`] hook calls it
/// once per action it binds in the [`MODAL_KEY_CONTEXT`].
pub fn on_modal_key<A: gpui::Action>(
    backdrop: Stateful<Div>,
    key: ModalKey,
    handler: &ModalKeyHandler,
) -> Stateful<Div> {
    let handler = handler.clone();
    backdrop.on_action(move |_: &A, window, cx| handler(key, window, cx))
}

#[cfg(test)]
mod tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use super::{
        KEY_SCROLL_STEP, MODAL_BACKDROP_ID, MODAL_BODY_SELECTOR, MODAL_CLOSE_ID, MODAL_KEY_CONTEXT,
        Modal, ModalFocus, ModalKey, ModalKeyHandler, ModalSeams, ScrollKey, on_modal_key,
        scrolled_offset,
    };
    use crate::controls::{Input, InputState};
    use crate::icon::IconSource;
    use crate::motion::test_support::finish_entrance;
    use crate::tokens::Motion;
    use gpui::{
        AccessibilityFrame, AppContext as _, Bounds, Context, Entity, FocusHandle, Focusable as _,
        FrameObserver, InteractiveElement as _, IntoElement, Modifiers, ParentElement as _, Pixels,
        Render, Styled as _, TestAppContext, VisualTestContext, Window, div, point, px,
    };
    use gpui::{Div, KeyBinding, Stateful};
    use gpui_component::input::{Editor, EditorState};
    use std::sync::{Arc, Mutex};

    /// Keeps the latest rendered frame of the window it observes.
    #[derive(Default)]
    struct FrameCapture(Mutex<Option<AccessibilityFrame>>);

    impl FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    impl FrameCapture {
        fn bounds_of(&self, id: &str) -> Option<Bounds<Pixels>> {
            let frame = self.0.lock().expect("frame capture lock").clone()?;
            frame
                .nodes()
                .find(|(_, node)| node.id() == id)
                .map(|(_, node)| node.bounds())
        }
    }

    type Log = Arc<Mutex<Vec<&'static str>>>;

    /// The dialog's close button draws only an icon, so it announces the
    /// action it performs.
    #[gpui::test]
    fn the_close_button_is_named(cx: &mut TestAppContext) {
        let setup = setup(cx, true);
        let frame = setup
            .capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("a frame");
        let node = frame
            .nodes()
            .find(|(_, node)| node.id() == MODAL_CLOSE_ID)
            .and_then(|(_, node)| frame.accessibility_node(node))
            .expect("the close button is an accessible node");
        assert_eq!(node.role(), gpui::Role::Button);
        assert_eq!(node.label(), Some(TEST_CLOSE_LABEL));
    }

    const TEST_CLOSE_LABEL: &str = "Dismiss the dialog";

    gpui::actions!(
        modal_test,
        [
            TestCancel,
            TestExecute,
            TestScrollUp,
            TestScrollDown,
            TestScrollPageUp,
            TestScrollPageDown,
            TestScrollToTop,
            TestScrollToBottom,
        ]
    );

    /// A product's modal seam, with stand-in actions for its keymap.
    fn attach_test_keys(backdrop: Stateful<Div>, handler: ModalKeyHandler) -> Stateful<Div> {
        let backdrop = on_modal_key::<TestCancel>(backdrop, ModalKey::Cancel, &handler);
        let backdrop = on_modal_key::<TestExecute>(backdrop, ModalKey::Execute, &handler);
        let scroll_keys = [
            ScrollKey::LineUp,
            ScrollKey::LineDown,
            ScrollKey::PageUp,
            ScrollKey::PageDown,
            ScrollKey::Top,
            ScrollKey::Bottom,
        ];
        let [up, down, page_up, page_down, top, bottom] = scroll_keys.map(ModalKey::Scroll);
        let backdrop = on_modal_key::<TestScrollUp>(backdrop, up, &handler);
        let backdrop = on_modal_key::<TestScrollDown>(backdrop, down, &handler);
        let backdrop = on_modal_key::<TestScrollPageUp>(backdrop, page_up, &handler);
        let backdrop = on_modal_key::<TestScrollPageDown>(backdrop, page_down, &handler);
        let backdrop = on_modal_key::<TestScrollToTop>(backdrop, top, &handler);
        on_modal_key::<TestScrollToBottom>(backdrop, bottom, &handler)
    }

    /// Installs the test seam and binds its keys in the modal key context,
    /// the way a product keymap does.
    fn bind_test_keys(cx: &mut TestAppContext) {
        let context = Some(MODAL_KEY_CONTEXT);
        cx.update(|cx| {
            cx.set_global(ModalSeams {
                attach_keys: attach_test_keys,
                defer_to_owner: |_, _, _| {},
                escape_label: |_| Some("Esc".into()),
                close_icon: IconSource::Named(gpui_component::IconName::Close),
                close_label: || TEST_CLOSE_LABEL.into(),
            });
            cx.bind_keys([
                KeyBinding::new("escape", TestCancel, context),
                KeyBinding::new("enter", TestExecute, context),
                KeyBinding::new("up", TestScrollUp, context),
                KeyBinding::new("down", TestScrollDown, context),
                KeyBinding::new("pageup", TestScrollPageUp, context),
                KeyBinding::new("pagedown", TestScrollPageDown, context),
                KeyBinding::new("home", TestScrollToTop, context),
                KeyBinding::new("end", TestScrollToBottom, context),
            ]);
        });
    }

    struct Harness {
        focus: FocusHandle,
        confirm_enabled: bool,
        single_line: Entity<InputState>,
        multi_line: Entity<EditorState>,
        log: Log,
    }

    impl Render for Harness {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let body = div()
                .flex()
                .flex_col()
                .child(Input::new(&self.single_line))
                .child(
                    div()
                        .id("harness-editor")
                        .h(px(80.0))
                        .child(Editor::new(&self.multi_line)),
                );

            let cancel_log = self.log.clone();
            let confirm_log = self.log.clone();

            div().size_full().child(
                Modal::new("Harness")
                    .body(body)
                    .footer(div())
                    .focus_handle(&self.focus)
                    .on_close(move |_, _| {
                        cancel_log.lock().expect("log lock").push("cancel");
                    })
                    .on_confirm(move |_, _| {
                        confirm_log.lock().expect("log lock").push("confirm");
                    })
                    .confirm_enabled(self.confirm_enabled),
            )
        }
    }

    struct Setup<'a> {
        view: Entity<Harness>,
        window: &'a mut VisualTestContext,
        capture: Arc<FrameCapture>,
        log: Log,
    }

    /// A modal at rest: entrances are off, so every test that measures or
    /// clicks the card sees it in its final place on the first frame.
    fn setup(cx: &mut TestAppContext, confirm_enabled: bool) -> Setup<'_> {
        setup_with_motion(cx, confirm_enabled, true)
    }

    fn setup_with_motion(
        cx: &mut TestAppContext,
        confirm_enabled: bool,
        reduce_motion: bool,
    ) -> Setup<'_> {
        cx.update(|cx| cx.set_reduce_motion(reduce_motion));
        cx.update(gpui_component::init);
        bind_test_keys(cx);

        let log: Log = Arc::default();
        let capture = Arc::new(FrameCapture::default());
        let (view, window) = cx.add_window_view({
            let log = log.clone();
            let capture = capture.clone();
            move |window, cx| {
                window.observe_frames(&capture);
                Harness {
                    focus: cx.focus_handle(),
                    confirm_enabled,
                    single_line: cx.new(|cx| InputState::new(window, cx)),
                    multi_line: cx.new(|cx| EditorState::new(window, cx)),
                    log,
                }
            }
        });
        window.run_until_parked();

        Setup {
            view,
            window,
            capture,
            log,
        }
    }

    impl Setup<'_> {
        fn focus_shell(&mut self) {
            let view = self.view.clone();
            self.window.update(|window, cx| {
                let handle = view.read(cx).focus.clone();
                handle.focus(window, cx);
            });
            self.window.run_until_parked();
        }

        fn focus_single_line(&mut self) {
            let view = self.view.clone();
            self.window.update(|window, cx| {
                let input = view.read(cx).single_line.clone();
                input.update(cx, |state, cx| state.focus(window, cx));
            });
            self.window.run_until_parked();
        }

        fn focus_multi_line(&mut self) {
            let view = self.view.clone();
            self.window.update(|window, cx| {
                let editor = view.read(cx).multi_line.clone();
                editor.update(cx, |state, cx| state.focus(window, cx));
            });
            self.window.run_until_parked();
        }

        fn click(&mut self, position: gpui::Point<Pixels>) {
            self.window.simulate_click(position, Modifiers::default());
            self.window.run_until_parked();
        }

        fn events(&self) -> Vec<&'static str> {
            self.log.lock().expect("log lock").clone()
        }
    }

    #[test]
    fn scrolling_by_key_stays_inside_the_content() {
        let max = px(500.0);
        let viewport = px(200.0);

        assert_eq!(
            scrolled_offset(ScrollKey::LineDown, Pixels::ZERO, max, viewport),
            -KEY_SCROLL_STEP
        );
        assert_eq!(
            scrolled_offset(ScrollKey::LineUp, Pixels::ZERO, max, viewport),
            Pixels::ZERO
        );
        assert_eq!(
            scrolled_offset(ScrollKey::PageDown, Pixels::ZERO, max, viewport),
            -(viewport - KEY_SCROLL_STEP)
        );
        assert_eq!(
            scrolled_offset(ScrollKey::PageDown, px(-450.0), max, viewport),
            -max
        );
        assert_eq!(
            scrolled_offset(ScrollKey::Bottom, Pixels::ZERO, max, viewport),
            -max
        );
        assert_eq!(
            scrolled_offset(ScrollKey::Top, px(-300.0), max, viewport),
            Pixels::ZERO
        );
        assert_eq!(
            scrolled_offset(ScrollKey::LineDown, Pixels::ZERO, Pixels::ZERO, viewport),
            Pixels::ZERO
        );
    }

    fn body_bounds(window: &mut VisualTestContext) -> Bounds<Pixels> {
        window
            .debug_bounds(MODAL_BODY_SELECTOR)
            .expect("the modal draws its body")
    }

    struct ShortBody {
        fit: bool,
    }

    impl Render for ShortBody {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let mut modal = Modal::new("Short").body(div().h(px(20.0)));
            if self.fit {
                modal = modal.fit_body();
            }
            modal
        }
    }

    /// Only a modal that asks for it is as short as its content.
    #[gpui::test]
    fn only_a_fitted_body_goes_under_the_smallest_height(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);

        let height = |cx: &mut TestAppContext, fit| {
            let (_, window) = cx.add_window_view(|_, _| ShortBody { fit });
            window.run_until_parked();
            body_bounds(window).size.height
        };

        assert_eq!(
            height(cx, false),
            crate::tokens::ModalMetrics::BODY_MIN_HEIGHT
        );
        assert_eq!(
            height(cx, true),
            px(20.0) + crate::tokens::ModalMetrics::PADDING * 2.0
        );
    }

    /// Under reduced motion the card is in its final place on the first
    /// frame and nothing moves afterwards. Opacity is not observable through
    /// layout, so this proves position only.
    #[gpui::test]
    fn reduced_motion_draws_the_card_in_its_final_place(cx: &mut TestAppContext) {
        let setup = setup(cx, true);
        let first = body_bounds(setup.window);

        finish_entrance(setup.window, Motion::POP);

        assert_eq!(body_bounds(setup.window), first);
        assert!(setup.capture.bounds_of(MODAL_BACKDROP_ID).is_some());
    }

    /// With motion on, the card starts below its resting place and, once the
    /// entrance has run, sits exactly where reduced motion puts it.
    #[gpui::test]
    fn the_card_springs_in_and_settles_at_its_resting_place(cx: &mut TestAppContext) {
        let resting = body_bounds(setup(cx, true).window);

        let setup = setup_with_motion(cx, true, false);
        let first = body_bounds(setup.window);
        assert!(
            first.origin.y > resting.origin.y,
            "the card starts below its resting place: {first:?} vs {resting:?}"
        );
        assert_eq!(first.size, resting.size, "the entrance never resizes");

        finish_entrance(setup.window, Motion::POP);

        assert_eq!(body_bounds(setup.window), resting);
    }

    #[gpui::test]
    fn escape_cancels(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);
        setup.focus_shell();

        setup.window.simulate_keystrokes("escape");

        assert_eq!(setup.events(), ["cancel"]);
    }

    #[gpui::test]
    fn escape_from_a_focused_input_cancels(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);
        setup.focus_single_line();

        setup.window.simulate_keystrokes("escape");

        assert_eq!(setup.events(), ["cancel"]);
    }

    #[gpui::test]
    fn enter_confirms_when_the_modal_is_valid(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);
        setup.focus_shell();

        setup.window.simulate_keystrokes("enter");

        assert_eq!(setup.events(), ["confirm"]);
    }

    #[gpui::test]
    fn enter_does_nothing_while_the_modal_is_invalid(cx: &mut TestAppContext) {
        let mut setup = setup(cx, false);
        setup.focus_shell();

        setup.window.simulate_keystrokes("enter");

        assert!(setup.events().is_empty(), "{:?}", setup.events());
    }

    #[gpui::test]
    fn enter_from_a_single_line_input_confirms(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);
        setup.focus_single_line();

        setup.window.simulate_keystrokes("enter");

        assert_eq!(setup.events(), ["confirm"]);
    }

    #[gpui::test]
    fn enter_in_a_multi_line_editor_stays_in_the_editor(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);
        setup.focus_multi_line();

        setup.window.simulate_keystrokes("enter");

        assert!(setup.events().is_empty(), "{:?}", setup.events());
        let text = setup
            .window
            .update(|_, cx| setup.view.read(cx).multi_line.read(cx).value().to_string());
        assert_eq!(text, "\n", "the editor received the newline");
    }

    #[gpui::test]
    fn the_close_button_is_rendered_and_cancels(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);

        let close = setup
            .capture
            .bounds_of(MODAL_CLOSE_ID)
            .expect("the modal draws a close button");
        setup.click(close.center());

        assert_eq!(setup.events(), ["cancel"]);
    }

    #[gpui::test]
    fn a_backdrop_click_cancels(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);

        let backdrop = setup
            .capture
            .bounds_of(MODAL_BACKDROP_ID)
            .expect("the modal draws a backdrop");
        setup.click(backdrop.origin + point(px(2.0), px(2.0)));

        assert_eq!(setup.events(), ["cancel"]);
    }

    struct Kept {
        focus: FocusHandle,
        cancels: Arc<Mutex<usize>>,
    }

    impl Render for Kept {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let cancels = self.cancels.clone();
            div().size_full().child(
                Modal::new("Kept")
                    .focus_handle(&self.focus)
                    .keep_on_backdrop_click()
                    .on_close(move |_, _| *cancels.lock().expect("cancels") += 1),
            )
        }
    }

    #[gpui::test]
    fn a_modal_that_keeps_on_a_backdrop_click_still_closes_with_its_button(
        cx: &mut TestAppContext,
    ) {
        let _ = setup(cx, true);
        let cancels = Arc::new(Mutex::new(0));
        let (_view, window) = cx.add_window_view({
            let cancels = cancels.clone();
            move |_, cx| Kept {
                focus: cx.focus_handle(),
                cancels,
            }
        });
        let capture = Arc::new(FrameCapture::default());
        window.update(|window, _| window.observe_frames(&capture));
        window.update(|window, _| window.refresh());
        window.run_until_parked();
        let bounds = |id: &str| capture.bounds_of(id).expect("drawn");

        let outside = bounds(MODAL_BACKDROP_ID).origin + point(px(2.0), px(2.0));
        window.simulate_click(outside, Modifiers::default());
        window.run_until_parked();
        assert_eq!(*cancels.lock().expect("cancels"), 0);

        window.simulate_click(bounds(MODAL_CLOSE_ID).center(), Modifiers::default());
        window.run_until_parked();
        assert_eq!(*cancels.lock().expect("cancels"), 1);
    }

    #[gpui::test]
    fn a_click_inside_the_card_does_not_cancel(cx: &mut TestAppContext) {
        let mut setup = setup(cx, true);

        let editor = setup
            .capture
            .bounds_of("harness-editor")
            .expect("the body is rendered");
        setup.click(editor.center());

        assert!(setup.events().is_empty(), "{:?}", setup.events());
    }

    /// A modal over a view that has its own focusable input, rendered under
    /// the component `Root`, which answers Tab.
    struct TrapHarness {
        focus: FocusHandle,
        outside: Entity<InputState>,
        first: Entity<InputState>,
        second: Entity<InputState>,
    }

    impl Render for TrapHarness {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let body = div()
                .flex()
                .flex_col()
                .child(Input::new(&self.first))
                .child(Input::new(&self.second));

            div().size_full().child(Input::new(&self.outside)).child(
                Modal::new("Trap")
                    .body(body)
                    .focus_handle(&self.focus)
                    .on_close(|_, _| {}),
            )
        }
    }

    /// Collects the messages logged at error level.
    struct CapturedLog(Mutex<Vec<String>>);

    impl log::Log for CapturedLog {
        fn enabled(&self, metadata: &log::Metadata) -> bool {
            metadata.level() <= log::Level::Error
        }

        fn log(&self, record: &log::Record) {
            if self.enabled(record.metadata()) {
                self.0
                    .lock()
                    .expect("log lock")
                    .push(record.args().to_string());
            }
        }

        fn flush(&self) {}
    }

    static CAPTURED_LOG: CapturedLog = CapturedLog(Mutex::new(Vec::new()));

    /// A modal rendered before the product installed its seams answers no
    /// keys; that is reported once instead of failing silently.
    #[gpui::test]
    fn a_modal_without_seams_is_reported_once(cx: &mut TestAppContext) {
        log::set_logger(&CAPTURED_LOG).expect("the captured log is the only logger");
        log::set_max_level(log::LevelFilter::Error);
        cx.update(gpui_component::init);

        let log: Log = Arc::default();
        let (view, window) = cx.add_window_view(|window, cx| Harness {
            focus: cx.focus_handle(),
            confirm_enabled: true,
            single_line: cx.new(|cx| InputState::new(window, cx)),
            multi_line: cx.new(|cx| EditorState::new(window, cx)),
            log: log.clone(),
        });
        window.run_until_parked();

        window.update(|_, cx| view.update(cx, |_, cx| cx.notify()));
        window.run_until_parked();

        let focus = window.update(|_, cx| view.read(cx).focus.clone());
        window.update(|window, cx| focus.focus(window, cx));
        window.simulate_keystrokes("escape");

        let reports: Vec<String> = CAPTURED_LOG
            .0
            .lock()
            .expect("log lock")
            .iter()
            .filter(|message| message.contains("`ModalSeams`"))
            .cloned()
            .collect();
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(
            log.lock().expect("log lock").is_empty(),
            "without seams the modal answers no keys"
        );
    }

    #[gpui::test]
    fn tab_and_shift_tab_stay_inside_an_open_modal(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);

        let harness: std::rc::Rc<std::cell::RefCell<Option<Entity<TrapHarness>>>> =
            std::rc::Rc::default();
        let (_, window) = cx.add_window_view({
            let harness = harness.clone();
            move |window, cx| {
                let view = cx.new(|cx| TrapHarness {
                    focus: cx.focus_handle(),
                    outside: cx.new(|cx| InputState::new(window, cx)),
                    first: cx.new(|cx| InputState::new(window, cx)),
                    second: cx.new(|cx| InputState::new(window, cx)),
                });
                harness.replace(Some(view.clone()));
                gpui_component::Root::new(view, window, cx)
            }
        });
        let view = harness.borrow().clone().expect("harness view");
        window.run_until_parked();

        window.update(|window, cx| {
            let first = view.read(cx).first.clone();
            first.update(cx, |state, cx| state.focus(window, cx));
        });
        window.run_until_parked();

        let focus_inside = |window: &mut VisualTestContext| {
            window.update(|window, cx| {
                let view = view.read(cx);
                let outside_focused = view.outside.read(cx).focus_handle(cx).is_focused(window);
                view.focus.contains_focused(window, cx) && !outside_focused
            })
        };

        for step in 0..4 {
            window.simulate_keystrokes("tab");
            assert!(focus_inside(window), "Tab {step} left the modal");
        }

        for step in 0..4 {
            window.simulate_keystrokes("shift-tab");
            assert!(focus_inside(window), "Shift+Tab {step} left the modal");
        }
    }

    #[gpui::test]
    fn closing_gives_focus_back_to_what_had_it(cx: &mut TestAppContext) {
        let setup = setup(cx, true);
        let (outside, mut modal_focus) = setup
            .window
            .update(|_, cx| (cx.focus_handle(), ModalFocus::new(cx)));

        setup.window.update(|window, cx| outside.focus(window, cx));
        let shell = setup.view.clone();
        setup.window.update(|window, cx| {
            let handle = shell.read(cx).focus.clone();
            modal_focus.handle = handle;
            modal_focus.focus(None, window, cx);
        });
        setup.window.run_until_parked();

        setup.window.update(|_, cx| modal_focus.restore(cx));
        setup.window.run_until_parked();

        let restored = setup.window.update(|window, _| outside.is_focused(window));
        assert!(restored, "focus returns to the element that had it");
    }
}
