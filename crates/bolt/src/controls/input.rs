use std::panic::Location;

use gpui::prelude::*;
use gpui::{
    AbsoluteLength, AnyElement, App, Bounds, DefiniteLength, ElementId, Entity, Focusable as _,
    FontWeight, GlobalElementId, Hsla, InspectorElementId, IntoElement, LayoutId, Pixels, Role,
    SharedString, StyleRefinement, Window, actions, div,
};
use gpui_component::input::{Editor as GpuiEditor, EditorState};
use gpui_component::{ActiveTheme, Sizable};

use crate::icon::IconSource;
use crate::primitives::{Chamfer, ChamferRing, Icon, Text};
use crate::selector::id_selector;
use crate::tokens::{ChamferCut, ChromeColors, Fields, FontSizes, Heights, Spacing};

pub use gpui_component::RopeExt;
pub use gpui_component::input::{
    CodeActionProvider, CompletionProvider, Enter as InputEnter, Escape as InputEscape,
    IndentInline as InputIndentInline, Input as GpuiInput, InputContentType, InputEvent,
    InputState, MoveDown as InputMoveDown, MoveUp as InputMoveUp,
    OutdentInline as InputOutdentInline, Position as InputPosition, Rope, Search as InputSearch,
};

actions!(
    bolt_input,
    [
        /// Manually open the completion popover for the focused single-line
        /// input. Bound to `ctrl-space` by default.
        TriggerCompletion
    ]
);

/// Key context of `gpui-component`'s input element. The host keymap binds
/// [`InputMoveDown`], [`InputMoveUp`] and [`TriggerCompletion`] in it.
pub const INPUT_CONTEXT: &str = "Input";

/// Text field built on `gpui_component::input::Input`.
///
/// With `appearance` on (the default) the field draws the chamfered shape
/// itself: the ground fill, a 1 px line along the outline and, while the
/// field holds keyboard focus, an inset tint ring that follows the cut. The
/// inner `gpui_component` input is borderless and transparent. With
/// `appearance` off only the bare editable text is drawn, for hosts that
/// already provide the frame (grid cells, filter fields, shells).
///
/// The font family is inherited from the container: forms render in the
/// interface face, while data surfaces that set the data face on their rows
/// keep inline edits in that face.
#[derive(IntoElement)]
pub struct Input {
    state: Entity<InputState>,
    id: Option<ElementId>,
    aria_label: Option<SharedString>,
    small: bool,
    placeholder: Option<gpui::SharedString>,
    disabled: bool,
    w_full: bool,
    appearance: bool,
    cleanable: bool,
    secret: bool,
    prefix: Option<AnyElement>,
    suffix: Option<AnyElement>,
    padding: Option<(Pixels, Pixels)>,
    text_size: Option<AbsoluteLength>,
    line_height: Option<DefiniteLength>,
    font_weight: Option<FontWeight>,
    notice: Option<(Notice, SharedString)>,
    notice_icon: Option<IconSource>,
    refused: bool,
    ringed_errors: bool,
}

impl Input {
    pub fn new(state: &Entity<InputState>) -> Self {
        Self {
            state: state.clone(),
            id: None,
            aria_label: None,
            small: false,
            placeholder: None,
            disabled: false,
            w_full: false,
            appearance: true,
            cleanable: false,
            secret: false,
            prefix: None,
            suffix: None,
            padding: None,
            text_size: None,
            line_height: None,
            font_weight: None,
            notice: None,
            notice_icon: None,
            refused: false,
            ringed_errors: false,
        }
    }

    /// Replaces the inner padding: `x` on the sides, `y` above and below, and
    /// lets the height follow the line instead of the field height. With
    /// `appearance(false)`, set it with [`Self::text_size`] and
    /// [`Self::line_height`] to the values of the text the input replaces, so
    /// nothing moves when the text turns into a field.
    pub fn padding(mut self, x: Pixels, y: Pixels) -> Self {
        self.padding = Some((x, y));
        self
    }

    /// Replaces the text size of the input.
    pub fn text_size(mut self, size: impl Into<AbsoluteLength>) -> Self {
        self.text_size = Some(size.into());
        self
    }

    /// Replaces the line height of the input.
    pub fn line_height(mut self, height: impl Into<DefiniteLength>) -> Self {
        self.line_height = Some(height.into());
        self
    }

    /// Replaces the text weight: normal in a framed field and medium in a
    /// bare one by default. A bare field set to normal matches text drawn at
    /// the regular weight.
    pub fn font_weight(mut self, weight: FontWeight) -> Self {
        self.font_weight = Some(weight);
        self
    }

    /// Sets the element id of the input frame.
    ///
    /// Without it the id is derived from the state entity, so it changes
    /// between runs. Give an input that UI automation must find a stable id,
    /// unique within its window.
    pub fn id(mut self, id: impl Into<ElementId>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Sets the accessible name of the input, normally the visible label of
    /// the field it edits. Without it the name falls back to the placeholder.
    pub fn aria_label(mut self, label: impl Into<SharedString>) -> Self {
        self.aria_label = Some(label.into());
        self
    }

    pub fn small(mut self) -> Self {
        self.small = true;
        self
    }

    pub fn placeholder(mut self, text: impl Into<gpui::SharedString>) -> Self {
        self.placeholder = Some(text.into());
        self
    }

    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    pub fn w_full(mut self) -> Self {
        self.w_full = true;
        self
    }

    pub fn appearance(mut self, appearance: bool) -> Self {
        self.appearance = appearance;
        self
    }

    pub fn cleanable(mut self, cleanable: bool) -> Self {
        self.cleanable = cleanable;
        self
    }

    /// Draws `prefix` inside the field, before the text (a leading icon).
    pub fn prefix(mut self, prefix: impl IntoElement) -> Self {
        self.prefix = Some(prefix.into_any_element());
        self
    }

    /// Draws `suffix` inside the field, after the text (a unit such as `ms`,
    /// or a show-password toggle).
    pub fn suffix(mut self, suffix: impl IntoElement) -> Self {
        self.suffix = Some(suffix.into_any_element());
        self
    }

    /// Draws the field frame in the danger color and `error` as a caption one
    /// helper gap under the field, with element and accessibility id
    /// `<input id>-error`.
    ///
    /// The caption is an alert node named by the message, so assistive
    /// technology announces it when it appears. The input's own accessibility
    /// node is untouched: gpui offers no description or invalid state for a
    /// node another element builds, so the caption carries the announcement.
    ///
    /// `None` draws a field without an error, exactly as it is drawn without
    /// this option at all.
    pub fn error(mut self, error: Option<impl Into<SharedString>>) -> Self {
        self.notice = error.map(|message| (Notice::Danger, message.into()));
        self
    }

    /// Draws the field frame in the warning color and `warning` as a caption
    /// under the field, for a state that is not a failure (a wait, a limit).
    /// The caption has element and accessibility id `<input id>-warning` and
    /// the same alert role as an error caption. Setting an error after it
    /// replaces it, and the other way around.
    pub fn warning(mut self, warning: Option<impl Into<SharedString>>) -> Self {
        self.notice = warning.map(|message| (Notice::Warning, message.into()));
        self
    }

    /// Draws `icon` before the text of the error or warning caption, in the
    /// caption's color. Without a caption it draws nothing.
    pub fn caption_icon(mut self, icon: impl Into<IconSource>) -> Self {
        self.notice_icon = Some(icon.into());
        self
    }

    /// Draws the field frame in the danger color with no caption, for a value
    /// that something said elsewhere refused.
    pub fn refused(mut self, refused: bool) -> Self {
        self.refused = refused;
        self
    }

    /// Draws the frame of an error as the focus ring is drawn, along the
    /// whole outline and over the focus.
    pub fn ringed_errors(mut self) -> Self {
        self.ringed_errors = true;
        self
    }

    /// Marks the input as holding a secret.
    ///
    /// The input gets the password content type, so its value never reaches
    /// the accessibility tree or rendered-frame observers (UI automation), even
    /// while a show-password toggle draws it in plain text. What is drawn on
    /// screen still follows the state's `masked` flag.
    pub fn secret(mut self, secret: bool) -> Self {
        self.secret = secret;
        self
    }
}

impl RenderOnce for Input {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let chamfered = self.appearance;
        let w_full = self.w_full;

        let mut input = GpuiInput::new(&self.state)
            .appearance(false)
            .disabled(self.disabled);

        input = if chamfered {
            input
                .h(if self.small {
                    Fields::HEIGHT_SMALL
                } else {
                    Fields::HEIGHT
                })
                .px(Fields::PADDING_X)
                .gap(Fields::GAP)
                .font_weight(text_weight(true, self.font_weight))
                .text_size(Fields::TEXT)
                .text_color(cx.theme().accent_foreground)
        } else {
            input
                .font_weight(text_weight(false, self.font_weight))
                .text_size(if self.small {
                    FontSizes::SM
                } else {
                    FontSizes::BASE
                })
        };

        if self.small {
            input = input.small();
        }

        if let Some((x, y)) = self.padding {
            input = input.px(x).py(y).h_auto();
        }

        if let Some(size) = self.text_size {
            input = input.text_size(size);
        }

        if let Some(height) = self.line_height {
            input = input.line_height(height);
        }

        if w_full {
            input = input.w_full();
        }

        if self.cleanable {
            input = input.cleanable(true);
        }

        if self.secret {
            input = input.content_type(InputContentType::Password);
        }

        let selector_id = self.id.clone();
        let notice = self.notice;
        let notice_tone = notice.as_ref().map(|(tone, _)| *tone);
        let notice_id = notice_tone.and_then(|tone| {
            selector_id
                .as_ref()
                .map(|id| SharedString::from(format!("{id}-{}", tone.id_suffix())))
        });

        if let Some(id) = self.id {
            input = input.id(id);
        }

        if let Some(label) = self.aria_label {
            input = input.aria_label(label);
        }

        if let Some(prefix) = self.prefix {
            input = input.prefix(prefix);
        }

        if let Some(suffix) = self.suffix {
            input = input.suffix(suffix);
        }

        let field = if chamfered {
            let focused = self
                .state
                .read(cx)
                .focus_handle(cx)
                .contains_focused(window, cx);

            // The frame records the selector: the inner gpui_component input
            // has no hook for one, and a bare input (`appearance(false)`) gets
            // no wrapper so its layout stays the host's.
            let tone = frame_tone(notice_tone, self.refused);
            let ring = ring_of(focused, self.disabled, self.ringed_errors, tone);
            let mut shape = field_shape(
                cx.theme().background,
                frame_border(tone, cx),
                ring == Some(Ring::Focus),
                self.disabled,
                cx,
            );
            if ring == Some(Ring::Danger) {
                shape = shape.ring(ChamferRing::outline(cx.theme().danger));
            }

            div()
                .when_some(selector_id, |frame, id| {
                    frame.debug_selector(id_selector(&id))
                })
                .relative()
                .w_full()
                .child(shape)
                .child(input)
                .into_any_element()
        } else {
            input.into_any_element()
        };

        let Some((tone, message)) = notice else {
            return field;
        };

        // The caption is a sibling of the field, under it, one helper gap
        // away, so the field keeps the height of a field without one.
        let text = Text::body(message.clone()).font_size(FontSizes::XS);
        let text = match tone {
            Notice::Danger => text.danger(),
            Notice::Warning => text.warning(),
        };
        let icon_id = notice_id
            .as_ref()
            .map(|id| SharedString::from(format!("{id}-icon")));
        let icon = self.notice_icon.map(|source| {
            let icon = Icon::new(source).size(Heights::ICON_SM);
            let icon = match tone {
                Notice::Danger => icon.danger(),
                Notice::Warning => icon.warning(),
            };
            match icon_id {
                Some(icon_id) => div()
                    .debug_selector(id_selector(&ElementId::from(icon_id.clone())))
                    .id(icon_id)
                    .child(icon)
                    .into_any_element(),
                None => icon.into_any_element(),
            }
        });
        let line = div()
            .flex()
            .items_center()
            .gap(Spacing::XS)
            .children(icon)
            .child(text);
        let caption = match notice_id {
            Some(notice_id) => div()
                .debug_selector(id_selector(&ElementId::from(notice_id.clone())))
                .id(notice_id)
                .role(Role::Alert)
                .aria_label(message)
                .child(line)
                .into_any_element(),
            None => div().child(line).into_any_element(),
        };

        div()
            .flex()
            .flex_col()
            .gap(Spacing::XXS)
            .when(chamfered || w_full, |this| this.w_full())
            .child(field)
            .child(caption)
            .into_any_element()
    }
}

/// Weight of the text of an input: `weight` when the caller set one,
/// otherwise normal in a framed field and medium in a bare one.
fn text_weight(chamfered: bool, weight: Option<FontWeight>) -> FontWeight {
    weight.unwrap_or(if chamfered {
        FontWeight::NORMAL
    } else {
        FontWeight::MEDIUM
    })
}

/// What a field's caption reports, which also colors its frame.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Notice {
    Danger,
    Warning,
}

impl Notice {
    fn id_suffix(self) -> &'static str {
        match self {
            Notice::Danger => "error",
            Notice::Warning => "warning",
        }
    }
}

/// The tone of the frame: that of the caption, or danger for a refused value.
fn frame_tone(notice: Option<Notice>, refused: bool) -> Option<Notice> {
    if refused {
        Some(Notice::Danger)
    } else {
        notice
    }
}

/// The ring drawn along the whole outline of a field.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Ring {
    Focus,
    Danger,
}

pub(super) fn ring_of(
    focused: bool,
    disabled: bool,
    ringed: bool,
    tone: Option<Notice>,
) -> Option<Ring> {
    if ringed && tone == Some(Notice::Danger) {
        return Some(Ring::Danger);
    }

    (focused && !disabled).then_some(Ring::Focus)
}

pub(super) fn frame_border(notice: Option<Notice>, cx: &App) -> Hsla {
    match notice {
        Some(Notice::Warning) => cx.theme().warning,
        Some(Notice::Danger) => field_border(true, cx),
        None => field_border(false, cx),
    }
}

/// Color of a text field's frame line: the danger role while the field reports
/// an error, the default control edge otherwise.
pub(crate) fn field_border(error: bool, cx: &App) -> Hsla {
    if error {
        cx.theme().danger
    } else {
        cx.theme().border
    }
}

/// The chamfered shape behind a text field: `fill` with a 1 px `border` line
/// along the outline, the inset tint focus ring when `focused`, and the
/// rest fill at `Fields::DISABLED_OPACITY` when `disabled`.
pub(crate) fn field_shape(
    fill: Hsla,
    border: Hsla,
    focused: bool,
    disabled: bool,
    cx: &App,
) -> Chamfer {
    let theme = cx.theme();
    let opacity = if disabled {
        Fields::DISABLED_OPACITY
    } else {
        1.0
    };

    let shape = Chamfer::new(ChamferCut::CONTROL)
        .fill(fill.opacity(opacity))
        .border(border.opacity(opacity));

    if focused {
        shape.ring(ChamferRing::focus(ChromeColors::tint(theme)))
    } else {
        shape
    }
}

/// A code editor that shows text the user cannot change.
///
/// It is `gpui_component`'s `Editor` with `readonly(true)`, which rejects typing and
/// pasting but keeps focus, selection and copy. The wrapper also reports the editor as
/// read-only to assistive technology and to UI automation, which then refuses to replace
/// its value; `Editor::readonly` alone does neither. Layout is exactly that of the
/// editor: the wrapper adds no layout node of its own.
pub struct ReadOnlyEditor {
    editor: GpuiEditor,
}

impl ReadOnlyEditor {
    pub fn new(state: &Entity<EditorState>) -> Self {
        Self {
            editor: GpuiEditor::new(state).readonly(true),
        }
    }

    pub fn appearance(mut self, appearance: bool) -> Self {
        self.editor = self.editor.appearance(appearance);
        self
    }

    pub fn disabled(mut self, disabled: bool) -> Self {
        self.editor = self.editor.disabled(disabled);
        self
    }

    /// Sets the editor height, like `Editor::h`.
    pub fn h(mut self, height: impl Into<DefiniteLength>) -> Self {
        self.editor = self.editor.h(height);
        self
    }
}

impl Styled for ReadOnlyEditor {
    fn style(&mut self) -> &mut StyleRefinement {
        self.editor.style()
    }
}

impl IntoElement for ReadOnlyEditor {
    type Element = ReadOnlyAccessibility;

    fn into_element(self) -> Self::Element {
        ReadOnlyAccessibility {
            child: self.editor.into_any_element(),
        }
    }
}

/// Marks the first accessibility node its child builds as read-only.
///
/// It delegates layout, prepaint and paint to the child, so it has no bounds, id or
/// style of its own.
pub struct ReadOnlyAccessibility {
    child: AnyElement,
}

impl Element for ReadOnlyAccessibility {
    type RequestLayoutState = ();
    type PrepaintState = ();

    fn id(&self) -> Option<ElementId> {
        None
    }

    fn source_location(&self) -> Option<&'static Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, Self::RequestLayoutState) {
        (self.child.request_layout(window, cx), ())
    }

    fn prepaint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        _bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        window: &mut Window,
        cx: &mut App,
    ) -> Self::PrepaintState {
        window.with_accessibility_read_only(|window| {
            self.child.prepaint(window, cx);
        });
    }

    fn paint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        _bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        _prepaint: &mut Self::PrepaintState,
        window: &mut Window,
        cx: &mut App,
    ) {
        self.child.paint(window, cx);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_a_field_that_asks_for_it_rings_its_error_over_the_focus() {
        use super::{Notice, Ring, ring_of};

        let error = Some(Notice::Danger);
        assert!(ring_of(true, false, false, error) == Some(Ring::Focus));
        assert!(ring_of(false, false, false, error).is_none());
        assert!(ring_of(true, false, true, error) == Some(Ring::Danger));
        assert!(ring_of(false, false, true, error) == Some(Ring::Danger));
        assert!(ring_of(false, true, true, error) == Some(Ring::Danger));
        assert!(ring_of(true, false, true, None) == Some(Ring::Focus));
        assert!(ring_of(true, false, true, Some(Notice::Warning)) == Some(Ring::Focus));
        assert!(ring_of(true, true, false, None).is_none());
    }

    #[test]
    fn a_refused_value_has_the_danger_frame_and_the_rest_keep_their_tone() {
        use super::{Notice, frame_tone};

        assert!(frame_tone(None, false).is_none());
        assert!(frame_tone(None, true) == Some(Notice::Danger));
        assert!(frame_tone(Some(Notice::Warning), false) == Some(Notice::Warning));
        assert!(frame_tone(Some(Notice::Warning), true) == Some(Notice::Danger));
        assert!(frame_tone(Some(Notice::Danger), false) == Some(Notice::Danger));
    }

    use std::sync::{Arc, Mutex};

    use gpui::{
        AccessibilityFrame, AppContext as _, Bounds, Context, Focusable as _, FrameObserver,
        InteractiveElement as _, IntoElement, Modifiers, ParentElement as _, Pixels, Point, Render,
        Role, Styled as _, TestAppContext, VisualTestContext, Window, div, point,
        prelude::FluentBuilder as _, px,
    };

    use gpui_component::input::{Textarea, TextareaState};

    use super::{
        EditorState, GpuiEditor, GpuiInput, Input, InputContentType, InputState, ReadOnlyEditor,
    };
    use crate::tokens::Heights;

    /// Keeps the latest rendered accessibility frame of the window it observes.
    #[derive(Default)]
    struct FrameCapture(Mutex<Option<AccessibilityFrame>>);

    impl FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    /// Node id, role and accessible name of every node in a frame.
    type ObservedNode = (String, Role, Option<String>);

    struct Field {
        state: gpui::Entity<InputState>,
        named: bool,
    }

    impl Render for Field {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let input = Input::new(&self.state);
            let input = if self.named {
                input.id("cm-field-host").aria_label("Host")
            } else {
                input
            };

            div().size_full().child(input)
        }
    }

    struct FieldPair {
        first: gpui::Entity<InputState>,
        second: gpui::Entity<InputState>,
    }

    impl Render for FieldPair {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div()
                .size_full()
                .flex()
                .flex_col()
                .child(
                    div()
                        .debug_selector(|| "first-field".to_string())
                        .child(Input::new(&self.first)),
                )
                .child(Input::new(&self.second))
        }
    }

    #[gpui::test]
    fn input_rings_after_tab_but_not_after_a_click(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let pair_slot = std::rc::Rc::new(std::cell::RefCell::new(None));
        let (_, visual) = cx.add_window_view({
            let pair_slot = pair_slot.clone();
            move |window, cx| {
                let first = cx.new(|cx| InputState::new(window, cx));
                let second = cx.new(|cx| InputState::new(window, cx));
                let pair = cx.new(|_| FieldPair { first, second });
                pair_slot.replace(Some(pair.clone()));
                gpui_component::Root::new(pair, window, cx)
            }
        });
        visual.run_until_parked();

        let pair = pair_slot.borrow().clone().expect("the fields are built");
        let ring = crate::primitives::FOCUS_RING_SELECTOR;

        let first = visual
            .debug_bounds("first-field")
            .expect("the first field is laid out")
            .center();
        visual.simulate_click(first, Modifiers::default());
        settle_frame(visual);

        let first_focused = visual.update(|window, cx| {
            let state = pair.read(cx).first.clone();
            state.read(cx).focus_handle(cx).is_focused(window)
        });
        assert!(first_focused, "the click focuses the field");
        assert!(
            visual.debug_bounds(ring).is_none(),
            "a clicked field shows no ring"
        );

        visual.simulate_keystrokes("tab");
        settle_frame(visual);

        let second_focused = visual.update(|window, cx| {
            let state = pair.read(cx).second.clone();
            state.read(cx).focus_handle(cx).is_focused(window)
        });
        assert!(second_focused, "Tab moves to the next field");
        assert!(
            visual.debug_bounds(ring).is_some(),
            "a field reached with Tab shows its ring"
        );
    }

    /// Open a window holding one input and observe its frames.
    fn open_field(
        named: bool,
        cx: &mut TestAppContext,
    ) -> (
        Arc<FrameCapture>,
        gpui::Entity<Field>,
        &mut VisualTestContext,
    ) {
        cx.update(gpui_component::init);

        let capture = Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (view, visual) = cx.add_window_view(move |window, cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            let state = cx.new(|cx| InputState::new(window, cx).placeholder("localhost"));
            Field { state, named }
        });
        visual.run_until_parked();

        (capture, view, visual)
    }

    /// Redraw the window so the next frame reflects the latest focus and state.
    fn settle_frame(visual: &mut VisualTestContext) {
        visual.update(|window, _| window.refresh());
        visual.run_until_parked();
    }

    fn render_field(named: bool, cx: &mut TestAppContext) -> Vec<ObservedNode> {
        let (capture, _view, _visual) = open_field(named, cx);

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");

        frame
            .nodes()
            .map(|(_, node)| {
                let accessible = frame.accessibility_node(node);
                let role = accessible.map_or_else(|| node.fallback_role(), |node| node.role());
                let label = accessible
                    .and_then(|node| node.label())
                    .map(ToOwned::to_owned);
                (node.id().to_owned(), role, label)
            })
            .collect()
    }

    #[gpui::test]
    fn id_and_label_reach_the_rendered_input(cx: &mut TestAppContext) {
        let nodes = render_field(true, cx);

        let (_, role, label) = nodes
            .iter()
            .find(|(id, _, _)| id == "cm-field-host")
            .expect("the input is found by the id it was given");

        assert_eq!(*role, Role::TextInput);
        assert_eq!(label.as_deref(), Some("Host"));
    }

    #[gpui::test]
    fn input_without_id_keeps_the_entity_id_and_placeholder_name(cx: &mut TestAppContext) {
        let nodes = render_field(false, cx);

        let (id, _, _) = nodes
            .iter()
            .find(|(_, role, _)| *role == Role::TextInput)
            .expect("the input is rendered");

        assert!(id.starts_with("input-"), "unexpected default id {id}");
        assert!(
            nodes
                .iter()
                .any(|(_, _, label)| label.as_deref() == Some("localhost")),
            "the placeholder is no longer the fallback name: {nodes:?}"
        );
    }

    /// Focusing the input by its id runs the node's accessibility Focus
    /// action first, which moves focus into the inner editor, so the window
    /// then holds the editor's text input handler and text typed through it
    /// lands in the field.
    #[gpui::test]
    fn input_focused_by_id_reaches_the_editor(cx: &mut TestAppContext) {
        let (_capture, view, visual) = open_field(true, cx);

        let focused =
            visual.update(|window, cx| window.focus_observed_element("cm-field-host", cx));
        assert!(focused, "the input frame is focusable by its id");
        settle_frame(visual);

        let has_handler = visual.update(|window, _| window.has_input_handler());
        assert!(
            has_handler,
            "focusing by id installs the editor's input handler"
        );

        let replaced = visual.update(|window, cx| window.replace_input_text("db.example", cx));
        assert!(replaced, "the editor reached by id takes the replaced text");

        let state = visual.update(|_, cx| view.read(cx).state.clone());
        assert_eq!(
            visual.update(|_, cx| state.read(cx).value()).as_ref(),
            "db.example"
        );
    }

    #[gpui::test]
    fn input_value_is_set_by_id_through_the_accessibility_action(cx: &mut TestAppContext) {
        let (_capture, view, visual) = open_field(true, cx);

        let applied = visual.update(|window, cx| {
            window.set_observed_element_value("cm-field-host", "db.example", cx)
        });
        assert!(applied, "the input frame handles the SetValue action");
        settle_frame(visual);

        let state = visual.update(|_, cx| view.read(cx).state.clone());
        assert_eq!(
            visual.update(|_, cx| state.read(cx).value()).as_ref(),
            "db.example"
        );

        let applied =
            visual.update(|window, cx| window.set_observed_element_value("missing", "value", cx));
        assert!(!applied, "an unknown id has no SetValue listener");
    }

    #[gpui::test]
    fn clicking_the_input_center_gives_its_editor_the_input_handler(cx: &mut TestAppContext) {
        let (capture, view, visual) = open_field(true, cx);

        let center = capture
            .0
            .lock()
            .expect("frame capture lock")
            .as_ref()
            .and_then(|frame| {
                frame
                    .nodes()
                    .find(|(_, node)| node.id() == "cm-field-host")
                    .map(|(_, node)| node.bounds().center())
            })
            .expect("the input is found by the id it was given");

        visual.simulate_click(center, Modifiers::none());
        settle_frame(visual);

        let inserted = visual.update(|window, cx| window.insert_input_text("db.example", cx));
        assert!(inserted, "a click at the input center focuses its editor");

        let state = visual.update(|_, cx| view.read(cx).state.clone());
        assert_eq!(
            visual.update(|_, cx| state.read(cx).value()).as_ref(),
            "db.example"
        );
    }

    /// Where the automation server clicks a text input to focus its editor: vertically
    /// centered, a third of the width from the left edge and at most 40 px from it.
    fn text_area_point(bounds: Bounds<Pixels>) -> Point<Pixels> {
        point(
            bounds.origin.x + (bounds.size.width / 3.0).min(px(40.0)),
            bounds.center().y,
        )
    }

    /// An input with a trailing clear button, and optionally a leading icon.
    struct DecoratedField {
        state: gpui::Entity<InputState>,
        width: Pixels,
        leading_icon: bool,
    }

    impl Render for DecoratedField {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let input = GpuiInput::new(&self.state)
                .id("decorated-field")
                .cleanable(true)
                .when(self.leading_icon, |input| {
                    input.prefix(div().size(Heights::ICON_SM))
                });

            div().size_full().child(div().w(self.width).child(input))
        }
    }

    /// Open a window holding one decorated input with text, so its clear button is drawn,
    /// and return the point the automation server clicks.
    fn open_decorated_field(
        width: Pixels,
        leading_icon: bool,
        cx: &mut TestAppContext,
    ) -> (
        gpui::Entity<DecoratedField>,
        Point<Pixels>,
        &mut VisualTestContext,
    ) {
        cx.update(gpui_component::init);

        let capture = Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (view, visual) = cx.add_window_view(move |window, cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            let state = cx.new(|cx| InputState::new(window, cx).default_value("abc"));
            DecoratedField {
                state,
                width,
                leading_icon,
            }
        });
        visual.run_until_parked();

        let bounds = capture
            .0
            .lock()
            .expect("frame capture lock")
            .as_ref()
            .and_then(|frame| {
                frame
                    .nodes()
                    .find(|(_, node)| node.id() == "decorated-field")
                    .map(|(_, node)| node.bounds())
            })
            .expect("the input is found by the id it was given");

        (view, text_area_point(bounds), visual)
    }

    /// Click `target` and type after it, as `focus_element` then `type_text` do.
    fn click_and_type(
        view: &gpui::Entity<DecoratedField>,
        target: Point<Pixels>,
        visual: &mut VisualTestContext,
    ) -> (bool, String) {
        visual.simulate_click(target, Modifiers::none());
        settle_frame(visual);

        let inserted = visual.update(|window, cx| window.insert_input_text("!", cx));
        let state = visual.update(|_, cx| view.read(cx).state.clone());
        let value = visual.update(|_, cx| state.read(cx).value().to_string());
        (inserted, value)
    }

    #[gpui::test]
    fn the_text_area_of_a_narrow_input_with_a_clear_button_focuses_its_editor(
        cx: &mut TestAppContext,
    ) {
        // At this width the bounds center lands on the clear button.
        let (view, target, visual) = open_decorated_field(px(56.0), false, cx);

        let (inserted, value) = click_and_type(&view, target, visual);

        assert!(
            inserted,
            "the click reached the editor, not the clear button"
        );
        assert_eq!(value.len(), 4, "one character was typed into {value:?}");
    }

    #[gpui::test]
    fn the_text_area_of_an_input_with_a_leading_icon_focuses_its_editor(cx: &mut TestAppContext) {
        let (view, target, visual) = open_decorated_field(px(320.0), true, cx);

        let (inserted, value) = click_and_type(&view, target, visual);

        assert!(
            inserted,
            "the click reached the editor, not the leading icon"
        );
        assert_eq!(value.len(), 4, "one character was typed into {value:?}");
    }

    struct BareFields {
        padded: gpui::Entity<InputState>,
        plain: gpui::Entity<InputState>,
        reference: gpui::Entity<InputState>,
    }

    impl Render for BareFields {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div()
                .size_full()
                .flex()
                .flex_col()
                .items_start()
                .child(
                    div().debug_selector(|| "bare-padded".into()).child(
                        Input::new(&self.padded)
                            .appearance(false)
                            .padding(px(0.0), px(2.0))
                            .text_size(crate::tokens::FontSizes::BASE)
                            .line_height(px(18.0)),
                    ),
                )
                .child(
                    div()
                        .debug_selector(|| "bare-plain".into())
                        .child(Input::new(&self.plain).appearance(false)),
                )
                .child(
                    div()
                        .debug_selector(|| "bare-reference".into())
                        .child(GpuiInput::new(&self.reference).appearance(false)),
                )
        }
    }

    #[gpui::test]
    fn a_bare_input_takes_the_padding_and_text_size_of_the_text_it_replaces(
        cx: &mut TestAppContext,
    ) {
        cx.update(gpui_component::init);
        let (_view, visual) = cx.add_window_view(|window, cx| BareFields {
            padded: cx.new(|cx| InputState::new(window, cx).default_value("users")),
            plain: cx.new(|cx| InputState::new(window, cx).default_value("users")),
            reference: cx.new(|cx| InputState::new(window, cx).default_value("users")),
        });
        visual.run_until_parked();

        let padded = visual
            .debug_bounds("bare-padded")
            .expect("the padded input is laid out");
        assert_eq!(
            padded.size.height,
            px(22.0),
            "18 px line plus 2 px above and below"
        );

        let plain = visual
            .debug_bounds("bare-plain")
            .expect("the plain input is laid out");
        let reference = visual
            .debug_bounds("bare-reference")
            .expect("the reference input is laid out");
        assert_eq!(
            plain.size.height, reference.size.height,
            "without the options a bare input keeps gpui-component's height"
        );
    }

    /// The builder chains the read-only editors a host's views use.
    #[derive(Clone, Copy, Debug)]
    enum ReadOnlyLayout {
        /// The audit viewer's event details.
        AuditDetails,
        /// The object browser's decoded preview.
        ObjectPreview,
        /// The query builder's SQL preview.
        QueryPreview,
    }

    const LAYOUTS: [ReadOnlyLayout; 3] = [
        ReadOnlyLayout::AuditDetails,
        ReadOnlyLayout::ObjectPreview,
        ReadOnlyLayout::QueryPreview,
    ];

    /// One code editor, either wrapped in `ReadOnlyEditor` or built as a plain
    /// `Editor::readonly(true)`, or as a plain editable `Editor`.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum EditorKind {
        Wrapped,
        PlainReadOnly,
        Editable,
    }

    struct EditorField {
        state: gpui::Entity<EditorState>,
        layout: ReadOnlyLayout,
        kind: EditorKind,
    }

    impl Render for EditorField {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let state = &self.state;
            let editor = match (self.layout, self.kind) {
                (ReadOnlyLayout::AuditDetails, EditorKind::Wrapped) => ReadOnlyEditor::new(state)
                    .appearance(false)
                    .w_full()
                    .h(px(96.0))
                    .into_any_element(),
                (ReadOnlyLayout::AuditDetails, kind) => GpuiEditor::new(state)
                    .readonly(kind == EditorKind::PlainReadOnly)
                    .appearance(false)
                    .w_full()
                    .h(px(96.0))
                    .into_any_element(),
                (ReadOnlyLayout::ObjectPreview, EditorKind::Wrapped) => ReadOnlyEditor::new(state)
                    .appearance(false)
                    .disabled(false)
                    .w_full()
                    .h_full()
                    .into_any_element(),
                (ReadOnlyLayout::ObjectPreview, kind) => GpuiEditor::new(state)
                    .appearance(false)
                    .readonly(kind == EditorKind::PlainReadOnly)
                    .disabled(false)
                    .w_full()
                    .h_full()
                    .into_any_element(),
                (ReadOnlyLayout::QueryPreview, EditorKind::Wrapped) => ReadOnlyEditor::new(state)
                    .appearance(false)
                    .w_full()
                    .h(px(140.0))
                    .into_any_element(),
                (ReadOnlyLayout::QueryPreview, kind) => GpuiEditor::new(state)
                    .readonly(kind == EditorKind::PlainReadOnly)
                    .appearance(false)
                    .w_full()
                    .h(px(140.0))
                    .into_any_element(),
            };

            div().size_full().flex().flex_col().child(editor)
        }
    }

    /// What a test learns about the editor node of one rendered frame.
    struct ObservedEditor {
        id: String,
        bounds: Bounds<Pixels>,
        read_only: bool,
    }

    /// Open a window holding one code editor and observe its frames.
    fn open_editor(
        layout: ReadOnlyLayout,
        kind: EditorKind,
        cx: &mut TestAppContext,
    ) -> (
        Arc<FrameCapture>,
        gpui::Entity<EditorField>,
        &mut VisualTestContext,
    ) {
        cx.update(gpui_component::init);

        let capture = Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (view, visual) = cx.add_window_view(move |window, cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            let state = cx.new(|cx| EditorState::new(window, cx).default_value("SELECT 1"));
            EditorField {
                state,
                layout,
                kind,
            }
        });
        visual.run_until_parked();

        (capture, view, visual)
    }

    fn observed_editor(capture: &FrameCapture) -> ObservedEditor {
        let guard = capture.0.lock().expect("frame capture lock");
        let frame = guard.as_ref().expect("the window rendered a frame");
        frame
            .nodes()
            .find_map(|(_, node)| {
                let accessible = frame.accessibility_node(node)?;
                (accessible.role() == Role::MultilineTextInput).then(|| ObservedEditor {
                    id: node.id().to_owned(),
                    bounds: node.bounds(),
                    read_only: accessible.is_read_only(),
                })
            })
            .expect("the editor is rendered as a multi-line text input")
    }

    fn editor_value(view: &gpui::Entity<EditorField>, visual: &mut VisualTestContext) -> String {
        let state = visual.update(|_, cx| view.read(cx).state.clone());
        visual.update(|_, cx| state.read(cx).value().to_string())
    }

    #[gpui::test]
    fn read_only_editors_are_reported_read_only_and_refuse_a_new_value(cx: &mut TestAppContext) {
        for layout in LAYOUTS {
            let (capture, view, visual) = open_editor(layout, EditorKind::Wrapped, cx);
            let editor = observed_editor(&capture);
            assert!(editor.read_only, "{layout:?} is not reported read-only");

            let applied = visual.update(|window, cx| {
                window.set_observed_element_value(&editor.id, "DROP TABLE users", cx)
            });
            settle_frame(visual);

            assert!(!applied, "{layout:?} accepted a new value");
            assert_eq!(editor_value(&view, visual), "SELECT 1", "{layout:?}");
            assert!(
                observed_editor(&capture).read_only,
                "{layout:?} after a redraw"
            );
        }
    }

    #[gpui::test]
    fn read_only_editors_keep_the_layout_of_the_plain_editor(cx: &mut TestAppContext) {
        for layout in LAYOUTS {
            let (wrapped, _, _) = open_editor(layout, EditorKind::Wrapped, cx);
            let (plain, _, _) = open_editor(layout, EditorKind::PlainReadOnly, cx);

            let wrapped = observed_editor(&wrapped);
            let plain = observed_editor(&plain);

            assert!(!plain.read_only, "Editor::readonly alone reports nothing");
            assert_eq!(wrapped.bounds, plain.bounds, "{layout:?}");
            assert!(
                wrapped.bounds.size.height > px(0.0),
                "{layout:?} has no height"
            );
        }
    }

    #[gpui::test]
    fn an_editable_editor_still_accepts_a_new_value(cx: &mut TestAppContext) {
        let (capture, view, visual) =
            open_editor(ReadOnlyLayout::QueryPreview, EditorKind::Editable, cx);
        let editor = observed_editor(&capture);
        assert!(!editor.read_only);

        let applied = visual
            .update(|window, cx| window.set_observed_element_value(&editor.id, "SELECT 2", cx));
        settle_frame(visual);

        assert!(applied, "the editable editor handles the SetValue action");
        assert_eq!(editor_value(&view, visual), "SELECT 2");
    }

    #[test]
    fn the_text_weight_defaults_by_frame_and_takes_the_callers_weight() {
        use gpui::FontWeight;

        assert_eq!(super::text_weight(true, None), FontWeight::NORMAL);
        assert_eq!(super::text_weight(false, None), FontWeight::MEDIUM);
        assert_eq!(
            super::text_weight(false, Some(FontWeight::NORMAL)),
            FontWeight::NORMAL
        );
        assert_eq!(
            super::text_weight(true, Some(FontWeight::BOLD)),
            FontWeight::BOLD
        );
    }

    /// An input whose caller passes an optional error, so the caption takes the
    /// id derived from the field's.
    struct ErrorField {
        state: gpui::Entity<InputState>,
        error: Option<&'static str>,
        appearance: bool,
    }

    impl Render for ErrorField {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let input = Input::new(&self.state)
                .id("cm-error-field")
                .appearance(self.appearance)
                .error(self.error.map(gpui::SharedString::from));

            div().w_full().flex().flex_col().child(input)
        }
    }

    fn open_error_field<'a>(
        error: Option<&'static str>,
        appearance: bool,
        cx: &'a mut TestAppContext,
    ) -> (
        Arc<crate::accessibility::FrameCapture>,
        &'a mut VisualTestContext,
    ) {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let (_view, visual) = cx.add_window_view(move |window, cx| ErrorField {
            state: cx.new(|cx| InputState::new(window, cx).placeholder("passphrase")),
            error,
            appearance,
        });
        visual.run_until_parked();

        let capture = crate::accessibility::FrameCapture::observe(visual);

        (capture, visual)
    }

    fn frame_node<'a>(frame: &'a gpui::AccessibilityFrame, id: &str) -> &'a gpui::FrameNode {
        frame
            .nodes()
            .find(|(_, node)| node.id() == id)
            .unwrap_or_else(|| panic!("{id} is laid out"))
            .1
    }

    #[gpui::test]
    fn an_error_draws_a_named_caption_under_the_field(cx: &mut TestAppContext) {
        let (capture, visual) = open_error_field(Some("Passphrases do not match"), true, cx);
        let frame = capture.frame(visual);

        let caption = crate::accessibility::accessibility_node(&frame, "cm-error-field-error")
            .expect("the caption is an accessible node");
        assert_eq!(
            caption.role(),
            Role::Alert,
            "the caption is announced when the error appears"
        );
        assert_eq!(caption.label(), Some("Passphrases do not match"));

        let field = frame_node(&frame, "cm-error-field");
        let caption = frame_node(&frame, "cm-error-field-error");
        assert_eq!(
            caption.bounds().top() - field.bounds().bottom(),
            crate::tokens::Spacing::XXS,
            "the caption sits one helper gap under the field"
        );
    }

    #[gpui::test]
    fn a_bare_field_draws_its_caption_under_the_text_it_edits(cx: &mut TestAppContext) {
        let (capture, visual) = open_error_field(Some("Required"), false, cx);
        let frame = capture.frame(visual);

        let caption = frame_node(&frame, "cm-error-field-error");
        let input = frame
            .nodes()
            .find_map(|(_, node)| {
                let accessible = frame.accessibility_node(node)?;
                (accessible.role() == Role::TextInput).then_some(node)
            })
            .expect("the bare input is drawn");

        assert!(
            caption.bounds().top() > input.bounds().bottom(),
            "the caption sits under the uncovered field"
        );
    }

    /// Two bare fields that fill their row, one of them carrying an error.
    struct WideFields {
        plain: gpui::Entity<InputState>,
        errored: gpui::Entity<InputState>,
    }

    impl Render for WideFields {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div()
                .w(px(320.0))
                .flex()
                .flex_col()
                .child(
                    div().flex().child(
                        Input::new(&self.plain)
                            .id("cm-wide-plain")
                            .appearance(false)
                            .w_full(),
                    ),
                )
                .child(
                    div().flex().child(
                        Input::new(&self.errored)
                            .id("cm-wide-errored")
                            .appearance(false)
                            .w_full()
                            .error(Some("Required")),
                    ),
                )
        }
    }

    #[gpui::test]
    fn an_error_does_not_shrink_a_field_that_fills_its_row(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);
        let capture = Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (_view, visual) = cx.add_window_view(move |window, cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            WideFields {
                plain: cx.new(|cx| InputState::new(window, cx)),
                errored: cx.new(|cx| InputState::new(window, cx)),
            }
        });
        visual.run_until_parked();

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");
        let plain = frame_node(&frame, "cm-wide-plain").bounds().size.width;
        let errored = frame_node(&frame, "cm-wide-errored").bounds().size.width;

        assert_eq!(errored, plain, "the error wrapper fills the row too");
        assert_eq!(plain, px(320.0));
    }

    #[gpui::test]
    fn an_error_leaves_the_field_its_size(cx: &mut TestAppContext) {
        let without_error = {
            let (_capture, visual) = open_error_field(None, true, cx);
            visual
                .debug_bounds("cm-error-field")
                .expect("the field is laid out")
                .size
        };
        let with_error = {
            let (_capture, visual) = open_error_field(Some("Required"), true, cx);
            visual
                .debug_bounds("cm-error-field")
                .expect("the field is laid out")
                .size
        };

        assert_eq!(
            with_error, without_error,
            "the caption sits outside the frame, so the field keeps its size"
        );
    }

    /// A field whose caption is an error or a warning, with or without an icon.
    struct NoticeField {
        state: gpui::Entity<InputState>,
        warning: bool,
        icon: bool,
    }

    impl Render for NoticeField {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            let mut input = Input::new(&self.state).id("cm-notice-field");
            input = if self.warning {
                input.warning(Some("Try again in 30 seconds"))
            } else {
                input.error(Some("Try again in 30 seconds"))
            };
            if self.icon {
                input = input.caption_icon(gpui_component::IconName::TriangleAlert);
            }

            div().w_full().flex().flex_col().child(input)
        }
    }

    fn open_notice_field(
        warning: bool,
        icon: bool,
        cx: &mut TestAppContext,
    ) -> (
        Arc<crate::accessibility::FrameCapture>,
        &mut VisualTestContext,
    ) {
        cx.update(gpui_component::init);
        cx.update(|cx| {
            crate::theme::install(
                crate::brand::Brand::neutral(),
                crate::palette::PaletteMode::Dark,
                crate::density::Density::Default,
                cx,
            );
        });

        let (_view, visual) = cx.add_window_view(move |window, cx| NoticeField {
            state: cx.new(|cx| InputState::new(window, cx)),
            warning,
            icon,
        });
        visual.run_until_parked();
        let capture = crate::accessibility::FrameCapture::observe(visual);

        (capture, visual)
    }

    /// Opens the field and checks the caption's id, role and message; returns
    /// whether the caption drew an icon inside itself.
    fn caption_icon_bounds(
        id: &'static str,
        icon_id: &'static str,
        warning: bool,
        icon: bool,
        cx: &mut TestAppContext,
    ) -> bool {
        let (capture, visual) = open_notice_field(warning, icon, cx);
        let frame = capture.frame(visual);
        let caption = crate::accessibility::accessibility_node(&frame, id)
            .expect("the caption is an accessible node");
        assert_eq!(caption.role(), Role::Alert);
        assert_eq!(caption.label(), Some("Try again in 30 seconds"));
        let field = visual.debug_bounds("cm-notice-field").expect("the field");
        let caption = visual.debug_bounds(id).expect("the caption is laid out");
        assert!(
            caption.top() > field.bottom(),
            "the caption is under the field"
        );
        match visual.debug_bounds(icon_id) {
            Some(icon) => {
                assert!(icon.left() >= caption.left() && icon.right() <= caption.right());
                true
            }
            None => false,
        }
    }

    #[gpui::test]
    fn an_error_caption_with_an_icon_keeps_its_id_and_alert_role(cx: &mut TestAppContext) {
        let (id, icon_id) = ("cm-notice-field-error", "cm-notice-field-error-icon");

        assert!(!caption_icon_bounds(id, icon_id, false, false, cx));
        assert!(caption_icon_bounds(id, icon_id, false, true, cx));
    }

    #[gpui::test]
    fn a_warning_caption_has_its_own_id_and_the_same_alert_role(cx: &mut TestAppContext) {
        let (id, icon_id) = ("cm-notice-field-warning", "cm-notice-field-warning-icon");

        assert!(!caption_icon_bounds(id, icon_id, true, false, cx));
        assert!(caption_icon_bounds(id, icon_id, true, true, cx));
    }

    #[gpui::test]
    fn a_warning_frames_the_field_in_the_warning_color(cx: &mut TestAppContext) {
        use gpui_component::ActiveTheme as _;

        cx.update(gpui_component::init);

        let warning = cx.update(|cx| super::frame_border(Some(super::Notice::Warning), cx));
        let danger = cx.update(|cx| super::frame_border(Some(super::Notice::Danger), cx));
        let plain = cx.update(|cx| super::frame_border(None, cx));

        assert_eq!(warning, cx.update(|cx| cx.theme().warning));
        assert_eq!(danger, cx.update(|cx| cx.theme().danger));
        assert_eq!(plain, cx.update(|cx| cx.theme().border));
    }

    #[gpui::test]
    fn a_field_without_an_error_draws_no_caption(cx: &mut TestAppContext) {
        let (capture, visual) = open_error_field(None, true, cx);

        assert!(visual.debug_bounds("cm-error-field").is_some());
        assert!(visual.debug_bounds("cm-error-field-error").is_none());

        let frame = capture.frame(visual);
        assert!(
            frame
                .nodes()
                .all(|(_, node)| node.id() != "cm-error-field-error"),
            "an errorless field draws no caption"
        );
    }

    #[gpui::test]
    fn an_error_frames_the_field_in_the_danger_color(cx: &mut TestAppContext) {
        use gpui_component::ActiveTheme as _;

        cx.update(gpui_component::init);

        let danger = cx.update(|cx| super::field_border(true, cx));
        let border = cx.update(|cx| super::field_border(false, cx));

        assert_eq!(danger, cx.update(|cx| cx.theme().danger));
        assert_eq!(border, cx.update(|cx| cx.theme().border));
        assert_ne!(danger, border);
    }

    const SECRET: &str = "hunter2-s3cret";

    /// Builds the element under test on every render of a [`LeakProbe`].
    type BuildField = Box<dyn Fn() -> gpui::AnyElement>;

    struct LeakProbe {
        build: BuildField,
    }

    impl Render for LeakProbe {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div().size_full().child((self.build)())
        }
    }

    /// What one rendered frame tells an assistive technology about a field.
    struct Disclosure {
        /// Roles of the nodes that carry text input semantics.
        text_inputs: Vec<Role>,
        /// Synthetic `TextRun` nodes, which carry the text itself.
        text_runs: usize,
        /// Nodes whose complete debug output contains [`SECRET`].
        leaking_nodes: usize,
    }

    /// Render a field holding [`SECRET`] with a frame observer attached and read
    /// the whole AccessKit update of the frame, synthetic nodes included.
    fn disclosure(
        build: impl FnOnce(&mut Window, &mut gpui::App) -> BuildField + 'static,
        cx: &mut TestAppContext,
    ) -> Disclosure {
        cx.update(gpui_component::init);

        let capture = Arc::new(FrameCapture::default());
        let capture_for_window = capture.clone();
        let (_view, visual) = cx.add_window_view(move |window, cx| {
            window.observe_frames(&capture_for_window);
            window.refresh();
            LeakProbe {
                build: build(window, cx),
            }
        });
        visual.run_until_parked();

        let guard = capture.0.lock().expect("frame capture lock");
        let frame = guard.as_ref().expect("the window rendered a frame");
        let nodes = &frame.tree().nodes;

        Disclosure {
            text_inputs: nodes
                .iter()
                .map(|(_, node)| node.role())
                .filter(|role| {
                    matches!(
                        role,
                        Role::TextInput | Role::PasswordInput | Role::MultilineTextInput
                    )
                })
                .collect(),
            text_runs: nodes
                .iter()
                .filter(|(_, node)| node.role() == Role::TextRun)
                .count(),
            leaking_nodes: nodes
                .iter()
                .filter(|(_, node)| format!("{node:?}").contains(SECRET))
                .count(),
        }
    }

    fn input_field(
        configure: impl FnOnce(InputState) -> InputState + 'static,
        decorate: impl Fn(GpuiInput) -> GpuiInput + 'static,
    ) -> impl FnOnce(&mut Window, &mut gpui::App) -> BuildField {
        move |window, cx| {
            let state = cx.new(|cx| configure(InputState::new(window, cx).default_value(SECRET)));
            Box::new(move || decorate(GpuiInput::new(&state)).into_any_element())
        }
    }

    fn textarea_field(redacted: bool) -> impl FnOnce(&mut Window, &mut gpui::App) -> BuildField {
        move |window, cx| {
            let state = cx.new(|cx| TextareaState::new(window, cx).default_value(SECRET));
            Box::new(move || {
                Textarea::new(&state)
                    .redacted(redacted)
                    .h(px(96.0))
                    .into_any_element()
            })
        }
    }

    fn editor_field(redacted: bool) -> impl FnOnce(&mut Window, &mut gpui::App) -> BuildField {
        move |window, cx| {
            let state = cx.new(|cx| EditorState::new(window, cx).default_value(SECRET));
            Box::new(move || {
                GpuiEditor::new(&state)
                    .redacted(redacted)
                    .h(px(96.0))
                    .into_any_element()
            })
        }
    }

    /// The field is one text input of `role`, and neither its nodes nor its
    /// runs carry the value.
    #[track_caller]
    fn assert_value_stays_private(disclosure: &Disclosure, role: Role) {
        assert_eq!(
            disclosure.text_inputs,
            vec![role],
            "exactly one node carries the text input semantics"
        );
        assert_eq!(disclosure.text_runs, 0, "no TextRun node is emitted");
        assert_eq!(
            disclosure.leaking_nodes, 0,
            "no node of the AccessKit update contains the value"
        );
    }

    #[gpui::test]
    fn a_redacted_input_keeps_its_value_out_of_the_accessibility_update(cx: &mut TestAppContext) {
        let seen = disclosure(input_field(|state| state, |input| input.redacted(true)), cx);

        assert_value_stays_private(&seen, Role::TextInput);
    }

    #[gpui::test]
    fn a_masked_input_keeps_its_value_out_of_the_accessibility_update(cx: &mut TestAppContext) {
        let seen = disclosure(input_field(|state| state.masked(true), |input| input), cx);

        assert_value_stays_private(&seen, Role::PasswordInput);
    }

    #[gpui::test]
    fn a_password_input_keeps_its_value_out_of_the_accessibility_update(cx: &mut TestAppContext) {
        let seen = disclosure(
            input_field(
                |state| state.masked(true),
                |input| input.content_type(InputContentType::Password),
            ),
            cx,
        );

        assert_value_stays_private(&seen, Role::PasswordInput);
    }

    /// The input decides what it exposes with
    /// `exposes_accessibility_value(content_type) && !redacted`, which is false
    /// for a password content type whether or not the show-password toggle has
    /// unmasked it. `Input::secret` documents the same: the value never reaches
    /// the tree "even while a show-password toggle draws it in plain text".
    #[gpui::test]
    fn a_revealed_password_input_still_keeps_its_value_private(cx: &mut TestAppContext) {
        let seen = disclosure(
            input_field(
                |state| state.masked(false),
                |input| input.content_type(InputContentType::Password),
            ),
            cx,
        );

        assert_value_stays_private(&seen, Role::PasswordInput);
    }

    #[gpui::test]
    fn a_secret_bolt_input_keeps_its_value_private_while_revealed(cx: &mut TestAppContext) {
        let seen = disclosure(
            |window, cx| {
                let state = cx.new(|cx| {
                    InputState::new(window, cx)
                        .default_value(SECRET)
                        .masked(false)
                });
                Box::new(move || Input::new(&state).secret(true).into_any_element())
            },
            cx,
        );

        assert_value_stays_private(&seen, Role::PasswordInput);
    }

    #[gpui::test]
    fn a_redacted_textarea_keeps_its_value_out_of_the_accessibility_update(
        cx: &mut TestAppContext,
    ) {
        let seen = disclosure(textarea_field(true), cx);

        assert_value_stays_private(&seen, Role::MultilineTextInput);
    }

    #[gpui::test]
    fn a_redacted_editor_keeps_its_value_out_of_the_accessibility_update(cx: &mut TestAppContext) {
        let seen = disclosure(editor_field(true), cx);

        assert_value_stays_private(&seen, Role::MultilineTextInput);
    }

    #[gpui::test]
    fn a_plain_input_exposes_its_value_and_its_runs(cx: &mut TestAppContext) {
        let seen = disclosure(input_field(|state| state, |input| input), cx);

        assert_eq!(seen.text_inputs, vec![Role::TextInput]);
        assert!(seen.text_runs > 0, "the text is exposed as runs");
        assert!(seen.leaking_nodes > 0, "the value is visible to the probe");
    }

    #[gpui::test]
    fn a_plain_textarea_exposes_its_value_and_its_runs(cx: &mut TestAppContext) {
        let seen = disclosure(textarea_field(false), cx);

        assert_eq!(seen.text_inputs, vec![Role::MultilineTextInput]);
        assert!(seen.text_runs > 0, "the text is exposed as runs");
        assert!(seen.leaking_nodes > 0, "the value is visible to the probe");
    }
}
