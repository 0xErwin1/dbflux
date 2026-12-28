//! `BannerBlock` — an inline status banner: a kind-colored edge stripe and
//! icon on a lightly tinted field, with optional body, pre-block and actions.
//!
//! Colors are sourced entirely from `BannerColors` — no hardcoded hex values.

use gpui::prelude::*;
use gpui::{
    AnyElement, App, Div, ElementId, Font, FontWeight, Hsla, SharedString, StyledText, TextRun,
    Window, div, relative,
};
use gpui_component::ActiveTheme;

use crate::icon::IconSource;
use crate::primitives::{Chamfer, Icon};
use crate::semantic::BannerColors as SemBannerColors;
use crate::tokens::{ChamferCut, ChromeColors, Feedback, FontSizes, Spacing};

/// Semantic variant controlling banner colors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BannerVariant {
    Info,
    Success,
    Warning,
    Danger,
}

impl BannerVariant {
    /// Stripe and icon color.
    fn accent(self, cx: &App) -> Hsla {
        let banners = SemBannerColors::for_current(cx);
        match self {
            Self::Info => banners.info_fg,
            Self::Success => banners.success_fg,
            Self::Warning => banners.warning_fg,
            Self::Danger => banners.error_fg,
        }
    }
}

/// One run of a banner body: plain text, or a code span the banner sets in
/// the editor (monospace) font.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BodySegment {
    text: SharedString,
    code: bool,
}

impl BodySegment {
    pub fn plain(text: impl Into<SharedString>) -> Self {
        Self {
            text: text.into(),
            code: false,
        }
    }

    pub fn code(text: impl Into<SharedString>) -> Self {
        Self {
            text: text.into(),
            code: true,
        }
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn is_code(&self) -> bool {
        self.code
    }

    /// Cuts `text` around every occurrence of `code`, marking each occurrence
    /// as a code span. An empty `code` marks nothing.
    pub fn split_code(text: &str, code: &str) -> Vec<Self> {
        let mut segments = Vec::new();
        let mut rest = text;
        while !code.is_empty() {
            let Some(at) = rest.find(code) else { break };
            if at > 0 {
                segments.push(Self::plain(rest[..at].to_string()));
            }
            segments.push(Self::code(code.to_string()));
            rest = &rest[at + code.len()..];
        }
        if !rest.is_empty() {
            segments.push(Self::plain(rest.to_string()));
        }
        segments
    }
}

/// How the title is set.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub enum TitleLook {
    /// Semibold and strong over a body, plain on a single line.
    #[default]
    Plain,
    /// Semibold and strong on any number of lines.
    Strong,
    /// Semibold in the variant color.
    Accent,
}

/// Whether the title is semibold, and its color.
fn title_style(
    look: TitleLook,
    multiline: bool,
    [text, strong, accent]: [Hsla; 3],
    accent_reads_badly: bool,
) -> (bool, Hsla) {
    match look {
        TitleLook::Plain if multiline => (true, strong),
        TitleLook::Plain => (false, text),
        TitleLook::Strong => (true, strong),
        TitleLook::Accent if accent_reads_badly => (true, strong),
        TitleLook::Accent => (true, accent),
    }
}

enum Body {
    Plain(SharedString),
    Segments(Vec<BodySegment>),
}

/// The body text and the style runs that set code spans in `mono_family`.
fn segment_runs(
    segments: &[BodySegment],
    base: &Font,
    mono_family: &SharedString,
    color: Hsla,
) -> (SharedString, Vec<TextRun>) {
    let mut mono = base.clone();
    mono.family = mono_family.clone();
    let text: String = segments.iter().map(|segment| segment.text()).collect();
    let runs = segments
        .iter()
        .filter(|segment| !segment.text().is_empty())
        .map(|segment| TextRun {
            len: segment.text().len(),
            font: if segment.is_code() {
                mono.clone()
            } else {
                base.clone()
            },
            color,
            background_color: None,
            underline: None,
            strikethrough: None,
        })
        .collect();
    (text.into(), runs)
}

/// A stateless notification banner with leading icon, title, optional body,
/// optional monospace pre-block, and optional trailing action slot.
///
/// Icons are a product asset (see `bolt::icon`): the generic primitive renders
/// whatever `default_icon` the product supplies, and a caller-provided
/// `with_icon` element replaces it. Without either, no leading icon renders.
///
/// The field is the variant color at `Feedback::BANNER_FILL_ALPHA` with a
/// `Feedback::BANNER_STRIPE` stripe on the left edge, on an 8 px chamfer. Text
/// stays in the body color; only the stripe and icon carry the variant.
#[derive(IntoElement)]
pub struct BannerBlock {
    variant: BannerVariant,
    icon: Option<AnyElement>,
    fallback_icon: Option<IconSource>,
    title: SharedString,
    body: Option<Body>,
    pre_block: Option<SharedString>,
    actions: Option<AnyElement>,
    id: Option<ElementId>,
    accent: Option<Hsla>,
    title_adornment: Option<AnyElement>,
    title_look: TitleLook,
    centred: bool,
}

impl BannerBlock {
    pub fn new(variant: BannerVariant, title: impl Into<SharedString>) -> Self {
        Self {
            variant,
            icon: None,
            fallback_icon: None,
            title: title.into(),
            body: None,
            pre_block: None,
            actions: None,
            id: None,
            accent: None,
            title_adornment: None,
            title_look: TitleLook::Plain,
            centred: false,
        }
    }

    /// Sets the element id (and debug selector), so tests and automation
    /// find the banner by name.
    pub fn id(mut self, id: impl Into<ElementId>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Draws the stripe, wash and default icon in `accent` instead of the
    /// variant's color.
    pub fn with_accent(mut self, accent: Hsla) -> Self {
        self.accent = Some(accent);
        self
    }

    /// Makes a banner of two lines compact, with its icon and actions in the
    /// middle of its height.
    pub fn centred(mut self) -> Self {
        self.centred = true;
        self
    }

    /// Replaces how the title is set.
    pub fn title_look(mut self, look: TitleLook) -> Self {
        self.title_look = look;
        self
    }

    /// An element drawn right after the title, such as a "?".
    pub fn with_title_adornment(mut self, adornment: impl IntoElement) -> Self {
        self.title_adornment = Some(adornment.into_any_element());
        self
    }

    fn accent_color(&self, cx: &App) -> Hsla {
        self.accent.unwrap_or_else(|| self.variant.accent(cx))
    }

    /// The leading icon shown when the caller does not supply one with
    /// [`Self::with_icon`]. It renders in the variant color; the icon itself
    /// comes from the product's catalog.
    pub fn default_icon(mut self, icon: impl Into<IconSource>) -> Self {
        self.fallback_icon = Some(icon.into());
        self
    }

    /// Replace the default leading icon.
    pub fn with_icon(mut self, icon: impl IntoElement) -> Self {
        self.icon = Some(icon.into_any_element());
        self
    }

    /// Add a secondary descriptive line below the title.
    pub fn with_body(mut self, text: impl Into<SharedString>) -> Self {
        self.body = Some(Body::Plain(text.into()));
        self
    }

    /// Like [`Self::with_body`], with code spans set in the editor font.
    /// Replaces any body set before it.
    pub fn with_body_segments(mut self, segments: impl IntoIterator<Item = BodySegment>) -> Self {
        self.body = Some(Body::Segments(segments.into_iter().collect()));
        self
    }

    /// Add a monospace pre-formatted block (e.g. error details, stack trace).
    pub fn with_pre(mut self, text: impl Into<SharedString>) -> Self {
        self.pre_block = Some(text.into());
        self
    }

    /// Attach a trailing slot for action buttons.
    pub fn with_actions(mut self, actions: impl IntoElement) -> Self {
        self.actions = Some(actions.into_any_element());
        self
    }
}

/// The title, with the adornment right after it.
fn with_adornment(title: Div, text: SharedString, adornment: Option<AnyElement>) -> Div {
    let Some(adornment) = adornment else {
        return title.child(text);
    };

    title
        .flex()
        .items_center()
        .gap(Spacing::SM)
        // It wraps before the adornment, which keeps its size.
        .child(div().min_w_0().child(text))
        // Out of the row's height, so the banner does not grow.
        .child(
            div()
                .flex_shrink_0()
                .h_0()
                .flex()
                .items_center()
                .child(adornment),
        )
}

impl RenderOnce for BannerBlock {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let accent = self.accent_color(cx);
        let theme = cx.theme();
        let text_color = theme.foreground;
        let title_color = ChromeColors::strong(theme);
        let field = accent.opacity(Feedback::BANNER_FILL_ALPHA);
        let pre_field = theme.background;

        let is_multiline = self.body.is_some() || self.pre_block.is_some();
        let (semibold, title_color) = title_style(
            self.title_look,
            is_multiline,
            [text_color, title_color, accent],
            // Amber words on the light field do not read.
            self.variant == BannerVariant::Warning && !theme.mode.is_dark(),
        );

        let leading_icon = match (self.icon, self.fallback_icon) {
            (Some(icon), _) => Some(icon),
            (None, Some(fallback)) => Some(
                Icon::new(fallback)
                    .size(Feedback::BANNER_ICON)
                    .color(accent)
                    .into_any_element(),
            ),
            (None, None) => None,
        };

        // `flex_1 + min_w_0` on every flex item in the chain lets the title
        // and body wrap to the banner's width instead of overflowing on long
        // error messages.
        let centred = self.centred;
        let content = div()
            .flex_1()
            .min_w_0()
            .flex()
            .flex_col()
            .gap(Spacing::XXS)
            .child(
                div()
                    .text_size(FontSizes::BASE)
                    .when(centred, |el| el.line_height(relative(1.15)))
                    .text_color(title_color)
                    .when(semibold, |el| el.font_weight(FontWeight::SEMIBOLD))
                    .map(|el| with_adornment(el, self.title, self.title_adornment)),
            )
            .when_some(self.body, |el, body| {
                let body = match body {
                    Body::Plain(text) => div().child(text),
                    Body::Segments(segments) => {
                        let (text, runs) = segment_runs(
                            &segments,
                            &window.text_style().font(),
                            &crate::fonts::editor_family(cx),
                            text_color,
                        );
                        div().child(StyledText::new(text).with_runs(runs))
                    }
                };
                el.child(
                    body.text_size(FontSizes::BASE)
                        .when(centred, |el| el.line_height(relative(1.45)))
                        .text_color(text_color),
                )
            })
            .when_some(self.pre_block, |el, pre| {
                el.child(
                    div()
                        .px(Spacing::SM)
                        .py(Spacing::XS)
                        .bg(pre_field)
                        .font_family(crate::fonts::editor_family(cx))
                        .text_size(FontSizes::XS)
                        .text_color(text_color)
                        .child(pre),
                )
            });

        let banner = div()
            .relative()
            .flex()
            .w_full()
            .min_w_0()
            .when(is_multiline && !centred, |el| el.items_start())
            .when(!is_multiline || centred, |el| el.items_center())
            .gap(Feedback::BANNER_GAP)
            .py(Feedback::BANNER_PADDING_Y)
            .px(Feedback::BANNER_PADDING_X)
            .child(
                Chamfer::new(ChamferCut::INPUT)
                    .fill(field)
                    .left_edge(accent, Feedback::BANNER_STRIPE),
            )
            .when_some(leading_icon, |el, icon| {
                el.child(div().flex_shrink_0().flex().items_center().child(icon))
            })
            .child(content)
            .when_some(self.actions, |el, actions| {
                el.child(div().flex_shrink_0().child(actions))
            });

        crate::selector::with_optional_id(banner, self.id)
    }
}

#[cfg(test)]
mod tests;
