//! Product-side default icons over bolt's generic [`BannerBlock`].
//!
//! The generic banner primitive lives in `bolt`; the icon catalog is a
//! product asset (see `bolt::icon`), so the variant-to-glyph mapping and the
//! default-icon behavior stay here.

use gpui::prelude::*;
use gpui::{App, SharedString, Window};

use crate::icons::AppIcon;

// The generic banner moved to `bolt`; re-exported at this path so call sites
// keep compiling.
pub use bolt::primitives::{BannerVariant, BodySegment, TitleLook};

/// Icon shown when the caller does not supply one.
fn default_icon(variant: BannerVariant) -> AppIcon {
    match variant {
        BannerVariant::Info => AppIcon::Info,
        BannerVariant::Success => AppIcon::CircleCheck,
        BannerVariant::Warning | BannerVariant::Danger => AppIcon::TriangleAlert,
    }
}

/// A stateless notification banner, with the product's default leading icon
/// per variant. See `bolt::primitives::BannerBlock` for the generic primitive.
#[derive(IntoElement)]
pub struct BannerBlock(bolt::primitives::BannerBlock);

impl BannerBlock {
    pub fn new(variant: BannerVariant, title: impl Into<SharedString>) -> Self {
        Self(bolt::primitives::BannerBlock::new(variant, title).default_icon(default_icon(variant)))
    }

    /// Sets the element id (and debug selector), so tests and automation find
    /// the banner by name.
    pub fn id(mut self, id: impl Into<gpui::ElementId>) -> Self {
        self.0 = self.0.id(id);
        self
    }

    /// Replace the default glyph, keeping the variant's own icon colour.
    pub fn default_icon(mut self, icon: AppIcon) -> Self {
        self.0 = self.0.default_icon(icon);
        self
    }

    /// Draws the banner in `accent` instead of the variant's color.
    pub fn with_accent(mut self, accent: gpui::Hsla) -> Self {
        self.0 = self.0.with_accent(accent);
        self
    }

    /// Makes a banner of two lines compact, with its icon and actions in the
    /// middle of its height.
    pub fn centred(mut self) -> Self {
        self.0 = self.0.centred();
        self
    }

    /// Replaces how the title is set.
    pub fn title_look(mut self, look: TitleLook) -> Self {
        self.0 = self.0.title_look(look);
        self
    }

    /// An element drawn right after the title, such as a "?".
    pub fn with_title_adornment(mut self, adornment: impl IntoElement) -> Self {
        self.0 = self.0.with_title_adornment(adornment);
        self
    }

    /// Replace the default leading icon.
    pub fn with_icon(mut self, icon: impl IntoElement) -> Self {
        self.0 = self.0.with_icon(icon);
        self
    }

    /// Add a secondary descriptive line below the title.
    pub fn with_body(mut self, text: impl Into<SharedString>) -> Self {
        self.0 = self.0.with_body(text);
        self
    }

    /// Add a body made of plain and code segments; code spans use the mono
    /// font (see `BodySegment::split_code`).
    pub fn with_body_segments(mut self, segments: impl IntoIterator<Item = BodySegment>) -> Self {
        self.0 = self.0.with_body_segments(segments);
        self
    }

    /// Add a monospace pre-formatted block (e.g. error details, stack trace).
    pub fn with_pre(mut self, text: impl Into<SharedString>) -> Self {
        self.0 = self.0.with_pre(text);
        self
    }

    /// Attach a trailing slot for action buttons.
    pub fn with_actions(mut self, actions: impl IntoElement) -> Self {
        self.0 = self.0.with_actions(actions);
        self
    }
}

impl RenderOnce for BannerBlock {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        self.0.render(window, cx)
    }
}
