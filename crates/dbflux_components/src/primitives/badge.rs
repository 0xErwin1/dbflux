//! Connection-environment extensions over bolt's generic [`Badge`].
//!
//! The generic badge primitive lives in `bolt`; the environment semantics —
//! the `ConnectionEnvironment` type and the translated labels — are product
//! concerns and stay here.

use dbflux_core::{ConnectionEnvironment, EnvironmentDefinition, EnvironmentRef, EnvironmentTone};
use gpui::prelude::*;
use gpui::{App, FontWeight, SharedString, Window, div};
use gpui_component::ActiveTheme;

use crate::tokens::{ChamferCut, Feedback};
use bolt::primitives::Chamfer;

// The generic badge moved to `bolt`; re-exported at this path so call sites
// keep compiling.
pub use bolt::primitives::{Badge, BadgeTone};

/// Tone of a connection environment: Production reads as danger, Staging
/// as warning and Development as info.
pub fn environment_badge_tone(environment: ConnectionEnvironment) -> BadgeTone {
    match environment {
        ConnectionEnvironment::Production => BadgeTone::Danger,
        ConnectionEnvironment::Staging => BadgeTone::Warning,
        ConnectionEnvironment::Development => BadgeTone::Info,
    }
}

/// Badge tone of an environment tone. Total: custom environments are limited
/// to the design-system tones.
pub fn environment_tone_badge(tone: EnvironmentTone) -> BadgeTone {
    match tone {
        EnvironmentTone::Neutral => BadgeTone::Neutral,
        EnvironmentTone::Info => BadgeTone::Info,
        EnvironmentTone::Success => BadgeTone::Success,
        EnvironmentTone::Warning => BadgeTone::Warning,
        EnvironmentTone::Danger => BadgeTone::Danger,
    }
}

/// Tag text of an environment definition: the short label of a built-in
/// environment (PROD, STAGING, DEV) or the name of a custom one. The tag draws
/// it upper-cased.
pub fn environment_definition_tag_text(definition: &EnvironmentDefinition) -> String {
    match definition.reference {
        EnvironmentRef::BuiltIn(environment) => environment_short_label(environment),
        EnvironmentRef::Custom(_) => definition.name.clone().unwrap_or_default(),
    }
}

/// Environment tag (PROD, STAGING, ...) shown next to a connection name.
///
/// Bold 10 px caps on a 4 px chamfer; Danger by default, the tone used for
/// production.
#[derive(IntoElement, Clone)]
pub struct EnvTag {
    tone: BadgeTone,
    label: SharedString,
}

impl EnvTag {
    pub fn new(label: impl Into<SharedString>) -> Self {
        Self {
            tone: BadgeTone::Danger,
            label: label.into(),
        }
    }

    /// The tag of a connection environment: its short label (PROD, STAGING,
    /// DEV) in the environment's tone.
    pub fn for_environment(environment: ConnectionEnvironment) -> Self {
        Self::new(environment_short_label(environment)).tone(environment_badge_tone(environment))
    }

    /// The tag of any environment, built-in or custom, in the definition's tone.
    pub fn for_definition(definition: &EnvironmentDefinition) -> Self {
        Self::new(environment_definition_tag_text(definition))
            .tone(environment_tone_badge(definition.tone))
    }

    pub fn tone(mut self, tone: BadgeTone) -> Self {
        self.tone = tone;
        self
    }

    /// Fill behind the label: a wash of the tone's text colour at the tag
    /// alpha, so the light theme derives it from the light text colour.
    pub fn fill_color(&self, theme: &gpui_component::Theme) -> gpui::Hsla {
        self.tone.fill(theme, Feedback::ENV_TAG_FILL_ALPHA)
    }
}

/// Short tag text of a connection environment (PROD, STAGING, DEV).
pub fn environment_short_label(environment: ConnectionEnvironment) -> String {
    match environment {
        ConnectionEnvironment::Production => dbflux_i18n::t!("components.env_tag.production"),
        ConnectionEnvironment::Staging => dbflux_i18n::t!("components.env_tag.staging"),
        ConnectionEnvironment::Development => dbflux_i18n::t!("components.env_tag.development"),
    }
}

/// Full name of a connection environment (Production, Staging, Development).
pub fn environment_label(environment: ConnectionEnvironment) -> String {
    match environment {
        ConnectionEnvironment::Production => dbflux_i18n::t!("components.environment.production"),
        ConnectionEnvironment::Staging => dbflux_i18n::t!("components.environment.staging"),
        ConnectionEnvironment::Development => {
            dbflux_i18n::t!("components.environment.development")
        }
    }
}

impl RenderOnce for EnvTag {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = cx.theme();
        let fill = self.fill_color(theme);
        let text_color = self.tone.text_color(theme);
        let label: SharedString = self.label.to_uppercase().into();

        div()
            .relative()
            .flex()
            .flex_shrink_0()
            .items_center()
            .px(Feedback::ENV_TAG_PADDING_X)
            .py(Feedback::ENV_TAG_PADDING_Y)
            .child(Chamfer::new(ChamferCut::KEYCAP).fill(fill))
            .child(
                div()
                    .whitespace_nowrap()
                    .text_size(Feedback::ENV_TAG_FONT)
                    .font_weight(FontWeight::BOLD)
                    .letter_spacing(
                        Feedback::ENV_TAG_FONT.to_pixels(window.rem_size())
                            * Feedback::ENV_TAG_TRACKING_EM,
                    )
                    .text_color(text_color)
                    .child(label),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn environments_map_to_their_tones() {
        assert_eq!(
            environment_badge_tone(ConnectionEnvironment::Production),
            BadgeTone::Danger
        );
        assert_eq!(
            environment_badge_tone(ConnectionEnvironment::Staging),
            BadgeTone::Warning
        );
        assert_eq!(
            environment_badge_tone(ConnectionEnvironment::Development),
            BadgeTone::Info
        );
        assert_eq!(
            EnvTag::for_environment(ConnectionEnvironment::Staging).tone,
            BadgeTone::Warning
        );
    }

    fn custom(name: &str, tone: EnvironmentTone) -> EnvironmentDefinition {
        EnvironmentDefinition {
            reference: EnvironmentRef::Custom(uuid::Uuid::nil()),
            name: Some(name.to_string()),
            tone,
            rule: dbflux_core::EnvironmentRule::None,
        }
    }

    #[test]
    fn built_in_definitions_show_their_short_label_and_tone() {
        let catalog = dbflux_core::EnvironmentCatalog::default();

        for environment in ConnectionEnvironment::ALL {
            let definition = catalog
                .definition(EnvironmentRef::BuiltIn(environment))
                .expect("built-in definition");
            let tag = EnvTag::for_definition(definition);

            assert_eq!(tag.label, environment_short_label(environment));
            assert_eq!(tag.tone, environment_badge_tone(environment));
        }
    }

    #[test]
    fn custom_definitions_show_their_name_in_their_tone() {
        for tone in EnvironmentTone::ALL {
            let tag = EnvTag::for_definition(&custom("qa-eu", tone));

            assert_eq!(tag.label, "qa-eu");
            assert_eq!(tag.tone, environment_tone_badge(tone));
        }
        assert_eq!(
            environment_tone_badge(EnvironmentTone::Neutral),
            BadgeTone::Neutral
        );
        assert_eq!(
            environment_tone_badge(EnvironmentTone::Success),
            BadgeTone::Success
        );
    }

    #[test]
    fn the_fill_is_the_text_colour_at_the_tag_alpha_in_both_themes() {
        for dark in [true, false] {
            let theme = gpui_component::Theme {
                mode: if dark {
                    gpui_component::ThemeMode::Dark
                } else {
                    gpui_component::ThemeMode::Light
                },
                ..Default::default()
            };

            for tone in [
                EnvironmentTone::Info,
                EnvironmentTone::Warning,
                EnvironmentTone::Danger,
            ] {
                let tag = EnvTag::for_definition(&custom("x", tone));
                let text = tag.tone.text_color(&theme);

                assert_eq!(
                    tag.fill_color(&theme),
                    text.opacity(Feedback::ENV_TAG_FILL_ALPHA)
                );
            }
        }
    }

    #[test]
    fn env_tag_defaults_to_danger() {
        assert_eq!(EnvTag::new("prod").tone, BadgeTone::Danger);
        assert_eq!(
            EnvTag::new("staging").tone(BadgeTone::Warning).tone,
            BadgeTone::Warning
        );
    }
}
