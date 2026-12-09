//! Translated names of environments, rules and tones, shared by the
//! Environments settings page and the Connection Manager.

use dbflux_components::primitives::{BadgeTone, environment_label, environment_short_label};
use dbflux_core::{EnvironmentDefinition, EnvironmentRef, EnvironmentRule, EnvironmentTone};

pub(crate) fn rule_label(rule: EnvironmentRule) -> String {
    match rule {
        EnvironmentRule::None => dbflux_i18n::t!("components.environment_rule.none"),
        EnvironmentRule::WarnOnly => dbflux_i18n::t!("components.environment_rule.warn_only"),
        EnvironmentRule::TypedConfirmation => {
            dbflux_i18n::t!("components.environment_rule.typed_confirmation")
        }
        EnvironmentRule::RequireApproval => {
            dbflux_i18n::t!("components.environment_rule.require_approval")
        }
        EnvironmentRule::BlockDestructive => {
            dbflux_i18n::t!("components.environment_rule.block_destructive")
        }
        EnvironmentRule::ReadOnly => dbflux_i18n::t!("components.environment_rule.read_only"),
    }
}

pub(crate) fn tone_label(tone: EnvironmentTone) -> String {
    match tone {
        EnvironmentTone::Neutral => dbflux_i18n::t!("components.environment_tone.neutral"),
        EnvironmentTone::Info => dbflux_i18n::t!("components.environment_tone.info"),
        EnvironmentTone::Success => dbflux_i18n::t!("components.environment_tone.success"),
        EnvironmentTone::Warning => dbflux_i18n::t!("components.environment_tone.warning"),
        EnvironmentTone::Danger => dbflux_i18n::t!("components.environment_tone.danger"),
    }
}

pub(crate) fn badge_tone(tone: EnvironmentTone) -> BadgeTone {
    match tone {
        EnvironmentTone::Neutral => BadgeTone::Neutral,
        EnvironmentTone::Info => BadgeTone::Info,
        EnvironmentTone::Success => BadgeTone::Success,
        EnvironmentTone::Warning => BadgeTone::Warning,
        EnvironmentTone::Danger => BadgeTone::Danger,
    }
}

/// Full name of an environment: the translated label of a built-in one, the
/// user's name for a custom one.
pub(crate) fn environment_name(definition: &EnvironmentDefinition) -> String {
    match definition.reference {
        EnvironmentRef::BuiltIn(environment) => environment_label(environment),
        EnvironmentRef::Custom(_) => definition.name.clone().unwrap_or_default(),
    }
}

/// Short tag text of an environment (PROD, DEV, or the custom name; the tag
/// draws it upper-cased).
pub(crate) fn environment_tag_text(definition: &EnvironmentDefinition) -> String {
    match definition.reference {
        EnvironmentRef::BuiltIn(environment) => environment_short_label(environment),
        EnvironmentRef::Custom(_) => definition.name.clone().unwrap_or_default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog};
    use uuid::Uuid;

    #[test]
    fn every_rule_and_tone_has_a_translation_in_every_locale() {
        for locale in ["en", "es", "ko", "pt_BR", "zh_Hans"] {
            for rule in EnvironmentRule::ALL {
                let key = format!("components.environment_rule.{}", rule.as_str());
                let value = dbflux_i18n::t!(&key, locale = locale);
                assert!(
                    !value.is_empty() && value != key,
                    "{key} is missing for {locale}"
                );
            }
            for tone in EnvironmentTone::ALL {
                let key = format!("components.environment_tone.{}", tone.as_str());
                let value = dbflux_i18n::t!(&key, locale = locale);
                assert!(
                    !value.is_empty() && value != key,
                    "{key} is missing for {locale}"
                );
            }
        }
    }

    #[test]
    fn rule_labels_match_the_approved_copy() {
        assert_eq!(rule_label(EnvironmentRule::None), "No rule");
        assert_eq!(rule_label(EnvironmentRule::WarnOnly), "Warn only");
        assert_eq!(
            rule_label(EnvironmentRule::TypedConfirmation),
            "Require typed confirmation"
        );
        assert_eq!(
            rule_label(EnvironmentRule::RequireApproval),
            "Require approval"
        );
        assert_eq!(
            rule_label(EnvironmentRule::BlockDestructive),
            "Block destructive operations"
        );
        assert_eq!(rule_label(EnvironmentRule::ReadOnly), "Read-only");
    }

    #[test]
    fn a_custom_environment_is_named_and_tagged_by_its_own_name() {
        let id = Uuid::new_v4();
        let mut catalog = EnvironmentCatalog::default();
        catalog.upsert_custom(
            id,
            "QA".to_string(),
            EnvironmentTone::Success,
            EnvironmentRule::None,
        );

        let custom = catalog
            .definition(EnvironmentRef::Custom(id))
            .expect("custom");
        assert_eq!(environment_name(custom), "QA");
        assert_eq!(environment_tag_text(custom), "QA");

        let production = catalog
            .definition(EnvironmentRef::BuiltIn(ConnectionEnvironment::Production))
            .expect("built-in");
        assert_eq!(environment_name(production), "Production");
        assert_eq!(environment_tag_text(production), "Prod");
    }
}
