//! Translated names of environments, rules and tones, shared by the
//! Environments settings page and the Connection Manager.

use dbflux_core::EnvironmentTone;

pub(crate) use dbflux_ui_base::environment_gate::{environment_name, rule_hint, rule_label};

pub(crate) fn tone_label(tone: EnvironmentTone) -> String {
    match tone {
        EnvironmentTone::Neutral => dbflux_i18n::t!("components.environment_tone.neutral"),
        EnvironmentTone::Info => dbflux_i18n::t!("components.environment_tone.info"),
        EnvironmentTone::Success => dbflux_i18n::t!("components.environment_tone.success"),
        EnvironmentTone::Warning => dbflux_i18n::t!("components.environment_tone.warning"),
        EnvironmentTone::Danger => dbflux_i18n::t!("components.environment_tone.danger"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_components::primitives::environment_definition_tag_text;
    use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef, EnvironmentRule};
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
    fn every_rule_has_a_hint_in_every_locale_and_the_approved_english_copy() {
        for locale in ["en", "es", "ko", "pt_BR", "zh_Hans"] {
            for rule in EnvironmentRule::ALL {
                let key = format!("components.environment_rule_hint.{}", rule.as_str());
                let value = dbflux_i18n::t!(&key, locale = locale);
                assert!(
                    !value.is_empty() && value != key,
                    "{key} is missing for {locale}"
                );
            }
        }
        let hints: Vec<String> = EnvironmentRule::ALL.into_iter().map(rule_hint).collect();
        assert_eq!(
            hints,
            [
                "no extra gate",
                "warns, then runs",
                "type the connection name",
                "waits for a person",
                "plain writes still run",
                "reads only",
            ]
        );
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
        assert_eq!(environment_definition_tag_text(custom), "QA");

        let production = catalog
            .definition(EnvironmentRef::BuiltIn(ConnectionEnvironment::Production))
            .expect("built-in");
        assert_eq!(environment_name(production), "Production");
        assert_eq!(environment_definition_tag_text(production), "Prod");
    }
}
