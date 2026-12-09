use uuid::Uuid;

use super::*;
use crate::ExecutionClassification as Class;

const MUTATIONS: [Class; 5] = [
    Class::Write,
    Class::Destructive,
    Class::AdminSafe,
    Class::Admin,
    Class::AdminDestructive,
];

const READS: [Class; 2] = [Class::Metadata, Class::Read];

#[test]
fn reads_are_allowed_under_every_rule() {
    for rule in EnvironmentRule::ALL {
        for classification in READS {
            assert_eq!(
                rule.decide(classification),
                EnvironmentDecision::Allow,
                "{rule:?} on {classification:?}"
            );
        }
    }
}

#[test]
fn no_rule_allows_every_mutation() {
    for classification in MUTATIONS {
        assert_eq!(
            EnvironmentRule::None.decide(classification),
            EnvironmentDecision::Allow
        );
    }
}

#[test]
fn gating_rules_apply_to_every_mutation() {
    let expectations = [
        (EnvironmentRule::WarnOnly, EnvironmentDecision::Warn),
        (
            EnvironmentRule::TypedConfirmation,
            EnvironmentDecision::ConfirmTyped,
        ),
        (
            EnvironmentRule::RequireApproval,
            EnvironmentDecision::RequireApproval,
        ),
        (
            EnvironmentRule::ReadOnly,
            EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly),
        ),
    ];

    for (rule, expected) in expectations {
        for classification in MUTATIONS {
            assert_eq!(
                rule.decide(classification),
                expected,
                "{rule:?} on {classification:?}"
            );
        }
    }
}

#[test]
fn block_destructive_refuses_only_destructive_and_risky_admin() {
    let blocked = EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked);
    let rule = EnvironmentRule::BlockDestructive;

    assert_eq!(rule.decide(Class::Write), EnvironmentDecision::Allow);
    assert_eq!(rule.decide(Class::AdminSafe), EnvironmentDecision::Allow);
    assert_eq!(rule.decide(Class::Destructive), blocked);
    assert_eq!(rule.decide(Class::Admin), blocked);
    assert_eq!(rule.decide(Class::AdminDestructive), blocked);
}

#[test]
fn profile_override_can_tighten_but_never_loosen() {
    assert_eq!(
        decide_environment_rule(
            EnvironmentRule::WarnOnly,
            Some(EnvironmentRule::ReadOnly),
            Class::Write
        ),
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly)
    );
    assert_eq!(
        decide_environment_rule(
            EnvironmentRule::ReadOnly,
            Some(EnvironmentRule::None),
            Class::Write
        ),
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly)
    );
}

#[test]
fn override_combines_per_classification_not_by_rule_name() {
    // BlockDestructive lets plain writes through, so an approval environment
    // keeps gating them even when the profile asks to block destructive work.
    assert_eq!(
        decide_environment_rule(
            EnvironmentRule::RequireApproval,
            Some(EnvironmentRule::BlockDestructive),
            Class::Write
        ),
        EnvironmentDecision::RequireApproval
    );
    assert_eq!(
        decide_environment_rule(
            EnvironmentRule::RequireApproval,
            Some(EnvironmentRule::BlockDestructive),
            Class::Destructive
        ),
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked)
    );
}

#[test]
fn default_catalog_keeps_current_behavior() {
    let catalog = EnvironmentCatalog::default();

    assert_eq!(catalog.definitions().len(), 3);
    for definition in catalog.definitions() {
        assert_eq!(definition.rule, EnvironmentRule::None);
        assert_eq!(definition.name, None);
        for classification in MUTATIONS {
            assert_eq!(
                catalog.decide(Some(definition.reference), None, classification),
                EnvironmentDecision::Allow
            );
        }
    }
    assert_eq!(
        catalog.decide(None, None, Class::AdminDestructive),
        EnvironmentDecision::Allow
    );
}

#[test]
fn built_in_tones_match_the_existing_badges() {
    let catalog = EnvironmentCatalog::default();
    let tone = |environment| {
        catalog
            .definition(EnvironmentRef::BuiltIn(environment))
            .map(|definition| definition.tone)
    };

    assert_eq!(
        tone(ConnectionEnvironment::Production),
        Some(EnvironmentTone::Danger)
    );
    assert_eq!(
        tone(ConnectionEnvironment::Staging),
        Some(EnvironmentTone::Warning)
    );
    assert_eq!(
        tone(ConnectionEnvironment::Development),
        Some(EnvironmentTone::Info)
    );
}

#[test]
fn catalog_applies_the_environment_rule() {
    let mut catalog = EnvironmentCatalog::default();
    let production = EnvironmentRef::BuiltIn(ConnectionEnvironment::Production);
    let staging = EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging);

    assert!(catalog.set_rule(production, EnvironmentRule::BlockDestructive));

    assert_eq!(
        catalog.decide(Some(production), None, Class::Destructive),
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked)
    );
    assert_eq!(
        catalog.decide(Some(staging), None, Class::Destructive),
        EnvironmentDecision::Allow
    );
    assert_eq!(
        catalog.decide(None, Some(EnvironmentRule::WarnOnly), Class::Write),
        EnvironmentDecision::Warn
    );
}

#[test]
fn custom_environments_carry_name_tone_and_rule() {
    let mut catalog = EnvironmentCatalog::default();
    let id = Uuid::new_v4();
    let reference = EnvironmentRef::Custom(id);

    catalog.upsert_custom(
        id,
        "QA".to_string(),
        EnvironmentTone::Success,
        EnvironmentRule::TypedConfirmation,
    );

    let definition = catalog.definition(reference).cloned();
    assert_eq!(
        definition,
        Some(EnvironmentDefinition {
            reference,
            name: Some("QA".to_string()),
            tone: EnvironmentTone::Success,
            rule: EnvironmentRule::TypedConfirmation,
        })
    );
    assert_eq!(
        catalog.decide(Some(reference), None, Class::Write),
        EnvironmentDecision::ConfirmTyped
    );

    catalog.upsert_custom(
        id,
        "QA-2".to_string(),
        EnvironmentTone::Neutral,
        EnvironmentRule::None,
    );
    assert_eq!(catalog.definitions().len(), 4);
    assert_eq!(
        catalog
            .definition(reference)
            .and_then(|definition| definition.name.clone()),
        Some("QA-2".to_string())
    );
}

#[test]
fn removing_a_custom_environment_drops_its_rule_and_keeps_built_ins() {
    let mut catalog = EnvironmentCatalog::default();
    let id = Uuid::new_v4();
    catalog.upsert_custom(
        id,
        "QA".to_string(),
        EnvironmentTone::Info,
        EnvironmentRule::ReadOnly,
    );

    assert!(catalog.remove_custom(id));
    assert!(!catalog.remove_custom(id));
    assert_eq!(catalog.definitions().len(), 3);
    assert_eq!(
        catalog.decide(Some(EnvironmentRef::Custom(id)), None, Class::Write),
        EnvironmentDecision::Allow
    );
    assert!(!catalog.set_rule(EnvironmentRef::Custom(id), EnvironmentRule::ReadOnly));
}

#[test]
fn environment_ref_round_trips_through_storage_ids() {
    let custom = EnvironmentRef::Custom(Uuid::new_v4());

    for reference in [
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Development),
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging),
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
        custom,
    ] {
        assert_eq!(
            EnvironmentRef::from_storage_id(&reference.storage_id()),
            Some(reference)
        );
    }

    assert_eq!(
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production).storage_id(),
        "production"
    );
    assert_eq!(EnvironmentRef::from_storage_id("custom:not-a-uuid"), None);
    assert_eq!(EnvironmentRef::from_storage_id("qa"), None);
}

#[test]
fn unknown_stored_rule_fails_closed_as_read_only() {
    assert_eq!(
        EnvironmentRule::from_stored("stricter_than_ever"),
        EnvironmentRule::ReadOnly
    );
    assert_eq!(
        EnvironmentRule::from_stored("warn_only"),
        EnvironmentRule::WarnOnly
    );
    assert_eq!(EnvironmentRule::from_stored("none"), EnvironmentRule::None);
}

#[test]
fn stored_rows_apply_with_fail_closed_rules() {
    let mut catalog = EnvironmentCatalog::default();
    let custom = Uuid::new_v4();

    catalog.apply_stored("production", None, "danger", "block_destructive", true);
    catalog.apply_stored("staging", None, "warning", "zzz", true);
    catalog.apply_stored(
        &custom.to_string(),
        Some("QA".to_string()),
        "mauve",
        "warn_only",
        false,
    );
    catalog.apply_stored("qa", None, "info", "read_only", true);
    catalog.apply_stored("not-a-uuid", Some("X".to_string()), "info", "none", false);

    let production = EnvironmentRef::BuiltIn(ConnectionEnvironment::Production);
    let staging = EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging);
    assert_eq!(
        catalog.rule_for(production),
        EnvironmentRule::BlockDestructive
    );
    assert_eq!(catalog.rule_for(staging), EnvironmentRule::ReadOnly);
    assert_eq!(
        catalog.definition(EnvironmentRef::Custom(custom)).cloned(),
        Some(EnvironmentDefinition {
            reference: EnvironmentRef::Custom(custom),
            name: Some("QA".to_string()),
            tone: EnvironmentTone::Neutral,
            rule: EnvironmentRule::WarnOnly,
        })
    );
    assert_eq!(catalog.definitions().len(), 4);
}

#[test]
fn rule_and_tone_ids_round_trip() {
    for rule in EnvironmentRule::ALL {
        assert_eq!(EnvironmentRule::from_id(rule.as_str()), Some(rule));
    }
    for tone in EnvironmentTone::ALL {
        assert_eq!(EnvironmentTone::from_id(tone.as_str()), Some(tone));
    }
    assert_eq!(EnvironmentRule::from_id("strict"), None);
}
