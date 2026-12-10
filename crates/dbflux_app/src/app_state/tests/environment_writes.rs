//! Environment catalog writes: the rule and the custom environments are stored
//! first, and the catalog the gates read follows.

use dbflux_core::{
    ConnectionEnvironment, ConnectionProfile, DbConfig, EnvironmentCatalog, EnvironmentRef,
    EnvironmentRule, EnvironmentTone,
};
use dbflux_storage::repositories::environments::{
    EnvironmentDeleteOutcome, EnvironmentDto, KeptReason,
};
use uuid::Uuid;

use super::super::AppState;
use crate::config_loader::{load_environment_catalog, save_profiles};

fn state() -> AppState {
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage runtime");

    AppState::new_with_storage_runtime(runtime).expect("build app state")
}

fn stored(state: &AppState) -> EnvironmentCatalog {
    load_environment_catalog(state.storage_runtime()).expect("load the stored catalog")
}

const PRODUCTION: EnvironmentRef = EnvironmentRef::BuiltIn(ConnectionEnvironment::Production);

#[test]
fn a_built_in_rule_is_stored_and_reaches_the_catalog() {
    let mut state = state();

    let known = state
        .save_environment_rule(PRODUCTION, EnvironmentRule::BlockDestructive)
        .expect("save the rule");

    assert!(known);
    assert_eq!(
        state.environment_catalog().rule_for(PRODUCTION),
        EnvironmentRule::BlockDestructive
    );
    assert_eq!(
        stored(&state).rule_for(PRODUCTION),
        EnvironmentRule::BlockDestructive
    );
    assert_eq!(
        state
            .environment_catalog()
            .rule_for(EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging)),
        EnvironmentRule::None,
        "the other environments keep no rule"
    );
}

#[test]
fn a_rule_for_an_unknown_custom_environment_is_refused_and_writes_nothing() {
    let mut state = state();
    let missing = EnvironmentRef::Custom(Uuid::new_v4());

    let known = state
        .save_environment_rule(missing, EnvironmentRule::ReadOnly)
        .expect("the call itself succeeds");

    assert!(!known);
    assert_eq!(
        state.environment_catalog(),
        &EnvironmentCatalog::default(),
        "the catalog is unchanged"
    );
    assert_eq!(stored(&state), EnvironmentCatalog::default());
}

#[test]
fn a_custom_environment_is_stored_updated_and_deleted() {
    let mut state = state();
    let id = Uuid::new_v4();
    let reference = EnvironmentRef::Custom(id);

    state
        .save_custom_environment(
            id,
            "QA".to_string(),
            EnvironmentTone::Success,
            EnvironmentRule::None,
        )
        .expect("add the environment");

    let definition = state
        .environment_catalog()
        .definition(reference)
        .cloned()
        .expect("the catalog has it");
    assert_eq!(definition.name.as_deref(), Some("QA"));
    assert_eq!(definition.tone, EnvironmentTone::Success);
    assert_eq!(stored(&state), state.environment_catalog().clone());

    state
        .save_custom_environment(
            id,
            "QA west".to_string(),
            EnvironmentTone::Warning,
            EnvironmentRule::RequireApproval,
        )
        .expect("update the environment");
    let definition = state
        .environment_catalog()
        .definition(reference)
        .cloned()
        .expect("still there");
    assert_eq!(definition.name.as_deref(), Some("QA west"));
    assert_eq!(definition.rule, EnvironmentRule::RequireApproval);
    assert_eq!(stored(&state), state.environment_catalog().clone());

    let outcome = state.delete_custom_environment(id).expect("delete it");

    assert_eq!(outcome, EnvironmentDeleteOutcome::Deleted);
    assert!(state.environment_catalog().definition(reference).is_none());
    assert_eq!(stored(&state), EnvironmentCatalog::default());
}

/// Changing the rule of a custom environment updates the row it was stored
/// in: the reference carries the `custom:` prefix, but the row id is the bare
/// uuid, so using the prefixed id would insert a second row the loader
/// ignores and the rule change would never persist.
#[test]
fn a_custom_rule_change_updates_its_row_instead_of_adding_one() {
    let mut state = state();
    let id = Uuid::new_v4();
    let reference = EnvironmentRef::Custom(id);

    state
        .save_custom_environment(
            id,
            "QA".to_string(),
            EnvironmentTone::Success,
            EnvironmentRule::None,
        )
        .expect("add the environment");

    let known = state
        .save_environment_rule(reference, EnvironmentRule::ReadOnly)
        .expect("save the rule");

    assert!(known);
    assert_eq!(
        stored(&state).rule_for(reference),
        EnvironmentRule::ReadOnly,
        "the rule change reaches the stored catalog"
    );
    assert_eq!(
        state.storage_runtime().environments().list().unwrap(),
        vec![
            EnvironmentDto {
                id: "development".to_string(),
                name: None,
                tone: "info".to_string(),
                rule: "none".to_string(),
                built_in: true,
            },
            EnvironmentDto {
                id: "staging".to_string(),
                name: None,
                tone: "warning".to_string(),
                rule: "none".to_string(),
                built_in: true,
            },
            EnvironmentDto {
                id: "production".to_string(),
                name: None,
                tone: "danger".to_string(),
                rule: "none".to_string(),
                built_in: true,
            },
            EnvironmentDto {
                id: id.to_string(),
                name: Some("QA".to_string()),
                tone: EnvironmentTone::Success.as_str().to_string(),
                rule: EnvironmentRule::ReadOnly.as_str().to_string(),
                built_in: false,
            },
        ],
        "the custom row is updated in place, and no second row is inserted"
    );
}

#[test]
fn deleting_an_environment_that_connections_use_is_refused_with_their_count() {
    let mut state = state();
    let id = Uuid::new_v4();
    state
        .save_custom_environment(
            id,
            "QA".to_string(),
            EnvironmentTone::Success,
            EnvironmentRule::ReadOnly,
        )
        .expect("add the environment");

    let profiles: Vec<ConnectionProfile> = (0..3)
        .map(|index| {
            let mut profile =
                ConnectionProfile::new(format!("qa-{index}"), DbConfig::default_postgres());
            profile.custom_environment_id = Some(id);
            profile
        })
        .collect();
    save_profiles(state.storage_runtime(), &profiles).expect("save the profiles");

    let outcome = state.delete_custom_environment(id).expect("ask to delete");

    assert_eq!(
        outcome,
        EnvironmentDeleteOutcome::Kept(KeptReason::AssignedToProfiles(3))
    );
    assert_eq!(
        state
            .environment_catalog()
            .rule_for(EnvironmentRef::Custom(id)),
        EnvironmentRule::ReadOnly,
        "the environment and its rule stay"
    );
    assert!(
        stored(&state)
            .definition(EnvironmentRef::Custom(id))
            .is_some()
    );
}
