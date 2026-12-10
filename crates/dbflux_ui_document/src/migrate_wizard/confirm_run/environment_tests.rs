//! The environment safety rule of the TARGET profile on "Start Migration":
//! a stopped run starts no task and leaves the phase idle.

use super::{ConfirmRunInputs, ConfirmRunPhase, OrderDecision, RunState};
use crate::migrate_wizard::column_mapping::TableMigrationConfig;
use crate::migrate_wizard::source_target::shared_coordinator_tests::{
    PickerFakeConnection, connect_profile, test_app_state,
};
use dbflux_core::{
    ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef, EnvironmentRule,
    ExecutionClassification, SchemaLoadingStrategy, TableRef, TransferColumn,
};
use dbflux_transfer::TableMappingMode;
use gpui::{AppContext as _, Entity, TestAppContext};
use uuid::Uuid;

fn column() -> TransferColumn {
    TransferColumn {
        name: "id".to_string(),
        type_name: Some("text".to_string()),
        nullable: true,
        is_primary_key: false,
        kind: dbflux_core::ColumnKind::Unknown,
    }
}

fn config(mode: TableMappingMode) -> TableMigrationConfig {
    let mut config =
        TableMigrationConfig::new(TableRef::new("users"), vec![column()], true, vec![column()]);
    config.mapping_mode = mode;
    config
}

/// A phase whose target is a production profile with `rule`.
fn phase(
    cx: &mut TestAppContext,
    rule: EnvironmentRule,
    mode: TableMappingMode,
) -> Entity<ConfirmRunPhase> {
    phase_with(cx, rule, mode, false)
}

/// [`phase`] with the run's "disable referential integrity" option.
fn phase_with(
    cx: &mut TestAppContext,
    rule: EnvironmentRule,
    mode: TableMappingMode,
    disable_referential_integrity: bool,
) -> Entity<ConfirmRunPhase> {
    crate::keyboard_test_support::init_keyboard_runtime(cx);
    let state = test_app_state(cx);
    let target_id = Uuid::new_v4();
    connect_profile(
        &state,
        cx,
        target_id,
        PickerFakeConnection::new(SchemaLoadingStrategy::LazyPerDatabase),
        None,
    );
    state.update(cx, |state, _| {
        let mut catalog = EnvironmentCatalog::default();
        catalog.set_rule(
            EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
            rule,
        );
        state.set_environment_catalog(catalog);
        if let Some(connected) = state.connections_mut().get_mut(&target_id) {
            connected.profile.environment = Some(ConnectionEnvironment::Production);
        }
    });

    let inputs = ConfirmRunInputs {
        app_state: state,
        source_connection: PickerFakeConnection::new(SchemaLoadingStrategy::LazyPerDatabase),
        target_connection: PickerFakeConnection::new(SchemaLoadingStrategy::LazyPerDatabase),
        source_database: "app".to_string(),
        target_database: "warehouse".to_string(),
        source_profile_id: Uuid::new_v4(),
        target_profile_id: target_id,
        source_container_label: "app".to_string(),
        target_container_label: "warehouse".to_string(),
        segment_size: 500,
        disable_referential_integrity,
        order: OrderDecision::Ready(vec![TableRef::new("users")]),
        configs: vec![config(mode)],
        pre_run_warnings: Vec::new(),
    };

    cx.new(|cx| ConfirmRunPhase::new(inputs, cx))
}

fn start(cx: &mut TestAppContext, phase: &Entity<ConfirmRunPhase>) -> RunState {
    phase.update(cx, |phase, cx| phase.on_start_migration(cx));
    cx.run_until_parked();
    phase.read_with(cx, |phase, _| phase.run_state())
}

#[gpui::test]
fn a_rule_that_stops_the_target_keeps_the_migration_from_starting(cx: &mut TestAppContext) {
    for rule in [
        EnvironmentRule::ReadOnly,
        EnvironmentRule::TypedConfirmation,
        EnvironmentRule::RequireApproval,
    ] {
        let phase = phase(cx, rule, TableMappingMode::Existing);

        assert_eq!(start(cx, &phase), RunState::Idle, "{rule:?}");
    }
}

#[gpui::test]
fn block_destructive_stops_a_migration_that_creates_or_drops_tables(cx: &mut TestAppContext) {
    for mode in [
        TableMappingMode::Create,
        TableMappingMode::Recreate,
        TableMappingMode::Truncate,
    ] {
        let phase = phase(cx, EnvironmentRule::BlockDestructive, mode);

        assert_eq!(start(cx, &phase), RunState::Idle, "{mode:?}");
    }

    let phase = phase(
        cx,
        EnvironmentRule::BlockDestructive,
        TableMappingMode::Existing,
    );
    assert_ne!(
        start(cx, &phase),
        RunState::Idle,
        "plain inserts are writes"
    );
}

/// Disabling referential integrity on the target discards its constraints
/// for the run, so it counts as destructive even when every table is only
/// written.
#[gpui::test]
fn block_destructive_stops_a_migration_that_disables_referential_integrity(
    cx: &mut TestAppContext,
) {
    let phase = phase_with(
        cx,
        EnvironmentRule::BlockDestructive,
        TableMappingMode::Existing,
        true,
    );

    assert_eq!(start(cx, &phase), RunState::Idle);

    let phase = phase_with(
        cx,
        EnvironmentRule::BlockDestructive,
        TableMappingMode::Existing,
        false,
    );
    assert_ne!(start(cx, &phase), RunState::Idle);
}

#[test]
fn the_classes_follow_what_the_plan_does_to_tables() {
    use ExecutionClassification::*;

    let classes = |modes: &[TableMappingMode]| {
        let configs: Vec<_> = modes.iter().map(|mode| config(*mode)).collect();
        super::environment_classes_of(&configs, false)
    };

    let classes_with_integrity_disabled = |modes: &[TableMappingMode]| {
        let configs: Vec<_> = modes.iter().map(|mode| config(*mode)).collect();
        super::environment_classes_of(&configs, true)
    };

    assert_eq!(
        classes(&[TableMappingMode::Existing, TableMappingMode::Skip]),
        vec![Write]
    );
    assert_eq!(classes(&[TableMappingMode::Create]), vec![Write, Admin]);
    assert_eq!(
        classes(&[TableMappingMode::Truncate, TableMappingMode::Recreate]),
        vec![Write, Destructive, Admin]
    );
    assert_eq!(
        classes_with_integrity_disabled(&[TableMappingMode::Existing]),
        vec![Write, Destructive],
        "disabling referential integrity is destructive on its own"
    );
}
