use super::{resolve_finished_switch, start_database_switch_task};
use dbflux_core::{CancelRequestOutcome, TaskKind, TaskStatus};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateEntity;
use uuid::Uuid;

fn app_state() -> AppStateEntity {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
    AppStateEntity::new_with_storage_runtime(runtime).expect("test app state")
}

#[test]
fn a_database_switch_is_a_cancellable_task_of_its_database() {
    let mut state = app_state();
    let profile_id = Uuid::from_u128(1);

    let handle = start_database_switch_task(&mut state, profile_id, "analytics").expect("starts");

    let task = state.tasks().get(handle.id()).expect("task");
    assert_eq!(task.kind, TaskKind::SwitchDatabase);
    assert_eq!(task.status, TaskStatus::Running);
    assert!(task.is_cancellable);
    assert_eq!(
        task.target.expect("target").database.as_deref(),
        Some("analytics")
    );
}

#[test]
fn a_cancelled_switch_reads_cancelling_then_cancelled_and_discards_its_result() {
    let mut state = app_state();
    let handle =
        start_database_switch_task(&mut state, Uuid::from_u128(1), "analytics").expect("starts");

    assert_eq!(
        state.request_cancel_task(handle.id()),
        CancelRequestOutcome::Cancelling
    );
    assert_eq!(
        state.tasks().get(handle.id()).expect("task").status,
        TaskStatus::Cancelling,
        "the blocking connect has not finished"
    );

    let applied = resolve_finished_switch(&mut state, handle.id(), "connected");

    assert_eq!(applied, None, "the result of a cancelled switch is dropped");
    assert_eq!(
        state.tasks().get(handle.id()).expect("task").status,
        TaskStatus::Cancelled
    );
}

#[test]
fn an_uncancelled_switch_keeps_its_result_and_its_status() {
    let mut state = app_state();
    let handle =
        start_database_switch_task(&mut state, Uuid::from_u128(1), "analytics").expect("starts");

    let applied = resolve_finished_switch(&mut state, handle.id(), "connected");

    assert_eq!(applied, Some("connected"));
    assert_eq!(
        state.tasks().get(handle.id()).expect("task").status,
        TaskStatus::Running,
        "the caller completes the task once the result is applied"
    );
}

#[test]
fn a_second_switch_to_the_same_database_is_refused_while_one_is_in_flight() {
    let mut state = app_state();
    let profile_id = Uuid::from_u128(1);
    let first = start_database_switch_task(&mut state, profile_id, "analytics").expect("first");

    let refused = start_database_switch_task(&mut state, profile_id, "analytics")
        .err()
        .expect("the same target is busy");
    assert_eq!(refused.existing, first.id());
    assert!(
        start_database_switch_task(&mut state, profile_id, "reports").is_ok(),
        "another database is not blocked"
    );
}

#[test]
fn a_cancelling_switch_still_blocks_the_target_until_it_stops() {
    let mut state = app_state();
    let profile_id = Uuid::from_u128(1);
    let first = start_database_switch_task(&mut state, profile_id, "analytics").expect("first");
    let target = dbflux_core::TaskTarget::database(profile_id, "analytics");

    state.request_cancel_task(first.id());
    assert_eq!(
        state.tasks().get(first.id()).expect("task").status,
        TaskStatus::Cancelling
    );
    assert!(state.is_task_target_claimed(&target));
    assert!(start_database_switch_task(&mut state, profile_id, "analytics").is_err());

    resolve_finished_switch(&mut state, first.id(), "connected");
    assert!(!state.is_task_target_claimed(&target));
    assert!(start_database_switch_task(&mut state, profile_id, "analytics").is_ok());
}

#[test]
fn a_database_switch_blocks_a_schema_refresh_of_the_same_database() {
    let mut state = app_state();
    let profile_id = Uuid::from_u128(1);
    start_database_switch_task(&mut state, profile_id, "analytics").expect("switch");

    assert!(
        state
            .try_start_task(
                dbflux_core::TaskRequest::new(TaskKind::SchemaRefresh, "refresh")
                    .target(dbflux_core::TaskTarget::database(profile_id, "analytics"))
                    .claims_target(),
            )
            .is_err()
    );
}
