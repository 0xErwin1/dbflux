use super::*;

#[test]
fn telemetry_app_source_is_absent_uninitialized_and_degraded() {
    let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("scratch storage");
    let mut state = AppState::new_with_storage_runtime(runtime).expect("app");
    let now = chrono::Utc::now();
    assert!(state.telemetry_usage_source(now).is_none());
    state.audit_degraded = true;
    state
        .initialize_telemetry(crate::telemetry::TelemetryConfig::default(), now)
        .expect("initialize");
    state
        .set_telemetry_level(crate::telemetry::TelemetryLevel::Basic, now)
        .expect("basic");
    state
        .telemetry_mut()
        .expect("scheduler")
        .disclosure_dismissed(now)
        .expect("dismiss");
    assert!(state.telemetry_usage_source(now).is_none());
    assert!(
        state
            .telemetry_mut()
            .expect("scheduler")
            .usage_source(now)
            .expect("degraded gate")
            .is_none()
    );
}

fn counters(state: &mut AppState) -> serde_json::Value {
    let scheduler = state.telemetry_mut().expect("scheduler");
    let _preparation = scheduler.prepare(chrono::Utc::now(), "en");
    serde_json::to_value(scheduler.state()).expect("state")["counters"].clone()
}

fn basic_app() -> (AppState, chrono::DateTime<chrono::Utc>) {
    let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("scratch storage");
    let mut state = AppState::new_with_storage_runtime(runtime).expect("app");
    let now = chrono::Utc::now();
    state
        .initialize_telemetry(crate::telemetry::TelemetryConfig::default(), now)
        .expect("initialize");
    state
        .set_telemetry_level(crate::telemetry::TelemetryLevel::Basic, now)
        .expect("basic");
    state
        .telemetry_mut()
        .expect("scheduler")
        .disclosure_dismissed(now)
        .expect("dismiss");
    (state, now)
}

#[test]
fn a_machine_usage_ticket_credits_the_three_remote_features_once_each() {
    use crate::machine_links::MachineFeature;
    let (mut state, now) = basic_app();

    let usage = state.machine_usage(now);
    usage.record(MachineFeature::CopyToMachine);
    usage.record(MachineFeature::CopyToMachine);
    usage.record(MachineFeature::MachineApproval);
    usage.record(MachineFeature::RemoteQuery);

    let counters = counters(&mut state);
    assert_eq!(counters["copy_to_machine"], 1);
    assert_eq!(counters["machine_approval"], 1);
    assert_eq!(counters["remote_query"], 1);
    assert!(counters.get("query_run").is_none());
}

#[test]
fn a_machine_usage_ticket_credits_nothing_below_basic() {
    use crate::machine_links::MachineFeature;
    let (mut state, now) = basic_app();
    state
        .set_telemetry_level(crate::telemetry::TelemetryLevel::Minimal, now)
        .expect("minimal");

    state
        .machine_usage(now)
        .record(MachineFeature::CopyToMachine);

    assert!(counters(&mut state).get("copy_to_machine").is_none());
}

#[test]
fn a_local_or_unknown_profile_gets_no_remote_query_ticket() {
    use crate::machine_links::MachineFeature;
    let (mut state, now) = basic_app();

    state
        .remote_query_usage(uuid::Uuid::new_v4(), now)
        .record(MachineFeature::RemoteQuery);

    assert!(counters(&mut state).get("remote_query").is_none());
}
