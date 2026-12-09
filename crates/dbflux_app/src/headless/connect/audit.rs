use dbflux_core::ConnectionProfile;
use dbflux_core::observability::actions::{CONNECTION_CONNECT, CONNECTION_CONNECT_FAILED};
use dbflux_core::observability::{
    EventActorType, EventCategory, EventOutcome, EventRecord, EventSeverity, EventSourceId,
};

use crate::AppState;

fn connection_event(
    state: &AppState,
    profile: &ConnectionProfile,
    severity: EventSeverity,
    outcome: EventOutcome,
    action: &str,
    summary: String,
) -> EventRecord {
    let mut event = EventRecord::new(
        dbflux_core::chrono::Utc::now().timestamp_millis(),
        severity,
        EventCategory::Connection,
        outcome,
    );
    event.action = action.to_string();
    event.actor_type = EventActorType::User;
    event.source_id = EventSourceId::Local;
    event.connection_id = Some(profile.id.to_string());
    event.driver_id = Some(profile.driver_id());
    event.summary = summary;
    event.with_environment(state.environment_audit(profile.id, None).as_ref())
}

pub(super) fn record_connect_success(state: &AppState, profile: &ConnectionProfile) {
    let event = connection_event(
        state,
        profile,
        EventSeverity::Info,
        EventOutcome::Success,
        CONNECTION_CONNECT.as_str(),
        format!("Connected to '{}'", profile.name),
    );
    if let Err(error) = state.audit_service().record(event) {
        log::warn!("Failed to record connect success audit event: {}", error);
    }
}

pub(super) fn record_connect_failure(state: &AppState, profile: &ConnectionProfile, error: &str) {
    let mut event = connection_event(
        state,
        profile,
        EventSeverity::Error,
        EventOutcome::Failure,
        CONNECTION_CONNECT_FAILED.as_str(),
        format!("Connection to '{}' failed: {}", profile.name, error),
    );
    event.error_message = Some(error.to_string());
    if let Err(record_error) = state.audit_service().record(event) {
        log::warn!(
            "Failed to record connect failure audit event: {}",
            record_error
        );
    }
}
