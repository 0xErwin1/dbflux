//! Query audit events for headless runs, shaped like the ones the code editor
//! records (`CodeDocument::emit_audit_event`): category Query, origin local,
//! actor User, the connection context and the query text in the details.

use std::collections::HashMap;

use dbflux_core::observability::actions::{
    DANGEROUS_QUERY_CONFIRMED, QUERY_EXECUTE, QUERY_EXECUTE_FAILED,
};
use dbflux_core::observability::{
    EventCategory, EventOrigin, EventOutcome, EventRecord, EventSeverity,
};
use dbflux_core::{ConnectedProfile, DangerousQueryKind, QueryResult, SERVER_NOTICES_METADATA_KEY};
use uuid::Uuid;

use crate::AppState;

/// Where the events of one run are recorded.
pub(super) struct AuditSink<'a> {
    state: &'a AppState,
    profile_id: Uuid,
    connected: &'a ConnectedProfile,
}

impl<'a> AuditSink<'a> {
    pub(super) fn new(
        state: &'a AppState,
        profile_id: Uuid,
        connected: &'a ConnectedProfile,
    ) -> Self {
        Self {
            state,
            profile_id,
            connected,
        }
    }

    pub(super) fn executed(&self, query: &str, result: &QueryResult, duration_ms: i64) {
        let affected_rows = result.affected_rows.unwrap_or(result.rows.len() as u64);
        let rows_label = if result.affected_rows.is_some() {
            "affected"
        } else {
            "returned"
        };
        let mut event = self.query_event(EventSeverity::Info, EventOutcome::Success);
        event.action = QUERY_EXECUTE.as_str().to_string();
        event.summary = format!("Query executed successfully: {affected_rows} rows {rows_label}");
        event.details_json = details_json(query, result.metadata_extra.as_ref());
        event.duration_ms = Some(duration_ms);
        self.record(event, Some(query));
    }

    /// A statement that failed in the driver or was refused before it ran.
    pub(super) fn failed(&self, query: &str, error: &str, duration_ms: i64) {
        let mut event = self.query_event(EventSeverity::Error, EventOutcome::Failure);
        event.action = QUERY_EXECUTE_FAILED.as_str().to_string();
        event.summary = format!("Query failed: {error}");
        event.details_json = details_json(query, None);
        event.duration_ms = Some(duration_ms);
        event.error_message = Some(error.to_string());
        self.record(event, Some(query));
    }

    pub(super) fn dangerous_confirmed(&self, kind: DangerousQueryKind) {
        let mut event = self.query_event(EventSeverity::Warn, EventOutcome::Success);
        event.action = DANGEROUS_QUERY_CONFIRMED.as_str().to_string();
        event.summary = format!("Dangerous query confirmed: {}", kind.message());
        event.details_json =
            Some(serde_json::json!({ "dangerous_kind": kind.message() }).to_string());
        self.record(event, None);
    }

    fn query_event(&self, severity: EventSeverity, outcome: EventOutcome) -> EventRecord {
        let database = self.connected.active_database.clone().unwrap_or_default();
        EventRecord::new(
            dbflux_core::chrono::Utc::now().timestamp_millis(),
            severity,
            EventCategory::Query,
            outcome,
        )
        .with_origin(EventOrigin::local())
        .with_connection_context(
            self.profile_id.to_string(),
            database,
            self.connected.profile.driver_id(),
        )
    }

    /// Records `event` with the environment of the profile. `query` is the
    /// statement the event is about, so a rule that applied to it is recorded.
    fn record(&self, event: EventRecord, query: Option<&str>) {
        let audit = self
            .state
            .environment_audit_for_query(self.profile_id, query);
        let event = event.with_environment(audit.as_ref());

        if let Err(error) = self.state.audit_service().record(event) {
            log::warn!("Failed to record query audit event: {}", error);
        }
    }
}

/// The query text plus driver-provided extra fields, without the server
/// notices, which are user output rather than audit context and can carry row
/// values. Mirrors the code editor's details.
fn details_json(
    query: &str,
    metadata_extra: Option<&HashMap<String, serde_json::Value>>,
) -> Option<String> {
    let mut details = serde_json::Map::new();
    details.insert(
        "query".to_string(),
        serde_json::Value::String(query.to_string()),
    );
    if let Some(extra) = metadata_extra {
        for (key, value) in extra {
            if key != SERVER_NOTICES_METADATA_KEY {
                details.insert(key.clone(), value.clone());
            }
        }
    }

    Some(serde_json::Value::Object(details).to_string())
}
