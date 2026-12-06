use dbflux_audit::AuditService;
use dbflux_core::observability::{
    EventCategory, EventOutcome, EventRecord, EventSeverity, actions::MCP_AUTHORIZE,
};

use super::{
    AuditFilterInput, DEFAULT_AUDIT_LIMIT, MAX_AUDIT_LIMIT, QueryAuditLogsParams,
    export_for_client, get_for_client, query_for_client,
};

fn audit_service() -> AuditService {
    let path = dbflux_audit::temp_sqlite_path("mcp-audit-scope.sqlite");
    AuditService::new_sqlite(&path).expect("audit service should initialize")
}

fn record_for(audit_service: &AuditService, actor_id: &str, index: i64) {
    let event = EventRecord::new(
        1_000 + index,
        EventSeverity::Info,
        EventCategory::Mcp,
        EventOutcome::Success,
    )
    .with_typed_action(MCP_AUTHORIZE)
    .with_summary(format!("event {index} of {actor_id}"))
    .with_actor_id(actor_id)
    .with_object_ref("tool", "select_data");

    audit_service
        .record(event)
        .expect("recording the seed event should succeed");
}

fn input(actor_id: Option<&str>, limit: Option<usize>) -> AuditFilterInput {
    AuditFilterInput::from_query(&QueryAuditLogsParams {
        actor_id: actor_id.map(str::to_string),
        tool_id: None,
        decision: None,
        start_date: None,
        end_date: None,
        limit,
        category: None,
        level: None,
        outcome: None,
    })
}

fn two_actor_service() -> AuditService {
    let service = audit_service();
    record_for(&service, "client-a", 1);
    record_for(&service, "client-b", 2);
    service
}

#[test]
fn query_returns_only_the_calling_clients_events_even_when_another_actor_is_asked_for() {
    let service = two_actor_service();

    for requested in [None, Some("client-b"), Some("client-a")] {
        let events = query_for_client(&service, "client-a", input(requested, None))
            .expect("query should succeed");

        assert_eq!(events.len(), 1, "requested actor {requested:?}");
        assert!(events.iter().all(|event| event.actor_id == "client-a"));
    }
}

#[test]
fn get_reports_another_actors_entry_exactly_like_a_missing_one() {
    let service = two_actor_service();
    let own = query_for_client(&service, "client-a", input(None, None)).expect("query");
    let foreign = query_for_client(&service, "client-b", input(None, None)).expect("query");

    let entry = get_for_client(&service, "client-a", own[0].id).expect("own entry is visible");
    assert_eq!(entry.actor_id, "client-a");

    let foreign_error = get_for_client(&service, "client-a", foreign[0].id)
        .expect_err("another actor's entry must be hidden");
    assert_eq!(
        foreign_error,
        format!("Audit entry with ID {} not found", foreign[0].id)
    );

    let missing_error =
        get_for_client(&service, "client-a", 9_999_999).expect_err("a missing entry is not found");
    assert_eq!(
        missing_error.replace("9999999", "ID"),
        foreign_error.replace(&foreign[0].id.to_string(), "ID")
    );
}

#[test]
fn export_contains_only_the_calling_clients_events() {
    let service = two_actor_service();

    for format in ["json", "csv"] {
        let output = export_for_client(&service, "client-a", input(Some("client-b"), None), format)
            .expect("export should succeed");

        assert!(output.contains("client-a"), "{format}: {output}");
        assert!(!output.contains("client-b"), "{format}: {output}");
    }
}

#[test]
fn export_rejects_an_unknown_format() {
    let service = two_actor_service();

    let error = export_for_client(&service, "client-a", input(None, None), "xml")
        .expect_err("xml is not a supported format");

    assert_eq!(
        error,
        "Invalid export format 'xml'. Must be 'csv' or 'json'"
    );
}

#[test]
fn omitted_limit_defaults_to_100() {
    let filter = input(None, None)
        .into_filter("client-a")
        .expect("filter should build");

    assert_eq!(DEFAULT_AUDIT_LIMIT, 100);
    assert_eq!(filter.limit, Some(100));
    assert_eq!(filter.actor_id.as_deref(), Some("client-a"));
}

#[test]
fn limit_above_the_maximum_is_lowered_to_1000() {
    let filter = input(None, Some(5000))
        .into_filter("client-a")
        .expect("filter should build");

    assert_eq!(MAX_AUDIT_LIMIT, 1000);
    assert_eq!(filter.limit, Some(1000));

    let within = input(None, Some(5))
        .into_filter("client-a")
        .expect("filter should build");
    assert_eq!(within.limit, Some(5));
}

#[test]
fn query_without_a_limit_returns_at_most_100_events() {
    let service = audit_service();
    for index in 0..120 {
        record_for(&service, "client-a", index);
    }

    let defaulted = query_for_client(&service, "client-a", input(None, None)).expect("query");
    assert_eq!(defaulted.len(), 100);

    let capped = query_for_client(&service, "client-a", input(None, Some(5))).expect("query");
    assert_eq!(capped.len(), 5);
}
