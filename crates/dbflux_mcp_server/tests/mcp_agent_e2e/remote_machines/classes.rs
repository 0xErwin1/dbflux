//! The class a forwarded call is judged by is the one the local call gets.

use super::*;

/// Every tool that is forwarded and has a class of its own here, with
/// arguments its local handler accepts up to authorization.
fn forwarded_calls() -> Vec<(&'static str, Value)> {
    vec![
        ("connect", json!({})),
        ("disconnect", json!({})),
        ("get_connection_info", json!({})),
        ("list_databases", json!({})),
        ("list_schemas", json!({})),
        ("list_tables", json!({})),
        ("list_collections", json!({})),
        ("describe_object", json!({ "name": "items" })),
        ("select_data", json!({ "table": "items" })),
        ("count_records", json!({ "table": "items" })),
        (
            "aggregate_data",
            json!({
                "table": "items",
                "group_by": [],
                "aggregations": [{ "function": "count", "column": "id", "alias": "n" }],
            }),
        ),
        ("explain_query", json!({ "sql": "select 1" })),
        ("preview_mutation", json!({ "sql": "select 1" })),
        (
            "insert_record",
            json!({ "table": "items", "records": [{ "id": 1 }] }),
        ),
        (
            "update_records",
            json!({ "table": "items", "where": { "id": 1 }, "set": { "label": "a" } }),
        ),
        (
            "upsert_record",
            json!({ "table": "items", "record": { "id": 1 }, "conflict_columns": ["id"] }),
        ),
        (
            "delete_records",
            json!({ "table": "items", "where": { "id": 1 } }),
        ),
        (
            "truncate_table",
            json!({ "table": "items", "confirm": "items" }),
        ),
        (
            "drop_table",
            json!({ "table": "items", "confirm": "items" }),
        ),
        (
            "drop_database",
            json!({ "database": "main", "confirm": "main" }),
        ),
        (
            "create_table",
            json!({ "table": "other", "columns": [{ "name": "id", "type": "integer" }] }),
        ),
        (
            "alter_table",
            json!({
                "table": "items",
                "operations": [{
                    "action": "add_column",
                    "column": "note",
                    "definition": { "type": "text" },
                }],
            }),
        ),
        (
            "alter_table",
            json!({
                "table": "items",
                "operations": [{ "action": "drop_column", "column": "label" }],
            }),
        ),
        (
            "create_index",
            json!({ "table": "items", "columns": ["label"] }),
        ),
        ("drop_index", json!({ "index_name": "items_label" })),
        (
            "create_type",
            json!({ "name": "mood", "type": "enum", "values": ["calm"] }),
        ),
        ("list_root_sections", json!({})),
        (
            "list_root_section_items",
            json!({ "section_id": "buckets" }),
        ),
    ]
}

fn on(connection_id: &str, arguments: &Value) -> Value {
    let mut arguments = arguments.clone();
    arguments["connection_id"] = json!(connection_id);
    arguments
}

/// Queues the call, reads what it was judged as, and rejects it so the queue
/// never fills up.
#[expect(
    clippy::expect_used,
    reason = "a queued call that cannot be rejected must abort the test"
)]
async fn judged_as(desktop: &Desktop, tool: &str, arguments: Value) -> (Value, Value) {
    let result = desktop.agent.call(tool, arguments).await;
    let content = queued_content(&result);
    let pending_id = content["pending_id"].as_str().unwrap_or_default();
    desktop
        .agent
        .runtime
        .write()
        .await
        .reject_pending_execution_with_origin_mut(pending_id, "local", None, EventOrigin::local())
        .expect("reject the pending execution");
    (
        content["tool_id"].clone(),
        content["classification"].clone(),
    )
}

#[expect(
    clippy::expect_used,
    reason = "an assignment that cannot be saved must abort the test"
)]
async fn approve_everything_locally(desktop: &Desktop) {
    desktop
        .agent
        .runtime
        .write()
        .await
        .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
            connection_id: desktop.local_id.clone(),
            assignments: vec![ConnectionPolicyAssignment {
                actor_id: AGENT.to_string(),
                scope: PolicyBindingScope {
                    connection_id: desktop.local_id.clone(),
                },
                role_ids: vec![APPROVE_ALL_ROLE.to_string()],
                policy_ids: Vec::new(),
            }],
        })
        .expect("save the local assignment");
}

#[tokio::test]
async fn a_remote_call_is_judged_like_the_same_local_call() {
    let desktop = start_desktop(APPROVE_ALL_ROLE).await;
    approve_everything_locally(&desktop).await;

    for (tool, arguments) in forwarded_calls() {
        let local = judged_as(&desktop, tool, on(&desktop.local_id, &arguments)).await;
        let remote = judged_as(&desktop, tool, on(&desktop.remote_id(), &arguments)).await;
        assert_eq!(remote, local, "{tool} {arguments}");
    }

    assert!(desktop.machines.state().opened.is_empty());
}

#[tokio::test]
async fn a_root_section_action_takes_the_strictest_class() {
    let desktop = start_desktop(APPROVE_ALL_ROLE).await;

    let (_, classification) = judged_as(
        &desktop,
        "run_root_section_action",
        json!({
            "connection_id": desktop.remote_id(),
            "section_id": "buckets",
            "item_id": "alpha",
            "action_id": "open_bucket",
        }),
    )
    .await;

    assert_eq!(classification, json!("AdminDestructive"));
}

#[tokio::test]
async fn a_tool_without_a_known_class_is_refused() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;

    desktop
        .refused(
            "vacuum_database",
            json!({ "connection_id": desktop.remote_id() }),
        )
        .await;
    desktop
        .refused(
            "alter_table",
            json!({ "connection_id": desktop.remote_id(), "table": "items" }),
        )
        .await;

    assert!(desktop.machines.state().opened.is_empty());
}

/// A tool added later with a connection id must get a class here, be refused or
/// be a local filter, not be forwarded unjudged or answered from nothing.
#[tokio::test]
async fn every_tool_that_takes_a_connection_id_is_accounted_for() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let mut expected: Vec<String> = forwarded_calls()
        .into_iter()
        .map(|(tool, _)| tool.to_string())
        .chain(
            [
                "run_root_section_action",
                "request_execution",
                "execute_script",
                // Filters of this desktop's own audit log.
                "query_audit_logs",
                "export_audit_logs",
            ]
            .map(str::to_string),
        )
        .collect();
    expected.sort();
    expected.dedup();

    let mut with_connection_id: Vec<String> = desktop
        .agent
        .tools()
        .await
        .into_iter()
        .filter(|tool| {
            tool.input_schema
                .get("properties")
                .is_some_and(|properties| properties.get("connection_id").is_some())
        })
        .map(|tool| tool.name.to_string())
        .collect();
    with_connection_id.sort();

    assert!(
        with_connection_id
            .iter()
            .all(|tool| expected.contains(tool)),
        "unaccounted tools: {with_connection_id:?}"
    );
}
