//! What must hold before anything is sent to a machine, and what is sent.

use super::*;

#[tokio::test]
async fn the_default_on_setting_does_not_allow_a_connection_nobody_allowed() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let arguments = json!({ "connection_id": desktop.remote_id() });

    let nothing_saved = {
        let mut connection = desktop.remote.allowed(AGENT, ALLOW_ALL_ROLE);
        connection.governance.policy_bindings.clear();
        connection
    };
    let turned_off = {
        let mut connection = desktop.remote.allowed(AGENT, ALLOW_ALL_ROLE);
        connection.governance.enabled = false;
        connection
    };
    let other_client = desktop.remote.allowed("another-agent", ALLOW_ALL_ROLE);

    for connection in [nothing_saved, turned_off, other_client] {
        desktop.machines.state().connections = vec![connection];
        let message = desktop.refused("list_tables", arguments.clone()).await;
        assert!(message.contains("not MCP-enabled"), "{message}");
    }

    assert!(desktop.machines.state().opened.is_empty());
}

#[tokio::test]
async fn a_permission_removed_between_two_calls_refuses_the_second() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let arguments = json!({ "connection_id": desktop.remote_id() });
    desktop.agent.call("list_tables", arguments.clone()).await;

    desktop.machines.state().connections[0]
        .governance
        .policy_bindings
        .clear();

    desktop.refused("list_tables", arguments).await;
    assert_eq!(desktop.machines.calls_to("list_tables"), 1);
}

#[tokio::test]
async fn a_machine_unlinked_or_no_longer_pinned_between_two_calls_refuses_the_second() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let arguments = json!({ "connection_id": desktop.remote_id() });
    desktop.agent.call("list_tables", arguments.clone()).await;

    desktop.machines.state().connections[0].link = Err(
        dbflux_mcp_server::remote::RemoteError::NotLinked("its key changed".to_string()),
    );
    let message = desktop.refused("list_tables", arguments.clone()).await;
    assert!(message.contains("its key changed"), "{message}");

    desktop.machines.state().connections.clear();
    desktop.refused("list_tables", arguments).await;

    assert_eq!(desktop.machines.calls_to("list_tables"), 1);
}

#[tokio::test]
async fn permissions_that_cannot_be_read_refuse_the_call() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().unreadable = true;

    let message = desktop
        .refused(
            "list_tables",
            json!({ "connection_id": desktop.remote_id() }),
        )
        .await;

    assert!(message.contains("broken store"), "{message}");
}

#[tokio::test]
async fn an_untrusted_client_is_refused_even_when_the_connection_allows_it() {
    let desktop = start_desktop_as(ALLOW_ALL_ROLE, "stranger").await;

    let message = desktop
        .refused(
            "list_tables",
            json!({ "connection_id": desktop.remote_id() }),
        )
        .await;

    assert!(message.to_lowercase().contains("client"), "{message}");
    assert!(desktop.machines.state().opened.is_empty());
}

#[tokio::test]
async fn the_desktop_policy_denies_before_the_machine_is_asked() {
    let desktop = start_desktop(READ_ONLY_ROLE).await;

    desktop
        .refused("delete_records", desktop.delete_arguments())
        .await;

    assert!(desktop.machines.state().opened.is_empty());
    let audit = desktop.audit().await;
    let denied = audit
        .iter()
        .find(|event| event.outcome.as_deref() == Some("failure"))
        .map(|event| event.connection_id.clone());
    assert_eq!(denied, Some(Some(desktop.remote_id())));
}

#[tokio::test]
async fn an_allowed_call_reaches_the_machine_under_its_own_id_and_answers_under_ours() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;

    let response = desktop
        .agent
        .call_json(
            "list_tables",
            json!({ "connection_id": desktop.remote_id(), "schema": "public" }),
        )
        .await;

    assert_eq!(
        desktop.machines.calls(),
        vec![(
            "list_tables".to_string(),
            json!({ "connection_id": desktop.remote.profile_id, "schema": "public" })
        )]
    );
    assert_eq!(
        desktop.machines.state().opened,
        vec![(MACHINE_ID.to_string(), AGENT.to_string())]
    );
    assert_eq!(response["connection_id"], json!(desktop.remote_id()));
    assert_eq!(
        response["rows"][0]["id"],
        json!(desktop.remote.profile_id),
        "data the machine returned is not rewritten"
    );

    let audit = desktop.audit().await;
    let executed = audit
        .iter()
        .find(|event| event.action.as_deref() == Some("mcp_tool_execute"))
        .map(|event| {
            (
                event.connection_id.clone(),
                event
                    .details_json
                    .as_deref()
                    .is_some_and(|details| details.contains(MACHINE_NAME)),
            )
        });
    assert_eq!(executed, Some((Some(desktop.remote_id()), true)));
    assert!(
        audit.iter().all(|event| event.connection_id.as_deref()
            != Some(desktop.remote.profile_id.as_str())),
        "no audit row names the machine's own id"
    );
}

#[tokio::test]
async fn an_error_of_the_machine_names_our_connection_id() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;

    let message = tool_error(
        &desktop.agent,
        "count_records",
        json!({ "connection_id": desktop.remote_id(), "table": "missing" }),
    )
    .await;

    assert_eq!(
        message,
        format!("Connection {} has no table missing", desktop.remote_id())
    );
}

#[tokio::test]
async fn one_session_serves_every_call_until_the_link_changes() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let arguments = json!({ "connection_id": desktop.remote_id() });

    desktop.agent.call("connect", arguments.clone()).await;
    desktop.agent.call("list_tables", arguments.clone()).await;
    assert_eq!(desktop.machines.state().opened.len(), 1);

    desktop.machines.state().connections[0].link = Ok("pin-2".to_string());
    desktop.agent.call("list_tables", arguments).await;
    assert_eq!(desktop.machines.state().opened.len(), 2);
}

#[tokio::test]
async fn an_unreachable_machine_fails_the_call_with_the_reason() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop
        .machines
        .state()
        .unreachable
        .insert(MACHINE_ID.to_string());

    let message = tool_error(
        &desktop.agent,
        "list_tables",
        json!({ "connection_id": desktop.remote_id() }),
    )
    .await;

    assert!(message.contains("no route to host"), "{message}");
}

#[tokio::test]
async fn cancelling_a_call_cancels_the_forwarded_one() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let (events, mut seen) = tokio::sync::mpsc::unbounded_channel();
    desktop.machines.state().hang = Some(events);

    let arguments = json!({ "connection_id": desktop.remote_id() });
    let request = rmcp::model::ClientRequest::CallToolRequest(rmcp::model::CallToolRequest::new(
        CallToolRequestParams::new("list_tables")
            .with_arguments(arguments.as_object().cloned().unwrap_or_default()),
    ));
    let handle = desktop
        .agent
        .client
        .peer()
        .send_cancellable_request(request, rmcp::service::PeerRequestOptions::no_options())
        .await
        .expect("send the call");

    // A deadline, not a sleep: it only ends a run in which the event never
    // comes.
    let deadline = std::time::Duration::from_secs(30);
    let started = tokio::time::timeout(deadline, seen.recv()).await;
    assert_eq!(started, Ok(Some("started")));
    handle.cancel(None).await.expect("cancel the call");
    let cancelled = tokio::time::timeout(deadline, seen.recv()).await;
    assert_eq!(cancelled, Ok(Some("cancelled")));
}

fn row(desktop: &Desktop, code: &str) -> (String, String, String) {
    (
        desktop.remote_id(),
        code.to_string(),
        MACHINE_NAME.to_string(),
    )
}

#[tokio::test]
async fn a_denial_by_the_desktop_policy_names_the_machine() {
    let desktop = start_desktop(READ_ONLY_ROLE).await;

    desktop
        .refused("delete_records", desktop.delete_arguments())
        .await;

    let (connection, _, machine) = desktop.refusal_row("delete_records").await;
    assert_eq!(
        (connection, machine),
        (desktop.remote_id(), MACHINE_NAME.to_string())
    );
}

#[tokio::test]
async fn a_call_queued_on_the_desktop_names_the_machine() {
    let desktop = start_desktop(ADMIN_ROLE).await;

    desktop
        .agent
        .call("delete_records", desktop.delete_arguments())
        .await;

    let audit = desktop.audit().await;
    let queued = audit
        .iter()
        .find(|event| event.outcome.as_deref() == Some("pending"))
        .and_then(|event| event.details_json.clone())
        .unwrap_or_default();
    assert!(queued.contains(MACHINE_NAME), "{queued}");
}

#[tokio::test]
async fn refusals_before_the_rules_are_each_audited_once() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let id = desktop.remote_id();

    desktop
        .refused("execute_script", json!({ "connection_id": id }))
        .await;
    assert_eq!(
        desktop.refusal_row("execute_script").await,
        row(&desktop, "script_on_linked_machine")
    );

    desktop
        .refused("alter_table", json!({ "connection_id": id }))
        .await;
    assert_eq!(
        desktop.refusal_row("alter_table").await,
        row(&desktop, "tool_not_judged")
    );

    desktop
        .refused("request_execution", json!({ "connection_id": id }))
        .await;
    assert_eq!(
        desktop.refusal_row("request_execution").await,
        row(&desktop, "invalid_request_execution")
    );
}

#[tokio::test]
async fn a_script_asked_through_request_execution_is_audited_once() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;

    desktop
        .refused(
            "request_execution",
            json!({
                "connection_id": desktop.remote_id(),
                "tool_id": "execute_script",
                "params": {},
            }),
        )
        .await;

    assert_eq!(
        desktop.refusal_row("request_execution").await,
        row(&desktop, "script_on_linked_machine")
    );
}

#[tokio::test]
async fn a_machine_whose_link_cannot_be_used_is_audited_with_that_reason() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().connections[0].link = Err(
        dbflux_mcp_server::remote::RemoteError::NotLinked("its key changed".to_string()),
    );

    desktop
        .refused(
            "list_tables",
            json!({ "connection_id": desktop.remote_id() }),
        )
        .await;

    assert_eq!(
        desktop.refusal_row("list_tables").await,
        row(&desktop, "machine_not_linked")
    );
}

#[tokio::test]
async fn a_connection_gone_while_serving_is_audited_for_its_machine() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let arguments = json!({ "connection_id": desktop.remote_id() });
    desktop.agent.call("list_tables", arguments.clone()).await;
    desktop.machines.state().connections.clear();

    desktop.refused("describe_object", arguments).await;

    assert_eq!(
        desktop.refusal_row("describe_object").await,
        row(&desktop, "connection_not_mcp_enabled")
    );
}

#[tokio::test]
async fn unreadable_permissions_are_audited_and_other_ids_stay_local() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let arguments = json!({ "connection_id": desktop.remote_id() });
    desktop.agent.call("list_tables", arguments.clone()).await;
    desktop.machines.state().unreadable = true;

    desktop.refused("describe_object", arguments).await;
    assert_eq!(
        desktop.refusal_row("describe_object").await,
        row(&desktop, "linked_machines_unreadable")
    );

    let stranger = uuid::Uuid::new_v4().to_string();
    let message = desktop
        .refused("list_schemas", json!({ "connection_id": stranger }))
        .await;
    assert!(message.contains("not MCP-enabled"), "{message}");
    assert_eq!(
        desktop.refusal_row("list_schemas").await,
        (
            stranger,
            "connection_not_mcp_enabled".to_string(),
            String::new()
        )
    );
}

#[tokio::test]
async fn a_tool_without_a_connection_stays_here_even_when_given_one() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;

    desktop
        .refused(
            "approve_execution",
            json!({
                "connection_id": desktop.remote_id(),
                "pending_id": uuid::Uuid::new_v4().to_string(),
            }),
        )
        .await;

    let (_, code, machine) = desktop.refusal_row("approve_execution").await;
    assert_eq!(code, "self_approval_forbidden");
    assert!(machine.is_empty());
    assert!(desktop.machines.state().opened.is_empty());
}

#[tokio::test]
async fn a_dead_session_is_reported_as_maybe_run_and_not_retried() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().die_on_call = true;

    let message = tool_error(&desktop.agent, "delete_records", desktop.delete_arguments()).await;

    assert!(message.contains("may have run"), "{message}");
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);

    desktop.machines.state().die_on_call = false;
    desktop
        .agent
        .call_json("delete_records", desktop.delete_arguments())
        .await;
    assert_eq!(desktop.machines.state().opened.len(), 2);
}
