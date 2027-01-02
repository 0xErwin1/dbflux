//! Approvals: the desktop's, the machine's and both.

use super::*;

async fn queue(desktop: &Desktop, arguments: Value) -> Value {
    let result = desktop.agent.call("delete_records", arguments).await;
    queued_content(&result)
}

fn pending_id(content: &Value) -> String {
    content["pending_id"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

fn machine_requires(desktop: &Desktop, tool: &str) {
    desktop
        .machines
        .state()
        .requires_approval
        .insert(tool.to_string());
}

#[expect(
    clippy::expect_used,
    reason = "reading the in-memory approval store cannot fail in a healthy test"
)]
async fn desktop_pending(desktop: &Desktop) -> usize {
    desktop
        .agent
        .runtime
        .read()
        .await
        .approval_service()
        .list_pending()
        .expect("list pending executions")
        .len()
}

#[tokio::test]
async fn a_desktop_approval_runs_the_call_once_on_the_machine() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    let arguments = desktop.delete_arguments();

    let first = queue(&desktop, arguments.clone()).await;
    assert!(desktop.machines.state().opened.is_empty());
    desktop.agent.approve_as_person(&pending_id(&first)).await;

    desktop
        .agent
        .call_json("delete_records", arguments.clone())
        .await;
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);

    queue(&desktop, arguments).await;
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);
}

#[tokio::test]
async fn a_machine_approval_is_marked_as_the_machines_and_followed_there() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    machine_requires(&desktop, "delete_records");

    let queued = queue(&desktop, desktop.delete_arguments()).await;
    let ours = pending_id(&queued);
    assert_eq!(queued["approver_machine"], json!(MACHINE_NAME));
    assert!(queued.get("watch_command").is_none(), "{queued}");
    assert!(
        !queued.to_string().contains("machine-pending"),
        "the machine's pending id is not handed out: {queued}"
    );

    for tool in ["wait_for_approval", "get_pending_execution"] {
        let status = desktop
            .agent
            .call_json(tool, json!({ "pending_id": ours }))
            .await;
        assert!(!status.to_string().contains("machine-pending"), "{status}");
        assert!(
            !status.to_string().contains(&desktop.remote.profile_id),
            "{status}"
        );
        assert!(status.to_string().contains(&ours), "{status}");
    }
    assert_eq!(
        desktop.machines.calls().last().cloned(),
        Some((
            "get_pending_execution".to_string(),
            json!({ "pending_id": "machine-pending-1" })
        ))
    );
}

#[tokio::test]
async fn when_both_ask_the_repeat_finishes_and_a_third_call_asks_again() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    machine_requires(&desktop, "delete_records");
    let arguments = desktop.delete_arguments();

    let local = queue(&desktop, arguments.clone()).await;
    desktop.agent.approve_as_person(&pending_id(&local)).await;

    let remote = queue(&desktop, arguments.clone()).await;
    assert_eq!(remote["approver_machine"], json!(MACHINE_NAME));

    let still_waiting = queue(&desktop, arguments.clone()).await;
    assert_eq!(pending_id(&still_waiting), pending_id(&remote));
    assert_eq!(desktop.machines.machine_pending_ids().len(), 1);
    assert_eq!(desktop_pending(&desktop).await, 0);

    desktop
        .machines
        .decide_on_machine("machine-pending-1", "approved");
    let ran = desktop
        .agent
        .call_json("delete_records", arguments.clone())
        .await;
    assert_eq!(ran["ran"], json!("delete_records"));

    let again = queue(&desktop, arguments).await;
    assert!(again.get("approver_machine").is_none(), "{again}");
    assert_eq!(desktop_pending(&desktop).await, 1);
    assert_eq!(desktop.machines.calls_to("delete_records"), 2);
}

#[tokio::test]
async fn other_arguments_do_not_use_the_kept_desktop_approval() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    machine_requires(&desktop, "delete_records");
    let arguments = desktop.delete_arguments();

    let local = queue(&desktop, arguments.clone()).await;
    desktop.agent.approve_as_person(&pending_id(&local)).await;
    queue(&desktop, arguments).await;
    desktop
        .machines
        .decide_on_machine("machine-pending-1", "approved");

    let mut other = desktop.delete_arguments();
    other["where"] = json!({ "id": 2 });
    let queued = queue(&desktop, other).await;

    assert!(queued.get("approver_machine").is_none(), "{queued}");
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);
}

#[tokio::test]
async fn a_kept_approval_does_not_outlive_the_permission() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    machine_requires(&desktop, "delete_records");
    let arguments = desktop.delete_arguments();

    let local = queue(&desktop, arguments.clone()).await;
    desktop.agent.approve_as_person(&pending_id(&local)).await;
    let remote = queue(&desktop, arguments.clone()).await;
    desktop
        .machines
        .decide_on_machine("machine-pending-1", "approved");
    desktop.machines.state().connections[0].governance.enabled = false;

    desktop.refused("delete_records", arguments).await;
    desktop
        .refused(
            "wait_for_approval",
            json!({ "pending_id": pending_id(&remote) }),
        )
        .await;
}

#[tokio::test]
async fn a_rejection_on_the_machine_drops_the_kept_desktop_approval() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    machine_requires(&desktop, "delete_records");
    let arguments = desktop.delete_arguments();

    let local = queue(&desktop, arguments.clone()).await;
    desktop.agent.approve_as_person(&pending_id(&local)).await;
    queue(&desktop, arguments.clone()).await;
    desktop
        .machines
        .decide_on_machine("machine-pending-1", "rejected");

    let message = tool_error(&desktop.agent, "delete_records", arguments.clone()).await;
    assert!(message.contains("rejected"), "{message}");
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);

    let again = queue(&desktop, arguments).await;
    assert!(again.get("approver_machine").is_none(), "{again}");
}

#[tokio::test]
async fn request_execution_is_answered_here_and_its_approval_forwards_once() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    let arguments = desktop.delete_arguments();

    let request = desktop
        .agent
        .call_json(
            "request_execution",
            json!({
                "connection_id": desktop.remote_id(),
                "tool_id": "delete_records",
                "params": arguments,
            }),
        )
        .await;
    assert!(desktop.machines.state().opened.is_empty());
    desktop.agent.approve_as_person(&pending_id(&request)).await;

    desktop.agent.call_json("delete_records", arguments).await;

    assert_eq!(desktop.machines.calls_to("delete_records"), 1);
    assert_eq!(desktop.machines.calls_to("request_execution"), 0);
}

#[tokio::test]
async fn execute_script_is_refused_and_never_forwarded() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;

    let direct = desktop
        .refused(
            "execute_script",
            json!({ "connection_id": desktop.remote_id(), "name": "cleanup.sql" }),
        )
        .await;
    assert!(direct.contains("linked machine"), "{direct}");
    assert!(direct.contains("this computer"), "{direct}");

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
    assert!(desktop.machines.state().opened.is_empty());
}

/// Leaves a desktop approval kept for `delete_records`, with the machine's
/// request approved.
async fn approved_on_both(desktop: &Desktop) -> String {
    machine_requires(desktop, "delete_records");
    let arguments = desktop.delete_arguments();

    let local = queue(desktop, arguments.clone()).await;
    desktop.agent.approve_as_person(&pending_id(&local)).await;
    let remote = queue(desktop, arguments).await;
    desktop
        .machines
        .decide_on_machine("machine-pending-1", "approved");
    pending_id(&remote)
}

#[tokio::test]
async fn a_repeat_while_the_machine_waits_keeps_the_same_id() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    machine_requires(&desktop, "delete_records");

    let first = queue(&desktop, desktop.delete_arguments()).await;
    let second = queue(&desktop, desktop.delete_arguments()).await;

    assert_eq!(pending_id(&second), pending_id(&first));
}

#[tokio::test]
async fn a_request_that_ran_is_forgotten() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    machine_requires(&desktop, "delete_records");
    let queued = queue(&desktop, desktop.delete_arguments()).await;
    desktop
        .machines
        .decide_on_machine("machine-pending-1", "approved");
    desktop
        .agent
        .call_json("delete_records", desktop.delete_arguments())
        .await;
    let calls = desktop.machines.calls().len();

    let status = desktop
        .agent
        .call_json(
            "wait_for_approval",
            json!({ "pending_id": pending_id(&queued) }),
        )
        .await;

    assert_eq!(status["status"], json!("not_found"), "{status}");
    assert_eq!(desktop.machines.calls().len(), calls);
}

#[tokio::test]
async fn the_oldest_request_is_dropped_at_the_cap_and_asks_again() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    let dropped = approved_on_both(&desktop).await;
    machine_requires(&desktop, "select_data");
    for table in 0..64 {
        desktop
            .agent
            .call(
                "select_data",
                json!({ "connection_id": desktop.remote_id(), "table": format!("t{table}") }),
            )
            .await;
    }

    let status = desktop
        .agent
        .call_json("wait_for_approval", json!({ "pending_id": dropped }))
        .await;
    assert_eq!(status["status"], json!("not_found"), "{status}");

    let repeated = queue(&desktop, desktop.delete_arguments()).await;
    assert!(repeated.get("approver_machine").is_none(), "{repeated}");
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);
}

#[tokio::test]
async fn a_kept_approval_is_not_used_over_another_link() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    approved_on_both(&desktop).await;
    desktop.machines.state().connections[0].link = Ok("pin-2".to_string());

    let queued = queue(&desktop, desktop.delete_arguments()).await;

    assert!(queued.get("approver_machine").is_none(), "{queued}");
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);
}

#[tokio::test]
async fn a_kept_approval_is_not_used_for_another_connection() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    approved_on_both(&desktop).await;
    let other = MachineConnection::new(MACHINE_ID, MACHINE_NAME);
    desktop
        .machines
        .state()
        .connections
        .push(other.allowed(AGENT, ADMIN_ROLE));

    let mut arguments = desktop.delete_arguments();
    arguments["connection_id"] = json!(other.local_id());
    let queued = queue(&desktop, arguments).await;

    assert!(queued.get("approver_machine").is_none(), "{queued}");
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);
}

#[tokio::test]
async fn a_kept_approval_is_not_used_for_another_tool() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    approved_on_both(&desktop).await;

    let result = desktop
        .agent
        .call("update_records", desktop.delete_arguments())
        .await;

    let queued = queued_content(&result);
    assert!(queued.get("approver_machine").is_none(), "{queued}");
    assert_eq!(desktop.machines.calls_to("update_records"), 0);
}

#[tokio::test]
async fn two_identical_repeats_at_once_send_one() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    approved_on_both(&desktop).await;

    let (first, second) = tokio::join!(
        desktop
            .agent
            .try_call("delete_records", desktop.delete_arguments()),
        desktop
            .agent
            .try_call("delete_records", desktop.delete_arguments()),
    );

    assert_eq!(
        desktop.machines.calls_to("delete_records"),
        2,
        "{first:?} {second:?}"
    );
}

#[tokio::test]
async fn a_kept_approval_survives_a_machine_that_cannot_be_reached() {
    let desktop = start_desktop(ADMIN_ROLE).await;
    approved_on_both(&desktop).await;
    desktop
        .machines
        .state()
        .unreachable
        .insert(MACHINE_ID.to_string());
    desktop.machines.drop_sessions();

    for _ in 0..2 {
        tool_error(&desktop.agent, "delete_records", desktop.delete_arguments()).await;
    }
    assert_eq!(desktop.machines.calls_to("delete_records"), 1);

    desktop.machines.state().unreachable.clear();
    let ran = desktop
        .agent
        .call_json("delete_records", desktop.delete_arguments())
        .await;
    assert_eq!(ran["ran"], json!("delete_records"));
}

#[tokio::test]
async fn an_empty_machine_pending_id_is_not_accepted() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    machine_requires(&desktop, "delete_records");
    desktop.machines.state().empty_pending_id = true;

    let message = tool_error(&desktop.agent, "delete_records", desktop.delete_arguments()).await;

    assert!(message.contains("cannot read"), "{message}");
}
