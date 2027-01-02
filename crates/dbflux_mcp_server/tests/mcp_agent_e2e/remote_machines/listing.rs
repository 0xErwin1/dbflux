//! `list_connections` with linked machines.

use super::*;

async fn listed_text(agent: &Agent) -> String {
    text_content(&agent.call("list_connections", json!({})).await)
}

/// The listing of a desktop with the same local connection and no machines.
async fn without_machines(desktop: &Desktop) -> String {
    let mut state = build_state(ALLOW_ALL_ROLE, None);
    state.profile_manager = desktop.profile_manager.clone();
    state.runtime = desktop.agent.runtime.clone();
    let runtime = state.runtime.clone();
    listed_text(&serve_agent(DbFluxServer::new(state), runtime).await).await
}

#[tokio::test]
async fn without_allowed_remote_connections_the_listing_is_unchanged() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().connections =
        vec![desktop.remote.allowed("another-agent", ALLOW_ALL_ROLE)];

    let listed = listed_text(&desktop.agent).await;

    assert_eq!(listed, without_machines(&desktop).await);
    assert!(listed.contains(&desktop.local_id), "{listed}");
    assert!(desktop.machines.state().opened.is_empty());
}

#[tokio::test]
async fn allowed_remote_connections_are_listed_under_our_id_with_their_machine() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let not_allowed = MachineConnection::new(MACHINE_ID, MACHINE_NAME);
    desktop
        .machines
        .state()
        .connections
        .push(not_allowed.allowed("another-agent", ALLOW_ALL_ROLE));

    let listed = desktop.agent.call_json("list_connections", json!({})).await;

    let connections = listed["connections"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    assert_eq!(connections.len(), 2, "{listed}");
    assert_eq!(connections[0]["id"], json!(desktop.local_id));
    assert_eq!(
        connections[1],
        json!({
            "id": desktop.remote_id(),
            "name": "orders",
            "driver_id": "postgres",
            "kind": "Postgres",
            "machine": MACHINE_NAME,
        })
    );
    assert!(listed.get("unreachable_machines").is_none(), "{listed}");
}

#[tokio::test]
async fn an_unreachable_machine_is_reported_beside_the_connections_that_answer() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    let lost = MachineConnection::new("machine-2", "nas");
    {
        let mut state = desktop.machines.state();
        state.connections.push(lost.allowed(AGENT, ALLOW_ALL_ROLE));
        state.unreachable.insert("machine-2".to_string());
    }

    let listed = desktop.agent.call_json("list_connections", json!({})).await;

    assert_eq!(
        listed["connections"].as_array().map(Vec::len),
        Some(2),
        "{listed}"
    );
    assert_eq!(listed["unreachable_machines"][0]["machine"], json!("nas"));
    assert!(
        listed["unreachable_machines"][0]["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("no route to host")),
        "{listed}"
    );
}

#[tokio::test]
async fn unreadable_machine_permissions_do_not_hide_the_local_connections() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().unreadable = true;

    let listed = desktop.agent.call_json("list_connections", json!({})).await;

    assert_eq!(listed["connections"][0]["id"], json!(desktop.local_id));
    assert!(
        listed["unreachable_machines"][0]["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("broken store")),
        "{listed}"
    );
}

#[tokio::test]
async fn a_machine_whose_link_cannot_be_used_is_reported_and_not_contacted() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().connections[0].link = Err(
        dbflux_mcp_server::remote::RemoteError::NotLinked("its key changed".to_string()),
    );

    let listed = desktop.agent.call_json("list_connections", json!({})).await;

    assert_eq!(
        listed["connections"].as_array().map(Vec::len),
        Some(1),
        "{listed}"
    );
    assert_eq!(
        listed["unreachable_machines"][0]["machine"],
        json!(MACHINE_NAME)
    );
    assert!(desktop.machines.state().opened.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_never_answers_does_not_hold_the_listing() {
    let desktop = start_desktop(ALLOW_ALL_ROLE).await;
    desktop.machines.state().hang_listing = true;

    let listed = desktop.agent.call_json("list_connections", json!({})).await;

    assert_eq!(listed["connections"][0]["id"], json!(desktop.local_id));
    assert!(
        listed["unreachable_machines"][0]["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("in time")),
        "{listed}"
    );
}
