//! SSM tunnels of the daemon. Every test runs in a child process with a
//! temporary `HOME` whose `bin/aws` is first on `PATH`: a script that stands
//! for the CLI and starts a real child, this test binary, standing for the
//! plugin, which forwards the loopback port to a fake database. Nothing
//! reaches a network or a real `~/.aws`.

use std::net::TcpListener;
use std::time::Duration;

use dbflux_core::auth::aws_profile_uuid;
use dbflux_core::{AccessKind, ConnectionProfile, DbConfig, EnvironmentRule};
use dbflux_ipc::driver_protocol::DriverRequestBody;
use serde_json::{Value, json};

use self::fake_cli::{BOUND, Cli, SIGNED_IN, Start, assert_gone, assert_running, isolated};
use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, tunnel_op};
use super::tunnel_policy::{environment, mutations};

mod fake_cli;
mod teardown;
mod testing;
mod tls;

const HOST: &str = "db.internal";

fn ssm_access(profile: &mut ConnectionProfile) {
    let auth = aws_profile_uuid("aws-sso", "team");
    profile.auth_profile_id = Some(auth);
    profile.access_kind = Some(AccessKind::Managed {
        provider: "aws-ssm".to_string(),
        params: [
            ("instance_id", "i-0123456789abcdef0".to_string()),
            ("region", "us-east-1".to_string()),
            ("remote_port", "6432".to_string()),
            ("auth_profile_id", auth.to_string()),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect(),
    });
    if let DbConfig::Postgres { host, .. } = &mut profile.config {
        *host = HOST.to_string();
    }
}

/// A daemon whose one profile reaches `db.internal` through SSM.
async fn daemon(setup: ProfileSetup) -> Harness {
    daemon_with(FakeDatabase::new(), setup).await
}

async fn daemon_with(database: FakeDatabase, setup: ProfileSetup) -> Harness {
    let setup = ProfileSetup {
        aws: true,
        with_profile_store: true,
        ..setup
    };
    let harness = Harness::start_with(database, setup).await;
    harness
        .server
        .state
        .auth_profile_manager
        .write()
        .await
        .items = dbflux_aws::AwsSsoAuthProvider::new().reflect_profiles();
    ssm_access(&mut harness.server.state.profile_manager.write().await.profiles[0]);
    harness
}

fn browse(session_id: &str) -> Value {
    json!({"op": "browse_schema", "session_id": session_id})
}

async fn connect(harness: &Harness, peer: &mut Peer) -> (String, Value) {
    let session_id = peer.open_session(&harness.profile_id).await;
    let reply = peer.call(browse(&session_id)).await;
    (session_id, reply)
}

fn assert_connected(reply: &Value) {
    assert_eq!(reply["type"], "schema", "{reply}");
}

fn assert_no_cli_output(harness_text: &str) {
    assert!(!harness_text.contains("SECRET-OUTPUT"), "{harness_text}");
    assert!(!harness_text.contains("fake-token"), "{harness_text}");
}

async fn audit_text(harness: &Harness) -> String {
    harness
        .audit_rows()
        .await
        .iter()
        .map(|row| format!("{row:?}\n"))
        .collect()
}

#[tokio::test]
async fn an_operator_connects_through_the_tunnel_and_closing_the_session_ends_it() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;

    let (session_id, reply) = connect(&harness, &mut peer).await;

    assert_connected(&reply);
    {
        let transported = harness.database.transported.lock().expect("transported");
        let connected = transported.first().expect("connected over a stream");
        assert_eq!(connected.profile.access_kind, None);
        assert_eq!(connected.profile.config.host_port(), Some((HOST, 5432)));
        assert_eq!(
            connected.route,
            "SSM tunnel through i-0123456789abcdef0 in us-east-1"
        );
        assert_eq!(connected.dialled, Ok(()));
    }
    let arguments = cli.read("args");
    let parameters: Value = serde_json::from_str(
        arguments
            .lines()
            .skip_while(|line| *line != "--parameters")
            .nth(1)
            .expect("the parameters"),
    )
    .expect("JSON parameters");
    assert_eq!(parameters["host"], json!([HOST]));
    assert_eq!(parameters["portNumber"], json!(["6432"]));
    let environment = cli.read("env");
    assert!(environment.lines().any(|line| line == "AWS_PROFILE=team"));
    assert!(!environment.contains("AWS_EC2_METADATA_DISABLED"));
    let audit = audit_text(&harness).await;
    assert!(audit.contains("egress_hop"), "{audit}");
    assert!(
        audit.contains("SSM tunnel through i-0123456789abcdef0"),
        "{audit}"
    );
    assert_no_cli_output(&audit);
    let group = *cli.groups().first().expect("a tunnel");
    assert_running(group).await;

    let closed = peer
        .call(json!({"op": "close_session", "session_id": session_id}))
        .await;

    assert_eq!(closed["type"], "session_closed", "{closed}");
    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn the_driver_tunnel_connects_through_ssm_and_a_disconnect_ends_it() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let reply = peer
        .call(tunnel_op(&session_id, &DriverRequestBody::ListDatabases))
        .await;

    assert_eq!(reply["type"], "driver_response", "{reply}");
    assert_running(*cli.groups().first().expect("a tunnel")).await;

    drop(peer);

    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn two_connections_have_a_tunnel_each() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;

    let (first, one) = connect(&harness, &mut peer).await;
    let (second, two) = connect(&harness, &mut peer).await;

    assert_connected(&one);
    assert_connected(&two);
    let groups = cli.groups();
    assert_eq!(groups.len(), 2, "{groups:?}");

    peer.call(json!({"op": "close_session", "session_id": first}))
        .await;
    assert_gone(&groups[..1]).await;
    assert_running(groups[1]).await;
    assert_connected(&peer.call(browse(&second)).await);

    peer.call(json!({"op": "close_session", "session_id": second}))
        .await;
    assert_gone(&groups).await;
}

#[tokio::test]
async fn a_missing_session_is_login_required_and_no_tunnel_starts() {
    let start = Start {
        signed_in: false,
        cli: true,
    };
    let Some(home) = isolated(start) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;

    let (_, reply) = connect(&harness, &mut peer).await;

    assert_eq!(reply["type"], "login_required", "{reply}");
    assert_eq!(reply["auth_profile"], "team", "{reply}");
    assert_eq!(cli.read("args"), "", "the CLI was started");
}

async fn assert_connect_fails(harness: &Harness, expected: &str) {
    let mut peer = harness.full_peer().await;

    let (_, reply) = connect(harness, &mut peer).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    let message = reply["message"].as_str().expect("a message");
    assert!(message.contains(expected), "{message}");
    assert_no_cli_output(&reply.to_string());
    assert_no_cli_output(&audit_text(harness).await);
    assert!(
        harness.database.calls().is_empty(),
        "the driver was reached"
    );
}

async fn assert_the_cli_failure(mode: &str, expected: &str) {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    cli.set("mode", mode);
    let harness = daemon(ProfileSetup::default()).await;

    assert_connect_fails(&harness, expected).await;

    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn a_missing_plugin_is_named() {
    assert_the_cli_failure("no-plugin", "needs `session-manager-plugin`").await;
}

#[tokio::test]
async fn an_access_denied_by_aws_is_named() {
    assert_the_cli_failure("denied", "AWS denied access to start the SSM session").await;
}

#[tokio::test]
async fn an_instance_that_is_not_connected_is_named() {
    assert_the_cli_failure("offline", "not connected to Systems Manager").await;
}

#[tokio::test]
async fn another_cli_failure_gives_its_status_only() {
    assert_the_cli_failure("broken", "exited with status 3").await;
}

#[tokio::test]
async fn a_missing_cli_is_named() {
    let start = Start {
        signed_in: true,
        cli: false,
    };
    let Some(_home) = isolated(start) else {
        return;
    };
    let harness = daemon(ProfileSetup::default()).await;

    assert_connect_fails(&harness, "needs the AWS CLI (`aws`)").await;
}

fn short_limit() -> ProfileSetup {
    ProfileSetup {
        ssm_ready_limit: Some(Duration::from_secs(1)),
        ..ProfileSetup::default()
    }
}

#[tokio::test]
async fn a_tunnel_that_does_not_come_up_times_out_and_is_ended() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    cli.set("mode", "silent");
    let harness = daemon(short_limit()).await;

    assert_connect_fails(&harness, "did not come up within 1 seconds").await;

    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn a_port_another_process_took_is_never_dialled() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    cli.set("mode", "silent");
    let harness = daemon(ProfileSetup {
        ssm_ready_limit: Some(Duration::from_secs(3)),
        ..ProfileSetup::default()
    })
    .await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    let waiting = peer.send(browse(&session_id)).await;
    // This process is not in the tunnel's group.
    let thief = TcpListener::bind(("127.0.0.1", cli.number::<u16>("port").await))
        .expect("take the port first");
    thief.set_nonblocking(true).expect("nonblocking");

    let reply = peer.answer(waiting).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert!(thief.accept().is_err(), "the daemon dialled the thief");
    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn a_cancel_ends_a_tunnel_that_is_starting() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    cli.set("mode", "silent");
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    let waiting = peer.send(browse(&session_id)).await;
    cli.number::<u16>("port").await;

    let cancelled = peer
        .call(json!({"op": "cancel_statement", "session_id": session_id}))
        .await;
    let reply = peer.answer(waiting).await;

    assert_eq!(cancelled["outcome"], "requested", "{cancelled}");
    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert!(reply.to_string().contains("cancelled"), "{reply}");
    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn a_disconnect_ends_a_tunnel_that_is_starting() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    cli.set("mode", "silent");
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;
    peer.send(browse(&session_id)).await;
    cli.number::<u16>("port").await;

    drop(peer);

    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn the_daemons_shutdown_ends_every_tunnel_and_refuses_new_ones() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let (_, reply) = connect(&harness, &mut peer).await;
    assert_connected(&reply);

    harness.ssm_tunnels.close();

    assert_gone(&cli.groups()).await;
    let (_, after) = connect(&harness, &mut peer).await;
    assert_eq!(after["code"], "connect_failed", "{after}");
    assert_eq!(cli.groups().len(), 1, "a tunnel started after the shutdown");
}

#[tokio::test]
async fn removing_the_connection_ends_its_tunnel() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let (_, reply) = connect(&harness, &mut peer).await;
    assert_connected(&reply);

    let removed = peer
        .call(json!({"op": "remove_profile", "profile_id": harness.profile_id}))
        .await;

    assert_eq!(removed["type"], "profile_removed", "{removed}");
    assert_gone(&cli.groups()).await;
}

/// Kills a tunnel this test started and waits for it to be gone.
async fn kill_tunnel(group: i32) {
    // Not `kill -9 -- -group`: the `sh` of Debian and Ubuntu refuses the `--`.
    let killed = std::process::Command::new("sh")
        .args(["-c", &format!("kill -9 -{group}")])
        .status()
        .expect("kill the tunnel");
    assert!(killed.success());
    assert_gone(&[group]).await;
}

#[tokio::test]
async fn a_tunnel_that_dies_is_reported_and_the_next_use_opens_another() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let mut peer = harness.full_peer().await;
    let (session_id, reply) = connect(&harness, &mut peer).await;
    assert_connected(&reply);
    let group = *cli.groups().first().expect("a tunnel");
    kill_tunnel(group).await;

    let failed = peer.call(browse(&session_id)).await;

    assert_eq!(failed["code"], "connect_failed", "{failed}");
    let message = failed["message"].as_str().expect("a message");
    assert!(
        message.contains("SSM tunnel to db.internal:6432 ended"),
        "{message}"
    );
    assert_connected(&peer.call(browse(&session_id)).await);
    assert_eq!(cli.groups().len(), 2);
}

#[tokio::test]
async fn a_write_still_gets_its_challenge_when_the_tunnel_has_died() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(environment(EnvironmentRule::TypedConfirmation)).await;
    let mut peer = harness.full_peer().await;
    let (session_id, reply) = connect(&harness, &mut peer).await;
    assert_connected(&reply);
    let group = *cli.groups().first().expect("a tunnel");
    kill_tunnel(group).await;

    let (_, write, call) = mutations().remove(0);
    let written = || harness.database.calls().iter().any(|made| made == call);
    let mut write = tunnel_op(&session_id, &write);
    let reply = peer.call(write.clone()).await;

    assert_eq!(reply["code"], "confirmation_required", "{reply}");
    assert!(!written(), "it ran unconfirmed");

    write["confirmation"] = json!({
        "token": reply["confirmation"]["token"],
        "phrase": reply["confirmation"]["phrase"],
    });
    let reply = peer.call(write).await;

    assert_ne!(reply["type"], "error", "{reply}");
    assert!(written());
    assert_eq!(cli.groups().len(), 2, "the confirmed write opens a tunnel");
}

#[tokio::test]
async fn a_connect_that_fails_behind_the_tunnel_ends_it() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    // The fake driver dials 5432, which this tunnel does not lead to.
    if let DbConfig::Postgres { port, .. } =
        &mut harness.server.state.profile_manager.write().await.profiles[0].config
    {
        *port = 6000;
    }
    let mut peer = harness.full_peer().await;

    let (_, reply) = connect(&harness, &mut peer).await;

    assert_eq!(reply["code"], "connect_failed", "{reply}");
    assert!(
        reply.to_string().contains("leads to db.internal:6000 only"),
        "{reply}"
    );
    assert_gone(&cli.groups()).await;
}

#[tokio::test]
async fn a_driver_that_takes_no_stream_is_refused_before_any_tunnel() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup {
        driver_without_streams: true,
        ..ProfileSetup::default()
    })
    .await;
    let mut peer = harness.full_peer().await;
    let session_id = peer.open_session(&harness.profile_id).await;

    let reply = peer.call(browse(&session_id)).await;

    assert_eq!(reply["code"], "egress_unverifiable", "{reply}");
    assert!(reply.to_string().contains("an SSM tunnel"), "{reply}");
    assert_eq!(cli.read("args"), "", "the CLI was started");
}

/// An MCP client served as the daemon serves an agent.
async fn agent(harness: &Harness) -> rmcp::service::RunningService<rmcp::RoleClient, ()> {
    use dbflux_mcp::{ConnectionPolicyAssignmentDto, TrustedClientDto};
    use dbflux_policy::{ConnectionPolicyAssignment, PolicyBindingScope};

    let id = "ssm-agent";
    {
        let mut runtime = harness.server.state.runtime.write().await;
        for role in dbflux_mcp::builtin_roles() {
            runtime.upsert_role_mut(role).expect("a role");
        }
        for policy in dbflux_mcp::builtin_policies() {
            runtime.upsert_policy_mut(policy).expect("a policy");
        }
        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: id.to_string(),
                name: id.to_string(),
                issuer: None,
                active: true,
            })
            .expect("trust the agent");
        for scope in [String::new(), harness.profile_id.clone()] {
            runtime
                .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                    connection_id: scope.clone(),
                    assignments: vec![ConnectionPolicyAssignment {
                        actor_id: id.to_string(),
                        scope: PolicyBindingScope {
                            connection_id: scope,
                        },
                        role_ids: vec!["builtin/read-only".to_string()],
                        policy_ids: vec![],
                    }],
                })
                .expect("assign the role");
        }
    }
    let server = dbflux_mcp_server::daemon::DaemonServer::new(
        harness.server.state.clone(),
        dbflux_mcp_server::daemon::DaemonLimits::new(4, Duration::from_secs(60)),
    );
    let (daemon_side, client_side) = tokio::net::UnixStream::pair().expect("pair");
    let uid = dbflux_ipc::daemon_socket::current_uid();
    tokio::spawn(async move {
        if let Err(error) = server.serve_peer(daemon_side, uid, id).await {
            eprintln!("{error}");
        }
    });
    let (read, write) = tokio::io::split(client_side);
    tokio::time::timeout(BOUND, rmcp::serve_client((), (read, write)))
        .await
        .expect("the handshake ends")
        .expect("the handshake")
}

/// The result of an agent's tool call, as text.
async fn agent_call(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ()>,
    tool: &str,
    profile_id: &str,
) -> String {
    let params: rmcp::model::CallToolRequestParams =
        serde_json::from_value(json!({"name": tool, "arguments": {"connection_id": profile_id}}))
            .expect("params");
    let result = tokio::time::timeout(BOUND, client.peer().call_tool(params))
        .await
        .expect("the tool call ends");
    format!("{result:?}")
}

#[tokio::test]
async fn an_agent_connects_through_the_tunnel_and_disconnecting_ends_it() {
    let Some(home) = isolated(SIGNED_IN) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let client = agent(&harness).await;

    let connected = agent_call(&client, "connect", &harness.profile_id).await;

    let group = *cli
        .groups()
        .first()
        .unwrap_or_else(|| panic!("no tunnel: {connected}"));
    assert_eq!(
        harness
            .database
            .transported
            .lock()
            .expect("transported")
            .len(),
        1,
        "{connected}"
    );
    assert_running(group).await;

    let disconnected = agent_call(&client, "disconnect", &harness.profile_id).await;

    assert_gone(&cli.groups()).await;
    drop(disconnected);
}

#[tokio::test]
async fn an_agent_without_a_session_is_told_to_log_in_and_no_tunnel_starts() {
    let start = Start {
        signed_in: false,
        cli: true,
    };
    let Some(home) = isolated(start) else {
        return;
    };
    let cli = Cli::new(&home);
    let harness = daemon(ProfileSetup::default()).await;
    let client = agent(&harness).await;

    let reply = agent_call(&client, "connect", &harness.profile_id).await;

    assert!(
        reply.contains("Login required for auth profile 'team'"),
        "{reply}"
    );
    assert_eq!(cli.read("args"), "", "the CLI was started");
}
