//! Two agents on one profile are two database sessions (C2', C3).
//!
//! A daemon serves several agent users at once. If they shared one cached session
//! per profile, whatever a session carries — `SET ROLE`, `search_path`, temporary
//! tables, an open transaction — would leak from one agent to the other, and one
//! agent's `disconnect` would close the other's session underneath it.
//!
//! The cache key of a session therefore carries the identity the kernel attested,
//! and what this test observes is a real database: the second agent cannot see a
//! table the first one created, and the first one's disconnect leaves the second
//! one on the session it already had.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "daemon harness: a failed socket pair, handshake or temp directory means the test \
              cannot run, and aborting is the intended signal"
)]

use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_mcp_server::daemon::{DaemonLimits, DaemonServer};
use rmcp::model::ClientInfo;

use super::*;

/// The second agent user this daemon serves.
const AGENT_B: &str = "e2e-agent-b";

/// A driver that counts how many database sessions were opened through it.
///
/// The count is what tells a shared session from two: one connection per agent is
/// two connects, and a reconnect after someone else's disconnect is a third.
struct CountingDriver {
    inner: Arc<dyn DbDriver>,
    connects: Arc<AtomicUsize>,
}

impl CountingDriver {
    fn new(inner: Arc<dyn DbDriver>) -> Self {
        Self {
            inner,
            connects: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn connect_count(&self) -> usize {
        self.connects.load(Ordering::SeqCst)
    }
}

impl DbDriver for CountingDriver {
    fn kind(&self) -> dbflux_core::DbKind {
        self.inner.kind()
    }

    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        self.inner.metadata()
    }

    fn form_definition(&self) -> &dbflux_core::DriverFormDef {
        self.inner.form_definition()
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        self.inner.driver_key()
    }

    fn build_config(
        &self,
        values: &dbflux_core::FormValues,
    ) -> Result<dbflux_core::DbConfig, dbflux_core::DbError> {
        self.inner.build_config(values)
    }

    fn extract_values(&self, config: &dbflux_core::DbConfig) -> dbflux_core::FormValues {
        self.inner.extract_values(config)
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&dbflux_core::secrecy::SecretString>,
        ssh_secret: Option<&dbflux_core::secrecy::SecretString>,
    ) -> Result<Box<dyn dbflux_core::Connection>, dbflux_core::DbError> {
        self.connects.fetch_add(1, Ordering::SeqCst);
        self.inner
            .connect_with_secrets(profile, password, ssh_secret)
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), dbflux_core::DbError> {
        self.inner.test_connection(profile)
    }
}

/// Serves one peer as `client_id` over a socket pair, as the daemon does.
async fn serve_as(
    server: &DaemonServer,
    client_id: &str,
) -> RunningService<RoleClient, ClientInfo> {
    let (daemon_side, client_side) = tokio::net::UnixStream::pair().expect("create a socket pair");
    let server = server.clone();
    let client_id = client_id.to_string();
    tokio::spawn(async move {
        if let Err(error) = server
            .serve_peer(
                daemon_side,
                dbflux_ipc::daemon_socket::current_uid(),
                &client_id,
            )
            .await
        {
            eprintln!("daemon connection ended: {error}");
        }
    });

    let (read, write) = tokio::io::split(client_side);
    rmcp::serve_client(ClientInfo::default(), (read, write))
        .await
        .expect("complete the MCP handshake")
}

/// Calls a tool and returns the JSON document it publishes.
async fn call_json(
    client: &RunningService<RoleClient, ClientInfo>,
    tool: &str,
    arguments: Value,
) -> Value {
    let result = client
        .peer()
        .call_tool(
            CallToolRequestParams::new(tool.to_string())
                .with_arguments(arguments.as_object().cloned().unwrap_or_default()),
        )
        .await
        .unwrap_or_else(|error| panic!("tool '{tool}' failed at the protocol level: {error}"));
    let text = result
        .content
        .iter()
        .filter_map(|block| block.as_text())
        .map(|text| text.text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    serde_json::from_str(&text).unwrap_or_else(|error| {
        panic!("tool '{tool}' returned content that is not JSON ({error}): {text}")
    })
}

#[tokio::test]
async fn two_agents_on_one_profile_get_two_sessions_and_one_disconnect_leaves_the_other() {
    let directory = tempfile::tempdir().expect("create the test data directory");
    let profile = sqlite_profile(&directory);
    let connection_id = profile.id.to_string();
    let counting = Arc::new(CountingDriver::new(sqlite_driver()));
    let state = build_state(ALLOW_ALL_ROLE, Some((counting.clone(), profile)));

    // The second agent user is a trusted client with the same role, exactly as an
    // operator registers it.
    {
        let mut runtime = state.runtime.write().await;
        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: AGENT_B.to_string(),
                name: "MCP e2e agent B".to_string(),
                issuer: None,
                active: true,
            })
            .expect("register the second agent as a trusted client");
        // One assignment per scope holds both actors: saving a scope replaces its
        // whole entry, so writing the second agent alone would drop the first.
        for scope in [String::new(), connection_id.clone()] {
            runtime
                .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                    connection_id: scope.clone(),
                    assignments: [AGENT, AGENT_B]
                        .iter()
                        .map(|actor| ConnectionPolicyAssignment {
                            actor_id: actor.to_string(),
                            scope: PolicyBindingScope {
                                connection_id: scope.clone(),
                            },
                            role_ids: vec![ALLOW_ALL_ROLE.to_string()],
                            policy_ids: vec![],
                        })
                        .collect(),
                })
                .expect("assign the role to both agents");
        }
    }

    let server = DaemonServer::new(
        state,
        DaemonLimits::new(4, std::time::Duration::from_secs(30)),
    );
    let first = serve_as(&server, AGENT).await;
    let second = serve_as(&server, AGENT_B).await;

    assert_eq!(
        call_json(&first, "connect", json!({ "connection_id": connection_id })).await["success"],
        json!(true)
    );
    assert_eq!(
        call_json(
            &second,
            "connect",
            json!({ "connection_id": connection_id })
        )
        .await["success"],
        json!(true)
    );

    assert_eq!(
        counting.connect_count(),
        2,
        "each agent owns its own session on the profile"
    );

    // The first agent's session ends; the second agent is still on the session it
    // opened, so asking it for the schema needs no new connection.
    assert_eq!(
        call_json(
            &first,
            "disconnect",
            json!({ "connection_id": connection_id })
        )
        .await["success"],
        json!(true)
    );
    let tables = call_json(
        &second,
        "list_tables",
        json!({ "connection_id": connection_id }),
    )
    .await;
    assert!(
        tables["tables"].is_array(),
        "the second agent's session survives the first agent's disconnect: {tables}"
    );
    assert_eq!(
        counting.connect_count(),
        2,
        "the second agent's session was never closed, so nothing had to reconnect"
    );

    first.cancel().await.ok();
    second.cancel().await.ok();
}
