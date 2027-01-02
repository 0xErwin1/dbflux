//! Connections of linked machines, driven through the public tool-call path
//! with a fake machine.

#![expect(
    clippy::indexing_slicing,
    reason = "test code reads JSON the test or the server built; a missing key is Null and \
        fails the assertion"
)]

use super::*;

mod approvals;
mod classes;
mod fake;
mod gates;
mod listing;

use fake::{FakeMachines, MACHINE_ID, MACHINE_NAME, MachineConnection};

const APPROVE_ALL_ROLE: &str = "e2e/approve-all";

/// A desktop with one local SQLite connection and one allowed connection of a
/// linked machine.
struct Desktop {
    agent: Agent,
    machines: FakeMachines,
    remote: MachineConnection,
    local_id: String,
    profile_manager: Arc<RwLock<ProfileManager>>,
    _directory: tempfile::TempDir,
}

/// Starts a desktop whose client holds `role` on the remote connection.
async fn start_desktop(role: &str) -> Desktop {
    start_desktop_as(role, AGENT).await
}

#[expect(
    clippy::expect_used,
    reason = "fixture: a directory or a policy that cannot be created aborts the test"
)]
async fn start_desktop_as(role: &str, client_id: &str) -> Desktop {
    let directory = tempfile::tempdir().expect("create a temporary directory");
    let profile = sqlite_profile(&directory);
    let local_id = profile.id.to_string();

    let machines = FakeMachines::default();
    let remote = MachineConnection::new(MACHINE_ID, MACHINE_NAME);
    machines.state().connections = vec![remote.allowed(client_id, role)];

    let mut state = build_state(ALLOW_ALL_ROLE, Some((sqlite_driver(), profile)));
    state.client_id = client_id.to_string();
    let runtime = state.runtime.clone();
    let profile_manager = state.profile_manager.clone();
    add_approve_all_role(&mut *runtime.write().await);

    let server = DbFluxServer::new(state).with_remote_connections(Arc::new(machines.clone()));
    Desktop {
        agent: serve_agent(server, runtime).await,
        machines,
        remote,
        local_id,
        profile_manager,
        _directory: directory,
    }
}

#[expect(
    clippy::expect_used,
    reason = "fixture: a policy that cannot be registered aborts the test"
)]
fn add_approve_all_role(runtime: &mut McpRuntime) {
    let mut policy = builtin_policies()
        .into_iter()
        .find(|policy| policy.id == ADMIN_ROLE)
        .expect("the built-in admin policy exists");
    policy.id = APPROVE_ALL_ROLE.to_string();
    policy.allowed_classes.clear();
    policy.approval_classes = [
        "metadata",
        "read",
        "write",
        "destructive",
        "admin_safe",
        "admin",
        "admin_destructive",
    ]
    .map(str::to_string)
    .to_vec();
    runtime.upsert_policy_mut(policy).expect("register policy");
    runtime
        .upsert_role_mut(PolicyRoleDto {
            id: APPROVE_ALL_ROLE.to_string(),
            policy_ids: vec![APPROVE_ALL_ROLE.to_string()],
        })
        .expect("register role");
}

impl Desktop {
    fn remote_id(&self) -> String {
        self.remote.local_id()
    }

    fn delete_arguments(&self) -> Value {
        json!({ "connection_id": self.remote_id(), "table": "items", "where": { "id": 1 } })
    }

    /// The message of a call that must be refused without the machine hearing
    /// of it.
    #[expect(
        clippy::panic,
        reason = "asserts a refusal; a success or a transport failure must abort the test"
    )]
    async fn refused(&self, tool: &str, arguments: Value) -> String {
        let before = self.machines.calls().len();
        let message = match self.agent.try_call(tool, arguments).await {
            Err(rmcp::ServiceError::McpError(error)) => error.message.to_string(),
            other => panic!("'{tool}' should be refused, got {other:?}"),
        };
        assert_eq!(
            self.machines.calls().len(),
            before,
            "a refused call must send nothing to the machine"
        );
        message
    }

    #[expect(
        clippy::expect_used,
        reason = "reading the in-memory audit store cannot fail in a healthy test"
    )]
    async fn audit(&self) -> Vec<dbflux_storage::repositories::audit::AuditEventDto> {
        self.agent
            .runtime
            .read()
            .await
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("query the audit store")
    }
}

impl Desktop {
    /// The one audit row of a refusal: tool, connection, code and machine.
    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "asserts the shape of the audit trail; anything else must abort the test"
    )]
    async fn refusal_row(&self, tool: &str) -> (String, String, String) {
        let mut rows: Vec<_> = self
            .audit()
            .await
            .into_iter()
            .filter(|event| {
                event.outcome.as_deref() == Some("failure")
                    && event.object_id.as_deref() == Some(tool)
            })
            .collect();
        let Some(row) = rows.pop() else {
            panic!("no refusal of '{tool}' was audited");
        };
        assert!(rows.is_empty(), "'{tool}' was audited more than once");

        let details: Value = serde_json::from_str(row.details_json.as_deref().expect("details"))
            .expect("details are JSON");
        (
            row.connection_id.unwrap_or_default(),
            row.error_code.unwrap_or_default(),
            details["machine"].as_str().unwrap_or_default().to_string(),
        )
    }
}

/// The structured content of a call queued for approval.
#[expect(
    clippy::expect_used,
    reason = "asserts the queued shape; anything else must abort the test"
)]
fn queued_content(result: &CallToolResult) -> Value {
    let content = result
        .structured_content
        .clone()
        .expect("a queued call carries structured content");
    assert_eq!(content["code"], json!("approval_required"), "{content}");
    content
}
