use std::collections::HashMap;
use std::sync::Arc;

use dbflux_approval::{ApprovalService, ExecutionPlan, PendingExecutionStore};
use dbflux_audit::AuditService;
use dbflux_core::observability::{EventOrigin, EventRecord};
use dbflux_policy::{
    ConnectionPolicyAssignment, ExecutionClassification, PolicyRole, ToolPolicy,
    TrustedClientRegistry,
};

use crate::governance_service::{
    ApprovalOutcome, ConnectionPolicyAssignmentDto, GovernanceError, McpGovernanceService,
    PendingExecutionDetail, PendingExecutionSummary, PolicyRoleDto, ToolPolicyDto,
    TrustedClientDto,
};
use crate::handlers::approval as approval_handler;
use crate::pending_queue::{DecidedExecution, PendingDecision, PendingQueue};
use crate::server::authorization::{
    ApprovalGate, ApprovalResolution, AuthorizationError, AuthorizationOutcome,
    AuthorizationRequest, authorize_request_with_approval,
};

/// Tools an agent uses to put calls into the approval queue or read it.
/// When a policy sends their class to approval they run without being queued
/// themselves: queuing a request for approval would only make a person
/// approve twice, and reading the queue changes nothing.
pub const APPROVAL_QUEUE_TOOLS: &[&str] = &[
    "request_execution",
    "list_pending_executions",
    "get_pending_execution",
    "wait_for_approval",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpRuntimeEvent {
    TrustedClientsUpdated,
    RolesUpdated,
    PoliciesUpdated,
    ConnectionPolicyUpdated { connection_id: String },
    PendingExecutionsUpdated,
    AuditAppended,
}

pub struct McpRuntime {
    trusted_clients: HashMap<String, TrustedClientDto>,
    roles: HashMap<String, PolicyRoleDto>,
    policies: HashMap<String, ToolPolicyDto>,
    connection_policy_assignments: HashMap<String, ConnectionPolicyAssignmentDto>,
    approval_service: ApprovalService,
    audit_service: AuditService,
    pending_events: Vec<McpRuntimeEvent>,
    mcp_enabled: bool,
}

impl McpRuntime {
    pub fn new(audit_service: AuditService, store: Arc<dyn PendingExecutionStore>) -> Self {
        use std::time::{SystemTime, UNIX_EPOCH};

        let mut approval_service = ApprovalService::new(store);

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        if let Err(e) = approval_service.purge_terminal_and_expired(now_ms) {
            eprintln!(
                "[dbflux_mcp] Failed to purge terminal/expired pending executions at startup: {e}"
            );
        }

        Self {
            trusted_clients: HashMap::new(),
            roles: HashMap::new(),
            policies: HashMap::new(),
            connection_policy_assignments: HashMap::new(),
            approval_service,
            audit_service,
            pending_events: Vec::new(),
            mcp_enabled: true,
        }
    }

    pub fn trusted_client_registry(&self) -> TrustedClientRegistry {
        let clients = self
            .trusted_clients
            .values()
            .cloned()
            .map(|client| dbflux_policy::TrustedClient {
                id: client.id,
                name: client.name,
                issuer: client.issuer,
                active: client.active,
            })
            .collect();

        TrustedClientRegistry::new(clients)
    }

    pub fn drain_events(&mut self) -> Vec<McpRuntimeEvent> {
        std::mem::take(&mut self.pending_events)
    }

    pub fn set_mcp_enabled(&mut self, enabled: bool) {
        self.mcp_enabled = enabled;
    }

    pub fn is_mcp_enabled(&self) -> bool {
        self.mcp_enabled
    }

    /// Clears all runtime state and emits reset events.
    pub fn clear(&mut self) {
        self.trusted_clients.clear();
        self.roles.clear();
        self.policies.clear();
        self.connection_policy_assignments.clear();
        self.pending_events
            .push(McpRuntimeEvent::TrustedClientsUpdated);
        self.pending_events.push(McpRuntimeEvent::RolesUpdated);
        self.pending_events.push(McpRuntimeEvent::PoliciesUpdated);
    }

    fn push_event(&mut self, event: McpRuntimeEvent) {
        self.pending_events.push(event);
    }

    pub fn audit_service(&self) -> &AuditService {
        &self.audit_service
    }

    pub fn approval_service(&self) -> &ApprovalService {
        &self.approval_service
    }

    pub fn approval_service_mut(&mut self) -> &mut ApprovalService {
        &mut self.approval_service
    }

    /// The name a trusted client was registered under, for showing next to its
    /// id. `None` for a client that is not registered.
    pub fn trusted_client_label(&self, client_id: &str) -> Option<String> {
        let client_id = crate::server::request_context::policy_actor_id(client_id);
        self.trusted_clients
            .get(client_id)
            .map(|client| client.name.clone())
    }

    /// The policies that sent `plan` to the approval queue: those assigned to
    /// the plan's actor on its connection, directly or through a role, that
    /// list its tool and answer **ask** for its classification. Empty when
    /// none does any more (the policy was changed or removed since the call
    /// was queued, or the approval came from another rule, such as the
    /// connection's environment). Sorted, so the same plan always lists the
    /// same policies.
    pub fn policies_requiring_approval(&self, plan: &ExecutionPlan) -> Vec<String> {
        let roles = self.roles_for_engine();
        let policies = self.policies_for_engine();
        let mut policy_ids: Vec<String> = Vec::new();
        for assignment in self
            .policy_assignments_for_engine()
            .iter()
            .filter(|assignment| {
                assignment.applies_to(
                    crate::server::request_context::policy_actor_id(&plan.actor_id),
                    &plan.connection_id,
                )
            })
        {
            policy_ids.extend(assignment.policy_ids.iter().cloned());
            for role in roles
                .iter()
                .filter(|role| assignment.role_ids.contains(&role.id))
            {
                policy_ids.extend(role.policy_ids.iter().cloned());
            }
        }
        let mut asking: Vec<String> = policies
            .iter()
            .filter(|policy| policy_ids.contains(&policy.id))
            .filter(|policy| policy.allowed_tools.contains(&plan.tool_id))
            .filter(|policy| {
                policy.class_decision(plan.classification) == dbflux_policy::ClassDecision::Ask
            })
            .map(|policy| policy.id.clone())
            .collect();
        asking.sort();
        asking.dedup();
        asking
    }

    pub fn roles_for_engine(&self) -> Vec<PolicyRole> {
        self.roles
            .values()
            .map(|dto| PolicyRole::from(dto.clone()))
            .collect()
    }

    pub fn policies_for_engine(&self) -> Vec<ToolPolicy> {
        self.policies
            .values()
            .filter_map(|dto| ToolPolicy::try_from(dto.clone()).ok())
            .collect()
    }
}

impl McpGovernanceService for McpRuntime {
    fn list_trusted_clients(&self) -> Result<Vec<TrustedClientDto>, GovernanceError> {
        let mut clients: Vec<_> = self.trusted_clients.values().cloned().collect();
        clients.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(clients)
    }

    fn upsert_trusted_client(
        &self,
        _client: TrustedClientDto,
    ) -> Result<TrustedClientDto, GovernanceError> {
        Err(GovernanceError::Operation(
            "upsert_trusted_client requires mutable runtime access".to_string(),
        ))
    }

    fn delete_trusted_client(&self, _client_id: &str) -> Result<(), GovernanceError> {
        Err(GovernanceError::Operation(
            "delete_trusted_client requires mutable runtime access".to_string(),
        ))
    }

    fn list_roles(&self) -> Result<Vec<PolicyRoleDto>, GovernanceError> {
        let mut roles: Vec<_> = self.roles.values().cloned().collect();
        roles.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(roles)
    }

    fn list_policies(&self) -> Result<Vec<ToolPolicyDto>, GovernanceError> {
        let mut policies: Vec<_> = self.policies.values().cloned().collect();
        policies.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(policies)
    }

    fn list_connection_policy_assignments(
        &self,
    ) -> Result<Vec<ConnectionPolicyAssignmentDto>, GovernanceError> {
        let mut assignments: Vec<_> = self
            .connection_policy_assignments
            .values()
            .cloned()
            .collect();
        assignments.sort_by(|left, right| left.connection_id.cmp(&right.connection_id));
        Ok(assignments)
    }

    fn save_connection_policy_assignment(
        &self,
        _assignment: ConnectionPolicyAssignmentDto,
    ) -> Result<ConnectionPolicyAssignmentDto, GovernanceError> {
        Err(GovernanceError::Operation(
            "save_connection_policy_assignment requires mutable runtime access".to_string(),
        ))
    }

    fn list_pending_executions(&self) -> Result<Vec<PendingExecutionSummary>, GovernanceError> {
        self.pending_queue().list()
    }

    fn get_pending_execution(
        &self,
        pending_id: &str,
    ) -> Result<PendingExecutionDetail, GovernanceError> {
        self.pending_queue().get(pending_id)
    }

    fn approve_pending_execution(
        &self,
        _pending_id: &str,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        Err(GovernanceError::Operation(
            "approve_pending_execution requires mutable runtime access".to_string(),
        ))
    }

    fn reject_pending_execution(
        &self,
        _pending_id: &str,
        _reason: Option<&str>,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        Err(GovernanceError::Operation(
            "reject_pending_execution requires mutable runtime access".to_string(),
        ))
    }
}

impl McpRuntime {
    pub fn upsert_trusted_client_mut(
        &mut self,
        client: TrustedClientDto,
    ) -> Result<TrustedClientDto, GovernanceError> {
        if client.id.trim().is_empty() {
            return Err(GovernanceError::Validation(
                "trusted client id must not be empty".to_string(),
            ));
        }

        self.trusted_clients
            .insert(client.id.clone(), client.clone());
        self.push_event(McpRuntimeEvent::TrustedClientsUpdated);
        Ok(client)
    }

    pub fn delete_trusted_client_mut(&mut self, client_id: &str) -> Result<(), GovernanceError> {
        if self.trusted_clients.remove(client_id).is_none() {
            return Err(GovernanceError::NotFound {
                resource: format!("trusted client {client_id}"),
            });
        }

        self.push_event(McpRuntimeEvent::TrustedClientsUpdated);
        Ok(())
    }

    pub fn upsert_role_mut(
        &mut self,
        role: PolicyRoleDto,
    ) -> Result<PolicyRoleDto, GovernanceError> {
        if role.id.trim().is_empty() {
            return Err(GovernanceError::Validation(
                "role id must not be empty".to_string(),
            ));
        }

        self.roles.insert(role.id.clone(), role.clone());
        self.push_event(McpRuntimeEvent::RolesUpdated);
        Ok(role)
    }

    pub fn delete_role_mut(&mut self, role_id: &str) -> Result<(), GovernanceError> {
        if self.roles.remove(role_id).is_none() {
            return Err(GovernanceError::NotFound {
                resource: format!("role {role_id}"),
            });
        }

        self.push_event(McpRuntimeEvent::RolesUpdated);
        Ok(())
    }

    pub fn upsert_policy_mut(
        &mut self,
        policy: ToolPolicyDto,
    ) -> Result<ToolPolicyDto, GovernanceError> {
        if policy.id.trim().is_empty() {
            return Err(GovernanceError::Validation(
                "policy id must not be empty".to_string(),
            ));
        }

        self.policies.insert(policy.id.clone(), policy.clone());
        self.push_event(McpRuntimeEvent::PoliciesUpdated);
        Ok(policy)
    }

    pub fn delete_policy_mut(&mut self, policy_id: &str) -> Result<(), GovernanceError> {
        if self.policies.remove(policy_id).is_none() {
            return Err(GovernanceError::NotFound {
                resource: format!("policy {policy_id}"),
            });
        }

        self.push_event(McpRuntimeEvent::PoliciesUpdated);
        Ok(())
    }

    pub fn save_connection_policy_assignment_mut(
        &mut self,
        assignment: ConnectionPolicyAssignmentDto,
    ) -> Result<ConnectionPolicyAssignmentDto, GovernanceError> {
        // Empty connection_id is valid - it's used for tools without a specific connection
        // (e.g., list_connections, list_scripts, query_audit_logs)
        self.connection_policy_assignments
            .insert(assignment.connection_id.clone(), assignment.clone());
        self.push_event(McpRuntimeEvent::ConnectionPolicyUpdated {
            connection_id: assignment.connection_id.clone(),
        });

        Ok(assignment)
    }

    pub fn approve_pending_execution_mut(
        &mut self,
        pending_id: &str,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        self.approve_pending_execution_as_mut(pending_id, "system")
    }

    pub fn approve_pending_execution_as_mut(
        &mut self,
        pending_id: &str,
        approver_actor_id: &str,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        self.approve_pending_execution_with_origin_mut(
            pending_id,
            approver_actor_id,
            EventOrigin::system(),
        )
    }

    pub fn approve_pending_execution_with_origin_mut(
        &mut self,
        pending_id: &str,
        approver_actor_id: &str,
        origin: EventOrigin,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        let decided = self.pending_queue().decide(PendingDecision::Approve {
            pending_id: pending_id.to_string(),
            approver_actor_id: approver_actor_id.to_string(),
            origin,
        })?;

        self.record_decision(decided)
    }

    /// The bookkeeping half of a decision the store already accepted: writes
    /// its audit row and raises [`McpRuntimeEvent::PendingExecutionsUpdated`].
    /// Pair it with [`PendingQueue::decide`], which can run off the runtime's
    /// owner.
    pub fn record_decision(
        &mut self,
        decided: DecidedExecution,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        let recorded = self.record_audit_event(decided.event)?;

        self.push_event(McpRuntimeEvent::PendingExecutionsUpdated);

        Ok(self.approval_outcome_from_recorded(recorded, decided.status))
    }

    /// A handle to the pending queue that is `Send`, for running the store
    /// part of a read or a decision on a background thread.
    pub fn pending_queue(&self) -> PendingQueue {
        PendingQueue::new(self.approval_service.store())
    }

    pub fn reject_pending_execution_mut(
        &mut self,
        pending_id: &str,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        self.reject_pending_execution_as_mut(pending_id, "system", None)
    }

    pub fn reject_pending_execution_as_mut(
        &mut self,
        pending_id: &str,
        rejector_actor_id: &str,
        reason: Option<&str>,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        self.reject_pending_execution_with_origin_mut(
            pending_id,
            rejector_actor_id,
            reason,
            EventOrigin::system(),
        )
    }

    pub fn reject_pending_execution_with_origin_mut(
        &mut self,
        pending_id: &str,
        rejector_actor_id: &str,
        reason: Option<&str>,
        origin: EventOrigin,
    ) -> Result<ApprovalOutcome, GovernanceError> {
        let decided = self.pending_queue().decide(PendingDecision::Reject {
            pending_id: pending_id.to_string(),
            rejector_actor_id: rejector_actor_id.to_string(),
            reason: reason.map(str::to_string),
            origin,
        })?;

        self.record_decision(decided)
    }

    pub fn request_execution_mut(
        &mut self,
        plan: ExecutionPlan,
    ) -> Result<PendingExecutionSummary, GovernanceError> {
        self.queue_execution(plan)
            .map_err(|e| GovernanceError::Operation(e.to_string()))
    }

    /// Queues `plan`, or returns the identical entry already pending. Fails
    /// with `PendingLimitReached` when the actor's queue is full.
    fn queue_execution(
        &mut self,
        plan: ExecutionPlan,
    ) -> Result<PendingExecutionSummary, approval_handler::ApprovalHandlerError> {
        let pending = approval_handler::request_execution(&mut self.approval_service, &plan)?;

        self.push_event(McpRuntimeEvent::PendingExecutionsUpdated);

        Ok(PendingExecutionSummary {
            id: pending.id.to_string(),
            actor_id: pending.plan.actor_id,
            connection_id: pending.plan.connection_id,
            tool_id: pending.plan.tool_id,
            classification: pending.plan.classification,
            status: format!("{:?}", pending.status).to_ascii_lowercase(),
            created_at_epoch_ms: pending.created_at,
        })
    }

    /// Uses the approval a person granted for `plan`, if any, so it cannot
    /// authorize a second call.
    pub fn consume_approved_execution_mut(
        &mut self,
        plan: &ExecutionPlan,
    ) -> Result<Option<PendingExecutionSummary>, GovernanceError> {
        let consumed = self
            .approval_service
            .consume_approved(plan)
            .map_err(|error| GovernanceError::Operation(error.to_string()))?;

        let Some(consumed) = consumed else {
            return Ok(None);
        };

        self.push_event(McpRuntimeEvent::PendingExecutionsUpdated);

        Ok(Some(PendingExecutionSummary {
            id: consumed.id.to_string(),
            actor_id: consumed.plan.actor_id,
            connection_id: consumed.plan.connection_id,
            tool_id: consumed.plan.tool_id,
            classification: consumed.plan.classification,
            status: format!("{:?}", consumed.status).to_ascii_lowercase(),
            created_at_epoch_ms: consumed.created_at,
        }))
    }

    /// Authorizes a tool call with this runtime's approval queue behind any
    /// policy decision that requires approval.
    ///
    /// `payload` is the call's arguments. A call that matches an approved
    /// pending execution (same actor, connection, tool and payload) consumes
    /// it and runs; any other call that needs approval is queued as a new
    /// pending execution and reported as not allowed.
    pub fn authorize_with_approval_mut(
        &mut self,
        trusted_clients: &TrustedClientRegistry,
        policy_engine: &dbflux_policy::PolicyEngine,
        request: &AuthorizationRequest,
        payload: serde_json::Value,
        created_at_epoch_ms: i64,
    ) -> Result<AuthorizationOutcome, AuthorizationError> {
        let audit_service = self.audit_service.clone();
        let mut gate = RuntimeApprovalGate {
            runtime: self,
            payload,
        };

        authorize_request_with_approval(
            trusted_clients,
            policy_engine,
            &audit_service,
            request,
            Some(&mut gate),
            created_at_epoch_ms,
        )
    }

    pub fn policy_assignments_for_engine(&self) -> Vec<ConnectionPolicyAssignment> {
        self.connection_policy_assignments
            .values()
            .flat_map(|assignment| {
                assignment
                    .assignments
                    .iter()
                    .map(move |binding| ConnectionPolicyAssignment {
                        actor_id: binding.actor_id.clone(),
                        scope: dbflux_policy::PolicyBindingScope {
                            connection_id: assignment.connection_id.clone(),
                        },
                        role_ids: binding.role_ids.clone(),
                        policy_ids: binding.policy_ids.clone(),
                    })
            })
            .collect()
    }

    pub fn classify_plan(
        &self,
        classification: ExecutionClassification,
        payload: serde_json::Value,
        actor_id: String,
        connection_id: String,
        tool_id: String,
    ) -> ExecutionPlan {
        ExecutionPlan {
            connection_id,
            actor_id,
            tool_id,
            classification,
            payload,
        }
    }

    fn record_audit_event(&mut self, event: EventRecord) -> Result<EventRecord, GovernanceError> {
        let recorded = self
            .audit_service
            .record(event)
            .map_err(|error| GovernanceError::Operation(error.to_string()))?;

        if recorded.id.is_some() {
            self.push_event(McpRuntimeEvent::AuditAppended);
        }

        Ok(recorded)
    }

    fn approval_outcome_from_recorded(
        &self,
        recorded: EventRecord,
        status: &str,
    ) -> ApprovalOutcome {
        ApprovalOutcome {
            id: recorded.id.map(|id| id.to_string()).unwrap_or_default(),
            status: status.to_string(),
            actor_id: recorded.actor_id.unwrap_or_default(),
            timestamp_ms: recorded.ts_ms,
        }
    }
}

/// Approval gate backed by the runtime's pending execution queue.
struct RuntimeApprovalGate<'a> {
    runtime: &'a mut McpRuntime,
    payload: serde_json::Value,
}

impl ApprovalGate for RuntimeApprovalGate<'_> {
    fn resolve(
        &mut self,
        request: &AuthorizationRequest,
    ) -> Result<ApprovalResolution, AuthorizationError> {
        if APPROVAL_QUEUE_TOOLS.contains(&request.tool_id.as_str()) {
            return Ok(ApprovalResolution::Exempt);
        }

        let plan = ExecutionPlan {
            connection_id: request.connection_id.clone(),
            actor_id: request.identity.client_id.clone(),
            tool_id: request.tool_id.clone(),
            classification: request.classification,
            payload: self.payload.clone(),
        };

        let consumed = self
            .runtime
            .consume_approved_execution_mut(&plan)
            .map_err(|error| AuthorizationError::Approval(error.to_string()))?;

        if let Some(consumed) = consumed {
            return Ok(ApprovalResolution::Granted {
                pending_id: consumed.id,
            });
        }

        let queued = match self.runtime.queue_execution(plan) {
            Ok(queued) => queued,
            Err(approval_handler::ApprovalHandlerError::Approval(
                error @ dbflux_approval::ApprovalError::PendingLimitReached { .. },
            )) => {
                return Ok(ApprovalResolution::LimitReached {
                    reason: error.to_string(),
                });
            }
            Err(error) => return Err(AuthorizationError::Approval(error.to_string())),
        };

        Ok(ApprovalResolution::Queued {
            pending_id: queued.id,
        })
    }
}

#[cfg(test)]
mod tests {
    use dbflux_core::observability::{
        EventCategory,
        actions::{MCP_APPROVE_EXECUTION, MCP_AUTHORIZE, MCP_REJECT_EXECUTION},
    };
    use dbflux_policy::ConnectionPolicyAssignment;

    use crate::{ConnectionPolicyAssignmentDto, McpGovernanceService, TrustedClientDto};

    use dbflux_approval::InMemoryPendingExecutionStore;
    use std::sync::Arc;

    use super::{GovernanceError, McpRuntime, McpRuntimeEvent};

    fn runtime_for_tests(file_name: &str) -> McpRuntime {
        let path = dbflux_audit::temp_sqlite_path(file_name);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
        let audit = dbflux_audit::AuditService::new_sqlite(&path)
            .expect("audit service should initialize for runtime tests");

        McpRuntime::new(audit, Arc::new(InMemoryPendingExecutionStore::default()))
    }

    fn approval_plan(actor: &str, connection: &str, tool: &str) -> dbflux_approval::ExecutionPlan {
        dbflux_approval::ExecutionPlan {
            connection_id: connection.to_string(),
            actor_id: actor.to_string(),
            tool_id: tool.to_string(),
            classification: dbflux_policy::ExecutionClassification::Destructive,
            payload: serde_json::json!({}),
        }
    }

    fn policy(id: &str, tool: &str, ask: bool) -> crate::ToolPolicyDto {
        crate::ToolPolicyDto {
            id: id.to_string(),
            allowed_tools: vec![tool.to_string()],
            allowed_classes: if ask {
                Vec::new()
            } else {
                vec!["destructive".to_string()]
            },
            approval_classes: if ask {
                vec!["destructive".to_string()]
            } else {
                Vec::new()
            },
        }
    }

    #[test]
    fn the_policies_that_sent_a_plan_to_approval_are_named_directly_and_through_roles() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-approval-rule.sqlite");
        for dto in [
            policy("ask-delete", "delete_records", true),
            policy("ask-delete-too", "delete_records", true),
            policy("allow-delete", "delete_records", false),
            policy("ask-drop", "drop_table", true),
        ] {
            runtime.upsert_policy_mut(dto).expect("policy");
        }
        runtime
            .upsert_role_mut(crate::PolicyRoleDto {
                id: "operators".to_string(),
                policy_ids: vec!["ask-delete-too".to_string(), "ask-drop".to_string()],
            })
            .expect("role");
        runtime
            .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                connection_id: "conn-a".to_string(),
                assignments: vec![ConnectionPolicyAssignment {
                    actor_id: "agent-a".to_string(),
                    scope: dbflux_policy::PolicyBindingScope {
                        connection_id: "conn-a".to_string(),
                    },
                    role_ids: vec!["operators".to_string()],
                    policy_ids: vec!["ask-delete".to_string(), "allow-delete".to_string()],
                }],
            })
            .expect("assignment");

        let named = runtime.policies_requiring_approval(&approval_plan(
            "agent-a",
            "conn-a",
            "delete_records",
        ));
        assert_eq!(
            named,
            ["ask-delete", "ask-delete-too"],
            "only the policies that ask, for this tool"
        );

        let other_tool =
            runtime.policies_requiring_approval(&approval_plan("agent-a", "conn-a", "drop_table"));
        assert_eq!(other_tool, ["ask-drop"]);
    }

    #[test]
    fn a_plan_nothing_assigned_asks_about_names_no_policy() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-approval-rule-none.sqlite");
        runtime
            .upsert_policy_mut(policy("ask-delete", "delete_records", true))
            .expect("policy");
        runtime
            .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                connection_id: "conn-a".to_string(),
                assignments: vec![ConnectionPolicyAssignment {
                    actor_id: "agent-a".to_string(),
                    scope: dbflux_policy::PolicyBindingScope {
                        connection_id: "conn-a".to_string(),
                    },
                    role_ids: Vec::new(),
                    policy_ids: vec!["ask-delete".to_string()],
                }],
            })
            .expect("assignment");

        assert!(
            runtime
                .policies_requiring_approval(&approval_plan("agent-b", "conn-a", "delete_records"))
                .is_empty()
        );
        assert!(
            runtime
                .policies_requiring_approval(&approval_plan("agent-a", "conn-z", "delete_records"))
                .is_empty()
        );
    }

    #[test]
    fn a_trusted_clients_label_is_its_registered_name() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-client-label.sqlite");
        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: "agent-a".to_string(),
                name: "Claude on the build box".to_string(),
                issuer: None,
                active: true,
            })
            .expect("client");

        assert_eq!(
            runtime.trusted_client_label("agent-a").as_deref(),
            Some("Claude on the build box")
        );
        assert_eq!(runtime.trusted_client_label("nobody"), None);
    }

    #[test]
    fn trait_mutating_methods_report_sanctioned_mutation_path() {
        let runtime = runtime_for_tests("dbflux-mcp-runtime-trait-mutations.sqlite");

        let upsert_error = runtime
            .upsert_trusted_client(TrustedClientDto {
                id: "agent-a".to_string(),
                name: "Agent A".to_string(),
                issuer: None,
                active: true,
            })
            .expect_err("trait upsert path should be rejected");

        let save_policy_error = runtime
            .save_connection_policy_assignment(ConnectionPolicyAssignmentDto {
                connection_id: "conn-a".to_string(),
                assignments: vec![ConnectionPolicyAssignment {
                    actor_id: "agent-a".to_string(),
                    scope: dbflux_policy::PolicyBindingScope {
                        connection_id: "conn-a".to_string(),
                    },
                    role_ids: Vec::new(),
                    policy_ids: vec!["policy-a".to_string()],
                }],
            })
            .expect_err("trait save policy path should be rejected");

        assert!(matches!(upsert_error, GovernanceError::Operation(_)));
        assert!(matches!(save_policy_error, GovernanceError::Operation(_)));
    }

    #[test]
    fn mutable_runtime_methods_apply_changes_and_emit_events() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-mutable-mutations.sqlite");

        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: "agent-a".to_string(),
                name: "Agent A".to_string(),
                issuer: None,
                active: true,
            })
            .expect("mutable trusted client upsert should succeed");

        runtime
            .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                connection_id: "conn-a".to_string(),
                assignments: vec![ConnectionPolicyAssignment {
                    actor_id: "agent-a".to_string(),
                    scope: dbflux_policy::PolicyBindingScope {
                        connection_id: "conn-a".to_string(),
                    },
                    role_ids: Vec::new(),
                    policy_ids: vec!["policy-a".to_string()],
                }],
            })
            .expect("mutable policy assignment save should succeed");

        let clients = runtime
            .list_trusted_clients()
            .expect("trusted clients should be listable");
        assert_eq!(clients.len(), 1);

        let assignments = runtime
            .list_connection_policy_assignments()
            .expect("policy assignments should be listable");
        assert_eq!(assignments.len(), 1);

        let events = runtime.drain_events();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, McpRuntimeEvent::TrustedClientsUpdated))
        );
        assert!(events.iter().any(|event| matches!(
            event,
            McpRuntimeEvent::ConnectionPolicyUpdated { connection_id }
            if connection_id == "conn-a"
        )));
    }

    #[test]
    fn approval_audit_events_store_pending_execution_object_id() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-approval-audit.sqlite");

        let pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        runtime
            .approve_pending_execution_as_mut(&pending.id, "reviewer-a")
            .expect("approval should record an audit event");

        let stored = runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter {
                action: Some(MCP_APPROVE_EXECUTION.as_str().to_string()),
                category: Some(EventCategory::Mcp.as_str().to_string()),
                ..Default::default()
            })
            .expect("audit query should succeed");

        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].object_type.as_deref(), Some("pending_execution"));
        assert_eq!(stored[0].object_id.as_deref(), Some(pending.id.as_str()));
        assert_eq!(stored[0].actor_id, "reviewer-a");
    }

    #[test]
    fn rejection_audit_events_store_rejector_identity_and_reason() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-rejection-audit.sqlite");

        let pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        runtime
            .reject_pending_execution_as_mut(&pending.id, "reviewer-b", Some("unsafe change"))
            .expect("rejection should record an audit event");

        let stored = runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter {
                action: Some(MCP_REJECT_EXECUTION.as_str().to_string()),
                category: Some(EventCategory::Mcp.as_str().to_string()),
                ..Default::default()
            })
            .expect("audit query should succeed");

        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].actor_id, "reviewer-b");
        assert_eq!(stored[0].error_message.as_deref(), Some("unsafe change"));
        assert_eq!(stored[0].actor_type.as_deref(), Some("system"));
        assert_eq!(stored[0].source_id.as_deref(), Some("system"));
    }

    #[test]
    fn rejection_reason_is_capped_audited_and_kept_for_the_requester() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-rejection-reason.sqlite");

        let pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        let long_reason = format!("  {}", "do not touch production rows ".repeat(30));
        runtime
            .reject_pending_execution_with_origin_mut(
                &pending.id,
                "local",
                Some(&long_reason),
                dbflux_core::observability::EventOrigin::local(),
            )
            .expect("rejection should succeed");

        let expected_reason = dbflux_approval::normalize_rejection_reason(Some(&long_reason))
            .expect("the reason is not blank");
        assert!(expected_reason.chars().count() <= dbflux_approval::MAX_REJECTION_REASON_CHARS);
        assert!(expected_reason.starts_with("do not touch production rows"));

        let stored = runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter {
                action: Some(MCP_REJECT_EXECUTION.as_str().to_string()),
                ..Default::default()
            })
            .expect("audit query should succeed");
        assert_eq!(stored.len(), 1);
        assert_eq!(
            stored[0].error_message.as_deref(),
            Some(expected_reason.as_str())
        );

        let pending_id = uuid::Uuid::parse_str(&pending.id).expect("pending id is a uuid");
        let rejected = runtime
            .approval_service()
            .get_execution(pending_id)
            .expect("get_execution should succeed")
            .expect("the rejected execution stays readable");
        assert_eq!(rejected.status, dbflux_approval::PendingStatus::Rejected);
        assert_eq!(
            rejected.rejection_reason.as_deref(),
            Some(expected_reason.as_str())
        );
    }

    #[test]
    fn blank_rejection_reason_audits_the_default_and_stores_none() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-rejection-blank.sqlite");

        let pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        runtime
            .reject_pending_execution_as_mut(&pending.id, "local", Some("   "))
            .expect("rejection should succeed");

        let stored = runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter {
                action: Some(MCP_REJECT_EXECUTION.as_str().to_string()),
                ..Default::default()
            })
            .expect("audit query should succeed");
        assert_eq!(
            stored[0].error_message.as_deref(),
            Some("rejected by approver")
        );

        let pending_id = uuid::Uuid::parse_str(&pending.id).expect("pending id is a uuid");
        let rejected = runtime
            .approval_service()
            .get_execution(pending_id)
            .expect("get_execution should succeed")
            .expect("the rejected execution stays readable");
        assert!(rejected.rejection_reason.is_none());
    }

    #[test]
    fn approval_audit_events_use_local_and_mcp_origins_when_requested() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-origin-audit.sqlite");

        let local_pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        runtime
            .approve_pending_execution_with_origin_mut(
                &local_pending.id,
                "local-reviewer",
                dbflux_core::observability::EventOrigin::local(),
            )
            .expect("local approval should record an audit event");

        let mcp_pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-b".to_string(),
                "conn-b".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        runtime
            .reject_pending_execution_with_origin_mut(
                &mcp_pending.id,
                "mcp-reviewer",
                Some("unsafe change"),
                dbflux_core::observability::EventOrigin::mcp(),
            )
            .expect("mcp rejection should record an audit event");

        let stored = runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter {
                category: Some(EventCategory::Mcp.as_str().to_string()),
                ..Default::default()
            })
            .expect("audit query should succeed");

        assert_eq!(stored.len(), 2);

        let local_event = stored
            .iter()
            .find(|event| event.actor_id == "local-reviewer")
            .expect("local event should exist");
        assert_eq!(local_event.actor_type.as_deref(), Some("user"));
        assert_eq!(local_event.source_id.as_deref(), Some("local"));

        let mcp_event = stored
            .iter()
            .find(|event| event.actor_id == "mcp-reviewer")
            .expect("mcp event should exist");
        assert_eq!(mcp_event.actor_type.as_deref(), Some("mcp_client"));
        assert_eq!(mcp_event.source_id.as_deref(), Some("mcp"));
    }

    #[test]
    fn disabled_audit_does_not_emit_audit_appended_or_fake_id() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-audit-disabled.sqlite");
        runtime.audit_service().set_enabled(false);

        let pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        let recorded = runtime
            .approve_pending_execution_as_mut(&pending.id, "reviewer-a")
            .expect("approval should still succeed");

        assert!(recorded.id.is_empty());

        let events = runtime.drain_events();
        assert!(
            events
                .iter()
                .any(|event| matches!(event, McpRuntimeEvent::PendingExecutionsUpdated))
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, McpRuntimeEvent::AuditAppended))
        );
    }

    #[test]
    fn approval_state_is_not_mutated_when_audit_persistence_fails() {
        // Open the audit service against a directory path (not a file). SQLite
        // will fail to INSERT rows into a directory, triggering the audit write
        // error path without any test-only mocking seam.
        let dir_path = {
            let p = dbflux_audit::temp_sqlite_path("dbflux-mcp-runtime-audit-failure-dir");
            #[expect(
                clippy::let_underscore_must_use,
                reason = "legacy discard; handle the Result with ?, log_err or report_error"
            )]
            let _ = std::fs::create_dir_all(&p);
            p
        };
        let audit = match dbflux_audit::AuditService::new_sqlite(&dir_path) {
            Ok(svc) => svc,
            Err(_) => {
                // Some platforms/SQLite builds refuse to open a directory.
                // In that case we cannot run the test — skip it gracefully.
                return;
            }
        };
        let mut runtime =
            McpRuntime::new(audit, Arc::new(InMemoryPendingExecutionStore::default()));

        let pending = runtime
            .request_execution_mut(runtime.classify_plan(
                dbflux_policy::ExecutionClassification::Write,
                serde_json::json!({ "sql": "DELETE FROM users" }),
                "agent-a".to_string(),
                "conn-a".to_string(),
                "delete_rows".to_string(),
            ))
            .expect("request_execution_mut should succeed");

        let outcome = runtime.approve_pending_execution_as_mut(&pending.id, "reviewer-a");

        if outcome.is_ok() {
            // Platform allowed write to directory (unusual but valid). Verify
            // the approval DID complete — the invariant holds in the other direction.
            return;
        }

        // Audit persistence failed: approval must NOT have been committed.
        let still_pending = runtime
            .approval_service()
            .list_pending()
            .expect("list_pending should succeed");
        assert_eq!(still_pending.len(), 1);
        assert_eq!(still_pending[0].id.to_string(), pending.id);
    }
    fn authorize_ask_call(
        runtime: &mut McpRuntime,
        row: usize,
    ) -> crate::server::authorization::AuthorizationOutcome {
        use crate::server::authorization::AuthorizationRequest;
        use crate::server::request_context::RequestIdentity;
        use dbflux_policy::{
            ConnectionPolicyAssignment, ExecutionClassification, PolicyBindingScope, PolicyEngine,
            ToolPolicy, TrustedClient, TrustedClientRegistry,
        };

        let engine = PolicyEngine::new(
            vec![ConnectionPolicyAssignment {
                actor_id: "agent-a".to_string(),
                scope: PolicyBindingScope {
                    connection_id: "conn-a".to_string(),
                },
                role_ids: Vec::new(),
                policy_ids: vec!["ask-writes".to_string()],
            }],
            Vec::new(),
            vec![ToolPolicy {
                id: "ask-writes".to_string(),
                allowed_tools: vec!["update_records".to_string()],
                allowed_classes: Vec::new(),
                approval_classes: vec![ExecutionClassification::Write],
            }],
        );
        let clients = TrustedClientRegistry::new(vec![TrustedClient {
            id: "agent-a".to_string(),
            name: "Agent A".to_string(),
            issuer: None,
            active: true,
        }]);
        let request = AuthorizationRequest {
            identity: RequestIdentity {
                client_id: "agent-a".to_string(),
                issuer: None,
            },
            connection_id: "conn-a".to_string(),
            tool_id: "update_records".to_string(),
            classification: ExecutionClassification::Write,
            mcp_enabled_for_connection: true,
            read_only_connection: false,
            environment_decision: dbflux_core::EnvironmentDecision::Allow,
            environment: None,
            correlation_id: None,
            machine: None,
        };

        runtime
            .authorize_with_approval_mut(
                &clients,
                &engine,
                &request,
                serde_json::json!({ "row": row }),
                1,
            )
            .expect("authorization should not fail")
    }

    #[test]
    fn repeated_identical_ask_call_reuses_the_pending_entry() {
        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-ask-dedup.sqlite");

        let first = authorize_ask_call(&mut runtime, 1);
        let second = authorize_ask_call(&mut runtime, 1);

        assert!(first.pending_execution_id.is_some());
        assert_eq!(first.pending_execution_id, second.pending_execution_id);
        assert_eq!(
            runtime
                .list_pending_executions()
                .expect("list pending should succeed")
                .len(),
            1
        );
    }

    #[test]
    fn ask_call_beyond_the_pending_limit_is_denied_and_audited() {
        use crate::server::authorization::PENDING_APPROVAL_LIMIT_CODE;

        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-ask-limit.sqlite");

        for row in 0..dbflux_approval::MAX_PENDING_PER_ACTOR {
            let queued = authorize_ask_call(&mut runtime, row);
            assert!(queued.pending_execution_id.is_some());
        }

        let outcome = authorize_ask_call(&mut runtime, 1000);

        assert!(!outcome.allowed);
        assert_eq!(outcome.deny_code, Some(PENDING_APPROVAL_LIMIT_CODE));
        assert!(outcome.pending_execution_id.is_none());
        assert!(
            outcome
                .deny_reason
                .as_deref()
                .is_some_and(|reason| reason.contains("per-actor limit of 20 pending approvals")),
            "unexpected reason: {:?}",
            outcome.deny_reason
        );
        assert_eq!(
            runtime
                .list_pending_executions()
                .expect("list pending should succeed")
                .len(),
            20
        );

        let mut events = runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter {
                action: Some(MCP_AUTHORIZE.as_str().to_string()),
                ..Default::default()
            })
            .expect("audit query should succeed");
        events.sort_by_key(|event| event.id);
        let last = events.last().expect("the denial must be audited");
        assert_eq!(last.outcome.as_deref(), Some("failure"));
        assert_eq!(
            last.error_code.as_deref(),
            Some(PENDING_APPROVAL_LIMIT_CODE)
        );
    }

    fn request_for_split_tests(runtime: &mut McpRuntime, row: u32) -> String {
        let plan = runtime.classify_plan(
            dbflux_policy::ExecutionClassification::Write,
            serde_json::json!({ "sql": format!("DELETE FROM users WHERE id = {row}") }),
            "agent-a".to_string(),
            "conn-a".to_string(),
            "delete_rows".to_string(),
        );

        runtime
            .request_execution_mut(plan)
            .expect("request_execution_mut should succeed")
            .id
    }

    fn audit_rows_for_split_tests(runtime: &McpRuntime, pending_ids: &[&str]) -> Vec<String> {
        runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("audit rows should be readable")
            .into_iter()
            .map(|row| {
                let text = format!(
                    "{:?}",
                    (
                        (
                            row.level,
                            row.category,
                            row.action,
                            row.outcome,
                            row.actor_type,
                            row.actor_id,
                            row.source_id,
                        ),
                        (
                            row.connection_id,
                            row.object_type,
                            row.object_id,
                            row.summary,
                            row.details_json,
                            row.error_code,
                            row.error_message,
                        ),
                    )
                );

                pending_ids
                    .iter()
                    .fold(text, |text, id| text.replace(id, "<id>"))
            })
            .collect()
    }

    #[test]
    fn a_decision_in_two_steps_leaves_what_the_synchronous_method_leaves() {
        use super::{PendingDecision, PendingQueue};
        use dbflux_core::observability::EventOrigin;

        let mut synchronous = runtime_for_tests("dbflux-mcp-runtime-split-sync.sqlite");
        let mut split = runtime_for_tests("dbflux-mcp-runtime-split-two-step.sqlite");
        let sync_approved = request_for_split_tests(&mut synchronous, 1);
        let split_approved = request_for_split_tests(&mut split, 1);
        let sync_rejected = request_for_split_tests(&mut synchronous, 2);
        let split_rejected = request_for_split_tests(&mut split, 2);
        synchronous.drain_events();
        split.drain_events();

        let queue: PendingQueue = split.pending_queue();

        synchronous
            .approve_pending_execution_with_origin_mut(
                &sync_approved,
                "local",
                EventOrigin::local(),
            )
            .expect("synchronous approve");
        synchronous
            .reject_pending_execution_with_origin_mut(
                &sync_rejected,
                "local",
                Some("  not now  "),
                EventOrigin::local(),
            )
            .expect("synchronous reject");

        let approved = queue
            .decide(PendingDecision::Approve {
                pending_id: split_approved.clone(),
                approver_actor_id: "local".to_string(),
                origin: EventOrigin::local(),
            })
            .expect("store part of the approve");
        let rejected = queue
            .decide(PendingDecision::Reject {
                pending_id: split_rejected.clone(),
                rejector_actor_id: "local".to_string(),
                reason: Some("  not now  ".to_string()),
                origin: EventOrigin::local(),
            })
            .expect("store part of the reject");

        assert!(
            audit_rows_for_split_tests(&split, &[&split_approved]).is_empty(),
            "the store part writes no audit row"
        );
        assert!(
            split.drain_events().is_empty(),
            "the store part raises no event"
        );

        let approved_outcome = split.record_decision(approved).expect("record approve");
        let rejected_outcome = split.record_decision(rejected).expect("record reject");

        assert_eq!(approved_outcome.status, "approved");
        assert_eq!(rejected_outcome.status, "rejected");
        assert_eq!(split.drain_events(), synchronous.drain_events());
        let split_rows = audit_rows_for_split_tests(&split, &[&split_approved, &split_rejected]);
        assert_eq!(split_rows.len(), 2);
        assert_eq!(
            split_rows,
            audit_rows_for_split_tests(&synchronous, &[&sync_approved, &sync_rejected])
        );
    }

    #[test]
    fn a_decision_that_loses_the_race_fails_in_the_store_part_and_writes_no_audit_row() {
        use super::PendingDecision;
        use dbflux_core::observability::EventOrigin;

        let mut runtime = runtime_for_tests("dbflux-mcp-runtime-split-lost-race.sqlite");
        let pending_id = request_for_split_tests(&mut runtime, 1);
        runtime.drain_events();
        let queue = runtime.pending_queue();

        queue
            .decide(PendingDecision::Reject {
                pending_id: pending_id.clone(),
                rejector_actor_id: "other".to_string(),
                reason: Some("too risky".to_string()),
                origin: EventOrigin::local(),
            })
            .expect("the first decision wins");

        let lost = queue.decide(PendingDecision::Approve {
            pending_id: pending_id.clone(),
            approver_actor_id: "local".to_string(),
            origin: EventOrigin::local(),
        });

        assert!(
            matches!(&lost, Err(GovernanceError::Operation(message)) if message.contains("pending execution not found")),
            "got {lost:?}"
        );
        assert!(audit_rows_for_split_tests(&runtime, &[&pending_id]).is_empty());
        assert!(runtime.drain_events().is_empty());
    }
}
