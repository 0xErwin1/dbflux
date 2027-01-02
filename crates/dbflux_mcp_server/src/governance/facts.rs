//! What authorization knows about the connection of a call, and the one path
//! that authorizes, runs and audits a call from those facts.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::observability::new_correlation_id;
use dbflux_core::{EnvironmentAudit, EnvironmentDecision};
use dbflux_mcp::server::authorization::{
    APPROVAL_REQUIRED_CODE, ApprovalGate, ApprovalResolution, AuthorizationError,
    AuthorizationOutcome, AuthorizationRequest, authorize_request_with_approval, refuse_request,
};
use dbflux_mcp::server::request_context::RequestIdentity;
use dbflux_policy::{ConnectionPolicyAssignment, ExecutionClassification, PolicyEngine};
use rmcp::model::{CallToolResult, ErrorData as McpError};

use super::{
    AuditDetails, CallBinding, GovernanceMiddleware, approval_queued_result, authorization_error,
    current_tool_call_arguments, merge_payload, now_epoch_ms, trusted_client_registry,
};

/// Audit details a handler adds to its call's execution event once it knows
/// how the call went.
pub(crate) type AuditNotes = Arc<Mutex<serde_json::Map<String, serde_json::Value>>>;

/// The facts authorization applies to the connection of one call. They are read
/// for that call and never kept.
pub(crate) struct ConnectionFacts {
    pub mcp_enabled: bool,
    pub read_only: bool,
    pub environment_decision: EnvironmentDecision,
    pub environment: Option<EnvironmentAudit>,
    /// Set for a connection that is not a local profile.
    pub remote: Option<RemoteRules>,
}

/// The rules of a connection whose permissions are not held by the runtime.
pub(crate) struct RemoteRules {
    /// The name of the machine, as the audit events of the call say it.
    pub machine: String,
    /// The assignments of this connection, in place of the runtime's.
    pub assignments: Vec<ConnectionPolicyAssignment>,
    /// A person's approval this desktop already consumed for this exact call,
    /// which answers the policy's approval step instead of the queue.
    pub kept_approval: Option<String>,
    pub notes: AuditNotes,
}

/// A call on a linked machine's connection that is refused before its rules
/// are consulted.
pub(crate) struct Refusal<'a> {
    pub tool_id: &'a str,
    pub connection_id: &'a str,
    pub machine: Option<&'a str>,
    pub classification: ExecutionClassification,
    pub code: &'static str,
    pub reason: String,
}

/// Answers the approval step with an approval that was already given.
struct KeptApproval(String);

impl ApprovalGate for KeptApproval {
    fn resolve(
        &mut self,
        _request: &AuthorizationRequest,
    ) -> Result<ApprovalResolution, AuthorizationError> {
        Ok(ApprovalResolution::Granted {
            pending_id: self.0.clone(),
        })
    }
}

impl GovernanceMiddleware {
    /// Records the one denial event of `refusal` and returns the error the
    /// client gets.
    pub(crate) async fn refuse(&self, refusal: Refusal<'_>) -> McpError {
        let request = AuthorizationRequest {
            identity: RequestIdentity {
                client_id: self.state.client_id.clone(),
                issuer: None,
            },
            connection_id: refusal.connection_id.to_string(),
            tool_id: refusal.tool_id.to_string(),
            classification: refusal.classification,
            mcp_enabled_for_connection: false,
            read_only_connection: false,
            environment_decision: EnvironmentDecision::Allow,
            environment: None,
            correlation_id: None,
            machine: refusal.machine.map(str::to_string),
        };

        let runtime = self.state.runtime.read().await;
        let recorded = refuse_request(
            runtime.audit_service(),
            &request,
            refusal.code,
            &refusal.reason,
            now_epoch_ms(),
        );

        match recorded {
            Ok(outcome) => authorization_error(&outcome),
            Err(error) => McpError::internal_error(format!("Authorization error: {error}"), None),
        }
    }

    /// The facts of a local connection, or of a call that names none.
    pub(super) async fn local_facts(
        &self,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
    ) -> ConnectionFacts {
        let Some(connection_id) = connection_id else {
            return ConnectionFacts {
                mcp_enabled: true,
                read_only: false,
                environment_decision: EnvironmentDecision::Allow,
                environment: None,
                remote: None,
            };
        };

        let mcp_enabled = self
            .state
            .is_mcp_enabled_for_connection(connection_id)
            .await;
        let read_only = self.state.is_read_only_connection(connection_id).await;
        let evaluation = self
            .state
            .environment_evaluation(connection_id, classification)
            .await;

        ConnectionFacts {
            mcp_enabled,
            read_only,
            environment_decision: evaluation.decision,
            environment: evaluation.audit,
            remote: None,
        }
    }

    /// Authorizes a call from `facts`, routes it to approval when a policy says
    /// so, and runs and audits `handler`. The handler learns which approval of
    /// a person the call consumed, if any.
    pub(crate) async fn authorize_and_execute_with<F, Fut>(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        binding: CallBinding,
        facts: ConnectionFacts,
        handler: F,
    ) -> Result<CallToolResult, McpError>
    where
        F: FnOnce(Option<String>) -> Fut,
        Fut: Future<Output = Result<(CallToolResult, AuditDetails), McpError>>,
    {
        let outcome = self
            .authorize(tool_id, connection_id, classification, &binding, &facts)
            .await?;

        if !outcome.allowed {
            if outcome.deny_code == Some(APPROVAL_REQUIRED_CODE) {
                return Ok(approval_queued_result(&outcome, tool_id, classification));
            }

            return Err(authorization_error(&outcome));
        }

        let approved = outcome.approved_execution_id.clone();
        let notes = facts.remote.map(|remote| remote.notes);
        let mut target = binding.target;

        let handler = || async move {
            let result = handler(approved).await;
            let notes = notes.map(|notes| {
                std::mem::take(&mut *notes.lock().unwrap_or_else(PoisonError::into_inner))
            });
            (result, notes)
        };
        let (result, audit_result) = self
            .execute_and_audit(
                tool_id,
                connection_id,
                classification,
                &outcome,
                &mut target,
                handler,
            )
            .await;
        audit_result?;
        result
    }

    async fn authorize(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        binding: &CallBinding,
        facts: &ConnectionFacts,
    ) -> Result<AuthorizationOutcome, McpError> {
        let mut runtime = self.state.runtime.write().await;

        let trusted_clients = trusted_client_registry(&runtime)?;

        let assignments = match &facts.remote {
            Some(remote) => remote.assignments.clone(),
            None => runtime.policy_assignments_for_engine(),
        };
        let policy_engine = PolicyEngine::new(
            assignments,
            runtime.roles_for_engine(),
            runtime.policies_for_engine(),
        );

        let request = AuthorizationRequest {
            identity: RequestIdentity {
                client_id: self.state.client_id.clone(),
                issuer: None,
            },
            connection_id: connection_id.map(String::from).unwrap_or_default(),
            tool_id: tool_id.to_string(),
            classification,
            mcp_enabled_for_connection: facts.mcp_enabled,
            read_only_connection: facts.read_only,
            environment_decision: facts.environment_decision,
            environment: facts.environment.clone(),
            correlation_id: Some(new_correlation_id()),
            machine: facts.remote.as_ref().map(|remote| remote.machine.clone()),
        };

        let kept = facts
            .remote
            .as_ref()
            .and_then(|remote| remote.kept_approval.clone());

        let outcome = match kept {
            Some(pending_id) => authorize_request_with_approval(
                &trusted_clients,
                &policy_engine,
                runtime.audit_service(),
                &request,
                Some(&mut KeptApproval(pending_id)),
                now_epoch_ms(),
            ),
            None => runtime.authorize_with_approval_mut(
                &trusted_clients,
                &policy_engine,
                &request,
                merge_payload(current_tool_call_arguments(), &binding.payload),
                now_epoch_ms(),
            ),
        };

        outcome.map_err(|e| McpError::internal_error(format!("Authorization error: {}", e), None))
    }
}
