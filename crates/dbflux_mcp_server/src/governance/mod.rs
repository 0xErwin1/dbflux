//! Governance middleware for MCP server.
//!
//! Provides authorization, approval flow, and audit logging for all tool executions.

use dbflux_core::LogErr;
use dbflux_core::observability::{
    AuditContext, EventCategory, EventOrigin, EventOutcome, EventRecord, EventSeverity, actions,
    new_correlation_id,
};
use dbflux_mcp::{
    McpGovernanceService,
    server::{
        authorization::{APPROVAL_REQUIRED_CODE, AuthorizationOutcome, AuthorizationRequest},
        request_context::RequestIdentity,
    },
};
use dbflux_policy::ExecutionClassification;
use rmcp::model::ContentBlock;
use rmcp::model::{CallToolResult, ErrorData as McpError};
use std::future::Future;

use crate::execution::report::{ExecutionTracking, McpExecutionReporter};
use crate::state::ServerState;

/// Optional audit details that a tool handler can return alongside its result.
///
/// When `query` is `Some`, the SQL string is merged into the success `details_json`
/// under the `"query"` key. The audit sink then applies fingerprinting or raw
/// capture depending on the `AuditService::capture_query_text` setting.
/// `None` leaves `details_json` unchanged (only `content_count` is recorded).
#[derive(Default)]
pub struct AuditDetails {
    pub query: Option<String>,
}

/// What a tool knows about its call before it runs, beyond the arguments the
/// client sent.
///
/// `payload` is merged into the arguments the approval queue matches, so an
/// approval covers exactly the data the tool will act on: a script's content
/// hash, for example, which the arguments (a path) do not carry. `target` names
/// what the call acts on and is merged into the `details_json` of the call's
/// execution audit event, whether it succeeded or failed.
#[derive(Debug, Default, Clone)]
pub struct CallBinding {
    pub payload: serde_json::Map<String, serde_json::Value>,
    pub target: serde_json::Map<String, serde_json::Value>,
}

/// Lowercase hex SHA-256 of `bytes`.
pub(crate) fn content_sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    hex::encode(Sha256::digest(bytes))
}

/// `arguments` with the entries of `extension` added. A call whose arguments
/// are not an object (none were recorded) matches on the extension alone.
fn merge_payload(
    arguments: serde_json::Value,
    extension: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    if extension.is_empty() {
        return arguments;
    }

    let mut merged = match arguments {
        serde_json::Value::Object(map) => map,
        _ => serde_json::Map::new(),
    };
    merged.extend(extension.clone());

    serde_json::Value::Object(merged)
}

tokio::task_local! {
    /// Arguments of the MCP tool call being served, set by
    /// `DbFluxServer::call_tool` for the duration of the call. A call that a
    /// policy sends to approval is queued and matched against approvals by
    /// these arguments.
    pub(crate) static TOOL_CALL_ARGUMENTS: serde_json::Value;
}

/// The arguments of the tool call being served, or an empty object when the
/// middleware runs outside `call_tool` (direct calls in tests).
fn current_tool_call_arguments() -> serde_json::Value {
    TOOL_CALL_ARGUMENTS
        .try_with(Clone::clone)
        .unwrap_or_else(|_| serde_json::Value::Object(serde_json::Map::new()))
}

/// Helper to get current epoch time in milliseconds
#[expect(
    clippy::unwrap_used,
    reason = "a sane process clock is assumed to have passed UNIX_EPOCH; the standard \
        library guarantees no such thing, so a pre-epoch reading aborts here instead of \
        yielding a negative timestamp"
)]
fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// Which schema metadata the current client may receive inside the error of
/// another tool, on one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HintPermissions {
    /// Table, view and collection names, as `list_tables` returns them.
    pub table_names: bool,

    /// Column names, as `describe_object` returns them.
    pub column_names: bool,

    /// Database names, as `list_databases` returns them.
    pub databases: bool,

    /// Item ids of the connection's root sections, as `list_root_section_items`
    /// returns them.
    pub section_items: bool,
}

/// Asks the policy engine whether the current client could run the metadata
/// tools on `connection_id` right now, without running them.
///
/// A tool counts only when the decision is a plain allow: a denied tool and one
/// that needs approval are both `false`, as is a policy that fails to
/// evaluate. Nothing is audited and nothing is queued, because no call is
/// made. The trusted-client and MCP-enabled checks are not repeated: the
/// caller is already inside an authorized call by the same client on the same
/// connection.
pub(crate) async fn hint_permissions(state: &ServerState, connection_id: &str) -> HintPermissions {
    let runtime = state.runtime.read().await;

    let policy_engine = dbflux_policy::PolicyEngine::new(
        runtime.policy_assignments_for_engine(),
        runtime.roles_for_engine(),
        runtime.policies_for_engine(),
    );

    drop(runtime);

    let allowed = |tool_id: &str| {
        let decision = policy_engine
            .evaluate(&dbflux_policy::PolicyEvaluationRequest {
                actor_id: dbflux_mcp::server::request_context::policy_actor_id(&state.client_id)
                    .to_string(),
                connection_id: connection_id.to_string(),
                tool_id: tool_id.to_string(),
                classification: ExecutionClassification::Metadata,
            })
            .log_err_with("Failed to evaluate a metadata tool for a not-found hint");

        matches!(decision, Some(dbflux_policy::PolicyDecision::Allow))
    };

    HintPermissions {
        table_names: allowed("list_tables"),
        column_names: allowed("describe_object"),
        databases: allowed("list_databases"),
        section_items: allowed("list_root_section_items"),
    }
}

/// Whether the current client may see the item ids a connection's root sections
/// list, right now, including the gates that run before any policy decision.
///
/// [`hint_permissions`] may assume the trusted-client and MCP-enabled gates
/// passed, because the not-found hints run inside an authorized call. A tool
/// that validates before authorization cannot, so this repeats them: a caller
/// these gates would reject learns nothing from the refusal.
pub(crate) async fn may_list_root_section_items(state: &ServerState, connection_id: &str) -> bool {
    if !state.is_mcp_enabled_for_connection(connection_id).await {
        return false;
    }

    let trusted = {
        let runtime = state.runtime.read().await;

        let Ok(clients) = runtime.list_trusted_clients() else {
            return false;
        };

        let clients: Vec<dbflux_policy::TrustedClient> = clients
            .into_iter()
            .map(|dto| dbflux_policy::TrustedClient {
                id: dto.id,
                name: dto.name,
                issuer: dto.issuer,
                active: dto.active,
            })
            .collect();

        let registry = dbflux_policy::TrustedClientRegistry::new(clients);
        let identity = dbflux_policy::ClientIdentity {
            client_id: dbflux_mcp::server::request_context::policy_actor_id(&state.client_id)
                .to_string(),
            issuer: None,
        };

        matches!(
            registry.evaluate(&identity),
            dbflux_policy::TrustedClientMatch::Trusted { .. }
        )
    };

    trusted && hint_permissions(state, connection_id).await.section_items
}

/// Governance middleware that wraps tool execution with authorization and auditing.
#[derive(Clone)]
pub struct GovernanceMiddleware {
    pub(crate) state: ServerState,
    #[cfg(feature = "telemetry")]
    pub(crate) usage_client: std::sync::Arc<crate::telemetry_usage::McpToolUsageClient>,
    /// Shows a running call in the GUI when one is running; never fails it.
    pub(crate) execution_reporter: std::sync::Arc<McpExecutionReporter>,
}

impl GovernanceMiddleware {
    pub fn new(state: ServerState) -> Self {
        Self {
            #[cfg(feature = "telemetry")]
            usage_client: std::sync::Arc::new(crate::telemetry_usage::McpToolUsageClient::new(
                &state,
            )),
            execution_reporter: std::sync::Arc::new(McpExecutionReporter::for_build(&state)),
            state,
        }
    }

    /// Authorize and execute a tool handler, capturing optional SQL for audit.
    ///
    /// The handler returns `(CallToolResult, AuditDetails)`. If `AuditDetails.query`
    /// is `Some`, it is merged into the success `details_json` under the `"query"` key.
    /// The audit sink applies fingerprinting or raw capture per its configuration.
    pub async fn authorize_and_execute_audited<F, Fut>(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        handler: F,
    ) -> Result<CallToolResult, McpError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(CallToolResult, AuditDetails), McpError>>,
    {
        self.authorize_and_execute_bound(
            tool_id,
            connection_id,
            classification,
            CallBinding::default(),
            handler,
        )
        .await
    }

    /// Like [`Self::authorize_and_execute_audited`], for a call whose approval
    /// and audit record must cover more than the client's arguments: see
    /// [`CallBinding`].
    pub async fn authorize_and_execute_bound<F, Fut>(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        binding: CallBinding,
        handler: F,
    ) -> Result<CallToolResult, McpError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(CallToolResult, AuditDetails), McpError>>,
    {
        let mcp_enabled_for_connection = if let Some(conn_id) = connection_id {
            self.state.is_mcp_enabled_for_connection(conn_id).await
        } else {
            true
        };

        let read_only_connection = match connection_id {
            Some(conn_id) => self.state.is_read_only_connection(conn_id).await,
            None => false,
        };

        let (environment_decision, environment) = match connection_id {
            Some(conn_id) => {
                let evaluation = self
                    .state
                    .environment_evaluation(conn_id, classification)
                    .await;
                (evaluation.decision, evaluation.audit)
            }
            None => (dbflux_core::EnvironmentDecision::Allow, None),
        };

        let mut runtime = self.state.runtime.write().await;

        let trusted_clients = trusted_client_registry(&runtime)?;

        let assignments = runtime.policy_assignments_for_engine();
        let roles = runtime.roles_for_engine();
        let policies = runtime.policies_for_engine();
        let policy_engine = dbflux_policy::PolicyEngine::new(assignments, roles, policies);

        let correlation_id = new_correlation_id();

        let auth_request = AuthorizationRequest {
            identity: RequestIdentity {
                client_id: self.state.client_id.clone(),
                issuer: None,
            },
            connection_id: connection_id.map(String::from).unwrap_or_default(),
            tool_id: tool_id.to_string(),
            classification,
            mcp_enabled_for_connection,
            read_only_connection,
            environment_decision,
            environment,
            correlation_id: Some(correlation_id.clone()),
        };

        let outcome = runtime
            .authorize_with_approval_mut(
                &trusted_clients,
                &policy_engine,
                &auth_request,
                merge_payload(current_tool_call_arguments(), &binding.payload),
                now_epoch_ms(),
            )
            .map_err(|e| McpError::internal_error(format!("Authorization error: {}", e), None))?;

        drop(runtime);

        if !outcome.allowed {
            if outcome.deny_code == Some(APPROVAL_REQUIRED_CODE) {
                return Ok(approval_queued_result(&outcome, tool_id, classification));
            }

            return Err(authorization_error(&outcome));
        }

        let (result, audit_result) = self
            .execute_and_audit(
                tool_id,
                connection_id,
                classification,
                &outcome,
                &binding.target,
                handler,
            )
            .await;
        audit_result?;
        result
    }

    /// Refuses a call from a client the server would reject anyway, before the
    /// tool does anything with side effects (opening a connection runs
    /// PreConnect hooks and reads the keyring).
    ///
    /// It checks, without connecting, that the client is trusted, that MCP is
    /// enabled for the connection and that `tool_id` is not denied at every one
    /// of `classifications`, by the policy, a read-only connection or its
    /// environment rule: the classes the call may turn out to have, as the tool
    /// cannot know the exact one yet. A refusal is recorded
    /// as the same denied `mcp_authorize` event the full authorization records,
    /// carrying the first of `classifications` that the policy did not deny, or
    /// the first of all when it denied every one. A call that passes records
    /// nothing: it is authorized again, with its exact classification and the
    /// approval flow, once the tool has what it needs. A policy that routes the
    /// call to approval passes here for the same reason; nothing is queued by
    /// the gate.
    pub async fn refuse_before_connect(
        &self,
        tool_id: &str,
        connection_id: &str,
        classifications: &[ExecutionClassification],
    ) -> Result<(), McpError> {
        let Some(first) = classifications.first().copied() else {
            return Ok(());
        };
        let mcp_enabled_for_connection = self
            .state
            .is_mcp_enabled_for_connection(connection_id)
            .await;

        // This denial is not about the environment rule, so the event names the
        // environment only: a read never applies a rule.
        let environment = self
            .state
            .environment_evaluation(connection_id, ExecutionClassification::Read)
            .await
            .audit;

        let runtime = self.state.runtime.read().await;
        let trusted_clients = trusted_client_registry(&runtime)?;
        let policy_engine = dbflux_policy::PolicyEngine::new(
            runtime.policy_assignments_for_engine(),
            runtime.roles_for_engine(),
            runtime.policies_for_engine(),
        );

        let identity = dbflux_policy::ClientIdentity {
            client_id: dbflux_mcp::server::request_context::policy_actor_id(&self.state.client_id)
                .to_string(),
            issuer: None,
        };
        let trusted = matches!(
            trusted_clients.evaluate(&identity),
            dbflux_policy::TrustedClientMatch::Trusted { .. }
        );

        // The policy is evaluated only for a client and connection that already
        // pass: a refusal for trust or MCP must be audited even when the policy
        // cannot be evaluated (a stale binding to a deleted role).
        let mut allowed_by_policy = Vec::new();
        if trusted && mcp_enabled_for_connection {
            for classification in classifications {
                let decision = policy_engine
                    .evaluate(&dbflux_policy::PolicyEvaluationRequest {
                        actor_id: dbflux_mcp::server::request_context::policy_actor_id(
                            &self.state.client_id,
                        )
                        .to_string(),
                        connection_id: connection_id.to_string(),
                        tool_id: tool_id.to_string(),
                        classification: *classification,
                    })
                    .map_err(|e| {
                        McpError::internal_error(format!("Authorization error: {}", e), None)
                    })?;
                if !matches!(decision, dbflux_policy::PolicyDecision::Deny(_)) {
                    allowed_by_policy.push(*classification);
                }
            }
        }
        drop(runtime);

        // A call the policy denies anyway keeps that refusal.
        let refusal = if allowed_by_policy.is_empty() {
            ConnectionRefusal {
                classification: first,
                read_only_connection: false,
                environment: crate::state::EnvironmentEvaluation {
                    decision: dbflux_core::EnvironmentDecision::Allow,
                    audit: environment,
                },
            }
        } else {
            match self
                .connection_refusal(connection_id, &allowed_by_policy)
                .await
            {
                Some(refusal) => refusal,
                None => return Ok(()),
            }
        };
        let runtime = self.state.runtime.read().await;

        let outcome = dbflux_mcp::server::authorization::authorize_request(
            &trusted_clients,
            &policy_engine,
            runtime.audit_service(),
            &AuthorizationRequest {
                identity: RequestIdentity {
                    client_id: self.state.client_id.clone(),
                    issuer: None,
                },
                connection_id: connection_id.to_string(),
                tool_id: tool_id.to_string(),
                classification: refusal.classification,
                mcp_enabled_for_connection,
                read_only_connection: refusal.read_only_connection,
                environment_decision: refusal.environment.decision,
                environment: refusal.environment.audit,
                correlation_id: None,
            },
            now_epoch_ms(),
        )
        .map_err(|e| McpError::internal_error(format!("Authorization error: {}", e), None))?;

        Err(authorization_error(&outcome))
    }

    /// The refusal of a read-only connection or its environment rule when it
    /// covers every one of `classifications`, for the first of them. `None`
    /// lets the call continue. Each rule is read once, so the refusal and its
    /// audit record come from the same evaluation.
    async fn connection_refusal(
        &self,
        connection_id: &str,
        classifications: &[ExecutionClassification],
    ) -> Option<ConnectionRefusal> {
        use dbflux_core::EnvironmentDecision;

        let read_only_connection = self.state.is_read_only_connection(connection_id).await;
        let mut first_refusal = None;

        for classification in classifications.iter().copied() {
            let environment = self
                .state
                .environment_evaluation(connection_id, classification)
                .await;
            let mutates = !matches!(
                classification,
                ExecutionClassification::Metadata | ExecutionClassification::Read
            );
            let refused_by_rule = matches!(
                environment.decision,
                EnvironmentDecision::Refuse(_) | EnvironmentDecision::ConfirmTyped
            );
            if !(read_only_connection && mutates) && !refused_by_rule {
                return None;
            }

            first_refusal.get_or_insert(ConnectionRefusal {
                classification,
                read_only_connection,
                environment,
            });
        }

        first_refusal
    }

    /// Records a call its tool refused after the gate let it through and before
    /// it was authorized, as the failed execution event of the tool, and gives
    /// back the error to answer with.
    pub async fn refuse_call(
        &self,
        tool_id: &str,
        connection_id: &str,
        classification: ExecutionClassification,
        binding: &CallBinding,
        error: McpError,
    ) -> McpError {
        let outcome = AuthorizationOutcome {
            allowed: false,
            deny_code: None,
            deny_reason: None,
            correlation_id: None,
            actor_id: self.state.client_id.clone(),
            pending_execution_id: None,
            approved_execution_id: None,
        };
        let refused = Err(error.clone());
        let audited = self
            .audit_execution_with_details(
                tool_id,
                Some(connection_id),
                classification,
                &refused,
                &outcome,
                &AuditDetails::default(),
                &binding.target,
            )
            .await;

        audited.err().unwrap_or(error)
    }

    /// Runs the authorized handler and audits it. Under the `telemetry`
    /// feature the usage capability brackets this exactly: begin before the
    /// handler, finish after the audit, so a completed call credits only when
    /// the handler, the audit and the evidence all succeeded.
    async fn execute_and_audit<F, Fut>(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        outcome: &AuthorizationOutcome,
        target: &serde_json::Map<String, serde_json::Value>,
        handler: F,
    ) -> (Result<CallToolResult, McpError>, Result<(), McpError>)
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(CallToolResult, AuditDetails), McpError>>,
    {
        #[cfg(feature = "telemetry")]
        let evidence = crate::telemetry_usage::capture(tool_id);
        #[cfg(feature = "telemetry")]
        let capability = if evidence.is_some() {
            self.usage_client.begin().await
        } else {
            None
        };
        // Without a capability nothing can be credited, so no response is parsed
        // for evidence. The call-wide claim stays taken, which keeps nested calls out.
        #[cfg(feature = "telemetry")]
        let evidence = evidence.filter(|_| capability.is_some());

        // Registered before the handler runs and finished after it answers, so a
        // GUI that cancels reaches the same token the client's cancellation does.
        let tracking = self
            .track_execution(tool_id, connection_id, classification)
            .await;

        let operation = handler();
        #[cfg(feature = "telemetry")]
        let operation = crate::telemetry_usage::OPERATION.scope(evidence.clone(), async {
            let result = operation.await;
            if let Ok((result, _)) = &result {
                crate::telemetry_usage::observe_final(result);
            }
            result
        });
        let handler_result = operation.await;

        let (result, audit_details) = match handler_result {
            Ok((result, details)) => (Ok(result), details),
            Err(e) => (Err(e), AuditDetails::default()),
        };

        let audit_result = self
            .audit_execution_with_details(
                tool_id,
                connection_id,
                classification,
                &result,
                outcome,
                &audit_details,
                target,
            )
            .await;

        if let Some(tracking) = tracking {
            tracking.finish(reported_as_failed(&result, &audit_result));
        }

        #[cfg(feature = "telemetry")]
        if let Some(capability) = capability {
            let success = audit_result.is_ok()
                && result
                    .as_ref()
                    .is_ok_and(|result| result.is_error != Some(true))
                && evidence
                    .as_ref()
                    .is_some_and(|evidence| evidence.successful());
            // No detached cancellation cleanup: dropping this future abandons the
            // opaque capability to the foreground owner's bounded expiry policy.
            // The tool result is already final and the handler must not rerun, so a
            // missing acknowledgement is logged without payload data and nothing else.
            if self
                .usage_client
                .finish(capability, success)
                .await
                .is_none()
            {
                log::debug!("mcp tool usage finish was not acknowledged");
            }
        }
        (result, audit_result)
    }

    /// Authorize and execute a tool handler with governance controls.
    ///
    /// This method:
    /// 1. Generates one `correlation_id` shared between authorization and execution events
    /// 2. Checks if the client is authorized to execute the tool
    /// 3. Routes to approval flow if required
    /// 4. Executes the handler if authorized
    /// 5. Audits the execution with the shared correlation_id
    pub async fn authorize_and_execute<F, Fut>(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        handler: F,
    ) -> Result<CallToolResult, McpError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<CallToolResult, McpError>>,
    {
        self.authorize_and_execute_audited(tool_id, connection_id, classification, || async {
            handler().await.map(|r| (r, AuditDetails::default()))
        })
        .await
    }

    /// Shows the authorized call in the running GUI, when this request carries
    /// an execution. Calls outside a tool request (tests, direct handler use)
    /// have none and are not reported.
    async fn track_execution(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
    ) -> Option<ExecutionTracking> {
        let execution = crate::execution::current()?;
        Some(
            self.execution_reporter
                .track(
                    &self.state,
                    execution,
                    tool_id,
                    connection_id,
                    classification,
                )
                .await,
        )
    }

    /// Audit a tool execution after authorization succeeds.
    ///
    /// Emits exactly one `mcp_tool_execute` or `mcp_tool_execute_failed` event
    /// with the same `correlation_id` as the authorization event.
    /// When `audit_details.query` is `Some`, the SQL is included in `details_json`
    /// so the audit sink can fingerprint or store it per the capture-query-text setting.
    #[allow(clippy::too_many_arguments)]
    async fn audit_execution_with_details(
        &self,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
        result: &Result<CallToolResult, McpError>,
        outcome: &AuthorizationOutcome,
        audit_details: &AuditDetails,
        target: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), McpError> {
        let environment = match connection_id {
            Some(conn_id) => {
                self.state
                    .environment_evaluation(conn_id, classification)
                    .await
                    .audit
            }
            None => None,
        };

        let runtime = self.state.runtime.read().await;
        let audit_service = runtime.audit_service();

        let ts_ms = now_epoch_ms();
        let correlation_id = outcome
            .correlation_id
            .clone()
            .unwrap_or_else(new_correlation_id);
        let origin = EventOrigin::mcp();
        let conn_id = connection_id.unwrap_or_default();

        match result {
            Ok(call_result) if call_result.is_error != Some(true) => {
                // Success
                let mut event = build_execution_event(
                    ts_ms,
                    EventSeverity::Info,
                    EventOutcome::Success,
                    tool_id,
                    outcome.actor_id.as_str(),
                );

                let ctx = AuditContext::new()
                    .with_origin(origin)
                    .with_correlation_id(correlation_id.as_str())
                    .with_connection_id(conn_id);
                ctx.apply_to(&mut event);

                let mut map = target.clone();
                map.insert(
                    "content_count".to_string(),
                    serde_json::json!(call_result.content.len()),
                );
                if let Some(q) = &audit_details.query {
                    map.insert("query".to_string(), serde_json::Value::String(q.clone()));
                }
                event = event.with_details_json(serde_json::Value::Object(map).to_string());

                record_execution_event(audit_service, event, environment.as_ref())?;
            }
            Ok(call_result) => {
                // Handler returned an error-structured result (is_error == true)
                let error_msg = extract_error_content(call_result);
                let mut event = build_execution_event(
                    ts_ms,
                    EventSeverity::Warn,
                    EventOutcome::Failure,
                    tool_id,
                    outcome.actor_id.as_str(),
                );

                let ctx = AuditContext::new()
                    .with_origin(origin)
                    .with_correlation_id(correlation_id.as_str())
                    .with_connection_id(conn_id);
                ctx.apply_to(&mut event);

                event = with_target_details(event.with_error("handler_error", &error_msg), target);

                record_execution_event(audit_service, event, environment.as_ref())?;
            }
            Err(mcp_error) => {
                // Handler returned an error
                let mut event = build_execution_event(
                    ts_ms,
                    EventSeverity::Error,
                    EventOutcome::Failure,
                    tool_id,
                    outcome.actor_id.as_str(),
                );

                let ctx = AuditContext::new()
                    .with_origin(origin)
                    .with_correlation_id(correlation_id.as_str())
                    .with_connection_id(conn_id);
                ctx.apply_to(&mut event);

                event = with_target_details(
                    event.with_error("handler_error", mcp_error.message.to_string()),
                    target,
                );

                record_execution_event(audit_service, event, environment.as_ref())?;
            }
        }

        Ok(())
    }
}

/// Why [`GovernanceMiddleware::refuse_before_connect`] stops a call its policy
/// allows, with what the audit record of the refusal names.
struct ConnectionRefusal {
    classification: ExecutionClassification,
    read_only_connection: bool,
    environment: crate::state::EnvironmentEvaluation,
}

/// Every classification, from the least to the most privileged: what a call
/// may be when its tool cannot tell yet.
pub(crate) const EVERY_CLASSIFICATION: [ExecutionClassification; 7] = [
    ExecutionClassification::Metadata,
    ExecutionClassification::Read,
    ExecutionClassification::Write,
    ExecutionClassification::Destructive,
    ExecutionClassification::AdminSafe,
    ExecutionClassification::Admin,
    ExecutionClassification::AdminDestructive,
];

/// The trusted clients the runtime knows, as the registry the policy engine
/// checks identities against.
fn trusted_client_registry(
    runtime: &dbflux_mcp::McpRuntime,
) -> Result<dbflux_policy::TrustedClientRegistry, McpError> {
    let clients = runtime.list_trusted_clients().map_err(|e| {
        McpError::internal_error(format!("Failed to list trusted clients: {}", e), None)
    })?;

    Ok(dbflux_policy::TrustedClientRegistry::new(
        clients
            .into_iter()
            .map(|dto| dbflux_policy::TrustedClient {
                id: dto.id,
                name: dto.name,
                issuer: dto.issuer,
                active: dto.active,
            })
            .collect(),
    ))
}

/// `event` with the call's target as its `details_json`, when it has one.
fn with_target_details(
    event: EventRecord,
    target: &serde_json::Map<String, serde_json::Value>,
) -> EventRecord {
    if target.is_empty() {
        return event;
    }

    event.with_details_json(serde_json::Value::Object(target.clone()).to_string())
}

/// Whether the GUI is told the call failed.
///
/// A handler that answered an error fails the call; so does an audit write
/// that failed after the handler succeeded, because `authorize_and_execute_audited`
/// returns that error to the MCP caller while the panel would otherwise show a
/// completed call.
fn reported_as_failed(
    result: &Result<CallToolResult, McpError>,
    audit_result: &Result<(), McpError>,
) -> bool {
    audit_result.is_err()
        || result
            .as_ref()
            .map_or(true, |result| result.is_error == Some(true))
}

/// Builds the error returned for a call that authorization denied.
fn authorization_error(outcome: &AuthorizationOutcome) -> McpError {
    let reason = outcome
        .deny_reason
        .as_deref()
        .unwrap_or("authorization denied");

    McpError::new(
        rmcp::model::ErrorCode::INVALID_REQUEST,
        reason.to_string(),
        outcome
            .deny_code
            .map(|code| serde_json::json!({ "code": code })),
    )
}

/// Builds the result for a call a policy queued for approval.
///
/// Waiting for a person is not a failure, so this is a successful result
/// (`is_error` false). Its structured content carries the pending execution
/// id and the exact steps an agent must follow, so it can hand the decision to
/// the user and retry correctly without guessing.
fn approval_queued_result(
    outcome: &AuthorizationOutcome,
    tool_id: &str,
    classification: ExecutionClassification,
) -> CallToolResult {
    let pending_id = outcome.pending_execution_id.as_deref().unwrap_or("unknown");
    let watch_command = outcome.pending_execution_id.as_deref().and_then(|id| {
        std::env::current_exe()
            .ok()
            .map(|exe| watch_command(&exe, id))
    });

    let mut message = approval_required_message(tool_id, classification, pending_id);
    if let Some(command) = &watch_command {
        message.push_str(&format!(
            " An agent that can run a background command may instead run `{command}`: it prints \
             one JSON line (approved, rejected, expired) and exits when the request is decided."
        ));
    }

    let mut content = serde_json::json!({
        "code": APPROVAL_REQUIRED_CODE,
        "status": "pending",
        "message": message,
        "pending_id": outcome.pending_execution_id,
        "tool_id": tool_id,
        "classification": format!("{classification:?}"),
        "next_action": "call_wait_for_approval_then_repeat_identical_call_when_approved",
        "wait_tool": "wait_for_approval",
        "status_tool": "get_pending_execution",
    });

    if let Some(command) = watch_command
        && let Some(object) = content.as_object_mut()
    {
        object.insert("watch_command".to_string(), serde_json::json!(command));
    }

    CallToolResult::structured(content)
}

/// The ready-to-run command that waits for `pending_id` to be decided.
pub fn watch_command(executable: &std::path::Path, pending_id: &str) -> String {
    format!(
        "{} mcp approvals watch --pending-id {pending_id}",
        command_prefix(&executable.to_string_lossy(), cfg!(windows))
    )
}

/// The executable as the start of a command line: POSIX shell quoting on
/// Unix, and on Windows a PowerShell call (`& '...'`), since PowerShell
/// treats a quoted path without the call operator as a string.
fn command_prefix(executable: &str, windows: bool) -> String {
    if !windows {
        return shell_quote(executable);
    }

    let plain = !executable.is_empty()
        && executable
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "\\/._-:".contains(c));

    if plain {
        executable.to_string()
    } else {
        format!("& '{}'", executable.replace('\'', "''"))
    }
}

fn shell_quote(text: &str) -> String {
    let plain = !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "/._-+:@%=,".contains(c));

    if plain {
        text.to_string()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
}

/// Short, calm message for a call that was queued for approval.
pub fn approval_required_message(
    tool_id: &str,
    classification: ExecutionClassification,
    pending_id: &str,
) -> String {
    format!(
        "Waiting for approval: '{tool_id}' ({classification:?}) is queued as pending execution \
         {pending_id}; it has NOT run. Tell the user it is waiting in DBFlux (Workspace > \
         Pending Approvals); never call approve_execution or reject_execution, they are always \
         denied to MCP clients. Call wait_for_approval with {{\"pending_id\": \"{pending_id}\"}} \
         (it waits a bounded time; call it again while the status is 'still_pending'). When the \
         status is 'approved', repeat this exact call once: the same tool '{tool_id}' with \
         identical arguments. On 'rejected' (the 'reason' field carries what the user wrote) or \
         'expired', do not retry unchanged; repeating the call queues a new request."
    )
}

/// Returns the appropriate typed audit action for a tool execution.
///
/// Query and script executions emit canonical `QUERY_EXECUTE`/`SCRIPT_EXECUTE` events
/// instead of the generic `MCP_TOOL_EXECUTE` event.
fn execution_action(
    tool_id: &str,
    outcome: EventOutcome,
) -> dbflux_core::observability::AuditAction {
    if is_query_tool(tool_id) {
        match outcome {
            EventOutcome::Success => actions::QUERY_EXECUTE,
            EventOutcome::Failure => actions::QUERY_EXECUTE_FAILED,
            _ => actions::QUERY_EXECUTE,
        }
    } else if is_script_tool(tool_id) {
        match outcome {
            EventOutcome::Success => actions::SCRIPT_EXECUTE,
            EventOutcome::Failure => actions::SCRIPT_EXECUTE_FAILED,
            _ => actions::SCRIPT_EXECUTE,
        }
    } else {
        match outcome {
            EventOutcome::Success => actions::MCP_TOOL_EXECUTE,
            EventOutcome::Failure => actions::MCP_TOOL_EXECUTE_FAILED,
            _ => actions::MCP_TOOL_EXECUTE,
        }
    }
}

/// Returns true if the tool is a query tool (select_data, count_records, aggregate_data).
fn is_query_tool(tool_id: &str) -> bool {
    matches!(tool_id, "select_data" | "count_records" | "aggregate_data")
}

/// Returns true if the tool is a script tool (execute_script).
fn is_script_tool(tool_id: &str) -> bool {
    tool_id == "execute_script"
}

/// Records one MCP tool execution event, with the operator-link facts when the
/// call came through an operator's link.
fn record_execution_event(
    audit_service: &dbflux_audit::AuditService,
    event: EventRecord,
    environment: Option<&dbflux_core::EnvironmentAudit>,
) -> Result<(), McpError> {
    audit_service
        .record(
            dbflux_mcp::server::request_context::with_operator_link_details(
                event.with_environment(environment),
            ),
        )
        .map(|_record| ())
        .map_err(|error| McpError::internal_error(format!("Execution audit error: {error}"), None))
}

/// Builds a canonical MCP tool execution event (without context fields — apply those separately).
fn build_execution_event(
    ts_ms: i64,
    level: EventSeverity,
    outcome: EventOutcome,
    tool_id: &str,
    actor_id: &str,
) -> EventRecord {
    let action = execution_action(tool_id, outcome);

    let summary = if is_query_tool(tool_id) {
        format!("Query {}: tool={}", outcome.as_str(), tool_id)
    } else if is_script_tool(tool_id) {
        format!("Script {}: tool={}", outcome.as_str(), tool_id)
    } else {
        format!("MCP tool {}: tool={}", outcome.as_str(), tool_id)
    };

    EventRecord::new(ts_ms, level, EventCategory::Mcp, outcome)
        .with_typed_action(action)
        .with_summary(summary)
        .with_actor_id(actor_id)
        .with_object_ref("tool", tool_id)
}

/// Extracts the error content from a [`CallToolResult`] that has `is_error == true`.
///
/// `CallToolResult.content` is a `Vec<ContentBlock>`, the MCP 2025-11-25 unified
/// content union, so the variants are matched directly.
fn extract_error_content(result: &CallToolResult) -> String {
    let mut msgs = Vec::new();
    for content in &result.content {
        match content {
            ContentBlock::Text(text) => {
                msgs.push(text.text.clone());
            }
            ContentBlock::Image(img) => {
                msgs.push(format!("[image: {} bytes]", img.data.len()));
            }
            ContentBlock::Audio(_) => {
                msgs.push("[audio content]".to_string());
            }
            ContentBlock::Resource(res) => {
                match &res.resource {
                    rmcp::model::ResourceContents::TextResourceContents { uri, .. }
                    | rmcp::model::ResourceContents::BlobResourceContents { uri, .. } => {
                        msgs.push(format!("[resource: {}]", uri));
                    }
                    _ => {}
                };
            }
            ContentBlock::ResourceLink(link) => {
                msgs.push(format!("[resource_link: {}]", link.uri));
            }
            _ => {}
        }
    }
    msgs.join("\n")
}

#[cfg(test)]
pub(crate) mod tests;
