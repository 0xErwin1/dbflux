---
title: MCP governance — flows
owner: TBD
sources:
  - crates/dbflux_mcp_server/src/governance/mod.rs
  - crates/dbflux_mcp_server/src/tools/approval.rs
  - crates/dbflux_mcp_server/src/approvals_watch/**
  - crates/dbflux_mcp/src/server/authorization.rs
  - crates/dbflux_mcp/src/runtime.rs
  - crates/dbflux_mcp/src/pending_queue.rs
  - crates/dbflux_app/src/app_state/mod.rs
  - crates/dbflux_audit/src/lib.rs
verified: 74c1b6547
status: current
---

# Flows

Terms: [glossary](../../glossary.md). Components: [README](README.md). Statuses: [states](states.md).

## Authorized tool call (allow, deny, queue)

Every tool handler calls `GovernanceMiddleware.authorize_and_execute*` with its tool id, connection id and `ExecutionClassification` (`crates/dbflux_mcp_server/src/governance/mod.rs`). One `correlation_id` is generated and shared by the authorization and execution events.

```mermaid
sequenceDiagram
    autonumber
    participant C as MCP client
    participant M as GovernanceMiddleware
    participant R as McpRuntime
    participant P as PolicyEngine
    participant A as ApprovalService
    participant L as AuditService
    participant H as Tool handler
    C->>M: tools/call (tool, args)
    M->>R: authorize_with_approval_mut
    alt approve_execution or reject_execution
        R->>L: mcp_authorize failure self_approval_forbidden
        R-->>M: not allowed
    else connection not MCP-enabled
        R->>L: mcp_authorize failure connection_not_mcp_enabled
        R-->>M: not allowed
    else read-only connection and class above Read
        R->>L: mcp_authorize failure connection_read_only
        R-->>M: not allowed
    else client untrusted or inactive
        R->>L: mcp_authorize failure untrusted_client
        R-->>M: not allowed
    else gates passed
        R->>P: evaluate(actor, connection, tool, class)
        alt Allow
            R->>L: mcp_authorize success
        else Deny
            R->>L: mcp_authorize failure policy_denied
        else RequireApproval
            R->>A: consume approved or queue (see approval flow)
            R->>L: mcp_authorize success, pending or failure
        end
    end
    alt allowed
        M->>H: run handler
        H-->>M: result or error
        M->>L: mcp_tool_execute or _failed (same correlation id)
        M-->>C: result
    else queued (approval_required)
        M-->>C: structured result with pending_id, wait_tool
    else denied
        M-->>C: MCP error with deny code
    end
```

Details grounded in code:

- Gate order and the event per branch: `crates/dbflux_mcp/src/server/authorization.rs:authorize_request_with_approval`. Exactly one `mcp_authorize` event per call; outcome `success` (allowed, including a consumed approval), `pending` (queued) or `failure` (denied).
- A denial returns an MCP error through `authorization_error`; `approval_required` instead returns a successful structured result (`approval_queued_result`), including a `watch_command` for agents that can run a background process.
- Execution audit: `audit_execution_with_details` emits `mcp_tool_execute` (success, info), `mcp_tool_execute_failed` with `handler_error` for an `is_error` result (warn) or an `McpError` (error). Query tools (`select_data`, `count_records`, `aggregate_data`) emit `QUERY_EXECUTE` actions and `execute_script` emits `SCRIPT_EXECUTE` instead (`execution_action`).
- Failure of the audit write: `audit_execution_with_details` returns an `McpError` ("Execution audit error"); `authorize_and_execute_bound` returns `audit_result?` before the handler result, so an audit failure after a successful handler is reported to the client as an error. > Inferred: the handler's side effect has already happened at that point.
- Authorization errors (policy evaluation, audit record, approval flow) abort the call with an internal error (`AuthorizationError`).
- Some tools check before connecting: `refuse_before_connect` repeats the trusted-client, MCP-enabled and deny checks across the classes the call might have, records a denied `mcp_authorize` event on refusal, and records nothing on success (the call is authorized again later).
- The audit service redacts sensitive values, replaces query text by a fingerprint unless `capture_query_text`, and caps `details_json` before storing (`AuditService.preprocess_event_for_storage`); see [data](data.md).

## Approval flow

```mermaid
sequenceDiagram
    autonumber
    participant C as MCP client
    participant S as MCP server
    participant Q as app_pending_executions
    participant G as GUI (dbflux_app)
    actor U as Person
    participant L as AuditService
    C->>S: tool call (policy says Ask)
    S->>Q: consume_approved(plan)
    Q-->>S: none
    S->>Q: create_pending (dedupe, cap 20 per actor, ttl)
    S->>L: mcp_authorize pending
    S-->>C: approval_required + pending_id
    C->>S: wait_for_approval(pending_id, timeout 1..120 s, default 60)
    loop until decided or timeout
        S->>Q: get_execution
        S-->>S: sleep 1 s (WAIT_POLL_INTERVAL)
    end
    U->>G: approve or reject (Pending Approvals)
    G->>Q: decide_pending (atomic)
    G->>L: mcp_approve_execution or mcp_reject_execution
    S-->>C: approved / rejected + reason / expired / still_pending
    C->>S: identical tool call
    S->>Q: consume_approved(plan)
    Q-->>S: approval (status consumed)
    S->>L: mcp_authorize success (decision approved)
```

- The GUI and the server share the queue through `dbflux.db`: the server opens the SQLite store, falling back to an in-memory store with a logged error if that fails, in which case approvals made in the GUI cannot reach it (`crates/dbflux_mcp_server/src/state/mod.rs:pending_execution_store`).
- `request_execution` is an alternative entry: it queues a plan explicitly, with classification `Admin.max(class of target tool)`; the four approval-queue tools are exempt from being queued themselves (`APPROVAL_QUEUE_TOOLS` in `crates/dbflux_mcp/src/runtime.rs`).
- The approved call must be identical: actor, connection, tool and payload (`approval_matches_plan`); the classification is not compared. The payload includes bound fields from `CallBinding` for tools that need more than the client's arguments.
- A decision is recorded in the store first and audited afterwards: `PendingQueue.decide` writes the decision and returns the event; `McpRuntime.record_decision` writes the audit row. A decision that loses a race leaves no audit row (comment in `crates/dbflux_mcp/src/pending_queue.rs:PendingQueue.reject`). Conversely, if the audit write fails after the store write, the decision stands without an audit row. > Inferred from the ordering; confirm.
- The GUI claims a decision slot per pending id (`begin_pending_decision` / `complete_pending_decision` in `crates/dbflux_app/src/app_state/mod.rs`) so a second click does nothing while one is in flight.
- `dbflux mcp approvals watch` is a second reader of the store that prints one JSON line per decision (`crates/dbflux_mcp_server/src/approvals_watch/mod.rs`).

Failure and edge paths:

| Situation | Result | Code |
|---|---|---|
| Actor already has 20 pending | Call denied with `pending_approval_limit_reached`; event outcome failure | `ApprovalResolution::LimitReached`, `MAX_PENDING_PER_ACTOR` |
| Identical plan already pending | Existing pending id returned, no new row | `ApprovalService.request_execution` |
| Person rejects | `wait_for_approval` returns `rejected` with the reason (default text `rejected by approver`); agent must not retry unchanged | `PendingQueue.reject`, `approval_state` |
| TTL passes before a decision | Status derived `expired`; repeating the call queues a new request | `classify_execution` |
| Approved but never used before TTL | `consume_approved` no longer matches; `expired` | `consume_approved` |
| Two deciders race | `decide_pending` gives `Some` to one; the other gets `PendingNotFound` | `PendingExecutionStore.decide_pending` |
| MCP client calls `approve_execution` / `reject_execution` | Denied `self_approval_forbidden`, audited | `HUMAN_ONLY_APPROVAL_TOOLS` |

## Startup and configuration load

```mermaid
sequenceDiagram
    autonumber
    participant CLI as dbflux mcp --client-id
    participant S as ServerState
    participant DB as dbflux.db
    participant R as McpRuntime
    CLI->>S: ServerState::new
    S->>DB: open storage, load profiles
    S->>R: McpRuntime::new (audit service, pending store, purge)
    S->>R: seed builtin roles and policies
    S->>DB: read trusted clients, roles, policies
    S->>R: upsert loaded entries
    S->>S: validate client id is an active trusted client
    S->>R: load per-profile assignments, global assignments
```

- If the client id is not an active trusted client, startup fails with instructions to add it in Settings (MCP, Clients) (`validate_client_id`).
- Governance is loaded once at startup into in-memory maps (`McpRuntime`). > Inferred: changes made in the GUI after the server started are not seen until the server restarts; no reload path was found in the files read. Confirm.
- Per-profile assignments come from `profile.mcp_governance` and apply only when its `enabled` flag is set (`load_profile_assignment`); `create_global_assignments` adds an assignment with an empty connection id per active trusted client (not read in detail).

## Open questions

- Does the server reload governance after GUI edits without a restart (owner: TBD)?
- What is the intended behavior when the audit write fails after a handler succeeded (owner: TBD)?
