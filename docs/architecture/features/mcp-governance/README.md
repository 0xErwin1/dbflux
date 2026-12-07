---
title: MCP governance
owner: TBD
sources:
  - crates/dbflux_mcp/src/**
  - crates/dbflux_mcp_server/src/**
  - crates/dbflux_policy/src/**
  - crates/dbflux_approval/src/**
  - crates/dbflux_audit/src/**
verified: 74c1b6547
status: current
---

# MCP governance

Every tool call an AI client makes through the DBFlux MCP server is classified, checked against trusted clients and policies, optionally held for human approval, executed, and audited. The canonical summary lives in [ARCHITECTURE.md, MCP Governance System](../../../../ARCHITECTURE.md#mcp-governance-system); this page adds the component map and links to data, states and flows. Terms are defined in the [glossary](../../glossary.md).

Users:

- AI agents (MCP clients) that call tools through `dbflux mcp --client-id <id>`.
- A person in the DBFlux GUI who approves or rejects pending executions and configures clients, roles and policies.

Main use cases:

- Let an agent read schema and data under a policy.
- Route mutating calls to a human approval queue (`approval_required`), then run the identical call once after approval.
- Deny everything else with a coded reason and record every decision in the audit log.

## Components (C4 level 3)

```mermaid
flowchart TB
    agent["MCP client (external)"]
    subgraph server["dbflux_mcp_server (process: dbflux mcp)"]
        tools["tools/* handlers"]
        mw["GovernanceMiddleware"]
        state["ServerState"]
    end
    subgraph mcp["dbflux_mcp"]
        runtime["McpRuntime"]
        authz["authorize_request_with_approval"]
        queue["PendingQueue"]
        catalog["tool_catalog + built_ins"]
    end
    policy["dbflux_policy: PolicyEngine, TrustedClientRegistry"]
    approval["dbflux_approval: ApprovalService, PendingExecutionStore"]
    audit["dbflux_audit: AuditService"]
    storage[("dbflux_storage: dbflux.db")]
    app["dbflux_app (GUI approvals)"]

    agent -->|"JSON-RPC stdio"| tools
    tools --> mw
    mw --> runtime
    runtime --> authz
    authz --> policy
    authz --> approval
    authz --> audit
    runtime --> queue
    queue --> approval
    approval --> storage
    audit --> storage
    state --> storage
    app --> queue
    app --> runtime
```

| Component | Responsibility | Code |
|---|---|---|
| `GovernanceMiddleware` | Wraps each tool handler: authorize, run, audit execution with a shared correlation id | `crates/dbflux_mcp_server/src/governance/mod.rs:GovernanceMiddleware.authorize_and_execute_bound` |
| `ServerState` | Loads governance from SQLite into the runtime at startup, tracks MCP-enabled and read-only per connection | `crates/dbflux_mcp_server/src/state/mod.rs:ServerState::new` |
| Approval tools | `request_execution`, `list_pending_executions`, `get_pending_execution`, `wait_for_approval`; `approve_execution`/`reject_execution` always denied | `crates/dbflux_mcp_server/src/tools/approval.rs` |
| `McpRuntime` | In-memory trusted clients, roles, policies, per-connection assignments; owns `ApprovalService` and `AuditService`; implements `McpGovernanceService` | `crates/dbflux_mcp/src/runtime.rs:McpRuntime` |
| `authorize_request_with_approval` | Ordered gates, one `mcp_authorize` audit event per call | `crates/dbflux_mcp/src/server/authorization.rs` |
| `PendingQueue` | `Send` handle on the pending store: list, get, decide; builds the decision audit event | `crates/dbflux_mcp/src/pending_queue.rs:PendingQueue` |
| Tool catalog / built-ins | Canonical v1 tool ids; built-in `builtin/*` roles and policies | `crates/dbflux_mcp/src/tool_catalog.rs`, `crates/dbflux_mcp/src/built_ins.rs` |
| `PolicyEngine` | Evaluates actor + connection + tool + class to Allow / RequireApproval / Deny | `crates/dbflux_policy/src/engine.rs:PolicyEngine.evaluate` |
| `TrustedClientRegistry` | Matches a client id (and optional issuer) to an active trusted client | `crates/dbflux_policy/src/trusted_clients.rs` |
| `ApprovalService` | Request (dedupe, per-actor cap, TTL), approve, reject, consume | `crates/dbflux_approval/src/service.rs` |
| `SqlitePendingExecutionStore` | Shared `app_pending_executions` queue used by the server and the GUI | `crates/dbflux_storage/src/pending_executions.rs` |
| `AuditService` | Validates, fingerprints, redacts, truncates and stores events; query, export, purge | `crates/dbflux_audit/src/lib.rs:AuditService` |

## Depends on / used by

- Uses: `dbflux_core` (`EventRecord`, `EventSink`, `ExecutionClassification` re-export, drivers), `dbflux_storage` (SQLite `dbflux.db`).
- Used by: `dbflux_app` (`approve_mcp_pending_execution`, `reject_mcp_pending_execution` in `crates/dbflux_app/src/app_state/mod.rs`), the MCP Settings section and Pending Approvals view in the GUI.
- External: MCP clients over stdio JSON-RPC. Authentication is process identity only (`--client-id`); see the trust model in [ARCHITECTURE.md](../../../../ARCHITECTURE.md#mcp-governance-system).

## Findings

- `route_tool` in `crates/dbflux_mcp/src/server/router.rs` uses tool ids that differ from `CANONICAL_V1_TOOLS` (`get_connection`, `get_connection_metadata`, `run_script`; no `connect`, `execute_script`, write or DDL tools) and is referenced only from `crates/dbflux_mcp/tests/`. It is not on the production call path (the server dispatches through `rmcp` tool routers in `crates/dbflux_mcp_server/src/tools/`). `validate_v1_transport_profile` in `server/bootstrap.rs` is likewise used only by tests.
  > Inferred: both are leftovers of an earlier design; confirm before documenting them as part of the runtime.

## Open questions

- Owner of this feature: TBD (owner: TBD).
- Should `router.rs` and `bootstrap.rs` be removed or wired in? (owner: TBD)

## See also

[Data](data.md) · [States](states.md) · [Flows](flows.md)
