---
title: MCP governance — states
owner: TBD
sources:
  - crates/dbflux_approval/src/**
  - crates/dbflux_storage/src/pending_executions.rs
  - crates/dbflux_policy/src/engine.rs
  - crates/dbflux_mcp/src/server/authorization.rs
  - crates/dbflux_mcp/src/pending_queue.rs
  - crates/dbflux_mcp_server/src/tools/approval.rs
verified: 74c1b6547
status: current
---

# States

Terms: [glossary](../../glossary.md). Storage: [data](data.md). Sequences: [flows](flows.md).

## Pending execution

Stored status is `PendingStatus` (`crates/dbflux_approval/src/store.rs`): `Pending`, `Approved`, `Rejected`, `Consumed`. `Expired` exists only as a derived `ApprovalOutcome` (`crates/dbflux_approval/src/outcome.rs:classify_execution`): when `expires_at <= now`, a `Pending` or `Approved` row classifies as `Expired`; `Rejected` and `Consumed` win over expiry.

```mermaid
stateDiagram-v2
    [*] --> Pending: request_execution / policy RequireApproval
    Pending --> Approved: GUI approve
    Pending --> Rejected: GUI reject
    Approved --> Consumed: identical call runs once
    Pending --> Expired: expires_at reached (derived)
    Approved --> Expired: expires_at reached (derived)
    Rejected --> [*]: purged
    Consumed --> [*]: purged
    Expired --> [*]: purged
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| (none) | Pending | Policy decision `RequireApproval` for a call, or the `request_execution` tool | An identical pending plan (actor, connection, tool, payload) returns the existing entry; fewer than `MAX_PENDING_PER_ACTOR` (20) pending for the actor, else `PendingLimitReached`; `expires_at = now + ttl` (24 h default) | `ApprovalService.request_execution`, `SqlitePendingExecutionStore.create_pending` |
| Pending | Approved | A person approves in the GUI (`approve_mcp_pending_execution`, actor `local`) | Atomic: row still `pending` and not expired; else the store returns `None` and the service raises `PendingNotFound` | `PendingExecutionStore.decide_pending`, `ApprovalService.approve`, `PendingQueue.approve` |
| Pending | Rejected | A person rejects, with optional reason | Same guard; reason normalized (trim, blank dropped, 500 chars) and stored | `ApprovalService.reject`, `PendingQueue.reject` |
| Approved | Consumed | The next call with the same actor, connection, tool and payload | Oldest matching approved, unexpired row; classification not compared; `UPDATE ... WHERE status='approved'` makes it exactly-once | `PendingExecutionStore.consume_approved`, `RuntimeApprovalGate.resolve` |
| Pending / Approved | Expired | Clock passes `expires_at` | Not a write: `list_pending`, `decide_pending`, `consume_approved` filter on `expires_at`; `classify_execution` reports it | `classify_execution` |
| Rejected / Consumed / expired | (deleted) | `McpRuntime::new` calls purge at construction | Unexpired approved rows are kept | `purge_terminal_and_expired` |

The tool-facing mapping in `wait_for_approval` / `get_pending_execution` (`crates/dbflux_mcp_server/src/tools/approval.rs:approval_state`) maps `Pending` to `still_pending`, `Approved` to `approved`, `Rejected` to `rejected` (with `reason`), `Expired` to `expired`, and `Consumed` to `not_found`.

MCP clients cannot decide: `approve_execution` and `reject_execution` are denied with `self_approval_forbidden` before any policy runs (`HUMAN_ONLY_APPROVAL_TOOLS` in `crates/dbflux_mcp/src/server/authorization.rs`).

### Findings

- The `PendingExecutionStore` trait exposes `update_status` and `record_rejection`, which set a status with no source-state guard. Production decisions go through `decide_pending`; `update_status` is called only from tests in the code searched. > Inferred: the unguarded methods are legacy and could allow e.g. `Consumed -> Approved` if used.
- `ApprovalError::InvalidTransition` is defined but never returned by production code; a decision on an already-decided or expired row surfaces as `PendingNotFound` (`decide_pending` returns `None`). The error message for the agent therefore does not distinguish "unknown" from "already decided".
- Expired rows are not deleted until the next `McpRuntime::new`; between runs they stay in the table (harmless to reads because every read filters on `expires_at`).
- `PendingQueue.get` and `handlers/approval.rs:get_pending_execution` look the id up in `list_pending` (pending and unexpired only), whereas `ApprovalService.get_execution` returns any status. The GUI detail view therefore cannot show a decided row.

## Policy decision

`PolicyEngine.evaluate` is a pure function over the policies that apply to (actor, connection); it has no stored state.

```mermaid
stateDiagram-v2
    [*] --> Collect
    Collect --> Deny_NoAssignment: no policy ids for actor on connection
    Collect --> Match
    Match --> Allow: a policy lists tool and class is Allow
    Match --> RequireApproval: no Allow, some policy lists tool and class is Ask
    Match --> Deny_Class: tool listed, class Deny everywhere
    Match --> Deny_NoPolicy: no tool match, no policies defined
    Match --> Deny_Tool: no tool match, policies exist
    Allow --> [*]
    RequireApproval --> [*]
    Deny_NoAssignment --> [*]
    Deny_Class --> [*]
    Deny_NoPolicy --> [*]
    Deny_Tool --> [*]
```

| Outcome | Condition | Code |
|---|---|---|
| `Deny(NoAssignment)` | No assignment applies, or its roles and policies are empty | `crates/dbflux_policy/src/engine.rs:PolicyEngine.evaluate` |
| `Allow` | Any policy listing the tool allows the class (most permissive wins: Allow over Ask over Deny) | same |
| `RequireApproval` | No Allow, at least one Ask | same |
| `Deny(ClassificationDenied)` | Tool listed, class in neither list | same |
| `Deny(NoPolicy)` / `Deny(ToolDenied)` | No policy lists the tool; `NoPolicy` only if the engine has zero policies | same |
| error `MissingRole` | An assignment names a role id the engine does not know | same |

Gates before the engine, in order (`crates/dbflux_mcp/src/server/authorization.rs:authorize_request_with_approval`): human-only approval tools, connection not MCP-enabled, read-only connection and class above `Read`, untrusted or inactive client.

### Findings

- `PolicyDecisionReason::NoPolicy` needs an engine with zero policies, but the server seeds three built-in policies (`builtin_policies`, loaded in `state/mod.rs:load_governance_into_runtime`), so it appears unreachable there. > Inferred from the two code paths; confirm.
- Deny is not a veto: policies are additive grants, so a deny in one policy never overrides an allow in another (doc comment on `PolicyEngine.evaluate`). Confirm this is the intended product semantics (owner: TBD).

## Open questions

- Should `update_status` / `record_rejection` be removed from the trait (owner: TBD)?
- Should a decided or expired row be visible in the GUI detail (owner: TBD)?
