---
title: MCP governance — data model
owner: TBD
sources:
  - crates/dbflux_storage/src/migrations/mod_001_initial.rs
  - crates/dbflux_storage/src/migrations/aud_schema.rs
  - crates/dbflux_storage/src/migrations/mod_018_app_pending_executions.rs
  - crates/dbflux_storage/src/migrations/mod_034_cfg_tool_policy_approval_classes.rs
  - crates/dbflux_storage/src/migrations/mod_036_app_pending_execution_rejection_reason.rs
  - crates/dbflux_storage/src/pending_executions.rs
  - crates/dbflux_storage/src/repositories/governance_settings.rs
  - crates/dbflux_storage/src/repositories/audit.rs
  - crates/dbflux_policy/src/**
  - crates/dbflux_approval/src/store.rs
verified: 74c1b6547
status: current
---

# Data model

All tables live in the one internal SQLite file `dbflux.db`, reached only through `dbflux_storage` (see [ARCHITECTURE.md, Storage & Configuration](../../../../ARCHITECTURE.md#storage--configuration)). Schemas below are read from the migrations; there is no generator, so regenerate by hand when a migration changes them. Terms: [glossary](../../glossary.md).

## Governance configuration

```mermaid
erDiagram
    cfg_governance_settings ||--o{ cfg_trusted_clients : has
    cfg_governance_settings ||--o{ cfg_policy_roles : has
    cfg_governance_settings ||--o{ cfg_tool_policies : has
    cfg_tool_policies ||--o{ cfg_tool_policy_allowed_tools : lists
    cfg_tool_policies ||--o{ cfg_tool_policy_allowed_classes : allows
    cfg_tool_policies ||--o{ cfg_tool_policy_approval_classes : asks
    cfg_connection_profiles ||--o{ cfg_connection_profile_governance : has
    cfg_connection_profiles ||--o{ cfg_connection_profile_governance_bindings : binds
    cfg_connection_profile_governance_bindings ||--o{ cfg_connection_profile_gov_binding_roles : grants
    cfg_connection_profile_governance_bindings ||--o{ cfg_connection_profile_gov_binding_policies : grants
    cfg_governance_settings {
        int id PK
        int mcp_enabled_by_default
    }
    cfg_trusted_clients {
        text id PK
        text client_id
        text name
        text issuer
        int active
    }
    cfg_policy_roles {
        text id PK
        text role_id
    }
    cfg_tool_policies {
        text id PK
        text policy_id
    }
    cfg_connection_profile_governance_bindings {
        text id PK
        text profile_id FK
        text actor_id
        int order_index
    }
```

### Dictionary

| Entity.field | Type | Meaning | Valid values | Written by |
|---|---|---|---|---|
| cfg_governance_settings.mcp_enabled_by_default | integer | Default MCP enablement for connections; singleton row (`CHECK id = 1`), default 0 | 0, 1 | `GovernanceSettingsRepository.upsert` |
| cfg_trusted_clients.client_id | text | Id an MCP client presents via `--client-id` | free text | `replace_trusted_clients` |
| cfg_trusted_clients.issuer | text, null | If set, the identity's issuer must equal it; null matches any issuer | free text | same |
| cfg_trusted_clients.active | integer | Inactive clients are treated as untrusted | 0, 1 (default 1) | same |
| cfg_policy_roles.role_id | text | Role name. The table has no column linking a role to policies | free text | `replace_policy_roles` |
| cfg_tool_policies.policy_id | text | Policy name | free text; `builtin/` prefix reserved | `replace_tool_policies` |
| cfg_tool_policy_allowed_tools.tool_name | text | Tool ids the policy grants; unique per policy | canonical tool ids | `replace_allowed_tools` |
| cfg_tool_policy_allowed_classes.class_name | text | Classes with decision Allow | `metadata`, `read`, `write`, `destructive`, `admin_safe`, `admin`, `admin_destructive` | `replace_allowed_classes` |
| cfg_tool_policy_approval_classes.class_name | text | Classes with decision Ask (human approval) | same set | `replace_approval_classes` |
| cfg_connection_profile_governance.governance_key / governance_value | text / text, null | Per-profile key-value settings, unique per (profile, key) | key set TBD | `ConnectionProfileGovernanceRepository` |
| cfg_connection_profile_governance_bindings.actor_id | text | Actor (client id) bound to the profile; ordered by `order_index` | free text | `ConnectionProfileGovernanceBindingsRepository.insert` |
| ..._gov_binding_roles.role_id / ..._gov_binding_policies.policy_id | text | Roles and policies granted to that actor on that profile | ids | binding repositories |

Class decision encoding (`crates/dbflux_policy/src/engine.rs:ToolPolicy.class_decision`): in `approval_classes` = Ask, else in `allowed_classes` = Allow, else Deny; both = Ask. Migration 034 moved the mutating classes (`write`, `destructive`, `admin_safe`, `admin`, `admin_destructive`) out of `cfg_tool_policy_allowed_classes` into the approval table (`mod_034_cfg_tool_policy_approval_classes.rs`).

Not persisted: built-in roles and policies (`builtin/read-only`, `builtin/write`, `builtin/admin`) are seeded in memory at startup from `crates/dbflux_mcp/src/built_ins.rs`, and persisted built-in roles are skipped on load (`crates/dbflux_mcp_server/src/state/mod.rs:apply_governance_settings`).

Findings:

- Custom roles lose their policies: `cfg_policy_roles` stores only `role_id`, and the server loads roles with `policy_ids: vec![]` (`crates/dbflux_mcp_server/src/state/mod.rs:load_governance_settings`). > Inferred: a user-defined role therefore grants nothing on the server side unless its policies are attached through a binding; confirm intended.
- The in-memory `ToolPolicy.id` / `PolicyRole.id` maps to the `policy_id` / `role_id` columns, not to the row `id`.

## Pending executions

```mermaid
erDiagram
    app_pending_executions {
        text id PK
        text tool_id
        text connection_id
        text actor_id
        text classification
        text payload_json
        text status
        int created_at
        int expires_at
        text rejection_reason
    }
```

No foreign keys; `idx_app_pending_executions_status` on `status` (`mod_018_app_pending_executions.rs`).

| Field | Type | Meaning | Valid values | Written by |
|---|---|---|---|---|
| id | text | UUID of the pending execution | UUID string | `SqlitePendingExecutionStore.create_pending` |
| tool_id, connection_id, actor_id | text | The plan being held: tool, connection and requesting client | tool ids | same |
| classification | text | JSON-serialized `ExecutionClassification` of the request. For `request_execution` it is escalated to at least `admin` | see classes above | same |
| payload_json | text | The tool arguments (plus bound fields); an approval only matches an identical payload | JSON | same |
| status | text | Lifecycle state, see [states](states.md) | `pending`, `approved`, `rejected`, `consumed` (default `pending`) | `decide_pending`, `consume_approved` |
| created_at | integer | Epoch ms at creation | | `create_pending` |
| expires_at | integer, null | Epoch ms deadline; `now + ttl` (default 24 h, `DEFAULT_APPROVAL_TTL_MS`) | | `ApprovalService.request_execution` |
| rejection_reason | text, null | Person's reason, trimmed, max 500 chars (`MAX_REJECTION_REASON_CHARS`); added by migration 036 | | `decide_pending` |

`expired` is not a stored status; it is derived from `expires_at` (see [states](states.md)).

## Audit events

```mermaid
erDiagram
    aud_audit_events ||--o{ aud_audit_event_entities : "declared, unused"
    aud_audit_events ||--o{ aud_audit_event_attributes : "declared, unused"
    aud_audit_events {
        int id PK
        text actor_id
        text tool_id
        text decision
        text category
        text action
        text outcome
        text correlation_id
        int created_at_epoch_ms
    }
    cfg_audit_settings {
        int id PK
        int retention_days
        int enabled
    }
```

`aud_audit_events` has more columns than shown; the dictionary lists all (`crates/dbflux_storage/src/migrations/aud_schema.rs`, `AppendAuditEventExtended` in `crates/dbflux_storage/src/repositories/audit.rs`).

| Field | Type | Meaning | Valid values | Written by |
|---|---|---|---|---|
| id | integer PK autoincrement | Event id | | SQLite |
| actor_id | text, not null | Client id, `local`, or `system`; when absent, `local` for a local user event, else `unknown` | | `AuditService.preprocess_event_for_storage` |
| tool_id, decision | text, not null | Legacy columns, projected from `action`/`outcome` | | `SqliteAuditStore.projected_legacy_tool_id` / `projected_legacy_decision` |
| reason | text, null | Set only for action `mcp_reject_execution` (the error message) | | `SqliteAuditStore.record` |
| profile_id, classification | text, null | Legacy columns; always written as null by the store | null | `SqliteAuditStore.record` |
| duration_ms | integer, null | Duration of the operation | ms | caller |
| created_at / created_at_epoch_ms | text / integer | Time; epoch ms comes from `EventRecord.ts_ms` | | store |
| level | text | Severity | `EventSeverity::as_str` | caller |
| category | text | Event category | `Query`, `Connection`, `Hook`, `Script`, `Mcp`, `Governance`, `Config`, `System` per [ARCHITECTURE.md](../../../../ARCHITECTURE.md#mcp-governance-system) | caller |
| action | text | Typed action. MCP ones: `mcp_authorize`, `mcp_approve_execution`, `mcp_reject_execution`, `mcp_tool_execute`, `mcp_tool_execute_failed` (`crates/dbflux_core/src/observability/actions.rs`); query and script tools use `QUERY_EXECUTE(_FAILED)` / `SCRIPT_EXECUTE(_FAILED)` | | caller |
| outcome | text | `success`, `failure`, `pending` (seen in `authorization.rs`) | | caller |
| actor_type, source_id | text | Who and from where (`EventOrigin::mcp()`, `::local()`, `::system()`) | | caller |
| summary | text | Required for every event | | caller |
| connection_id, database_name, driver_id | text | Target context | | caller |
| object_type, object_id | text | Affected object; `object_id` required for category `Mcp` (e.g. `pending_execution` id or tool id) | | caller |
| details_json | text | Structured detail; query text replaced by a fingerprint unless `capture_query_text`; redacted; capped (default 65536 bytes) with a `{"__truncated":true,...}` envelope | JSON | `AuditService` |
| error_code, error_message | text | Deny or failure code (`policy_denied`, `untrusted_client`, `approval_required`, `handler_error`, ...) | | caller |
| session_id, correlation_id | text | `correlation_id` links the `mcp_authorize` event to the execution event of the same call | | caller |

Validation (`crates/dbflux_audit/src/lib.rs:AuditService.validate_event`): every event needs `action` and `summary`; category `Mcp` also needs `actor_id` and `object_id`.

Settings (`cfg_audit_settings`, `mod_003_audit_settings.rs`): `enabled` default 1, `retention_days` default 30, `capture_query_text` default 0, `redact_sensitive_values` default 1, `max_detail_bytes` default 65536, `purge_on_startup` default 0, `background_purge_interval_minutes` default 360.

Findings:

- `aud_audit_event_entities` and `aud_audit_event_attributes` are created by migration 001 but no code outside migrations references them; `append_extended` writes only `aud_audit_events`.
- The `profile_id` and `classification` columns are never populated by `SqliteAuditStore.record`; the classification is only inside `details_json`.

## Retention

- Audit: `retention_days` default 30; purge runs through `AuditService.purge_old_events(retention_days, 500)` (batch 500) from `crates/dbflux_app/src/app_state/bootstrap.rs` and `crates/dbflux_ui/src/ui/views/workspace/mod.rs`. The startup purge runs only when `purge_on_startup` is enabled (`run_startup_audit_purge`); the workspace call site is the background purge (interval semantics: see Open questions).
- Pending executions: `purge_terminal_and_expired` deletes `rejected`, `consumed` and expired rows; it is called when `McpRuntime::new` runs (`crates/dbflux_mcp/src/runtime.rs`). Unexpired `approved` rows are kept.
- Governance configuration: no retention (current configuration state).

## Open questions

- Intended behavior of user-defined roles with no policies on the server (owner: TBD).
- Which `governance_key` values exist in `cfg_connection_profile_governance` (owner: TBD).
- Should the unused audit child tables be dropped or populated (owner: TBD).
- Confirm the background purge interval behavior at `crates/dbflux_ui/src/ui/views/workspace/mod.rs` (owner: TBD).
