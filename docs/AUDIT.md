# DBFlux Audit System

DBFlux logs all significant operations to a unified audit trail stored in SQLite. This covers query execution, connection lifecycle, hook execution, script runs, MCP governance decisions, and configuration changes.

## Storage Location

All audit events are stored in the unified database:

```
~/.local/share/dbflux/dbflux.db
```

Table: `aud_audit_events`

The same database stores all other runtime state (profiles, history, sessions). The schema is managed by the migration system in `dbflux_storage/src/migrations/`.

## Event Structure

Every audit event is an `EventRecord` (`dbflux_core/src/observability/types.rs`) with these fields:

| Field | Type | Description |
|-------|------|-------------|
| `id` | `i64` | Auto-assigned on insert |
| `ts_ms` | `i64` | Unix timestamp in milliseconds |
| `level` | `EventSeverity` | `trace`, `debug`, `info`, `warn`, `error`, `fatal` |
| `category` | `EventCategory` | Domain of the event (see below) |
| `action` | `String` | Specific action identifier (e.g., `query_execute`) |
| `outcome` | `EventOutcome` | `success`, `failure`, `cancelled`, `pending` |
| `actor_type` | `EventActorType` | Who triggered the event |
| `actor_id` | `Option<String>` | Identity of the actor (MCP client ID, hook name, etc.) |
| `source_id` | `EventSourceId` | Where the event originated |
| `connection_id` | `Option<String>` | Connection profile ID |
| `database_name` | `Option<String>` | Target database name |
| `driver_id` | `Option<String>` | Driver ID (e.g., `postgres`, `mongodb`) |
| `object_type` | `Option<String>` | Type of object affected (e.g., `table`, `collection`) |
| `object_id` | `Option<String>` | ID/name of the specific object |
| `summary` | `String` | Human-readable description |
| `details_json` | `Option<String>` | Additional structured context as a JSON object |
| `error_code` | `Option<String>` | Error code on failure |
| `error_message` | `Option<String>` | Error message on failure |
| `duration_ms` | `Option<i64>` | Execution time in milliseconds |
| `session_id` | `Option<String>` | Session correlation ID |
| `correlation_id` | `Option<String>` | Cross-component correlation ID |

### Environment in `details_json`

Events about a connection or a query record the connection's environment in
`details_json`: `environment` (`development`, `staging`, `production` or
`custom:<id>`) and `environment_name`. When an environment safety rule or the
connection's own rule changed what happened, the event also has
`environment_rule` (such as `read_only`) and `environment_decision` (`warn`,
`confirm_typed`, `require_approval` or `refuse`). A connection with no
environment and no applied rule adds nothing. See
[Environments and safety rules](ENVIRONMENTS.md#audit).

### Event Categories

| Category | String | What it captures |
|----------|--------|-----------------|
| `Query` | `query` | SQL execution, MongoDB queries, scan operations |
| `Connection` | `connection` | Connect, disconnect, reconnect lifecycle |
| `Hook` | `hook` | PreConnect, PostConnect, PreDisconnect, PostDisconnect |
| `Script` | `script` | Lua, Python, Bash script execution |
| `Mcp` | `mcp` | AI client tool calls and policy decisions |
| `Governance` | `governance` | Policy evaluation outcomes |
| `Config` | `config` | Profile changes, settings modifications |
| `System` | `system` | Application startup, panics, migrations |
| `ObjectStorage` | `object_storage` | Object-storage CRUD/mutation events (upload, download, delete, presign, rename, create bucket/folder, save-back edit) |
| `SecretStore` | `secret_store` | Secret value retrievals (`secret_value_retrieved`, `secret_value_retrieve_failed`); the value itself is never recorded |

### Actor Types

| Type | String | Meaning |
|------|--------|---------|
| `User` | `user` | Human operating the DBFlux GUI |
| `System` | `system` | Background system operation |
| `App` | `app` | Application acting autonomously |
| `McpClient` | `mcp_client` | AI agent via MCP protocol |
| `Hook` | `hook` | Lifecycle hook script |
| `Script` | `script` | User-authored script |

### Required Fields Per Category

Validation is enforced by `AuditService::validate_event()` before storage:

| Category | Required beyond `action` + `summary` |
|----------|--------------------------------------|
| `Query` | `connection_id`, `driver_id`, `duration_ms` (for execution events) |
| `Connection` | `connection_id` |
| `Hook` | `object_type`, `object_id`, `connection_id` |
| `Script` | `object_type`, `object_id` |
| `Mcp` | `actor_id`, `object_id` (tool name) |
| `Config` | `object_type`, `object_id` |
| `ObjectStorage` | `connection_id`, `object_type`, `object_id` |
| `SecretStore` | `connection_id`, `object_type` (store id), `object_id` (secret name) |
| `Governance`, `System` | No additional fields |

### MCP execution target

The `mcp_tool_execute`, `mcp_tool_execute_failed`, `script_execute` and `script_execute_failed` events of the tools below record what the call acted on in `details_json`, next to `content_count`. The fields are present on failed executions too.

| Tool | `details_json` fields |
|------|-----------------------|
| `execute_script` | `path` (relative to the scripts root) and `content_sha256`, the SHA-256 of the exact script content that ran |
| `run_root_section_action` | `section_id`, `item_id` and `action_id` |

`content_sha256` is the plain 64-character lowercase hex digest. The redaction below exempts exactly that value under that key, so it stays readable; any other long hex string is still redacted. The same hash is part of what a person approves for `execute_script`: rewriting the script after an approval makes the next call a new pending execution.

## Privacy and Redaction

By default, `AuditService` runs with these settings:

- **`redact_sensitive = true`**: Sensitive values (passwords, tokens, connection strings) in `details_json` and `error_message` are replaced with `[REDACTED]` before storage.
- **`capture_query_text = false`**: Full query text is never stored. Instead, a SHA256 fingerprint plus the original length are stored as `[FINGERPRINT:<16-char-hex>]` with `query_length`. This prevents sensitive data in queries from leaking into the audit log.
- **`max_detail_bytes = 65536`**: Payloads larger than 64 KiB are rejected to prevent storage bloat.

These can be changed at runtime via `AuditService::set_*()` methods. The MCP server exposes some of these via governance settings.

## Audit viewer

The audit viewer is the single place to review everything DBFlux logged: queries,
connections, hooks, scripts, config changes, and AI/MCP governance decisions.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/audit/viewer-dark.webp">
  <img src="images/audit/viewer-light.webp" alt="The audit viewer listing connection, query, configuration and startup events below its filter bar">
</picture>

### Open it

- Keyboard: **Ctrl+Shift+A** (**Cmd+Shift+A** on macOS).
- Command palette: **Open audit viewer**.

There's one audit tab; reopening focuses the existing one.

### What you see

A timeline above the list draws one bar per slice of the time range, with the
errors stacked on top of the other events. Drag across the bars to zoom the time
range to them; the custom range pickers then show the zoomed window.

Each row shows the time, a **level** badge (ERROR/WARN/INFO), the **category**,
the summary, the actor, the duration, and the **outcome**. Expand a row to see
its details (time, action, actor, connection, source, correlation id, and the
tool, classification and decision of an agent call), its error, and its
structured details. The expanded row offers **Filter by correlation**, **Copy
row as JSON**, and, for an agent call parked for approval, **Open approval**,
which opens the MCP approvals view.

Categories at a glance:

| Category | Covers |
|----------|--------|
| **Query** | Query execution and scans. |
| **Connection** | Connect / disconnect / reconnect. |
| **Hook** | Connection-hook runs. |
| **Script** | Lua / Python / Bash script runs. |
| **Mcp** | AI client tool calls. |
| **Governance** | Policy decisions. |
| **Config** | Profile and settings changes. |
| **System** | Startup, migrations, and internal log events. |
| **Object Storage** | Bucket creation and deletion, and object uploads, downloads, renames, deletions, new folders, presigned URLs, and saved edits. |

### Filter

The toolbar offers free-text **search**, the **time range** presets (the same as
dashboards, plus Custom), a **timestamp mode** (Local / UTC), and multi-select
filters for **Level** (Error/Warn/Info), **Category**, and **Outcome**
(Success/Failure/Cancelled). **Clear** resets them, and **Table / Chart**
switches between the event list and a chart of the events grouped by category,
outcome, or level. From the keyboard, activating the time presets moves to the
next one.

A row's context menu lists **Copy row as CSV**, **Copy summary**, **Copy row as
JSON**, **Filter by correlation** when the event has a correlation id, and
**Open approval** for an agent call parked for approval. Right-click a row, or
press `m` (or `Shift+F10`) on the selected one.

From the keyboard, `Ctrl+E` (`Cmd+E` on macOS) opens the export menu and
`Alt+L` / `Alt+H` switch between the table and the chart. The other viewer keys
are listed in [Keyboard shortcuts](KEYBOARD.md#audit-viewer).

### Follow an error to its audit row

When something you did fails, DBFlux shows a toast with a **View in Audit** action.
Clicking it opens the audit viewer filtered to that exact event (matched by a
correlation id shared between the toast and the audit row). The error also stays
in the notifications center under the title-bar bell, whose row has the same
**View in Audit** action. The **error badge** in the status bar opens the viewer
pre-filtered to recent user-facing failures.

### Export

The **Export** button writes the currently visible events to **CSV** or **JSON**,
using the extended schema (all fields, including structured details). A save
dialog asks where to write the file and proposes a timestamped name
(`audit_export_20260923-140507.csv`), so a second export does not replace the
first. Cancelling the dialog writes nothing. When no native file picker is
available, the file goes to `~/.local/share/dbflux/exports/` instead, as with
the other exports. A success toast reports how many events were written and
where.

### Retention

Old events can be purged on a retention schedule when configured (see
[Settings → Audit](SETTINGS.md#audit)). The audit log otherwise grows with use; it
lives in the same `dbflux.db` as everything else
([Data & Privacy](../PRIVACY.md#audit-and-privacy)).

## Viewing Audit Events

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/audit/event-details-dark.webp">
  <img src="images/audit/event-details-light.webp" alt="An audit event expanded to show its action, actor, connection, decision and the fingerprint of the query">
</picture>

### In the DBFlux UI

The [audit viewer](#audit-viewer) above supports:

- Filtering by actor, tool/action, date range, decision, category
- Exporting filtered results to CSV or JSON

The same `AuditDocument` UI shell is also reused for driver-backed external event streams when a driver declares them through generic core abstractions (`CollectionPresentation`, `CollectionChildInfo`, `EventStreamTarget`). The UI must not special-case concrete drivers to open or render those streams.

### Directly via SQLite

The database is a standard SQLite file. Query it directly:

```bash
sqlite3 ~/.local/share/dbflux/dbflux.db
```

Useful queries:

```sql
-- All events in the last 24 hours
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, level, category, action, outcome, actor_id, summary
FROM aud_audit_events
WHERE ts_ms > (unixepoch('now') - 86400) * 1000
ORDER BY ts_ms DESC;

-- MCP tool calls only
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, actor_id, object_id as tool, outcome, summary
FROM aud_audit_events
WHERE category = 'mcp'
ORDER BY ts_ms DESC;

-- All failed operations
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, category, action, actor_id, error_message
FROM aud_audit_events
WHERE outcome = 'failure'
ORDER BY ts_ms DESC
LIMIT 50;

-- Query events by connection
SELECT id, datetime(ts_ms/1000, 'unixepoch') as ts, action, driver_id, duration_ms, summary
FROM aud_audit_events
WHERE category = 'query' AND connection_id = 'your-connection-id'
ORDER BY ts_ms DESC;

-- Events grouped by category and outcome
SELECT category, outcome, count(*) as count
FROM aud_audit_events
GROUP BY category, outcome
ORDER BY category, outcome;
```

### Via MCP Tools (AI clients)

The MCP tool surface exposes three audit tools (classified as the `read` execution class):

```
query_audit_logs    — Filter events by actor, tool, date range, decision
get_audit_entry     — Retrieve a single event by ID
export_audit_logs   — Export filtered results as CSV or JSON
```

### Via Rust API

```rust
use dbflux_audit::{AuditService, AuditQueryFilter, AuditExportFormat};

let service = AuditService::new_sqlite_default()?;

// Query recent events
let filter = AuditQueryFilter {
    category: Some("mcp".to_string()),
    start_epoch_ms: Some(start_ms),
    limit: Some(100),
    ..Default::default()
};
let events = service.query(&filter)?;

// Export to CSV
let csv = service.export(&filter, AuditExportFormat::Csv)?;

// Export extended (all fields including details_json)
let json = service.export_extended(&filter, AuditExportFormat::Json)?;
```

## Generating Audit Events

### From Service Layers

Use the `EventSink` trait. All components that emit audit events accept an `Arc<dyn EventSink>`:

```rust
use dbflux_core::observability::{
    EventOrigin, EventRecord, EventSink,
    types::{EventCategory, EventSeverity, EventOutcome},
    actions,
};

// Build the event
let event = EventRecord::new(
    now_epoch_ms(),
    EventSeverity::Info,
    EventCategory::Query,
    EventOutcome::Success,
)
.with_typed_action(actions::QUERY_EXECUTE)
.with_summary("SELECT executed on users table")
.with_actor_id("my-actor-id")
.with_origin(EventOrigin::local())
.with_connection_context("my-profile-id", "mydb", "postgres")
.with_object_ref("table", "users")
.with_duration_ms(42);

// Emit through the sink (injected via constructor or DI)
event_sink.record(event)?;
```

### Canonical Action Constants

Action strings are defined in `dbflux_core/src/observability/actions.rs`. Use constants rather than bare strings:

| Constant | String | Category |
|----------|--------|----------|
| `QUERY_EXECUTE` | `query_execute` | Query |
| `QUERY_EXECUTE_FAILED` | `query_execute_failed` | Query |
| `KEY_BULK_DELETE` | `key_bulk_delete` | Query |
| `KEY_BULK_DELETE_FAILED` | `key_bulk_delete_failed` | Query |
| `CONNECTION_CONNECT` | `connection_connect` | Connection |
| `CONNECTION_DISCONNECT` | `connection_disconnect` | Connection |
| `HOOK_EXECUTE` | `hook_execute` | Hook |
| `HOOK_EXECUTE_FAILED` | `hook_execute_failed` | Hook |
| `SCRIPT_EXECUTE` | `script_execute` | Script |
| `SCRIPT_EXECUTE_FAILED` | `script_execute_failed` | Script |
| `MCP_AUTHORIZE` | `mcp_authorize` | Mcp |
| `MCP_APPROVE_EXECUTION` | `mcp_approve_execution` | Mcp |
| `MCP_REJECT_EXECUTION` | `mcp_reject_execution` | Mcp |
| `MCP_TOOL_EXECUTE` | `mcp_tool_execute` | Mcp |
| `MCP_TOOL_EXECUTE_FAILED` | `mcp_tool_execute_failed` | Mcp |
| `SCHEMA_VIZ_OPEN` | `schema_viz_open` | Config |
| `SCHEMA_VIZ_CANCEL` | `schema_viz_cancel` | Config |
| `SCHEMA_VIZ_ERROR` | `schema_viz_error` | Config |
| `SCHEMA_VIZ_LAYOUT_CHANGE` | `schema_viz_layout_change` | Config |
| `SCHEMA_VIZ_EXPORT_DBML` | `schema_viz_export_dbml` | Config |
| `SCHEMA_VIZ_EXPORT_SQL` | `schema_viz_export_sql` | Config |
| `SYSTEM_PANIC` | `system_panic` | System |

### Required Fields Checklist

Before calling `record()`, ensure:

1. `action` is set and non-empty (use a constant from `actions`)
2. `summary` is set and non-empty (human-readable, one sentence)
3. Category-specific fields are present (see table above)
4. `details_json` is a valid JSON object if provided — not an array or primitive
5. `details_json` is under 64 KiB

### Failure Events

For failures, set outcome to `EventOutcome::Failure` and populate `error_code` and `error_message`:

```rust
let event = EventRecord::new(ts_ms, EventSeverity::Error, EventCategory::Query, EventOutcome::Failure)
    .with_typed_action(actions::QUERY_EXECUTE_FAILED)
    .with_summary("Query failed: syntax error")
    .with_connection("profile-id", Some("mydb"), Some("postgres"))
    .with_error("42601", "syntax error at or near \"SELEC\"");
```

`error_message` is redacted if it contains sensitive patterns. Use `error_code` for stable machine-readable error identifiers.

## Retention and Purge

Events can be purged by retention policy:

```rust
// Delete events older than 90 days, in batches of 500
let stats = service.purge_old_events(90, 500)?;
println!("Deleted {} events in {} batches", stats.deleted_count, stats.batches);
```

The purge is batched to avoid long write transactions. It is not run automatically — add it to a scheduled background task or operator runbook.

The purge deletes only the oldest rows of the hash chain and records a purge anchor in the same transaction, so verification keeps passing and starts from the purge boundary; see [Tamper Evidence](#tamper-evidence-hash-chain).

## Tamper Evidence (Hash Chain)

The audit log is a hash chain: deleting, editing, reordering or inserting a row in `aud_audit_events` is detectable. Every row carries three chain columns:

| Column | Meaning |
|--------|---------|
| `chain_seq` | Position in the chain, starting at 1, without gaps. Unique. |
| `prev_hash` | `row_hash` of the row at `chain_seq - 1` (lowercase hex). The first row points at the genesis anchor: 64 zeros. |
| `row_hash` | Lowercase hex SHA-256 of the canonical encoding below. |

### Canonical encoding

`row_hash = SHA-256(encoding)`, where the encoding is a fixed byte string, not JSON, so no key order or text normalization is involved. All integers are big-endian.

```
u64 length | "dbflux.audit.chain.v2"          domain tag
32 bytes   | prev_hash (raw bytes of the hex)
i64        | chain_seq
u32        | 26, the number of columns that follow
per column, in this order: id, actor_id, tool_id, decision, reason,
classification, duration_ms, created_at, created_at_epoch_ms, level, category,
action, outcome, actor_type, source_id, summary, connection_id, database_name,
driver_id, object_type, object_id, details_json, error_code, error_message,
session_id, correlation_id:
  0x00                          NULL
  0x01 | i64                    INTEGER
  0x02 | f64 bits               REAL
  0x03 | u64 length | bytes     TEXT (UTF-8)
  0x04 | u64 length | bytes     BLOB
```

The hash covers the values exactly as SQLite stores them, with their storage class, so turning an integer into the same digits as text is an edit. It includes `id` and `chain_seq`, so renumbering or swapping rows is an edit too. `profile_id` is not hashed: it is a foreign key that SQLite sets to NULL when its connection profile is deleted, which would otherwise read as an edit. `connection_id` and `object_id` are covered. A change of the column list or the encoding needs a new domain tag.

### What is chained

- **New rows.** Every append (`AuditService::record`, the panic hook, every `EventSink` caller) runs in one `BEGIN IMMEDIATE` transaction that reads the head, inserts the row and writes its chain columns. Two writers, in one process or in several, cannot fork the chain: the second waits for the first. A unique index over `chain_seq` is the last line of defence.
- **Rows that existed before the chain.** Migration 057 adds the chain columns and records which rows predate them; those rows are then chained in `id` order from the genesis anchor, in batches of 5,000 rows, each in its own short write transaction (see Upgrading a large log). Their hashes prove they have not changed since they were chained; nothing proves what happened to them before. A database that only the standalone audit store opened (no migration run) is chained the same way. Only the rows that existed when the chain columns were added are chained. A row without chain columns that appears later, for example one an older DBFlux build wrote after an upgrade, is never chained afterwards, not even when migration 057 runs again: verification reports it as inserted.
- **Redaction and limits are unchanged.** The hash is computed over what is stored: after redaction, with the query fingerprint instead of the text and with `details_json` capped at 64 KiB.

### Upgrading a large log

Migration 057 only adds the chain columns and a bookkeeping row in `aud_audit_chain_backfill`; it hashes nothing. The rows that existed then are chained afterwards, in `id` order, in batches of 5,000 rows. Each batch is its own short write transaction and there is a 100 ms pause between batches, so a writer in another process can take the lock between batches instead of failing after its 5 s busy timeout. A batch took about 0.15 s in one measurement; that is a sample, not a bound, and an audit write that arrives while the backfill is pending waits for all the remaining batches (below). On 1,000,000 rows the backfill took about 45 s and the longest lock wait measured was 0.5 s, during the schema step.

The backfill is resumable. The next start finishes one that stopped halfway, and so does the next audit write of any process: it chains the remaining rows before it stores its event, so the event is stored only after the backfill succeeded. If a batch fails with an error other than lock contention, the append returns that error and stores nothing, and a caller that does not retry has not recorded the event. While a backfill is pending, from the moment the chain columns exist, `verify_chain` returns `ChainVerifyError::BackfillInProgress` instead of reporting the rows that are not chained yet as inserted; verify again when it finishes. A purge or a clear also finishes a pending backfill before it deletes anything, so the rows it removes are chained and the anchor lands on a chained row. Opening a database whose migrations are all applied does not take the write lock, unless a backfill is still pending: then the open finishes it, batch by batch. An audit append, purge or clear that finds the database locked retries until its write deadline and then fails: 6 s by default, set per repository with `AuditRepository::with_write_deadline`. The connection's 5 s busy timeout is cut to the time left, so a write is committed within its deadline or not at all, and a caller that bounds the write by a longer time of its own never finds the row committed after it gave up. The daemons (`dbflux-server`'s operator channel and the MCP daemon) allow a write 6 s and give the storage layer 4 s, so a copy, approval or unlock they report as not done and undo never gets its audit row afterwards. A write that has to wait logs one warning when it starts waiting, naming what it waits for, and one when it gives up.

### Retention and the anchor

`purge_old_events` deletes only the oldest *prefix* of the chain: it stops at the first row that is newer than the cutoff, even when a later row carries an older timestamp. Those expired rows are not lost track of: `PurgeStats::held_back` counts them (`None` when counting failed after the purge committed), and a chained row goes when the row in front of it expires. Only chained rows can become eligible on a later purge: an expired row without chain columns, written by an older build, is counted but never selected, so remove it with `clear` (see Downgrades and recovery). A purge never deletes a row before its retention.

In the same transaction it records the last deleted row (`anchor_seq`, `anchor_hash`) in the single-row table `aud_audit_chain_anchor` and **appends a chained event** with `category` `system` and action `system_audit_purge`, whose `details_json` names that anchor (`anchor_seq`, `anchor_hash`) and the number of rows `deleted`. Clearing the log appends `system_audit_clear` the same way and moves the anchor to the head, so appends continue the chain. A purge that deletes nothing appends nothing; a purge in batches appends one event per batch, so a larger `batch_size` writes fewer events. Before it deletes anything, the purge checks the last row it would delete, which becomes the anchor: its hash must be well formed and match its columns, and the next row must continue from it. If not, the purge stops with a validation error and leaves the rows and the anchor as they were, so `verify_chain` still reports the damage.

Verification starts from the stored anchor and requires it to be backed: it must equal the anchor named by the latest chained purge or clear event, or be the genesis anchor when there is none. An anchor moved by a raw write, without such an event, is reported as `anchor_unbacked`; an event that is malformed, names an anchor that is not older than itself, or names an older anchor than an earlier event, is `anchor_event_invalid`. `verify_chain` returns the sequence number of the backing event as `anchor_event_seq`. Moving the anchor therefore needs an append, which changes the head.

### Verifying

```rust
use dbflux_audit::{AuditService, ChainVerifyError};

let head = service.chain_head()?;            // keep this outside the database

match service.verify_chain(Some(&head)) {
    Ok(verified) => println!(
        "rows {:?}..={:?} verified from anchor {}",
        verified.first_seq, verified.last_seq, verified.anchor.seq
    ),
    Err(ChainVerifyError::Broken(broken)) => {
        eprintln!("broken at seq {}: {:?}: {}", broken.seq, broken.kind, broken.detail)
    }
    Err(ChainVerifyError::BackfillInProgress) => println!("backfill in progress; verify again when it finishes"),
    Err(ChainVerifyError::Storage(error)) => return Err(error.into()),
}
```

`verify_chain` reads the whole chain in one read transaction. It runs on a connection of its own (a WAL snapshot), so appends do not wait for a long check. On success it returns the range it covers: the `anchor` it started from (the genesis anchor, or the purge boundary: rows up to `anchor.seq` were purged and are not covered), `first_seq`, `last_seq`, `verified_rows`, the `head`, whether the head was compared with a caller-supplied one (`head_confirmed`), and `unchained_rows` (only for a log whose chain was never started). On failure it returns the first broken sequence number and why:

| Kind | Meaning |
|------|---------|
| `edited` | A stored column, `prev_hash` or `row_hash` no longer matches the hash, or a row does not store its sequence number as an integer. |
| `missing` | A sequence number is absent: a row was deleted (at the start, in the middle, or against a purge boundary that was not recorded). |
| `reordered` | Sequence order and `id` order disagree: rows were swapped or renumbered. |
| `inserted` | A row without chain columns, or one that repeats a sequence number. The reported `seq` is the position the row occupies by `id`. |
| `link_broken` | The row is self-consistent but follows a different predecessor: its neighbours were rewritten. |
| `truncated` | The chain ends before the head the caller supplied: the tail was deleted. |
| `head_mismatch` | The row at the supplied head's sequence number has another hash. |
| `anchor_invalid` | The recorded anchor is not stored as an integer sequence number and a SHA-256 hex digest. |
| `anchor_unbacked` | The stored anchor is not the one named by the latest purge or clear event: it was moved without a recorded purge. |
| `anchor_event_invalid` | A purge or clear event is malformed, names an anchor that is not older than itself, or names an older anchor than an event before it. |
| `head_purged` | The supplied head is older than the anchor, so it cannot be checked. This is not tampering. |

The classification is best effort; the first broken sequence number is the reliable part. The `dbflux-server` command that runs this verification is a follow-up: until it exists, call `AuditService::verify_chain` from code.

### Downgrades and recovery

A DBFlux build that predates the chain writes rows without chain columns, and its retention purge deletes rows by timestamp. After an older build has written to the log, verification reports `inserted` (a row without chain columns) or `missing` (a gap), and says that an older build may have written to it. Do not run an older build against a chained log. To recover deliberately:

1. Keep the evidence: `AuditService::export_extended` (JSON) includes the chain columns of every row, and `verify_chain` names the first broken sequence number. That number is where verification found its first failure, not proof that every earlier row passed every check: verification checks the rows first and the anchor and the supplied head afterwards. Rows before that number can be re-verified from the export, except legacy rows with a blank `tool_id` and `decision` and a non-empty `action` or `outcome`: the export shows them as their projections, so their `row_hash` cannot be recomputed from it. Before this step, stop every process that writes audit events (the desktop app, `dbflux-server`, MCP and agent processes) and let their pending writes finish, and keep them stopped until step 2 is done: an event written between the backup and `clear` is in neither the backup nor the new log. Run `verify_chain` on the database, and copy the SQLite file, before the next step.
2. Re-anchor with `AuditRepository::clear`, after the database was re-verified and backed up as in step 1. A purge only removes chained rows, so it can re-anchor past damage in chained rows but never removes a row an older build wrote without chain columns; for those, `clear` is the only way. It deletes the rows and appends a chained `system_audit_clear` event naming the new anchor, so the re-anchoring is itself recorded and the chain continues from the old head. Rows that were not exported are gone. If `clear` fails because the head row's hash cannot be read, it rolls back and changes nothing. Keep the original file as the evidence and work on a copy: delete the row with the unreadable hash, and every row after it, from the copy with SQL, then run `clear` on the copy. Its anchor then names the row before the damage, not the old head. This needs a copy that still holds a chained row after the deletion. If it holds none (the only retained row was the purge or clear event that backs a moved anchor), `clear` has nothing to delete and writes no event, and verification still reports `anchor_unbacked`: do not use this fallback. Keep the original as the evidence and start the new log on another copy of the database, from which `DELETE FROM aud_audit_events; DELETE FROM aud_audit_chain_anchor;` removed the audit rows and the anchor, so the chain starts again at the genesis anchor.

If that is too much, treat the log as unverified from the first broken sequence number onwards and re-verify it from the export, and from the database for the legacy rows named above.

### The head hash and what the chain does not do

Hash-chaining detects tampering by someone who cannot recompute the chain. **It does not stop an attacker who can write the database file: they can rewrite every row and every hash after the first change, and the chain will verify.** An external head narrows the gap:

- **What an external head proves.** A head (`chain_seq`, `row_hash`) recorded earlier and kept outside the database, passed as `expected_head`, is compared at its own sequence number only: it proves that the chain holds that hash at that sequence number, on a retained row or, after a purge or clear, as the anchor itself (the original row does not have to remain), and that the rows from the anchor up to it are unedited and in order. The rows after the recorded head are checked only against each other: the head authenticates nothing that was appended after it. The anchor is backed by a recorded purge or clear event, as above. A shorter chain whose tail was deleted is `truncated`, but only for rows at or before the recorded head: rows appended after it and then deleted are not detected.
- **What it does not prove.** That the rows before the anchor are still there: purge and clear remove them on purpose. A writer who can recompute hashes can delete old rows, append a forged `system_audit_purge` event naming the new anchor, and the chain verifies. That deletion is not silent, because it is a chained event at a new sequence number and the result's `anchor` and `anchor_event_seq` show it. Record the `anchor` next to the head, and treat an anchor that moved without a purge you ran as an alarm.
- **A truncated tail verifies on its own.** Without `expected_head`, deleting the newest rows leaves a shorter chain that is internally consistent.
- **An external anchor is the mitigation.** Export the head hash on a schedule (after every purge, daily, or at the end of a session) to a place the database's writer cannot rewrite: a ticket, an object store with retention, a signed log, an append-only remote. The recorded head pins the past; it does nothing for rows appended after it.

Read the head with `AuditService::chain_head()`, or with SQL:

```sql
SELECT chain_seq, row_hash FROM aud_audit_events WHERE chain_seq IS NOT NULL
  ORDER BY chain_seq DESC LIMIT 1;
-- empty log, or everything purged:
SELECT anchor_seq, anchor_hash FROM aud_audit_chain_anchor WHERE id = 1;
-- both return no row on a log that never held a chained row: the head is then
-- the genesis checkpoint, chain_seq 0 and 64 zeros (chain_head() returns it).
```

The extended export (`AuditService::export_extended`, JSON and CSV) includes `chain_seq`, `prev_hash` and `row_hash` for every row, so the exported row with the greatest `chain_seq` is the head only when the export is complete: no filter, no limit and no pagination, because any of them can leave out the newest rows (the newest timestamp does not identify it either: rows can carry any `created_at_epoch_ms`). `AuditService::chain_head()` is the reliable source and does not depend on how an export was taken. The basic export does not. An export shows an empty legacy `tool_id` or `decision` as its projection; such a row can only be re-hashed from the database. The export is oldest first. A row whose chain columns hold a value of another storage class than the chain writes is still exported, with those fields empty and `chain_metadata_malformed` set (a CSV column; a JSON key present only when true), so the evidence export keeps working over the damage `verify_chain` reports. Plain queries do not read the chain columns.

Verification also cannot prove that a purge deleted only rows it should have: the anchor takes the stored hash of the last deleted row.

## Tracing to Audit Bridge

The tracing bridge captures structured events emitted by `log::*!` and `tracing::*!` macros across all DBFlux crates and writes them into the same `aud_audit_events` table without requiring call-site migration.

### Event Flow

```mermaid
flowchart TD
    LOG["log::warn!(...)"] --> BRIDGE["LogTracer (tracing-log)"]
    BRIDGE --> EVENT["tracing event"]
    TRACING["tracing::info!(...)"] --> EVENT
    EVENT --> LAYER["AuditLayer::on_event"]
    LAYER -->|level gate + recursion guard| CHANNEL["bounded mpsc::sync_channel (512)"]
    CHANNEL --> DRAIN["drain thread"]
    DRAIN -->|AuditService::record| TABLE[("aud_audit_events (SQLite)")]
```

### Bridge-Allowed Category

All events captured through the bridge are assigned category `System`. This is the V1 resolution: free-form log events do not carry the structured fields (`connection_id`, `object_type`, `object_id`) that other categories require, so routing them to `Connection` or `Config` would cause `validate_event` to reject them. The `PREFIX_CATEGORY_MAP` in `dbflux_core/src/observability/tracing_bridge/category.rs` maps module prefixes to intended categories for documentation purposes, but all resolved categories coerce to `System` at runtime.

### Capture Threshold

Only events at or above the configured `log_capture_min_level` are written to the audit store. `TRACE` and `DEBUG` are hard-filtered — they are never written regardless of the configured threshold.

The threshold is stored as a `u8` ordinal in an `Arc<AtomicU8>` and updated without subscriber reinit. The mapping is:

| Severity | Ordinal |
|----------|---------|
| Trace    | 0       |
| Debug    | 1       |
| Info     | 2       |
| Warn     | 3       |
| Error    | 4       |

The default threshold is `Info` (ordinal 2).

### Setting the Threshold

In the DBFlux UI: **Settings → Audit → Log Capture → Minimum Level** dropdown. Selecting a level and pressing Save persists it to `cfg_audit_settings.log_capture_min_level` (column added by migration 014) and applies it to the bridge atomically — no restart required.

In SQLite directly:

```sql
UPDATE cfg_audit_settings SET log_capture_min_level = 'warn';
```

Valid values: `trace`, `debug`, `info`, `warn`, `error`.

### Drop Counter

When the bounded channel is full (512 events by default, configurable via `BridgeConfig::queue_capacity`), the bridge drops the incoming event rather than blocking and increments an `Arc<AtomicU64>` drop counter. This prevents the audit path from introducing backpressure into application code. The current drop count is accessible via `BridgeHandle::drop_count()` and is exposed through `AuditService::dropped_log_event_count()` for observability, but is not persisted or surfaced in the UI in V1.

### Startup Window

There is a brief gap between process start and sink installation during which events are captured into the drain channel but not yet flushed to SQLite — the sink is installed after `AppState` is constructed and the first audit settings read completes. Events in-flight during this window are held in the bounded channel and delivered once the sink is installed. If the channel fills during the startup window, events are dropped and counted.

### Recursion Guard

Events emitted from `dbflux_core::observability::tracing_bridge` are excluded from the bridge to prevent feedback loops where bridge diagnostics feed back into themselves. This is enforced by the `BRIDGE_INTERNAL_TARGET` constant checked in `AuditLayer::on_event`.

### Target Allowlist

Only events whose `target` starts with `dbflux` are mirrored to the audit store. Upstream dependencies such as `gpui`, `blade_graphics`, `naga`, `wgpu`, `hyper`, and `tokio` emit verbose `INFO`-level traces (render-loop texture and buffer lifecycle, surface present mode, HTTP request lifecycle, etc.) that would otherwise drown the audit log in operational noise without any value for after-the-fact diagnosis.

These events still flow through the fmt layer and remain visible in stderr (or the log file) per `RUST_LOG`. The gate lives in `passes_target_gate` in `layer.rs` and runs before record construction.

To audit an event from a non-`dbflux` source, wrap the emission in a dbflux module and re-emit with a dbflux target — the bridge intentionally does not let upstream targets through.

### Named Tracing Fields

The bridge recognizes these named fields on tracing events and maps them to `EventRecord` fields:

| Tracing field | `EventRecord` field |
|---------------|---------------------|
| `message` | `summary` |
| `category` | `category` (coerced to `System`) |

The fields `actor_type`, `actor_id`, `connection_id`, `database_name`, `driver_id`, `action`, `outcome`, and `details_json` are recognized as well and map to the `EventRecord` field of the same name.

Unknown fields accumulate in `details_json` as a JSON object. If the message exceeds 512 characters it is truncated with `…` and the full message is stored in `details_json["message"]`.

The bridge also maps `correlation_id` directly to `EventRecord.correlation_id` (not into `details_json`), enabling cross-component correlation between user-facing error toasts and their corresponding audit records.

### User-Facing Error Events

User-facing errors (storage failures, driver errors, network problems, config persistence failures) are reported through `report_error` / `report_error_async` from `dbflux_ui_base::user_error`. Each call emits a tracing event that flows through the bridge and also pushes a toast notification.

The tracing event shape:

| Tracing field | Value |
|---------------|-------|
| `target` | `dbflux_ui::user_error` |
| `action` | `user_error` |
| `outcome` | `failure` |
| `kind` | `ErrorKind` as string (`storage`, `network`, `auth`, `hook`, `driver`, `user`, `config`) |
| `correlation_id` | UUID v7 linking the toast to the audit record |
| `message` | The human-readable summary shown in the toast |
| `cause` | The underlying error text shown in the toast's code block. Omitted when the error has no cause; stored in `details_json` |
| `suggested_action` | The follow-up hint shown in the toast body. Omitted when unset; stored in `details_json` |

The `correlation_id` field is extracted by `AuditFieldVisitor` into `EventRecord.correlation_id`. Note that the visitor routes both `record_str` (Display sigil `%val`) and `record_debug` (Debug sigil `?val`) through the same `record_string_by_name` dispatcher, so new typed slots added in the future are picked up regardless of which sigil the caller uses.

There are two paths from the UI back into the audit document:

- **Per-toast "View in Audit" action** — emits `OpenAuditRequested(Some(correlation_id))`. The workspace opens (or focuses) the Audit document and applies the matching correlation filter so the user sees exactly the one event tied to the toast. `report_error` also records the error in the session's notifications center (`AppStateEntity::notifications`), whose row offers the same action through the same event.
- **Status-bar error badge click** — emits `OpenAuditRequested(None)`. The workspace opens the Audit document with the default user-error filter (`target = dbflux_ui::user_error` over a recent time window) so the user can browse every recent user-facing failure.

Both events flow through `AppStateEntity::request_open_audit` so the workspace subscribes once.

Severity mapping from `EventSeverity`:
- `EventSeverity::Info` and `EventSeverity::Warn` — emitted at `WARN` level; throttled (5-token bucket, 1 refill per 2 seconds, per severity)
- `EventSeverity::Error` and `EventSeverity::Fatal` — emitted at `ERROR` level; bypass throttle

### Enabling the Bridge

The bridge is enabled by building `dbflux_core` with the `tracing-bridge` feature (on by default for `dbflux`, `dbflux_mcp_server`). Call `init_tracing(BridgeConfig { .. })` once at process start:

```rust
use dbflux_core::observability::tracing_bridge::{init_tracing, BridgeConfig, FmtWriter};

let handle = init_tracing(BridgeConfig {
    include_audit_layer: true,
    fmt_writer: FmtWriter::Stderr,
    env_filter_default: "info",
    ..BridgeConfig::default()
})?;

// Later, after AuditService is ready:
handle.install_sink(Arc::new(audit_service));
```

`dbflux_driver_host` uses `include_audit_layer: false` because driver host processes are ephemeral and do not have access to the audit SQLite database.

### Key Files

| File | Role |
|------|------|
| `crates/dbflux_core/src/observability/tracing_bridge/mod.rs` | `init_tracing`, `BridgeHandle`, `BridgeConfig`, `LevelCode` |
| `crates/dbflux_core/src/observability/tracing_bridge/layer.rs` | `AuditLayer`, `AuditFieldVisitor`, level gate |
| `crates/dbflux_core/src/observability/tracing_bridge/category.rs` | `PREFIX_CATEGORY_MAP`, `resolve_category`, `BRIDGE_INTERNAL_TARGET` |
| `crates/dbflux_storage/src/migrations/mod_014_audit_settings_log_capture_min_level.rs` | Adds `log_capture_min_level` column to `cfg_audit_settings` |

## External Audit Emission (RPC drivers and auth providers)

External RPC drivers (protocol v1.2+) and auth providers (protocol v1.3+) may emit audit events back to the host as intermediate response frames. The host applies strict sanitization before writing to `aud_audit_events`.

### Host-authoritative policy

The host owns all identity, correlation, and rate-limiting fields. An external service can never forge its own identity or claim an audit category it is not permitted to use.

| Field | Source |
|-------|--------|
| `actor_type` | Always `ExternalDriver` or `ExternalAuthProvider` |
| `source_id` | Always `ExternalDriver` / `ExternalAuthProvider` with the registered `socket_id` |
| `actor_id` | Always `rpc:<socket_id>` |
| `connection_id` | Host-supplied from session context (may be `None`) |
| `database_name` | Host-supplied from session context (may be `None`) |
| `driver_id` | Always `rpc:<socket_id>` |
| `correlation_id` | Host-generated; one per session for drivers, one per request for auth providers |
| `ts_ms` | Service-supplied but clamped if drift from host wall clock exceeds five minutes |

`correlation_id` is structurally guaranteed to be host-generated because `AuditEventEmitDto` (the IPC payload type) has no `correlation_id` field. External services cannot supply one — the field was intentionally omitted from the DTO at design time (ADR-3) rather than accepted and validated away. As a result, the scenario "driver DTO carries a forged correlation_id and the host overrides it at runtime" is impossible at the type level; the stored value is always produced by the host's correlation-id allocation logic.

### Category whitelist

Drivers may emit `Connection`, `Query`, and `System` events. Auth providers may emit only `Connection` events. Any frame with a disallowed category is silently dropped.

### Rate limiting

Each external service (by `socket_id`) is limited to 100 events per 60 seconds via a token-bucket. Frames that exceed the budget are dropped and counted in `AuditService::external_audit_dropped_count()`.

### Opt-in flags

- **Drivers**: The driver must include `DriverCapability::AuditEmit` in its hello response (protocol v1.2+). Frames sent by drivers that did not advertise this capability are silently discarded.
- **Auth providers**: The provider must set `audit_emit_opt_in: true` in its hello response (protocol v1.3+). Frames from providers that did not opt in are silently discarded.

### Required fields on every emitted frame

An emitted `AuditEventEmitDto` must have non-empty `action` and `summary`. Frames failing this check are dropped silently.

### Transport mechanism

Emitted frames arrive as `done=false` intermediate frames inside a normal response sequence. The transport layer (`RpcClient` in `dbflux_driver_ipc`, `RpcAuthProvider::dispatch_request_loop` in `dbflux_ipc`) intercepts them before they reach the caller. The caller only ever sees the terminal frame.

### Key files

| File | Role |
|------|------|
| `crates/dbflux_ipc/src/audit.rs` | `AuditEventEmitDto`, `ExternalAuditEmitter` trait, `ExternalAuditSource` |
| `crates/dbflux_app/src/rpc_services/external_audit.rs` | `ExternalAuditSink`, token-bucket rate limiter, sanitization pipeline |
| `crates/dbflux_driver_ipc/src/transport.rs` | `RpcClient::send_raw` intercepts driver emit frames |
| `crates/dbflux_ipc/src/auth_provider_client.rs` | `dispatch_request_loop` intercepts auth-provider emit frames |

## Architecture

```
[Service layers]
  |  emit EventRecord via EventSink trait
  v
AuditService              (dbflux_audit/src/lib.rs)
  |  validate → fingerprint query text → redact sensitive values → enforce size limit
  v
SqliteAuditStore          (dbflux_audit/src/store/sqlite.rs)
  |  delegates to AuditRepository
  v
AuditRepository           (dbflux_storage/src/repositories/audit.rs)
  |  inserts into aud_audit_events
  v
~/.local/share/dbflux/dbflux.db
```

Key files:

| File | Role |
|------|------|
| `crates/dbflux_core/src/observability/types.rs` | `EventRecord`, all enum types |
| `crates/dbflux_core/src/observability/actions.rs` | Canonical action string constants |
| `crates/dbflux_audit/src/lib.rs` | `AuditService` — validate, preprocess, record |
| `crates/dbflux_audit/src/query.rs` | `AuditQueryFilter` |
| `crates/dbflux_audit/src/export.rs` | CSV/JSON export (basic and extended) |
| `crates/dbflux_audit/src/redaction.rs` | Sensitive value redaction logic |
| `crates/dbflux_audit/src/purge.rs` | Retention-based event purge |
| `crates/dbflux_audit/src/store/sqlite.rs` | SQLite store adapter |
| `crates/dbflux_storage/src/repositories/audit.rs` | `AuditRepository` + `AuditEventDto` |
| `crates/dbflux_storage/src/repositories/audit_chain/` | Hash chain: canonical encoding, sealing, purge anchor, verification |
| `crates/dbflux_storage/src/migrations/mod_057_aud_audit_hash_chain.rs` | Chain columns, anchor table, chaining of existing rows |
