# dbflux_mcp_server

Standalone MCP (Model Context Protocol) server for AI-driven database operations.

## Overview

`dbflux_mcp_server` provides a JSON-RPC interface over stdin/stdout for AI clients (Claude Desktop, OpenAI GPT, etc.) to interact with databases through DBFlux's governance layer.

**Key features:**
- **Unified database interface** — Query PostgreSQL, MySQL, SQLite, MongoDB, Redis, and DynamoDB with the same tools
- **Governance layer** — Policy engine, approval workflows, and audit logging
- **DDL safety system** — Preview, classify, and control schema changes
- **Driver-agnostic queries** — JSON WHERE clause syntax works across all drivers
- **Secure by default** — All operations classified and governed by policy

## Quick Start

### Running the Server

```bash
# Build and run
cargo build -p dbflux
./target/debug/dbflux mcp --client-id my-ai-client

# Or run directly
cargo run -p dbflux -- mcp --client-id my-ai-client
```

### Claude Desktop Integration

Add to `~/Library/Application Support/Claude/claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "dbflux": {
      "command": "/path/to/dbflux",
      "args": ["mcp", "--client-id", "claude-desktop"]
    }
  }
}
```

Restart Claude Desktop and verify:

```
User: Can you connect to my databases?
Claude: I can see the following MCP tools available: connect, list_connections, select_data, ...
```

## Architecture

### Components

```
┌─────────────────────────────────────────────────────────────┐
│                      AI Client (Claude, GPT)                 │
└─────────────────────────────────────────────────────────────┘
                            │ JSON-RPC (stdio)
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                    dbflux_mcp_server                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │              McpRuntime                             │    │
│  │  ┌─────────────────────────────────────────────┐    │    │
│  │  │         GovernanceService                   │    │    │
│  │  │  • PolicyEngine                             │    │    │
│  │  │  • ApprovalService                          │    │    │
│  │  │  • AuditService                             │    │    │
│  │  └─────────────────────────────────────────────┘    │    │
│  │  ┌─────────────────────────────────────────────┐    │    │
│  │  │         ToolCatalog                         │    │    │
│  │  │  • query tools (select_data, count, etc.)   │    │    │
│  │  │  • schema tools (describe, list, etc.)      │    │    │
│  │  │  • mutation tools (insert, update, delete)  │    │    │
│  │  │  • DDL tools (create, alter, drop)          │    │    │
│  │  │  • approval tools (approve, reject, list)   │    │    │
│  │  │  • audit tools (query_audit_logs)           │    │    │
│  │  └─────────────────────────────────────────────┘    │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                    Driver Layer (dbflux_core)                │
│  • PostgreSQL    • MongoDB    • Redis                        │
│  • MySQL         • DynamoDB                                  │
│  • SQLite                                                    │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                        Databases                             │
└─────────────────────────────────────────────────────────────┘
```

### Request Flow

1. **AI client sends JSON-RPC request** via stdin
2. **Server routes to tool handler** based on method name
3. **Authorization checks** client ID against trusted clients registry
4. **Policy evaluation** classifies operation and checks policy
5. **Approval check**: a class the policy decides as Ask is queued for a person to approve in DBFlux; an approved call runs once when it is repeated with the same arguments
6. **Execution** delegates to driver layer
7. **Audit logging** records operation and result
8. **Response** returned to AI client via stdout

## Tool Catalog

### Connection Management

| Tool | Description | Classification |
|------|-------------|----------------|
| `list_connections` | List available database connections | Metadata |
| `connect` | Establish connection to database. Returns `current_database` and the `databases` available on the server when the driver has databases; other tools take a `database` parameter to target a different one | Metadata |
| `disconnect` | Close database connection | Metadata |
| `get_connection_info` | Get connection metadata (version, status) | Metadata |

### Schema Discovery

| Tool | Description | Classification |
|------|-------------|----------------|
| `list_databases` | List databases on server | Metadata |
| `list_tables` | List tables in database. `names_only: true` returns the names as strings instead of one object per entry | Metadata |
| `list_collections` | List collections (document databases). Accepts `names_only` like `list_tables` | Metadata |
| `describe_object` | Get table/collection schema | Metadata |
| `explain_query` | Get query execution plan | Metadata |

### Root Sections

The object kinds a driver declares at the root of a connection (object-storage buckets today), through the same `RootSectionSource` seam the sidebar renders.

| Tool | Description | Classification |
|------|-------------|----------------|
| `list_root_sections` | List the sections the connection declares, with each section's item actions and their classifications | Metadata |
| `list_root_section_items` | One page of a section's items. `page_token` continues from the previous `next_page_token` | Metadata |
| `run_root_section_action` | Run one declared item action, for example deleting a bucket. The classification the driver declared for that action is the one the policy engine evaluates | Declared by the action |

A section id, action id or item id the connection does not declare is refused as an invalid parameter before any item action runs. Proving it needs the connection's own declaration, so the refusal reads that declaration first and names no declared id: `list_root_sections` reports them, once policy allows it. An item is proved against the section's listing before the policy decision only when the policy already lets that client list the section's items; otherwise the same proof runs inside the authorized call, so a denial cannot tell a missing item from a listed one. The walk reads at most 100 pages: an item it finds is verified whatever the listing's length, and only an item it has not found with another page still unread is refused, with an error saying the item could not be verified and no action ran. Such an item is never reported as missing. An action above `read` on a read-only profile is denied with `connection_read_only`.

### Data Queries

| Tool | Description | Classification |
|------|-------------|----------------|
| `select_data` | Query data with WHERE clause, optionally across joined tables | Read |
| `count_records` | Count records matching filter | Read |
| `aggregate_data` | Aggregate data (COUNT, SUM, AVG, MIN, MAX); `limit` defaults to 100 and is capped at 10000 | Read |

#### Joins in `select_data`

`select_data` reads across tables when the call passes `joins`. It runs on drivers that declare join support and can render a structured SELECT; document, key-value and other drivers that do not declare it return an explicit error.

SQL Server runs joins too: the shared SELECT builder renders its row limit as `OFFSET … FETCH`. The join tests run on SQLite; there is no live join test on SQL Server.

```json
{
  "connection_id": "…",
  "table": "users",
  "columns": ["name", "o.total"],
  "joins": [{ "type": "left", "table": "orders", "alias": "o", "on": "users.id = o.user_id" }],
  "where": { "o.total": { "$gte": 10 } },
  "order_by": [{ "column": "o.total", "direction": "desc" }],
  "limit": 50
}
```

| Part | Rule |
|------|------|
| `type` | `inner`, `left`, `right` or `full`. The engine rejects a type it does not have |
| `on` | Column comparisons joined by `AND`, with `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`. Each side is `qualifier.column`. Literals, functions, `OR`, parentheses and anything else are rejected |
| Qualifier | The name or alias of the main table, of this join or of an earlier join. A table joined twice needs aliases |
| Names | Table, schema, alias and column names must be plain identifiers: letters, digits and underscores, not starting with a digit |
| `schema.table` | Accepted only where generated queries keep the schema. On connections that drop it, such as SQLite and Turso, a qualified table is refused instead of reading the unqualified one |
| `database` | Any name without quotes, brackets, backslash, semicolon or control characters |
| `columns` | `qualifier.column` for any table, or a bare name for the main table. The result names each column as it was written. A join's own `columns` are returned as `alias.column` and need the top-level `columns` |
| No `columns` | Every column of every table, in table order. A repeated name gets the first numeric suffix that no other result column uses: `id`, `id_2`, or `id_3` when the result already has an `id_2` column |
| `where`, `order_by` | Same column naming. `where` accepts `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$like`, `$exists`, `null`, `$and` and `$or`, plus `$ilike` on drivers that declare it; other operators are rejected. A number at or beyond 2^63 in magnitude is rejected, because it cannot be compared exactly. An `order_by` direction other than `asc` or `desc` is rejected |
| Column check | Every column in `columns`, `where` and `order_by` is checked against its table's column metadata before the query runs (see [Column check in `select_data`](#column-check-in-select_data)) |
| `limit` | At least 1, default 100, capped at 10000 |

The call stays a `Read`: the server builds the query from quoted identifiers and literals, runs it only if it classifies as a read, and records it in the audit log. A call without `joins` is unchanged.

`full` has no capability flag, so an engine without `FULL OUTER JOIN`, such as MySQL, returns its own error.

### Data Mutations

| Tool | Description | Classification |
|------|-------------|----------------|
| `insert_record` | Insert one or more records | Write |
| `update_records` | Update records matching filter | Write |
| `delete_records` | Delete records matching filter | Destructive |
| `upsert_record` | Insert or update on conflict | Write |

### DDL Operations

| Tool | Description | Classification |
|------|-------------|----------------|
| `create_table` | Create new table | AdminSafe |
| `alter_table` | Modify table schema | AdminSafe / Admin |
| `drop_table` | Delete table and data | AdminDestructive |
| `truncate_table` | Delete all records | Destructive |
| `create_index` | Create index | AdminSafe |
| `drop_index` | Delete index | Admin |
| `preview_mutation` | Preview DDL/DML without execution | Metadata |

See [DDL Safety Guide](./docs/DDL_SAFETY.md) for detailed classification rules.

### Saved Charts

| Tool | Description | Classification |
|------|-------------|----------------|
| `list_saved_charts` | List the saved charts of a connection | Metadata |
| `get_saved_chart` | Read one chart and its `updated_at` version | Read |
| `create_saved_chart` | Save a new chart over a read-only query. `x_column` and `y_columns` are zero-based column indexes | Write |
| `update_saved_chart` | Change a chart. `base_version` is the `updated_at` it was read at | Write |
| `delete_saved_chart` | Delete a chart. `base_version` is the `updated_at` it was read at | Destructive |

A chart runs its query on every refresh, so a query that does not classify as a read is refused. A chart of another connection is reported as not found, and an update or delete based on an old version is refused. Only query charts can be created or redefined; charts over a collection or a metric can be renamed and deleted. A headless server neither lists nor runs these tools.

### Scripts

| Tool | Description | Classification |
|------|-------------|----------------|
| `list_scripts` | List saved scripts | Metadata |
| `get_script` | Get script content | Metadata |
| `create_script` | Create new query-language script file (`sql`, `js`, `mongodb`, `redis`, `red`, `cypher`, `cyp`, `influxql`, `flux`, `cql`, `cwli`, `ppl`; any case) | Write |
| `update_script` | Update the content of an existing query-language script | Write |
| `delete_script` | Delete script file | Destructive |
| `execute_script` | Execute script against connection | Read / Write / Destructive |

`execute_script` classifies the script body. It reads the body in the query language of the connection that runs it, whatever the file extension is; if the connection cannot be opened, the call returns that error and runs nothing. A script classified as `Read` or `Metadata` runs where the database rejects data modification for the session: a read-only transaction on PostgreSQL, Redshift and MySQL/MariaDB, `PRAGMA query_only` on SQLite, and `readonly = 2` on ClickHouse. Where the driver cannot provide that, or the connection is already inside a transaction, the script is governed as a `Write`, so the policy approves or denies it like any other write. This does not stop functions with external effects, such as PostgreSQL `dblink_exec`, `COPY ... TO PROGRAM`, `lo_export`, `pg_terminate_backend` and advisory locks, or MySQL `GET_LOCK` and user-defined functions. Least-privilege database credentials remain the real boundary.

An approval of `execute_script` covers the exact script content: the call is matched on the SHA-256 of the content that runs, so rewriting the file after an approval queues a new pending execution instead of running. The server reads the script once and runs the bytes it hashed. A client that is not trusted, or a connection without MCP enabled, is refused and audited before any connection is opened, so no PreConnect hook runs and no secret is read. Results are capped at 10000 rows, the same cap `select_data` and `aggregate_data` use.

`create_script` and `update_script` only handle query-language files. A Lua, Python or shell script (`lua`, `py`, `sh`, `bash`, `ps1`, ...) is rejected with an error that lists the allowed extensions, because DBFlux runs those with the user's full capabilities when the user opens them.

### Approval & Audit

| Tool | Description | Classification |
|------|-------------|----------------|
| `list_pending_executions` | List operations awaiting approval | Metadata |
| `get_pending_execution` | Get pending execution details; reports approved, rejected and expired requests with their real status | Metadata |
| `wait_for_approval` | Wait (default 60 s, max 120 s) until a pending execution is approved, rejected or expired; returns `approved`, `rejected`, `expired`, `still_pending` or `not_found` | Read |
| `request_execution` | Queue an operation for approval by a person | Admin |
| `approve_execution` | Always denied over MCP; a person approves in DBFlux | — |
| `reject_execution` | Always denied over MCP; a person rejects in DBFlux | — |
| `query_audit_logs` | Query audit log | Metadata |
| `get_audit_entry` | Get audit entry by ID | Metadata |
| `export_audit_logs` | Export audit logs (CSV/JSON) | Metadata |

## WHERE Clause Syntax

DBFlux uses a unified JSON WHERE clause syntax that works across all database drivers.

### Basic Examples

**Simple equality:**

```json
{
  "status": "active"
}
```

**Multiple conditions (implicit AND):**

```json
{
  "status": "active",
  "role": "admin"
}
```

**Comparison operators:**

```json
{
  "age": { "$gte": 18 },
  "score": { "$lt": 100 }
}
```

**Logical operators:**

```json
{
  "$or": [
    { "role": "admin" },
    { "role": "moderator" }
  ]
}
```

**Pattern matching:**

```json
{
  "email": { "$like": "%@example.com" }
}
```

**NULL handling:**

```json
{
  "deleted_at": null
}
```

**Array operations (PostgreSQL, MongoDB):**

```json
{
  "tags": { "$contains": "featured" }
}
```

### Complete Reference

See [WHERE Clause Syntax Guide](./docs/WHERE_CLAUSE_SYNTAX.md) for:
- All operators (`$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$like`, `$ilike`, `$regex`, `$contains`, `$overlap`, `$size`, `$all`, `$exists`)
- Logical composition (`$and`, `$or`, `$not`)
- Type coercion rules
- Driver-specific behavior
- Error handling
- Advanced examples

## DDL Preview System

Before executing schema changes, preview what will happen:

### Preview Request

```json
{
  "tool": "preview_mutation",
  "connection_id": "prod-db",
  "database": "public",
  "sql": "ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;"
}
```

### Preview Response

```json
{
  "classification": "admin_safe",
  "sql": "ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;",
  "affected_objects": ["users"],
  "estimated_impact": "low",
  "reversible": true,
  "warnings": []
}
```

### Classification Levels

| Level | Description | Built-in `admin` policy |
|-------|-------------|-------------------------|
| `admin_safe` | Safe, reversible schema changes | Ask (requires approval) |
| `admin` | Risky schema changes (rename, drop column) | Ask (requires approval) |
| `admin_destructive` | Irreversible data loss (DROP TABLE) | Ask (requires approval) |

Each policy decides every class as Allow, Ask or Deny; see [AI + MCP Integration](../../docs/MCP_AI_INTEGRATION.md).

See [DDL Safety Guide](./docs/DDL_SAFETY.md) for complete classification matrix and best practices.

## ALTER TABLE Safety

### Safe Operations (AdminSafe)

- `ADD COLUMN` (nullable or with default)
- `ADD CONSTRAINT` (CHECK, UNIQUE, FOREIGN KEY)
- `CREATE INDEX`

### Risky Operations (Admin)

- `DROP COLUMN` (irreversible data loss)
- `RENAME COLUMN` (application breakage)
- `ALTER COLUMN` (type change, may fail)
- `DROP CONSTRAINT`
- `DROP INDEX`

### Destructive Operations (AdminDestructive)

- `DROP TABLE`
- `DROP DATABASE`

`TRUNCATE TABLE` is `Destructive`, both as the `truncate_table` tool and inside a script.

### Example: Safe Column Addition

```json
{
  "tool": "alter_table",
  "connection_id": "prod-db",
  "table": "users",
  "operations": [
    {
      "action": "add_column",
      "column": "phone",
      "definition": {
        "type": "varchar(20)",
        "nullable": true
      }
    }
  ]
}
```

**Classification:** `AdminSafe` (nullable column, no data migration)

### Example: Risky Column Drop

```json
{
  "tool": "alter_table",
  "connection_id": "prod-db",
  "table": "users",
  "operations": [
    {
      "action": "drop_column",
      "column": "legacy_id"
    }
  ]
}
```

**Classification:** `Admin` (irreversible, may break foreign keys)

**Best practice:** Preview first with `preview_mutation`!

## Governance System

### Policy Engine

DBFlux evaluates every operation against a policy:

```yaml
roles:
  - name: ai_agent_default
    policies:
      - classification: [metadata, read]
        decision: allow
      - classification: [write, destructive, admin_safe, admin, admin_destructive]
        decision: ask
```

A policy lists the tools it covers and decides each execution class as `allow`, `ask` (requires approval) or `deny`. When several assigned policies list the tool, the most permissive decision wins.

### Trusted Clients

Register AI clients to assign policies:

```json
{
  "trusted_clients": [
    {
      "client_id": "claude-desktop",
      "role": "ai_agent_default"
    },
    {
      "client_id": "trusted-agent",
      "role": "developer"
    }
  ]
}
```

### Approval Workflow

1. **Operation requires approval**: the policy decides its class as Ask (e.g., `DROP TABLE` under the built-in `admin` policy)
2. **Queued in pending executions**, stored in `dbflux.db` and shared with the DBFlux app; the call returns a normal (non-error) result whose structured content has `code: "approval_required"`, the `pending_id` and `wait_tool: "wait_for_approval"`
3. **A person approves or rejects** it in DBFlux (Workspace → Pending Approvals). MCP clients cannot: `approve_execution` / `reject_execution` are always denied over MCP
4. **The agent calls `wait_for_approval`** with the `pending_id` instead of polling; it returns `approved`, `rejected` (with the reason), `expired` or `still_pending` (call it again)
   Agents that can run a background command may instead run the `watch_command` from the `approval_required` result (`dbflux mcp approvals watch --pending-id <id>`): it prints one JSON line (`approved`, `rejected` with `reason`, `expired` or `not_found`) and exits `0` (`1` for `not_found`; `124` with `--timeout` and `still_pending`). Without `--pending-id` it streams one line per event (`pending`, `approved`, `rejected`, `expired`); `--client-id` filters by actor. Stream mode only reports decisions for requests it already announced as `pending`; a request created and decided within one poll (about a second) yields no line, so use `--pending-id` for a specific request. See `dbflux mcp approvals watch --help`
5. **The agent repeats the call** with the same arguments: an approved call runs once, a rejected one is queued again and never runs

### Audit Logging

All operations are logged to SQLite (`~/.local/share/dbflux/dbflux.db`, `aud_audit_events` table):

```json
{
  "id": 123,
  "timestamp": "2024-03-24T10:30:00Z",
  "actor_id": "claude-desktop",
  "connection_id": "prod-db",
  "tool_id": "delete_records",
  "classification": "destructive",
  "decision": "approved",
  "parameters": { "table": "sessions", "where": { "expired": true } },
  "result": { "deleted_rows": 150 }
}
```

Query audit logs:

```json
{
  "tool": "query_audit_logs",
  "actor_id": "claude-desktop",
  "start_date": "2024-03-20T00:00:00Z",
  "end_date": "2024-03-24T23:59:59Z",
  "limit": 100
}
```

Export audit logs:

```json
{
  "tool": "export_audit_logs",
  "format": "csv",
  "decision": "approved"
}
```

## Configuration

### Connection Profiles

DBFlux stores connection profiles in `~/.local/share/dbflux/dbflux.db` (`cfg_connection_profiles` table). Use the Connection Manager in the DBFlux GUI to manage profiles. For reference, a profile contains fields like:

```json
{
  "profiles": [
    {
      "id": "prod-postgres",
      "name": "Production PostgreSQL",
      "driver": "postgres",
      "config": {
        "host": "db.example.com",
        "port": 5432,
        "database": "myapp",
        "username": "dbflux_user",
        "password": { "secret_ref": "prod-postgres-password" }
      }
    },
    {
      "id": "local-mongodb",
      "name": "Local MongoDB",
      "driver": "mongodb",
      "config": {
        "uri": "mongodb://localhost:27017",
        "database": "test"
      }
    }
  ]
}
```

### MCP Settings

MCP settings are stored in `~/.local/share/dbflux/dbflux.db`. Example governance configuration:

```json
{
  "trusted_clients": [
    {
      "client_id": "claude-desktop",
      "role": "ai_agent_default"
    }
  ],
  "roles": [
    {
      "name": "ai_agent_default",
      "policies": [
        {
          "classification": ["metadata", "read"],
          "decision": "allow"
        },
        {
          "classification": ["write"],
          "decision": "allow",
          "max_rows": 1000
        },
        {
          "classification": ["destructive", "admin", "admin_destructive"],
          "decision": "require_approval"
        }
      ]
    }
  ]
}
```

## Driver Support

### Relational Databases

| Driver | WHERE Clause | DDL | Transactions | Notes |
|--------|--------------|-----|--------------|-------|
| PostgreSQL | ✅ Full | ✅ Full | ✅ Yes | Full DDL transactions, JSONB support, array types |
| MySQL | ✅ Full | ✅ Full | ⚠️ Limited | DDL not transactional, use `ALGORITHM=INPLACE` for online DDL |
| SQLite | ✅ Full | ⚠️ Limited | ✅ Yes | Limited `ALTER TABLE` (only `ADD COLUMN`, `RENAME`) |

See driver READMEs:
- [PostgreSQL](../dbflux_driver_postgres/README.md)
- [MySQL](../dbflux_driver_mysql/README.md)
- [SQLite](../dbflux_driver_sqlite/README.md)

### Document Databases

| Driver | WHERE Clause | DDL | Notes |
|--------|--------------|-----|-------|
| MongoDB | ✅ Full | ⚠️ Limited | Translates to MongoDB query syntax; DDL is schema-less |

### Key-Value Databases

| Driver | WHERE Clause | DDL | Notes |
|--------|--------------|-----|-------|
| Redis | ⚠️ Pattern only | ❌ No | SCAN pattern matching on keys; no WHERE clause support |
| DynamoDB | ⚠️ FilterExpression | ⚠️ Limited | FilterExpression runs after scan (not indexed) |

## ColumnRef Pattern

DBFlux uses the `ColumnRef` type to represent column references in WHERE clauses:

```rust
pub enum ColumnRef {
    Name(String),                    // Simple column: "email"
    Nested(Vec<String>),             // Nested field: ["metadata", "profile", "age"]
    JsonPath { column: String, path: String },  // JSON path: { column: "config", path: "$.notifications.email" }
}
```

### Usage

**Simple column:**

```json
{
  "email": "user@example.com"
}
```

Parsed as: `ColumnRef::Name("email")`

**Nested field (MongoDB):**

```json
{
  "metadata.profile.age": { "$gte": 18 }
}
```

Parsed as: `ColumnRef::Nested(vec!["metadata", "profile", "age"])`

**JSON path (PostgreSQL JSONB):**

```json
{
  "config->notifications->email": true
}
```

Parsed as: `ColumnRef::JsonPath { column: "config", path: "$.notifications.email" }`

### Translation

- **SQL (PostgreSQL):** `(config->'notifications'->>'email')::boolean = true`
- **SQL (MySQL):** `JSON_EXTRACT(config, '$.notifications.email') = true`
- **MongoDB:** `{ "config.notifications.email": true }`

See `crates/dbflux_core/src/query/column_ref.rs` for implementation.

## Error Handling

### Common Errors

| Error | Cause | Recovery |
|-------|-------|----------|
| `PolicyDenied` | Policy engine denied request | Check trusted clients and role policies |
| `InvalidWhereClause` | WHERE clause syntax error | Fix JSON structure, check operator usage |
| `ColumnNotFound` | Column does not exist | Use `describe_object` to get column names |
| `TypeMismatch` | Type coercion failed | Fix value type or use explicit casting |
| `DriverNotFound` | Connection uses unknown driver | Check connection profile configuration |
| `ConnectionFailed` | Cannot connect to database | Check host, port, credentials, network |
| `QueryTimeout` | Query exceeded timeout | Add `limit`, optimize query, or increase timeout |
| `ConfirmationMismatch` | Destructive operation confirmation failed | Provide exact table/database name in `confirm` field |

### Error Response Format

```json
{
  "error": "ColumnNotFound",
  "message": "Column 'unknow_column' does not exist in table 'users'",
  "details": {
    "column": "unknow_column",
    "table": "users",
    "available_columns": ["id", "email", "name", "created_at"]
  }
}
```

### Not-Found Hints

When the driver fails a `select_data`, `count_records`, `aggregate_data` or `describe_object` call, the server may add a hint in front of the error. The error stays a plain message, and the driver's own text is kept at the end. On SQLite and Turso, `select_data` checks its columns before it runs instead (see [Column check in `select_data`](#column-check-in-select_data)).

| Case | Added to the error | Needs permission for |
|------|--------------------|----------------------|
| Table or collection is not listed in the queried database or schema | Where the name was looked up and up to three close names | `list_tables` |
| Same, the call did not pass `database`, and the server lists several databases | The database name, and a note that the table may be in another database | `list_databases` |
| Column in `where` or `order_by` is not a listed column of the table (`count_records` and `aggregate_data` on tables, not collections, and `select_data` where it was not checked before running) | Up to three close column names, and every column when the table has 20 or fewer | `describe_object` |
| Column in `columns` is not in the result (`select_data` on tables, when it was not checked before running and the column is not a pseudo-column) | The same column hints, taken from the result the call already read | none |

```text
Table 'usres' is not listed in schema 'public' of database 'postgres'. It may not exist, or this connection may not have access to it.
Did you mean: users?
This call did not pass `database`, so the table may be in another database. Pass `database` to select one (`list_databases` lists them).

Original error: Select error: ...
```

Rules:

- **Not listed is not the same as missing.** The hint is built from the schema metadata the driver exposes. A table the connection cannot see, or one the metadata does not cover, is also not listed, so the message never says the table does not exist.
- **A hint only includes names the client may list.** A part is left out when the policy denies its tool to the client on that connection, or sends it to approval. With no part allowed, the original error is returned.
- **Only some failures are looked up.** The lookup runs for a generic query failure or an explicit object-not-found error from the driver. Connection, authentication, permission, syntax, timeout, cancellation and not-supported errors are returned as they are, and so are errors raised before the driver call, such as an invalid `where`.
- **One scope.** An unqualified name is looked up in the driver's default schema, and a qualified name in its own schema. If the qualifier is not a schema (or database) the metadata knows, the original error is returned.
- **No guess without metadata.** The original error is returned when the name is listed (also when it differs only in case), when the scope lists nothing, when the driver exposes no listing or no column metadata, and when an `order_by` entry is an expression.

#### Column check in `select_data`

On engines that read an unknown quoted identifier as a string, `select_data` checks the columns it names in `columns`, `where` and `order_by` before the query runs, on a relational table and on every call with `joins`. A column the table's metadata does not list is refused, and the query is not run. SQLite and Turso are such engines: SQLite reads an unknown double-quoted identifier as a string, so a misspelled column in `where` returns no rows instead of an error. PostgreSQL, MySQL, MariaDB, SQL Server, ClickHouse, Trino, Presto and Redshift fail on an unknown column, so their calls run unchecked and a failure gets the not-found hint above.

```text
Column 'emial' is not listed among the columns of table 'users'.
Did you mean: email?
Available columns: id, email

The query was not run.
```

| Topic | Behavior |
|-------|----------|
| Engines | Drivers that declare it in their syntax metadata: SQLite and Turso. External RPC drivers never declare it |
| Names in the refusal | The close and available columns need `describe_object`. Without it, the refusal keeps only its first line and `The query was not run.` |
| Comparison | ASCII letters ignore case, as SQLite folds them. Any other character must match: the Kelvin sign is not `K`, and `É` is not `é` |
| What is checked | Every unqualified name and every name qualified with the table, whatever its characters: `frist name` and `lower(label)` are checked, because SQLite reads them as strings. Not checked: nested paths (`a.b.c`), which the SQL rendering refuses, and names qualified with another table, which SQLite rejects as `no such column` |
| What counts as listed | Table and view names resolve with ASCII case folding. Generated columns and the hidden columns of virtual tables count as listed, and so do `rowid`, `oid` and `_rowid_` where the engine accepts them: rowid tables and FTS5 or R*Tree tables, not `WITHOUT ROWID` tables or views |
| Skipped, the call runs as before | The driver has no column metadata for the table, the lookup fails, the metadata lists no columns, or the table is qualified on a driver without schemas |
| Cost | On SQLite and Turso, one column lookup (`table_details`) per table the call names a column of, with no cache. On other engines, none, unless a `columns` entry is missing from the browse result: then one lookup decides whether it is a pseudo-column. A failed call looks the columns up for the hint only when it was not checked before running |
| Pseudo-columns | A name the driver declares for the table counts as listed and is never suggested: SQLite's and Turso's `rowid`, generated and hidden columns, MySQL's `_rowid`, PostgreSQL's `ctid`, `xmin`, `cmin`, `xmax`, `cmax` and `tableoid`. Without `joins`, a call whose `columns` names one runs as a generated SELECT, like a join, so the value comes back; PostgreSQL returns `ctid` as text such as `(0,1)` and the others as integers. That SELECT accepts less than the browse path: only the `where` operators a join accepts, plain ASCII identifiers, each column once, and `asc` or `desc` as the sort direction. A connection that cannot generate the query keeps the browse path |

Names match without regard to case or separators, so `userId` suggests `user_id`.

## Best Practices for AI Agents

### Before Querying

1. **List connections:** `list_connections` to see available databases
2. **Connect:** `connect` to establish connection
3. **Discover schema:** `describe_object` to get column names and types
4. **Check indexes:** Review indexes for query optimization

### Before Mutating

1. **Preview:** Use `preview_mutation` for DDL operations
2. **Count first:** Use `count_records` to estimate impact
3. **Use WHERE clause:** Always filter mutations (never `DELETE FROM table` without WHERE)
4. **Confirm destructive ops:** Provide exact table name in `confirm` field

### Before Schema Changes

1. **Preview DDL:** Call `preview_mutation` to see SQL and classification
2. **Test on staging:** Suggest testing on staging environment first
3. **Backup first:** Recommend backup before destructive changes
4. **Check dependencies:** Review foreign keys, views, triggers
5. **Document changes:** Explain reason and rollback plan

### Policy Compliance

1. **Check trusted clients:** Verify client ID is registered
2. **Respect approvals:** If operation requires approval, explain to user
3. **Monitor audit log:** Suggest reviewing audit log for sensitive operations
4. **Use least privilege:** Prefer read-only operations when possible

### Performance

1. **Use limit and offset:** Paginate large result sets
2. **Filter on indexed columns:** Prefer indexed columns in WHERE clause
3. **Avoid leading wildcards:** `email LIKE '%@example.com'` cannot use index
4. **Batch mutations:** Use `insert_record` with multiple records instead of loops
5. **Use aggregations:** Prefer `count_records` over `SELECT COUNT(*)` for large tables

## Development

### Running Tests

```bash
# Unit tests
cargo test -p dbflux_mcp
cargo test -p dbflux_policy
cargo test -p dbflux_approval
cargo test -p dbflux_audit

# Integration tests (requires Docker)
cargo test -p dbflux_mcp_server --test integration
```

### Logging

Set `RUST_LOG` for debug output:

```bash
RUST_LOG=dbflux_mcp=debug ./target/debug/dbflux mcp --client-id test
```

### Debugging

Trace JSON-RPC messages:

```bash
RUST_LOG=dbflux_mcp=trace ./target/debug/dbflux mcp --client-id test
```

## Security Considerations

### Credentials

- Never log credentials or sensitive connection parameters
- Use secret references in connection profiles: `{ "secret_ref": "key-name" }`
- Store secrets in system keychain (macOS Keychain, GNOME Keyring, Windows Credential Manager)

### SQL Injection

- WHERE clauses are automatically parameterized
- Do not attempt to bypass parameterization
- Column names are validated against schema

### Access Control

- Use policy engine to restrict operations
- Register AI clients with appropriate roles
- Use connection-scoped policies for production databases
- Require approval for destructive operations

### Audit Trail

- All operations are logged to audit database
- Audit logs cannot be deleted via MCP tools
- Export audit logs regularly for compliance

## Limitations

### General

- **No subqueries:** WHERE clauses do not support subqueries
- **No joins in WHERE:** Use `select_data` with the `joins` parameter, on drivers that declare join support (see [Joins in `select_data`](#joins-in-select_data))
- **No computed columns:** Cannot reference virtual/computed columns
- **No database functions:** Limited function support in WHERE clauses

### Driver-Specific

- **SQLite:** No `DROP COLUMN` or `ALTER COLUMN` (requires table recreation)
- **MySQL:** DDL not transactional (cannot rollback)
- **MongoDB:** No SQL LIKE (use `$regex`)
- **Redis:** No WHERE clause support (key pattern only)
- **DynamoDB:** FilterExpression not indexed (runs after scan)

## Contributing

See [AGENTS.md](../../AGENTS.md) for development guidelines.

### Adding New Tools

1. Define tool schema in `crates/dbflux_mcp/src/tool_catalog.rs`
2. Implement handler in `crates/dbflux_mcp/src/handlers/`
3. Register in `McpRuntime::handle_tool_call()`
4. Add tests in `crates/dbflux_mcp/tests/`
5. Update this README

### Adding New Drivers

1. Implement `DbDriver` trait in new crate
2. Register in `crates/dbflux/src/app.rs`
3. Add WHERE clause translation
4. Add DDL support (optional)
5. Update driver README
6. Add to this README's driver support matrix

## Documentation

- [WHERE Clause Syntax Guide](./docs/WHERE_CLAUSE_SYNTAX.md) — Complete reference for filtering
- [DDL Safety Guide](./docs/DDL_SAFETY.md) — Classification, preview, and best practices
- [AGENTS.md](../../AGENTS.md) — Development guidelines and architecture
- [Policy Documentation](../dbflux_policy/README.md) — Policy engine reference
- [Audit Documentation](../dbflux_audit/README.md) — Audit logging reference

## License

See [LICENSE](../../LICENSE) file in repository root.
