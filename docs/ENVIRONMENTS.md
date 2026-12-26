# Environments and safety rules

An environment names where a connection runs (Development, Staging, Production,
or one you define), and a **safety rule** decides what DBFlux does before a
change reaches it. Every environment starts with **No rule**, so nothing changes
until you choose one.

## Quick path

1. Open **Settings → Environments** and pick a rule in the **Safety rule** column
   of the environment, for example **Require typed confirmation** for Production.
2. Open the connection in the Connection Manager and choose that environment on
   the Main tab.
3. Run a statement that changes data. DBFlux applies the rule where the
   statement runs: the editor, the data grid, the query builder, the
   [command line](CLI.md) and [MCP](MCP_AI_INTEGRATION.md).

## Environments

| Environment | Tag | Tone | Notes |
|-------------|-----|------|-------|
| **Development** | Dev | Info | Built in. Cannot be renamed or deleted. |
| **Staging** | Staging | Warning | Built in. Cannot be renamed or deleted. |
| **Production** | Prod | Danger | Built in. Cannot be renamed or deleted. |
| Custom | Its name | Your choice | Added in Settings, for example QA or a demo. |

The environment shows as a tag on sidebar rows, document tabs, the editor's
connection selector and the status bar, so you see where you are before you run
anything. A **custom environment** has a name and a **Tone**: **Neutral**,
**Info**, **Success**, **Warning** or **Danger**. Tones come from the app
palette, so tags stay readable in the dark and light themes.

Add one under **Settings → Environments → Add environment**: enter a **Name**,
pick a **Tone** and, if you like, a **Safety rule**. A connection takes an
environment from the **Environment** chips on the Main tab of the Connection
Manager; **None** leaves it unassigned.

A custom environment that connections still use cannot be deleted. The page
says "*Name* is used by N connections. Move them to another environment before
you delete it." and nothing is removed. A built-in environment cannot be deleted
at all.

## The six rules

A rule only looks at statements that change data or schema. **Reads and metadata
queries always run**, whatever the rule.

DBFlux classifies a statement from its text with the same language service the
dangerous-query confirmation uses, so the rules apply to every driver and query
language. The classes it assigns are:

- **Plain writes**: `INSERT`, `UPDATE`, and a `MERGE` or data-modifying CTE that
  deletes nothing.
- **Admin**: `CREATE` (including `CREATE TABLE` and `CREATE INDEX`), `GRANT`,
  `REVOKE`, `SET`, `KILL`, `OPTIMIZE`, and other server and schema changes.
- **Destructive**: `DELETE` (with or without a `WHERE`, also inside a CTE or as
  a `MERGE` action), MongoDB `deleteOne`/`deleteMany` and their equivalents,
  Redis commands that delete keys or elements (`DEL`, `UNLINK`, `GETDEL`,
  `HDEL`, `HGETDEL`, `SREM`, `ZREM`, `ZREMRANGEBY*`, `LREM`, `LTRIM`, `XDEL`,
  `XDELEX`, `XACKDEL`, `XTRIM`, `JSON.DEL`, `JSON.FORGET`, `JSON.CLEAR`,
  `JSON.ARRTRIM`, `TS.DEL`, `CF.DEL`), `DROP`, `TRUNCATE`, `ALTER`, `RENAME`,
  `DETACH`. Redis pops such as `LPOP`, `SPOP` and `ZPOPMIN` are plain
  writes.

On SQL Server, a statement that does not start with `SELECT` or `WITH`,
`INSERT`, `UPDATE` and `DELETE` included, is rated **Admin**.

A `delete` inside a comment or an escaped string that one SQL dialect reads as
code, such as `# please delete this`, can still make a statement count as
destructive.

| Rule | Reads | Plain writes | Admin (`CREATE`, `GRANT`, …) | Destructive (`DELETE`, `DROP`, `TRUNCATE`, `ALTER`) |
|------|-------|------|------|------|
| **No rule** | Run | Run | Run | Run |
| **Warn only** | Run | Warn, then run | Warn, then run | Warn, then run |
| **Require typed confirmation** | Run | Type to confirm | Type to confirm | Type to confirm |
| **Require approval** | Run | Wait for approval | Wait for approval | Wait for approval |
| **Block destructive operations** | Run | Run | Refused | Refused |
| **Read-only** | Run | Refused | Refused | Refused |

- **Warn only** shows a warning ("Safety rule: Warn only") and then runs the
  statement.
- **Require typed confirmation** asks you to type the connection name before the
  statement runs. The confirmation covers that one statement and is used up by
  its run.
- **Require approval** queues the statement for a person to approve, as
  described in [Approval](#approval).
- **Block destructive operations** refuses every class above a plain write, so
  it also refuses `CREATE TABLE`, `CREATE INDEX` and `ALTER` — not only
  `DELETE`, `DROP` and `TRUNCATE` — while `INSERT` and `UPDATE` still run.
- **Read-only** refuses everything that is not a read.

A `DELETE` is destructive for these rules with or without a `WHERE`; the
separate **Require WHERE for DELETE/UPDATE** dangerous-query setting still asks
its own confirmation for a `DELETE` without one, whatever the environment rule
says.

## Combining with a connection rule

A connection can add a rule of its own. In the Connection Manager, the **Safety
rule** row on the Main tab defaults to **Use environment rule**. Picking another
rule adds to the environment's: for each statement, **the stricter of the two
applies**. A connection can therefore tighten its environment but never loosen
it.

The row explains the result under it, for example "Production uses Read-only. A
connection rule adds to it: for each statement the stricter of the two applies.",
"*Environment* has no rule, so only the connection rule applies." or "This
connection has no environment, so only the connection rule applies."

The stricter rule is decided per statement, because the rules are not a single
ladder: **Block destructive operations** lets a plain `UPDATE` through, while
**Require approval** holds it back. The order from least to most strict is
allow, warn, type to confirm, require approval, refuse.

The connection's **Read-only** switch stays separate and keeps working as
described in [Connections](CONNECTIONS.md#opening-the-connection-manager).

## Where the rules apply

The rules are enforced where a statement runs, not on a button, so every route
to the database goes through them. When a rule refuses a statement, nothing runs
and the message names the rule.

| Surface | Warn only | Typed confirmation | Require approval | Refusal |
|---------|-----------|--------------------|------------------|---------|
| SQL and query editor | Warning, then runs | Dialog asking for the connection name | Queued; run it again once approved | Error naming the rule |
| Data grid and visual query builder mutations | Warning, then runs | Dialog asking for the connection name | Queued; run it again once approved | Error naming the rule |
| Grid inline edits, inserts and row deletes | Warning, then runs | Refused: these confirms have no name field | Queued; run it again once approved | Error naming the rule |
| Key-value writes, object storage writes, bucket create and delete | Warning, then runs | Refused | Refused: no approval path | Error naming the rule |
| Schema diff and schema designer apply, sidebar drops, root-section and inspector actions | Warning, then runs | Refused | Refused: no approval path | Error naming the rule |
| Import and migration wizards (migration checks the target connection), console | Warning, then runs | Refused | Refused: no approval path | Error naming the rule |
| [Command line](CLI.md) (`dbflux query`, `run`, `export`) | Runs | Refused: nobody can type a confirmation | Refused: nobody can approve it during the run | Refused (exit code 3) |
| [MCP](MCP_AI_INTEGRATION.md#environment-safety-rules) | Allowed and audited | Denied: `environment_requires_typed_confirmation` | Needs approval even when the policy allows the call | Denied: `environment_rule_refused` |

Headless runs and MCP clients have no person to answer a prompt, so they never
get a typed confirmation: the statement is refused instead of waiting.

### Approval

**Require approval** reuses the Pending Approvals queue that MCP governance
uses. Where it is available the flow is:

1. Run the statement. DBFlux queues it and shows "Queued for approval"; it does
   not run.
2. A person approves it in **Workspace → Pending Approvals**.
3. Run the same statement again. DBFlux finds the approval, uses it up and runs
   the statement once. Running it a third time queues a new request.

An approval covers the exact statement, the database it targets (and the schema
or container when the statement has one). Editing the statement, or running it
on another database, needs a new approval.

Approvals are stored in `dbflux.db`, so an approval granted before you restart
DBFlux still lets the statement run once afterwards. Two limits apply: an
approval expires 24 hours after the statement was queued, and when DBFlux
cannot open `dbflux.db` it falls back to an in-memory queue whose approvals are
lost when the app closes.

Approval needs the `mcp` feature, which is on by default. A build without it
refuses a statement that requires approval and says so.

Rules decided as a refusal are checked first. A statement that a rule refuses is
never queued, and a rule you saved after queuing a statement still applies when
you run it again.

### Script runs

Lua, Python and Bash scripts run as processes and do not open a database
connection through DBFlux, so the rules do not apply to them. Use database
permissions to limit what a script's own client can do.

## Audit

Audit events about a connection or a query record the environment in
`details_json`, so you can search and export them like any other event:

| Key | Value |
|-----|-------|
| `environment` | The environment id: `development`, `staging`, `production` or `custom:<id>`. |
| `environment_name` | The environment's name. |
| `environment_rule` | The rule that changed the outcome, such as `read_only` or `require_approval`. |
| `environment_decision` | What it did: `warn`, `confirm_typed`, `require_approval` or `refuse`. |

The last two appear only when a rule changed what happened. Search for the
environment name in the [audit viewer](AUDIT.md#filter). See
[Audit](AUDIT.md) for the full event schema.

## If a rule cannot be read

DBFlux fails closed. A stored rule it does not recognize, for example one saved
by a newer version, is treated as **Read-only**, never as no rule, so a downgrade
cannot loosen protection. A connection whose custom environment no longer exists
has no environment rule, and only its own connection rule applies.

## Related

- [Connecting to a Database](CONNECTIONS.md) — the Connection Manager and its Safety section.
- [Settings](SETTINGS.md#environments) — the Environments section and the dangerous-query settings.
- [Running Queries](EDITOR.md#dangerous-query-confirmation) — the dangerous-query confirmation.
- [AI + MCP Integration](MCP_AI_INTEGRATION.md#environment-safety-rules) — how MCP applies the rules.
- [Audit](AUDIT.md) — where the environment is recorded.
