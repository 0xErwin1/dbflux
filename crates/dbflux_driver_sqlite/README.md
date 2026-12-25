# SQLite

Embedded file-based database.

## At a glance

- **Category** — Relational
- **Query language** — SQL
- **URI scheme** — `sqlite`

## Features

- Embedded SQLite relational driver using file-based database paths.
- Native console (`NATIVE_CONSOLE`): tables dock a console, and a database's sidebar menu opens one in its own tab, that runs one SQL statement line at a time through `Connection::execute` with the editor's validation, dangerous-query confirmation, audit rows and query history. The driver enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), so console commands carry the editor row limit.
- Supports SQL execution, schema discovery, views, indexes, foreign keys, check constraints, and unique constraints.
- Supports query cancellation via SQLite interrupt handles, backed by a progress handler that checks the cancel request while a statement runs, so a cancel that arrives before the first statement starts still ends the query.
- Includes SQL/code generation for CRUD, indexes, reindex, create table, and drop table.
- A new table created through the schema diff declares its foreign keys inside `CREATE TABLE` (`CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE`), because SQLite cannot add one afterwards; tables are created referenced-first and a cycle among new tables is refused. The plain "Generate SQL → CREATE TABLE" text is unchanged and carries no foreign keys.
- Multi-statement scripts (several `;`-separated statements) are split and executed statement by statement, each through the typed prepared path, returning one result set per statement. (`rusqlite::prepare` only parses the first statement of a string, so a script must be split.)
- Enforces a requested row limit on every single statement that produces rows (`SELECT`, `PRAGMA`, `EXPLAIN`, `WITH ... SELECT`, `VALUES`, and DML with `RETURNING`) by retaining only the requested rows during iteration: iteration drains to completion, so a mutation's effects always finish fully, a late per-row error still surfaces, and the result reports when rows were omitted.
- Runs a row-limited multi-statement batch statement by statement under one row budget shared by the whole request. The batch is split with SQLite's own lexer, so a backslash is not an escape and semicolons inside literals, comments, and trigger bodies do not split a statement; trailing comments or semicolons do not create an extra statement. Each row-producing statement retains rows only while the budget lasts, statements after the budget is exhausted still run, and the batch stops at the first failure exactly as an unbounded batch does.
- Rejects, before any preparation or execution, requests it cannot bound safely: a row-limited request aimed at instance metrics or inspectors, and a requested statement timeout.
- Column rename through the schema diff: native `ALTER TABLE ... RENAME COLUMN ... TO ...` (`CodeGenerator::generate_rename_column`), no table rebuild, classified as `Admin`. A rename or an added column can be combined with a managed alter or drop in one selection: the alter or drop runs first (a renamed column is addressed by its old name), then the renames and additions run in one native transaction. Such a request is not table-atomic and its preview says so: if the additions or renames fail, the earlier table change stays applied. Additions and renames are validated at planning time (existing names, NOT NULL without default, non-constant defaults), so a request that cannot succeed is refused whole before anything runs.
- Batched primary-key row lookup (`fetch_rows_by_pks`): one `WHERE pk IN (...)` statement per chunk of at most 100 values, with an optional column projection; used to resolve foreign-key labels in the data grid.
- Data-transfer engine: native multi-row `INSERT` bulk-load (`BULK_INSERT`), driver-native `CREATE TABLE` DDL from a source table's columns, and a per-connection referential-integrity toggle (`PRAGMA foreign_keys`) for FK-safe migrations.
- Reports where SQLite rejected a statement, when SQLite gives a position: a syntax error with an offending token carries its byte offset (`rusqlite::Error::SqlInputError`), shifted by the start of the statement when it is one of several in a script, and the editor marks that token. The editor marks the token only while the text that was sent still matches the editor: an edit before the error returns, or a text change before sending, leaves no mark. An error without a token, such as an incomplete `SELECT * FROM`, has no position and no mark.
- Structured query plan (`Connection::query_plan`): runs `EXPLAIN QUERY PLAN` on exactly one statement, so the statement is not executed, and builds the plan tree from the `id`/`parent` rows (operation, relation, index, access condition). SQLite reports no costs or row estimates. A query with several statements, or an empty one, is refused before anything is sent.

## Limitations

- An imported connection whose path is on a network share (`\\host\share`, or a `file:` URI naming another host) keeps it only if you allow it in the import preview.
- Analyzed query plans (actual rows and timings) are not supported; SQLite has no `EXPLAIN ANALYZE`, so the plan view offers only the estimate.
- Local file driver only; no network transport, SSH tunneling, or TLS/SSL mode.
- A requested row limit is a retention cap, not an engine bound: the statement still runs to completion inside the embedded engine, all rows past the cap are observed and discarded, and no byte, memory, or time budget is enforced — sorter and `RETURNING` allocations are not bounded by the cap. A mutation under a row limit completes all of its effects.
- Splitting a row-limited batch prepares nothing, but probes the statement text with SQLite's lexer at every `;`, which is quadratic in the length of a statement that holds many semicolons inside literals, comments, or trigger bodies. Unbounded batches keep the legacy split-and-run behavior.
- Without a row limit, `WITH ... SELECT`, `VALUES`, and DML with `RETURNING` keep the legacy behavior: they report an unsupported-execution error after the statement has already run.
- A row-limited request aimed at the driver's instance metrics or inspectors is refused before the connection lock or any dispatch — the public request type can carry those contexts although the driver advertises no instance catalog — while uncapped requests keep the existing behavior.
- A requested statement timeout (`QueryRequest::statement_timeout`) is unsupported and rejected before execution. Ordinary uncapped queries remain cancellable through the existing interrupt path.
- Primary key, foreign key, unique and check constraints cannot be added, dropped or modified through the schema diff: SQLite has no `ALTER TABLE` form for them and they would need a table rebuild. Every such change is refused with a reason naming SQLite; managed table alterations never include them.
- SQL-only driver; it does not expose document or key-value APIs.
- SQLite schema model has no server-side multi-schema namespace equivalent.
- No `TRUNCATE TABLE` statement; the data-transfer engine's Truncate load option is unavailable for SQLite targets (`DriverCapabilities::TRUNCATE_TABLE` is not set).
- Schema discovery lists only the named columns of an index: an expression column, such as `lower(name)` in `CREATE INDEX ... ON t (lower(name), id)`, is left out of the index's column list.
- Batched primary-key row lookup sends at most 100 values per query; a larger request runs as several `IN (...)` statements.
- Read-only enforcement: a request DBFlux runs unattended as a read (MCP `execute_script` scripts classified `Read` or `Metadata`, editor auto-refresh) runs under `PRAGMA query_only`, which is checked before every statement and restored afterwards, and it is refused inside an open transaction. SQLite then rejects writes to the database, but not side effects of loaded extensions or application-defined functions; file permissions remain the real boundary.

## DDL Capabilities

### Transactional DDL

SQLite supports **transactional DDL** — manual DDL operations can be wrapped in transactions and rolled back:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone TEXT NULL;
-- Test the change
ROLLBACK;  -- Safe to rollback if something goes wrong
```

Managed table alterations are different: their planner requires an autocommit
connection because the driver owns the per-table transaction.

### Managed ALTER TABLE

For a pure `DROP COLUMN` request, DBFlux uses SQLite's native `DROP COLUMN`
path first when the linked SQLite version supports it. Native drops keep SQLite's
own acceptance rules; they are not limited by the rebuild grammar. DBFlux still
preflights known dependencies and SQLite validates the request again at execution.
A drop is refused at preparation, naming the CHECK, when a retained CHECK uses
the dropped column ("SQLite native DROP found known dependency: CHECK constraint on
main.{table}.{owner} uses selected column {column}", or "table CHECK constraint
{clause} on main.{table}" for a table-level one). A table the rebuild grammar
cannot parse skips this check, and a column's own CHECK never blocks dropping it.

For selected type, nullability, or default changes, and for a pure drop when the
linked SQLite version has no native `DROP COLUMN`, DBFlux uses a conservative
rebuild of one `main`-schema table. A rebuild request may also combine those
column changes with drops.

The rebuild copies retained rows without casts, conversion, or backfill. It
preserves the proven row identity and stored values exactly; a changed default
applies only to future inserts. Making a column required can therefore fail when
existing rows are incompatible. Rows that already violate a CHECK (possible when
they were written under `PRAGMA ignore_check_constraints`) fail the copy; the
rebuild rolls back with "SQLite rebuild cannot copy existing rows: they violate CHECK constraint {name or expression}" and the hint "Fix or remove the rows that violate the CHECK constraint, then retry".

Preparation is read-only. The preview exposed through the generic UI and MCP is
an immutable, illustrative lifecycle description, not executable apply SQL. The
driver manages the private replacement table, copy and exact comparison, source
replacement, proven explicit-index restoration, and final validation.

Each rebuild is atomic for its one table. On failure, the driver verifies rollback
and restoration of connection settings. Cleanup failures remain visible; uncertain
transaction state or failed connection-setting restoration quarantines the
connection until reconnection. There is no cross-table atomicity.

#### Rebuild scope

The rebuild route accepts only table shapes it can prove safe in the `main`
schema. It carries column and table CHECK constraints and parenthesized
DEFAULT expressions verbatim, and refuses a change when a retained CHECK uses a
dropped or changed column or qualifies a column with a table name. It also
carries generated columns (`GENERATED ALWAYS AS (expr)` or `AS (expr)`, `STORED`
or `VIRTUAL`) verbatim and leaves them out of the row copy, because SQLite
recomputes them. Retained `STORED` values are compared with the source rows, so
a rebuild that would change one fails and rolls back; `VIRTUAL` values are not
stored and are not compared. A generated column can be dropped but not
altered, and a column a retained generated column uses cannot be dropped or
altered. A plain drop of such a column goes to SQLite's native `DROP COLUMN` (only retained CHECKs are checked first) and fails when it runs with "no such column". It rejects, for example, virtual-table hidden columns, `AUTOINCREMENT`, `STRICT`, `WITHOUT ROWID`, views or triggers, expression or
partial indexes, attached schemas, and active caller-owned transactions. These
limits apply to rebuilds only: an otherwise applicable native pure drop is not
rejected merely because it is outside the rebuild grammar.

A default can be kept or removed, or set to a single literal (a number, string,
blob, `NULL`, `TRUE`, `FALSE` or `CURRENT_*`). Setting it to an expression is
refused before anything runs ("SQLite rebuild cannot reconstruct main.{table}: a DEFAULT change must be a single literal value (number, string, blob, NULL, TRUE, FALSE, CURRENT_TIME, CURRENT_DATE or CURRENT_TIMESTAMP), not an expression: {value}").

### Index Operations

**CREATE INDEX**:
- Locks database for duration (blocks writes)
- No concurrent option (unlike PostgreSQL)

**DROP INDEX**:
- Fast (metadata-only)

**REINDEX**:
- Rebuilds index (locks database)

### Constraints

**Adding constraints**:
- SQLite validates constraints at `INSERT`/`UPDATE` time
- Cannot add constraints to existing tables (requires table recreation)

**Foreign keys**:
- Disabled by default (must enable with `PRAGMA foreign_keys = ON`)
- Cannot be added to existing tables (requires table recreation)

### Known Limitations

- The managed table-alter planner changes selected type, nullability, defaults, and drops; it does not add constraints to an existing table.
- Rebuilds are deliberately limited to the proven table shapes described above.
- No concurrent index creation (locks database)
- Dynamic typing (column types are advisory only)

### Best Practices

1. **Use transactions for manual DDL** — managed table alterations require autocommit.
2. **Plan schema ahead** — Difficult to modify later.
3. **Review the managed ALTER preview** — it is descriptive; apply through DBFlux rather than running its statements.
4. **Plan unsupported shapes separately** — the rebuild route rejects views, triggers, and other unproven shapes.
5. **Test on a copy first** — especially before a managed rebuild.
6. **Enable foreign keys** — `PRAGMA foreign_keys = ON` before altering schema.
7. **Use VACUUM** — Reclaim disk space after `DROP TABLE` or table recreation.
