# MySQL and MariaDB

Popular open-source relational database.

## At a glance

- **Category** — Relational
- **Query language** — SQL
- **Default port** — 3306
- **URI scheme** — `mysql`

## Features

- MySQL and MariaDB relational driver implementations in one crate.
- Native console (`NATIVE_CONSOLE`): tables dock a console, and a database's sidebar menu opens one in its own tab, that runs one SQL statement line at a time through `Connection::execute` with the editor's validation, dangerous-query confirmation, audit rows and query history. The driver enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), so console commands carry the editor row limit.
- Connection diagnostics probes (`Connection::diagnose_tls`, `Connection::diagnose_privileges`): read-only checks of the session's TLS state (`Ssl_version` and `Ssl_cipher` session status) and of the signed-in account (`CURRENT_USER()` and the write-privilege probe).
- Supports SQL execution, schema discovery, indexes, foreign keys, check constraints, and unique constraints.
- Displays `DECIMAL` values as the exact decimal MySQL stores.
- Supports authentication, SSH tunneling, and URI/manual connection modes.
- TLS with the five native SSL modes (`DISABLED`, `PREFERRED`, `REQUIRED`, `VERIFY_CA`, `VERIFY_IDENTITY`): `VERIFY_CA` verifies the server chain while skipping hostname validation and `VERIFY_IDENTITY` verifies both. A custom root CA replaces the system trust store for the verifying modes, and a client certificate + key enables mutual TLS. Uses the `rustls`/`aws-lc-rs` backend.
- The ssl mode is normalized once, where the profile is read: surrounding whitespace is trimmed and the mode is upper-cased, so a hand-edited `preferred`, `verify_ca` or `Verify_Identity` is read as the canonical mode. This changed how hand-edited non-canonical spellings behave on the desktop. Before, only the exact upper-case spelling was recognized and any other spelling fell into the unknown-mode branch, which connects with TLS, accepts invalid certificates and never falls back to plaintext. Now lowercase `preferred` falls back to plaintext when the server offers no TLS, where it used to fail instead of connecting without TLS; lowercase `disabled` connects without TLS, where it used to use TLS; lowercase `verify_ca` and `verify_identity` verify the chain (and the hostname for `verify_identity`), where they used to accept invalid certificates; lowercase `required` is unchanged. The normalization is kept because it is the safer reading for the verifying modes, and the Connection Manager writes the upper-case spellings, so only hand-edited profiles are affected.
- Strict egress TLS (C1', a headless server in strict egress mode, the default; in relaxed mode the profile connects as it is configured): a profile whose connection settings carry `egress_tls = "true"` only connects with `VERIFY_IDENTITY`; every other mode — including the ones that accept invalid certificates (`PREFERRED`, `REQUIRED`, unknown values), `DISABLED` and `VERIFY_CA` — refuses before any connection attempt with an error naming the mode and the host, on the form path and the tunnel path alike. Through a listener-based SSH tunnel (the desktop's) even `VERIFY_IDENTITY` is refused with a typed error naming the database host, because the client would verify the tunnel's loopback listener instead of the database host (see Limitations); there only the bastion-loopback exception connects. Over a provided stream (next item) `VERIFY_IDENTITY` is accepted, because it verifies the real host. A URI profile is refused outright, because a mysql URI cannot carry TLS settings in this driver. The single exception is the bastion loopback: with `egress_tunnel_loopback = "true"` set, an SSH-tunneled profile whose database target is the bastion's own loopback (`127.0.0.1`, `::1` or `localhost`) honors its configured mode, because no unencrypted network hop remains after the SSH channel. The flags are booleans: `true` or `false` in any case, and any other value refuses the connection with an error naming the key and the value (a hand-edited profile that carried another spelling used to stay non-strict silently, and now refuses on the desktop too). `ssh_host_key_pin = "SHA256:<fingerprint>"` optionally pins the bastion's host key: the SSH tunnel then connects only to a bastion that presents exactly that key (an unknown host with a matching pin is recorded as an explicit decision, any other key refuses), a malformed pin refuses the connection naming the key, and without it the recorded host keys decide, as on the desktop. The keys are re-exported as `STRICT_EGRESS_TLS_SETTING`, `TUNNEL_LOOPBACK_EXCEPTION_SETTING` and `SSH_HOST_KEY_PIN_SETTING`; the desktop connection form never sets them, so a profile that does not carry them keeps the desktop default.
- Provided-stream transport (`DriverCapabilities::PROVIDED_STREAM`, `DbDriver::connect_with_transport`): each session the driver holds (the catalog one, the query one, and the one a `KILL QUERY` is sent on) asks the connection's `StreamDialer` for a stream to the real host and port, so the headless daemon reaches the database through a proxy or an SSH tunnel without any local listener. The session options still name the real host, so `VERIFY_IDENTITY` verifies the certificate against the database and not against the hop, which is why strict egress accepts it here. `PREFERRED` still falls back to clear text only when the TLS negotiation itself failed. The headless daemon removes `egress_tunnel_loopback` from MySQL and MariaDB profiles, so the bastion-loopback exception never applies there. MySQL and MariaDB share this support.
- Connect time limits: by default a connect fails after 30 s without a TCP connection, or after 30 s of silence on any read while the session is set up (the read limit applies on Unix only and is lifted once connected, so long queries are not cut). They do not cover DNS, opening an SSH tunnel or dialing a provided stream. On a connection the driver dials itself, TCP keepalive (60 s idle; on Linux and macOS also a 15 s interval and 4 probes) drops a server that vanishes later; it cannot see past an SSH tunnel or proxy, and provided streams get none. A URI can set its own TCP connect timeout and keepalive.
- Supports query cancellation through a dedicated cancel path (`KILL QUERY` flow).
- Includes SQL/code generation for CRUD, indexes, foreign keys, and table DDL operations.
- Routine discovery: lists stored procedures and user-defined functions from `information_schema.ROUTINES` including parameter types and return type hints (Functions only).
- Routine definition: retrieves the full `CREATE FUNCTION` or `CREATE PROCEDURE` body via `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE` (read-only; definition is not editable or executable in the viewer).
- Multi-statement scripts (several `;`-separated statements) are split and executed statement by statement, each through the typed prepared path, returning one result set per statement. A statement the server refuses to prepare, such as `START TRANSACTION` or `BEGIN` on MySQL, runs through the text protocol instead. An explicit row limit retains at most N rows total across script and server result sets, flagging actual omitted rows even when N is zero; later mutations still complete and errors propagate.
- Data-transfer engine: native multi-row `INSERT` bulk-load (`BULK_INSERT`), driver-native `CREATE TABLE` DDL from a source table's columns, `TRUNCATE TABLE` support, and a referential-integrity toggle (`SET FOREIGN_KEY_CHECKS`) for FK-safe migrations. Both MySQL and MariaDB share this support. A SQL export leaves out the stored and virtual generated columns (`GENERATED ALWAYS AS (...) STORED|VIRTUAL`, read from `information_schema.COLUMNS.EXTRA` through `Connection::generated_columns`) so the server computes them again on replay; expression defaults (`DEFAULT_GENERATED`) accept explicit values and are kept.
- Declared tables: when the table editor supplies complete creation metadata (identity, primary-key order, no blockers), `CREATE TABLE` is rendered from the declared columns (`AUTO_INCREMENT`, type and default validation naming the column) instead of `SHOW CREATE TABLE`, because the table does not exist yet. Without metadata, "Generate SQL", schema diff and transfer still copy the live definition with `SHOW CREATE TABLE`.
- Row inserts and updates accept SQL expressions (`NOW()`, `UUID()`, `DEFAULT`) in a cell, written verbatim instead of as a quoted literal.
- Sends the `program_name` connection attribute as `dbflux/<version>`, visible in `performance_schema.session_connect_attrs`.
- Write-privilege probe: after connecting, checks `@@read_only`/`@@super_read_only` and `SHOW GRANTS` for the current user to detect a read-only replica or a role without `INSERT`/`UPDATE`/`DELETE` grants, tightening the resolved mutation policy to read-only when the server would reject writes anyway (side-effect free; falls back to `@@read_only` alone on MariaDB, which has no `@@super_read_only`).
- Column rename through the schema diff: `ALTER TABLE ... RENAME COLUMN ... TO ...` (`CodeGenerator::generate_rename_column`), classified as `Admin`. Requires MySQL 8.0+ or MariaDB 10.5.2+.
- Constraint changes through the schema diff: add or drop a primary key, unique constraint or check constraint (`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`, `generate_add_unique`, `generate_drop_unique`, `generate_add_check`, `generate_drop_check`) next to foreign key add and drop. A modified foreign key or constraint is applied as a drop followed by an add. `DROP PRIMARY KEY` takes no name; a unique constraint is dropped with `DROP INDEX`. Check constraints need MySQL 8.0.16+ to add and 8.0.19+ to drop (`DROP CONSTRAINT`), or MariaDB 10.2.1+; an older server returns its own error. A unique constraint's backing index is reported once, as the constraint.
- Batched primary-key row lookup (`fetch_rows_by_pks`): one `WHERE pk IN (...)` statement per chunk of at most 100 values, with an optional column projection; used to resolve foreign-key labels in the data grid.

### Instance Metrics

Exposes a curated set of live server metrics sourced from `SHOW GLOBAL STATUS`:

- `mysql.threads_connected` — current open connections
- `mysql.threads_running` — currently executing queries
- `mysql.queries_per_sec` — queries per second (cumulative counter)
- `mysql.innodb_buffer_pool_hit_ratio` — InnoDB buffer pool read efficiency
- `mysql.innodb_rows_read` — rows read from InnoDB storage engine
- `mysql.innodb_rows_inserted` — rows inserted into InnoDB
- `mysql.innodb_rows_updated` — rows updated in InnoDB
- `mysql.innodb_rows_deleted` — rows deleted from InnoDB
- `mysql.slow_queries` — cumulative slow query count
- `mysql.table_locks_waited` — table-level lock contention counter
- `mysql.bytes_sent` — network bytes sent

Each metric is returned as a single `(timestamp_ms, value)` row for live charting.

### Instance Inspector

Exposes tabular snapshots of running server state:

- `mysql.processlist` — active sessions from `information_schema.PROCESSLIST` (user, host, db, command, time, state, info)
- Structured query plan (`Connection::query_plan`): runs `EXPLAIN FORMAT=JSON` on exactly one statement, without `ANALYZE` unless an analyzed plan is requested, so the statement is not executed, and maps the MySQL 8 and MariaDB plan trees (table, access type, key, rows examined or estimated, costs, other attributes) into the driver-agnostic plan model. A query with several statements, or an empty one, is refused before anything is sent.
- Analyzed plans (`QueryPlanRequest::analyzed`, `supports_explain_analyze`): MariaDB runs `ANALYZE FORMAT=JSON`, which returns the same JSON with `r_rows`, `r_loops` and `r_*_time_ms` actuals and the optimizer time (MariaDB reports times over all loops; the plan keeps them per loop). MySQL 8.0.18+ runs `EXPLAIN ANALYZE`, which only reports actuals in TREE text, so the driver parses the tree lines (`cost`, `rows`, `actual time=startup..total rows=N loops=L`, `never executed`) and keeps the text as the raw plan; MySQL reports no planning time. Only a statement the shared classifier marks `Read` or `Metadata` is accepted, a write is refused before anything is sent, and the statement runs in `START TRANSACTION READ ONLY` and is rolled back, so the server also refuses a write the classifier missed, such as a stored function that inserts, except into `TEMPORARY` tables, which a read-only transaction still allows (the transaction is rolled back afterward, but a rollback cannot undo writes to a non-transactional temporary table such as a MyISAM one).

## Limitations

- Strict egress TLS through a listener-based SSH tunnel (the desktop's, which hands the client a loopback address) is refused rather than weakened: the MySQL client derives the TLS server name from the address it dials and the `mysql` crate's `SslOpts` exposes no server-name override, so `VERIFY_IDENTITY` there would verify the tunnel's loopback listener (`127.0.0.1`), not the profile's database hostname. Strict egress refuses that combination with a typed error naming the host, before the tunnel is opened, unless the bastion-loopback exception applies. There is no server-name seam; the provided-stream transport avoids the need for one by connecting the client over a stream to the real host, which is the path the headless daemon uses (see Features). Earlier builds accepted the listener combination and verified the loopback listener.
- Over a provided stream, a connection URI profile is refused (a mysql URI cannot carry TLS settings in this driver; copy the profile as host, port and ssl-mode fields), and so is a profile that still names an SSH tunnel: the caller takes the hop out of the profile first. HTTPS proxies and proxies that require NTLM or Negotiate authentication are refused by the proxy dialer, because the stream a driver receives is a plain connected socket.
- Strict egress TLS still enforces a proxy-redirected profile, but the hostname identity is lost: `redirect_to_tunnel` (dbflux_core) overwrites the profile's host and port with the redirect target while keeping the profile's connection settings, so the strict gate still runs and refuses a weak mode — but `VERIFY_IDENTITY` then verifies the address the redirect dialed (`127.0.0.1`), not the profile's original database hostname, so the server certificate would have to cover that address. Strict egress is enforced on direct, SSH-tunnel and redirected connections alike; only the original hostname's identity check is lost on a redirect.
- Explicit statement timeouts and bounded instance metric/inspector requests are refused before execution; unbounded requests retain compatibility. The retained-row cap does not bound bytes, server work, engine allocation, or elapsed time. Hosted MariaDB was not verified.
- Batched primary-key row lookup sends at most 100 values per query; a larger request runs as several `IN (...)` statements.
- An insert that carries an expression cell, or that makes the server generate an `AUTO_INCREMENT` id, succeeds without returning the stored row: the driver cannot tell which row it wrote, so the grid is not refreshed with the server-side values until it reloads.
- SQL-only driver; it does not expose document or key-value APIs.
- On MariaDB, which has no `information_schema.VIEW_TABLE_USAGE`, the drop-table confirmation finds dependent views by searching view definitions for the `` `database`.`table` `` name, so a view that reaches the table only through another view is not listed.
- MySQL before 8.0.16 does not store `CHECK` constraints, so table details list none there. MariaDB before 10.2.22 (10.3.10 in the 10.3 series) stores them but has no `information_schema.CHECK_CONSTRAINTS`, so table details list its check constraints without their clause.
- `DECIMAL` columns are reported as `ColumnKind::Float`, since there is no decimal column kind: charts and other users of the column kind treat them as floating-point numbers, while the values themselves stay exact.

- Instance metrics return a single data point per call (current snapshot from `SHOW GLOBAL STATUS`), not a historical time series. Cumulative counters (e.g. `mysql.bytes_sent`) grow monotonically — interpret them as deltas between samples rather than absolute rates.

- The `performance_schema` availability probe runs once at catalog construction time. When `performance_schema` is absent, performance-schema-specific metrics are omitted from `list_metrics()`. The static metric set (`SHOW GLOBAL STATUS` based) is always available.

- A multi-statement script runs each statement sequentially rather than as one atomic server-side batch; statement splitting is text-based and may missplit stored-program bodies that embed `;` (e.g. `CREATE PROCEDURE ... BEGIN ... END`).
- Cancellation depends on server permissions and connection state when `KILL QUERY` is issued.
- Code generation is scoped to supported MySQL/MariaDB constructs; unsupported generator IDs return `NotSupported`.
- Routine listing covers only FUNCTION and PROCEDURE types. MySQL aggregate functions (registered via `CREATE AGGREGATE FUNCTION` UDF plugin) and window functions are not surfaced in `information_schema.ROUTINES` and are therefore not listed.
- `SHOW CREATE FUNCTION`/`SHOW CREATE PROCEDURE` requires the `SHOW_ROUTINE` privilege (MySQL 8.0+) or ownership of the routine; without sufficient privileges the definition column returns `NULL` and the viewer displays a notice instead of the source.
- Analyzed plans run the statement, and need MySQL 8.0.18 or later (MySQL 5.7 answers with a syntax error). A read-only transaction does not stop side effects such as `GET_LOCK` or `TEMPORARY` tables. MariaDB's `ANALYZE FORMAT=JSON` is accepted in a read-only request; `ANALYZE TABLE` is not.
- Read-only enforcement: a request DBFlux runs unattended as a read (MCP `execute_script` scripts classified `Read` or `Metadata`, editor auto-refresh) runs in `START TRANSACTION READ ONLY` and is rolled back. It may only contain `SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXPLAIN`, `TABLE` and `VALUES` statements without executable comments (`/*! */`, `/*M! */`) or the word `INTO`, and it is refused unless the server proves that no transaction is open and the session may not hold `LOCK TABLES` locks. MySQL then rejects data modification in the session, except on `TEMPORARY` tables, which a read-only transaction may still change, and it does not stop functions with external effects such as `GET_LOCK` or user-defined functions; least-privilege database credentials remain the real boundary.

## DDL Capabilities

### Non-Transactional DDL

**CRITICAL**: MySQL DDL operations are **NOT transactional** — they cannot be rolled back:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- DDL is committed immediately, ROLLBACK has no effect!
ROLLBACK;  -- Too late, column already added
```

**Exception**: `RENAME TABLE` is atomic (safe to use in transactions).

### ALTER TABLE Behavior

**Table rewrites**:
- Most `ALTER TABLE` operations rewrite the entire table (locks table for duration)
- Use `ALGORITHM=INPLACE` and `LOCK=NONE` for online DDL (MySQL 5.6+):
  ```sql
  ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL, ALGORITHM=INPLACE, LOCK=NONE;
  ```

**Adding columns**:
- Adding column at **end of table**: Fast (metadata-only)
- Adding column in **middle of table**: Table rewrite (locks table)
- Use `AFTER column_name` to control position

**Adding columns with defaults**:
- Table rewrite (locks table)
- Default value is written to all existing rows

**Changing column types**:
- Always requires table rewrite (locks table)
- Data conversion happens during rewrite

**Dropping columns**:
- Table rewrite (locks table)
- Data is immediately deleted

**Renaming columns**:
- Table rewrite (locks table)
- May break views, triggers, and application code

### Index Operations

**CREATE INDEX**:
- Locks table for writes (reads allowed)
- Use `ALGORITHM=INPLACE, LOCK=NONE` for online index creation:
  ```sql
  CREATE INDEX idx_users_email ON users(email) ALGORITHM=INPLACE, LOCK=NONE;
  ```

**DROP INDEX**:
- Locks table for writes (reads allowed)
- Use `ALGORITHM=INPLACE, LOCK=NONE` for online index removal

### Constraints

**Foreign keys**:
- Adding foreign keys scans both tables (locks both)
- Use `ALGORITHM=INPLACE, LOCK=NONE` when possible

**UNIQUE constraints**:
- Requires index creation (locks table)

**CHECK constraints** (MySQL 8.0.16+):
- Metadata-only (fast)
- Validated on INSERT/UPDATE only

### Online DDL (MySQL 5.6+)

**ALGORITHM options**:
- `INPLACE` — Modify table in place (no copy)
- `COPY` — Create new table and copy rows (default for old MySQL versions)
- `INSTANT` — Metadata-only (MySQL 8.0+, limited operations)

**LOCK options**:
- `NONE` — Allow concurrent reads and writes
- `SHARED` — Allow reads, block writes
- `EXCLUSIVE` — Block reads and writes

**Example**:
```sql
ALTER TABLE users 
  ADD COLUMN phone VARCHAR(20) NULL,
  ALGORITHM=INPLACE,
  LOCK=NONE;
```

### Known Limitations

- DDL not transactional (cannot rollback)
- Most `ALTER TABLE` ops rewrite entire table (locks table)
- Adding column in middle of table requires rewrite
- Online DDL support varies by MySQL version
- Use `pt-online-schema-change` (Percona Toolkit) for zero-downtime DDL on large tables

### Best Practices

1. **Test on a copy first** — DDL cannot be rolled back
2. **Use online DDL** — Add `ALGORITHM=INPLACE, LOCK=NONE` when supported
3. **Schedule maintenance windows** — Run DDL during low-traffic periods
4. **Monitor table size** — Large tables take longer to rewrite
5. **Use pt-online-schema-change** — For zero-downtime DDL on production tables
