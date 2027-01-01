# PostgreSQL

Advanced open-source relational database.

## At a glance

- **Category** — Relational
- **Query language** — SQL
- **Default port** — 5432
- **URI scheme** — `postgresql`

## Features

- Connect time limit: a connect (TCP, TLS and login) fails after 30 s, or the URI's `connect_timeout` (`0` removes the limit), multiplied by the number of host addresses. The addresses share that total, so a server that accepts TCP and then stays silent can use it up. The `search_path` query that follows login has its own limit. Opening an SSH tunnel and dialing a provided stream are not covered. On a direct connection TCP keepalive then detects a vanished server in about 2 minutes unless the URI sets its own values; it cannot do so through an SSH tunnel or a provided stream.
- Amazon RDS IAM authentication generates a fresh AWS SDK token for each connection.
- PostgreSQL relational driver with SQL query execution and schema discovery.
- Native console (`NATIVE_CONSOLE`): tables dock a console, and a database's sidebar menu opens one in its own tab, that runs one SQL statement line at a time through `Connection::execute` with the editor's validation, dangerous-query confirmation, audit rows and query history. The driver enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), so console commands carry the editor row limit.
- Supports schemas, tables, views, indexes, foreign keys, check constraints, unique constraints, and custom types.
- Exposes stored routines (functions, procedures, aggregates, window functions) in the schema tree with read-only definition viewer.
- Supports authentication, SSL, SSH tunneling, and URI/manual connection modes. As in libpq, `verify-ca` validates the certificate chain only and `verify-full` also checks the hostname. Through an SSH tunnel, TLS verifies the profile's database hostname, not the loopback listener the socket dials: the connection string carries libpq's `hostaddr` split (the same mechanism the RDS IAM path uses), so `host` keeps supplying the TLS server name and certificate identity while TCP connects to `127.0.0.1:<tunnel port>`.
- Supabase identity (`supabase`, registered next to `postgres` when the `supabase` feature is on, as it is by default): the same implementation under its own metadata, form and driver key (`builtin:supabase`), for a Supabase project. The form defaults to user and database `postgres` on port `5432`, and connects with `sslmode=verify-full`: the certificate chain and the host are verified rather than libpq's `prefer`, which accepts a plaintext fallback. Supabase signs its certificates with its own CA, so download the root certificate from the project's Database Settings and select it in the root certificate field, or name it with `sslrootcert` in a URI; without it the connection fails. A connection URI that declares no `sslmode` is connected with `verify-full` as well; a declared one is kept. Both supported ways in keep one server connection per client connection, so prepared statements, schema selection through `search_path` and every other session feature work: the direct connection (`db.<project-ref>.supabase.co:5432`) and the Supavisor session pooler (`aws-<index>-<region>.pooler.supabase.com:5432`, user `postgres.<project-ref>`). The index varies by project, so copy the host from the project's Connect dialog.
- Strict egress TLS (C1', a headless server in strict egress mode, the default; in relaxed mode the profile connects as it is configured): a profile whose connection settings carry `egress_tls = "true"` only connects with `sslmode=verify-full`; every other mode refuses before any connection attempt with an error naming the mode and the host, on the form path, the tunnel path and the URI path. The flags are booleans: `true` or `false` in any case, and any other value refuses the connection with an error naming the key and the value (a hand-edited profile that carried another spelling used to stay non-strict silently, and now refuses on the desktop too). The gate decides on what the PostgreSQL client will actually run: once the final connection string is built it is parsed with the client's own parser, and the connection refuses unless the client reads the TLS mode the gate granted. A `?` or `@` in a password, or a keyword string in the URI field, can make a gate that splits the text itself read `verify-full` while the client runs `sslmode=disable`; under strict egress the URI field therefore takes only `postgres://` and `postgresql://` URIs, and a libpq keyword string in it is refused. The single exception is the bastion loopback: with `egress_tunnel_loopback = "true"` set, an SSH-tunneled profile whose database target is the bastion's own loopback (`127.0.0.1`, `::1` or `localhost`) honors its configured sslmode, because no unencrypted network hop remains after the SSH channel. `ssh_host_key_pin = "SHA256:<fingerprint>"` optionally pins the bastion's host key: the SSH tunnel then connects only to a bastion that presents exactly that key (an unknown host with a matching pin is recorded as an explicit decision, any other key refuses), a malformed pin refuses the connection naming the key, and without it the recorded host keys decide, as on the desktop. The keys are re-exported as `STRICT_EGRESS_TLS_SETTING`, `TUNNEL_LOOPBACK_EXCEPTION_SETTING` and `SSH_HOST_KEY_PIN_SETTING`; the desktop connection form never sets them, so a profile that does not carry them keeps the desktop default.
- Provided-stream transport (`DriverCapabilities::PROVIDED_STREAM`, `DbDriver::connect_with_transport`): the headless daemon reaches the database through a proxy or an SSH tunnel without any local listener. The driver asks the connection's `StreamDialer` for a connected stream to the real host and port and runs the PostgreSQL protocol over it, TLS included, so the server certificate is verified against the database's own host name (`verify-full`) and the hop only relays bytes; a cancel request opens its own stream through the same hop. It takes the form fields or a URI that names exactly one TCP host, and strict egress applies to it as to a direct connection. The headless daemon removes `egress_tunnel_loopback` from PostgreSQL profiles, so the bastion-loopback exception never applies there.
- TLS certificate files: the Connection Manager's root certificate, client certificate and client key fields, or the libpq URI parameters `sslrootcert`, `sslcert` and `sslkey` (for example `postgresql://user@host/db?sslmode=verify-full&sslrootcert=/path/ca.pem`). With `verify-ca` and `verify-full` the root certificate is added to the trusted roots; the other modes do not validate the chain and ignore it. The client certificate and key are presented for mutual TLS in every mode except `disable`. Files are PEM; the client key must be PKCS#8. A missing, unreadable or invalid file, or a client certificate without its key (or the reverse), fails the connection with an error naming the file, before any connection attempt. With `sslmode=disable` the files are ignored.
- Supports query cancellation through PostgreSQL cancel tokens. A cancel targets the query running when it was requested; a cancel that reaches the driver after that query finished is not sent. PostgreSQL applies a cancel request asynchronously, so a request sent just as the statement ends can still reach the next one.
- Structured query plan (`Connection::query_plan`): runs `EXPLAIN (FORMAT JSON)` on exactly one statement, without `ANALYZE` unless an analyzed plan is requested, so the statement is not executed, and maps the plan tree (operation, relation, index, estimated costs and rows, other attributes) into the driver-agnostic plan model. A query with several statements, or an empty one, is refused before anything is sent.
- Analyzed plans (`QueryPlanRequest::analyzed`, `supports_explain_analyze`): runs `EXPLAIN (ANALYZE, FORMAT JSON)` and maps `Actual Startup Time`, `Actual Total Time`, `Actual Rows`, `Actual Loops`, `Planning Time` and `Execution Time`; engine details such as `Rows Removed by Filter` stay in the node's details. Only a statement the shared classifier marks `Read` or `Metadata` is accepted, a write is refused before anything is sent, and the statement runs in `BEGIN READ ONLY` and is rolled back, so the server also refuses a write the classifier missed, such as a volatile function that inserts, except into `TEMPORARY` tables, which a read-only transaction still allows (the transaction is rolled back afterward).
- Includes PostgreSQL-specific SQL/code generation for CRUD, indexes, reindex, foreign keys, and type operations.
- The schema selected in the editor's context bar resolves unqualified names: before each query that carries one, it is put first on the session `search_path`, ahead of the session's original path, like `USE` on MySQL. It stays on the shared session, so requests on the same connection that select no schema resolve against the last selected one, except that a selection made inside a transaction that is rolled back is undone with it. The session's original path is read when the connection opens. If the schema cannot be selected (for example inside an aborted transaction), a multi-statement script fails without running, while a single statement such as `ROLLBACK` still runs. A `SET search_path` run by the script applies until the next query with a selected schema.
- Multi-statement scripts (several `;`-separated statements) run as a batch via the simple query protocol, returning one result set per statement.
- Server notices and warnings raised by a query (for example `WARNING: there is no transaction in progress` from a bare `COMMIT`, or `RAISE NOTICE`) are returned with its result; a batch attaches them all to the primary result, and a failed query drops them. A query keeps its first 100 notices, followed by one that counts the rest.
- Data-transfer engine: native multi-row `INSERT` bulk-load (`BULK_INSERT`), driver-native `CREATE TABLE` DDL from a source table's columns, `TRUNCATE TABLE` support, and a referential-integrity toggle (`SET session_replication_role`) for FK-safe migrations.
- SQL export: a `GENERATED ALWAYS AS IDENTITY` column is written with `OVERRIDING SYSTEM VALUE`, so the script replays into an empty copy of the table with the original ids (`Connection::identity_columns` reads them from `pg_attribute`). Generated columns (`GENERATED ALWAYS AS (...) STORED`) are left out of the statements so the server computes them again (`Connection::generated_columns`). After a table's last statement the script moves the sequence of every identity (either kind) or serial column past the exported values (the largest for an ascending sequence, the smallest for a descending one) with `setval(pg_get_serial_sequence(...))`, so a default insert after the replay does not reuse an id (`Connection::sequence_columns`, found through `pg_get_serial_sequence`; `QueryGenerator::script_table_sequence_resync`). An unqualified table name is resolved through `search_path` with `to_regclass`.
- Column rename through the schema diff: `ALTER TABLE ... RENAME COLUMN ... TO ...` (`CodeGenerator::generate_rename_column`), classified as `Admin`.
- Constraint changes through the schema diff: add or drop a primary key, unique constraint or check constraint (`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`, `generate_add_unique`, `generate_drop_unique`, `generate_add_check`, `generate_drop_check`) next to foreign key add and drop. A modified foreign key or constraint is applied as a drop followed by an add. Dropping a primary key uses the name of the introspected primary index; without one the change is refused with a reason. Check expressions are validated before they reach the statement, and a unique constraint's backing index is reported once, as the constraint.
- Batched primary-key row lookup (`fetch_rows_by_pks`): one `WHERE pk IN (...)` statement per chunk of at most 100 values, with an optional column projection; used to resolve foreign-key labels in the data grid.
- Displays `pgvector` `vector`, `halfvec`, and `sparsevec` values, including verified one-dimensional arrays, as textual results.
- Finds the rows nearest to a selected row on a table with a `pgvector` `vector` column, by L2 distance, cosine distance or inner product. The query names the distance `nearest_distance` (`dbflux_core::NEAREST_DISTANCE_COLUMN`); the grid shows it first, under the selected row, and shows the inner product itself rather than pgvector's negative product. `halfvec` and `sparsevec` columns do not offer the search.
- A table with a `json` or `jsonb` column offers a Document view next to the grid: each row opens as a document with its JSON values expanded. The tree is read-only; edits go through the grid.
- A TimescaleDB hypertable is read as a time series: its details carry a `Hypertable` storage hint naming the time dimension, and the table opens with a chart over that column next to the rows. On a server without TimescaleDB nothing changes.
- Displays full-text search `tsvector` and `tsquery` values, including one-dimensional arrays, in PostgreSQL's canonical text form.
- Displays `numeric` values, including one-dimensional `numeric[]` arrays, as the exact decimal PostgreSQL stores.
- Displays `infinity` and `-infinity` dates, timestamps, and their one-dimensional arrays as PostgreSQL's own text.
- Reports its client identity to the server as `application_name=dbflux/<version>` unless the connection string already sets `application_name`, in which case the user-supplied value is kept.
- Probes write privilege after connecting: a replica or a read-only transaction mode resolves to read-only regardless of grants, otherwise the authenticated role's `INSERT`/`UPDATE`/`DELETE` privileges on visible base tables decide it; an empty database or a probe failure is inconclusive and leaves the profile's own mutation policy unchanged.
- Connection diagnostics probes (`Connection::diagnose_tls`, `Connection::diagnose_privileges`): read-only checks of the session's TLS state (`pg_stat_ssl`) and of the signed-in role (`current_user`, the write-privilege probe, and `CONNECT` and schema `USAGE` grants).
- Table views (`TableViewFeatures`): a table's Columns view shows planner statistics from `pg_stats` (null share, distinct estimate, histogram bounds as the range, most common values with their shares) and the table's access method, partition key for a partitioned table, when the statistics were last updated (last `ANALYZE` or autoanalyze, or "never"), estimated rows and `pg_table_size`. Reading them reads no table rows. The Data view gets a column picker that names only the chosen columns in the query and keeps the primary key on an editable table. See [Columns and Partitions](../../docs/TABLE_VIEWS.md).

### Instance Metrics

Exposes a curated set of live server metrics sourced from PostgreSQL system views:

- `pg.tps` — transactions per second (from `pg_stat_database`)
- `pg.cache_hit_ratio` — buffer cache hit ratio (from `pg_statio_user_tables`)
- `pg.active_connections` — connections in state `'active'`
- `pg.idle_connections` — connections in state `'idle'`
- `pg.blocks_read` — blocks read from disk (from `pg_statio_user_tables`)
- `pg.stat_statements.mean_exec_ms` — mean execution time per query (requires `pg_stat_statements` extension)

Each metric is returned as a single `(timestamp_ms, value)` row for live charting.

### Instance Inspector

Exposes tabular snapshots of running server state:

- `pg.activity` — current sessions from `pg_stat_activity` (query text, state, wait event, duration)
- `pg.locks` — active locks from `pg_locks` joined with `pg_class`

- Row limits stream results, retain at most the requested count across the whole request, and report for each result set whether it omitted rows; a single statement that returns rows stops reading at the limit (see Limitations), and every other request drains to completion.
- A row-limited multi-statement batch runs statement by statement through the same typed streaming path, under one row budget shared by the whole request. Statements after the budget is exhausted still run, result sets keep the unbounded order (the first is the primary result), and the batch stops at the first failure.
- A row-limited batch keeps the transaction boundaries the same script has when it runs unbounded as one simple query. Statements outside a user transaction run inside a transaction the driver opens and commits, or rolls back on failure, so a failure leaves none of them behind. A `BEGIN` in the script adopts the statements before it and a `COMMIT` or `ROLLBACK` ends it, as PostgreSQL's implicit transaction block does. Inside an open session transaction the statements join it, and a failure leaves it aborted.
- Requested statement timeouts are rejected before execution.
- Reports where the server rejected a statement: a syntax error or an unknown name carries the position of the offending token (`ErrorPosition::Original`, a 1-based character index that the driver converts to a byte offset into the SQL it sent, also inside a script and a row-limited batch), and the editor marks that token. A position inside a query the server generated, such as a PL/pgSQL body (`ErrorPosition::Internal`), is ignored. The editor marks the token only while the text that was sent still matches the editor: an edit before the error returns, or a text change before sending, leaves no mark.

## Limitations

- Supabase transaction mode is not supported. A `supabase` profile on port `6543` (the transaction pooler's port, where statements run on whatever server connection is free and prepared statements and session state break) is refused before any connection attempt, on the form and on every connect path (form, URI and provided stream), with an error naming the direct and session alternatives. Generic `postgres` profiles keep port `6543` like any other port. The URI field also accepts a libpq keyword string (`host=... dbname=...`), but that syntax cannot request `verify-full`: a keyword string that declares no `sslmode` is refused before any connection attempt instead of connecting unverified, and a declared one is kept. A URI whose port or TLS mode cannot be read reliably, for example because of an unencoded `?` in the password, is refused too. The Supabase form offers neither RDS IAM nor an SSH tunnel, and a profile that requests RDS IAM (`dbfluxAuth=rds-iam`) is refused. The headless server and `dbflux-driver-host` serve the identity with the PostgreSQL egress rules, and the daemon refuses a transaction-mode profile in either egress mode.
- An imported connection that asks for RDS IAM (the checkbox, or `dbfluxAuth=rds-iam` in its URI) keeps it only if you allow it in the import preview. Without that permission, a URI with that option is dropped whole.
- Strict egress TLS still enforces a proxy-redirected profile, but the hostname identity is lost: `redirect_to_tunnel` (dbflux_core) overwrites the profile's host and port with the redirect target while keeping the profile's connection settings, so the strict gate still runs and refuses a weak sslmode — but `verify-full` then verifies `127.0.0.1`, the address the redirect dialed, instead of the profile's original database hostname, so a server certificate would have to cover that address. Strict egress is enforced on direct, SSH-tunnel and redirected connections alike; only the original hostname's identity check is lost on a redirect. RDS IAM profiles are the exception: their redirect records only the runtime tunnel port (the driver generates its own password, so `redirect_to_tunnel` leaves the profile's host alone), and the IAM connection verifies the profile's database hostname — loopback is only the dial address (`hostaddr`), so no identity is lost there.

- Over a provided stream, a connection URI that names several hosts or a unix socket is refused (the stream leads to one target), RDS IAM is refused, and so is a profile that still names an SSH tunnel: the caller takes the hop out of the profile first. HTTPS proxies and proxies that require NTLM or Negotiate authentication are refused by the proxy dialer, because the stream a driver receives is a plain connected socket.

- RDS IAM requires AWS build support and TLS with hostname verification. It supports direct connections and AWS SSM tunnels. IAM connections do not send a client certificate or key. Mutual TLS is unavailable, and IAM URIs reject `sslcert` and `sslkey`.
- A row-limited single statement that returns rows stops reading at the limit: it runs in a transaction the driver opens and commits, and fetches one row past the limit through a portal, so the server stops producing rows there and the result is flagged as truncated only when rows remain. An error the statement would raise in a later row is not reported. Mutations with `RETURNING` still complete all effects. `CALL`, statements inside an open transaction, and row-limited batches cap retained rows only, not server work, network traffic, or execution time. To detect an open transaction the driver first runs `SELECT transaction_timestamp() = statement_timestamp()`, which raises no error.
- Row limits on instance metrics and inspectors are rejected before dispatch. Unbounded batches retain their buffered behavior.
- A row-limited batch refuses, before any statement runs, `PREPARE TRANSACTION`, and a `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`, or chained `COMMIT`/`ROLLBACK` that follows statements outside an explicit transaction. PostgreSQL rejects those inside its implicit transaction block, while the transaction the driver opens would accept them.
- Statements that cannot run inside a transaction block, such as `VACUUM` or `CREATE INDEX CONCURRENTLY`, fail inside a row-limited batch with PostgreSQL's own error, as they do in an unbounded batch.
- A row-limited batch is split with the SQL editor's statement splitter, which does not recognise SQL-standard `BEGIN ATOMIC` function bodies. A batch that contains one fails with a syntax error and rolls back instead of running; the same function alone in a request runs normally.
- Batched primary-key row lookup sends at most 100 values per query; a larger request runs as several `IN (...)` statements.


- Unbounded batched (multi-statement) result columns carry no type metadata; values are returned as text and chart auto-detection is disabled for them. Run a single statement to get fully typed columns.

- `pg.stat_statements.mean_exec_ms` is only available when the `pg_stat_statements` extension is installed and loaded. The driver probes for its presence at catalog construction time; when absent the metric is omitted from `list_metrics()`.

- Instance metrics return a single data point per call (current snapshot), not a historical time series. The UI polls at the configured refresh interval to build the live chart.

- SQL-only driver; it does not expose document or key-value APIs.
- A non-NULL single-statement value the driver cannot decode, such as a value of a type it has no decoder for or a date outside the range it can represent, is shown as an unsupported type and flagged in the result; a real `NULL` still shows as `NULL`. Cast the column to `text` to read the server's own text. Instance inspectors log the column and type of such a cell.
- `money` values are shown as an unsupported type: the wire format carries an integer amount whose decimal scale comes from the server's `lc_monetary` setting, which the client cannot see. Cast the column to `numeric` or `text` to read it.
- Analyzed plans run the statement: a `SELECT` costs what it costs, and side effects a read-only transaction does not stop (`TEMPORARY` tables, `dblink_exec`, `pg_terminate_backend`, advisory locks) still happen. An analyzed plan is refused inside an open transaction, like any read-only request.
- Routine definitions for aggregate and window functions are synthesized from catalog metadata because `pg_get_functiondef` does not support them.
- Routine editing and execution are not supported; the routine viewer is read-only.
- Cancellation is best effort and depends on server/session state at cancellation time.
- A cancel targets the whole request, not one statement: in a row-limited run of several statements, a cancel requested during one statement can stop a later statement of the same run.
- Code generation targets supported PostgreSQL constructs only; unsupported generator IDs return `NotSupported`.
- Read-only enforcement: a request DBFlux runs unattended as a read (MCP `execute_script` scripts classified `Read` or `Metadata`, editor auto-refresh) runs in `BEGIN READ ONLY` and is rolled back, and is refused inside an open transaction. PostgreSQL then rejects data modification in the session, except on `TEMPORARY` tables, which a read-only transaction may still change, and it does not stop functions with external effects such as `dblink_exec`, `COPY ... TO PROGRAM`, `lo_export`, `pg_terminate_backend` or advisory locks; least-privilege database credentials remain the real boundary. To detect an open transaction, the driver first runs a `SAVEPOINT` probe, which fails with SQLSTATE `25P01` (no active transaction) outside a transaction, so the server logs one `ERROR` for every read-only request that runs outside a transaction, including each editor auto-refresh tick.
- The Columns view shows planner estimates, as fresh as the last `ANALYZE`. A column the planner has no statistics for shows every fact as unknown. It has no per-column sizes or codecs, no partitions view, no read estimate and no row profile.

## DDL Capabilities

### Transactional DDL

PostgreSQL supports **transactional DDL** — all DDL operations (except `CREATE INDEX CONCURRENTLY`) can be wrapped in transactions and rolled back:

```sql
BEGIN;
ALTER TABLE users ADD COLUMN phone VARCHAR(20) NULL;
-- Test the change
ROLLBACK;  -- Safe to rollback if something goes wrong
```

**Exception**: `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY` cannot run inside a transaction.

### ALTER TABLE Behavior

**Adding columns with defaults (PostgreSQL 11+)**:
- Fast (metadata-only operation)
- No table rewrite required
- Does not lock table for reads/writes

**Adding columns without defaults**:
- Fast (no rewrite)
- Existing rows get `NULL` for new column

**Changing column types**:
- May require table rewrite (locks table)
- Use `USING` clause for custom conversion: `ALTER COLUMN age TYPE integer USING age::integer`

**Dropping columns**:
- Fast (marks column as dropped, no rewrite)
- Data is not immediately reclaimed (use `VACUUM FULL` if needed)

**Renaming columns**:
- Fast (metadata-only)
- May break views, triggers, and application code

### Index Operations

**CREATE INDEX**:
- Locks table for writes (reads allowed)
- Use `CONCURRENTLY` for zero-downtime index creation:
  ```sql
  CREATE INDEX CONCURRENTLY idx_users_email ON users(email);
  ```

**DROP INDEX**:
- Locks table for writes (reads allowed)
- Use `CONCURRENTLY` for zero-downtime index removal:
  ```sql
  DROP INDEX CONCURRENTLY idx_users_email;
  ```

**REINDEX**:
- Locks table for reads and writes
- Use `CONCURRENTLY` (PostgreSQL 12+) for zero-downtime reindex

### Constraints

**Adding constraints**:
- `CHECK` and `UNIQUE` constraints scan table (may take time on large tables)
- Use `NOT VALID` to defer validation:
  ```sql
  ALTER TABLE users ADD CONSTRAINT age_check CHECK (age >= 0) NOT VALID;
  -- Later, validate without locking:
  ALTER TABLE users VALIDATE CONSTRAINT age_check;
  ```

**Foreign keys**:
- Adding foreign keys scans both tables
- Use `NOT VALID` + `VALIDATE CONSTRAINT` for zero-downtime FK creation

### Custom Types

**CREATE TYPE (enum)**:
- Fast (metadata-only)
- Use `ALTER TYPE ... ADD VALUE` to add enum values:
  ```sql
  ALTER TYPE status_enum ADD VALUE 'archived';
  ```
  **Note**: Cannot be rolled back inside a transaction (committed immediately)

**DROP TYPE**:
- Fails if type is in use by tables
- Must drop dependent columns first

### Known Limitations

- `CREATE INDEX CONCURRENTLY` requires exclusive lock momentarily (may block on high-traffic tables)
- `ALTER TYPE ADD VALUE` cannot be rolled back
- Dropping columns does not reclaim disk space immediately (requires `VACUUM FULL`)
