# SQL Server

Microsoft SQL Server relational database.

## At a glance

- **Category** — Relational
- **Query language** — T-SQL
- **Default port** — 1433
- **URI scheme** — `sqlserver`

Microsoft SQL Server driver for DBFlux, built on the
[`tiberius`](https://crates.io/crates/tiberius) TDS client.

## Features

- SQL Server / Azure SQL relational driver with SQL query execution and schema
  discovery.
- Structured query plans (`Connection::query_plan`): the estimated plan comes from `SET SHOWPLAN_XML`, so the statement is compiled and never run, and is returned as an operator tree with costs, row estimates, index usage and warnings. `SHOWPLAN_XML` is session state, so it is switched on and off while the connection is held, and a session that cannot be switched back is replaced.
- Native console (`NATIVE_CONSOLE`): tables dock a console, and a database's sidebar menu opens one in its own tab, that runs one SQL statement line at a time through `Connection::execute` with the editor's validation, dangerous-query confirmation, audit rows and query history. The driver enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), so console commands carry the editor row limit.
- Authentication via SQL Server logins (username + password); URI mode accepts
  ADO, JDBC, and `sqlserver://user:pass@host:port/db` connection strings.
  An ADO or JDBC string without an `Encrypt` key connects with encryption
  `off`; set `Encrypt=true` to encrypt the session.
- `sql_variant` columns decode to the value of each row's base type: an `int`
  shows as an integer, an `nvarchar` as text, a `NULL` as null.
- Reports `Application Name` as `dbflux/<version>` unless the connection
  string or URI already sets one, in which case the user-supplied value
  always wins; the `sqlserver://`/`mssql://` URL scheme accepts an
  `applicationname` query parameter for this.
- TLS encryption modes (`off`, `on`, `required`) via tiberius
  `EncryptionLevel`. The form exposes a single **SSL Mode** dropdown;
  the `TrustServerCertificate` flag is derived automatically:
  - `off` — no encryption (login packet still encrypted by TDS).
  - `on` — encrypted, accepts self-signed certs. Best for local/dev
    SQL Server with its auto-generated cert.
  - `required` — encrypted, validates the cert chain. Use against
    servers with a real CA-signed cert (Azure SQL, etc.). Selecting
    `required` reveals the **CA certificate** path; when set, the chain
    is validated against that CA (tiberius `trust_cert_ca`), so servers
    signed by a private or corporate CA connect without trusting every
    certificate; the CA is trusted alongside the system trust store. Left
    empty, only the system trust store is used. The `on`
    mode ignores the path.
  In URI mode, `?trust=true|false` explicitly overrides the derived
  value if you need an unusual combination (e.g. `?encrypt=required&trust=true`).
- Optional SQL Server named instances (`SQLEXPRESS`, `MSSQLSERVER2019`,
  etc.) resolved at connect time by querying SQL Browser on UDP 1434
  (enabled via tiberius's `sql-browser-tokio` feature). The form's
  Instance field, the SSMS-style `host\instance` form in URI mode, and
  the `?instance=` URI query parameter all set the same `instance_name`
  on the tiberius config.
- Column rename through the schema diff: `EXEC sp_rename N'[schema].[table].[column]', N'new_name', N'COLUMN'` (`CodeGenerator::generate_rename_column`), classified as `Admin`. Each part of the object name is bracket-quoted and the literals are escaped.
- Constraint changes through the schema diff: add or drop a primary key, unique constraint, check constraint and foreign key (`CodeGenerator::generate_add_primary_key`, `generate_drop_primary_key`, `generate_add_unique`, `generate_drop_unique`, `generate_add_check`, `generate_drop_check`, `generate_add_foreign_key`, `generate_drop_foreign_key`). A modified foreign key or constraint is applied as a drop followed by an add. Dropping a primary key uses the name of the introspected primary index; without one the change is refused with a reason. A new primary key is created unnamed, so SQL Server names it.
- SSH tunnel support for connecting through bastion hosts (named instance
  lookup is not available through a TCP-only tunnel).
- Per-tab database switching via `USE [database]`; session state (SET options,
  temp tables, transactions) persists across `execute()` calls on the same
  connection.
- Multi-result-set batches: when a batch produces several result sets (e.g.
  `SELECT 1; SELECT 2;` or a stored procedure with multiple `SELECT`s), the
  driver returns the **last** non-empty set as the primary `QueryResult`
  (preserving the historical "last statement wins" UX) and attaches every
  earlier non-empty set to `QueryResult.additional_results` in batch order.
  Pure preparation batches (`SET LOCK_TIMEOUT 5000`) still surface as a
  single empty primary. Callers that want to walk every set use
  `QueryResult::iter_result_sets()`.
- Bounded execution: a requested row limit (`QueryRequest::limit`) is
  enforced during collection — the tiberius stream is read lazily and only
  the requested rows are retained and converted. One remaining-row budget is
  shared across the whole execute request: every server result set of the
  batch draws from the same budget in actual stream order (the limit is a
  total, not a per-set cap), and each set is drained to completion, so a
  mutation's effects finish fully, later statements still execute once the
  budget is exhausted, late errors propagate instead of being discarded, and
  each set reports `rows_truncated` only when it actually omitted a row. The
  primary result remains the last set. A limit of `0` retains zero rows but
  still executes and drains everything; requests without a limit keep the
  previous uncapped behavior.
- Rejects, before any execution and without clearing a pending cancellation,
  requests it cannot bound safely: a requested statement timeout, and a
  row-limited request aimed at the driver's instance metrics or inspectors.
- Data-transfer engine: native multi-row `INSERT` bulk-load (`BULK_INSERT`,
  capped at 1000 rows per statement per T-SQL's `VALUES` row limit, exposed
  via `DriverLimits::max_bulk_insert_rows`) and driver-native `CREATE TABLE`
  DDL from a source table's columns (`TRUNCATE_TABLE` is also supported).
- SQL export: a table with an `IDENTITY` column is wrapped in `SET IDENTITY_INSERT [schema].[table] ON;` and `OFF;`, so the script replays into an empty copy of the table with the original ids (`Connection::identity_columns` reads them from `sys.columns`). Computed columns, `rowversion` (`timestamp`) columns and the `GENERATED ALWAYS AS ROW START/END` period columns of a temporal table (`sys.columns.generated_always_type`, SQL Server 2016+) are left out of the statements so the server computes them again (`Connection::generated_columns`). For an unqualified table name the lookups resolve the table with `OBJECT_ID`, as the server does.
- Batched primary-key row lookup (`fetch_rows_by_pks`): one
  `WHERE pk IN (...)` statement per chunk of at most 100 values, with an
  optional column projection; used to resolve foreign-key labels in the data
  grid.
- Write-privilege probe: after connecting, checks `DATABASEPROPERTYEX(DB_NAME(), 'Updateability')` for a read-only database (e.g. an Always On readable secondary) and, otherwise, whether the login holds `INSERT`/`UPDATE`/`DELETE` on any visible non-system base table via `HAS_PERMS_BY_NAME`, tightening the resolved mutation policy to read-only when the server would reject writes anyway (side-effect free; an empty database is inconclusive and leaves the policy unchanged).
- Headless daemon, strict egress (C1'): a profile whose connection settings carry `egress_tls = "true"` (the daemon sets it on every SQL Server profile it serves in strict egress mode, the default; in relaxed mode the profile connects as it is configured) connects only with encryption required and the server certificate and host name verified: `ssl_mode = required` without `trust_server_certificate`, and a custom root CA is allowed. Everything else is refused with a message that names the setting before anything is dialled: `off`, `disabled`, `on` and any other spelling of the mode, a profile that still trusts the certificate, a `sqlserver://`/`mssql://` URL whose `encrypt` is not `required`/`strict` (an absent `encrypt` is `on`) or that sets `trust=true`, and an ADO.NET or JDBC string, whose `Encrypt` and `TrustServerCertificate` the driver cannot read back from the parsed configuration. A URI profile stores `on` and trust in its own fields, so the gate reads the URL itself. There is no bastion-loopback exception for SQL Server.
- Headless daemon, provided streams (C6): the driver advertises `PROVIDED_STREAM` and implements `DbDriver::connect_with_transport`. Through a proxy or an SSH tunnel the daemon hands it a connected stream and the session runs over it with tiberius configured for the real host name, so the certificate is verified against the database and the ClientHello carries it as the server name, with no listener on a local port. A reconnect and the `KILL <spid>` connection that cancels a statement ask the same dialer for their own streams. `ssh_host_key_pin` (`SHA256:<base64>`) pins the bastion's host key for a tunnel the driver opens itself.

### Instance Metrics

Exposes a curated set of live server metrics sourced from `sys.dm_os_performance_counters`:

- `mssql.batch_requests_per_sec` — T-SQL batch requests per second
- `mssql.compilations_per_sec` — SQL compilations per second
- `mssql.recompilations_per_sec` — SQL re-compilations per second
- `mssql.user_connections` — current open user connections
- `mssql.lock_waits_per_sec` — lock waits per second (`_Total` instance)
- `mssql.page_reads_per_sec` — buffer pool page reads per second
- `mssql.page_writes_per_sec` — buffer pool page writes per second
- `mssql.buffer_cache_hit_ratio` — buffer cache hit ratio (percent)
- `mssql.server_memory_kb` — total server memory in KB

Each metric is returned as a single `(timestamp_ms, value)` row for live charting.

Requires the `VIEW SERVER STATE` server permission. Without it, `list_metrics()` returns an empty list and a warning is logged. The driver probes this permission once at catalog construction time.

### Instance Inspector

Exposes tabular snapshots of running server state:

- `mssql.active_sessions` — user sessions from `sys.dm_exec_sessions` joined with `sys.dm_exec_requests` (session id, login name, host name, program name, status, CPU time, memory usage, command, request status, wait type, wait time, blocking session id)

Requires the `VIEW SERVER STATE` permission.

### Query cancellation

- Cancellation is implemented as `KILL <spid>` issued from a fresh
  side-channel connection. tiberius does not currently expose the TDS
  Attention primitive that SSMS uses, so the next best option is to ask
  the server to terminate the session running the query.
- At connect time the driver captures `@@SPID` and caches a clone of the
  tiberius `Config` (with the login already baked in). The cancel handle
  opens a second connection on demand, runs `KILL <spid>`, and marks the
  primary connection as poisoned.
- After cancellation, `cleanup_after_cancel()` rebuilds the primary tiberius
  client, captures the new SPID, and re-issues the previous `USE [db]` so
  the next query runs in the same database. From the UI's perspective the
  connection stays connected; only the underlying session id changes.
- Errors raised on the killed session (codes 596 / 233 / 6005) are
  translated to `DbError::Cancelled` so the UI shows "query cancelled"
  rather than a transport-level failure.
- The session owner can `KILL` its own SPID on modern SQL Server without
  the `ALTER ANY CONNECTION` permission. On older or restricted logins,
  the KILL itself may fail with a permission error; the driver surfaces
  that to the user.

### Dropped sessions

- Each session's socket has TCP keepalive enabled (first probe after 60
  seconds idle), so NAT gateways, firewalls and load balancers that drop
  silent connections keep the session open.
- When the server or the network drops the session anyway, the next call
  fails with an I/O error (broken pipe, connection reset or unexpected end
  of file). The driver drops the dead client and marks the connection for
  reconnection, the same way it does after a cancel.
- Metadata reads (databases, tables, views, table and view details, schema
  types, indexes, foreign keys and routines) open a new session, restore the
  active database and retry once, so opening a table after an idle period
  works without reconnecting by hand.
- Row edits (insert, update, delete), browsing, counting and the row and
  dependency lookups open the new session before they run, so they work
  without reconnecting by hand once a previous call has detected the drop.
  If nothing detected it yet, the first operation fails and is not replayed;
  a failed write is never replayed. Recovery is serialized, so concurrent callers share one new
  session instead of each replacing the other's. A server error that reports
  a killed session (596, 233, 6005) is treated the same way as a dropped
  socket.
- A query batch is never retried, because the server may already have run
  it. Its error is shown, and the next query or ping opens a new session.

### Schema discovery

- Databases (`sys.databases`, hides system DBs).
- Tables and views per database (`sys.tables`, `sys.views`).
- Per-table columns + primary key flag, indexes, foreign keys.
- Per-table constraints: CHECK constraints (with their definition) and
  UNIQUE constraints (via `sys.indexes.is_unique_constraint`).
- Whole-schema indexes and foreign keys for the schema browser sidebar.
- User-defined types (`sys.types where is_user_defined = 1`) classified as
  `Domain` (alias types) or `Composite` (table types).
- `view_details()` verifies the view exists in the requested database.
- **Routines:** stored procedures (`P`), scalar functions (`FN`), inline
  table-valued functions (`IF`), multi-statement table-valued functions (`TF`),
  and CLR aggregates (`AF`) are listed per schema via `sys.objects`. Source
  definitions are fetched with `OBJECT_DEFINITION(object_id)`.

### Faithful CREATE TABLE (schema diff)

- Column introspection reports **exact type dimensions**: `nvarchar`/`nchar`
  lengths in characters (UTF-16 bytes halved, `-1` rendered as `MAX`),
  `varchar`/`char`/`binary`/`varbinary` byte lengths, `decimal`/`numeric`
  precision and scale, `datetime2`/`datetimeoffset`/`time` scale, and
  `float(n)` precision. Identity is deliberately **not** part of `type_name` —
  it travels in structured creation metadata.
- `table_creation_metadata()` reports the identity seed and increment as
  **exact server-converted text** (a `numeric(38,0)` identity value can exceed
  any 64-bit integer), the primary-key columns in declared key order, a
  completeness report naming anything unobservable, and blockers for creation
  semantics the generator cannot express.
- `generate_code_with_creation_metadata("create_table", …)` renders a faithful
  `CREATE TABLE` from **reference-side** metadata: bracket-escaped identifiers,
  exact identity text, column nullability and defaults, and a primary key in
  declared order. It refuses (named `NotSupported`) when no metadata is
  supplied — old snapshots must be recaptured as deep snapshots — or when the
  metadata is incomplete or carries blockers. The legacy
  `generate_code("create_table")` seam refuses by design: it cannot carry
  reference metadata. For **schema-diff whole-table regeneration**, support
  depends entirely on the metadata-aware `generate_code_with_creation_metadata`
  code path, and that is the path `DdlCapabilities::supports_create_table`
  describes for this operation; structured DDL support otherwise exists as
  usual, while the legacy `generate_code("create_table")` seam refuses
  whenever reference metadata is missing.
- Used by the schema-diff document when a table exists on the reference side
  and is created on the target; the target connection generates, the reference
  connection only supplies metadata.

### CRUD with OUTPUT

- INSERT/UPDATE/DELETE on a row use SQL Server's `OUTPUT INSERTED.*` /
  `OUTPUT DELETED.*` clause so the post-mutation row data is returned to the
  caller (`CrudResult::success(row)`), the same way the Postgres driver uses
  `RETURNING *`.
- `MutationCapabilities::supports_returning` is `true`.
- Row identity must be a composite primary key (the only `RecordIdentity`
  variant that makes sense for a relational driver).

### Query planning

- `explain()` runs the query under `SET SHOWPLAN_XML ON` and returns the
  query plan as XML. The driver always runs `SET SHOWPLAN_XML OFF` afterward
  so session state does not leak.
- `version_query()` returns `SELECT @@VERSION`.

### Dialect

- `[bracket]` identifier quoting with `]` escaping.
- `N'…'` Unicode string literals; `0x…` (uppercase) binary literals;
  `1`/`0` for boolean (`BIT`) values.
- `OFFSET … ROWS FETCH NEXT … ROWS ONLY` pagination (with a fallback
  `ORDER BY (SELECT NULL)` so OFFSET-without-ORDER-BY queries do not error
  out and no column is sorted).
- `SELECT TOP N` is not used; OFFSET/FETCH is the canonical pagination form.
- `UPSERT` is intentionally not generated; SQL Server's `MERGE` has known
  bugs and should be written by hand.

### Error reporting

- Tiberius `Server` token errors surface their numeric code, severity state,
  and source line through `FormattedError`.
- Common MSSQL error numbers are mapped to semantic `DbError` variants
  rather than the generic `QueryFailed`:

  | Code(s)                                       | DbError variant         |
  | --------------------------------------------- | ----------------------- |
  | 4060, 18450, 18452, 18456, 18486, 18487, 18488 | `AuthFailed`            |
  | 229, 230, 262, 297, 916                       | `PermissionDenied`      |
  | 207, 208, 2812, 4902                          | `ObjectNotFound`        |
  | 245, 334, 515, 547, 2601, 2627, 8152          | `ConstraintViolation`   |
  | 102, 156, 8180                                | `SyntaxError`           |

- Constraint-violation messages are parsed to populate `ErrorLocation`
  (schema, table, column, constraint name) so the UI can highlight the
  offending object.

### Operations and limits

- All operations declare `transactional_ddl: true` and `supports_savepoints:
  true`.
- Supported isolation levels: ReadUncommitted, ReadCommitted, RepeatableRead,
  Serializable, Snapshot. Default is ReadCommitted.

## DDL behavior

- **Transactional DDL.** Most DDL in SQL Server is transactional. Wrapping
  `CREATE`, `ALTER`, or `DROP TABLE` inside `BEGIN TRAN … COMMIT` /
  `ROLLBACK` works. Exceptions: `CREATE DATABASE`, `DROP DATABASE`, `ALTER
  DATABASE`, `BACKUP`/`RESTORE`, and `CREATE FULLTEXT INDEX` cannot run
  inside an explicit transaction.
- **ALTER TABLE locking.** `ALTER TABLE … ADD COLUMN <nullable>` is fast
  (metadata-only). Adding a NOT NULL column with a default writes to every
  page and takes a Sch-M lock. `ALTER TABLE … ALTER COLUMN` may rewrite the
  table and blocks reads and writes until it finishes.
- **Online index operations** (Enterprise / Azure SQL): `CREATE INDEX … WITH
  (ONLINE = ON)` and `ALTER INDEX … REBUILD WITH (ONLINE = ON)` allow
  concurrent DML. Without `ONLINE = ON`, index builds take Sch-M and block
  writes (Standard/Express editions only support offline).
- **TRUNCATE TABLE.** Metadata-only, fast, transactional, requires
  `ALTER` permission on the table. Cannot be used on tables referenced by a
  foreign key (use `DELETE` or drop the FK first).
- **DROP TABLE / DROP VIEW.** Transactional. `IF EXISTS` is supported on
  2016+.
- **Constraints.** Adding `CHECK` / `UNIQUE` / `FOREIGN KEY` constraints
  validates all existing rows by default (takes Sch-M briefly). Use `WITH
  NOCHECK` to add the constraint without scanning, then `WITH CHECK CHECK
  CONSTRAINT` later to validate at your leisure — same pattern as Postgres's
  `NOT VALID` + `VALIDATE CONSTRAINT`.

## Limitations

- The read-only check (read-only profiles and MCP `read_query`) is a lexical T-SQL classifier, not a parser. A batch counts as a read only when it is a single `SELECT` or `WITH` statement with no other statement keyword, `INTO` clause or side-effect function outside comments, strings and quoted names. It cannot see what a called procedure or function does, and it refuses some harmless text, such as a column named like a statement keyword. The database role remains the boundary.
- Analyzed query plans (actual rows and timings) are not supported yet; only the estimated plan from `SHOWPLAN_XML` is available.
- The `required` mode's CA certificate is trusted in addition to the system
  trust store, not instead of it, so a certificate a public CA issued for
  the same hostname also validates; tiberius offers no way to trust only the
  given CA. The file must use a `.pem`, `.crt` or `.der` extension, and a PEM
  file may hold several certificates (tiberius with rustls). `sqlserver://`
  URLs have no CA certificate parameter; ADO and JDBC connection strings
  accept tiberius's `TrustServerCertificateCA=<path>` key instead, and
  combining it with `TrustServerCertificate=true` fails with an error.
- Connecting gives up after 15 seconds without completing the login
  handshake (prelogin, TLS and login), tiberius's default. Queries have no
  time limit.
- Through an SSH tunnel the driver connects to `127.0.0.1`, so that is the
  server name verified in `required` mode: a private-CA certificate issued
  for the real hostname fails hostname verification.
- Faithful `CREATE TABLE` generation (schema diff) refuses, rather than
  flattening, tables whose creation semantics it cannot reproduce: computed
  columns, user-defined/CLR (and alias) column types, sparse columns,
  `FILESTREAM`, `ROWGUIDCOL`, memory-optimized tables, system-versioned
  temporal tables, nonclustered primary keys, row/page compression, and tables
  on a non-default filegroup. Indexes (other than the primary key), foreign
  keys, and CHECK/UNIQUE constraints are not carried by `CREATE TABLE` at all;
  apply those separately.
- The generated primary-key constraint is server-named: the original
  constraint name is not captured, so `PK_…` differs from the source.
- Schema diff detects whole-table creation from the shallow table list.
  Reference creation metadata is **collected for every live reference table**
  (and read from every snapshot row that carries it), but it is only
  **consumed** for whole-table adds (`TableAdded`), where a new table is
  generated on the target. An identity or primary-key change on an
  already-existing table is neither collected into a diff nor applied, and
  must be handled manually.
- Deep snapshots captured before creation-metadata support (DBF-161 PR1) carry
  no metadata; using one as the diff reference refuses creation and the
  snapshot must be recaptured. For a known session database, the UI now
  captures a Deep snapshot on connect only when every table has loaded
  columns or sample fields; it includes creation metadata where available.
  Capture errors leave the connection open without saving a partial Deep
  snapshot. Reconnect to obtain a new valid snapshot. A **live connection**
  can still provide metadata through the generic `table_creation_metadata`
  seam without a stored snapshot. Missing, incomplete, or blocked metadata
  still refuses `CREATE TABLE` generation.
- Tables containing any character-typed column (`char`, `varchar`, `nchar`,
  `nvarchar`, `text`, `ntext`) always refuse: `sys.columns.collation_name` is
  non-null for every character column — even when the collation was only
  inherited from the source database default — and the target database's
  default collation is unknown at generation time, so a recreated column
  could silently sort and compare differently. Only tables whose columns all
  have non-collated types (integers, decimals, dates, binaries, untyped `xml`,
  …) can be generated faithfully.
- Typed `xml` columns — `xml` bound to an XML schema collection — refuse:
  generating a plain `xml` column would silently drop the schema-collection
  binding. Untyped `xml` columns generate faithfully.
- Instance metrics and inspector features require the `VIEW SERVER STATE` server permission. Without it, both `list_metrics()` and `list_inspectors()` return empty lists rather than an error.

- Instance metrics return a single data point per call (current value from `sys.dm_os_performance_counters`), not a historical time series. Rate counters (e.g. `mssql.batch_requests_per_sec`) represent the server-side running average as reported by the DMV, not a delta computed by the driver.

- Minimum supported SQL Server: 2016 (13.0). The driver uses
  `DROP INDEX IF EXISTS … ON …` syntax that older servers reject with a
  syntax error (102). Azure SQL Database and Managed Instance are fine.
- CRUD on tables (or updateable views) with `INSTEAD OF` triggers is not
  supported. The driver returns the post-mutation row via
  `OUTPUT INSERTED.*` / `OUTPUT DELETED.*` without an `INTO` clause, which
  SQL Server rejects with error 334 ("the target table cannot have any
  enabled triggers if the statement contains an OUTPUT clause without
  INTO"). The error is surfaced as `ConstraintViolation`.
- SQL-only driver; it does not expose document or key-value APIs.
- Cancellation kills the underlying session and transparently reconnects;
  it is not the surgical TDS-Attention cancel that SSMS uses (tiberius does
  not currently expose that primitive). In practice the only user-visible
  difference is that any session-local state (`SET` options, temp tables,
  open transactions) is reset by the cancel. The active database is
  restored automatically.
- Cancellation latency depends on the SQL Server scheduler: typically a few
  milliseconds for CPU-bound queries, immediate for lock-waiters. Long
  rollbacks (e.g. cancelling a large `DELETE` mid-transaction) can keep the
  *server-side* SPID in the KILLED/ROLLBACK state for a while after the
  driver has already moved on to a fresh session.
- Parameter binding is not used — statements are dispatched via
  `simple_query`. CRUD helpers compose values into the SQL text through the
  shared `SqlQueryBuilder` and dialect literal formatters. Large binary or
  Unicode payloads are inlined as `0x…` or `N'…'` literals.
- Bounded execution is a retention cap, not a server-side bound: the
  statement still runs to completion on the server, all rows past the cap
  are received and discarded, and no server-work, time, or byte budget is
  enforced. The bound applies to retained rows, not to total transferred
  bytes, and a single huge row is retained in full. A mutation under a row
  limit completes all of its effects.
- Batched primary-key row lookup sends at most 100 values per query; a larger
  request runs as several `IN (...)` statements.
- The row-limit cap applies to ordinary SQL execution, not to every execute
  context: a capped request aimed at the driver's instance metrics or
  inspectors is rejected before the connection lock or any dispatch — those
  internal catalog queries have no place to apply a cap — while uncapped
  requests against them keep working.
- A requested statement timeout (`QueryRequest::statement_timeout`) is
  unsupported and rejected before execution: the driver implements no
  deadline mechanism of its own — no watchdog, no `KILL`-based deadline, and
  no session-level `SET`. Ordinary uncapped queries remain cancellable
  through the existing `KILL` path.
- The bounded-execution and rejection behavior was live-tested against the
  `mcr.microsoft.com/mssql/server:2022-latest` container image (SQL Server
  2022) only; it was not tested against Azure SQL Database or Managed
  Instance.
- Streaming: result sets are materialized into `Vec<Row>`. The
  `Connection::execute` trait returns a fully-resolved `QueryResult`, so
  cursor-style streaming would require a workspace-level API change rather
  than a driver-only fix.
- Multi-statement batches surface every non-empty result set via
  `QueryResult.additional_results`, but the UI currently renders only the
  primary (last) set. Until the result-tab system reads
  `additional_results`, the earlier sets are captured by the driver but
  invisible in the editor.
- `PRINT` and informational messages emitted during a batch are dropped.
  Surfacing them would require driving tiberius's lower-level
  `TokenStream` instead of `QueryStream::into_results()`.
- `UPSERT` is intentionally not generated. Use `MERGE` manually when needed.
- Named instances are honored when connecting directly (tiberius queries the
  SQL Browser service on UDP 1434) but not when going through an SSH tunnel,
  since libssh2 only forwards TCP. The standard workaround is to assign a
  static TCP port to the instance and connect to that port directly.
- Schema introspection uses the `sys.*` catalog views; users without the
  default `VIEW DEFINITION` permission will see partial metadata. SQL
  Server's metadata visibility rules apply.
- CLR routines (CLR scalar functions, CLR table-valued functions, CLR stored
  procedures) and any routine created with `ENCRYPTION` return `NULL` from
  `OBJECT_DEFINITION`, in which case the driver surfaces a short fallback
  message rather than an error.
- `parameter_types` is not populated for routines; `sys.parameters` is not
  queried in this implementation.
- SQL Server has no `Window` function kind in the `sys.objects.type` taxonomy;
  `RoutineKind::Window` is never emitted by this driver.
- No referential-integrity toggle for the data-transfer engine's migration
  path (`DriverCapabilities::DISABLE_FK_CHECKS` is not set;
  `Connection::set_referential_integrity` returns `NotSupported`). SQL
  Server disables FK checking per-table via `ALTER TABLE ... NOCHECK
  CONSTRAINT`, which does not fit the engine's single global toggle; a
  per-table variant is a possible future addition.
- No database-enforced read-only mode: requests that require one are refused, so MCP `execute_script` governs scripts classified `Read` or `Metadata` as writes, and editor auto-refresh is unavailable on SQL Server connections.
- Through a provided stream a named instance (found through the SQL Browser service over UDP) and an ADO.NET or JDBC connection string are refused: give the instance's TCP port, a `sqlserver://`/`mssql://` URL, or the host and port fields. The stream path is covered by unit tests with a fake TDS server (pre-login and TLS handshake) and by an `#[ignore]`d live test against SQL Server with a TLS certificate (`tests/provided_stream_live.rs`).
