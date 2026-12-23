# TursoDB

Remote Turso / libSQL database over HTTP.

## At a glance

- **Category** — Relational
- **Query language** — SQL (SQLite dialect)
- **Default port** — none; the endpoint is a URL
- **URI scheme** — `libsql` (also `turso`, `https`, and `http` for a local `sqld`)

## Connecting

| Field | Notes |
|---|---|
| URL | `libsql://<database>-<org>.turso.io`, or `http://127.0.0.1:8080` for a local `sqld`. Credentials, query strings, fragments, and paths are rejected. |
| Auth Token | Held in the OS keyring and sent as a bearer token. Optional for unauthenticated local servers. |

## Features

- Hrana-over-HTTP transport written for DBFlux (`hrana` module) on the blocking client of `dbflux_egress_http` on every path, the desktop's and the daemon's. It speaks the `/v3/pipeline` endpoint only: non-transactional batches (each statement runs only if the one before it succeeded), the autocommit flag in the same round trip, and `close`. A server stream is kept between requests with the baton the server returns, and a `base_url` the server names is followed only if it passes the same egress rules as the profile's URL. No `reqwest` and no async runtime are involved.
- Daemon mode (`dbflux-server`): the driver advertises `PROVIDED_STREAM`, so a proxy gives it a stream (an SSH tunnel is not available to this driver there) to the real server host and no local listener is opened. A server in strict egress mode, the default, accepts only TLS verified against that host name. `libsql://` and `turso://` mean `https://`. See `docs/HEADLESS_SERVER.md` § HTTP drivers.
- Native console (`NATIVE_CONSOLE`): tables dock a console, and a database's sidebar menu opens one in its own tab, that runs one SQL line at a time with the editor's validation, dangerous-query confirmation, audit rows and query history. It runs in its own isolated session, so a transaction opened by one command stays open for the next. The driver enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), so console commands carry the editor row limit.
- Arbitrary SQL with bound parameters; multi-statement scripts run as one
  pipelined batch that stops at the first failing statement.
- Schema discovery from `sqlite_master` and the `table_info`, `index_list`,
  `index_info`, and `foreign_key_list` PRAGMAs: tables, views, columns,
  indexes, foreign keys, and CHECK/UNIQUE constraints.
- Typed `INSERT`, `UPDATE`, and `DELETE` through the shared SQL query builder,
  with the affected row re-read so the grid shows server-side values.
- Interactive transactions: each editor document runs on its own server stream
  through the generic execution-session seam, so `BEGIN` … `COMMIT` spans
  several runs while grid edits and MCP calls use isolated streams and never
  join it.
- Column kinds from declared types with SQLite affinity rules, falling back to a
  scan of the returned values for expression columns.
- Pagination, sorting, and filtering as SQL `LIMIT`/`OFFSET`, `ORDER BY`, and
  `WHERE`, plus CSV and JSON export.
- SQLite-style code generation (`CREATE TABLE` with rowid semantics,
  `ADD COLUMN`, `DROP COLUMN`, indexes, `REINDEX`) and the visual query builder.
- Batched primary-key row lookup (`fetch_rows_by_pks`): one
  `WHERE pk IN (...)` statement per chunk of at most 100 values, with an
  optional column projection; used to resolve foreign-key labels in the data
  grid.
- Dangerous-query detection uses the shared `SqlLanguageService`: `DELETE` and
  `UPDATE` without `WHERE`, `DROP`, `TRUNCATE`, and `ALTER` are flagged as for
  any other SQL driver.
- Error classification for auth failures, constraint violations, syntax errors,
  missing objects, and busy servers, without leaking response bodies.
- Structured query plan (`Connection::query_plan`): runs `EXPLAIN QUERY PLAN` on exactly one statement, so the statement is not executed, and builds the plan tree from the `id`/`parent` rows with the parser shared with SQLite (operation, relation, index, access condition). No costs or row estimates are reported. A query with several statements, or an empty one, is refused before anything is sent.

## Limitations

- Analyzed query plans (actual rows and timings) are not supported; the plan view offers only the estimate.
- `execute()` rejects a statement timeout with `NotSupported` before running SQL. The request row limit is one budget across all statements of a batch, and it bounds only the retained rows: the whole response is still transferred.
- Batched primary-key row lookup sends at most 100 values per query; a larger
  request runs as several `IN (...)` statements.

- No query cancellation. A request runs until the server answers or the connection fails.
- No SSH tunnel on the desktop. It reads the `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` environment variables and, on macOS and Windows, the system proxy settings (HTTP, SOCKS5 and `https://` proxies), as the other HTTP drivers do. No embedded replicas, local files, or sync; local `sqld` instances are reached over plain HTTP on the desktop only.
- On a headless server in strict egress mode (`egress_tls = "true"`) only an `https://` URL is accepted, with no loopback exception, and the proxy environment variables are not read; in relaxed egress mode the desktop rules apply, except that a link-local address is refused. No path follows an HTTP redirect: a 3xx is a connection error.
- In the editor, transaction control is one statement per run: `BEGIN`,
  `COMMIT`, and `ROLLBACK` each run on their own, and a script that mixes
  them with other statements is rejected before reaching the server.
  `SAVEPOINT`, `RELEASE`, and `ROLLBACK TO` are rejected the same way.
- One database per connection; `ATTACH` and database switching are not exposed.
- No write-privilege probe: the mutation policy is not tightened for
  read-only tokens, so a write with a read-only token fails at execution time.
- No instance metrics, inspectors, or dashboard sources.
- Data transfer into Turso is untested; the driver advertises bulk insert but
  the transfer engine has not been exercised against a Turso endpoint.
- Results are fully buffered before rows are returned.
- `PRAGMA foreign_keys` toggling is not exposed because it is per-stream and
  would not apply to isolated sessions.
- A connection attempt (dial plus TLS handshake) gives up after 30 seconds. A request has no total timeout and none is configurable yet.
- Live tests are gated behind `TURSO_TEST_URL` / `TURSO_TEST_TOKEN` and run
  only with `--ignored`.
