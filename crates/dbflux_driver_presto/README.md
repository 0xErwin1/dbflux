# DBFlux Presto driver

Connects DBFlux to a Presto coordinator over its REST client protocol.

Presto answers the same statement protocol as Trino under `X-Presto-` headers, so this driver builds on the Trino driver (`dbflux_driver_trino`) instead of copying it: the protocol client, connection, introspection, type mapping, SQL dialect and browsing are shared, and what differs is declared here.

Verified against Presto 0.300 (`prestodb/presto:0.300`). Other versions are not tested.

## Features

- Connects to the coordinator with a URL, a user, and an optional password sent as HTTP Basic authentication (over `https://`).
- Runs SQL asynchronously: posts the statement, follows `nextUri` until the results are complete, and retries a bounded number of times. The `POST` that submits a statement is retried only on `429`; result polls retry `429`, `502`, `503` and `504`. A cancel stops a pending retry.
- Cancels a running query from another thread, which sends `DELETE` to the latest `nextUri`; the statement then reports as cancelled.
- Honours the request row limit: rows past the limit are dropped without being kept and the result is marked truncated. A statement classified as a read is cancelled once the limit is passed; any other statement runs to completion.
- Maps a statement timeout to the `query_max_run_time` session property.
- Catalogs appear as databases and schemas group their tables and views in the sidebar; the Schema selector lists the schemas of the selected catalog. In the editor, pick the catalog and schema in the context bar; `USE` changes the session default only for statements that do not carry a catalog. `SET SESSION` takes effect for the following statements of the same connection.
- Browses a table by its full `catalog.schema.table` name and pages with `OFFSET n LIMIT m`. Presto 0.300 rejects `OFFSET` unless the `offset_clause_enabled` session property is on, so the driver sends it with every statement that uses the keyword, unless the session already sets it.
- Browses metadata from `information_schema` (schemas, tables, views, columns with type, nullability and default), loaded per catalog on demand.
- Maps Presto types to accurate column kinds (integers, floats and decimals, dates and timestamps, text) so sorting, filtering and charts work. `array`, `map` and `row` values arrive from Presto as JSON text and are shown as JSON; `varbinary` is shown as bytes.
- Reports a missing catalog, schema, table, column or function as a missing object. Presto reports all of them as `SYNTAX_ERROR`, so the driver tells them apart by message.
- Formats server errors with the error name, error type and the line and column of the failure.
- Generates `SELECT` statements, read templates and pagination in Presto syntax (`OFFSET n LIMIT m`).
- Accepts `START TRANSACTION`, `COMMIT` and `ROLLBACK` typed in the editor.
- Shared HTTP client: requests go through the blocking client of `dbflux_egress_http` on every path. On the desktop it talks `http://` and `https://` (verified TLS, bundled web PKI roots) and honours the `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` environment variables and, on macOS and Windows, the system proxy settings (HTTP, SOCKS5 and `https://` proxies); it never follows a redirect and it decodes gzip.
- Daemon mode (`dbflux-server`): the driver advertises `PROVIDED_STREAM`, so a proxy gives it a stream (an SSH tunnel is not available to this driver there) to the real server host and no local listener is opened. A server in strict egress mode, the default, accepts only TLS verified against that host name. See `docs/HEADLESS_SERVER.md` § HTTP drivers.

## Limitations

- Writes are connector-dependent: the data grid offers no insert, update or delete, and DDL is not generated. Statements typed in the editor still run, and it is the catalog's connector that accepts or refuses them (the `memory` connector accepts `INSERT` but not `UPDATE` or `DELETE`).
- Read-only execution is not enforced: Presto has no per-request read-only mode, so a request that requires it (an MCP read script, the editor's auto-refresh) is refused with an error before anything is sent. Matching the statement text is not enforcement.
- No transactions are offered by the driver. Transaction statements typed in the editor keep their transaction id for the connection, but DBFlux does not manage them.
- The structured Explain and Analyze plan views are not available; `EXPLAIN` typed as SQL runs and shows its text.
- Presto 0.300 has no parametric `time` or `timestamp` types: values keep millisecond precision, and a literal with more fractional digits is a syntax error on the server. `time` columns are not offered as a chart axis.
- Presto 0.300 has no `current_catalog` or `current_schema`, so the session's catalog and schema cannot be read back with SQL.
- A password needs `https://`; the form refuses it over plain HTTP, and so does a URL with embedded credentials. A server with no authentication configured accepts and ignores the header, so this is a client-side guard, not something the server enforces.
- Credentials are only sent to the configured coordinator; a `nextUri` that names another host is polled without them.
- No Kerberos, OAuth2, JWT or client-certificate authentication.
- No parameterised statements: query parameters are refused.
- A region named in a `timestamp with time zone` value (for example `Europe/Paris`) is shown as text, since only numeric offsets and `UTC` are decoded.
- Cancelling a connection cancels every statement you have running on it at that moment (for example in two editor tabs); each one gets its own `DELETE`, and a cancel with nothing running does nothing. The editor's Stop button targets the statement the connection is running at the moment it is pressed, so with two statements running on one connection it stops the most recently started one. The statements DBFlux runs for itself (sidebar loading, ping) are never cancelled by a user cancel, and a user cancel does not disturb them.
- No instance dashboards, inspectors or dashboard import.
- A `nextUri` that says `http://` for the host and port the client reached over `https://` (a TLS terminator that does not forward the scheme) is read as `https://`; one for another host or port is not changed, is polled without credentials, and strict egress refuses it.
- On a headless server in strict egress mode (`egress_tls = "true"`) only an `https://` URL is accepted, with no loopback or no-password exception, and the proxy environment variables are not read; in relaxed egress mode the desktop rules apply, except that a link-local address is refused. The desktop reads the proxy environment variables and the macOS and Windows system proxy settings, supports HTTP, SOCKS5 and `https://` proxies (an `https://` proxy needs a Unix host and is refused elsewhere, never contacted in clear), and never follows a redirect.
