# DBFlux Trino driver

Connects DBFlux to a Trino coordinator over its REST client protocol.

## Features

- Connects to the coordinator with a URL, a user, and an optional password sent as HTTP Basic authentication (over `https://`).
- Runs SQL asynchronously: posts the statement, follows `nextUri` until the results are complete, and retries `429` (honouring `Retry-After`) and `502`/`503`/`504` a bounded number of times.
- Cancels a running query from another thread, which sends `DELETE` to the latest `nextUri`.
- Honours the request row limit: once more rows than the limit arrive, the remainder is cancelled and the result is marked truncated.
- Maps a statement timeout to the `query_max_run_time` session property.
- Catalogs appear as databases and schemas group their tables and views in the sidebar. `USE catalog.schema` and `SET SESSION` take effect for the following statements of the same connection.
- Browses metadata from `information_schema` (schemas, tables, views, columns with type, nullability and default), loaded per catalog on demand.
- Maps Trino types to accurate column kinds (integers, floats and decimals, dates and timestamps, text) so sorting, filtering and charts work. `array`, `map` and `row` values are shown as JSON, `varbinary` as bytes, and `NaN`/`Infinity` as floats.
- Formats server errors with the error name, error type and the line and column of the failure.
- Generates `SELECT` statements, read templates and pagination in Trino syntax (`OFFSET n LIMIT m`).
- When a request requires read-only execution, only statements classified as reads are sent.

## Limitations

- Writes are connector-dependent: the data grid offers no insert, update or delete, and DDL is not generated. Statements typed in the editor still run, and it is the catalog's connector that accepts or refuses them.
- No transactions are offered by the driver. Transaction statements typed in the editor keep their transaction id for the connection, but DBFlux does not manage them.
- The spooling protocol is not supported; the driver never asks for it and always reads the direct JSON protocol.
- A password needs `https://`. Trino rejects password authentication over plain HTTP, so the form refuses it. A URL with embedded credentials is refused too.
- Credentials are only sent to the configured coordinator; a `nextUri` that names another host is polled without them.
- No Kerberos, OAuth2, JWT or client-certificate authentication.
- No parameterised statements: query parameters are refused.
- A region named in a `timestamp with time zone` value (for example `Europe/Paris`) is shown as text, since only numeric offsets and `UTC` are decoded.
- Cancelling a connection cancels every statement you have running on it at that moment (for example in two editor tabs); each one gets its own `DELETE`, and a cancel with nothing running does nothing. A statement is also cancelled alone when the app targets it by its query handle. The statements DBFlux runs for itself (sidebar loading, ping) are never cancelled by a user cancel, and a user cancel does not disturb them.
- No instance dashboards, inspectors or dashboard import.
