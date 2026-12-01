# Amazon Redshift

AWS managed data warehouse, wire-compatible with PostgreSQL. Read-only.

## At a glance

- **Category** — Relational
- **Query language** — SQL
- **Default port** — 5439
- **URI scheme** — `redshift`

Amazon Redshift driver for DBFlux (read-only v1), built directly on the [`postgres`](https://crates.io/crates/postgres) wire client rather than on `dbflux_driver_postgres`.

## Features

- Relational driver (`DatabaseCategory::Relational`, `QueryLanguage::Sql`) that speaks the PostgreSQL wire protocol against a Redshift cluster or Redshift Serverless endpoint.
- Native console (`NATIVE_CONSOLE`): tables dock a console, and a database's sidebar menu opens one in its own tab, that runs one SQL line at a time through `Connection::execute` with the editor's validation, dangerous-query confirmation, audit rows and query history. The driver enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`), so console commands carry the editor row limit.
- Connection form with host, port (default `5439`), database, user, password, SSL/`sslmode` (`disable`/`allow`/`prefer`/`require`/`verify-ca`/`verify-full`), a connection-URI mode (`redshift://...`, normalized internally to `postgresql://...`), and SSH tunneling. As in libpq, `verify-ca` validates the certificate chain only and `verify-full` also checks the hostname.
- Custom TLS trust and mutual TLS: for `verify-ca`/`verify-full` a pinned private root CA file (PEM) is added to the trust store on top of the system roots, every certificate of a bundle such as AWS's `redshift-ca-bundle.crt` included (modes that do not validate the chain ignore it), and a client certificate + private key (PEM/PKCS#8) enable mutual TLS. Cert material is loaded per connection from the paths configured in the form; validation is never weakened (`verify-ca`/`verify-full` still reject an untrusted certificate). A missing, unreadable, or malformed cert/key file surfaces as a clear connection error instead of silently falling back to the system trust store, and private-key contents are never logged.
- Schema introspection over `information_schema` for databases, schemas, tables, views, and columns, with `ColumnKind` classification (timestamp/integer/float/text) mirroring standard PostgreSQL OIDs.
- Redshift-only extended types (`SUPER`, `VARBYTE`, `GEOMETRY`, `GEOGRAPHY`, `HLLSKETCH`) classify as `ColumnKind::Text` and render as text; any other unrecognized OID falls back to a defensive UTF-8 text decode instead of panicking.
- Table details surface Redshift-specific storage metadata through the generic `TableInfo.storage_hints` seam (read from `SVV_TABLE_INFO` and `PG_TABLE_DEF`): distribution key (`KEY`/`EVEN`/`ALL`/`AUTO`, with the key column when applicable) and sort key (compound or interleaved, with its ordered columns). Declared primary key, foreign key, and unique constraints are still surfaced through the standard core metadata shapes, each labeled advisory/non-enforced — Redshift accepts but never enforces these constraints, and no index list is fabricated from them.
- Query execution (`SELECT`/browse) returns rows with typed columns via the standard `Connection::execute` path; query cancellation is supported through the wire client's cancel token. A cancel targets the statement running when it was requested; one that reaches the driver after that statement finished is not sent. The server applies a cancel request asynchronously, so a request sent just as the statement ends can still reach the next one.
- `RedshiftErrorFormatter` maps common connection and query failures (timeouts, refused connections, authentication failures, unreachable clusters, `SQLSTATE`-bearing query errors) to clear, driver-formatted messages instead of raw debug output.
- Reports `application_name` as `dbflux/<version>` on every connection, unless the connection URI already sets its own `application_name` query parameter.
- Table views (`TableViewFeatures`): a table's Columns view reads `pg_attribute` for each column's encoding (`format_encoding`), sort key position (compound or interleaved) and distribution key, and `svv_table_info` for the table's distribution style, rows, size (counted in 1 MB blocks) and unsorted share. The Data view gets a column picker that names only the chosen columns in the query. See [Columns and Partitions](../../docs/TABLE_VIEWS.md).
- Reports where the server rejected a statement: a syntax error or an unknown name carries the position of the offending token (`ErrorPosition::Original`, a 1-based character index that the driver converts to a byte offset into the SQL it sent), and the editor marks that token. A position inside a query the server generated (`ErrorPosition::Internal`) is ignored. The editor marks the token only while the text that was sent still matches the editor: an edit before the error returns, or a text change before sending, leaves no mark.

## Limitations

- Statement timeouts are rejected before read-only validation or query preparation. A request row limit streams rows and retains only those within the budget, as the PostgreSQL driver does, but the result is still read to the end; this is not a server-work bound. The early-refusal regression runs against disposable PostgreSQL 16 for wire-protocol compatibility, not against a Redshift cluster.

- Read-only: `DriverMetadata.capabilities` omits `INSERT`, `UPDATE`, `DELETE`, `RETURNING`, `BULK_INSERT`, `TRUNCATE_TABLE`, and all DDL/transactional-DDL flags. There is no inline grid edit and no mutation/visual-query builder for this driver. `Connection::execute` additionally rejects any non-read statement at the wire layer with an explicit error, so a write attempt never becomes a silent no-op.
- Single-statement only: `Connection::execute` runs one read-only statement at a time. Multi-statement input (e.g. `SELECT 1; SELECT 2`) is rejected with an explicit error before reaching the wire; a single optional trailing `;` is allowed, and `;` inside string literals, quoted identifiers, or comments is not treated as a separator.
- No `INDEXES` capability: Redshift has no true index structures, so `TableDetails.indexes` is always `None` rather than being synthesized from the (non-enforced) primary key.
- No triggers: Redshift does not support triggers, so none are discovered or surfaced.
- No IAM/SSO-based authentication. Only username/password (optionally via SSH tunnel) is supported; Redshift's IAM-based `GetClusterCredentials` and browser SSO flows are not implemented.
- Client certificates for mutual TLS must be supplied as a PEM certificate plus a PKCS#8 PEM private key (the two are configured as separate file paths); a combined PKCS#12 bundle is not accepted. The PEM parsing and error handling of the root-CA / client-cert load path are covered by unit tests, but the end-to-end TLS handshake against a cluster fronted by a private CA or requiring a client certificate is validated only by an `#[ignore]`d live integration test (`redshift_live_verify_full_with_private_ca_and_client_cert`), since no local or Docker-based Redshift engine exists.
- No `COPY`/`UNLOAD` support and no data-transfer/bulk-export integration specific to Redshift.
- No query-plan visualization (`EXPLAIN` output is not parsed or rendered).
- No instance metrics or instance inspector (`INSTANCE_METRICS`/`INSTANCE_INSPECTOR` are not declared).
- No write-privilege probe: `Connection::probe_write_privilege` intentionally stays at the trait default (`WritePrivilege::Unknown`), since the driver already rejects every mutating statement at the wire layer regardless of the connected role's actual grants.
- The extended-type OID values used for `SUPER`/`VARBYTE`/`GEOMETRY`/`GEOGRAPHY`/`HLLSKETCH`, and the exact `SVV_TABLE_INFO`/`PG_TABLE_DEF` query shapes used for storage hints, are validated only by `#[ignore]`d live integration tests (`crates/dbflux_driver_redshift/tests/live_integration.rs`), since no local or Docker-based Redshift engine exists. Run them explicitly against a real cluster with `cargo nextest run -p dbflux_driver_redshift --run-ignored all`.
- `NUMERIC`/`DECIMAL` values ARE decoded: the driver parses the PostgreSQL binary `NUMERIC` wire format directly into an exact `Value::Decimal` string (integer/fractional reconstruction to the column's declared scale, plus `NaN`/±`Infinity`). Malformed payloads fall back safely rather than corrupting data. The binary decoder is covered by unit tests over synthetic wire payloads; end-to-end fidelity is still validated only against a live cluster via the `#[ignore]`d integration tests.
- Read-only enforcement: a request DBFlux runs unattended as a read (MCP `execute_script` scripts classified `Read` or `Metadata`, editor auto-refresh) also runs in `BEGIN READ ONLY` and is rolled back, on top of the driver's own refusal of non-read statements. Functions with external effects are not stopped; least-privilege database credentials remain the real boundary.
- The Columns view has no per-column sizes, because they need access to `stv_blocklist`, and it has no partitions view, read estimate or row profile. It is covered by unit tests only and has not been checked against a live Redshift cluster.
