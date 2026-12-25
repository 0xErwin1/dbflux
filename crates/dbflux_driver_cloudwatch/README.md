# CloudWatch Logs

AWS CloudWatch Logs Insights queries with editor-managed source context.

## At a glance

- **Category** — Log stream
- **Query language** — Logs Insights (SQL editor mode)
- **URI scheme** — `cloudwatch`

AWS CloudWatch Logs driver for DBFlux, built on the [`aws-sdk-cloudwatchlogs`](https://crates.io/crates/aws-sdk-cloudwatchlogs) SDK.

## Features

- Log-streaming driver classified as `DatabaseCategory::LogStream`; `deployment_class` is `CloudManaged`. The declared capabilities are `AUTHENTICATION`, `METRIC_SERIES`, `METRIC_CATALOG`, `DASHBOARD_IMPORT`, `DASHBOARD_SYNC`, `CHART_AUTHORING`, and `REQUEST_ROW_LIMIT`.
- AWS connection configuration via region, named profile, and optional endpoint override, aligned with the DynamoDB AWS connection flow.
- Query execution through `StartQuery` + polling `GetQueryResults` (poll interval 500 ms, up to 120 attempts), with an editor-managed source context that supplies the target log groups and time range. Without a row limit, Logs queries ask `StartQuery` for 1000 results.
- `execute` enforces `QueryRequest::limit` (`REQUEST_ROW_LIMIT`) on Logs Insights results, so editor queries carry the editor row limit. A limited query asks `StartQuery` for one result more than the limit, up to 10,000 (one `GetQueryResults` page), and the result is marked truncated when the limit dropped rows, or when a full page came back and Logs Insights matched more records than it returned.
- Three query syntaxes selectable from the source-context "Syntax" dropdown:
  - CloudWatch Logs Insights QL (`cwli`, the default) — `QueryLanguage::CloudWatchLogsInsightsQl`.
  - OpenSearch PPL (`ppl`) — `QueryLanguage::OpenSearchPpl`.
  - OpenSearch SQL (`sql`) — `QueryLanguage::OpenSearchSql`.
  These map to the SDK's `Cwli`, `Ppl`, and `Sql` query-language values.
- Source-context spec (`SourceContextSpec`) exposes a "Log groups" target selector and Start/End time-range controls; CWLI and PPL queries pass the selected log groups to `StartQuery` via `set_log_group_names`.
- Schema discovery enumerates log groups (`fetch_log_groups`) as the single logical database (`SchemaLoadingStrategy::SingleDatabase`, default database `logs`).
- Log streams are surfaced as paginated collection children (`collection_children` over `fetch_log_stream_page`) and open as event streams (`CollectionPresentation::EventStream`).
- Event-stream browsing (`browse_event_stream` / `EventStreamTarget`) backed by `FilterLogEvents`, with a default 24-hour browse window and support for filter pattern, stream-name prefix, explicit stream names, and a most-recent toggle.
- Insights column names are classified into semantic `ColumnKind`s (e.g. `@timestamp`, `@ingestionTime` recognized as timestamps) for chart auto-detection.
- CloudWatch Metrics via `GetMetricData`: executes a single `MetricDataQuery` per request, maps the response to a two-column (timestamp, value) `QueryResult` ordered ascending by timestamp. Timestamps from AWS (second-precision) are converted to milliseconds. Multi-metric pivot to wide format is supported when multiple `MetricDataResult` entries are returned.
- Browse CloudWatch metric catalog (namespaces and per-namespace metrics with dimension combinations) via `ListMetrics` pagination. Namespace listing is synthesized by sweeping `ListMetrics` with no filter and collecting distinct namespace strings. Results are cached in-session by `MetricCatalogCache`.
- Metric catalog is browsable from the connection sidebar tree (Metrics > Namespace > Metric). Clicking a metric leaf opens a chart pre-populated with defaults (Average / 5 min period / aggregate across all dimensions) and immediately executes it. The picker rail in the chart document allows refining dimensions, period, and statistic.
- Client identity: every request carries `dbflux-<version>` as the AWS SDK app name, visible in CloudTrail's `userAgent` field.
- `CloudWatchLanguageService` (`language_service.rs`) is honest about all three query surfaces being read-only: `detect_dangerous` always returns `None` and `classify_execution` always reports `Read`, instead of running SQL dangerous-query heuristics or the SQL grammar against Logs Insights QL / PPL / OpenSearch SQL text (none of these dialects have a query-shaped mutation or delete surface; log group/stream deletion is a management-API action, not a query).
- Daemon mode (`dbflux-server`): the driver advertises `PROVIDED_STREAM`, so a proxy gives it a stream (an SSH tunnel is not available to this driver there) to the real service host and no local listener is opened. A server in strict egress mode, the default, accepts only TLS verified against that host name. See `docs/HEADLESS_SERVER.md` § AWS drivers.

## Limitations

- An imported connection keeps a named profile or a custom endpoint only if you allow it in the import preview, because requests to that endpoint are signed with AWS credentials.
- `execute` rejects a statement timeout, and a row limit on metric queries, with `NotSupported` before dispatch. A Logs Insights row limit above 10,000 keeps at most 10,000 rows, the size of one `GetQueryResults` page. Queries without a row limit return at most 1000 rows and are never marked truncated. There is no default timeout or guarantee on server-side work.
- The `profile` field (AWS named profile) is an `AuthProfileRef` form field. The generic portability seam (`DbDriver::export_field_hint`) maps all `AuthProfileRef` fields to `RequiredOnImport`, so the field value is omitted from any exported bundle and recipients must supply or create a matching auth profile at import time. No driver-specific override is required.
- Query cancellation is not implemented; `cancel()` returns `NotSupported`.
- OpenSearch SQL mode does not receive external log groups: SQL queries must declare their queried log groups in the SQL text, because the CloudWatch API does not accept external log-group parameters for SQL mode (only CWLI and PPL get `set_log_group_names`).
- Editor syntax highlighting remains generic (`query_language` is reported as `Sql` at the metadata level); mode selection drives execution semantics and completion keywords rather than per-mode highlighting.
- Read-only: no mutation, DDL, transaction, or pagination capabilities are declared (`query`, `mutation`, `ddl`, `transactions`, `limits` are all `None`); `schema_features` is empty.
- No SSL form (TLS handled by the AWS SDK transport).
- Metrics execution supports a single `MetricDataQuery` per request per call.
- The namespace list synthesis (sweeping `ListMetrics` with no filter) can be slow for large AWS accounts with many metrics; it is cached for the session once complete. The sweep is capped at 50 pages (~25,000 metrics) to bound the worst case on very large accounts. When the cap is hit, the namespace list is truncated silently and a warning is logged; a future change will replace the cap with full timeout + cancellation infrastructure.
- Live integration tests for metrics (`live_execute_cloudwatch_metric`) require real AWS credentials and are `#[ignore]`d by default. LocalStack Community does not support the CloudWatch Metrics API.
- `tests/live_integration.rs` runs the Logs data plane (log-group/log-stream discovery, event browsing) against a LocalStack Community container in CI. `DashboardImporter` is pure JSON parsing and is verified the same way. `DashboardSource` (rides the Metrics-family `GetDashboard`/`ListDashboards` API) and CloudWatch Logs Insights (`StartQuery`/`GetQueryResults`) are attempted against LocalStack but skip with a logged message when the community tier rejects the call; both require a real AWS account (or LocalStack Pro) for full end-to-end verification.
- No write-privilege probe: `Connection::probe_write_privilege` intentionally stays at the trait default (`WritePrivilege::Unknown`), since a reliable check would need `iam:SimulatePrincipalPolicy`, a permission the connecting role typically lacks.
- No instance metrics or instance inspector (`INSTANCE_METRICS`/`INSTANCE_INSPECTOR` are not declared): CloudWatch Logs' own server-side metrics belong to CloudWatch Metrics, so a per-driver `InstanceCatalog` would duplicate that surface rather than add one.
- No `QueryGenerator`: `Connection::query_generator()` stays at the trait default (`None`). Logs Insights QL, PPL, and OpenSearch SQL are all read-only query surfaces with no mutation/DDL shape to preview.
- On a headless server in strict egress mode (`egress_tls = "true"`) an endpoint override must be an `https://` URL with a DNS host name (no IP address, `localhost` or user information); an `AWS_ENDPOINT_URL*` variable or an `endpoint_url`/`services` entry in the `~/.aws` profile in use is refused; `credential_process` is refused; and the EC2 instance metadata and ECS container credential endpoints are unavailable because they are plain http. A private certificate authority is trusted only when the daemon's `egress_ca_file` names it. In relaxed egress mode the override itself may also use `http://`, an IP address or `localhost`, but never a link-local address; the refusals of endpoint variables, `~/.aws` endpoints and `credential_process` stay.
