# DBFlux Usage Guide

The usage guide is split into one page per task. If you are new to DBFlux,
start with [Getting Started](GETTING_STARTED.md), which takes you from first
launch to your first query; otherwise pick the page for what you are doing.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/usage/main-window-dark.webp">
  <img src="images/usage/main-window-light.webp" alt="The main window with a PostgreSQL table open">
</picture>

- [Getting Started](GETTING_STARTED.md) — first launch, creating a connection,
  and your first query.
- [Connecting](CONNECTIONS.md) — the Connection Manager, drivers, SSH tunnels,
  proxies, AWS SSO, and value sources.
- [Browsing the Schema](SCHEMA_BROWSER.md) — the sidebar, the schema tree,
  routines, and the schema diagram.
- [Running Queries](EDITOR.md) — query tabs, execution, scripts, the
  dangerous-query confirmation, and query history.
- [Visual Query Builder](QUERY_BUILDER.md) — composing SELECT, UPDATE, and
  DELETE without writing SQL.
- [Working with Results](RESULTS.md) — the data grid, record view, filtering,
  editing, and exporting.
- [Columns and Partitions](TABLE_VIEWS.md) — column statistics, partitions,
  choosing the columns a table reads, and read estimates.
- [Key-Value Browser](KEY_VALUE.md) — keys, values, expiry, and the command
  console.
- [Document Collections](DOCUMENTS.md) — table, tree, and JSON views of
  documents.
- [CSV and TSV Files](CSV_FILES.md) — opening, editing, and saving delimited
  files as a table or as text.
- [Parquet Files](PARQUET_FILES.md) — reading Parquet files as a read-only,
  paged table and inspecting their columns.
- [Spreadsheet Files](SPREADSHEET_FILES.md) — opening xlsx, xlsm, xls and
  ods workbooks sheet by sheet, editing cells of xlsx, xlsm and ods files and
  saving them in place, and saving a read-only xls file as a new xlsx file.
- [Charts](CHARTS.md) and [Dashboards](DASHBOARDS.md) — charting results and
  building dashboards.
- [Linked Machines](HEADLESS_SERVER.md#linking-a-machine-from-the-desktop) — headless
  servers in the sidebar: linking one, comparing its host key fingerprint,
  what each state means, querying and browsing the machine's connections
  (every driver it has), typed confirmation of writes, and unlinking.
- [Keyboard Reference](KEYBOARD.md) — every default binding, including Vim mode.
- [Settings](SETTINGS.md) — every Settings section and connection hooks.
