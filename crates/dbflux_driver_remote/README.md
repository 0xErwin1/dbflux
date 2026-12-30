# dbflux_driver_remote

A `DbDriver` for the profiles of a linked machine (a headless `dbflux-server`
reached over SSH). The machine's operator channel tunnels the driver protocol,
so a remote profile is served by the same client an external driver host gets
(`dbflux_driver_ipc::IpcConnection`) over a `RemoteTransport` instead of a
socket. The machine runs everything from its own network; nothing runs on this
computer.

## Features

- Every driver the machine has: the connection is the driver protocol's own
  client, so schema browsing (databases, schemas, tables and views, columns,
  indexes, foreign keys, types), table and collection browsing and counts,
  explain and describe, row and document edits, key-value operations, code
  generation and root sections with their item actions work as they do for a
  local connection of the same driver.
- Driver metadata, schema loading strategy and schema features come from what
  the machine reports for the profile (`ProfileSummary.driver_metadata` and the
  session's own description); the locally registered driver of the same id is
  only the fallback when the machine reported nothing.
- Statements and writes under the profile's own rules: the machine classifies
  every request itself and applies the read-only flag, the environment rule and
  the dangerous-request check.
- Typed confirmation for every write: a request the machine challenges is put
  to a `ConfirmationPrompter` (the desktop's dialog), and sent again with the
  token only when the operator types the phrase; declining sends nothing.
- Paged results: the first page comes with the request and the rest through
  `fetch_page`, up to the row limit the caller asks for or the machine's hard
  cap. What the machine did to the rows (stopped at its row or byte cap, kept
  only the first page, which machine they came from) is noted on the result's
  `metadata_extra` for its footer.
- Cancel and close of the session; a test connection reaches the database.
- From protocol 1.11: the buckets and objects of an S3 connection; from 1.12
  their content too; from 1.13 the secret stores of an AWS Secrets Manager
  connection and the region switch. They use the same windows and calls as a
  local connection of the same driver.
- Server refusals and link failures keep the machine's wording, sanitized
  before they reach a toast or a dialog.

## Limitations

- Dashboards, instance metrics and inspectors, metric catalogs and bulk import
  have no request in the driver protocol, so a remote connection does not
  advertise them. S3 buckets and objects need a machine that speaks protocol
  1.11 or newer and their content 1.12; region switching and secret stores need
  1.13. An older machine offers none of these.
- A statement timeout and database-enforced read-only execution requested by
  the caller are refused, as for external drivers: the machine applies the
  profile's own rules instead.
- A server older than the `driver_tunnel`, `result_paging` and
  `typed_confirmation` capabilities has to be updated first.
- A result keeps at most the machine's 10,000 rows or 8 MiB.
