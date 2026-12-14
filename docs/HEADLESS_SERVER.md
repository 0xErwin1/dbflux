# Headless server

`dbflux-server` is the DBFlux binary for a machine with no desktop. It carries
the commands that never open a window — `query`, `run`, `export` and `mcp` —
and is built without the window stack, so a server, a container image or a CI
job runs them with no display server, GPU driver, font configuration or
desktop session installed.

It reads the same data as the desktop application: the profiles, auth profiles,
value sources, settings and audit log in `dbflux.db`, under the same paths.
Arguments, output, exit codes, policy and redaction are the ones
[Command line](CLI.md) documents, because both binaries parse the same
arguments and run the same code.

## Build

```bash
cargo build -p dbflux_server --release
```

or the Nix package, which takes no display, font or Vulkan input:

```bash
nix build .#dbflux-server
./result/bin/dbflux-server --help
```

The contract that makes this binary usable on a bare server is checked from the
manifests: `python3 scripts/lint.py server-deps` fails when GPUI, a UI crate,
`rfd`, or a Wayland, X11, xkbcommon, fontconfig or Vulkan crate reaches its
dependency tree. `ldd` on the binary lists no `libX11`, `libwayland`,
`libxkbcommon`, `libvulkan` or `libfontconfig`.

## Commands

| Command | What it does |
|---|---|
| `dbflux-server query` | Runs one statement and prints its result. |
| `dbflux-server run <FILE>` | Runs a script file, one statement after another. |
| `dbflux-server export` | Runs one statement and writes its result to a file. |
| `dbflux-server mcp --client-id <ID>` | Runs the MCP server for an AI client. |

Each one takes exactly the options its `dbflux` counterpart takes: see
[Command line](CLI.md) for `query`, `run` and `export`, and
[AI + MCP](MCP_AI_INTEGRATION.md) for `mcp`. Nothing about the desktop
application is reachable here: `--gui` and a bare script path are usage errors,
because this binary has no window to open or focus.

## Drivers

The binary ships the drivers a server reaches over the network: PostgreSQL,
MySQL/MariaDB, SQL Server, MongoDB, Redis, DynamoDB, CloudWatch, InfluxDB,
Redshift, ClickHouse, Turso, S3 and AWS Secrets Manager, plus the auth, SSH and
proxy machinery they use. The embedded engines (SQLite, DuckDB and the Parquet
and CSV file sources) are not included.

## Secret store

The daemon keeps secrets in an encrypted file with two commands that touch it
outside the daemon. Both ask for the passphrase on a terminal, never as an
argument, and `--store <PATH>` names the file.

```bash
dbflux-server store init --store /var/lib/dbflux/store.dbf
dbflux-server store set db-password --profile <PROFILE-ID> --store /var/lib/dbflux/store.dbf
```

`store init` creates an empty store and refuses to touch a path that is already
occupied. `store set` adds or replaces one entry bound to a profile; a profile
refers to it with the store locator `<profile-id>/<entry-name>`. Each write
publishes the next generation of the file atomically and syncs the directory
that holds it. When that sync fails after the file was replaced, the command
exits non-zero with an error saying the new content is in place but may not
survive a crash; run it again once the directory is reachable.

The file is tamper-evident: a modified, spliced, reordered or truncated record
and, while the daemon runs, an older copy of the file are refused. Reading an
unreachable store reports its I/O error, not a missing entry.

### Recreating a store from an earlier format

Formats 1 and 2 were never released, and a store in either one is refused with
an unsupported-version error. The file cannot be converted, and `store init`
will not replace it. To move to format 3:

1. Stop the daemon and move the old file aside so its entries stay available
   while you re-enter them: `mv store.dbf store.dbf.old`. The lock file next to
   it (`store.dbf.lock`) can stay.
2. Run `dbflux-server store init --store store.dbf` and choose a passphrase.
3. Run `dbflux-server store set <NAME> --profile <PROFILE-ID> --store store.dbf`
   once for every entry the old store held.
4. Start the daemon and unlock the store, then delete `store.dbf.old` once
   every profile resolves.

### Where profiles may read values from

At startup the daemon checks every profile's value references and refuses to
start on one that is not a literal, one of the profile's own store entries, or a
file under the unit's credentials directory (`$CREDENTIALS_DIRECTORY`). A file
path is refused when it is relative, when it contains a `..` component, when it
does not start with the credentials directory, or when it resolves outside it
through a symlink. A symlink that stays inside the directory is accepted.
Environment variables, dotenv files, other providers and store locators naming
another profile are refused.

## Daemon mode

A daemon mode — one long-lived process on the server, serving agents and linked
desktop machines over local sockets — is coming in a later change.

## The agent socket

Agents reach the daemon through `dbflux-agent`, the forced command of their SSH key,
which forwards MCP to the agent socket. Every limit below is enforced by the daemon,
per kernel-attested peer uid. Every refusal is audited, except a connection
closed for silence, which is only logged.

- **First byte.** A connection that has not sent a byte within 5 seconds is closed
  and takes no connection slot. The daemon logs it once per refusal window.
  `dbflux-agent` prints `the daemon … closed the connection before replying` and
  exits with code 1.
- **Pending connections.** A uid may hold at most 8 connections that have not yet
  sent their first byte. The ninth is closed at accept and audited as
  `per_uid_pending_cap`, so silent connects cannot exhaust descriptors.
- **Sessions.** A uid may hold the configured number of connections that have spoken
  (`DaemonLimits::new`); the next one is closed and audited as
  `per_uid_connection_cap`. A connection that is silent for the idle timeout is
  closed. The timeout is per connection, so a tool call that runs longer than it
  without any byte moving ends the session. The sessions the agent opened survive in
  the daemon, but `dbflux-agent` does not reconnect once it has started forwarding: it
  exits, and the MCP client has to start a new agent connection to reach them again.
- **Frame size.** One MCP frame may carry at most 16 MiB; a larger one ends the
  connection.
- **Request rate.** Every frame a uid sends takes a token from its bucket: a burst of
  100, refilling at 50 per second. The bucket belongs to the uid, not the connection,
  so reconnecting does not refill it. A request over the rate is not run: the peer
  gets a JSON-RPC error with code `-32600` and `error.data.code` set to
  `rate_limited` (with `burst` and `refill_per_second`), and the connection stays
  open. A client that half-closes its side still receives the reply to a request
  that was refused. Refusal replies waiting for a slow peer are held to 1 MiB per
  connection; a refused request whose id is larger than that closes the connection.
  A frame cut off by a read error, such as one past the size cap, is not charged.
  A notification over the rate is dropped. Each refusal is audited as
  `request_rate_limited`, with at most five rows per minute per uid and one aggregate
  row for the rest.
- **Audit queue.** Refusal, cap and escalation rows are written by a single task
  behind a queue of 256 rows, so a wedged audit database cannot stop the daemon from
  accepting a legitimate peer. If the queue fills, the newest rows are dropped,
  counted and logged; the next row that finds room is preceded by one
  `system_audit_rows_dropped` row with the count, and a count still unreported at
  shutdown is written then.
- **Shutdown.** `DaemonServer::shutdown` writes the pending aggregate rows, closes
  the queue, waits for every queued row to be written and then writes the aggregate
  of any rows the full queue dropped, all inside one bound; if the bound passes, the
  number of rows lost is logged. `accept_peers` calls it when it ends by
  itself. A caller that drops `accept_peers` on a signal must call it afterwards;
  that wiring in `dbflux-server` is a separate change.
