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
