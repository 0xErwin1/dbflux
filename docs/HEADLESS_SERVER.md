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

## Daemon mode

A daemon mode — one long-lived process on the server, serving agents and linked
desktop machines over local sockets — is coming in a later change.
