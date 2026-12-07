---
title: Containers (C4 level 2)
owner: TBD
sources:
  - crates/dbflux/Cargo.toml
  - crates/dbflux/src/main.rs
  - crates/dbflux_cli/src/**
  - crates/dbflux_mcp_server/src/**
  - crates/dbflux_driver_host/**
  - crates/dbflux_ipc/src/**
  - crates/dbflux_driver_ipc/src/**
  - crates/dbflux_storage/src/**
verified: 74c1b6547
status: current
---

# Containers

DBFlux ships as one binary, `dbflux`, which plays several roles depending on its arguments, plus a second binary, `dbflux-driver-host`, that hosts a driver out of process. Detail on crate responsibilities stays in [Architecture at a Glance](../../../ARCHITECTURE.md#architecture-at-a-glance) and [Directory Structure](../../../ARCHITECTURE.md#directory-structure); this page only draws process and store boundaries.

## Processes and stores

```mermaid
flowchart LR
    user(["Human user"])
    ai(["AI MCP client"])
    subgraph dbflux["DBFlux"]
        gui["dbflux (GUI process)<br/><i>Rust, GPUI</i>"]
        mcp["dbflux mcp<br/><i>stdio MCP server, same binary</i>"]
        host["dbflux-driver-host<br/><i>RPC driver host binary</i>"]
        db[("dbflux.db<br/><i>SQLite, config, state, audit</i>")]
    end
    rpc["External RPC providers<br/>(auth, secret, driver)"]
    keyring[("OS keyring")]
    dbs["User databases"]
    user --> gui
    ai -->|"stdio JSON-RPC"| mcp
    mcp -.->|"app-control socket, best effort"| gui
    gui --> db
    mcp --> db
    gui -->|"spawns, local socket"| host
    gui -->|"local socket"| rpc
    gui --> keyring
    mcp --> keyring
    gui --> dbs
    mcp --> dbs
    host --> dbs
```

| Container | Technology | Responsibility | Code | Deployed as |
|---|---|---|---|---|
| `dbflux` GUI | Rust, GPUI | Windows, documents, connections, hooks; binds the app-control socket and serves it to later launches | `crates/dbflux/src/main.rs:main`, `bind_ipc_socket`; `crates/dbflux_ui` `ipc_server` | Binary named `dbflux` (`[[bin]]` in `crates/dbflux/Cargo.toml`) |
| `dbflux mcp` | Rust, `rmcp` stdio | MCP tool server with policy, approval and audit; `--client-id` required, `--config-dir` optional. Also `dbflux mcp approvals watch` | `crates/dbflux_cli/src/commands/mcp.rs:McpArgs`, `crates/dbflux_app/src/mcp_command.rs`, `crates/dbflux_mcp_server/src/lib.rs:run_mcp_server` | Subcommand of the same binary, gated by the `mcp` feature (`crates/dbflux_cli/src/lib.rs`) |
| CLI front | `clap` | Parses arguments; with no subcommand, opens `PATH`s in the running instance or focuses it; `Dispatch::RunGui` hands off to the binary | `crates/dbflux_cli/src/lib.rs:Cli`, `interface.rs:Dispatch` | Library inside `dbflux`; not a separate entry point (no `[[bin]]` in `crates/dbflux_cli/Cargo.toml`) |
| `dbflux-driver-host` | Rust, `interprocess` | Serves a `DbDriver` over a local socket with a handshake (`DriverHelloResponse`) and an auth token from `DRIVER_RPC_AUTH_TOKEN_ENV` | `crates/dbflux_driver_host/src/main.rs`, `session.rs` | `[[bin]] dbflux-driver-host`; launched by `crates/dbflux_driver_ipc/src/driver.rs` (`DEFAULT_MANAGED_HOST_PROGRAM`) and stopped by `shutdown_managed_hosts` |
| External RPC providers | Any language speaking the protocol | `RpcServiceKind` Driver, AuthProvider, SecretProvider; descriptors persisted in `cfg_services` | `crates/dbflux_ipc/src/driver_protocol.rs`, `auth_provider_protocol.rs`, `secret_provider/`; `crates/dbflux_app/src/rpc_services/` | Separate processes outside this repository |
| `dbflux.db` | SQLite via `dbflux_storage` only | Profiles, hooks, governance, sessions, audit, saved queries and charts, migrations | `crates/dbflux_storage/src/**`; file name from `ReleaseChannel::db_file_name` | File in the data directory; `dbflux-nightly.db` on nightly |
| Legacy JSON files | JSON | Imported into SQLite on first start, idempotent | `crates/dbflux_storage/src/legacy.rs`; see [Configuration](../../../ARCHITECTURE.md#configuration) | Under the config directory |
| Session artifacts | Files | Editor scratch and shadow files, user scripts | `crates/dbflux_storage/src/artifacts.rs`, `crates/dbflux_core/src/config/scripts_directory.rs` | Data directory `sessions/`, `scripts/` |
| OS keyring | `keyring` | Credentials referenced by profile id | `crates/dbflux_core/src/storage/` | Provided by the OS |

Storage access rule: only `dbflux_storage` talks to `dbflux.db` (see [SQLite Storage Boundary](../../../AGENTS.md#sqlite-storage-boundary)).

> Inferred: the GUI and `dbflux mcp` open the same database file, because `dbflux mcp` runs the same governance stack ("Uses same governance stack as in-app MCP", `AGENTS.md`) and accepts `--config-dir`. The locking behaviour between two processes was not traced.

> Inferred: the single-instance mechanism is the app-control socket named in `crates/dbflux_ipc/src/socket.rs:socket_name` (`dbflux.sock`, `dbflux-debug.sock` in debug builds), shared by CLI launches and `dbflux mcp` (`crates/dbflux_mcp_server/src/app_control/mod.rs`, `TRANSACTION_TIMEOUT` of 250 ms per request).

## Crate layering at container granularity

Same information as the layered map in ARCHITECTURE.md, reduced to the groups that matter here. Dependencies point downward.

```mermaid
flowchart TB
    subgraph shell["Binary shell"]
        bin["dbflux"]
        cli["dbflux_cli"]
    end
    ui["UI crates<br/>components, ui_base, ui_document,<br/>ui_sidebar, ui_windows, ui"]
    app["dbflux_app<br/>runtime, managers, rpc_services"]
    mcpsrv["dbflux_mcp_server<br/>and dbflux_mcp"]
    core["dbflux_core<br/>contracts and traits"]
    drivers["Driver crates<br/>dbflux_driver_*"]
    support["Support crates<br/>storage, audit, approval,<br/>ipc, ssh, proxy, aws, ssm"]
    hostbin["dbflux_driver_host<br/>separate binary"]
    bin --> cli
    bin --> ui
    cli --> app
    ui --> app
    app --> mcpsrv
    app --> drivers
    app --> support
    mcpsrv --> core
    drivers --> core
    support --> core
    app --> core
    hostbin --> core
```

> Inferred: the edge `app --> mcpsrv` follows the `mcp` feature forwarding described in AGENTS.md ("cross-cutting `lua`/`aws`/`mcp` features ... forward to `dbflux_app`") and `dbflux_app::mcp_command`; the exact Cargo edge was not verified for each crate. `dbflux_driver_host` also uses `dbflux_ipc` (`crates/dbflux_driver_host/src/main.rs` imports); drawn only to `core` for brevity.

## Open questions

- Is `dbflux mcp` expected to run while the GUI holds `dbflux.db`; what are the concurrency guarantees? (owner: TBD)
- Which external RPC provider processes exist in practice, and who distributes them? (owner: TBD)
- Container owner. (owner: TBD)
