---
title: System context (C4 level 1)
owner: TBD
sources:
  - crates/dbflux/src/main.rs
  - crates/dbflux_cli/src/**
  - crates/dbflux_mcp_server/src/lib.rs
  - crates/dbflux_app/src/rpc_services/**
  - crates/dbflux_app/src/updates/**
  - crates/dbflux_core/src/storage/**
  - crates/dbflux_telemetry/src/**
verified: 74c1b6547
status: current
---

# System context

DBFlux is a keyboard-first desktop database client (Rust and GPUI). A person uses it to browse and query databases of several families; an AI client can drive the same connections through an MCP stdio server that runs under the same governance layer. For the internal map see [Architecture at a Glance](../../../ARCHITECTURE.md#architecture-at-a-glance); for the deployment model see [Build & Deploy](../../../ARCHITECTURE.md#build--deploy) ("desktop GUI app; no server runtime in this repo").

```mermaid
flowchart LR
    user(["Human user<br/>Queries and browses data"])
    ai(["AI MCP client<br/>Identified by --client-id"])
    system["<b>DBFlux</b><br/>Desktop database client<br/>and MCP governance server"]
    dbs["User databases<br/>(external, per driver family)"]
    aws["AWS<br/>SSO, SSM, Secrets Manager,<br/>CloudWatch (external)"]
    net["SSH and proxy hosts<br/>(external)"]
    rpc["External RPC service processes<br/>(driver, auth, secret providers)"]
    keyring["OS keyring<br/>(external)"]
    gh["GitHub releases API<br/>(external)"]
    collector["Telemetry collector<br/>(external, optional)"]
    user -->|"GUI, keyboard"| system
    ai -->|"MCP over stdio"| system
    system -->|"Native protocols, SQL and other"| dbs
    system -->|"AWS SDK"| aws
    system -->|"Tunnels to reach databases"| net
    system -->|"Local IPC sockets"| rpc
    system -->|"Reads and writes credentials"| keyring
    system -->|"Update check, HTTPS GET"| gh
    system -->|"Usage events, HTTP"| collector
```

| Actor or system | Role | Integration | Evidence | Owner |
|---|---|---|---|---|
| Human user | Runs the GUI, connections, queries, scripts | GPUI windows; `dbflux [PATH...]` opens scripts in the running instance | `crates/dbflux_cli/src/lib.rs:Cli` | TBD |
| AI MCP client | Calls governed tools against configured connections | `dbflux mcp --client-id <id>`, JSON-RPC over stdin/stdout via `rmcp::transport::stdio` | `crates/dbflux_cli/src/commands/mcp.rs:McpArgs`, `crates/dbflux_mcp_server/src/lib.rs:run_mcp_server` | TBD |
| User databases | Data the user queries. Families: relational, document, key-value, time-series, log stream, object storage, secret store | One driver crate per engine, enabled by cargo feature (PostgreSQL, MySQL/MariaDB, SQLite, SQL Server, MongoDB, Redis, DynamoDB, ClickHouse, InfluxDB, CloudWatch, Redshift, S3, AWS Secrets, Turso, DuckDB) | [External Integrations](../../../ARCHITECTURE.md#external-integrations), `crates/dbflux_driver_*/` | TBD |
| AWS | SSO login, account and role discovery, SSM tunnels, Secrets Manager, CloudWatch, plus the AWS-backed drivers | AWS SDK; `dbflux_aws`, `dbflux_ssm` | `crates/dbflux_aws/src/`, `crates/dbflux_ssm/` | TBD |
| SSH and proxy hosts | Intermediate hops for reaching a database | Local port forward through `dbflux_tunnel_core::Tunnel` (SSH via `ssh2`, SOCKS5/HTTP CONNECT proxy) | `crates/dbflux_ssh/`, `crates/dbflux_proxy/`, `crates/dbflux_tunnel_core/` | TBD |
| External RPC service processes | Out-of-process drivers, auth providers and secret providers | Local IPC sockets with versioned envelopes; `RpcServiceKind` descriptors persisted in `cfg_services` | `crates/dbflux_ipc/`, `crates/dbflux_driver_ipc/`, `crates/dbflux_app/src/rpc_services/` | TBD |
| OS keyring | Stores connection, SSH and proxy credentials | `keyring` crate: Secret Service (Linux), Apple native (macOS), Windows native | `crates/dbflux_core/Cargo.toml`, `crates/dbflux_core/src/storage/` | TBD |
| GitHub releases API | Source of "newer version" notices | One unauthenticated `GET`; on by default (`check_for_updates_on_startup: true`), user preference | `crates/dbflux_app/src/updates/check.rs`, `updates/settings.rs:UpdateSettings` | TBD |
| Telemetry collector | Receives bounded usage events | HTTP transport to a configured endpoint; the endpoint is a setting, not a constant in the crate | `crates/dbflux_telemetry/src/lib.rs`, `crates/dbflux_telemetry/src/transport/` | TBD |

Release channels (stable, rc, nightly) change the app's identity but not its actors; see [deployment](deployment.md#release-channels).

> Inferred: telemetry is off unless an endpoint is configured; the transport takes `Endpoint::parse(Option<&str>, ..)` (`crates/dbflux_telemetry/src/transport/tests.rs`), but the default and the opt-in flow were not traced.

## Open questions

- Is the telemetry collector operated by the project, and what is its opt-in default? (owner: TBD)
- Which external systems do the RPC service processes themselves reach? Not visible from this repository. (owner: TBD)
- Product owner for this document. (owner: TBD)
