---
title: RPC services — overview
owner: TBD
sources:
  - crates/dbflux_app/src/rpc_services/**
  - crates/dbflux_app/src/app_state/bootstrap.rs
  - crates/dbflux_ipc/src/**
  - crates/dbflux_driver_ipc/src/**
  - crates/dbflux_driver_host/src/**
  - crates/dbflux_core/src/config/app.rs
verified: 74c1b6547
status: current
---

# RPC services

External processes that DBFlux talks to over local IPC sockets. Each persisted service is a `ServiceConfig` (`crates/dbflux_core/src/config/app.rs:ServiceConfig`) tagged with an `RpcServiceKind` (`Driver`, `AuthProvider`, `SecretProvider`), and at startup it is adapted into a runtime object: a `DbDriver` registered as `rpc:<socket_id>`, a `DynAuthProvider`, or a `DynSecretProvider`.

Use cases:

- Run a database driver in a separate process (`dbflux-driver-host`) or in a third-party host, and use it like a built-in driver.
- Plug in an external auth provider (login, credential resolution, dynamic form options).
- Plug in an external secret provider that resolves a locator to a secret value for a connection.

Canonical context: [ARCHITECTURE.md, IPC/RPC Integration](../../../../ARCHITECTURE.md#ipcrpc-integration). Wire formats and configuration are documented in the published protocol docs and are not copied here:

- [Driver RPC protocol](../../../DRIVER_RPC_PROTOCOL.md)
- [Secret provider RPC protocol](../../../SECRET_PROVIDER_RPC_PROTOCOL.md)
- [RPC services configuration](../../../RPC_SERVICES_CONFIG.md)

## Components (C4 level 3)

```mermaid
flowchart TB
    subgraph storage["dbflux_storage"]
        repo["ServiceRepository<br/>cfg_services, args, env"]
        loader["service_configs::try_load_service_configs"]
    end
    subgraph app["dbflux_app"]
        boot["AppState bootstrap<br/>launch_rpc_services / _auth_providers / _secret_providers"]
        disc["rpc_services::discover_services"]
        adapt["adapt_driver_service<br/>adapt_auth_provider_service<br/>adapt_secret_provider_service"]
        audit["rpc_services::external_audit"]
    end
    subgraph ipc["dbflux_ipc"]
        env["envelope: versions, contracts, negotiation"]
        authc["RpcAuthProvider"]
        secc["RpcSecretProvider"]
        proto["driver / auth / secret protocol DTOs, framing"]
    end
    subgraph drvipc["dbflux_driver_ipc"]
        ipcdrv["IpcDriver"]
        rpcc["RpcClient"]
        ipcconn["IpcConnection"]
    end
    host["dbflux_driver_host<br/>(separate process)"]
    ext["External auth / secret provider hosts"]
    repo --> loader --> boot --> disc --> adapt
    adapt --> ipcdrv
    adapt --> authc
    adapt --> secc
    ipcdrv --> rpcc --> proto
    ipcdrv --> ipcconn --> rpcc
    authc --> proto
    secc --> proto
    rpcc -->|"local socket"| host
    authc -->|"local socket"| ext
    secc -->|"local socket"| ext
    audit -.->|"ExternalAuditEmitter"| rpcc
    audit -.-> authc
```

| Component | Responsibility | Code |
|---|---|---|
| `ServiceConfig`, `RpcServiceKind`, `ServiceRpcApiContract` | Persisted descriptor, kind, declared API contract with per-kind defaults | `crates/dbflux_core/src/config/app.rs` |
| `ServiceRepository`, `try_load_service_configs` | Read and write `cfg_services` plus args and env; map stored kind and contract back to core types | `crates/dbflux_storage/src/service_configs.rs`, `crates/dbflux_storage/src/repositories/services.rs` |
| `discover_services` | Turn each `ServiceConfig` into an `RpcServiceDescriptor` (with launch config) or an `InvalidConfig` diagnostic | `crates/dbflux_app/src/rpc_services/mod.rs` |
| `adapt_*_service` | Gate (enabled, kind, contract, duplicate), probe the service, return a typed outcome | `crates/dbflux_app/src/rpc_services/mod.rs`, `.../secret_provider/mod.rs` |
| `AppState::launch_rpc_*` | Run discovery and adaptation per kind and register results | `crates/dbflux_app/src/app_state/bootstrap.rs` |
| `ExternalAuditSink` | Sanitizes and rate-limits audit frames emitted by external services | `crates/dbflux_app/src/rpc_services/external_audit.rs` |
| `envelope` | `ProtocolVersion`, `RpcApiContract`, supported-version lists, `negotiate_highest_mutual_version` | `crates/dbflux_ipc/src/envelope.rs` |
| `RpcAuthProvider` | Auth-provider client: launch, Hello, login, credentials, dynamic options | `crates/dbflux_ipc/src/auth_provider_client.rs` |
| `RpcSecretProvider` | Secret-provider client: Hello, manifest validation, `GetSecret` | `crates/dbflux_ipc/src/secret_provider/client.rs` |
| `IpcDriver` | `DbDriver` proxy: launch config, host start, probe, `connect_with_secrets` | `crates/dbflux_driver_ipc/src/driver.rs` |
| `RpcClient` | Socket client for driver RPC: Hello, request/response correlation, audit frames | `crates/dbflux_driver_ipc/src/transport.rs` |
| `IpcConnection` | `Connection` proxy over an open session | `crates/dbflux_driver_ipc/src/connection.rs` |
| `dbflux-driver-host` | Process that serves one built-in driver on one socket | `crates/dbflux_driver_host/src/main.rs`, `session.rs` |

## Depends on / used by

- Uses: `interprocess` local sockets with framed messages (`crates/dbflux_ipc/src/framing.rs`, `socket.rs`); per-process auth tokens (`crates/dbflux_ipc/src/auth.rs`); the audit pipeline through `ExternalAuditEmitter`.
- Used by: `AppState` bootstrap (`crates/dbflux_app/src/app_state/bootstrap.rs`), which registers drivers, auth providers and secret providers; the Settings Services section (`crates/dbflux_ui_windows/src/settings/rpc_services.rs`), which edits and saves descriptors through `dbflux_app::config_loader::save_services`.
- The driver-agnostic seam rules still apply: the UI sees an RPC driver as an ordinary `DbDriver` (see [ARCHITECTURE.md](../../../../ARCHITECTURE.md#ipcrpc-integration)).

## Scope notes

- The standalone MCP server also references `RpcServiceKind` (`crates/dbflux_mcp_server/src/state/mod.rs`); that path was not read for this document.

## Open questions

- Owner of this feature: TBD (owner: TBD).
- How the MCP server (`dbflux_mcp_server`) builds its auth-provider registry from services is not documented here. (owner: TBD)

## See also

[Data](data.md) · [States](states.md) · [Flows](flows.md) · [Architecture map](../../README.md) · [ADR 0001 driver-agnostic UI](../../adr/0001-driver-agnostic-ui.md)
