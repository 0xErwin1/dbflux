---
title: Feature — Connection lifecycle and hooks
owner: TBD
sources:
  - crates/dbflux_core/src/connection/**
  - crates/dbflux_core/src/pipeline/**
  - crates/dbflux_core/src/access/**
  - crates/dbflux_app/src/access_manager.rs
  - crates/dbflux_app/src/proxy.rs
  - crates/dbflux_app/src/hook_executor.rs
  - crates/dbflux_ui_base/src/hook_phase_runner.rs
  - crates/dbflux_ui_sidebar/src/operations/**
  - crates/dbflux_tunnel_core/src/**
  - crates/dbflux_ssh/src/**
  - crates/dbflux_proxy/src/**
  - crates/dbflux_ssm/src/**
verified: 74c1b6547
status: current
---

# Connection lifecycle and hooks

Connecting a saved profile end to end: resolve the profile, run PreConnect hooks, authenticate and resolve values, open access (direct, SSH, proxy, SSM), open the driver connection, run PostConnect hooks and install the session. Disconnect runs the mirror image with PreDisconnect and PostDisconnect hooks.

Overview diagrams already live in [ARCHITECTURE.md § Connection flow](../../../../ARCHITECTURE.md#connection-flow), [§ Auth & Access Pipeline](../../../../ARCHITECTURE.md#auth--access-pipeline), [§ Tunnel Infrastructure](../../../../ARCHITECTURE.md#tunnel-infrastructure) and [§ Connection Hooks](../../../../ARCHITECTURE.md#connection-hooks). This page adds the component view, persisted data, states and failure paths, and does not repeat that prose.

Use cases:

- Connect a profile, directly or through the auth/value/access pipeline.
- Run user hooks around connect and disconnect, with a per-hook failure policy.
- Tunnel to the database through SSH, an HTTP/SOCKS proxy or AWS SSM.
- Disconnect, waiting for teardown before post-disconnect hooks.

## Components (C4 level 3)

```mermaid
flowchart TB
    subgraph ui["UI crates"]
        sidebar["Sidebar operations<br/>connect_directly / connect_via_pipeline / disconnect_profile"]
        hpr["run_hook_phase<br/>(dbflux_ui_base)"]
    end
    subgraph app["dbflux_app"]
        appstate["AppState<br/>prepare_pipeline_input, resolve_profile_hooks"]
        am["AppAccessManager"]
        exec["CompositeExecutor"]
    end
    subgraph core["dbflux_core"]
        cm["ConnectionManager"]
        cpp["ConnectProfileParams::execute"]
        pipe["run_pipeline"]
        runner["HookRunner"]
        profiles["ProfileManager / ItemManager"]
    end
    subgraph tun["Tunnel crates"]
        tc["dbflux_tunnel_core::Tunnel"]
        ssh["dbflux_ssh"]
        prox["dbflux_proxy"]
        ssm["dbflux_ssm"]
    end
    sidebar --> appstate
    sidebar --> hpr --> exec
    sidebar --> cpp
    sidebar --> pipe
    appstate --> profiles
    appstate --> cm
    pipe --> am
    cpp -->|"create_proxy_tunnel"| prox
    am --> ssh --> tc
    am --> prox --> tc
    am --> ssm
    exec --> runner
    sidebar -->|"apply_connect_profile"| cm
```

| Component | Responsibility | Code |
|---|---|---|
| `ProfileManager` | In-memory list of `ConnectionProfile` with per-profile load errors; does not persist itself | `crates/dbflux_core/src/connection/profile_manager.rs:ProfileManager` |
| `ItemManager<T>` | In-memory CRUD for auth profiles, SSH tunnels, proxies | `crates/dbflux_core/src/connection/item_manager.rs:ItemManager` |
| `ConnectionManager` | Holds live `ConnectedProfile` sessions, generations, connect failures, session passwords; `prepare_connect_profile`, `add_connection`, `disconnect` | `crates/dbflux_core/src/connection/manager.rs:ConnectionManager` |
| `ConnectProfileParams::execute` | Direct-path connect: proxy-vs-SSH exclusivity, optional proxy tunnel, keyring password, `connect_with_secrets` | `crates/dbflux_core/src/connection/manager.rs:ConnectProfileParams` |
| `run_pipeline` | Pipeline-path stages: Authenticating, ResolvingValues, OpeningAccess | `crates/dbflux_core/src/pipeline/mod.rs:run_pipeline` |
| `AccessManager` / `AppAccessManager` | Opens `AccessKind::{Direct, Ssh, Proxy, Managed}` and returns an RAII `AccessHandle` | `crates/dbflux_core/src/access/mod.rs`, `crates/dbflux_app/src/access_manager.rs` |
| `Tunnel` + `TunnelConnector` | Local listener plus forwarding thread, shut down on drop | `crates/dbflux_tunnel_core/src/lib.rs:Tunnel` |
| `SshTunnel`, `ProxyTunnel`, `SsmTunnel` | Protocol-specific tunnels | `crates/dbflux_ssh/src/lib.rs`, `crates/dbflux_proxy/src/lib.rs`, `crates/dbflux_ssm/src/process.rs` |
| `HookRunner::run_phase` | Synchronous phase runner returning `HookPhaseOutcome`; used by the MCP server | `crates/dbflux_core/src/connection/hook.rs:HookRunner`, `crates/dbflux_mcp_server/src/server.rs:execute_connection_hook_phase` |
| `run_hook_phase` | Async phase runner for the GUI: tasks, audit rows, detached hooks, returns `HookPhaseState` | `crates/dbflux_ui_base/src/hook_phase_runner.rs:run_hook_phase` |
| `CompositeExecutor` | Routes `Command`/`Script` to `ProcessExecutor` and `Lua` to `LuaExecutor` (feature `lua`) | `crates/dbflux_app/src/hook_executor.rs` |
| `ConnectAttempt` / `ConnectStage` | One parent task with a child task per stage, so the Tasks panel shows the pipeline | `crates/dbflux_ui_sidebar/src/operations/connect_stages.rs` |

## Depends on / used by

- Uses: driver registry (`DbDriver::connect_with_secrets`, `connect_with_overrides`), `SecretStore` keyring, `DynAuthProvider` registry, audit service (connect and hook events), task manager.
- Used by: sidebar connect/disconnect actions, the MCP server (`dbflux_mcp_server`, runs `HookRunner` itself), schema and document features that read `ConnectedProfile`.

> Inferred: two parallel orchestrators exist (the GUI one in `dbflux_ui_sidebar` + `dbflux_ui_base`, and the MCP server's `execute_connection_hook_phase`) that share `ConnectionHook` and the failure-mode semantics but not the runner code. Whether that duplication is intended is an open question.

## See also

[Data](data.md) · [States](states.md) · [Flows](flows.md) · [Glossary](../../glossary.md)

## Open questions

- Owner of this feature: TBD (owner: TBD).
- Is the duplicated hook-phase logic (`HookRunner::run_phase` vs `HookPhasePolicy::record`) intended to stay in two places? (owner: TBD)
