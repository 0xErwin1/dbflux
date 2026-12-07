---
title: Glossary
owner: TBD
sources:
  - crates/dbflux_core/src/**
  - crates/dbflux_ui_document/src/**
  - crates/dbflux_components/src/result_panel/**
  - crates/dbflux_app/src/rpc_services/**
  - crates/dbflux_policy/src/**
  - crates/dbflux_approval/src/**
  - crates/dbflux_mcp/src/**
verified: 74c1b6547
status: current
---

# Glossary

Terms used across the architecture docs. Paths are relative to the crate named in the row; each feature page explains the term in context.

## Platform

| Term | Meaning | Not to be confused with | In code |
|---|---|---|---|
| ReleaseChannel | Stable, Rc or Nightly, derived once from the compiled version; drives app id, display name and DB file | A git branch | `dbflux_core/src/release_channel.rs` |
| App-control socket | Local IPC channel between the running GUI and CLI launches or `dbflux mcp` | The RPC service sockets | `dbflux_ipc/src/socket.rs:socket_name` |
| Dispatch | CLI outcome: exit with a code or hand off to the GUI | | `dbflux_cli/src/interface.rs:Dispatch` |
| Telemetry admission | CI job that registers a published build with the telemetry collector | | `.github/workflows/release.yml` (`telemetry-admission`) |

## Connections ([connection-lifecycle](features/connection-lifecycle/README.md))

| Term | Meaning | Not to be confused with | In code |
|---|---|---|---|
| ConnectionProfile | Saved definition of a connection | ConnectedProfile (the live session) | `dbflux_core/src/connection/profile.rs` |
| ConnectedProfile | Live session plus its caches | ConnectionProfile | `dbflux_core/src/connection/manager.rs` |
| AuthProfile | Provider-agnostic cloud or SSO auth profile; secrets live in the keyring | | `dbflux_core/src/auth/types.rs` |
| ValueRef | Source of a dynamic field: Literal, Env, Dotenv, File, Secret, Parameter, Auth | | `dbflux_core/src/values/mod.rs` |
| AccessKind | How the database is reached: Direct, Ssh, Proxy, Managed | | `dbflux_core/src/access/mod.rs` |
| AccessHandle | RAII handle holding the local tunnel port open | | `dbflux_core/src/access/mod.rs` |
| Tunnel | RAII local forwarder for SSH, proxy or SSM access | | `dbflux_tunnel_core` |
| Connect pipeline | Stages Authenticating → ResolvingValues → OpeningAccess, observable as PipelineState | | `dbflux_core/src/pipeline/mod.rs:run_pipeline` |
| ConnectStage | A pipeline stage shown as a child task in the Tasks panel | | `dbflux_ui_sidebar` (`connect_stages.rs`) |
| Session generation | Monotonic counter that fences stale async results after reconnect | | `dbflux_core/src/connection/manager.rs:ConnectionManager` |
| Hook phase | PreConnect, PostConnect, PreDisconnect, PostDisconnect | | `dbflux_core/src/connection/hook.rs:HookPhase` |
| HookFailureMode | Disconnect (abort), Warn, Ignore | | `dbflux_core/src/connection/hook.rs` |
| Detached hook | Long-lived hook process; as PreConnect it must emit `ready_signal` | | `dbflux_core/src/connection/hook.rs:HookExecutionMode` |

## Documents ([document-system](features/document-system/README.md))

| Term | Meaning | Not to be confused with | In code |
|---|---|---|---|
| Document | An open tab entity wrapped in a PaneHandle | A saved script file | `dbflux_ui_document/src/pane.rs` |
| PaneHandle | `!Clone` closure-erasing shell over a document entity ([ADR 0003](adr/0003-panehandle-document-shell.md)) | | `dbflux_ui_document/src/pane.rs:PaneHandle` |
| Tab | `#[non_exhaustive]` enum with the single variant `Pane` | | `dbflux_ui_document/src/tab_manager.rs:Tab` |
| TabManager | Owns tabs, the active tab, MRU order and per-document subscriptions | | `dbflux_ui_document/src/tab_manager.rs` |
| DocumentEvent | The one event enum all documents emit | TabManagerEvent | `dbflux_ui_document/src/handle.rs` |
| DocumentKey | Identity used to deduplicate tabs | | `dbflux_ui_document/src/dedup.rs` |
| DocumentState | Clean, Modified, Executing, Loading, Error | Dirtiness (read from `change_summary`) | `dbflux_ui_document/src/types.rs` |
| CloseDisposition / QuitDisposition | A document's answer to close or quit | | `dbflux_ui_document/src/pane.rs` |
| ResultPanel / ViewHandle | Shared chrome host for result views, and the shell of one hosted view | | `dbflux_components/src/result_panel/mod.rs` |
| ToolbarSegment | A chrome slot positioned Left, Center or Right by index | | `dbflux_components/src/result_panel/mod.rs` |
| Session manifest | Persisted list of open code tabs | | `dbflux_storage` (`state/sessions.rs:WorkspaceSessionManifest`) |

## RPC services ([rpc-services](features/rpc-services/README.md))

| Term | Meaning | Not to be confused with | In code |
|---|---|---|---|
| RPC service | External process reached over a local socket, persisted as a descriptor | A built-in driver | `ServiceConfig` |
| RpcServiceKind | Driver, AuthProvider, SecretProvider | | `dbflux_core::config::app::RpcServiceKind` |
| Socket id | Service identity and socket name; a driver's registry id is `rpc:<socket_id>` | | `ServiceConfig::socket_id`, `rpc_registry_id` |
| Adaptation | Probing a descriptor and turning it into a driver, auth provider or secret provider | | `dbflux_app/src/rpc_services/mod.rs:adapt_*_service` |
| Managed host / driver host | `dbflux-driver-host` process DBFlux spawned for one built-in driver and will shut down | | `dbflux_driver_ipc/src/driver.rs:shutdown_managed_hosts`, `dbflux_driver_host` |
| Hello handshake | First message: version negotiation plus auth token | | `perform_hello`, `negotiate_highest_mutual_version` |
| API contract | Family plus major.minor; compatible when family and major match | Protocol version in Hello | `RpcApiContract`, `ServiceRpcApiContract` |
| secret_dependency_opt_in | Provider flag that lets secret dependency values reach `FetchDynamicOptions` | | `build_fetch_dependencies` |

## MCP governance ([mcp-governance](features/mcp-governance/README.md))

| Term | Meaning | Not to be confused with | In code |
|---|---|---|---|
| Trusted client | MCP client id (plus optional issuer) allowed to connect; not a cryptographic identity | | `dbflux_policy::TrustedClient` |
| Execution classification | Seven-level risk class: Metadata, Read, Write, Destructive, AdminSafe, Admin, AdminDestructive | DangerousQueryKind (editor warnings) | `dbflux_policy::ExecutionClassification` |
| Tool policy | Allowed tools plus an Allow, Ask or Deny decision per class | Policy role | `dbflux_policy::ToolPolicy` |
| Policy role | Named bundle of policy ids | | `dbflux_policy::PolicyRole` |
| Policy decision | Allow, RequireApproval or Deny(reason) | Class decision | `PolicyDecision` |
| Built-in policy | In-memory `builtin/*` roles and policies, never persisted | | `dbflux_mcp::built_ins` |
| Execution plan / pending execution | A call held for a human decision, and its queued row | | `dbflux_approval::ExecutionPlan`, `PendingExecution` |
| Approval consumption | One approval authorizes exactly one identical call | | `PendingExecutionStore::consume_approved` |
| Human-only approval tools | `approve_execution` and `reject_execution`, always denied over MCP | | `HUMAN_ONLY_APPROVAL_TOOLS` |
| Governance middleware | Wraps each tool handler with authorize, run, audit | | `GovernanceMiddleware` |
| Correlation id | Links the authorize and execution audit events of one call, and a toast to its audit row | | `EventRecord.correlation_id` |
