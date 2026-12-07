---
title: Feature — Connection lifecycle states
owner: TBD
sources:
  - crates/dbflux_core/src/pipeline/mod.rs
  - crates/dbflux_core/src/connection/hook.rs
  - crates/dbflux_core/src/connection/manager.rs
  - crates/dbflux_core/src/core/task/mod.rs
  - crates/dbflux_ui_base/src/hook_phase_runner.rs
  - crates/dbflux_ui_sidebar/src/operations/**
verified: 74c1b6547
status: current
---

# States

There is no single "connection status" enum. A profile is *connected* when `ConnectionManager.connections` contains its id (`prepare_connect_profile` returns `PrepareConnectError::AlreadyConnected` for a second connect) and *pending* while a task target `TaskTarget::connection(profile_id)` is claimed (`crates/dbflux_ui_sidebar/src/operations/connection/direct.rs:admit_direct_connect`). The lifecycle is carried by four enums below.

## Connect pipeline (`PipelineState`)

`crates/dbflux_core/src/pipeline/mod.rs:PipelineState`; the watch channel starts at `Idle` (`pipeline_state_channel`). The direct path publishes only `Connected`/`Failed`/`Cancelled` plus hook states: its receiver is dropped and publishing is a no-op (`direct.rs:connect_directly`).

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Authenticating: auth provider and auth profile present
    Authenticating --> WaitingForLogin: session Expired or LoginRequired
    WaitingForLogin --> ResolvingValues: login ok
    Authenticating --> ResolvingValues: session Valid
    Idle --> ResolvingValues: no auth provider
    ResolvingValues --> OpeningAccess: values resolved
    OpeningAccess --> Connecting: AccessHandle opened
    Connecting --> FetchingSchema: driver connected, not cancelled
    FetchingSchema --> Connected: installed
    Connecting --> Failed: driver error
    OpeningAccess --> Failed: access error
    ResolvingValues --> Failed: resolution error
    Authenticating --> Failed: auth error
    WaitingForLogin --> Cancelled: user cancel
    Connected --> [*]
    Failed --> [*]
    Cancelled --> [*]
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| Idle | Authenticating | `run_auth_stage` | provider and auth profile both present | `pipeline/mod.rs:run_auth_stage` |
| Authenticating | WaitingForLogin | `validate_session` returns Expired/LoginRequired | — | `pipeline/mod.rs:run_auth_stage` |
| any pipeline state | Cancelled | `cancel.check_pipeline()` or login raced against `cancel.cancelled()` | token cancelled | `pipeline/mod.rs:run_pipeline`, `PipelineError::cancelled` |
| ResolvingValues | OpeningAccess | `resolve_profile_values` ok | — | `pipeline/mod.rs:run_pipeline` |
| OpeningAccess | Connecting | `AccessManager::open` ok | — | `connect_driver_blocking` in `operations/pipeline.rs` |
| Connecting | FetchingSchema | driver connect ok | cancel token not set | `operations/pipeline.rs:connect_driver_blocking` |
| FetchingSchema | Connected | `install_connection` | — | `operations/pipeline.rs:install_connection` |
| any | Failed{stage,error} | stage error | stage ids `authentication`, `value_resolution`, `access`, `driver_connect`, `schema_fetch`, `pre_connect_hook`, `post_connect_hook` | `PipelineError::*`, `HookStage` |

A schema fetch failure does not reach `Failed`: the attempt continues, the `FetchingSchema` stage is marked failed and an error is reported (`operations/pipeline.rs:connect_driver`).

## Connect stage task (`TaskStatus` per `ConnectStage`)

`ConnectStage` = `PreConnectHooks, Authenticating, ResolvingValues, OpeningAccess, ConnectingDriver, FetchingSchema, PostConnectHooks` (`crates/dbflux_ui_sidebar/src/operations/connect_stages.rs`). Each applicable stage is registered as a child task; statuses come from `TaskStatus` (`crates/dbflux_core/src/core/task/mod.rs`).

```mermaid
stateDiagram-v2
    [*] --> Pending: registered up front
    Pending --> Running: pipeline reaches the stage
    Pending --> Skipped: parent cancelled before start
    Running --> Completed: next stage begins or attempt ends
    Running --> Failed: stage error
    Running --> Cancelling: cancel requested
    Cancelling --> Cancelled: worker stopped
    Completed --> [*]
    Failed --> [*]
    Cancelled --> [*]
    Skipped --> [*]
```

Cancelling a stage cancels the attempt (stages are registered with `cancels_parent`); the attempt reads `Cancelling` until the worker stops (`connect_stages.rs` module doc).

## Hook phase outcome

Two result types exist for the same idea:

- `HookPhaseOutcome { Success, Aborted, CompletedWithWarnings }` from `HookRunner::run_phase` (`hook.rs`), used by the MCP server.
- `HookPhaseState { Continue{warnings}, Aborted{error}, Cancelled }` from `run_hook_phase` (`hook_phase_runner.rs`), used by the GUI.

```mermaid
stateDiagram-v2
    [*] --> RunningHook: next enabled hook
    RunningHook --> RunningHook: hook succeeded
    RunningHook --> RunningHook: failed, on_failure Warn (warning kept)
    RunningHook --> RunningHook: failed, on_failure Ignore (logged)
    RunningHook --> Aborted: failed, on_failure Disconnect
    RunningHook --> Cancelled: cancel token fired (GUI runner)
    RunningHook --> Aborted: detached PreConnect hook without ready_signal (GUI runner)
    RunningHook --> Done: no hooks left
    Done --> Continue: no warnings (Success)
    Done --> ContinueWithWarnings: warnings (CompletedWithWarnings)
    Aborted --> [*]
    Cancelled --> [*]
    Continue --> [*]
    ContinueWithWarnings --> [*]
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| RunningHook | Aborted | hook failed | `HookFailureMode::Disconnect` | `hook.rs:HookRunner::run_phase`; `hook_phase_runner.rs:HookPhasePolicy::record` |
| RunningHook | RunningHook | hook failed | `Warn` pushes `failure_message` to warnings; `Ignore` only `log::warn!` | same |
| RunningHook | Cancelled | parent or hook token cancelled | GUI only | `hook_phase_runner.rs:run_hook_phase_with_executor` |
| RunningHook | Aborted | `phase == PreConnect && hook.is_detached() && hook.ready_signal.is_none()` | GUI only | `hook_phase_runner.rs:run_hook_phase_with_executor` |
| RunningHook | Aborted | detached PreConnect hook ready, but `host:port` does not accept connections within 15 s | only when `HookContext::pre_connect_probe_endpoint()` is `Some` | `hook_phase_runner.rs:wait_for_hook_endpoint_ready` |
| any | skipped | hook `enabled == false` | — | both runners |

## Disconnect (task)

Disconnect runs as a `TaskKind::Disconnect` task (`operations/connection/mod.rs:disconnect_profile`):

```mermaid
stateDiagram-v2
    [*] --> PreDisconnectHooks
    PreDisconnectHooks --> TaskFailed: Aborted (connection stays registered)
    PreDisconnectHooks --> TaskFailed: Cancelled by hook
    PreDisconnectHooks --> Disconnecting: Continue
    Disconnecting --> WaitingTeardown: ConnectionManager::disconnect removed the session
    WaitingTeardown --> PostDisconnectHooks: thread joined, or 30 s deadline (warning)
    PostDisconnectHooks --> TaskFailed: Aborted or Cancelled
    PostDisconnectHooks --> TaskCompleted: Continue
    TaskFailed --> [*]
    TaskCompleted --> [*]
```

## Findings

- A `PreDisconnect` hook with `on_failure = Disconnect` (the default) aborts the *disconnect*: the task fails and the session stays registered (`operations/connection/mod.rs:disconnect_profile`, early `return` after `fail_task`). The policy name reads as the opposite for this phase. > Inferred: the name was chosen for the connect phases; confirm whether keeping the session open on PreDisconnect failure is intended.
- A `PostDisconnect` abort fails the task after the connection is already gone, so the session is closed but the task reads failed.
- The 30 s teardown wait and the 15 s endpoint probe are constants in code (`TEARDOWN_DEADLINE`, the `start.elapsed() > Duration::from_secs(15)` check); whether they are policy is an open question.

## Open questions

- Should `HookPhaseOutcome` and `HookPhaseState` converge into one type? (owner: TBD)
- Intended semantics of `Disconnect` failure mode in disconnect phases. (owner: TBD)
