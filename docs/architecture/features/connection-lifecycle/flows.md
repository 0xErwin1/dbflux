---
title: Feature — Connection lifecycle flows
owner: TBD
sources:
  - crates/dbflux_ui_sidebar/src/operations/**
  - crates/dbflux_core/src/pipeline/**
  - crates/dbflux_core/src/connection/manager.rs
  - crates/dbflux_core/src/connection/hook.rs
  - crates/dbflux_app/src/access_manager.rs
  - crates/dbflux_ui_base/src/hook_phase_runner.rs
verified: 74c1b6547
status: current
---

# Flows

Two connect paths exist. `Sidebar::connect_to_profile_inner` picks the pipeline path when `AppState::profile_uses_connect_pipeline` is true (`profile.uses_pipeline()` or an inferable auth profile), otherwise the direct path (`crates/dbflux_ui_sidebar/src/operations/connection/mod.rs`). The summary diagram is in [ARCHITECTURE.md § Connection flow](../../../../ARCHITECTURE.md#connection-flow).

## Connect through the pipeline, with hooks and a tunnel

```mermaid
sequenceDiagram
    autonumber
    actor U as User
    participant S as Sidebar (ConnectRun)
    participant H as run_hook_phase
    participant P as run_pipeline
    participant A as AppAccessManager
    participant T as Tunnel (ssh/proxy/ssm)
    participant D as DbDriver
    participant M as ConnectionManager
    U->>S: connect_to_profile
    S->>S: admit_connect, register stages
    S->>H: PreConnect hooks
    H-->>S: Continue(warnings)
    S->>P: run_pipeline(input)
    P->>P: Authenticating, ResolvingValues
    P->>A: open(access_kind, host, port)
    A->>T: start tunnel
    T-->>A: local port
    A-->>P: AccessHandle
    P-->>S: PipelineOutput
    S->>D: connect_with_overrides (host redirected to local port)
    D-->>S: Connection, then schema()
    S->>H: PostConnect hooks
    H-->>S: Continue(warnings)
    S->>M: apply_connect_profile (add_connection)
    S-->>U: Connected toast
```

Notes:

- The `AccessHandle` is stored as the session's `tunnel_handle`; dropping it shuts the tunnel down (`Tunnel` Drop, `crates/dbflux_tunnel_core/src/lib.rs`, join bounded by `DROP_JOIN_GRACE`).
- `Tunnel::start` first calls `connector.test_connection`, then binds `127.0.0.1:0` (`dbflux_tunnel_core/src/lib.rs:Tunnel::start`).
- `AppAccessManager::open_proxy` returns a direct handle when the proxy is disabled or `no_proxy` matches; `open_managed` supports provider `aws-ssm` only under feature `aws`, otherwise errors "Unknown managed access provider" (`access_manager.rs`).
- `add_connection` assigns a new session generation, clears per-session caches and the previous connect failure, and resolves `MutationPolicy` with the write-privilege probe (`manager.rs:ConnectionManager::add_connection`).
- Schema fetch failure does not fail the connect (see [states](states.md)).

## Direct path differences

`ConnectProfileParams::execute` (`manager.rs`) replaces the pipeline: it rejects proxy + SSH tunnel together (`"Cannot use proxy and SSH tunnel simultaneously on the same connection"`), reads the password (override, else keyring when `save_password`; a keyring read error fails the connect), optionally starts a proxy tunnel through the injected `CreateTunnelFn` (`dbflux_app::proxy::create_proxy_tunnel`) unless `no_proxy` matches, then calls `connect_with_secrets`. The SSH tunnel on this path is opened by the driver using `ssh_secret`.

> Inferred: the `CreateTunnelFn` callback exists because `dbflux_core` cannot depend on `dbflux_proxy` (doc comment in `crates/dbflux_app/src/proxy.rs`).

## Failure and abort paths (connect)

```mermaid
sequenceDiagram
    autonumber
    participant S as ConnectRun
    participant H as run_hook_phase
    participant P as run_pipeline
    participant D as DbDriver
    participant M as ConnectionManager
    S->>H: PreConnect hooks
    alt hook failed with Disconnect
        H-->>S: Aborted(error)
        S->>S: publish Failed(pre_connect_hook), fail_connect(Hook)
    else cancelled
        H-->>S: Cancelled
        S->>S: cancel_connect or fail_connect with hook-cancelled label
    else ok
        H-->>S: Continue
    end
    S->>P: run_pipeline
    alt stage error
        P-->>S: PipelineError(stage)
        S->>S: publish Failed(stage), audit failure, fail_connect
    else cancelled login
        P-->>S: PipelineError stage cancelled
        S->>S: audit cancelled, cancel_connect
    end
    S->>D: connect
    alt driver error
        D-->>S: error
        S->>M: record_connect_failure via fail_connect, forget password
    end
    S->>H: PostConnect hooks
    alt Aborted
        H-->>S: Aborted
        S->>S: fail_connect(Hook); connection and tunnel dropped, not registered
    end
```

- `fail_connect` finishes the attempt, calls `ConnectionManager::record_connect_failure(profile_id, message)` and reports via `report_error` with an `ErrorKind` (`Hook`, `Driver`, ...) (`operations/pipeline.rs:fail_connect`). The failure is cleared by a new attempt, a successful connect, a profile edit or `dismiss_connect_failure` (doc on `ConnectionManager.connect_failures`).
- A cancel that arrives while the driver connects or during PostConnect hooks drops the connection and tunnel and calls `abandon_cancelled_connect` (`operations/pipeline.rs`).
- Direct path SSH passphrase failure re-opens the passphrase modal via `pending_tunnel_auth_profile_id` and evicts the cached passphrase (`connection/direct.rs:fail_driver_connect`); the exact error test that triggers it was not read.
- Retries: no automatic retry in the code read. `reconnect_profile_after_edit` disconnects, polls up to 50 x 100 ms for the profile to clear, then connects again (`operations/connection/mod.rs`).

## Disconnect

```mermaid
sequenceDiagram
    autonumber
    actor U as User
    participant S as Sidebar.disconnect_profile
    participant H as run_hook_phase
    participant M as ConnectionManager
    participant X as teardown thread
    U->>S: request_disconnect
    alt a query is running
        S-->>U: RequestActiveQueryDisconnect prompt
    end
    S->>H: PreDisconnect hooks
    alt Aborted or Cancelled
        H-->>S: stop; task failed, session kept
    end
    S->>S: audit connection.disconnect
    S->>M: AppState::disconnect (remove session)
    M->>X: spawn teardown_connected
    S->>X: wait (deadline 30 s, cancel short-circuits)
    S->>S: cancel_detached_hook_tasks
    S->>H: PostDisconnect hooks
    H-->>S: Continue(warnings)
    S-->>U: Disconnected toast (warning count)
```

- `ConnectionManager::disconnect` removes the session and bookkeeping (generations, revisions, database lists, session password) and returns the teardown `JoinHandle`; dropping the handle detaches it (`manager.rs`).
- `AppState::disconnect` also evicts the metric catalog and remote dashboard caches for the profile (`dbflux_app/src/app_state/mod.rs`).
- Teardown ordering exists because detached hook processes may own the tunnel the driver's kill connection uses, and post-disconnect hooks should see a closed connection (comment in `operations/connection/mod.rs`).
- Shutdown: `ConnectionManager::close_all_connections` spawns a teardown per connection and advances `ShutdownPhase::CancellingTasks` to `ClosingConnections`; no hooks run there in the code read.

## Open questions

- Do PreDisconnect/PostDisconnect hooks run on application shutdown? `close_all_connections` runs none; the app-level shutdown path was not read. (owner: TBD)
- Timeouts for tunnel establishment and for hooks without `timeout_ms`: TBD (owner: TBD).
