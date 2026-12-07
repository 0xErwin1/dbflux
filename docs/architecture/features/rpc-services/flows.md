---
title: RPC services — flows
owner: TBD
sources:
  - crates/dbflux_app/src/app_state/bootstrap.rs
  - crates/dbflux_app/src/rpc_services/**
  - crates/dbflux_driver_ipc/src/**
  - crates/dbflux_driver_host/src/main.rs
  - crates/dbflux_ipc/src/auth_provider_client.rs
  - crates/dbflux_ipc/src/secret_provider/**
verified: 74c1b6547
status: current
---

# Flows

Message shapes and per-version differences are in the [Driver RPC protocol](../../../DRIVER_RPC_PROTOCOL.md) and [Secret provider RPC protocol](../../../SECRET_PROVIDER_RPC_PROTOCOL.md). Lifecycle context: [states](states.md).

## 1. Startup discovery, launch and handshake (driver)

```mermaid
sequenceDiagram
    autonumber
    participant B as AppState bootstrap
    participant S as dbflux_storage
    participant D as rpc_services
    participant I as IpcDriver
    participant H as dbflux-driver-host
    B->>S: load_service_configs
    S-->>B: ServiceConfig list
    B->>D: discover_services
    alt invalid launch config
        D-->>B: InvalidConfig diagnostic (stage Config)
    else valid
        D-->>B: RpcServiceDescriptor
        B->>D: adapt_driver_service
        D->>I: probe_driver(socket_id, launch)
        I->>H: spawn host if socket not live
        H-->>I: socket live (within startup_timeout)
        I->>H: Hello(supported_versions, auth_token)
        H->>H: check token, pick highest mutual version
        H-->>I: Hello(selected_version, kind, metadata, form)
        I-->>D: probe result
        D-->>B: Registered rpc:socket_id
    end
    Note over B: ProbeFailed stores a diagnostic keyed by socket_id
```

Grounding:

- Load and kind mapping: `crates/dbflux_storage/src/service_configs.rs:try_load_service_configs`; bootstrap passes the audit emitter (`bootstrap.rs` around `launch_rpc_services`, `init_audit_backend`).
- Launch args: a default `dbflux-driver-host` command requires `--driver` and `--socket` equal to `socket_id` (`IpcDriver::build_launch_config`, tests in `driver.rs`).
- Host start: `IpcDriver::ensure_host_running_for` spawns the program with `startup_timeout`, and injects the process auth token into `DRIVER_RPC_AUTH_TOKEN_ENV` explicitly (`driver.rs`).
- Version choice: `RpcClient::perform_hello` sends `driver_rpc_supported_versions()`; the host picks `negotiate_highest_mutual_version`; the client then checks the selected version is in its own list and has the same major (`transport.rs:validate_hello_selected_version`). From then on every request carries the negotiated version and every response must echo it (`validate_response_protocol_version`).
- Host side: it exits at startup without an auth token (fail-closed, `main.rs`), and `is_hello_authorized` rejects a missing or wrong token.

Auth providers follow the same shape with `RpcAuthProvider::probe` and the `AuthProviderRpc` family; secret providers with `RpcSecretProvider::probe`, which also validates the manifest (`validate_manifest`, reserved ids `aws-secrets-manager` and `aws-ssm`).

### Failure paths

| Failure | Result | Code |
|---|---|---|
| Missing `--driver`/`--socket`, mismatch, zero timeout | `InvalidConfig`, stage `Config` | `discover_services` |
| Host binary cannot start, exits before the socket is ready, or is not ready in time | `ProbeFailed`, stage `Launch` | `classify_driver_probe_failure_stage` |
| Hello rejected, no mutual version, bad selected version | `ProbeFailed`, stage `Probe` | `adapt_driver_service_with` |
| Auth/secret declared family or major differs | `Incompatible`, stage `Compatibility` | `validate_auth_provider_contract`, `validate_secret_provider_contract` |
| Invalid secret manifest | `ProbeFailed` with "invalid manifest" | `RpcSecretProvider::probe` |
| Duplicate id | skipped with a warning | `Skipped*Duplicate` |

No retry of a failed probe was found at startup; the descriptor stays unregistered until the next bootstrap.

## 2. A driver query over RPC

```mermaid
sequenceDiagram
    autonumber
    participant UI as UI / query runner
    participant C as IpcConnection
    participant R as RpcClient
    participant H as dbflux-driver-host
    participant X as Hosted driver
    UI->>C: execute(QueryRequest)
    C->>C: reject_protected_query
    alt refused locally
        C-->>UI: DbError
    else allowed
        C->>R: execute(session_id, request)
        R->>R: lock stream, assign request_id
        R->>H: Execute(QueryRequestDto) at negotiated version
        H->>X: Connection::execute
        opt host emits audit frames
            H-->>R: EmitAuditEvent (not done)
            R->>R: forward to ExternalAuditEmitter if capability and emitter present
        end
        alt ok
            H-->>R: ExecuteResult / WithTruncation / ResultSets
            R-->>C: QueryResult
            C-->>UI: QueryResult
        else driver error
            H-->>R: Error(message)
            R-->>UI: DbError (QueryFailed)
        end
    end
```

Grounding:

- The session comes from `IpcDriver::connect_with_secrets`: `ensure_host_running`, `RpcClient::connect_with_audit` (Hello), then `open_session` with the profile JSON and optional password and SSH secret; the response yields `session_id` and metadata for `IpcConnection::new` (`driver.rs`).
- `RpcClient::send_raw` holds the single stream lock across send and the receive loop, so request ids are assigned and matched atomically; a response with another id is a protocol error (`transport.rs`).
- Error mapping `RpcError` to `DbError`: `Timeout` to `DbError::Timeout`, `Driver` and `Protocol` to `QueryFailed`, `UnsupportedMethod` to `NotSupported`, `ConnectionFailed` to `ConnectionFailed`, `Io` to `IoError` (`transport.rs`, `impl From<RpcError> for DbError`).
- Cancellation uses `execute_with_handle` plus `cancel(handle)` / `cancel_active` on the same client (`connection.rs`).
- `reject_protected_query` (`connection.rs`) refuses, with `DbError::NotSupported`, a request that sets a row limit when the session does not forward one, sets a statement timeout, or asks for read-only enforcement, because an IPC driver cannot certify them.

Failure paths: a broken socket surfaces as `RpcError::Io`; no reconnect or retry was found in `RpcClient` for an established stream (`send_raw` returns the error). A new `connect_with_secrets` is a new Hello and a new session.

## 3. FetchDynamicOptions with secret stripping (auth provider)

```mermaid
sequenceDiagram
    autonumber
    participant UI as Auth profile form
    participant P as RpcAuthProvider
    participant H as Auth-provider host
    UI->>P: fetch_dynamic_options(profile, field_id, raw_dependencies, session)
    alt selected version below 1.2
        P-->>UI: Permanent("does not support FetchDynamicOptions")
    else supported
        P->>P: build_fetch_dependencies
        Note over P: drop Password and WriteOnly values unless opt-in and listed in depends_on
        P->>P: profile_to_wire_json (re-merges secret_fields)
        P->>H: connect, FetchDynamicOptions(profile_json, field_id, dependencies, session)
        alt DynamicOptions
            H-->>P: DynamicOptions
            P-->>UI: options
        else Error
            H-->>P: Error(message)
            P-->>UI: Permanent(message)
        else transport or empty
            P-->>UI: Transient(error) or SessionExpired
        end
    end
```

Rules (`crates/dbflux_ipc/src/auth_provider_client.rs:build_fetch_dependencies`):

- A dependency whose form field kind is `Password` or `WriteOnly` is sent only when the provider's Hello set `secret_dependency_opt_in` (v1.2+) and the field id is in the target field's `depends_on`. Non-secret dependencies are always sent.
- `profile_to_wire_json` re-merges `AuthProfile::secret_fields` into the profile JSON; the doc comment calls this the single boundary where those secrets are exposed to an external provider. Note this is separate from the dependency map, so the profile payload itself carries secret fields.
- Per request, `dispatch_request_loop` caps frames at 1000 and total time at 60 s; `EmitAuditEvent` frames are routed to the audit emitter only when `audit_emit_opt_in` is set and are never returned as responses.

> Inferred: the 1000-frame and 60-second caps are code constants (`MAX_INTERMEDIATE_FRAMES`, `PER_REQUEST_DEADLINE`), not documented policy; their rationale is not recorded.

## 4. Secret provider GetSecret (summary)

`RpcSecretProvider::get_secret_with_credentials` builds the request (rejects `json_key` when the manifest lacks the capability; requires credentials when `auth_profile_dependency` is `Required`), runs the exchange on a worker thread raced against `manifest.request_timeout`, and maps outcomes to `ProviderError` with a correlation id (`secret_provider/client.rs`). Transport failures and timeouts are marked retriable; `Locked` and `Unavailable` carry a recovery hint. Messages from the provider are stripped of control characters and truncated (`sanitize_provider_message`).

## Open questions

- `crates/dbflux_driver_host/src/session.rs` also defines `reject_protected_query`; its relation to the proxy-side check was not compared. (owner: TBD)
- Are the 1000-frame and 60-second auth-provider limits, and the secret manifest timeout bounds (`MIN_REQUEST_TIMEOUT_MS`, `MAX_REQUEST_TIMEOUT_MS`), intended policy? (owner: TBD)
- Should a dropped driver stream trigger reconnect instead of a new connection? (owner: TBD)
