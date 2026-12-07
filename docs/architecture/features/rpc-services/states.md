---
title: RPC services — states
owner: TBD
sources:
  - crates/dbflux_app/src/rpc_services/**
  - crates/dbflux_app/src/app_state/bootstrap.rs
  - crates/dbflux_driver_ipc/src/driver.rs
  - crates/dbflux_ipc/src/auth_provider_client.rs
  - crates/dbflux_driver_host/src/main.rs
verified: 74c1b6547
status: current
---

# States

The code has no persisted status column and no status enum for a service. Two lifecycles are modeled implicitly and documented here: the startup adaptation outcome of a descriptor, and the managed host process plus protocol handshake. Neither is stored.

## Service adaptation at startup

The enums `DriverServiceAdaptation`, `AuthProviderServiceAdaptation` and `SecretProviderServiceAdaptation` (`crates/dbflux_app/src/rpc_services/mod.rs`, `.../secret_provider/mod.rs`) are the outcome states. Gates run in the order shown (drivers check duplicates before the probe, auth and secret providers after it).

```mermaid
stateDiagram-v2
    [*] --> Discovered: discover_services
    Discovered --> InvalidConfig: launch config build fails
    Discovered --> SkippedDisabled: enabled is false
    Discovered --> SkippedWrongKind: kind differs from adapter
    Discovered --> Incompatible: auth or secret contract mismatch
    Discovered --> SkippedDuplicate: driver id already registered
    Discovered --> Probing: gates passed
    Probing --> ProbeFailed: launch or Hello failure
    Probing --> SkippedDuplicate: provider id already registered
    Probing --> Registered: probe ok
    InvalidConfig --> [*]
    SkippedDisabled --> [*]
    SkippedWrongKind --> [*]
    Incompatible --> [*]
    SkippedDuplicate --> [*]
    ProbeFailed --> [*]
    Registered --> [*]
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| Discovered | InvalidConfig | launch config build error (missing `--driver`, socket mismatch, zero timeout) | default driver host needs `--driver` and `--socket` matching `socket_id` | `rpc_services::discover_services`, `IpcDriver::build_launch_config` |
| Discovered | SkippedDisabled | `config.enabled == false` | | `adapt_driver_service_with`, `adapt_auth_provider_service_with`, `adapt_secret_provider_service_with` |
| Discovered | SkippedWrongKind | `config.kind` differs | each adapter handles one kind; bootstrap logs "Deferring" | same |
| Discovered | Incompatible | `validate_*_contract` | family string and major must match | auth and secret adapters only |
| Discovered | SkippedDuplicate | `driver_exists("rpc:<socket_id>")` | drivers only, before probe | `adapt_driver_service_with` |
| Discovered | Probing | gates passed | | |
| Probing | ProbeFailed | probe error | stage `Launch` or `Probe` chosen by `classify_*_probe_failure_stage` (error-message matching for drivers and auth) | `adapt_*_service_with` |
| Probing | SkippedDuplicate | `provider_exists(provider_id)` | auth and secret, after probe | same |
| Probing | Registered | probe ok | | same |

Bootstrap behavior (`AppState::launch_rpc_services`): `InvalidConfig` and driver `ProbeFailed` diagnostics are stored per `socket_id` in `external_driver_diagnostics` and removed when that socket later registers; for auth and secret providers they are only logged (`launch_rpc_auth_providers`, `launch_rpc_secret_providers`).

## Managed host process and protocol handshake

```mermaid
stateDiagram-v2
    [*] --> Checking
    Checking --> Live: socket accepts connection
    Checking --> Starting: no live socket, launch config present
    Checking --> Unavailable: no live socket, no launch config
    Starting --> Live: socket live before startup_timeout
    Starting --> Failed: host exits early or timeout
    Live --> Negotiated: Hello accepted, version selected
    Live --> Rejected: token mismatch or no mutual version
    Negotiated --> Negotiated: requests at negotiated version
    Negotiated --> Rejected: request version drifts
    Failed --> [*]
    Unavailable --> [*]
    Rejected --> [*]
```

| From | To | Trigger | Guard | Code |
|---|---|---|---|---|
| Checking | Live | `IpcStream::connect` succeeds | | `IpcDriver::ensure_host_running_for` (`driver.rs`); the auth and secret clients have their own `ensure_host_running_for` |
| Checking | Starting | spawn `launch.program` | no managed host already running; launch config present | `ensure_host_running_for` |
| Starting | Live | socket live within `startup_timeout` | host registered as managed (`register_managed_host`) | `ensure_host_running_for` |
| Starting | Failed | child exits, or deadline passes | child is killed on deadline | `ensure_host_running_for` |
| Live | Negotiated | `Hello` with matching token and a mutual version | host rejects non-Hello requests before Hello | `dbflux_driver_host::handle_connection`, `negotiate_hello_version` |
| Live | Rejected | wrong token, or no overlap (`VersionMismatch`) | token check is fail-closed when no expected token exists | `is_hello_authorized`, `negotiate_hello_version` |
| Negotiated | Rejected | request version differs from negotiated | | `validate_negotiated_request_version` |

Only hosts DBFlux spawned are tracked and shut down (`shutdown_managed_hosts` in `driver.rs`, `shutdown_managed_auth_provider_hosts`, `shutdown_managed_secret_provider_hosts`).

> Inferred: the diagram models one `RpcClient` stream per driver connection. Auth-provider and secret-provider clients open a new stream per request (`RpcAuthProvider::send_request`, `secret_provider::client::exchange`) and run Hello once at probe, so `Negotiated` is not long-lived on their client side.

## Findings

- No supervisor or health state exists: a crashed managed host is only restarted by the next `ensure_host_running_for` call. Whether that is intended: TBD (owner: TBD).
- Duplicate detection order differs: drivers check before probing; auth and secret providers are launched and probed before a duplicate is skipped.
- Registration happens at bootstrap (`bootstrap.rs` call sites); no re-adaptation path was found in the files read.

## Open questions

- Is a restart required after editing services in Settings, or is there a re-adapt path? (owner: TBD)
- Why do auth and secret providers surface no diagnostics to the UI the way drivers do? (owner: TBD)
