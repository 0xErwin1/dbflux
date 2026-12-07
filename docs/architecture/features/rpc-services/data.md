---
title: RPC services — data model
owner: TBD
sources:
  - crates/dbflux_storage/src/migrations/mod_001_initial.rs
  - crates/dbflux_storage/src/migrations/mod_005_rpc_service_kind.rs
  - crates/dbflux_storage/src/migrations/mod_006_rpc_service_api_contract.rs
  - crates/dbflux_storage/src/repositories/services.rs
  - crates/dbflux_storage/src/service_configs.rs
  - crates/dbflux_core/src/config/app.rs
  - crates/dbflux_ipc/src/envelope.rs
verified: 74c1b6547
status: current
---

# Data model

Service descriptors live in the internal SQLite database (see [ARCHITECTURE.md](../../../../ARCHITECTURE.md#configuration)); only `dbflux_storage` touches it. The base tables come from `mod_001_initial.rs`; `service_kind` is added by migration `005_rpc_service_kind` (default `'driver'`) and `api_family`, `api_major`, `api_minor` by `006_rpc_service_api_contract` (nullable). The SQL listing is also in [RPC services configuration](../../../RPC_SERVICES_CONFIG.md); it is not repeated here.

```mermaid
erDiagram
    cfg_services ||--o{ cfg_service_args : "has ordered"
    cfg_services ||--o{ cfg_service_env : "has"
    cfg_services {
        text socket_id PK
        integer enabled
        text command
        integer startup_timeout_ms
        text service_kind
        text api_family
        integer api_major
        integer api_minor
        text created_at
        text updated_at
    }
    cfg_service_args {
        text id PK
        text service_id FK
        integer position
        text value
    }
    cfg_service_env {
        text id PK
        text service_id FK
        text key
        text value
    }
```

Both child tables reference `cfg_services(socket_id)` with `ON DELETE CASCADE`; `(service_id, position)` and `(service_id, key)` are unique indexes.

## Data dictionary

| Entity.field | Type | Meaning | Valid values | Units / precision | Written by |
|---|---|---|---|---|---|
| cfg_services.socket_id | text PK | Service identity and socket name; driver registry id is `rpc:<socket_id>` | letters, digits, `.`, `_`, `-` (the driver and auth/secret clients validate) | | Settings Services section |
| cfg_services.enabled | integer | Skip the service when false | 0 or 1 (default 1) | | Settings Services section |
| cfg_services.command | text, null | Program that starts the host; null means a manually started service | | | Settings Services section |
| cfg_services.startup_timeout_ms | integer, null | Wait for the socket to become live after launch | code default 5000 for auth and secret (`DEFAULT_STARTUP_TIMEOUT_MS`); zero rejected for drivers | milliseconds | Settings Services section |
| cfg_services.service_kind | text | `RpcServiceKind` | `driver`, `auth_provider`, `secret_provider`; unknown values load as `driver` with a warning | | Settings Services section |
| cfg_services.api_family / api_major / api_minor | text / integer / integer, null | Declared API contract; unless all three are set the contract is ignored and the kind default is used | values out of `u16` range are ignored with a warning | | Settings Services section |
| cfg_service_args.position / value | integer / text | Ordered process arguments | | | Settings Services section |
| cfg_service_env.key / value | text / text | Environment variables for the host process | | | Settings Services section |

Per-kind default contract (`RpcServiceKind::default_api_contract`): `driver_rpc` 1.1, `auth_provider_rpc` 1.2, `secret_provider_rpc` 1.0.

> Inferred: "Written by" is the Settings Services section because `save_services_unless_load_failed` is described as its single gateway to `save_services` (`crates/dbflux_ui_windows/src/settings/rpc_services.rs`); other writers were not searched.

## Protocol versions (code constants, not stored)

From `crates/dbflux_ipc/src/envelope.rs`:

| Family | Current version | Supported list |
|---|---|---|
| `DriverRpc` | 1.10 (`DRIVER_RPC_VERSION`) | 1.0 to 1.10 |
| `AuthProviderRpc` | 1.3 (`AUTH_PROVIDER_RPC_VERSION`) | 1.3, 1.2, 1.1, 1.0 |
| `SecretProviderRpc` | 1.0 (`SECRET_PROVIDER_RPC_VERSION`) | 1.0 |

Compatibility is same family and same major (`RpcApiContract::is_compatible_with`). Per-version message changes are in the linked protocol documents.

> Inferred: the declared contract in `cfg_services` (default 1.1 for drivers) is only checked for family and major by the auth and secret adapters; `adapt_driver_service_with` does not call a contract validator (`crates/dbflux_app/src/rpc_services/mod.rs`). The declared minor therefore looks informational.

## Sensitive data

Descriptors hold command, args and environment values. Environment values are stored as plain text in the environment table. Whether users put credentials there, and any redaction policy: TBD (owner: TBD).

## Retention

Rows persist until the service is deleted in Settings; cascade removes args and environment. Any other retention: TBD (owner: TBD).

## Open questions

- Should `adapt_driver_service_with` validate the declared driver contract like the auth and secret adapters? (owner: TBD)
- Is plain-text storage of environment values intended for secrets? (owner: TBD)
