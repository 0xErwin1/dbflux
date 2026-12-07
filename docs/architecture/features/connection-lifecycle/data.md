---
title: Feature — Connection lifecycle data model
owner: TBD
sources:
  - crates/dbflux_core/src/connection/profile.rs
  - crates/dbflux_core/src/connection/proxy.rs
  - crates/dbflux_core/src/connection/hook.rs
  - crates/dbflux_core/src/access/mod.rs
  - crates/dbflux_core/src/auth/types.rs
  - crates/dbflux_core/src/values/mod.rs
  - crates/dbflux_storage/src/migrations/**
  - crates/dbflux_storage/src/repositories/**
verified: 74c1b6547
status: current
---

# Data model

Profiles, tunnel profiles, proxies, auth profiles and hook definitions are persisted in the internal SQLite database (`dbflux.db`) by `dbflux_storage` (see [SQLite storage boundary](../../../../ARCHITECTURE.md#storage--configuration)). In memory they are plain structs held by `ProfileManager` and `ItemManager<T>`.

> Finding: `ItemManager::new` ignores its `_filename`, and `ProfileManager::save` / `ItemManager::save` only log a warning ("no store attached"); the doc comment says callers persist through their own repositories (`crates/dbflux_core/src/connection/item_manager.rs`). `AGENTS.md` still describes `JsonStore<T>`-backed managers; the code read here has no `JsonStore`. Which description is current is an open question.

The ER diagram shows the tables created in `mod_001_initial.rs`; later migrations add columns (for example `mod_044_ssh_tunnel_config_host.rs`, `mod_046_connection_profile_read_only.rs`) and are not all reflected below.

```mermaid
erDiagram
    CFG_CONNECTION_PROFILES ||--o{ CFG_CONNECTION_PROFILE_HOOKS : "inline hooks"
    CFG_CONNECTION_PROFILES ||--o{ CFG_HOOK_BINDINGS : "binds"
    CFG_HOOK_DEFINITIONS ||--o{ CFG_HOOK_BINDINGS : "referenced by"
    CFG_CONNECTION_PROFILES ||--o{ CFG_CONNECTION_PROFILE_VALUE_REFS : has
    CFG_CONNECTION_PROFILES }o--o| CFG_AUTH_PROFILES : "auth_profile_id"
    CFG_CONNECTION_PROFILES }o--o| CFG_PROXY_PROFILES : "proxy_profile_id"
    CFG_CONNECTION_PROFILES }o--o| CFG_SSH_TUNNEL_PROFILES : "ssh_tunnel_profile_id"
    CFG_AUTH_PROFILES ||--o{ CFG_AUTH_PROFILE_FIELDS : has
    CFG_PROXY_PROFILES ||--o| CFG_PROXY_AUTH : has
    CFG_SSH_TUNNEL_PROFILES ||--o| CFG_SSH_TUNNEL_AUTH : has
    CFG_CONNECTION_PROFILES {
        text id PK
        text name
        text driver_id
        text kind
        int save_password
        text access_kind
        text auth_profile_id FK
        text proxy_profile_id FK
        text ssh_tunnel_profile_id FK
    }
    CFG_HOOK_DEFINITIONS {
        text id PK
        text name
        text execution_mode
        text on_failure
        int timeout_ms
        text ready_signal
        text env_denylist_json
        text kind_json
    }
    CFG_HOOK_BINDINGS {
        text profile_id FK
        text hook_id FK
        text phase
        int order_index
    }
    CFG_CONNECTION_PROFILE_HOOKS {
        text profile_id FK
        text phase
        int order_index
        text hook_kind
        int enabled
        text env_denylist_json
        text script_interpreter
    }
    CFG_PROXY_PROFILES {
        text id PK
        text kind
        text host
        int port
        int enabled
    }
    CFG_SSH_TUNNEL_PROFILES {
        text id PK
        text host
        int port
        text user
        text auth_method
    }
```

Foreign keys from `cfg_connection_profiles` to auth, proxy and SSH profiles are `ON DELETE SET NULL`; hook bindings cascade on delete of either side (`mod_001_initial.rs`).

## Data dictionary

In-memory shape (serde) and, where read, the column it maps to.

| Entity.field | Type | Meaning | Valid values | Written by |
|---|---|---|---|---|
| `ConnectionProfile.id` | `Uuid` | Profile identity; also keys the keyring secret via `secret_ref()` | uuid | profile creation in Connection Manager |
| `ConnectionProfile.kind` / `driver_id` | `Option<DbKind>` / `Option<String>` | Driver selection; `driver_id` of the form `rpc:<socket_id>` selects an external driver | built-in id or `rpc:<socket_id>` | Connection Manager; `ConnectionManager::prepare_connect_profile` resolves the driver |
| `ConnectionProfile.save_password` | `bool` | Whether the password is read from the keyring at connect | true/false | Connection Manager |
| `ConnectionProfile.hooks` | `Option<ConnectionHooks>` | Inline hooks per phase | four `Vec<ConnectionHook>` | Connection Manager hooks tab |
| `ConnectionProfile.hook_bindings` | `Option<ConnectionHookBindings>` | Hook ids per phase referencing global definitions | four `Vec<String>` | Connection Manager hooks tab |
| `ConnectionProfile.auth_profile_id` | `Option<Uuid>` | Selected auth profile | uuid | Connection Manager |
| `ConnectionProfile.value_refs` | `HashMap<String, ValueRef>` | Per-field dynamic values resolved at connect | see `ValueRef` below | Connection Manager |
| `ConnectionProfile.access_kind` | `Option<AccessKind>` | Unified access method; `None` is treated as `Direct` by `run_pipeline` | `Direct`, `Ssh`, `Proxy`, `Managed` | Connection Manager |
| `ConnectionProfile.proxy_profile_id` | `Option<Uuid>` | Legacy proxy reference used by the direct path (`resolve_proxy`) | uuid | Connection Manager |
| `ConnectionProfile.read_only_flag` | `bool` | Forces read-only mutation policy | true/false | Connection Manager |
| `SshTunnelProfile` | `id, name, config: SshTunnelConfig, save_secret` | Reusable SSH tunnel; `SshTunnelConfig` has `host, port, user, auth_method` | `SshAuthMethod::{PrivateKey{key_path}, Password}` | Settings |
| `ProxyProfile` | `id, name, kind, host, port, auth, no_proxy, enabled, save_secret` | Reusable proxy; `no_proxy` is a comma-separated bypass list; `enabled=false` soft-disables | `ProxyKind::{Http, Https, Socks5}`, `ProxyAuth::{None, Basic{username}}` | Settings |
| `AuthProfile` | `id, name, provider_id, fields, secret_fields, enabled, read_only, dangling_origin` | Provider-agnostic auth profile; secret fields go to the keyring, not SQLite | provider-defined | Settings; reflected AWS profiles are `read_only` |
| `ValueRef` | enum | Dynamic value source | `Literal`, `Env`, `Dotenv`, `File`, `Secret`, `Parameter`, `Auth` | Connection Manager |
| `ConnectionHook` | struct | One hook: `kind` (`HookKind`), `enabled`, `cwd`, `env`, `inherit_env`, `env_denylist`, `timeout_ms`, `execution_mode`, `ready_signal`, `on_failure` | `HookKind::{Command, Script, Lua}` | Settings > Hooks, Connection Manager |
| `ConnectionHook.on_failure` | `HookFailureMode` | Failure policy | `Disconnect` (default), `Warn`, `Ignore` | Settings > Hooks |
| `ConnectionHook.execution_mode` | `HookExecutionMode` | Blocking or detached process | `Blocking` (default), `Detached` | Settings > Hooks |
| `EditableGlobalHook` | `id: Option<String>, hook` | Global hook definition; only definitions with an id can be bound | — | `crates/dbflux_app/src/config_loader.rs` |

> Finding: SQL default of `cfg_hook_definitions.on_failure` is `'Warn'` while the Rust default `HookFailureMode::default()` is `Disconnect` (`mod_001_initial.rs` vs `hook.rs:HookFailureMode`). Later migrations add `env_denylist_json` to both hook tables (`mod_019_hook_env_denylist.rs`), `kind_json` to `cfg_hook_definitions` (`mod_022_hook_kind_json.rs`) and `script_interpreter` to `cfg_connection_profile_hooks` (`mod_023_profile_hook_interpreter.rs`). `cfg_connection_profile_hooks.on_failure` defaults to `'disconnect'` in SQL, so the two hook tables disagree with each other as well.

## Secrets

Secrets are not in these tables. Connection password: keyring key `ConnectionProfile::secret_ref()`; SSH secret: `ssh_secret_ref()`; SSH tunnel profile secret: `SshTunnelProfile::secret_ref()` (`crates/dbflux_core/src/connection/profile.rs`); auth-profile secret fields are held in `AuthProfile.secret_fields` and persisted to the keyring (`crates/dbflux_core/src/auth/types.rs`). A password typed at the connect prompt lives only in `ConnectionManager.session_passwords` for the live session.

## Retention

Retention of profiles, hook output and audit rows for hooks: TBD (owner: TBD).

## Open questions

- Which of `JsonStore`-based managers (AGENTS.md) or repository-backed in-memory managers (code) is the intended description? (owner: TBD)
- Why do the SQL and Rust defaults for hook failure mode differ? (owner: TBD)
- Do `cfg_connection_profiles.ssh_tunnel_profile_id` and `AccessKind::Ssh` both remain authoritative for SSH selection? (owner: TBD)
