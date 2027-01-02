//! Configuration loader that reads and writes all durable config from `dbflux.db` repositories.
//!
//! This is the authoritative config-loading path for the app.

use std::collections::HashMap;

use dbflux_core::{
    AccessKind, ConnectionHook, ConnectionHookBindings, ConnectionHooks, ConnectionMcpGovernance,
    ConnectionMcpPolicyBinding, ConnectionProfile, DbKind, DriverKey, FormValues, GeneralSettings,
    GlobalOverrides, HookExecutionMode, HookFailureMode, HookKind, HookPhase, ProxyProfile,
    RpcServiceKind, ScriptLanguage, ScriptSource, ServiceConfig, SshTunnelProfile, ValueRef,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::connection_driver_configs::ConnectionDriverConfigDto;
use dbflux_storage::repositories::connection_profile_governance_bindings::ConnectionProfileGovernanceBindingDto;
use dbflux_storage::repositories::connection_profile_hook_bindings::ConnectionProfileHookBindingDto;
use dbflux_storage::repositories::connection_profile_hooks::ConnectionProfileHookDto;
use dbflux_storage::repositories::connection_profile_settings::ConnectionProfileSettingDto;
use dbflux_storage::repositories::connection_profile_value_refs::ConnectionProfileValueRefDto;
use dbflux_storage::repositories::connection_profiles::ConnectionProfileDto;
use dbflux_storage::repositories::driver_overrides::{
    DriverOverridesDto, DriverOverridesRepository,
};
use dbflux_storage::repositories::driver_setting_values::{
    DriverSettingValueDto, DriverSettingValuesRepository,
};
use dbflux_storage::repositories::general_settings::{
    GeneralSettingsDto, GeneralSettingsRepository,
};
use dbflux_storage::repositories::hook_definitions::{
    HookDefinitionDto, HookDefinitionReplacement,
};

pub fn save_general_settings(
    runtime: &StorageRuntime,
    settings: &GeneralSettings,
) -> Result<(), dbflux_storage::error::StorageError> {
    save_general_settings_to(&runtime.general_settings(), settings)
}

/// Saves `settings` through a connection of its own to the database at
/// `db_path`. The repository connection of a [`StorageRuntime`] cannot leave
/// the thread that owns it, so a write made on a background thread opens its
/// own.
pub fn save_general_settings_at(
    db_path: &std::path::Path,
    settings: &GeneralSettings,
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo = GeneralSettingsRepository::open_at(db_path)?;

    save_general_settings_to(&repo, settings)
}

fn save_general_settings_to(
    repo: &GeneralSettingsRepository,
    settings: &GeneralSettings,
) -> Result<(), dbflux_storage::error::StorageError> {
    let editor_row_limit = i64::try_from(settings.editor_row_limit)
        .ok()
        .filter(|limit| *limit > 0)
        .ok_or_else(|| {
            dbflux_storage::error::StorageError::Data(
                "editor_row_limit must be positive and fit in i64".to_string(),
            )
        })?;

    let dto = GeneralSettingsDto {
        id: 1,
        theme: general_settings_theme_to_storage(settings.theme).to_string(),
        restore_session_on_startup: if settings.restore_session_on_startup {
            1
        } else {
            0
        },
        reopen_last_connections: if settings.reopen_last_connections {
            1
        } else {
            0
        },
        default_focus_on_startup: match settings.default_focus_on_startup {
            dbflux_core::StartupFocus::LastTab => "last_tab".to_string(),
            dbflux_core::StartupFocus::Sidebar => "sidebar".to_string(),
        },
        max_history_entries: settings.max_history_entries as i64,
        auto_save_interval_ms: settings.auto_save_interval_ms as i64,
        default_refresh_policy: match settings.default_refresh_policy {
            dbflux_core::RefreshPolicySetting::Interval => "interval".to_string(),
            dbflux_core::RefreshPolicySetting::Manual => "manual".to_string(),
        },
        default_refresh_interval_secs: settings.default_refresh_interval_secs as i32,
        max_concurrent_background_tasks: settings.max_concurrent_background_tasks as i64,
        auto_refresh_pause_on_error: if settings.auto_refresh_pause_on_error {
            1
        } else {
            0
        },
        auto_refresh_only_if_visible: if settings.auto_refresh_only_if_visible {
            1
        } else {
            0
        },
        confirm_dangerous_queries: if settings.confirm_dangerous_queries {
            1
        } else {
            0
        },
        dangerous_requires_where: if settings.dangerous_requires_where {
            1
        } else {
            0
        },
        dangerous_requires_preview: if settings.dangerous_requires_preview {
            1
        } else {
            0
        },
        style: match settings.style {
            dbflux_core::AppStyle::Default => "default".to_string(),
            dbflux_core::AppStyle::Compact => "compact".to_string(),
        },
        schema_snapshot_retention: settings.schema_snapshot_retention as i64,
        object_preview_size_limit_mib: settings.object_preview_size_limit_mib as i64,
        language: settings.language.clone(),
        key_value_size_limit_mib: settings.key_value_size_limit_mib as i64,
        vim_mode: if settings.vim_mode { 1 } else { 0 },
        table_alias_completion: i32::from(settings.table_alias_completion),
        table_alias_use_as: i32::from(settings.table_alias_use_as),
        editor_row_limit,
        vim_leader: settings.vim_leader.clone(),
        ui_font_family: settings.ui_font_family.clone(),
        ui_font_size: f64::from(settings.ui_font_size),
        editor_font_family: settings.editor_font_family.clone(),
        editor_font_size: f64::from(settings.editor_font_size),
        grid_font_family: settings.grid_font_family.clone(),
        grid_font_size: f64::from(settings.grid_font_size),
        toast_auto_dismiss_secs: i64::from(settings.toast_auto_dismiss_secs),
        error_toast_auto_dismiss_secs: i64::from(settings.error_toast_auto_dismiss_secs),
        grid_fk_labels: if settings.grid_fk_labels { 1 } else { 0 },
        scrollbar_visibility: scrollbar_visibility_to_storage(settings.scrollbar_visibility)
            .to_string(),
        workspace_inspector_width_px: settings.workspace_inspector_width_px.map(f64::from),
        accent_dark: settings.accent_dark.map(dbflux_core::AccentColor::to_hex),
        accent_light: settings.accent_light.map(dbflux_core::AccentColor::to_hex),
        mcp_approval_notifications: i32::from(settings.mcp_approval_notifications),
        reduce_motion: i32::from(settings.reduce_motion),
        key_hints_enabled: i32::from(settings.key_hints_enabled),
        key_hints_style: key_hints_style_to_storage(settings.key_hints_style).to_string(),
        key_hints_delay_ms: i64::from(settings.key_hints_delay_ms),
        key_hints_order: key_hints_order_to_storage(settings.key_hints_order).to_string(),
        key_hints_scope: key_hints_scope_to_storage(settings.key_hints_scope).to_string(),
        updated_at: String::new(),
    };
    repo.upsert(&dto)?;

    Ok(())
}

pub fn save_driver_settings(
    runtime: &StorageRuntime,
    overrides: &HashMap<DriverKey, GlobalOverrides>,
    settings: &HashMap<DriverKey, FormValues>,
) -> Result<(), dbflux_storage::error::StorageError> {
    save_driver_settings_to(
        &runtime.driver_overrides(),
        &runtime.driver_setting_values(),
        overrides,
        settings,
    )
}

/// Saves the driver overrides and setting values through a connection of
/// their own to the database at `db_path`. The repository connection of a
/// [`StorageRuntime`] cannot leave the thread that owns it, so a write made on
/// a background thread opens its own.
pub fn save_driver_settings_at(
    db_path: &std::path::Path,
    overrides: &HashMap<DriverKey, GlobalOverrides>,
    settings: &HashMap<DriverKey, FormValues>,
) -> Result<(), dbflux_storage::error::StorageError> {
    let (overrides_repo, values_repo) =
        DriverOverridesRepository::open_with_setting_values_at(db_path)?;

    save_driver_settings_to(&overrides_repo, &values_repo, overrides, settings)
}

/// Reads the stored rows, then upserts and deletes against them, all in one
/// transaction: a failure part-way stores none of it, so setting values never
/// outlive the overrides row they reference. Both repositories must share one
/// connection.
fn save_driver_settings_to(
    overrides_repo: &DriverOverridesRepository,
    values_repo: &DriverSettingValuesRepository,
    overrides: &HashMap<DriverKey, GlobalOverrides>,
    settings: &HashMap<DriverKey, FormValues>,
) -> Result<(), dbflux_storage::error::StorageError> {
    overrides_repo
        .in_transaction(|| write_driver_settings(overrides_repo, values_repo, overrides, settings))
}

fn write_driver_settings(
    overrides_repo: &DriverOverridesRepository,
    values_repo: &DriverSettingValuesRepository,
    overrides: &HashMap<DriverKey, GlobalOverrides>,
    settings: &HashMap<DriverKey, FormValues>,
) -> Result<(), dbflux_storage::error::StorageError> {
    let existing_overrides = overrides_repo.all().unwrap_or_default();
    let existing_overrides_keys: std::collections::HashSet<_> = existing_overrides
        .iter()
        .map(|d| d.driver_key.clone())
        .collect();

    // Build the full set of keys present in the desired state.
    let desired: std::collections::HashSet<_> =
        overrides.keys().chain(settings.keys()).cloned().collect();

    for key in &desired {
        if let Some(ov) = overrides.get(key) {
            let dto = DriverOverridesDto {
                driver_key: key.clone(),
                refresh_policy: ov.refresh_policy.map(|rp| match rp {
                    dbflux_core::RefreshPolicySetting::Interval => "interval".to_string(),
                    dbflux_core::RefreshPolicySetting::Manual => "manual".to_string(),
                }),
                refresh_interval_secs: ov.refresh_interval_secs.map(|v| v as i32),
                confirm_dangerous: ov.confirm_dangerous.map(|v| if v { 1 } else { 0 }),
                requires_where: ov.requires_where.map(|v| if v { 1 } else { 0 }),
                requires_preview: ov.requires_preview.map(|v| if v { 1 } else { 0 }),
                updated_at: String::new(),
            };
            overrides_repo.upsert(&dto)?;
        } else if settings.contains_key(key) {
            // Setting values reference their driver's overrides row, so a
            // driver with settings and no overrides still needs an all-`None`
            // row. `load_driver_maps` drops it as empty on the way back.
            overrides_repo.upsert(&DriverOverridesDto {
                driver_key: key.clone(),
                refresh_policy: None,
                refresh_interval_secs: None,
                confirm_dangerous: None,
                requires_where: None,
                requires_preview: None,
                updated_at: String::new(),
            })?;
        } else if existing_overrides_keys.contains(key) {
            overrides_repo.delete(key)?;
        }

        if let Some(sv) = settings.get(key) {
            let values: Vec<DriverSettingValueDto> = sv
                .iter()
                .map(|(k, v)| DriverSettingValueDto {
                    id: uuid::Uuid::new_v4().to_string(),
                    driver_key: key.clone(),
                    setting_key: k.clone(),
                    setting_value: Some(v.clone()),
                })
                .collect();
            values_repo.replace_for_driver(key, &values)?;
        } else {
            values_repo.delete_for_driver(key)?;
        }
    }

    for key in existing_overrides_keys.difference(&desired) {
        overrides_repo.delete(key)?;
        values_repo.delete_for_driver(key)?;
    }

    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EditableGlobalHook {
    pub id: Option<String>,
    pub hook: ConnectionHook,
}

impl std::ops::Deref for EditableGlobalHook {
    type Target = ConnectionHook;

    fn deref(&self) -> &Self::Target {
        &self.hook
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookDefinitionSave {
    pub id: Option<String>,
    pub name: String,
    pub hook: ConnectionHook,
}

pub fn save_hook_definitions(
    runtime: &StorageRuntime,
    hooks: &[HookDefinitionSave],
    protected_ids: &[String],
) -> Result<HashMap<String, EditableGlobalHook>, dbflux_storage::error::StorageError> {
    let replacements: Result<Vec<_>, _> = hooks.iter().map(hook_definition_replacement).collect();
    let saved = runtime
        .hook_definitions()
        .replace_all_atomic(&replacements?, &protected_ids.iter().cloned().collect())?;

    let hooks_by_id: HashMap<_, _> = hooks
        .iter()
        .filter_map(|hook| hook.id.as_ref().map(|id| (id.clone(), hook.hook.clone())))
        .collect();
    let hooks_by_name: HashMap<_, _> = hooks
        .iter()
        .map(|hook| (hook.name.clone(), hook.hook.clone()))
        .collect();

    Ok(saved
        .into_iter()
        .filter_map(|definition| {
            let hook = hooks_by_id
                .get(&definition.id)
                .or_else(|| hooks_by_name.get(&definition.name))?
                .clone();
            Some((
                definition.name,
                EditableGlobalHook {
                    id: Some(definition.id),
                    hook,
                },
            ))
        })
        .collect())
}

fn hook_definition_replacement(
    hook: &HookDefinitionSave,
) -> Result<HookDefinitionReplacement, dbflux_storage::error::StorageError> {
    let execution_mode = match hook.hook.execution_mode {
        HookExecutionMode::Blocking => "Blocking",
        HookExecutionMode::Detached => "Detached",
    };
    let on_failure = match hook.hook.on_failure {
        HookFailureMode::Warn => "Warn",
        HookFailureMode::Ignore => "Ignore",
        HookFailureMode::Disconnect => "Disconnect",
    };
    let definition_id = hook.id.clone().unwrap_or_default();

    Ok(HookDefinitionReplacement {
        id: hook.id.clone(),
        definition: HookDefinitionDto {
            id: definition_id,
            name: hook.name.clone(),
            execution_mode: execution_mode.to_string(),
            script_ref: None,
            cwd: hook
                .hook
                .cwd
                .as_ref()
                .map(|path| path.to_string_lossy().to_string()),
            inherit_env: hook.hook.inherit_env,
            timeout_ms: hook.hook.timeout_ms.map(|value| value as i64),
            ready_signal: hook.hook.ready_signal.clone(),
            on_failure: on_failure.to_string(),
            enabled: hook.hook.enabled,
            created_at: String::new(),
            updated_at: String::new(),
            kind_json: Some(
                serde_json::to_string(&hook.hook.kind).map_err(|error| {
                    dbflux_storage::error::StorageError::Data(error.to_string())
                })?,
            ),
            env_denylist: hook.hook.env_denylist.clone(),
        },
        // The canonical hook kind is persisted in `kind_json`; the legacy
        // `cfg_hook_commands` child row is never read back, so leaving it
        // unset lets the atomic replace drop any stale row instead of
        // mirroring dead data.
        command: None,
        environment: hook.hook.env.clone(),
    })
}

pub fn save_services(
    runtime: &StorageRuntime,
    services: &[ServiceConfig],
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo = runtime.services();

    // Propagate read errors from the repository.
    let existing_rows = repo.all()?;
    let existing_ids: std::collections::HashSet<_> =
        existing_rows.iter().map(|d| d.socket_id.clone()).collect();

    // Build the full set of IDs present in the desired state.
    let desired_ids: std::collections::HashSet<_> =
        services.iter().map(|s| s.socket_id.clone()).collect();

    // Upsert all services that are in the desired state.
    for svc in services {
        let api_contract = svc.api_contract.clone();
        let dto = dbflux_storage::repositories::services::ServiceDto {
            socket_id: svc.socket_id.clone(),
            enabled: svc.enabled,
            command: svc.command.clone(),
            startup_timeout_ms: svc.startup_timeout_ms.map(|v| v as i64),
            service_kind: rpc_service_kind_to_storage(svc.kind).to_string(),
            api_family: api_contract
                .as_ref()
                .map(|contract| contract.family.clone()),
            api_major: api_contract.as_ref().map(|contract| contract.major as i64),
            api_minor: api_contract.as_ref().map(|contract| contract.minor as i64),
            created_at: String::new(),
            updated_at: String::new(),
        };
        repo.upsert(&dto)?;

        repo.set_args(&svc.socket_id, &svc.args)?;
        repo.set_env(&svc.socket_id, &svc.env)?;
    }

    // Delete services that are in DB but not in the desired state.
    for socket_id in existing_ids.difference(&desired_ids) {
        repo.delete(socket_id)?;
    }

    Ok(())
}

/// Upserts every profile in `profiles`, one at a time and each in its own
/// transaction, stopping at the first failure. It never deletes a profile that
/// is missing from the list; see [`delete_profile`].
pub fn save_profiles(
    runtime: &StorageRuntime,
    profiles: &[ConnectionProfile],
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo = runtime.connection_profiles();

    for profile in profiles {
        save_profile_to(&repo, profile)?;
    }

    Ok(())
}

/// Upserts one connection profile with every child row in one transaction:
/// the profile is stored whole or, when any statement fails, not touched.
/// Never deletes another profile.
pub fn save_profile(
    runtime: &StorageRuntime,
    profile: &ConnectionProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    save_profile_to(&runtime.connection_profiles(), profile)
}

/// [`save_profile`] through a connection of its own to the database at
/// `db_path`: the repository connection of a [`StorageRuntime`] cannot leave
/// the thread that owns it, so a write made on a background thread opens its
/// own. Every repository used comes from that one connection.
pub fn save_profile_at(
    db_path: &std::path::Path,
    profile: &ConnectionProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo =
        dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
            db_path,
        )?;

    save_profile_to(&repo, profile)
}

/// Deletes the connection profile row `id`. Its child rows go by cascade,
/// saved charts and folder items that belong to it with them, and other rows
/// that point at it are set to null.
pub fn delete_profile(
    runtime: &StorageRuntime,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    runtime.connection_profiles().delete(&id.to_string())
}

/// [`delete_profile`] through a connection of its own to `db_path`.
pub fn delete_profile_at(
    db_path: &std::path::Path,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository::open_at(
        db_path,
    )?
    .delete(&id.to_string())
}

fn save_profile_to(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    profile: &ConnectionProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    repo.in_transaction(|| write_profile_rows(repo, profile))
}

fn write_profile_rows(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    profile: &ConnectionProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    let (access_kind_str, access_provider_str, ssh_tunnel_profile_id_str) =
        access_kind_columns(&profile.access_kind);

    let dto = ConnectionProfileDto {
        id: profile.id.to_string(),
        name: profile.name.clone(),
        driver_id: Some(profile.driver_id()),
        description: None,
        favorite: false,
        color: None,
        icon: None,
        save_password: profile.save_password,
        kind: Some(db_kind_to_str(profile.kind())),
        access_kind: access_kind_str,
        access_provider: access_provider_str,
        auth_profile_id: profile.auth_profile_id.map(|u| u.to_string()),
        proxy_profile_id: profile.proxy_profile_id.map(|u| u.to_string()),
        ssh_tunnel_profile_id: ssh_tunnel_profile_id_str,
        created_at: String::new(),
        updated_at: String::new(),
        environment: profile
            .environment
            .map(|environment| environment.as_str().to_string()),
        navigator_view: profile.navigator_view.as_str().to_string(),
        show_all_databases: profile.show_all_databases,
        read_only: profile.read_only_flag,
        custom_environment_id: profile.custom_environment_id.map(|id| id.to_string()),
        environment_rule_override: profile
            .environment_rule_override
            .map(|rule| rule.as_str().to_string()),
    };

    let existed = repo.exists(&dto.id)?;
    repo.upsert(&dto)?;

    repo.dating(&dto.id, existed, || {
        write_profile_children(repo, &dto.id, profile)
    })
}

fn write_profile_children(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    profile_id: &str,
    profile: &ConnectionProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    // DbConfig → connection_driver_configs (native columns)
    let driver_dto =
        ConnectionDriverConfigDto::from_db_config(profile_id.to_string(), &profile.config);
    repo.driver_configs().upsert(&driver_dto)?;

    let mut settings = profile
        .settings_overrides
        .as_ref()
        .map(|overrides| override_settings(profile_id, overrides))
        .unwrap_or_default();
    settings.extend(profile.connection_settings.iter().flatten().map(|(k, v)| {
        ConnectionProfileSettingDto::new(
            profile_id.to_string(),
            format!("conn.{k}"),
            Some(v.clone()),
        )
    }));
    repo.settings()
        .replace_saved_with_profile(profile_id, &settings)?;

    save_connection_hooks(repo, profile_id, profile.hooks.as_ref())?;

    let bindings = profile.hook_bindings.as_ref();
    repo.hook_bindings().replace_for_profile(
        profile_id,
        &bindings.map_or_else(Vec::new, |bindings| hook_binding_dtos(profile_id, bindings)),
    )?;

    let value_refs: Vec<_> = profile
        .value_refs
        .iter()
        .map(|(key, value_ref)| value_ref_to_dto(profile_id, key, value_ref))
        .collect();
    repo.value_refs()
        .replace_for_profile(profile_id, &value_refs)?;

    let no_params = HashMap::new();
    let params = match profile.access_kind {
        Some(AccessKind::Managed { ref params, .. }) => params,
        _ => &no_params,
    };
    repo.access_params()
        .replace_for_profile(profile_id, params)?;

    save_governance(repo, profile_id, profile.mcp_governance.as_ref())
}

fn save_governance(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    profile_id: &str,
    governance: Option<&ConnectionMcpGovernance>,
) -> Result<(), dbflux_storage::error::StorageError> {
    let enabled = governance.map(|governance| {
        dbflux_storage::repositories::connection_profile_governance::ConnectionProfileGovernanceDto::new(
            profile_id.to_string(),
            "enabled".to_string(),
            Some(governance.enabled.to_string()),
        )
    });
    repo.governance()
        .replace_for_profile(profile_id, enabled.as_slice())?;

    let bindings = governance.map_or(&[][..], |governance| &governance.policy_bindings);
    let dtos: Vec<_> = bindings
        .iter()
        .enumerate()
        .map(|(i, binding)| {
            ConnectionProfileGovernanceBindingDto::new(
                profile_id.to_string(),
                binding.actor_id.clone(),
                i as i32,
            )
        })
        .collect();
    let ids = repo
        .governance_bindings()
        .replace_for_profile(profile_id, &dtos)?;

    for (binding, id) in bindings.iter().zip(&ids) {
        repo.governance_binding_roles()
            .replace_for_binding(id, &binding.role_ids)?;
        repo.governance_binding_policies()
            .replace_for_binding(id, &binding.policy_ids)?;
    }

    Ok(())
}

fn db_kind_to_str(kind: DbKind) -> String {
    match kind {
        DbKind::Postgres => "Postgres",
        DbKind::SQLite => "SQLite",
        DbKind::MySQL => "MySQL",
        DbKind::MariaDB => "MariaDB",
        DbKind::MongoDB => "MongoDB",
        DbKind::Redis => "Redis",
        DbKind::DynamoDB => "DynamoDB",
        DbKind::CloudWatchLogs => "CloudWatchLogs",
        DbKind::InfluxDB => "InfluxDB",
        DbKind::SqlServer => "SqlServer",
        DbKind::Redshift => "Redshift",
        DbKind::S3 => "S3",
        DbKind::ClickHouse => "ClickHouse",
        DbKind::Trino => "Trino",
        DbKind::Presto => "Presto",
        DbKind::Turso => "Turso",
        DbKind::DuckDB => "DuckDB",
        DbKind::AwsSecrets => "AwsSecrets",
    }
    .to_string()
}

fn str_to_db_kind(s: &str) -> Option<DbKind> {
    match s {
        "Postgres" => Some(DbKind::Postgres),
        "SQLite" => Some(DbKind::SQLite),
        "MySQL" => Some(DbKind::MySQL),
        "MariaDB" => Some(DbKind::MariaDB),
        "MongoDB" => Some(DbKind::MongoDB),
        "Redis" => Some(DbKind::Redis),
        "DynamoDB" => Some(DbKind::DynamoDB),
        "CloudWatchLogs" => Some(DbKind::CloudWatchLogs),
        "InfluxDB" => Some(DbKind::InfluxDB),
        "SqlServer" => Some(DbKind::SqlServer),
        "Redshift" => Some(DbKind::Redshift),
        "S3" => Some(DbKind::S3),
        "ClickHouse" => Some(DbKind::ClickHouse),
        "Trino" => Some(DbKind::Trino),
        "Presto" => Some(DbKind::Presto),
        "Turso" => Some(DbKind::Turso),
        "DuckDB" => Some(DbKind::DuckDB),
        "AwsSecrets" => Some(DbKind::AwsSecrets),
        _ => None,
    }
}

fn default_db_config_for_kind(kind: DbKind) -> dbflux_core::DbConfig {
    match kind {
        DbKind::Postgres => dbflux_core::DbConfig::default_postgres(),
        DbKind::SQLite => dbflux_core::DbConfig::default_sqlite(),
        DbKind::MySQL | DbKind::MariaDB => dbflux_core::DbConfig::default_mysql(),
        DbKind::MongoDB => dbflux_core::DbConfig::default_mongodb(),
        DbKind::Redis => dbflux_core::DbConfig::default_redis(),
        DbKind::DynamoDB => dbflux_core::DbConfig::default_dynamodb(),
        DbKind::CloudWatchLogs => dbflux_core::DbConfig::default_cloudwatch_logs(),
        DbKind::InfluxDB => dbflux_core::DbConfig::default_influxdb(),
        DbKind::SqlServer => dbflux_core::DbConfig::default_sqlserver(),
        DbKind::Redshift => dbflux_core::DbConfig::default_redshift(),
        DbKind::S3 => dbflux_core::DbConfig::default_s3(),
        DbKind::ClickHouse => dbflux_core::DbConfig::default_clickhouse(),
        DbKind::Trino => dbflux_core::DbConfig::default_trino(),
        DbKind::Presto => dbflux_core::DbConfig::default_presto(),
        DbKind::Turso => dbflux_core::DbConfig::default_turso(),
        DbKind::DuckDB => dbflux_core::DbConfig::default_duckdb(),
        DbKind::AwsSecrets => dbflux_core::DbConfig::default_aws_secrets(),
    }
}

fn access_kind_columns(
    access_kind: &Option<AccessKind>,
) -> (Option<String>, Option<String>, Option<String>) {
    match access_kind {
        None => (None, None, None),
        Some(AccessKind::Direct) => (Some("direct".to_string()), None, None),
        Some(AccessKind::Ssh {
            ssh_tunnel_profile_id,
        }) => (
            Some("ssh".to_string()),
            None,
            Some(ssh_tunnel_profile_id.to_string()),
        ),
        Some(AccessKind::Proxy {
            proxy_profile_id: _,
        }) => (Some("proxy".to_string()), None, None),
        Some(AccessKind::Managed { provider, .. }) => {
            (Some("managed".to_string()), Some(provider.clone()), None)
        }
    }
}

fn override_settings(profile_id: &str, ov: &GlobalOverrides) -> Vec<ConnectionProfileSettingDto> {
    use dbflux_core::RefreshPolicySetting;

    let refresh_policy = ov.refresh_policy.as_ref().map(|policy| match policy {
        RefreshPolicySetting::Interval => "interval".to_string(),
        RefreshPolicySetting::Manual => "manual".to_string(),
    });

    [
        ("overrides.refresh_policy", refresh_policy),
        (
            "overrides.refresh_interval_secs",
            ov.refresh_interval_secs.map(|secs| secs.to_string()),
        ),
        (
            "overrides.confirm_dangerous",
            ov.confirm_dangerous.map(|v| v.to_string()),
        ),
        (
            "overrides.requires_where",
            ov.requires_where.map(|v| v.to_string()),
        ),
        (
            "overrides.requires_preview",
            ov.requires_preview.map(|v| v.to_string()),
        ),
    ]
    .into_iter()
    .filter_map(|(key, value)| {
        Some(ConnectionProfileSettingDto::new(
            profile_id.to_string(),
            key.to_string(),
            Some(value?),
        ))
    })
    .collect()
}

fn save_connection_hooks(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    profile_id: &str,
    hooks: Option<&ConnectionHooks>,
) -> Result<(), dbflux_storage::error::StorageError> {
    let phases = [
        (HookPhase::PreConnect, "pre_connect"),
        (HookPhase::PostConnect, "post_connect"),
        (HookPhase::PreDisconnect, "pre_disconnect"),
        (HookPhase::PostDisconnect, "post_disconnect"),
    ];

    let mut stored = Vec::new();
    let mut dtos = Vec::new();
    for (phase, phase_str) in &phases {
        let phase_hooks = hooks.map_or(&[][..], |hooks| hooks.phase_hooks(*phase));
        for (i, hook) in phase_hooks.iter().enumerate() {
            stored.push(hook);
            dtos.push(connection_hook_to_dto(
                profile_id, phase_str, i as i32, hook,
            ));
        }
    }
    let ids = repo.hooks().replace_for_profile(profile_id, &dtos)?;

    for (hook, id) in stored.into_iter().zip(&ids) {
        let args = match hook.kind {
            HookKind::Command { ref args, .. } => args.as_slice(),
            _ => &[],
        };
        repo.hook_args().replace_for_hook(id, args)?;
        repo.hook_envs().replace_for_hook(id, &hook.env)?;
    }

    Ok(())
}

fn connection_hook_to_dto(
    profile_id: &str,
    phase: &str,
    order_index: i32,
    hook: &ConnectionHook,
) -> ConnectionProfileHookDto {
    let execution_mode = match hook.execution_mode {
        HookExecutionMode::Blocking => "blocking",
        HookExecutionMode::Detached => "detached",
    };
    let on_failure = match hook.on_failure {
        HookFailureMode::Disconnect => "disconnect",
        HookFailureMode::Warn => "warn",
        HookFailureMode::Ignore => "ignore",
    };

    let mut dto = ConnectionProfileHookDto {
        id: uuid::Uuid::new_v4().to_string(),
        profile_id: profile_id.to_string(),
        phase: phase.to_string(),
        order_index,
        enabled: hook.enabled,
        hook_kind: String::new(),
        command: None,
        script_language: None,
        script_source_type: None,
        script_content: None,
        script_path: None,
        script_interpreter: None,
        lua_source_type: None,
        lua_content: None,
        lua_path: None,
        lua_log: true,
        lua_env_read: true,
        lua_conn_metadata: true,
        lua_process_run: false,
        cwd: hook.cwd.as_ref().map(|p| p.to_string_lossy().to_string()),
        inherit_env: hook.inherit_env,
        timeout_ms: hook.timeout_ms.map(|v| v as i64),
        execution_mode: execution_mode.to_string(),
        ready_signal: hook.ready_signal.clone(),
        on_failure: on_failure.to_string(),
        env_denylist: hook.env_denylist.clone(),
    };

    match &hook.kind {
        HookKind::Command { command, .. } => {
            dto.hook_kind = "command".to_string();
            dto.command = Some(command.clone());
        }
        HookKind::Script {
            language,
            source,
            interpreter,
        } => {
            dto.hook_kind = "script".to_string();
            dto.script_language = Some(match language {
                ScriptLanguage::Bash => "bash".to_string(),
                ScriptLanguage::Python => "python".to_string(),
            });
            dto.script_interpreter = interpreter.clone();
            match source {
                ScriptSource::Inline { content } => {
                    dto.script_source_type = Some("inline".to_string());
                    dto.script_content = Some(content.clone());
                }
                ScriptSource::File { path } => {
                    dto.script_source_type = Some("file".to_string());
                    dto.script_path = Some(path.to_string_lossy().to_string());
                }
            }
        }
        HookKind::Lua {
            source,
            capabilities,
        } => {
            dto.hook_kind = "lua".to_string();
            dto.lua_log = capabilities.logging;
            dto.lua_env_read = capabilities.env_read;
            dto.lua_conn_metadata = capabilities.connection_metadata;
            dto.lua_process_run = capabilities.process_run;
            match source {
                ScriptSource::Inline { content } => {
                    dto.lua_source_type = Some("inline".to_string());
                    dto.lua_content = Some(content.clone());
                }
                ScriptSource::File { path } => {
                    dto.lua_source_type = Some("file".to_string());
                    dto.lua_path = Some(path.to_string_lossy().to_string());
                }
            }
        }
    }

    dto
}

fn hook_binding_dtos(
    profile_id: &str,
    bindings: &ConnectionHookBindings,
) -> Vec<ConnectionProfileHookBindingDto> {
    let phases = [
        (HookPhase::PreConnect, "pre_connect"),
        (HookPhase::PostConnect, "post_connect"),
        (HookPhase::PreDisconnect, "pre_disconnect"),
        (HookPhase::PostDisconnect, "post_disconnect"),
    ];

    let mut dtos = Vec::new();
    for (phase, phase_str) in &phases {
        for (i, hook_id) in bindings.phase_bindings(*phase).iter().enumerate() {
            dtos.push(ConnectionProfileHookBindingDto::new(
                profile_id.to_string(),
                hook_id.clone(),
                phase_str.to_string(),
                i as i32,
            ));
        }
    }

    dtos
}

fn value_ref_to_dto(
    profile_id: &str,
    key: &str,
    value_ref: &ValueRef,
) -> ConnectionProfileValueRefDto {
    match value_ref {
        ValueRef::Literal { value } => ConnectionProfileValueRefDto::new_literal(
            profile_id.to_string(),
            key.to_string(),
            value.clone(),
        ),
        ValueRef::Env { key: env_key } => ConnectionProfileValueRefDto::new_env(
            profile_id.to_string(),
            key.to_string(),
            env_key.clone(),
        ),
        ValueRef::Dotenv {
            path,
            key: dotenv_key,
        } => ConnectionProfileValueRefDto::new_dotenv(
            profile_id.to_string(),
            key.to_string(),
            path.clone(),
            dotenv_key.clone(),
        ),
        ValueRef::File { path, json_key } => ConnectionProfileValueRefDto::new_file(
            profile_id.to_string(),
            key.to_string(),
            path.clone(),
            json_key.clone(),
        ),
        ValueRef::Secret {
            provider,
            locator,
            json_key,
        } => ConnectionProfileValueRefDto::new_secret(
            profile_id.to_string(),
            key.to_string(),
            provider.clone(),
            locator.clone(),
            json_key.clone(),
        ),
        ValueRef::Parameter {
            provider,
            name,
            json_key,
        } => ConnectionProfileValueRefDto::new_param(
            profile_id.to_string(),
            key.to_string(),
            provider.clone(),
            name.clone(),
            json_key.clone(),
        ),
        ValueRef::Auth { field } => ConnectionProfileValueRefDto::new_auth(
            profile_id.to_string(),
            key.to_string(),
            field.clone(),
        ),
    }
}

/// What the database stores of an auth profile: the row, its plain fields,
/// and the names of its secret fields. The secret values themselves are never
/// part of it: they live in the OS keyring, and this value crosses threads and
/// is printed in audit and debug output.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthProfileRow {
    pub id: uuid::Uuid,
    pub name: String,
    pub provider_id: String,
    pub enabled: bool,
    pub fields: std::collections::HashMap<String, String>,
    pub secret_field_names: std::collections::BTreeSet<String>,
}

impl From<&dbflux_core::AuthProfile> for AuthProfileRow {
    fn from(profile: &dbflux_core::AuthProfile) -> Self {
        Self {
            id: profile.id,
            name: profile.name.clone(),
            provider_id: profile.provider_id.clone(),
            enabled: profile.enabled,
            fields: profile.fields.clone(),
            secret_field_names: profile.secret_fields.keys().cloned().collect(),
        }
    }
}

/// Field values may hold legacy plaintext secrets, so only names are printed.
impl std::fmt::Debug for AuthProfileRow {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut field_names: Vec<&String> = self.fields.keys().collect();
        field_names.sort();

        formatter
            .debug_struct("AuthProfileRow")
            .field("id", &self.id)
            .field("name", &self.name)
            .field("provider_id", &self.provider_id)
            .field("enabled", &self.enabled)
            .field("field_names", &field_names)
            .field("secret_field_names", &self.secret_field_names)
            .finish()
    }
}

pub fn save_auth_profiles(
    runtime: &StorageRuntime,
    profiles: &[dbflux_core::AuthProfile],
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo = runtime.auth_profiles();

    // Propagate read errors from the repository.
    let existing_rows = repo.all()?;

    // Build the full set of IDs present in the desired state.
    let desired_ids: std::collections::HashSet<_> =
        profiles.iter().map(|p| p.id.to_string()).collect();

    for profile in profiles {
        save_auth_profile_to(&repo, &AuthProfileRow::from(profile))?;
    }

    // Delete profiles that are in DB but not in the desired state. Rows with an
    // invalid ID are never loaded, so their absence from the desired state does
    // not mean they were deleted.
    for row in &existing_rows {
        if uuid::Uuid::parse_str(&row.id).is_err() {
            continue;
        }
        if !desired_ids.contains(&row.id) {
            repo.delete(&row.id)?;
        }
    }

    Ok(())
}

/// Upserts one auth profile with its field rows in one transaction. Never
/// deletes anything.
pub fn save_auth_profile(
    runtime: &StorageRuntime,
    profile: &AuthProfileRow,
) -> Result<(), dbflux_storage::error::StorageError> {
    save_auth_profile_to(&runtime.auth_profiles(), profile)
}

/// [`save_auth_profile`] through a connection of its own to the database at
/// `db_path`: the repository connection of a [`StorageRuntime`] cannot leave
/// the thread that owns it, so a write made on a background thread opens its
/// own.
pub fn save_auth_profile_at(
    db_path: &std::path::Path,
    profile: &AuthProfileRow,
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo =
        dbflux_storage::repositories::auth_profiles::AuthProfileRepository::open_at(db_path)?;

    save_auth_profile_to(&repo, profile)
}

/// Deletes the auth profile row `id` and, by cascade, its field rows.
pub fn delete_auth_profile(
    runtime: &StorageRuntime,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    runtime.auth_profiles().delete(&id.to_string())
}

/// [`delete_auth_profile`] through a connection of its own to `db_path`.
pub fn delete_auth_profile_at(
    db_path: &std::path::Path,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    dbflux_storage::repositories::auth_profiles::AuthProfileRepository::open_at(db_path)?
        .delete(&id.to_string())
}

fn save_auth_profile_to(
    repo: &dbflux_storage::repositories::auth_profiles::AuthProfileRepository,
    profile: &AuthProfileRow,
) -> Result<(), dbflux_storage::error::StorageError> {
    let dto = dbflux_storage::repositories::auth_profiles::AuthProfileDto {
        id: profile.id.to_string(),
        name: profile.name.clone(),
        provider_id: profile.provider_id.clone(),
        enabled: profile.enabled,
        created_at: String::new(),
        updated_at: String::new(),
        dangling_origin: None,
    };

    // Secret-kind fields are persisted as keyring-reference markers only;
    // the values themselves are written to the keyring by the caller
    // (AppState), never to SQLite. `fields` already excludes them.
    let secret_refs: std::collections::HashMap<String, String> = profile
        .secret_field_names
        .iter()
        .map(|key| {
            (
                key.clone(),
                dbflux_core::auth_field_secret_ref(&profile.id, key),
            )
        })
        .collect();

    repo.save_with_fields(&dto, &profile.fields, &secret_refs)
}

pub fn save_proxy_profiles(
    runtime: &StorageRuntime,
    profiles: &[ProxyProfile],
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo = runtime.proxy_profiles();

    for profile in profiles {
        save_proxy_profile_to(&repo, profile)?;
    }

    Ok(())
}

/// Upserts one proxy profile with its auth row. Never deletes anything.
pub fn save_proxy_profile(
    runtime: &StorageRuntime,
    profile: &ProxyProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    save_proxy_profile_to(&runtime.proxy_profiles(), profile)
}

/// [`save_proxy_profile`] through a connection of its own to the database at
/// `db_path`: the repository connection of a [`StorageRuntime`] cannot leave
/// the thread that owns it, so a write made on a background thread opens its
/// own.
pub fn save_proxy_profile_at(
    db_path: &std::path::Path,
    profile: &ProxyProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo =
        dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository::open_at(db_path)?;

    save_proxy_profile_to(&repo, profile)
}

/// Deletes the proxy profile row `id` and, by cascade, its auth row, and
/// clears the id from the connection profiles that name it, in one step.
pub fn delete_proxy_profile(
    runtime: &StorageRuntime,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    runtime
        .proxy_profiles()
        .delete_and_clear_references(&id.to_string())
}

/// [`delete_proxy_profile`] through a connection of its own to `db_path`.
pub fn delete_proxy_profile_at(
    db_path: &std::path::Path,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository::open_at(db_path)?
        .delete_and_clear_references(&id.to_string())
}

/// The proxy profile `id` from the database at `db_path`, read through a
/// connection of its own, or `None` when no such row exists.
///
/// A caller that needs one proxy (a daemon planning a hop on every connect)
/// does not load every profile, tunnel, hook and setting to find it.
pub fn load_proxy_profile_at(
    db_path: &std::path::Path,
    id: uuid::Uuid,
) -> Result<Option<ProxyProfile>, dbflux_storage::error::StorageError> {
    let repo =
        dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository::open_at(db_path)?;
    match repo.get(&id.to_string())? {
        Some(dto) => proxy_from_dto(dto, &repo.auth_repo()),
        None => Ok(None),
    }
}

/// The repository upsert writes the profile row and its auth row in one
/// transaction.
fn save_proxy_profile_to(
    repo: &dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository,
    profile: &ProxyProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    let kind_str = match profile.kind {
        dbflux_core::ProxyKind::Http => "Http",
        dbflux_core::ProxyKind::Https => "Https",
        dbflux_core::ProxyKind::Socks5 => "Socks5",
    };

    let dto = dbflux_storage::repositories::proxy_profiles::ProxyProfileDto {
        id: profile.id.to_string(),
        name: profile.name.clone(),
        kind: kind_str.to_string(),
        host: profile.host.clone(),
        port: profile.port as i32,
        auth_kind: match &profile.auth {
            dbflux_core::ProxyAuth::None => "none".to_string(),
            dbflux_core::ProxyAuth::Basic { .. } => "basic".to_string(),
        },
        no_proxy: profile.no_proxy.clone(),
        enabled: profile.enabled,
        save_secret: profile.save_secret,
        ca_certificate_path: profile.ca_certificate_path.clone(),
        created_at: String::new(),
        updated_at: String::new(),
    };

    // Convert ProxyAuth to ProxyAuthDto for child table
    let auth_dto = match &profile.auth {
        dbflux_core::ProxyAuth::Basic { username } => {
            Some(dbflux_storage::repositories::proxy_auth::ProxyAuthDto {
                proxy_profile_id: profile.id.to_string(),
                username: Some(username.clone()),
                domain: None,
                password_secret_ref: None,
            })
        }
        dbflux_core::ProxyAuth::None => None,
    };

    repo.upsert(&dto, auth_dto.as_ref())
}

pub fn save_ssh_tunnels(
    runtime: &StorageRuntime,
    tunnels: &[SshTunnelProfile],
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo = runtime.ssh_tunnels();

    for tunnel in tunnels {
        save_ssh_tunnel_to(&repo, tunnel)?;
    }

    Ok(())
}

/// Upserts one SSH tunnel profile with its auth row. Never deletes anything.
pub fn save_ssh_tunnel(
    runtime: &StorageRuntime,
    tunnel: &SshTunnelProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    save_ssh_tunnel_to(&runtime.ssh_tunnels(), tunnel)
}

/// [`save_ssh_tunnel`] through a connection of its own to the database at
/// `db_path`, for a background thread.
pub fn save_ssh_tunnel_at(
    db_path: &std::path::Path,
    tunnel: &SshTunnelProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    let repo =
        dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository::open_at(
            db_path,
        )?;

    save_ssh_tunnel_to(&repo, tunnel)
}

/// Deletes the SSH tunnel profile row `id` and, by cascade, its auth row.
pub fn delete_ssh_tunnel(
    runtime: &StorageRuntime,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    runtime
        .ssh_tunnels()
        .delete_and_clear_references(&id.to_string())
}

/// [`delete_ssh_tunnel`] through a connection of its own to `db_path`.
pub fn delete_ssh_tunnel_at(
    db_path: &std::path::Path,
    id: uuid::Uuid,
) -> Result<(), dbflux_storage::error::StorageError> {
    dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository::open_at(db_path)?
        .delete_and_clear_references(&id.to_string())
}

/// The repository upsert writes the profile row and its auth row in one
/// transaction.
fn save_ssh_tunnel_to(
    repo: &dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository,
    tunnel: &SshTunnelProfile,
) -> Result<(), dbflux_storage::error::StorageError> {
    let auth_method_str = match &tunnel.config.auth_method {
        dbflux_core::SshAuthMethod::PrivateKey { .. } => "key",
        dbflux_core::SshAuthMethod::Password => "password",
    };

    let dto = dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileDto {
        id: tunnel.id.to_string(),
        name: tunnel.name.clone(),
        host: tunnel.config.host.clone(),
        port: tunnel.config.port as i32,
        user: tunnel.config.user.clone(),
        auth_method: auth_method_str.to_string(),
        key_path: None,
        passphrase_secret_ref: None,
        password_secret_ref: None,
        save_secret: tunnel.save_secret,
        ssh_config_host: tunnel.config.ssh_config_host.clone(),
        created_at: String::new(),
        updated_at: String::new(),
    };

    // Convert SshAuthMethod to SshTunnelAuthDto for child table
    let auth_dto = match &tunnel.config.auth_method {
        dbflux_core::SshAuthMethod::PrivateKey { key_path } => Some(
            dbflux_storage::repositories::ssh_tunnel_auth::SshTunnelAuthDto {
                ssh_tunnel_profile_id: tunnel.id.to_string(),
                key_path: key_path.as_ref().map(|p| p.to_string_lossy().to_string()),
                password_secret_ref: None,
                passphrase_secret_ref: None,
            },
        ),
        dbflux_core::SshAuthMethod::Password => Some(
            dbflux_storage::repositories::ssh_tunnel_auth::SshTunnelAuthDto {
                ssh_tunnel_profile_id: tunnel.id.to_string(),
                key_path: None,
                password_secret_ref: Some("dbflux:secret:ssh:password:placeholder".to_string()),
                passphrase_secret_ref: None,
            },
        ),
    };

    repo.upsert(&dto, auth_dto.as_ref())
}

// ---------------------------------------------------------------------------
// Configuration loading (read path - already migrated)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookLoadDiagnostic {
    pub row_id: String,
    pub row_name: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtectedHookRow {
    pub row_id: String,
    pub row_name: Option<String>,
}

/// Loaded durable configuration from `dbflux.db`.
pub struct LoadedConfig {
    pub general_settings: GeneralSettings,
    pub driver_overrides: HashMap<DriverKey, GlobalOverrides>,
    pub driver_settings: HashMap<DriverKey, FormValues>,
    pub hook_definitions: HashMap<String, EditableGlobalHook>,
    pub hook_load_diagnostics: Vec<HookLoadDiagnostic>,
    pub protected_hook_rows: Vec<ProtectedHookRow>,
    pub services: Vec<ServiceConfig>,
    pub profiles: Vec<ConnectionProfile>,
    pub auth_profiles: Vec<dbflux_core::AuthProfile>,
    pub proxy_profiles: Vec<ProxyProfile>,
    pub ssh_tunnels: Vec<SshTunnelProfile>,
}

/// Loads all durable config domains from `dbflux.db`.
///
/// Uses sensible defaults when repositories are empty (fresh install).
/// This function is the single entry point for loading all covered durable config
/// domains from SQLite storage.
pub fn load_config(
    runtime: &StorageRuntime,
) -> Result<LoadedConfig, dbflux_storage::error::StorageError> {
    let profiles_repo = runtime.connection_profiles();
    let auth_repo = runtime.auth_profiles();
    let proxy_repo = runtime.proxy_profiles();
    let ssh_repo = runtime.ssh_tunnels();
    let hooks_repo = runtime.hook_definitions();
    let general_settings = load_general_settings(&runtime.general_settings());
    let (driver_overrides, driver_settings) = load_driver_maps(
        &runtime.driver_overrides(),
        &runtime.driver_setting_values(),
    );
    let (hook_definitions, hook_load_diagnostics, protected_hook_rows) =
        load_hook_definitions(&hooks_repo).map_err(|error| error.reading("hook definitions"))?;
    let services = dbflux_storage::try_load_service_configs(runtime)
        .map_err(|error| error.reading("RPC services"))?;
    // Read errors propagate instead of loading as empty lists: the save paths
    // rewrite or delete rows from the in-memory state, so a partial load followed
    // by any edit would destroy the rows that failed to read.
    let profiles =
        load_profiles(&profiles_repo).map_err(|error| error.reading("connection profiles"))?;
    let auth_profiles =
        load_auth_profiles(&auth_repo).map_err(|error| error.reading("auth profiles"))?;
    let proxy_profiles = load_proxy_profiles(&proxy_repo, &proxy_repo.auth_repo())
        .map_err(|error| error.reading("proxy profiles"))?;
    let ssh_tunnels =
        load_ssh_tunnels(&ssh_repo).map_err(|error| error.reading("SSH tunnel profiles"))?;

    Ok(LoadedConfig {
        general_settings,
        driver_overrides,
        driver_settings,
        hook_definitions,
        hook_load_diagnostics,
        protected_hook_rows,
        services,
        profiles,
        auth_profiles,
        proxy_profiles,
        ssh_tunnels,
    })
}

// ---------------------------------------------------------------------------
// General Settings helpers
// ---------------------------------------------------------------------------

fn load_general_settings(
    repo: &dbflux_storage::repositories::general_settings::GeneralSettingsRepository,
) -> GeneralSettings {
    let dto = match repo.get() {
        Ok(Some(dto)) => dto,
        Ok(None) => {
            // No settings yet, use defaults
            return GeneralSettings::default();
        }
        Err(e) => {
            log::warn!("Failed to load general settings, using defaults: {}", e);
            return GeneralSettings::default();
        }
    };

    GeneralSettings {
        theme: theme_setting_from_storage(&dto.theme),
        style: app_style_from_storage(&dto.style),
        restore_session_on_startup: dto.restore_session_on_startup != 0,
        reopen_last_connections: dto.reopen_last_connections != 0,
        default_focus_on_startup: match dto.default_focus_on_startup.as_str() {
            "last_tab" => dbflux_core::StartupFocus::LastTab,
            _ => dbflux_core::StartupFocus::Sidebar,
        },
        max_history_entries: dto.max_history_entries as usize,
        auto_save_interval_ms: dto.auto_save_interval_ms as u64,
        default_refresh_policy: match dto.default_refresh_policy.as_str() {
            "interval" => dbflux_core::RefreshPolicySetting::Interval,
            _ => dbflux_core::RefreshPolicySetting::Manual,
        },
        default_refresh_interval_secs: dto.default_refresh_interval_secs as u32,
        max_concurrent_background_tasks: dto.max_concurrent_background_tasks as usize,
        auto_refresh_pause_on_error: dto.auto_refresh_pause_on_error != 0,
        auto_refresh_only_if_visible: dto.auto_refresh_only_if_visible != 0,
        confirm_dangerous_queries: dto.confirm_dangerous_queries != 0,
        dangerous_requires_where: dto.dangerous_requires_where != 0,
        dangerous_requires_preview: dto.dangerous_requires_preview != 0,
        workspace_inspector_width_px: inspector_width_from_storage(
            dto.workspace_inspector_width_px,
        ),
        schema_snapshot_retention: dto.schema_snapshot_retention as usize,
        object_preview_size_limit_mib: dto.object_preview_size_limit_mib as u64,
        language: language_setting_from_storage(&dto.language),
        key_value_size_limit_mib: dto.key_value_size_limit_mib as u64,
        vim_mode: dto.vim_mode != 0,
        table_alias_completion: dto.table_alias_completion != 0,
        table_alias_use_as: dto.table_alias_use_as != 0,
        editor_row_limit: usize::try_from(dto.editor_row_limit)
            .ok()
            .filter(|value| *value > 0)
            .unwrap_or(10_000),
        vim_leader: dto.vim_leader,
        ui_font_family: GeneralSettings::normalize_font_family(dto.ui_font_family),
        ui_font_size: font_size_from_storage(
            dto.ui_font_size,
            GeneralSettings::DEFAULT_UI_FONT_SIZE,
        ),
        editor_font_family: GeneralSettings::normalize_font_family(dto.editor_font_family),
        editor_font_size: font_size_from_storage(
            dto.editor_font_size,
            GeneralSettings::DEFAULT_EDITOR_FONT_SIZE,
        ),
        grid_font_family: GeneralSettings::normalize_font_family(dto.grid_font_family),
        grid_font_size: font_size_from_storage(
            dto.grid_font_size,
            GeneralSettings::DEFAULT_GRID_FONT_SIZE,
        ),
        toast_auto_dismiss_secs: u32::try_from(dto.toast_auto_dismiss_secs)
            .unwrap_or(GeneralSettings::DEFAULT_TOAST_AUTO_DISMISS_SECS),
        error_toast_auto_dismiss_secs: u32::try_from(dto.error_toast_auto_dismiss_secs)
            .unwrap_or(GeneralSettings::DEFAULT_ERROR_TOAST_AUTO_DISMISS_SECS),
        grid_fk_labels: dto.grid_fk_labels != 0,
        scrollbar_visibility: scrollbar_visibility_from_storage(&dto.scrollbar_visibility),
        accent_dark: accent_from_storage(dto.accent_dark.as_deref()),
        accent_light: accent_from_storage(dto.accent_light.as_deref()),
        mcp_approval_notifications: dto.mcp_approval_notifications != 0,
        reduce_motion: dto.reduce_motion != 0,
        key_hints_enabled: dto.key_hints_enabled != 0,
        key_hints_style: key_hints_style_from_storage(&dto.key_hints_style),
        key_hints_delay_ms: GeneralSettings::clamp_key_hints_delay_ms(
            u32::try_from(dto.key_hints_delay_ms)
                .unwrap_or(GeneralSettings::DEFAULT_KEY_HINTS_DELAY_MS),
        ),
        key_hints_order: key_hints_order_from_storage(&dto.key_hints_order),
        key_hints_scope: key_hints_scope_from_storage(&dto.key_hints_scope),
    }
}

/// Reads a stored accent. A value that is not `#RRGGBB` (written by hand or
/// by another build) reads as no override, so the palette accent applies and
/// the rest of the settings still load.
fn accent_from_storage(stored: Option<&str>) -> Option<dbflux_core::AccentColor> {
    stored.and_then(dbflux_core::AccentColor::parse)
}

/// Converts a stored inspector width to the `f32` the settings carry. A
/// width that is not a positive finite `f32` falls back to the default.
fn inspector_width_from_storage(width: Option<f64>) -> Option<f32> {
    width
        .map(|width| width as f32)
        .filter(|width| width.is_finite() && *width > 0.0)
}

/// Converts a stored font size to the clamped `f32` the settings carry.
/// Values beyond `f32` range become infinite and fall back to `default`.
fn font_size_from_storage(size: f64, default: f32) -> f32 {
    GeneralSettings::clamp_font_size(size as f32, default)
}

fn general_settings_theme_to_storage(theme: dbflux_core::ThemeSetting) -> &'static str {
    match theme {
        dbflux_core::ThemeSetting::System => "system",
        dbflux_core::ThemeSetting::Dark => "dark",
        dbflux_core::ThemeSetting::Light => "light",
    }
}

fn theme_setting_from_storage(theme: &str) -> dbflux_core::ThemeSetting {
    match theme {
        "system" => dbflux_core::ThemeSetting::System,
        "light" => dbflux_core::ThemeSetting::Light,
        _ => dbflux_core::ThemeSetting::Dark,
    }
}

/// Maps a storage `language` string to a `GeneralSettings::language` value.
///
/// The value passes through unvalidated on purpose: the supported set of
/// languages is derived from the translation catalogs in `dbflux_i18n`, and
/// this app/core layer must not duplicate it. `dbflux_i18n::resolve` treats
/// any unrecognized value as "follow the system locale", so a stale or
/// not-yet-shipped language code degrades safely instead of being erased
/// here and losing the user's choice across an upgrade cycle.
fn language_setting_from_storage(language: &str) -> String {
    language.to_string()
}

/// Maps a storage `style` string to `AppStyle`.
///
/// Unknown values (including future variants from a newer binary) fall back to
/// `AppStyle::Default` so the user always gets a usable UI.
fn app_style_from_storage(style: &str) -> dbflux_core::AppStyle {
    match style {
        "compact" => dbflux_core::AppStyle::Compact,
        _ => dbflux_core::AppStyle::Default,
    }
}

fn scrollbar_visibility_to_storage(visibility: dbflux_core::ScrollbarVisibility) -> &'static str {
    match visibility {
        dbflux_core::ScrollbarVisibility::WhileScrolling => "while_scrolling",
        dbflux_core::ScrollbarVisibility::OnHover => "on_hover",
        dbflux_core::ScrollbarVisibility::Always => "always",
    }
}

/// Maps a storage `scrollbar_visibility` string to `ScrollbarVisibility`.
///
/// Unknown values fall back to `WhileScrolling`, the behavior before the
/// setting existed.
fn scrollbar_visibility_from_storage(visibility: &str) -> dbflux_core::ScrollbarVisibility {
    match visibility {
        "on_hover" => dbflux_core::ScrollbarVisibility::OnHover,
        "always" => dbflux_core::ScrollbarVisibility::Always,
        _ => dbflux_core::ScrollbarVisibility::WhileScrolling,
    }
}

fn key_hints_style_to_storage(style: dbflux_core::KeyHintStyleSetting) -> &'static str {
    match style {
        dbflux_core::KeyHintStyleSetting::Island => "island",
        dbflux_core::KeyHintStyleSetting::Bar => "bar",
        dbflux_core::KeyHintStyleSetting::Corner => "corner",
    }
}

/// Maps a storage `key_hints_style` string to `KeyHintStyleSetting`.
///
/// Unknown values fall back to `Island`, the default style.
fn key_hints_style_from_storage(style: &str) -> dbflux_core::KeyHintStyleSetting {
    match style {
        "bar" => dbflux_core::KeyHintStyleSetting::Bar,
        "corner" => dbflux_core::KeyHintStyleSetting::Corner,
        _ => dbflux_core::KeyHintStyleSetting::Island,
    }
}

fn key_hints_order_to_storage(order: dbflux_core::KeyHintOrderSetting) -> &'static str {
    match order {
        dbflux_core::KeyHintOrderSetting::Keymap => "keymap",
        dbflux_core::KeyHintOrderSetting::Alphabetical => "alphabetical",
    }
}

/// Maps a storage `key_hints_order` string to `KeyHintOrderSetting`.
///
/// Unknown values fall back to `Keymap`, the default order.
fn key_hints_order_from_storage(order: &str) -> dbflux_core::KeyHintOrderSetting {
    match order {
        "alphabetical" => dbflux_core::KeyHintOrderSetting::Alphabetical,
        _ => dbflux_core::KeyHintOrderSetting::Keymap,
    }
}

fn key_hints_scope_to_storage(scope: dbflux_core::KeyHintScopeSetting) -> &'static str {
    match scope {
        dbflux_core::KeyHintScopeSetting::LeaderOnly => "leader_only",
        dbflux_core::KeyHintScopeSetting::AnyPending => "any_pending",
    }
}

/// Maps a storage `key_hints_scope` string to `KeyHintScopeSetting`.
///
/// Unknown values fall back to `LeaderOnly`, the default scope.
fn key_hints_scope_from_storage(scope: &str) -> dbflux_core::KeyHintScopeSetting {
    match scope {
        "any_pending" => dbflux_core::KeyHintScopeSetting::AnyPending,
        _ => dbflux_core::KeyHintScopeSetting::LeaderOnly,
    }
}

// ---------------------------------------------------------------------------
// Hook Definitions helpers
// ---------------------------------------------------------------------------
// Driver Maps helpers
// ---------------------------------------------------------------------------

fn load_driver_maps(
    overrides_repo: &dbflux_storage::repositories::driver_overrides::DriverOverridesRepository,
    values_repo: &dbflux_storage::repositories::driver_setting_values::DriverSettingValuesRepository,
) -> (
    HashMap<DriverKey, GlobalOverrides>,
    HashMap<DriverKey, FormValues>,
) {
    let mut overrides = HashMap::new();
    let mut settings = HashMap::new();

    if let Ok(entries) = overrides_repo.all() {
        for entry in entries {
            let key = entry.driver_key.clone();
            let refresh_policy = entry.refresh_policy.as_ref().map(|rp| match rp.as_str() {
                "interval" => dbflux_core::RefreshPolicySetting::Interval,
                _ => dbflux_core::RefreshPolicySetting::Manual,
            });

            let ov = GlobalOverrides {
                refresh_policy,
                refresh_interval_secs: entry.refresh_interval_secs.map(|v| v as u32),
                confirm_dangerous: entry.confirm_dangerous.map(|v| v != 0),
                requires_where: entry.requires_where.map(|v| v != 0),
                requires_preview: entry.requires_preview.map(|v| v != 0),
            };

            if !ov.is_empty() {
                overrides.insert(key.clone(), ov);
            }

            if let Ok(values) = values_repo.get_for_driver(&key) {
                let mut form_values = FormValues::new();
                for v in values {
                    if let Some(val) = v.setting_value {
                        form_values.insert(v.setting_key, val);
                    }
                }
                if !form_values.is_empty() {
                    settings.insert(key, form_values);
                }
            }
        }
    }

    (overrides, settings)
}

// ---------------------------------------------------------------------------
// Hook Definitions helpers
// ---------------------------------------------------------------------------

type LoadedHookDefinitions = (
    HashMap<String, EditableGlobalHook>,
    Vec<HookLoadDiagnostic>,
    Vec<ProtectedHookRow>,
);

fn load_hook_definitions(
    repo: &dbflux_storage::repositories::hook_definitions::HookDefinitionRepository,
) -> Result<LoadedHookDefinitions, dbflux_storage::error::StorageError> {
    let mut map = HashMap::new();
    let mut diagnostics = Vec::new();
    let mut protected_rows = Vec::new();

    for dto in repo.all()? {
        let row_name = Some(dto.name.clone());
        let kind = match dto.kind_json.as_deref() {
            Some(kind_json) => match serde_json::from_str(kind_json) {
                Ok(kind) => kind,
                Err(error) => {
                    diagnostics.push(HookLoadDiagnostic {
                        row_id: dto.id.clone(),
                        row_name: row_name.clone(),
                        message: format!("Invalid canonical hook payload: {error}"),
                    });
                    protected_rows.push(ProtectedHookRow {
                        row_id: dto.id,
                        row_name,
                    });
                    continue;
                }
            },
            None => match dto.script_ref.clone() {
                Some(command) => dbflux_core::HookKind::Command {
                    command,
                    args: Vec::new(),
                },
                None => {
                    diagnostics.push(HookLoadDiagnostic {
                        row_id: dto.id.clone(),
                        row_name: row_name.clone(),
                        message: "Legacy hook row has no unambiguous payload".to_string(),
                    });
                    protected_rows.push(ProtectedHookRow {
                        row_id: dto.id,
                        row_name,
                    });
                    continue;
                }
            },
        };

        let env = match repo.get_env(&dto.id) {
            Ok(env) => env,
            Err(error) => {
                diagnostics.push(HookLoadDiagnostic {
                    row_id: dto.id.clone(),
                    row_name: row_name.clone(),
                    message: format!("Unable to load hook environment: {error}"),
                });
                protected_rows.push(ProtectedHookRow {
                    row_id: dto.id,
                    row_name,
                });
                continue;
            }
        };

        let execution_mode = match dto.execution_mode.as_str() {
            "Detached" => dbflux_core::HookExecutionMode::Detached,
            _ => dbflux_core::HookExecutionMode::Blocking,
        };
        let on_failure = match dto.on_failure.as_str() {
            "Disconnect" => dbflux_core::HookFailureMode::Disconnect,
            "Ignore" => dbflux_core::HookFailureMode::Ignore,
            _ => dbflux_core::HookFailureMode::Warn,
        };
        let hook = dbflux_core::ConnectionHook {
            enabled: dto.enabled,
            kind,
            cwd: dto.cwd.as_ref().map(std::path::PathBuf::from),
            env,
            inherit_env: dto.inherit_env,
            env_denylist: dto.env_denylist.clone(),
            timeout_ms: dto.timeout_ms.map(|v| v as u64),
            execution_mode,
            ready_signal: dto.ready_signal.clone(),
            on_failure,
        };

        map.insert(
            dto.name,
            EditableGlobalHook {
                id: Some(dto.id),
                hook,
            },
        );
    }

    Ok((map, diagnostics, protected_rows))
}

// ---------------------------------------------------------------------------
// Services helpers
// ---------------------------------------------------------------------------

fn rpc_service_kind_to_storage(kind: RpcServiceKind) -> &'static str {
    match kind {
        RpcServiceKind::Driver => "driver",
        RpcServiceKind::AuthProvider => "auth_provider",
        RpcServiceKind::SecretProvider => "secret_provider",
    }
}

// ---------------------------------------------------------------------------
// Profile helpers
// ---------------------------------------------------------------------------

/// Loads settings_overrides and connection_settings from profile settings DTOs.
fn load_profile_settings(
    settings: &[ConnectionProfileSettingDto],
) -> (Option<GlobalOverrides>, Option<FormValues>) {
    let mut settings_overrides = GlobalOverrides::default();
    let mut connection_settings = FormValues::default();
    let mut has_overrides = false;
    let mut has_conn_settings = false;

    for setting in settings {
        let key = &setting.setting_key;
        let value = setting.setting_value.as_ref();

        if key.starts_with("overrides.") {
            has_overrides = true;
            match key.as_str() {
                "overrides.refresh_policy" => {
                    if let Some(v) = value {
                        settings_overrides.refresh_policy = match v.as_str() {
                            "interval" => Some(dbflux_core::RefreshPolicySetting::Interval),
                            "manual" => Some(dbflux_core::RefreshPolicySetting::Manual),
                            _ => None,
                        };
                    }
                }
                "overrides.refresh_interval_secs" => {
                    if let Some(v) = value {
                        settings_overrides.refresh_interval_secs = v.parse().ok();
                    }
                }
                "overrides.confirm_dangerous" => {
                    if let Some(v) = value {
                        settings_overrides.confirm_dangerous = v.parse().ok();
                    }
                }
                "overrides.requires_where" => {
                    if let Some(v) = value {
                        settings_overrides.requires_where = v.parse().ok();
                    }
                }
                "overrides.requires_preview" => {
                    if let Some(v) = value {
                        settings_overrides.requires_preview = v.parse().ok();
                    }
                }
                _ => {}
            }
        } else if key.starts_with("conn.") {
            has_conn_settings = true;
            let conn_key = key.trim_start_matches("conn.").to_string();
            if let Some(v) = value {
                connection_settings.insert(conn_key, v.clone());
            }
        }
    }

    let settings_overrides = if has_overrides {
        Some(settings_overrides)
    } else {
        None
    };
    let connection_settings = if has_conn_settings {
        Some(connection_settings)
    } else {
        None
    };

    (settings_overrides, connection_settings)
}

/// Loads ConnectionHooks from hook DTOs.
fn load_connection_hooks_from_dtos(
    hooks: &[ConnectionProfileHookDto],
    hook_args_repo: &dbflux_storage::repositories::connection_profile_hook_args::ConnectionProfileHookArgsRepository,
    hook_envs_repo: &dbflux_storage::repositories::connection_profile_hook_envs::ConnectionProfileHookEnvsRepository,
) -> Result<ConnectionHooks, dbflux_storage::error::StorageError> {
    let mut result = ConnectionHooks::default();

    for hook_dto in hooks {
        let phase = match hook_dto.phase.as_str() {
            "pre_connect" => HookPhase::PreConnect,
            "post_connect" => HookPhase::PostConnect,
            "pre_disconnect" => HookPhase::PreDisconnect,
            "post_disconnect" => HookPhase::PostDisconnect,
            _ => continue,
        };

        let execution_mode = match hook_dto.execution_mode.as_str() {
            "detached" => HookExecutionMode::Detached,
            _ => HookExecutionMode::Blocking,
        };

        let on_failure = match hook_dto.on_failure.as_str() {
            "disconnect" => HookFailureMode::Disconnect,
            "ignore" => HookFailureMode::Ignore,
            _ => HookFailureMode::Warn,
        };

        let kind = match hook_dto.hook_kind.as_str() {
            "command" => HookKind::Command {
                command: hook_dto.command.clone().unwrap_or_default(),
                args: vec![],
            },
            "script" => {
                let language = match hook_dto.script_language.as_deref() {
                    Some("python") => ScriptLanguage::Python,
                    Some("bash") | Some("sh") => ScriptLanguage::Bash,
                    _ => continue,
                };
                let source = match hook_dto.script_source_type.as_deref() {
                    Some("file") => match hook_dto.script_path.as_ref() {
                        Some(path) => ScriptSource::File { path: path.into() },
                        None => continue,
                    },
                    _ => ScriptSource::Inline {
                        content: hook_dto.script_content.clone().unwrap_or_default(),
                    },
                };

                HookKind::Script {
                    language,
                    source,
                    interpreter: hook_dto.script_interpreter.clone(),
                }
            }
            "lua" => {
                let source = match hook_dto.lua_source_type.as_deref() {
                    Some("file") => match hook_dto.lua_path.as_ref() {
                        Some(path) => ScriptSource::File { path: path.into() },
                        None => continue,
                    },
                    _ => ScriptSource::Inline {
                        content: hook_dto.lua_content.clone().unwrap_or_default(),
                    },
                };

                HookKind::Lua {
                    source,
                    capabilities: dbflux_core::LuaCapabilities {
                        logging: hook_dto.lua_log,
                        env_read: hook_dto.lua_env_read,
                        connection_metadata: hook_dto.lua_conn_metadata,
                        process_run: hook_dto.lua_process_run,
                    },
                }
            }
            _ => continue,
        };

        let kind = match kind {
            HookKind::Command { command, .. } => HookKind::Command {
                command,
                args: hook_args_repo
                    .get_for_hook(&hook_dto.id)?
                    .into_iter()
                    .map(|arg| arg.value)
                    .collect(),
            },
            other => other,
        };

        let hook = ConnectionHook {
            enabled: hook_dto.enabled,
            kind,
            cwd: hook_dto.cwd.as_ref().map(std::path::PathBuf::from),
            env: hook_envs_repo
                .get_for_hook(&hook_dto.id)?
                .into_iter()
                .map(|env| (env.key, env.value))
                .collect(),
            inherit_env: hook_dto.inherit_env,
            env_denylist: hook_dto.env_denylist.clone(),
            timeout_ms: hook_dto.timeout_ms.map(|v| v as u64),
            execution_mode,
            ready_signal: hook_dto.ready_signal.clone(),
            on_failure,
        };

        result.phase_hooks_mut(phase).push(hook);
    }

    Ok(result)
}

/// Loads ConnectionHookBindings from binding DTOs.
fn load_hook_bindings_from_dtos(
    bindings: &[ConnectionProfileHookBindingDto],
) -> ConnectionHookBindings {
    use std::collections::HashMap;

    // Group by phase and sort by order_index
    let mut by_phase: HashMap<String, Vec<(i32, String)>> = HashMap::new();
    for b in bindings {
        by_phase
            .entry(b.phase.clone())
            .or_default()
            .push((b.order_index, b.hook_id.clone()));
    }

    // Sort each phase's bindings by order_index and extract hook names
    let mut result = ConnectionHookBindings::default();
    for (phase, mut items) in by_phase {
        items.sort_by_key(|k| k.0);
        let hook_names: Vec<String> = items.into_iter().map(|(_, name)| name).collect();
        match phase.as_str() {
            "pre_connect" => result.pre_connect = hook_names,
            "post_connect" => result.post_connect = hook_names,
            "pre_disconnect" => result.pre_disconnect = hook_names,
            "post_disconnect" => result.post_disconnect = hook_names,
            _ => {}
        }
    }

    result
}

/// `load_profiles` has no error channel, so a stored value reference that cannot be
/// rebuilt is skipped while the rest of the profile still loads. The warning keeps that
/// skip visible; it names the field but never a stored value.
fn warn_dropped_value_ref(profile_id: &str, ref_key: &str, kind: &str, missing: &str) {
    log::warn!(
        "Skipping {kind} value reference for field '{ref_key}' of connection profile {profile_id}: the stored row has no {missing}"
    );
}

fn load_profiles(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
) -> Result<Vec<ConnectionProfile>, dbflux_storage::error::StorageError> {
    let mut profiles = Vec::new();

    for dto in repo.all()? {
        let profile_id = dto.id.clone();
        match load_profile(repo, dto) {
            Ok(Some(profile)) => profiles.push(profile),
            Ok(None) => {}
            // Leaving the profile out of memory keeps its rows intact:
            // `save_profiles` only writes the profiles it is given.
            Err(error) => {
                log::error!("Skipping connection profile {profile_id}: failed to load: {error}");
            }
        }
    }

    Ok(profiles)
}

/// Builds one profile from its row and child rows. `Ok(None)` skips a row that
/// cannot be represented; a failed child read is an error, never an empty list.
fn load_profile(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    dto: dbflux_storage::repositories::connection_profiles::ConnectionProfileDto,
) -> Result<Option<ConnectionProfile>, dbflux_storage::error::StorageError> {
    let profile_id = &dto.id;
    let Ok(id) = uuid::Uuid::parse_str(profile_id) else {
        return Ok(None);
    };

    // Load DbConfig from connection_driver_configs (native columns)
    let driver_configs_repo = repo.driver_configs();
    let driver_dto = driver_configs_repo.get_for_profile(profile_id)?;
    let Some(config) = driver_dto.and_then(|d| d.to_db_config()).or_else(|| {
        // Fallback: construct default config based on kind if driver config is missing
        dto.kind.as_ref().and_then(|kind_str| {
            let kind = str_to_db_kind(kind_str)?;
            Some(default_db_config_for_kind(kind))
        })
    }) else {
        return Ok(None);
    };

    // Load settings overrides and connection settings from connection_profile_settings
    let settings_repo = repo.settings();
    let settings = settings_repo.get_for_profile(profile_id)?;
    let (settings_overrides, connection_settings) = load_profile_settings(&settings);

    let value_refs_map = repo
        .value_refs()
        .get_for_profile(profile_id)?
        .into_iter()
        .filter_map(|value_ref| value_ref_from_dto(profile_id, value_ref))
        .collect();

    let access_kind = load_access_kind(repo, &dto)?;

    // Load hooks from connection_profile_hooks
    let hooks_repo = repo.hooks();
    let hooks_dtos = hooks_repo.get_for_profile(profile_id)?;
    let hooks = if hooks_dtos.is_empty() {
        None
    } else {
        Some(load_connection_hooks_from_dtos(
            &hooks_dtos,
            &repo.hook_args(),
            &repo.hook_envs(),
        )?)
    };

    // Load hook bindings from connection_profile_hook_bindings
    let bindings_repo = repo.hook_bindings();
    let bindings = bindings_repo.get_for_profile(profile_id)?;
    let hook_bindings = if bindings.is_empty() {
        None
    } else {
        Some(load_hook_bindings_from_dtos(&bindings))
    };

    let mcp_governance = load_mcp_governance(repo, profile_id)?;

    Ok(Some(ConnectionProfile {
        id,
        name: dto.name,
        kind: dto.kind.as_ref().and_then(|k| str_to_db_kind(k)),
        driver_id: dto.driver_id,
        config,
        runtime: Default::default(),
        save_password: dto.save_password,
        settings_overrides,
        connection_settings,
        hooks,
        hook_bindings,
        proxy_profile_id: dto
            .proxy_profile_id
            .as_ref()
            .and_then(|s| uuid::Uuid::parse_str(s).ok()),
        auth_profile_id: dto
            .auth_profile_id
            .as_ref()
            .and_then(|s| uuid::Uuid::parse_str(s).ok()),
        value_refs: value_refs_map,
        access_kind,
        mcp_governance,
        read_only_flag: dto.read_only,
        environment: dto
            .environment
            .as_deref()
            .and_then(dbflux_core::ConnectionEnvironment::from_id),
        custom_environment_id: dto.custom_environment_id.as_deref().and_then(|id| {
            uuid::Uuid::parse_str(id)
                .inspect_err(|error| {
                    log::warn!("Ignoring invalid custom environment id {id:?}: {error}")
                })
                .ok()
        }),
        environment_rule_override: dto
            .environment_rule_override
            .as_deref()
            .map(dbflux_core::EnvironmentRule::from_stored),
        navigator_view: dbflux_core::NavigatorView::from_storage_str(&dto.navigator_view),
        show_all_databases: dto.show_all_databases,
    }))
}

/// Loads every environment with its tone and safety rule.
///
/// Rows that cannot be read as an environment (an unknown built-in id or an
/// invalid UUID) are skipped with a warning; the built-in environments are
/// always present, with no rule unless one is stored.
pub fn load_environment_catalog(
    runtime: &StorageRuntime,
) -> Result<dbflux_core::EnvironmentCatalog, dbflux_storage::error::StorageError> {
    let mut catalog = dbflux_core::EnvironmentCatalog::default();

    for dto in runtime.environments().list()? {
        catalog.apply_stored(&dto.id, dto.name, &dto.tone, &dto.rule, dto.built_in);
    }

    Ok(catalog)
}

fn value_ref_from_dto(
    profile_id: &str,
    vr: dbflux_storage::repositories::connection_profile_value_refs::ConnectionProfileValueRefDto,
) -> Option<(String, ValueRef)> {
    let kind = dbflux_storage::repositories::connection_profile_value_refs::RefKind::try_parse(
        &vr.ref_kind,
    )?;
    let value_ref = match kind {
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::Literal => {
            ValueRef::Literal {
                value: vr.literal_value.unwrap_or(vr.ref_value),
            }
        }
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::Env => {
            ValueRef::Env {
                key: vr.env_key.unwrap_or(vr.ref_value),
            }
        }
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::Dotenv => {
            let Some(key) = vr.env_key else {
                warn_dropped_value_ref(profile_id, &vr.ref_key, "dotenv", "key");
                return None;
            };
            ValueRef::Dotenv {
                path: vr.ref_value,
                key,
            }
        }
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::File => {
            ValueRef::File {
                path: vr.ref_value,
                json_key: vr.ref_json_key,
            }
        }
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::Secret => {
            let Some(provider) = vr.ref_provider else {
                warn_dropped_value_ref(profile_id, &vr.ref_key, "secret", "provider");
                return None;
            };
            ValueRef::Secret {
                locator: vr.secret_locator.unwrap_or(vr.ref_value),
                provider,
                json_key: vr.ref_json_key,
            }
        }
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::Param => {
            let Some(provider) = vr.ref_provider else {
                warn_dropped_value_ref(profile_id, &vr.ref_key, "parameter", "provider");
                return None;
            };
            ValueRef::Parameter {
                name: vr.param_name.unwrap_or(vr.ref_value),
                provider,
                json_key: vr.ref_json_key,
            }
        }
        dbflux_storage::repositories::connection_profile_value_refs::RefKind::Auth => {
            ValueRef::Auth {
                field: vr.auth_field.unwrap_or(vr.ref_value),
            }
        }
    };
    Some((vr.ref_key, value_ref))
}

fn load_access_kind(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    dto: &dbflux_storage::repositories::connection_profiles::ConnectionProfileDto,
) -> Result<Option<AccessKind>, dbflux_storage::error::StorageError> {
    let access_params_repo = repo.access_params();
    let access_params = access_params_repo.get_for_profile(&dto.id)?;
    let access_kind = if dto.access_kind.as_deref() == Some("direct") {
        Some(AccessKind::Direct)
    } else if dto.access_kind.as_deref() == Some("ssh") {
        dto.ssh_tunnel_profile_id.as_ref().and_then(|s| {
            uuid::Uuid::parse_str(s).ok().map(|id| AccessKind::Ssh {
                ssh_tunnel_profile_id: id,
            })
        })
    } else if dto.access_kind.as_deref() == Some("proxy") {
        dto.proxy_profile_id.as_ref().and_then(|s| {
            uuid::Uuid::parse_str(s).ok().map(|id| AccessKind::Proxy {
                proxy_profile_id: id,
            })
        })
    } else if dto.access_kind.as_deref() == Some("managed") {
        let params = access_params
            .into_iter()
            .map(|p| (p.param_key, p.param_value))
            .collect();
        Some(AccessKind::Managed {
            provider: dto.access_provider.clone().unwrap_or_default(),
            params,
        })
    } else {
        None
    };

    Ok(access_kind)
}

fn load_mcp_governance(
    repo: &dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository,
    profile_id: &str,
) -> Result<Option<ConnectionMcpGovernance>, dbflux_storage::error::StorageError> {
    let gov_repo = repo.governance();
    let gov_enabled = gov_repo
        .get_for_profile(profile_id)?
        .into_iter()
        .find(|e| e.governance_key == "enabled")
        .and_then(|e| e.governance_value.and_then(|v| v.parse().ok()));
    let gov_bindings_repo = repo.governance_bindings();
    let gov_bindings = gov_bindings_repo.get_for_profile(profile_id)?;
    let mcp_governance = if gov_enabled.is_some() || !gov_bindings.is_empty() {
        let mut policy_bindings = Vec::new();
        for binding in &gov_bindings {
            let roles_repo = repo.governance_binding_roles();
            let policies_repo = repo.governance_binding_policies();
            let role_ids = roles_repo
                .get_for_binding(&binding.id)?
                .into_iter()
                .map(|r| r.role_id)
                .collect();
            let policy_ids = policies_repo
                .get_for_binding(&binding.id)?
                .into_iter()
                .map(|p| p.policy_id)
                .collect();
            policy_bindings.push(ConnectionMcpPolicyBinding {
                actor_id: binding.actor_id.clone(),
                role_ids,
                policy_ids,
            });
        }
        Some(ConnectionMcpGovernance {
            enabled: gov_enabled.unwrap_or(false),
            policy_bindings,
        })
    } else {
        None
    };

    Ok(mcp_governance)
}

// ---------------------------------------------------------------------------
// Auth Profile helpers
// ---------------------------------------------------------------------------

fn load_auth_profiles(
    repo: &dbflux_storage::repositories::auth_profiles::AuthProfileRepository,
) -> Result<Vec<dbflux_core::AuthProfile>, dbflux_storage::error::StorageError> {
    let mut profiles = Vec::new();

    for dto in repo.all()? {
        // A row with an invalid ID is skipped before its fields are read, so
        // its field read cannot stop startup; `save_auth_profiles` leaves such
        // rows alone.
        let Ok(id) = uuid::Uuid::parse_str(&dto.id) else {
            log::warn!("Skipping auth profile with invalid ID '{}'", dto.id);
            continue;
        };
        // A row whose fields fail to read cannot be skipped: `save_auth_profiles`
        // deletes every stored row that is not in memory, so the next auth
        // profile edit would delete it.
        let fields = repo.get_fields(&dto.id)?;
        profiles.push(dbflux_core::AuthProfile {
            id,
            name: dto.name,
            provider_id: dto.provider_id,
            fields,
            // Re-hydrated from the keyring by AppState after load, where
            // the auth-provider registry is available to identify which
            // fields are secret-kind.
            secret_fields: std::collections::HashMap::new(),
            enabled: dto.enabled,
            read_only: false,
            dangling_origin: dto.dangling_origin,
        });
    }

    Ok(profiles)
}

// ---------------------------------------------------------------------------
// Proxy Profile helpers
// ---------------------------------------------------------------------------

fn load_proxy_profiles(
    repo: &dbflux_storage::repositories::proxy_profiles::ProxyProfileRepository,
    auth_repo: &dbflux_storage::repositories::proxy_auth::ProxyAuthRepository,
) -> Result<Vec<ProxyProfile>, dbflux_storage::error::StorageError> {
    let mut proxies = Vec::new();

    for dto in repo.all()? {
        proxies.extend(proxy_from_dto(dto, auth_repo)?);
    }

    Ok(proxies)
}

/// One stored proxy row as a profile; a row whose id is not a UUID is skipped.
fn proxy_from_dto(
    dto: dbflux_storage::repositories::proxy_profiles::ProxyProfileDto,
    auth_repo: &dbflux_storage::repositories::proxy_auth::ProxyAuthRepository,
) -> Result<Option<ProxyProfile>, dbflux_storage::error::StorageError> {
    let Ok(id) = uuid::Uuid::parse_str(&dto.id) else {
        return Ok(None);
    };
    let auth = match dto.auth_kind.as_str() {
        // A proxy left out of the list would make every connection that
        // references it dial direct, so a failed read stops the load.
        "basic" => match auth_repo.get(&dto.id)? {
            Some(auth_dto) => dbflux_core::ProxyAuth::Basic {
                username: auth_dto.username.unwrap_or_default(),
            },
            None => dbflux_core::ProxyAuth::None,
        },
        _ => dbflux_core::ProxyAuth::None,
    };
    let kind = match dto.kind.to_lowercase().as_str() {
        "http" => dbflux_core::ProxyKind::Http,
        "https" => dbflux_core::ProxyKind::Https,
        "socks5" | "socks" => dbflux_core::ProxyKind::Socks5,
        _ => dbflux_core::ProxyKind::Http,
    };
    Ok(Some(ProxyProfile {
        id,
        name: dto.name,
        kind,
        host: dto.host,
        port: dto.port as u16,
        auth,
        no_proxy: dto.no_proxy,
        enabled: dto.enabled,
        save_secret: dto.save_secret,
        ca_certificate_path: dto.ca_certificate_path,
    }))
}

// ---------------------------------------------------------------------------
// SSH Tunnel helpers
// ---------------------------------------------------------------------------

/// The stored SSH tunnels, and the tunnel of each connection that dials
/// through one, read over connections of their own for a background thread.
pub(crate) fn load_ssh_access_at(
    db_path: &std::path::Path,
) -> Result<
    (Vec<SshTunnelProfile>, HashMap<uuid::Uuid, uuid::Uuid>),
    dbflux_storage::error::StorageError,
> {
    use dbflux_storage::repositories::connection_profiles::ConnectionProfileRepository;
    use dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository;

    // It replaces a list that is complete, so a tunnel that cannot be read
    // fails the whole read.
    let repo = SshTunnelProfileRepository::open_at(db_path)?;
    let tunnels = repo
        .all()?
        .into_iter()
        .filter_map(|dto| ssh_tunnel_of(&repo, dto).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let connections = ConnectionProfileRepository::open_at(db_path)?
        .all()?
        .into_iter()
        .filter(|row| row.access_kind.as_deref() == Some("ssh"))
        .filter_map(|row| {
            let id = uuid::Uuid::parse_str(&row.id).ok()?;
            let tunnel = uuid::Uuid::parse_str(row.ssh_tunnel_profile_id.as_deref()?).ok()?;

            Some((id, tunnel))
        })
        .collect();

    Ok((tunnels, connections))
}

/// The tunnels that can be read. One whose authentication cannot be is left
/// out: `save_ssh_tunnels` only upserts, so its row keeps its stored data.
fn load_ssh_tunnels(
    repo: &dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository,
) -> Result<Vec<SshTunnelProfile>, dbflux_storage::error::StorageError> {
    let mut tunnels = Vec::new();

    for dto in repo.all()? {
        let id = dto.id.clone();
        match ssh_tunnel_of(repo, dto) {
            Ok(tunnel) => tunnels.extend(tunnel),
            Err(error) => {
                log::warn!("Skipping SSH tunnel profile {id}: failed to load: {error}");
            }
        }
    }

    Ok(tunnels)
}

/// `None` for a row whose id the application cannot use.
fn ssh_tunnel_of(
    repo: &dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository,
    dto: dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileDto,
) -> Result<Option<SshTunnelProfile>, dbflux_storage::error::StorageError> {
    let Ok(id) = uuid::Uuid::parse_str(&dto.id) else {
        return Ok(None);
    };

    let auth_method = match dto.auth_method.as_str() {
        "key" => dbflux_core::SshAuthMethod::PrivateKey {
            key_path: repo
                .get_auth(&dto.id)?
                .and_then(|auth| auth.key_path)
                .map(std::path::PathBuf::from),
        },
        _ => dbflux_core::SshAuthMethod::Password,
    };
    // The row of an aliased tunnel keeps the last target it was given,
    // for sync. This desktop reads the target from `~/.ssh/config`, so it
    // must not show or export the kept one.
    let (host, port, user) = match dto.ssh_config_host {
        Some(_) => (String::new(), 22, String::new()),
        None => (dto.host, dto.port as u16, dto.user),
    };

    Ok(Some(SshTunnelProfile {
        id,
        name: dto.name,
        config: dbflux_core::SshTunnelConfig {
            host,
            port,
            user,
            auth_method,
            ssh_config_host: dto.ssh_config_host,
        },
        save_secret: dto.save_secret,
    }))
}

#[cfg(test)]
mod tests {
    use super::{
        HookDefinitionSave, db_kind_to_str, default_db_config_for_kind,
        general_settings_theme_to_storage, load_config, load_environment_catalog,
        save_hook_definitions, save_profiles, save_services, save_ssh_tunnels, str_to_db_kind,
        theme_setting_from_storage,
    };
    use dbflux_core::{
        AccessKind, ConnectionHook, ConnectionHookBindings, ConnectionHooks, ConnectionProfile,
        DbConfig, DbKind, GeneralSettings, HookExecutionMode, HookFailureMode, HookKind,
        LuaCapabilities, RpcServiceKind, ScriptLanguage, ScriptSource, ServiceConfig,
        SshAuthMethod, SshTunnelConfig, SshTunnelProfile, ThemeSetting,
    };
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_storage::repositories::general_settings::GeneralSettingsDto;
    use dbflux_storage::test_support;
    use uuid::Uuid;

    fn command_hook(command: &str) -> ConnectionHook {
        ConnectionHook {
            enabled: true,
            kind: HookKind::Command {
                command: command.to_string(),
                args: vec!["--quiet".to_string()],
            },
            cwd: None,
            env: [("MODE".to_string(), "test".to_string())].into(),
            inherit_env: true,
            env_denylist: vec![],
            timeout_ms: Some(1_000),
            execution_mode: HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Warn,
        }
    }

    #[test]
    fn load_and_save_hook_definitions_preserve_loaded_and_generated_ids() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let existing = HookDefinitionSave {
            id: None,
            name: "existing".to_string(),
            hook: command_hook("echo existing"),
        };
        let saved = save_hook_definitions(&runtime, &[existing], &[]).expect("save existing hook");
        let existing_id = saved["existing"].id.clone().expect("generated existing ID");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.hook_definitions["existing"].id.as_deref(),
            Some(existing_id.as_str())
        );

        let new = HookDefinitionSave {
            id: None,
            name: "new".to_string(),
            hook: command_hook("echo new"),
        };
        let existing = HookDefinitionSave {
            id: Some(existing_id.clone()),
            name: "existing".to_string(),
            hook: command_hook("echo existing"),
        };
        let saved = save_hook_definitions(&runtime, &[existing, new], &[]).expect("save new hook");
        assert!(saved["new"].id.is_some());
        assert_ne!(saved["new"].id, saved["existing"].id);
    }

    #[test]
    fn global_hook_kinds_and_shared_fields_round_trip_losslessly() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let shared = |kind| ConnectionHook {
            enabled: false,
            kind,
            cwd: Some("/tmp/global-hooks".into()),
            env: [("GLOBAL_ENV".to_string(), "value".to_string())].into(),
            inherit_env: false,
            env_denylist: vec!["GLOBAL_SECRET".to_string()],
            timeout_ms: Some(3_000),
            execution_mode: HookExecutionMode::Detached,
            ready_signal: Some("global-ready".to_string()),
            on_failure: HookFailureMode::Ignore,
        };
        let definitions = vec![
            HookDefinitionSave {
                id: None,
                name: "command".to_string(),
                hook: shared(HookKind::Command {
                    command: "global-command".to_string(),
                    args: vec!["--global".to_string()],
                }),
            },
            HookDefinitionSave {
                id: None,
                name: "script".to_string(),
                hook: shared(HookKind::Script {
                    language: ScriptLanguage::Python,
                    source: ScriptSource::File {
                        path: "/tmp/global.py".into(),
                    },
                    interpreter: Some("python3.12".to_string()),
                }),
            },
            HookDefinitionSave {
                id: None,
                name: "lua".to_string(),
                hook: shared(HookKind::Lua {
                    source: ScriptSource::Inline {
                        content: "print('global lua')".to_string(),
                    },
                    capabilities: LuaCapabilities {
                        logging: false,
                        env_read: true,
                        connection_metadata: false,
                        process_run: true,
                    },
                }),
            },
        ];

        let saved = save_hook_definitions(&runtime, &definitions, &[])
            .expect("save global hook definitions");
        let loaded = load_config(&runtime).expect("load configuration");

        for definition in definitions {
            let persisted = loaded
                .hook_definitions
                .get(&definition.name)
                .expect("reloaded global hook");
            assert_eq!(persisted.hook, definition.hook);
            assert_eq!(persisted.id, saved[&definition.name].id);
        }
    }

    #[test]
    fn global_and_profile_hooks_preserve_empty_and_omitted_values() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let empty_hook = ConnectionHook {
            enabled: true,
            kind: HookKind::Command {
                command: "echo empty".to_string(),
                args: Vec::new(),
            },
            cwd: None,
            env: Default::default(),
            inherit_env: true,
            env_denylist: Vec::new(),
            timeout_ms: None,
            execution_mode: HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Warn,
        };
        let defaulted_hook = ConnectionHook {
            timeout_ms: Some(0),
            ready_signal: Some(String::new()),
            ..empty_hook.clone()
        };

        save_hook_definitions(
            &runtime,
            &[
                HookDefinitionSave {
                    id: None,
                    name: "empty-global".to_string(),
                    hook: empty_hook.clone(),
                },
                HookDefinitionSave {
                    id: None,
                    name: "defaulted-global".to_string(),
                    hook: defaulted_hook.clone(),
                },
            ],
            &[],
        )
        .expect("save global hooks");

        let mut profile = ConnectionProfile::new("empty-profile", DbConfig::default_postgres());
        profile.hooks = Some(ConnectionHooks {
            pre_connect: vec![empty_hook.clone()],
            post_connect: vec![defaulted_hook.clone()],
            pre_disconnect: Vec::new(),
            post_disconnect: Vec::new(),
        });
        save_profiles(&runtime, &[profile.clone()]).expect("save profile hooks");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.hook_definitions["empty-global"].hook, empty_hook);
        assert_eq!(
            loaded.hook_definitions["defaulted-global"].hook,
            defaulted_hook
        );

        let loaded_profile = loaded
            .profiles
            .into_iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("load profile");
        assert_eq!(loaded_profile.hooks, profile.hooks);
    }

    #[test]
    fn load_config_protects_malformed_canonical_rows_without_mutating_them() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let saved = save_hook_definitions(
            &runtime,
            &[HookDefinitionSave {
                id: None,
                name: "broken".to_string(),
                hook: command_hook("echo broken"),
            }],
            &[],
        )
        .expect("save hook");
        let row_id = saved["broken"].id.clone().expect("generated ID");

        let repo = runtime.hook_definitions();
        let mut dto = repo.get(&row_id).expect("load row").expect("saved row");
        dto.kind_json = Some("{not valid json".to_string());
        repo.update(&dto).expect("corrupt canonical payload");

        let loaded = load_config(&runtime).expect("load configuration");

        assert!(!loaded.hook_definitions.contains_key("broken"));
        assert_eq!(loaded.protected_hook_rows.len(), 1);
        assert_eq!(loaded.protected_hook_rows[0].row_id, row_id);
        assert_eq!(
            loaded.protected_hook_rows[0].row_name.as_deref(),
            Some("broken")
        );
        assert_eq!(loaded.hook_load_diagnostics.len(), 1);
        assert_eq!(
            runtime
                .hook_definitions()
                .get(&row_id)
                .expect("load row")
                .expect("row")
                .kind_json,
            Some("{not valid json".to_string())
        );
    }

    #[test]
    fn load_config_recovers_unambiguous_legacy_command_without_diagnostic() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let dto = dbflux_storage::repositories::hook_definitions::HookDefinitionDto {
            id: "legacy-command".to_string(),
            name: "legacy".to_string(),
            execution_mode: "Detached".to_string(),
            script_ref: Some("echo legacy".to_string()),
            cwd: None,
            inherit_env: true,
            timeout_ms: None,
            ready_signal: None,
            on_failure: "Ignore".to_string(),
            enabled: true,
            created_at: String::new(),
            updated_at: String::new(),
            env_denylist: Vec::new(),
            kind_json: None,
        };
        runtime
            .hook_definitions()
            .upsert(&dto)
            .expect("insert legacy command row");

        let loaded = load_config(&runtime).expect("load configuration");
        let recovered = loaded
            .hook_definitions
            .get("legacy")
            .expect("recover legacy command");

        assert_eq!(recovered.id.as_deref(), Some("legacy-command"));
        assert_eq!(
            recovered.hook.kind,
            HookKind::Command {
                command: "echo legacy".to_string(),
                args: Vec::new(),
            }
        );
        assert_eq!(recovered.hook.execution_mode, HookExecutionMode::Detached);
        assert_eq!(recovered.hook.on_failure, HookFailureMode::Ignore);
        assert!(loaded.hook_load_diagnostics.is_empty());
        assert!(loaded.protected_hook_rows.is_empty());
    }

    #[test]
    fn load_config_protects_ambiguous_legacy_rows_deterministically() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let dto = dbflux_storage::repositories::hook_definitions::HookDefinitionDto {
            id: "legacy-row".to_string(),
            name: "legacy".to_string(),
            execution_mode: "Blocking".to_string(),
            script_ref: None,
            cwd: None,
            inherit_env: true,
            timeout_ms: None,
            ready_signal: None,
            on_failure: "Warn".to_string(),
            enabled: true,
            created_at: String::new(),
            updated_at: String::new(),
            env_denylist: Vec::new(),
            kind_json: None,
        };
        runtime
            .hook_definitions()
            .upsert(&dto)
            .expect("insert legacy row");

        let first = load_config(&runtime).expect("first load");
        let second = load_config(&runtime).expect("second load");

        assert!(!first.hook_definitions.contains_key("legacy"));
        assert_eq!(first.protected_hook_rows, second.protected_hook_rows);
        assert_eq!(first.hook_load_diagnostics, second.hook_load_diagnostics);
        assert_eq!(first.protected_hook_rows[0].row_id, "legacy-row");
    }

    #[test]
    fn save_hook_definitions_renames_by_id_and_keeps_identity() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let saved = save_hook_definitions(
            &runtime,
            &[HookDefinitionSave {
                id: None,
                name: "before".to_string(),
                hook: command_hook("echo before"),
            }],
            &[],
        )
        .expect("save original hook");
        let id = saved["before"].id.clone();

        let saved = save_hook_definitions(
            &runtime,
            &[HookDefinitionSave {
                id: id.clone(),
                name: "after".to_string(),
                hook: command_hook("echo after"),
            }],
            &[],
        )
        .expect("rename hook");

        assert_eq!(saved["after"].id, id);
        assert!(
            runtime
                .hook_definitions()
                .all()
                .expect("load rows")
                .iter()
                .all(|row| row.name != "before")
        );
    }

    #[test]
    fn profile_hook_kinds_and_shared_fields_round_trip_losslessly() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let mut profile = ConnectionProfile::new("hooked", DbConfig::default_postgres());
        let shared = |kind| ConnectionHook {
            enabled: false,
            kind,
            cwd: Some("/tmp/hooks".into()),
            env: [("HOOK_ENV".to_string(), "value".to_string())].into(),
            inherit_env: false,
            env_denylist: vec!["SECRET_TOKEN".to_string()],
            timeout_ms: Some(2_000),
            execution_mode: HookExecutionMode::Detached,
            ready_signal: Some("ready".to_string()),
            on_failure: HookFailureMode::Ignore,
        };
        profile.hooks = Some(ConnectionHooks {
            pre_connect: vec![shared(HookKind::Command {
                command: "command".to_string(),
                args: vec!["--flag".to_string(), "value".to_string()],
            })],
            post_connect: vec![shared(HookKind::Script {
                language: ScriptLanguage::Python,
                source: ScriptSource::Inline {
                    content: "print('inline')".to_string(),
                },
                interpreter: Some("python3.12".to_string()),
            })],
            pre_disconnect: vec![shared(HookKind::Script {
                language: ScriptLanguage::Bash,
                source: ScriptSource::File {
                    path: "/tmp/hook.sh".into(),
                },
                interpreter: Some("bash".to_string()),
            })],
            post_disconnect: vec![
                shared(HookKind::Lua {
                    source: ScriptSource::Inline {
                        content: "print('lua inline')".to_string(),
                    },
                    capabilities: LuaCapabilities {
                        logging: false,
                        env_read: true,
                        connection_metadata: false,
                        process_run: true,
                    },
                }),
                shared(HookKind::Lua {
                    source: ScriptSource::File {
                        path: "/tmp/hook.lua".into(),
                    },
                    capabilities: LuaCapabilities::all_enabled(),
                }),
            ],
        });

        save_profiles(&runtime, &[profile.clone()]).expect("save profile hooks");
        let loaded = load_config(&runtime)
            .expect("load configuration")
            .profiles
            .into_iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("reloaded profile");

        assert_eq!(loaded.hooks, profile.hooks);
    }

    #[test]
    fn profile_hook_binding_references_definition_id_and_round_trips() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let saved = save_hook_definitions(
            &runtime,
            &[HookDefinitionSave {
                id: None,
                name: "seed-db".to_string(),
                hook: command_hook("echo seed"),
            }],
            &[],
        )
        .expect("save hook definition");
        let definition_id = saved["seed-db"]
            .id
            .clone()
            .expect("generated definition id");

        let mut profile = ConnectionProfile::new("bound", DbConfig::default_postgres());
        profile.hook_bindings = Some(ConnectionHookBindings {
            pre_connect: vec![definition_id.clone()],
            post_connect: Vec::new(),
            pre_disconnect: Vec::new(),
            post_disconnect: Vec::new(),
        });

        save_profiles(&runtime, &[profile.clone()]).expect("save profile with hook binding");

        let loaded = load_config(&runtime)
            .expect("load configuration")
            .profiles
            .into_iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("reloaded profile");

        let bindings = loaded
            .hook_bindings
            .expect("hook bindings must survive reload");

        assert_eq!(bindings.pre_connect, vec![definition_id]);
        assert!(bindings.post_connect.is_empty());
        assert!(bindings.pre_disconnect.is_empty());
        assert!(bindings.post_disconnect.is_empty());
    }

    #[test]
    fn profile_environment_round_trips_and_defaults_to_none() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut production = ConnectionProfile::new("prod", DbConfig::default_postgres());
        production.environment = Some(dbflux_core::ConnectionEnvironment::Production);
        let unset = ConnectionProfile::new("unset", DbConfig::default_postgres());

        save_profiles(&runtime, &[production.clone(), unset.clone()])
            .expect("save profiles with environment");

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let find = |id| {
            loaded
                .iter()
                .find(|candidate| candidate.id == id)
                .expect("reloaded profile")
        };

        assert_eq!(
            find(production.id).environment(),
            Some(dbflux_core::ConnectionEnvironment::Production)
        );
        assert_eq!(find(unset.id).environment(), None);
    }

    #[test]
    fn profile_custom_environment_and_override_round_trip_and_default_to_none() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let custom = uuid::Uuid::new_v4();
        let mut assigned = ConnectionProfile::new("assigned", DbConfig::default_postgres());
        assigned.custom_environment_id = Some(custom);
        assigned.environment_rule_override = Some(dbflux_core::EnvironmentRule::TypedConfirmation);
        let unset = ConnectionProfile::new("unset", DbConfig::default_postgres());

        save_profiles(&runtime, &[assigned.clone(), unset.clone()])
            .expect("save profiles with environment assignment");

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let find = |id| {
            loaded
                .iter()
                .find(|candidate| candidate.id == id)
                .expect("reloaded profile")
        };

        assert_eq!(find(assigned.id).custom_environment_id, Some(custom));
        assert_eq!(
            find(assigned.id).environment_rule_override,
            Some(dbflux_core::EnvironmentRule::TypedConfirmation)
        );
        assert_eq!(find(unset.id).custom_environment_id, None);
        assert_eq!(find(unset.id).environment_rule_override, None);
    }

    #[test]
    fn environment_catalog_loads_built_in_rules_and_custom_environments() {
        use dbflux_core::{EnvironmentRef, EnvironmentRule, EnvironmentTone};
        use dbflux_storage::repositories::environments::EnvironmentDto;

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let fresh = load_environment_catalog(&runtime).expect("load fresh catalog");
        assert_eq!(fresh, dbflux_core::EnvironmentCatalog::default());

        let repository = runtime.environments();
        repository
            .upsert(&EnvironmentDto {
                id: "production".to_string(),
                name: None,
                tone: "danger".to_string(),
                rule: "block_destructive".to_string(),
                built_in: true,
            })
            .expect("set production rule");
        let custom = uuid::Uuid::new_v4();
        repository
            .upsert(&EnvironmentDto {
                id: custom.to_string(),
                name: Some("QA".to_string()),
                tone: "success".to_string(),
                rule: "require_approval".to_string(),
                built_in: false,
            })
            .expect("add custom environment");

        let catalog = load_environment_catalog(&runtime).expect("load catalog");
        assert_eq!(
            catalog.rule_for(EnvironmentRef::BuiltIn(
                dbflux_core::ConnectionEnvironment::Production
            )),
            EnvironmentRule::BlockDestructive
        );
        assert_eq!(
            catalog.definition(EnvironmentRef::Custom(custom)).cloned(),
            Some(dbflux_core::EnvironmentDefinition {
                reference: EnvironmentRef::Custom(custom),
                name: Some("QA".to_string()),
                tone: EnvironmentTone::Success,
                rule: EnvironmentRule::RequireApproval,
            })
        );
    }

    #[test]
    fn profile_sidebar_options_round_trip_and_default_to_advanced_with_all_databases() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut simple = ConnectionProfile::new("simple", DbConfig::default_postgres());
        simple.navigator_view = dbflux_core::NavigatorView::Simple;
        simple.show_all_databases = false;
        let mut compact = ConnectionProfile::new("compact", DbConfig::default_postgres());
        compact.navigator_view = dbflux_core::NavigatorView::Compact;
        let unset = ConnectionProfile::new("unset", DbConfig::default_postgres());

        save_profiles(&runtime, &[simple.clone(), compact.clone(), unset.clone()])
            .expect("save profiles with navigator view");

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let find = |id| {
            loaded
                .iter()
                .find(|candidate| candidate.id == id)
                .expect("reloaded profile")
        };

        assert_eq!(
            find(simple.id).navigator_view,
            dbflux_core::NavigatorView::Simple
        );
        assert_eq!(
            find(compact.id).navigator_view,
            dbflux_core::NavigatorView::Compact
        );
        assert_eq!(
            find(unset.id).navigator_view,
            dbflux_core::NavigatorView::Advanced
        );
        assert!(!find(simple.id).show_all_databases);
        assert!(find(unset.id).show_all_databases);
    }

    #[test]
    fn profile_read_only_flag_round_trips_and_defaults_to_writable() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut locked = ConnectionProfile::new("locked", DbConfig::default_postgres());
        locked.read_only_flag = true;
        let writable = ConnectionProfile::new("writable", DbConfig::default_postgres());

        save_profiles(&runtime, &[locked.clone(), writable.clone()])
            .expect("save profiles with read-only flag");

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let find = |id| {
            loaded
                .iter()
                .find(|candidate| candidate.id == id)
                .expect("reloaded profile")
        };

        assert!(find(locked.id).read_only_flag);
        assert!(!find(writable.id).read_only_flag);
    }

    #[test]
    fn env_and_dotenv_value_refs_round_trip() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut profile = ConnectionProfile::new("sourced", DbConfig::default_postgres());
        profile.value_refs.insert(
            "password".to_string(),
            dbflux_core::ValueRef::dotenv("~/.config/dbflux/prod.env", "DB_PASSWORD"),
        );
        profile
            .value_refs
            .insert("user".to_string(), dbflux_core::ValueRef::env("DB_USER"));

        save_profiles(&runtime, std::slice::from_ref(&profile)).expect("save sourced profile");

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let reloaded = loaded
            .iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("reloaded profile");

        assert!(matches!(
            reloaded.value_refs.get("password"),
            Some(dbflux_core::ValueRef::Dotenv { path, key })
                if path == "~/.config/dbflux/prod.env" && key == "DB_PASSWORD"
        ));
        assert!(matches!(
            reloaded.value_refs.get("user"),
            Some(dbflux_core::ValueRef::Env { key }) if key == "DB_USER"
        ));
    }

    #[test]
    fn file_value_refs_round_trip_with_and_without_a_json_key() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut profile = ConnectionProfile::new("file-sourced", DbConfig::default_postgres());
        profile.value_refs.insert(
            "password".to_string(),
            dbflux_core::ValueRef::file("/run/user/1000/credentials/db-password", None),
        );
        profile.value_refs.insert(
            "user".to_string(),
            dbflux_core::ValueRef::file("~/.config/dbflux/db.json", Some("user".to_string())),
        );

        save_profiles(&runtime, std::slice::from_ref(&profile)).expect("save file profile");

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let reloaded = loaded
            .iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("reloaded profile");

        assert!(matches!(
            reloaded.value_refs.get("password"),
            Some(dbflux_core::ValueRef::File { path, json_key: None })
                if path == "/run/user/1000/credentials/db-password"
        ));
        assert!(matches!(
            reloaded.value_refs.get("user"),
            Some(dbflux_core::ValueRef::File { path, json_key: Some(json_key) })
                if path == "~/.config/dbflux/db.json" && json_key == "user"
        ));
    }

    #[test]
    fn dotenv_value_ref_without_a_key_is_skipped_and_the_profile_still_loads() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut profile = ConnectionProfile::new("sourced", DbConfig::default_postgres());
        profile.value_refs.insert(
            "password".to_string(),
            dbflux_core::ValueRef::dotenv("~/.config/dbflux/prod.env", "DB_PASSWORD"),
        );
        profile
            .value_refs
            .insert("user".to_string(), dbflux_core::ValueRef::env("DB_USER"));
        save_profiles(&runtime, std::slice::from_ref(&profile)).expect("save sourced profile");

        let updated = test_support::execute(
            &runtime,
            "UPDATE cfg_connection_profile_value_refs SET env_key = NULL WHERE profile_id = ?1 AND ref_key = 'password'",
            &[profile.id.to_string().into()],
        )
        .expect("corrupt the dotenv row");
        assert_eq!(updated, 1);

        let loaded = load_config(&runtime).expect("load configuration").profiles;
        let reloaded = loaded
            .iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("profile still loads");

        assert!(!reloaded.value_refs.contains_key("password"));
        assert!(matches!(
            reloaded.value_refs.get("user"),
            Some(dbflux_core::ValueRef::Env { key }) if key == "DB_USER"
        ));
    }

    #[test]
    fn profile_hook_with_empty_command_round_trips_as_command_not_dropped() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let mut profile = ConnectionProfile::new("empty-command", DbConfig::default_postgres());

        let empty_command_hook = ConnectionHook {
            enabled: true,
            kind: HookKind::Command {
                command: String::new(),
                args: Vec::new(),
            },
            cwd: None,
            env: std::collections::HashMap::new(),
            inherit_env: true,
            env_denylist: Vec::new(),
            timeout_ms: None,
            execution_mode: HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Disconnect,
        };

        profile.hooks = Some(ConnectionHooks {
            pre_connect: vec![empty_command_hook.clone()],
            post_connect: Vec::new(),
            pre_disconnect: Vec::new(),
            post_disconnect: Vec::new(),
        });

        save_profiles(&runtime, &[profile.clone()]).expect("save profile hooks");
        let loaded = load_config(&runtime)
            .expect("load configuration")
            .profiles
            .into_iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("reloaded profile");

        let reloaded_hook = loaded
            .hooks
            .as_ref()
            .and_then(|hooks| hooks.pre_connect.first())
            .expect("empty-command hook must survive reload");

        assert_eq!(reloaded_hook.kind, empty_command_hook.kind);
        assert!(matches!(
            reloaded_hook.kind,
            HookKind::Command { ref command, .. } if command.is_empty()
        ));
    }

    #[test]
    fn default_db_config_for_kind_maps_mariadb_to_mysql_config() {
        assert!(matches!(
            default_db_config_for_kind(DbKind::MariaDB),
            DbConfig::MySQL { .. }
        ));
        assert!(matches!(
            default_db_config_for_kind(DbKind::MySQL),
            DbConfig::MySQL { .. }
        ));
    }

    #[test]
    fn default_db_config_for_kind_maps_influxdb_to_influx_config() {
        assert!(matches!(
            default_db_config_for_kind(DbKind::InfluxDB),
            DbConfig::InfluxDB { .. }
        ));
    }

    #[test]
    fn clickhouse_kind_and_default_config_use_canonical_storage_name() {
        assert_eq!(db_kind_to_str(DbKind::ClickHouse), "ClickHouse");
        assert_eq!(str_to_db_kind("ClickHouse"), Some(DbKind::ClickHouse));
        assert!(matches!(
            default_db_config_for_kind(DbKind::ClickHouse),
            DbConfig::ClickHouse {
                ref url,
                ref user,
                ref database,
                request_timeout_seconds: None,
            } if url == "http://localhost:8123" && user == "default" && database == "default"
        ));
    }

    #[test]
    fn trino_kind_and_default_config_use_canonical_storage_name() {
        assert_eq!(db_kind_to_str(DbKind::Trino), "Trino");
        assert_eq!(str_to_db_kind("Trino"), Some(DbKind::Trino));
        assert!(matches!(
            default_db_config_for_kind(DbKind::Trino),
            DbConfig::Trino {
                ref url,
                ref user,
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            } if url == "http://localhost:8080" && user == "dbflux"
        ));
    }

    #[test]
    fn presto_kind_and_default_config_use_canonical_storage_name() {
        assert_eq!(db_kind_to_str(DbKind::Presto), "Presto");
        assert_eq!(str_to_db_kind("Presto"), Some(DbKind::Presto));
        assert!(matches!(
            default_db_config_for_kind(DbKind::Presto),
            DbConfig::Presto {
                ref url,
                ref user,
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            } if url == "http://localhost:8080" && user == "dbflux"
        ));
    }

    #[test]
    fn theme_setting_storage_round_trip_supports_system_dark_and_light() {
        assert_eq!(
            general_settings_theme_to_storage(ThemeSetting::System),
            "system"
        );
        assert_eq!(
            general_settings_theme_to_storage(ThemeSetting::Dark),
            "dark"
        );
        assert_eq!(
            general_settings_theme_to_storage(ThemeSetting::Light),
            "light"
        );

        assert_eq!(theme_setting_from_storage("system"), ThemeSetting::System);
        assert_eq!(theme_setting_from_storage("dark"), ThemeSetting::Dark);
        assert_eq!(theme_setting_from_storage("light"), ThemeSetting::Light);
    }

    #[test]
    fn legacy_mirage_theme_storage_value_reads_back_as_dark() {
        assert_eq!(theme_setting_from_storage("mirage"), ThemeSetting::Dark);
    }

    #[test]
    fn invalid_theme_storage_value_falls_back_to_dark_without_touching_other_settings() {
        let dto = GeneralSettingsDto {
            id: 1,
            theme: "twilight".to_string(),
            restore_session_on_startup: 0,
            reopen_last_connections: 1,
            default_focus_on_startup: "last_tab".to_string(),
            max_history_entries: 222,
            auto_save_interval_ms: 999,
            default_refresh_policy: "interval".to_string(),
            default_refresh_interval_secs: 15,
            max_concurrent_background_tasks: 4,
            auto_refresh_pause_on_error: 0,
            auto_refresh_only_if_visible: 1,
            confirm_dangerous_queries: 0,
            dangerous_requires_where: 0,
            dangerous_requires_preview: 1,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: String::new(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        runtime
            .general_settings()
            .upsert(&dto)
            .expect("save general settings dto");

        let loaded = load_config(&runtime).expect("load configuration");

        assert_eq!(loaded.general_settings.theme, ThemeSetting::Dark);
        assert!(!loaded.general_settings.restore_session_on_startup);
        assert!(loaded.general_settings.reopen_last_connections);
        assert_eq!(
            loaded.general_settings.default_focus_on_startup,
            dbflux_core::StartupFocus::LastTab
        );
        assert_eq!(loaded.general_settings.max_history_entries, 222);
        assert_eq!(loaded.general_settings.auto_save_interval_ms, 999);
        assert_eq!(
            loaded.general_settings.default_refresh_policy,
            dbflux_core::RefreshPolicySetting::Interval
        );
        assert_eq!(loaded.general_settings.default_refresh_interval_secs, 15);
        assert_eq!(loaded.general_settings.max_concurrent_background_tasks, 4);
        assert!(!loaded.general_settings.auto_refresh_pause_on_error);
        assert!(loaded.general_settings.auto_refresh_only_if_visible);
        assert!(!loaded.general_settings.confirm_dangerous_queries);
        assert!(!loaded.general_settings.dangerous_requires_where);
        assert!(loaded.general_settings.dangerous_requires_preview);
    }

    fn shipped_locale_ids() -> Vec<String> {
        let locales_dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../dbflux_i18n/locales");
        let entries = std::fs::read_dir(&locales_dir).unwrap_or_else(|error| {
            panic!(
                "failed to read shipped locales from {}: {error}",
                locales_dir.display()
            )
        });
        let mut locale_ids = Vec::new();
        for entry in entries {
            let path = entry
                .expect("locale directory entry must be readable")
                .path();
            if path.extension().and_then(std::ffi::OsStr::to_str) == Some("yml") {
                locale_ids.push(
                    path.file_stem()
                        .and_then(std::ffi::OsStr::to_str)
                        .expect("locale filename must be valid UTF-8")
                        .to_string(),
                );
            }
        }
        locale_ids.sort();
        locale_ids
    }

    #[test]
    fn unrecognized_language_storage_value_survives_load_and_save_unchanged() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "default".to_string(),
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: "de".to_string(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };
        runtime
            .general_settings()
            .upsert(&dto)
            .expect("save general settings dto");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.language, "de",
            "an unrecognized language code must survive the load; dbflux_i18n::resolve \
             degrades it to System without erasing the stored choice"
        );

        super::save_general_settings(&runtime, &loaded.general_settings)
            .expect("save loaded general settings");
        let saved = runtime
            .general_settings()
            .get()
            .expect("load re-saved dto")
            .expect("general settings row");
        assert_eq!(saved.language, "de");
    }

    #[test]
    fn every_shipped_language_round_trips_through_save_and_load() {
        let locale_ids = shipped_locale_ids();
        assert!(!locale_ids.is_empty(), "at least one locale must ship");

        for locale_id in locale_ids {
            let settings = GeneralSettings {
                language: locale_id.clone(),
                ..Default::default()
            };
            let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
            super::save_general_settings(&runtime, &settings).expect("save general settings");

            let dto = runtime
                .general_settings()
                .get()
                .expect("load saved dto")
                .expect("general settings row");
            assert_eq!(dto.language, locale_id);

            let loaded = load_config(&runtime).expect("load configuration");
            assert_eq!(loaded.general_settings.language, locale_id);
        }
    }

    #[test]
    fn editor_row_limit_survives_general_settings_storage_round_trip() {
        let mut value = serde_json::to_value(GeneralSettings::default())
            .expect("serialize default general settings");
        value["editor_row_limit"] = serde_json::json!(321);
        let settings: GeneralSettings =
            serde_json::from_value(value).expect("deserialize general settings");
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        super::save_general_settings(&runtime, &settings).expect("save general settings");
        let loaded = super::load_general_settings(&runtime.general_settings());
        let loaded_value = serde_json::to_value(loaded).expect("serialize loaded settings");
        assert_eq!(loaded_value["editor_row_limit"], serde_json::json!(321));
    }

    #[test]
    fn editor_row_limit_overflow_rejects_save_before_upsert() {
        if usize::BITS <= 63 {
            return;
        }

        let settings = GeneralSettings {
            editor_row_limit: usize::MAX,
            ..GeneralSettings::default()
        };
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        assert!(
            super::save_general_settings(&runtime, &settings).is_err(),
            "a row limit above SQLite's i64 maximum must fail instead of being clamped"
        );
        assert_eq!(
            super::load_general_settings(&runtime.general_settings()).editor_row_limit,
            10_000,
            "an invalid save must not upsert settings"
        );
    }

    #[test]
    fn editor_row_limit_rejects_zero() {
        let mut value = serde_json::to_value(GeneralSettings::default())
            .expect("serialize default general settings");
        value["editor_row_limit"] = serde_json::json!(0);

        assert!(
            serde_json::from_value::<GeneralSettings>(value).is_err(),
            "zero must not be accepted as an editor row limit"
        );
    }

    #[test]
    fn save_general_settings_persists_system_without_mutating_fonts_or_other_fields() {
        let settings = GeneralSettings {
            theme: ThemeSetting::System,
            max_history_entries: 77,
            auto_save_interval_ms: 1234,
            ..Default::default()
        };

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        super::save_general_settings(&runtime, &settings).expect("save general settings");

        let dto = runtime
            .general_settings()
            .get()
            .expect("load saved dto")
            .expect("general settings row");

        assert_eq!(dto.theme, "system");
        assert_eq!(dto.max_history_entries, 77);
        assert_eq!(dto.auto_save_interval_ms, 1234);
    }

    #[test]
    fn inspector_width_round_trips_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let loaded = load_config(&runtime).expect("load default configuration");
        assert_eq!(loaded.general_settings.workspace_inspector_width_px, None);

        let settings = GeneralSettings {
            workspace_inspector_width_px: Some(420.5),
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save inspector width");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.workspace_inspector_width_px,
            Some(420.5)
        );

        let settings = GeneralSettings {
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("clear inspector width");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.workspace_inspector_width_px, None);
    }

    #[test]
    fn inspector_width_from_storage_rejects_unusable_widths() {
        assert_eq!(super::inspector_width_from_storage(None), None);
        assert_eq!(super::inspector_width_from_storage(Some(0.0)), None);
        assert_eq!(super::inspector_width_from_storage(Some(-5.0)), None);
        assert_eq!(super::inspector_width_from_storage(Some(f64::NAN)), None);
        assert_eq!(super::inspector_width_from_storage(Some(f64::MAX)), None);
        assert_eq!(
            super::inspector_width_from_storage(Some(420.5)),
            Some(420.5)
        );
    }

    #[test]
    fn accent_colors_round_trip_through_save_and_load_and_null_keeps_the_palette() {
        use dbflux_core::AccentColor;

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let loaded = load_config(&runtime).expect("load default configuration");
        assert_eq!(loaded.general_settings.accent_dark, None);
        assert_eq!(loaded.general_settings.accent_light, None);

        let settings = GeneralSettings {
            accent_dark: Some(AccentColor::from_rgb(0x2F7D6D)),
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save accent");

        let dto = runtime
            .general_settings()
            .get()
            .expect("load saved dto")
            .expect("general settings row");
        assert_eq!(dto.accent_dark.as_deref(), Some("#2F7D6D"));
        assert_eq!(dto.accent_light, None);

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.accent_dark,
            Some(AccentColor::from_rgb(0x2F7D6D))
        );
        assert_eq!(loaded.general_settings.accent_light, None);

        super::save_general_settings(&runtime, &GeneralSettings::default()).expect("reset accent");
        let dto = runtime.general_settings().get().expect("dto").expect("row");
        assert_eq!(dto.accent_dark, None, "reset stores NULL");

        assert_eq!(super::accent_from_storage(Some("not a color")), None);
        assert_eq!(super::accent_from_storage(None), None);
    }

    #[test]
    fn mcp_approval_notifications_default_on_and_stored_zero_loads_as_false() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let loaded = load_config(&runtime).expect("load default configuration");
        assert!(loaded.general_settings.mcp_approval_notifications);

        let dto = runtime
            .general_settings()
            .get()
            .expect("load dto")
            .expect("general settings row");
        runtime
            .general_settings()
            .upsert(
                &dbflux_storage::repositories::general_settings::GeneralSettingsDto {
                    mcp_approval_notifications: 0,
                    ..dto
                },
            )
            .expect("store zero");

        let loaded = load_config(&runtime).expect("load configuration");
        assert!(!loaded.general_settings.mcp_approval_notifications);

        super::save_general_settings(&runtime, &loaded.general_settings).expect("save");
        let dto = runtime.general_settings().get().expect("dto").expect("row");
        assert_eq!(dto.mcp_approval_notifications, 0);
    }

    #[test]
    fn reduce_motion_defaults_off_and_round_trips_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let loaded = load_config(&runtime).expect("load default configuration");
        assert!(!loaded.general_settings.reduce_motion);

        let mut settings = loaded.general_settings;
        settings.reduce_motion = true;
        settings.mcp_approval_notifications = false;
        super::save_general_settings(&runtime, &settings).expect("save");

        let dto = runtime.general_settings().get().expect("dto").expect("row");
        assert_eq!(dto.reduce_motion, 1);
        assert_eq!(dto.mcp_approval_notifications, 0);

        let reloaded = load_config(&runtime).expect("reload configuration");
        assert!(reloaded.general_settings.reduce_motion);
        assert!(!reloaded.general_settings.mcp_approval_notifications);

        settings.reduce_motion = false;
        super::save_general_settings(&runtime, &settings).expect("save off");
        let dto = runtime.general_settings().get().expect("dto").expect("row");
        assert_eq!(dto.reduce_motion, 0);
    }

    #[test]
    fn key_hints_round_trip_with_non_default_values_in_every_column() {
        use dbflux_core::{KeyHintOrderSetting, KeyHintScopeSetting, KeyHintStyleSetting};

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let loaded = load_config(&runtime).expect("load default configuration");
        assert!(loaded.general_settings.key_hints_enabled);
        assert_eq!(
            loaded.general_settings.key_hints_style,
            KeyHintStyleSetting::Island
        );
        assert_eq!(loaded.general_settings.key_hints_delay_ms, 200);
        assert_eq!(
            loaded.general_settings.key_hints_order,
            KeyHintOrderSetting::Keymap
        );
        assert_eq!(
            loaded.general_settings.key_hints_scope,
            KeyHintScopeSetting::LeaderOnly
        );

        let mut settings = loaded.general_settings;
        settings.key_hints_enabled = false;
        settings.key_hints_style = KeyHintStyleSetting::Corner;
        settings.key_hints_delay_ms = 1500;
        settings.key_hints_order = KeyHintOrderSetting::Alphabetical;
        settings.key_hints_scope = KeyHintScopeSetting::AnyPending;
        settings.reduce_motion = true;
        settings.mcp_approval_notifications = false;
        super::save_general_settings(&runtime, &settings).expect("save");

        let dto = runtime.general_settings().get().expect("dto").expect("row");
        assert_eq!(dto.key_hints_enabled, 0);
        assert_eq!(dto.key_hints_style, "corner");
        assert_eq!(dto.key_hints_delay_ms, 1500);
        assert_eq!(dto.key_hints_order, "alphabetical");
        assert_eq!(dto.key_hints_scope, "any_pending");
        assert_eq!(dto.reduce_motion, 1, "reduce_motion keeps its own column");
        assert_eq!(
            dto.mcp_approval_notifications, 0,
            "mcp_approval_notifications keeps its own column"
        );

        let reloaded = load_config(&runtime).expect("reload configuration");
        assert!(!reloaded.general_settings.key_hints_enabled);
        assert_eq!(
            reloaded.general_settings.key_hints_style,
            KeyHintStyleSetting::Corner
        );
        assert_eq!(reloaded.general_settings.key_hints_delay_ms, 1500);
        assert_eq!(
            reloaded.general_settings.key_hints_order,
            KeyHintOrderSetting::Alphabetical
        );
        assert_eq!(
            reloaded.general_settings.key_hints_scope,
            KeyHintScopeSetting::AnyPending
        );
        assert!(reloaded.general_settings.reduce_motion);
        assert!(!reloaded.general_settings.mcp_approval_notifications);
    }

    #[test]
    fn key_hints_delay_clamps_to_the_supported_range_on_load() {
        use dbflux_core::KeyHintStyleSetting;

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let settings = dbflux_core::GeneralSettings {
            key_hints_style: KeyHintStyleSetting::Bar,
            ..dbflux_core::GeneralSettings::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save a valid row");

        runtime
            .general_settings()
            .upsert(&GeneralSettingsDto {
                key_hints_delay_ms: 9999,
                ..runtime
                    .general_settings()
                    .get()
                    .expect("read dto")
                    .expect("general settings row")
            })
            .expect("store a too-large delay");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.key_hints_delay_ms,
            dbflux_core::GeneralSettings::MAX_KEY_HINTS_DELAY_MS
        );

        runtime
            .general_settings()
            .upsert(&GeneralSettingsDto {
                key_hints_delay_ms: -5,
                ..runtime
                    .general_settings()
                    .get()
                    .expect("read dto")
                    .expect("general settings row")
            })
            .expect("store a negative delay");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.key_hints_delay_ms,
            dbflux_core::GeneralSettings::DEFAULT_KEY_HINTS_DELAY_MS
        );
    }

    #[test]
    fn scrollbar_visibility_round_trips_through_save_and_load() {
        use dbflux_core::ScrollbarVisibility;

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let loaded = load_config(&runtime).expect("load default configuration");
        assert_eq!(
            loaded.general_settings.scrollbar_visibility,
            ScrollbarVisibility::WhileScrolling
        );

        for (visibility, stored) in [
            (ScrollbarVisibility::OnHover, "on_hover"),
            (ScrollbarVisibility::Always, "always"),
            (ScrollbarVisibility::WhileScrolling, "while_scrolling"),
        ] {
            let settings = GeneralSettings {
                scrollbar_visibility: visibility,
                ..Default::default()
            };
            super::save_general_settings(&runtime, &settings).expect("save visibility");

            let dto = runtime
                .general_settings()
                .get()
                .expect("load saved dto")
                .expect("general settings row");
            assert_eq!(dto.scrollbar_visibility, stored);

            let loaded = load_config(&runtime).expect("load configuration");
            assert_eq!(loaded.general_settings.scrollbar_visibility, visibility);
        }

        assert_eq!(
            super::scrollbar_visibility_from_storage("unknown"),
            ScrollbarVisibility::WhileScrolling
        );
    }

    #[test]
    fn app_style_round_trips_through_save_and_load() {
        use dbflux_core::AppStyle;

        // Compact round-trip
        let mut settings = GeneralSettings {
            style: AppStyle::Compact,
            ..Default::default()
        };

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        super::save_general_settings(&runtime, &settings).expect("save compact style");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.style,
            AppStyle::Compact,
            "compact style should survive save/load"
        );

        // Default round-trip
        settings.style = AppStyle::Default;
        super::save_general_settings(&runtime, &settings).expect("save default style");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.style,
            AppStyle::Default,
            "default style should survive save/load"
        );
    }

    #[test]
    fn vim_mode_is_off_by_default_and_round_trips_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let loaded = load_config(&runtime).expect("load configuration");
        assert!(
            !loaded.general_settings.vim_mode,
            "a fresh install must not enable Vim mode"
        );

        let mut settings = GeneralSettings {
            vim_mode: true,
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save with vim mode on");
        let loaded = load_config(&runtime).expect("load configuration");
        assert!(loaded.general_settings.vim_mode);

        settings.vim_mode = false;
        super::save_general_settings(&runtime, &settings).expect("save with vim mode off");
        let loaded = load_config(&runtime).expect("load configuration");
        assert!(!loaded.general_settings.vim_mode);
    }

    #[test]
    fn vim_leader_is_space_by_default_and_round_trips_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.vim_leader, "space");

        let settings = GeneralSettings {
            vim_leader: ",".to_string(),
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save with a comma leader");
        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.vim_leader, ",");
    }

    #[test]
    fn fonts_default_to_bundled_and_round_trip_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.ui_font_family, None);
        assert_eq!(loaded.general_settings.ui_font_size, 13.0);
        assert_eq!(loaded.general_settings.editor_font_family, None);
        assert_eq!(loaded.general_settings.editor_font_size, 13.0);
        assert_eq!(loaded.general_settings.grid_font_family, None);
        assert_eq!(loaded.general_settings.grid_font_size, 12.5);

        let settings = GeneralSettings {
            ui_font_family: Some("Inter".to_string()),
            ui_font_size: 15.0,
            editor_font_family: Some("JetBrains Mono".to_string()),
            editor_font_size: 18.0,
            grid_font_family: Some("Fira Code".to_string()),
            grid_font_size: 14.5,
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save font settings");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.ui_font_family.as_deref(),
            Some("Inter")
        );
        assert_eq!(loaded.general_settings.ui_font_size, 15.0);
        assert_eq!(
            loaded.general_settings.editor_font_family.as_deref(),
            Some("JetBrains Mono")
        );
        assert_eq!(loaded.general_settings.editor_font_size, 18.0);
        assert_eq!(
            loaded.general_settings.grid_font_family.as_deref(),
            Some("Fira Code")
        );
        assert_eq!(loaded.general_settings.grid_font_size, 14.5);
    }

    #[test]
    fn toast_auto_dismiss_defaults_to_eight_and_round_trips_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.toast_auto_dismiss_secs, 8);

        let settings = GeneralSettings {
            toast_auto_dismiss_secs: 0,
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save toast timeout");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.toast_auto_dismiss_secs, 0,
            "zero means the stack never closes a toast on its own"
        );
    }

    #[test]
    fn error_toast_auto_dismiss_defaults_to_never_and_round_trips_through_save_and_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.error_toast_auto_dismiss_secs, 0);

        let settings = GeneralSettings {
            error_toast_auto_dismiss_secs: 30,
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save error toast timeout");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.error_toast_auto_dismiss_secs, 30);
        assert_eq!(loaded.general_settings.toast_auto_dismiss_secs, 8);
    }

    #[test]
    fn table_alias_settings_default_on_without_as_and_round_trip() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let loaded = load_config(&runtime).expect("load configuration");
        assert!(loaded.general_settings.table_alias_completion);
        assert!(!loaded.general_settings.table_alias_use_as);

        let settings = GeneralSettings {
            table_alias_completion: false,
            table_alias_use_as: true,
            ..Default::default()
        };
        super::save_general_settings(&runtime, &settings).expect("save table alias settings");

        let loaded = load_config(&runtime).expect("load configuration");
        assert!(!loaded.general_settings.table_alias_completion);
        assert!(loaded.general_settings.table_alias_use_as);
    }

    #[test]
    fn out_of_range_font_sizes_and_blank_families_are_normalized_on_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut dto = runtime
            .general_settings()
            .get()
            .expect("load dto")
            .expect("general settings row");
        dto.ui_font_family = Some("   ".to_string());
        dto.ui_font_size = 2.0;
        dto.editor_font_family = Some("  JetBrains Mono  ".to_string());
        dto.editor_font_size = 99.0;
        dto.grid_font_family = Some(String::new());
        dto.grid_font_size = f64::INFINITY;
        runtime
            .general_settings()
            .upsert(&dto)
            .expect("upsert out-of-range fonts");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.general_settings.ui_font_family, None);
        assert_eq!(loaded.general_settings.ui_font_size, 8.0);
        assert_eq!(
            loaded.general_settings.editor_font_family.as_deref(),
            Some("JetBrains Mono")
        );
        assert_eq!(loaded.general_settings.editor_font_size, 32.0);
        assert_eq!(loaded.general_settings.grid_font_family, None);
        assert_eq!(loaded.general_settings.grid_font_size, 12.5);
    }

    #[test]
    fn unknown_style_string_in_db_falls_back_to_default() {
        use dbflux_core::AppStyle;

        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        // Directly write an unknown style value into the DB.
        let dto = GeneralSettingsDto {
            id: 1,
            theme: "dark".to_string(),
            restore_session_on_startup: 1,
            reopen_last_connections: 0,
            default_focus_on_startup: "sidebar".to_string(),
            max_history_entries: 1000,
            auto_save_interval_ms: 2000,
            default_refresh_policy: "manual".to_string(),
            default_refresh_interval_secs: 5,
            max_concurrent_background_tasks: 8,
            auto_refresh_pause_on_error: 1,
            auto_refresh_only_if_visible: 0,
            confirm_dangerous_queries: 1,
            dangerous_requires_where: 1,
            dangerous_requires_preview: 0,
            style: "ultracompact".to_string(), // unknown value
            schema_snapshot_retention: 10,
            object_preview_size_limit_mib: 10,
            language: String::new(),
            key_value_size_limit_mib: 10,
            vim_mode: 0,
            editor_row_limit: 10_000,
            vim_leader: "space".to_string(),
            ui_font_family: None,
            ui_font_size: 13.0,
            editor_font_family: None,
            editor_font_size: 13.0,
            grid_font_family: None,
            grid_font_size: 12.5,
            toast_auto_dismiss_secs: 8,
            error_toast_auto_dismiss_secs: 0,
            table_alias_completion: 1,
            table_alias_use_as: 0,
            grid_fk_labels: 0,
            scrollbar_visibility: "while_scrolling".to_string(),
            workspace_inspector_width_px: None,
            accent_dark: None,
            accent_light: None,
            mcp_approval_notifications: 1,
            reduce_motion: 0,
            key_hints_enabled: 1,
            key_hints_style: "island".to_string(),
            key_hints_delay_ms: 200,
            key_hints_order: "keymap".to_string(),
            key_hints_scope: "leader_only".to_string(),
            updated_at: String::new(),
        };
        runtime
            .general_settings()
            .upsert(&dto)
            .expect("upsert with unknown style");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(
            loaded.general_settings.style,
            AppStyle::Default,
            "unknown style string should fall back to Default"
        );
    }

    #[test]
    fn failed_auth_profile_read_fails_the_load_instead_of_emptying_the_list() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let auth_profile = dbflux_core::AuthProfile {
            id: Uuid::new_v4(),
            name: "sso".to_string(),
            provider_id: "aws-sso".to_string(),
            fields: [("region".to_string(), "eu-west-1".to_string())].into(),
            secret_fields: std::collections::HashMap::new(),
            enabled: true,
            read_only: false,
            dangling_origin: None,
        };
        super::save_auth_profiles(&runtime, std::slice::from_ref(&auth_profile))
            .expect("save auth profile");

        test_support::execute_batch(
            &runtime,
            "ALTER TABLE cfg_auth_profile_fields RENAME TO broken_fields",
        )
        .expect("break the fields table");

        let error = match load_config(&runtime) {
            Ok(_) => panic!(
                "an unreadable auth profile must fail the load, not load as an empty list \
                 that the next save_auth_profiles would turn into a delete"
            ),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("auth profiles"),
            "the error must name the list that failed: {error}"
        );
    }

    fn stored_service(socket_id: &str) -> dbflux_core::ServiceConfig {
        dbflux_core::ServiceConfig {
            socket_id: socket_id.to_string(),
            enabled: true,
            command: Some("service-bin".to_string()),
            args: vec!["--flag".to_string()],
            env: [("KEY".to_string(), "value".to_string())].into(),
            startup_timeout_ms: None,
            kind: dbflux_core::RpcServiceKind::Driver,
            api_contract: None,
        }
    }

    #[test]
    fn failed_service_list_read_fails_the_load_instead_of_emptying_the_list() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        super::save_services(&runtime, &[stored_service("a.sock")]).expect("save services");

        test_support::execute_batch(
            &runtime,
            "ALTER TABLE cfg_services RENAME TO broken_services",
        )
        .expect("break the services table");

        let error = match load_config(&runtime) {
            Ok(_) => panic!("an unreadable service list must fail the load"),
            Err(error) => error,
        };
        assert!(
            error.to_string().contains("RPC services"),
            "the error must name the list that failed: {error}"
        );
    }

    #[test]
    fn failed_service_args_read_fails_the_load_instead_of_dropping_the_args() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        super::save_services(&runtime, &[stored_service("a.sock")]).expect("save services");

        test_support::execute_batch(
            &runtime,
            "ALTER TABLE cfg_service_args RENAME TO broken_args",
        )
        .expect("break the service args table");

        let error = match load_config(&runtime) {
            Ok(_) => panic!("a service whose args cannot be read must fail the load"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("RPC services"), "{error}");
    }

    #[test]
    fn failed_service_env_read_fails_the_load_instead_of_dropping_the_env() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        super::save_services(&runtime, &[stored_service("a.sock")]).expect("save services");

        test_support::execute_batch(&runtime, "ALTER TABLE cfg_service_env RENAME TO broken_env")
            .expect("break the service env table");

        let error = match load_config(&runtime) {
            Ok(_) => panic!("a service whose env cannot be read must fail the load"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("RPC services"), "{error}");
    }

    #[test]
    fn healthy_services_load_with_their_args_and_env() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        super::save_services(&runtime, &[stored_service("a.sock")]).expect("save services");

        let loaded = load_config(&runtime).expect("load configuration");

        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].args, ["--flag"]);
        assert_eq!(
            loaded.services[0].env.get("KEY").map(String::as_str),
            Some("value")
        );
    }

    #[test]
    fn auth_row_with_invalid_id_is_skipped_even_when_its_fields_cannot_be_read() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        test_support::execute(
            &runtime,
            "INSERT INTO cfg_auth_profiles (id, name, provider_id, enabled) \
             VALUES ('not-a-uuid', 'legacy', 'aws-sso', 1)",
            &[],
        )
        .expect("insert invalid-id row");
        test_support::execute_batch(
            &runtime,
            "ALTER TABLE cfg_auth_profile_fields RENAME TO broken_fields",
        )
        .expect("break the fields table");

        let loaded = load_config(&runtime).expect("an invalid-id row must be skipped");

        assert!(loaded.auth_profiles.is_empty());
    }

    #[test]
    fn saving_auth_profiles_keeps_the_rows_skipped_on_load() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        test_support::execute(
            &runtime,
            "INSERT INTO cfg_auth_profiles (id, name, provider_id, enabled) \
             VALUES ('not-a-uuid', 'legacy', 'aws-sso', 1)",
            &[],
        )
        .expect("insert invalid-id row");

        let loaded = load_config(&runtime).expect("load configuration");
        super::save_auth_profiles(&runtime, &loaded.auth_profiles).expect("save auth profiles");

        let remaining = test_support::query_i64(
            &runtime,
            "SELECT COUNT(*) FROM cfg_auth_profiles WHERE id = 'not-a-uuid'",
            &[],
        )
        .expect("count rows");
        assert_eq!(remaining, 1, "the skipped row must survive the save");
    }

    #[test]
    fn unreadable_proxy_auth_fails_the_load_instead_of_dropping_the_proxy() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let proxy = |name: &str, auth| dbflux_core::ProxyProfile {
            id: Uuid::new_v4(),
            name: name.to_string(),
            kind: dbflux_core::ProxyKind::Http,
            host: "proxy.example.com".to_string(),
            port: 8080,
            auth,
            no_proxy: None,
            enabled: true,
            save_secret: false,
            ca_certificate_path: None,
        };
        let with_auth = proxy(
            "with auth",
            dbflux_core::ProxyAuth::Basic {
                username: "user".to_string(),
            },
        );
        let without_auth = proxy("without auth", dbflux_core::ProxyAuth::None);
        super::save_proxy_profiles(&runtime, &[with_auth, without_auth])
            .expect("save proxy profiles");

        test_support::execute_batch(
            &runtime,
            "ALTER TABLE cfg_proxy_auth RENAME TO broken_proxy_auth",
        )
        .expect("break the proxy auth table");

        let error = match load_config(&runtime) {
            Ok(_) => panic!(
                "a proxy that cannot be read must fail the load; dropping it would make its \
                 connections dial direct"
            ),
            Err(error) => error,
        };
        assert!(error.to_string().contains("proxy profiles"), "{error}");
    }

    #[test]
    fn failed_profile_child_read_leaves_the_stored_profile_untouched() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let mut profile = ConnectionProfile::new("with-hooks", DbConfig::default_postgres());
        profile.hooks = Some(ConnectionHooks {
            pre_connect: vec![command_hook("echo hi")],
            ..ConnectionHooks::default()
        });
        save_profiles(&runtime, std::slice::from_ref(&profile)).expect("save profile");

        test_support::execute_batch(
            &runtime,
            "ALTER TABLE cfg_connection_profile_hooks RENAME TO broken_hooks",
        )
        .expect("break the hooks table");
        let loaded = load_config(&runtime).expect("load configuration");
        test_support::execute_batch(
            &runtime,
            "ALTER TABLE broken_hooks RENAME TO cfg_connection_profile_hooks",
        )
        .expect("restore the hooks table");

        // The next edit saves whatever was loaded.
        save_profiles(&runtime, &loaded.profiles).expect("save loaded profiles");

        let reloaded = load_config(&runtime).expect("reload configuration");
        let reloaded_profile = reloaded
            .profiles
            .iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("profile still stored");
        assert_eq!(
            reloaded_profile
                .hooks
                .as_ref()
                .map(|hooks| hooks.pre_connect.len()),
            Some(1),
            "a failed hook read must not let the next save wipe the stored hooks"
        );
    }

    #[test]
    fn save_and_reload_preserves_ssh_tunnel_profile_reference() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        let ssh_tunnel = SshTunnelProfile {
            id: Uuid::new_v4(),
            name: "bastion".to_string(),
            config: SshTunnelConfig {
                host: "bastion.example.com".to_string(),
                port: 22,
                user: "deploy".to_string(),
                auth_method: SshAuthMethod::PrivateKey {
                    key_path: Some("/tmp/bastion-key".into()),
                },
                ssh_config_host: None,
            },
            save_secret: false,
        };

        save_ssh_tunnels(&runtime, std::slice::from_ref(&ssh_tunnel))
            .expect("save ssh tunnel profile");

        let mut profile = ConnectionProfile::new("pg-with-ssh", DbConfig::default_postgres());
        profile.access_kind = Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: ssh_tunnel.id,
        });

        if let DbConfig::Postgres {
            ssh_tunnel: inline_ssh_tunnel,
            ssh_tunnel_profile_id,
            ..
        } = &mut profile.config
        {
            *inline_ssh_tunnel = None;
            *ssh_tunnel_profile_id = Some(ssh_tunnel.id);
        }

        save_profiles(&runtime, &[profile.clone()]).expect("save connection profile");

        let loaded = load_config(&runtime).expect("load configuration");
        let reloaded = loaded
            .profiles
            .into_iter()
            .find(|candidate| candidate.id == profile.id)
            .expect("reloaded profile");

        match reloaded.access_kind {
            Some(AccessKind::Ssh {
                ssh_tunnel_profile_id,
            }) => assert_eq!(ssh_tunnel_profile_id, ssh_tunnel.id),
            other => panic!("expected ssh access kind, got {:?}", other),
        }

        match reloaded.config {
            DbConfig::Postgres {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => {
                assert!(
                    ssh_tunnel.is_none(),
                    "saved tunnel profiles must not reload as inline SSH fields"
                );
                assert!(
                    ssh_tunnel_profile_id.is_none(),
                    "driver config storage should stay empty when the connection references a saved SSH tunnel profile"
                );
            }
            other => panic!("expected postgres config, got {:?}", other),
        }
    }

    #[test]
    fn load_config_defaults_legacy_service_rows_to_driver_kind() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        test_support::execute(
            &runtime,
            "INSERT INTO cfg_services (socket_id, enabled, command, startup_timeout_ms) VALUES (?1, ?2, ?3, ?4)",
            dbflux_storage::sql_values!["legacy-socket", "1", "dbflux-driver-host", "5000"],
        )
            .expect("insert legacy service row");

        let loaded = load_config(&runtime).expect("load configuration");

        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].socket_id, "legacy-socket");
        assert_eq!(loaded.services[0].kind, RpcServiceKind::Driver);
    }

    #[test]
    fn save_services_persists_secret_provider_kind_for_roundtrip() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let services = vec![ServiceConfig {
            socket_id: "secret-socket".to_string(),
            enabled: true,
            command: Some("dbflux-secret-host".to_string()),
            args: Vec::new(),
            env: std::collections::HashMap::new(),
            startup_timeout_ms: None,
            kind: RpcServiceKind::SecretProvider,
            api_contract: None,
        }];

        save_services(&runtime, &services).expect("save services");

        let dto = runtime
            .services()
            .get("secret-socket")
            .expect("load service dto")
            .expect("service row");

        assert_eq!(dto.service_kind, "secret_provider");

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].kind, RpcServiceKind::SecretProvider);
        assert_eq!(
            loaded.services[0].resolved_api_contract(),
            dbflux_core::ServiceRpcApiContract::new("secret_provider_rpc", 1, 0)
        );
    }

    #[test]
    fn save_services_persists_service_kind_for_roundtrip() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
        let services = vec![ServiceConfig {
            socket_id: "auth-socket".to_string(),
            enabled: true,
            command: Some("dbflux-driver-host".to_string()),
            args: vec!["--stdio".to_string()],
            env: std::collections::HashMap::new(),
            startup_timeout_ms: Some(5_000),
            kind: RpcServiceKind::AuthProvider,
            api_contract: Some(dbflux_core::ServiceRpcApiContract::new(
                "auth_provider_rpc",
                1,
                0,
            )),
        }];

        save_services(&runtime, &services).expect("save services");

        let dto = runtime
            .services()
            .get("auth-socket")
            .expect("load service dto")
            .expect("service row");

        assert_eq!(dto.service_kind, "auth_provider");
        assert_eq!(dto.api_family.as_deref(), Some("auth_provider_rpc"));
        assert_eq!(dto.api_major, Some(1));
        assert_eq!(dto.api_minor, Some(0));

        let loaded = load_config(&runtime).expect("load configuration");
        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].kind, RpcServiceKind::AuthProvider);
        assert_eq!(
            loaded.services[0].resolved_api_contract(),
            dbflux_core::ServiceRpcApiContract::new("auth_provider_rpc", 1, 0)
        );
    }

    #[test]
    fn load_config_defaults_unknown_service_kind_to_driver() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        test_support::execute(
            &runtime,
            "INSERT INTO cfg_services (socket_id, enabled, command, startup_timeout_ms, service_kind) VALUES (?1, ?2, ?3, ?4, ?5)",
            dbflux_storage::sql_values!["unknown-socket", "1", "dbflux-driver-host", "5000", "mystery_kind"],
        )
        .expect("insert unknown-kind service row");

        let loaded = load_config(&runtime).expect("load configuration");

        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].kind, RpcServiceKind::Driver);
    }

    #[test]
    fn load_config_defaults_missing_api_contract_to_driver_rpc_baseline() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        test_support::execute(
            &runtime,
            "INSERT INTO cfg_services (socket_id, enabled, command, startup_timeout_ms, service_kind) VALUES (?1, ?2, ?3, ?4, ?5)",
            dbflux_storage::sql_values!["driver-socket", "1", "dbflux-driver-host", "5000", "driver"],
        )
        .expect("insert driver service row");

        let loaded = load_config(&runtime).expect("load configuration");

        assert_eq!(loaded.services.len(), 1);
        assert_eq!(
            loaded.services[0].resolved_api_contract(),
            dbflux_core::ServiceRpcApiContract::new("driver_rpc", 1, 1)
        );
    }

    #[test]
    fn load_config_ignores_out_of_range_api_contract_versions() {
        let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");

        test_support::execute(
            &runtime,
            &format!(
                "INSERT INTO cfg_services (socket_id, enabled, command, startup_timeout_ms, service_kind, api_family, api_major, api_minor) VALUES ('driver-socket', 1, 'dbflux-driver-host', 5000, 'driver', 'driver_rpc', {}, -1)",
                i64::from(u16::MAX) + 1,
            ),
            &[],
        )
        .expect("insert malformed api contract row");

        let loaded = load_config(&runtime).expect("load configuration");

        assert_eq!(loaded.services.len(), 1);
        assert_eq!(loaded.services[0].api_contract, None);
        assert_eq!(
            loaded.services[0].resolved_api_contract(),
            dbflux_core::ServiceRpcApiContract::new("driver_rpc", 1, 1)
        );
    }

    #[test]
    fn turso_kind_maps_to_an_empty_url_default_config() {
        assert_eq!(db_kind_to_str(DbKind::Turso), "Turso");
        assert_eq!(str_to_db_kind("Turso"), Some(DbKind::Turso));
        assert!(matches!(
            default_db_config_for_kind(DbKind::Turso),
            DbConfig::Turso { ref url } if url.is_empty()
        ));
    }

    mod round_trips {
        use super::command_hook;
        use crate::config_loader::load_proxy_profile_at;
        use crate::config_loader::{
            AuthProfileRow, HookDefinitionSave, delete_auth_profile, delete_auth_profile_at,
            delete_proxy_profile_at, delete_ssh_tunnel_at, load_config, save_auth_profile,
            save_auth_profile_at, save_auth_profiles, save_driver_settings,
            save_driver_settings_at, save_hook_definitions, save_profiles, save_proxy_profile,
            save_proxy_profile_at, save_proxy_profiles, save_ssh_tunnel, save_ssh_tunnel_at,
            save_ssh_tunnels,
        };
        use dbflux_core::{
            AccessKind, AuthProfile, ConnectionEnvironment, ConnectionHookBindings,
            ConnectionHooks, ConnectionMcpGovernance, ConnectionMcpPolicyBinding,
            ConnectionProfile, DbConfig, DriverKey, FormValues, GlobalOverrides, NavigatorView,
            ProxyAuth, ProxyKind, ProxyProfile, RefreshPolicySetting, SshAuthMethod,
            SshTunnelConfig, SshTunnelProfile, ValueRef,
        };
        use dbflux_storage::bootstrap::StorageRuntime;
        use std::collections::HashMap;
        use uuid::Uuid;

        /// Opens a second runtime on the file of `writer`, as a restart would.
        fn fresh_reader(writer: &StorageRuntime) -> StorageRuntime {
            StorageRuntime::for_path(writer.dbflux_db_path().to_path_buf())
                .expect("reopen the database")
        }

        fn proxy(
            kind: ProxyKind,
            auth: ProxyAuth,
            no_proxy: Option<&str>,
            enabled: bool,
        ) -> ProxyProfile {
            ProxyProfile {
                id: Uuid::new_v4(),
                name: format!("{kind:?} proxy"),
                kind,
                host: "proxy.corp.example".to_string(),
                port: 3128,
                auth,
                no_proxy: no_proxy.map(str::to_string),
                enabled,
                save_secret: true,
                ca_certificate_path: None,
            }
        }

        #[test]
        fn proxy_profiles_round_trip_for_every_kind_and_auth() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let mut proxies = vec![
                proxy(
                    ProxyKind::Socks5,
                    ProxyAuth::Basic {
                        username: "svc-user".to_string(),
                    },
                    Some("localhost,*.internal"),
                    false,
                ),
                proxy(ProxyKind::Http, ProxyAuth::None, Some("10.0.0.0/8"), true),
                proxy(ProxyKind::Https, ProxyAuth::None, None, true),
            ];
            save_proxy_profiles(&writer, &proxies).expect("save proxies");

            let mut loaded = load_config(&fresh_reader(&writer))
                .expect("load configuration")
                .proxy_profiles;
            loaded.sort_by_key(|candidate| candidate.id);
            proxies.sort_by_key(|candidate| candidate.id);
            assert_eq!(loaded, proxies);
        }

        fn tunnel(
            auth_method: SshAuthMethod,
            ssh_config_host: Option<&str>,
            name: &str,
        ) -> SshTunnelProfile {
            // The forms save a tunnel behind an alias with no target.
            let (host, port, user) = match ssh_config_host {
                Some(_) => ("", 22, ""),
                None => ("bastion.example.com", 2222, "deploy"),
            };
            SshTunnelProfile {
                id: Uuid::new_v4(),
                name: name.to_string(),
                config: SshTunnelConfig {
                    host: host.to_string(),
                    port,
                    user: user.to_string(),
                    auth_method,
                    ssh_config_host: ssh_config_host.map(str::to_string),
                },
                save_secret: true,
            }
        }

        #[test]
        fn a_tunnel_moved_to_an_alias_loads_no_target_and_its_row_keeps_it() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let mut moved = tunnel(SshAuthMethod::Password, None, "moved");
            save_ssh_tunnels(&writer, std::slice::from_ref(&moved)).expect("save manual");

            moved.config.ssh_config_host = Some("prod-bastion".to_string());
            moved.config.host = String::new();
            moved.config.port = 22;
            moved.config.user = String::new();
            save_ssh_tunnels(&writer, std::slice::from_ref(&moved)).expect("save alias");

            let loaded = load_config(&fresh_reader(&writer))
                .expect("load configuration")
                .ssh_tunnels;
            assert_eq!(loaded, vec![moved]);

            save_ssh_tunnels(&writer, &loaded).expect("save what was loaded");
            let rows = writer.ssh_tunnels().all().expect("rows");
            let targets: Vec<_> = rows
                .iter()
                .map(|row| (row.host.as_str(), row.port, row.user.as_str()))
                .collect();
            assert_eq!(targets, vec![("bastion.example.com", 2222, "deploy")]);
        }

        #[test]
        fn ssh_tunnel_profiles_round_trip_for_every_auth_method() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let mut tunnels = vec![
                tunnel(
                    SshAuthMethod::PrivateKey {
                        key_path: Some("/home/user/.ssh/id_ed25519".into()),
                    },
                    None,
                    "key",
                ),
                tunnel(
                    SshAuthMethod::PrivateKey {
                        key_path: Some("/keys/bastion".into()),
                    },
                    Some("prod-bastion"),
                    "key with ssh config host",
                ),
                tunnel(
                    SshAuthMethod::PrivateKey { key_path: None },
                    None,
                    "agent key",
                ),
                tunnel(SshAuthMethod::Password, None, "password"),
                tunnel(
                    SshAuthMethod::Password,
                    Some("staging-bastion"),
                    "password with ssh config host",
                ),
            ];
            save_ssh_tunnels(&writer, &tunnels).expect("save tunnels");

            let mut loaded = load_config(&fresh_reader(&writer))
                .expect("load configuration")
                .ssh_tunnels;
            loaded.sort_by_key(|candidate| candidate.id);
            tunnels.sort_by_key(|candidate| candidate.id);
            assert_eq!(loaded, tunnels);
        }

        fn basic_proxy() -> ProxyProfile {
            proxy(
                ProxyKind::Socks5,
                ProxyAuth::Basic {
                    username: "svc-user".to_string(),
                },
                Some("localhost"),
                true,
            )
        }

        fn proxy_ids(runtime: &StorageRuntime) -> Vec<Uuid> {
            let mut ids: Vec<Uuid> = load_config(&fresh_reader(runtime))
                .expect("load configuration")
                .proxy_profiles
                .iter()
                .map(|candidate| candidate.id)
                .collect();
            ids.sort();
            ids
        }

        fn tunnel_ids(runtime: &StorageRuntime) -> Vec<Uuid> {
            let mut ids: Vec<Uuid> = load_config(&fresh_reader(runtime))
                .expect("load configuration")
                .ssh_tunnels
                .iter()
                .map(|candidate| candidate.id)
                .collect();
            ids.sort();
            ids
        }

        #[test]
        fn the_path_taking_proxy_save_stores_what_the_runtime_taking_one_stores() {
            let by_runtime = StorageRuntime::in_memory().expect("runtime");
            let by_path = StorageRuntime::in_memory().expect("runtime");
            let profile = basic_proxy();

            save_proxy_profile(&by_runtime, &profile).expect("save by runtime");
            save_proxy_profile_at(by_path.dbflux_db_path(), &profile).expect("save by path");

            let from_runtime = load_config(&fresh_reader(&by_runtime)).expect("load");
            let from_path = load_config(&fresh_reader(&by_path)).expect("load");
            assert_eq!(from_path.proxy_profiles, vec![profile]);
            assert_eq!(from_path.proxy_profiles, from_runtime.proxy_profiles);
        }

        #[test]
        fn one_proxy_is_read_by_id_as_the_full_load_reads_it() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let wanted = basic_proxy();
            let other = proxy(ProxyKind::Http, ProxyAuth::None, None, false);
            save_proxy_profiles(&writer, &[wanted.clone(), other.clone()]).expect("seed");
            let path = writer.dbflux_db_path();

            assert_eq!(
                load_proxy_profile_at(path, wanted.id).expect("read"),
                Some(wanted.clone())
            );
            assert_eq!(
                load_proxy_profile_at(path, other.id).expect("read"),
                Some(other)
            );
            assert_eq!(
                load_proxy_profile_at(path, Uuid::new_v4()).expect("read"),
                None,
                "an id with no row is absent, not an error"
            );
        }

        /// Saving one profile writes that record only, and never deletes.
        #[test]
        fn saving_one_proxy_leaves_the_others_untouched() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let first = basic_proxy();
            let second = proxy(ProxyKind::Http, ProxyAuth::None, None, true);
            save_proxy_profiles(&writer, &[first.clone(), second.clone()]).expect("seed");

            let mut renamed = first.clone();
            renamed.name = "renamed".to_string();
            save_proxy_profile_at(writer.dbflux_db_path(), &renamed).expect("save one");

            let mut loaded = load_config(&fresh_reader(&writer))
                .expect("load")
                .proxy_profiles;
            loaded.sort_by_key(|candidate| candidate.id);
            let mut expected = vec![renamed, second];
            expected.sort_by_key(|candidate| candidate.id);
            assert_eq!(loaded, expected);
        }

        /// The auth row is written in the transaction of its profile: when the
        /// auth row is refused, neither a new profile nor the edit of a stored
        /// one is kept.
        #[test]
        fn a_proxy_and_its_auth_row_land_together_or_not_at_all() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let stored = basic_proxy();
            save_proxy_profile_at(writer.dbflux_db_path(), &stored).expect("seed");
            dbflux_storage::test_support::execute_batch(
                &writer,
                "CREATE TRIGGER refuse_proxy_auth BEFORE INSERT ON cfg_proxy_auth \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install insert trigger");
            dbflux_storage::test_support::execute_batch(
                &writer,
                "CREATE TRIGGER refuse_proxy_auth_edit BEFORE UPDATE ON cfg_proxy_auth \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install update trigger");

            let new_profile = basic_proxy();
            assert!(save_proxy_profile_at(writer.dbflux_db_path(), &new_profile).is_err());
            let mut edited = stored.clone();
            edited.name = "edited".to_string();
            edited.auth = ProxyAuth::Basic {
                username: "other".to_string(),
            };
            assert!(save_proxy_profile_at(writer.dbflux_db_path(), &edited).is_err());

            let loaded = load_config(&fresh_reader(&writer))
                .expect("load")
                .proxy_profiles;
            assert_eq!(loaded, vec![stored]);
        }

        #[test]
        fn deleting_a_proxy_by_path_removes_its_row_and_auth_row_only() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let doomed = basic_proxy();
            let kept = basic_proxy();
            save_proxy_profiles(&writer, &[doomed.clone(), kept.clone()]).expect("seed");

            delete_proxy_profile_at(writer.dbflux_db_path(), doomed.id).expect("delete");

            assert_eq!(proxy_ids(&writer), vec![kept.id]);
            let auth = fresh_reader(&writer)
                .proxy_profiles()
                .get_auth(&doomed.id.to_string())
                .expect("read auth");
            assert!(auth.is_none(), "the auth row goes with its profile");
        }

        #[test]
        fn the_path_taking_tunnel_save_stores_what_the_runtime_taking_one_stores() {
            let by_runtime = StorageRuntime::in_memory().expect("runtime");
            let by_path = StorageRuntime::in_memory().expect("runtime");
            let profile = tunnel(
                SshAuthMethod::PrivateKey {
                    key_path: Some("/keys/bastion".into()),
                },
                Some("prod-bastion"),
                "bastion",
            );

            save_ssh_tunnel(&by_runtime, &profile).expect("save by runtime");
            save_ssh_tunnel_at(by_path.dbflux_db_path(), &profile).expect("save by path");

            let from_runtime = load_config(&fresh_reader(&by_runtime)).expect("load");
            let from_path = load_config(&fresh_reader(&by_path)).expect("load");
            assert_eq!(from_path.ssh_tunnels, vec![profile]);
            assert_eq!(from_path.ssh_tunnels, from_runtime.ssh_tunnels);
        }

        #[test]
        fn a_tunnel_and_its_auth_row_land_together_or_not_at_all() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let stored = tunnel(SshAuthMethod::Password, None, "stored");
            save_ssh_tunnel_at(writer.dbflux_db_path(), &stored).expect("seed");
            dbflux_storage::test_support::execute_batch(
                &writer,
                "CREATE TRIGGER refuse_tunnel_auth BEFORE INSERT ON cfg_ssh_tunnel_auth \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install insert trigger");
            dbflux_storage::test_support::execute_batch(
                &writer,
                "CREATE TRIGGER refuse_tunnel_auth_edit BEFORE UPDATE ON cfg_ssh_tunnel_auth \
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install update trigger");

            let new_profile = tunnel(SshAuthMethod::Password, None, "new");
            assert!(save_ssh_tunnel_at(writer.dbflux_db_path(), &new_profile).is_err());
            let mut edited = stored.clone();
            edited.name = "edited".to_string();
            edited.config.auth_method = SshAuthMethod::PrivateKey { key_path: None };
            assert!(save_ssh_tunnel_at(writer.dbflux_db_path(), &edited).is_err());

            let loaded = load_config(&fresh_reader(&writer))
                .expect("load")
                .ssh_tunnels;
            assert_eq!(loaded, vec![stored]);
        }

        #[test]
        fn deleting_a_tunnel_by_path_removes_only_that_tunnel() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let doomed = tunnel(SshAuthMethod::Password, None, "doomed");
            let kept = tunnel(SshAuthMethod::PrivateKey { key_path: None }, None, "kept");
            save_ssh_tunnels(&writer, &[doomed.clone(), kept.clone()]).expect("seed");

            delete_ssh_tunnel_at(writer.dbflux_db_path(), doomed.id).expect("delete");

            assert_eq!(tunnel_ids(&writer), vec![kept.id]);
        }

        #[test]
        fn driver_overrides_and_setting_values_round_trip() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let full_overrides = GlobalOverrides {
                refresh_policy: Some(RefreshPolicySetting::Interval),
                refresh_interval_secs: Some(45),
                confirm_dangerous: Some(false),
                requires_where: Some(true),
                requires_preview: Some(true),
            };
            let manual_overrides = GlobalOverrides {
                refresh_policy: Some(RefreshPolicySetting::Manual),
                refresh_interval_secs: None,
                confirm_dangerous: Some(true),
                requires_where: Some(false),
                requires_preview: Some(false),
            };
            let both = DriverKey::from("postgres");
            let overrides_only = DriverKey::from("mysql");
            let settings_only = DriverKey::from("redis");

            let overrides: HashMap<DriverKey, GlobalOverrides> = [
                (both.clone(), full_overrides),
                (overrides_only, manual_overrides),
            ]
            .into();
            let settings: HashMap<DriverKey, FormValues> = [
                (
                    both,
                    FormValues::from([
                        ("scan_batch_size".to_string(), "500".to_string()),
                        ("allow_flush".to_string(), "true".to_string()),
                    ]),
                ),
                (
                    settings_only,
                    FormValues::from([("key_separator".to_string(), ":".to_string())]),
                ),
            ]
            .into();
            save_driver_settings(&writer, &overrides, &settings).expect("save driver settings");

            let loaded = load_config(&fresh_reader(&writer)).expect("load configuration");
            assert_eq!(loaded.driver_overrides, overrides);
            assert_eq!(loaded.driver_settings, settings);
        }

        fn sample_driver_maps() -> (
            HashMap<DriverKey, GlobalOverrides>,
            HashMap<DriverKey, FormValues>,
        ) {
            let overrides = HashMap::from([(
                DriverKey::from("postgres"),
                GlobalOverrides {
                    refresh_policy: Some(RefreshPolicySetting::Interval),
                    refresh_interval_secs: Some(45),
                    confirm_dangerous: Some(false),
                    requires_where: Some(true),
                    requires_preview: None,
                },
            )]);
            let settings = HashMap::from([
                (
                    DriverKey::from("postgres"),
                    FormValues::from([("statement_timeout".to_string(), "15s".to_string())]),
                ),
                (
                    DriverKey::from("redis"),
                    FormValues::from([("key_separator".to_string(), ":".to_string())]),
                ),
            ]);

            (overrides, settings)
        }

        #[test]
        fn the_path_taking_driver_save_stores_what_the_runtime_taking_one_stores() {
            let (overrides, settings) = sample_driver_maps();
            let by_runtime = StorageRuntime::in_memory().expect("runtime");
            let by_path = StorageRuntime::in_memory().expect("runtime");

            save_driver_settings(&by_runtime, &overrides, &settings).expect("save by runtime");
            save_driver_settings_at(by_path.dbflux_db_path(), &overrides, &settings)
                .expect("save by path");

            let from_runtime = load_config(&fresh_reader(&by_runtime)).expect("load");
            let from_path = load_config(&fresh_reader(&by_path)).expect("load");
            assert_eq!(from_path.driver_overrides, overrides);
            assert_eq!(from_path.driver_settings, settings);
            assert_eq!(from_path.driver_overrides, from_runtime.driver_overrides);
            assert_eq!(from_path.driver_settings, from_runtime.driver_settings);
        }

        #[test]
        fn the_path_taking_driver_save_removes_what_the_new_maps_drop() {
            let (overrides, settings) = sample_driver_maps();
            let runtime = StorageRuntime::in_memory().expect("runtime");
            save_driver_settings_at(runtime.dbflux_db_path(), &overrides, &settings)
                .expect("first save");

            let kept = HashMap::from([(
                DriverKey::from("redis"),
                FormValues::from([("key_separator".to_string(), "/".to_string())]),
            )]);
            save_driver_settings_at(runtime.dbflux_db_path(), &HashMap::new(), &kept)
                .expect("second save");

            let loaded = load_config(&fresh_reader(&runtime)).expect("load");
            assert!(loaded.driver_overrides.is_empty());
            assert_eq!(loaded.driver_settings, kept);
        }

        /// The state that commit 762abb306 fixed: a driver with setting values
        /// and no overrides still needs its overrides row.
        #[test]
        fn a_driver_with_values_and_no_overrides_saves_by_path() {
            let runtime = StorageRuntime::in_memory().expect("runtime");
            let settings = HashMap::from([(
                DriverKey::from("redis"),
                FormValues::from([("key_separator".to_string(), ":".to_string())]),
            )]);

            save_driver_settings_at(runtime.dbflux_db_path(), &HashMap::new(), &settings)
                .expect("save values only");

            let loaded = load_config(&fresh_reader(&runtime)).expect("load");
            assert!(loaded.driver_overrides.is_empty());
            assert_eq!(loaded.driver_settings, settings);
        }

        /// A failure part-way stores nothing. The refused delete of a dropped
        /// driver is the last statement of the save, so everything before it
        /// has already been written when it fails.
        #[test]
        fn a_failed_driver_save_stores_nothing() {
            let (overrides, settings) = sample_driver_maps();
            let runtime = StorageRuntime::in_memory().expect("runtime");
            let old_overrides = HashMap::from([(
                DriverKey::from("mysql"),
                GlobalOverrides {
                    requires_where: Some(true),
                    ..GlobalOverrides::default()
                },
            )]);
            save_driver_settings_at(runtime.dbflux_db_path(), &old_overrides, &HashMap::new())
                .expect("seed");

            dbflux_storage::test_support::execute_batch(
                &runtime,
                "CREATE TRIGGER refuse_mysql_delete BEFORE DELETE ON cfg_driver_overrides \
                 WHEN OLD.driver_key = 'mysql' BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .expect("install trigger");

            let result = save_driver_settings_at(runtime.dbflux_db_path(), &overrides, &settings);
            assert!(result.is_err(), "the delete of the mysql row is refused");

            let loaded = load_config(&fresh_reader(&runtime)).expect("load");
            assert_eq!(loaded.driver_overrides, old_overrides);
            assert!(loaded.driver_settings.is_empty());
        }

        fn full_profile(
            hook_definition_id: &str,
            access_kind: AccessKind,
            proxy_profile_id: Option<Uuid>,
            auth_profile_id: Uuid,
        ) -> ConnectionProfile {
            let mut config = DbConfig::default_postgres();
            if let DbConfig::Postgres {
                host,
                port,
                user,
                database,
                ssl_mode,
                ..
            } = &mut config
            {
                *host = "db.internal.example".to_string();
                *port = 6543;
                *user = "analyst".to_string();
                *database = "warehouse".to_string();
                *ssl_mode = Some("verify-full".to_string());
            }

            let mut profile = ConnectionProfile::new("full profile", config);
            profile.save_password = false;
            profile.settings_overrides = Some(GlobalOverrides {
                refresh_policy: Some(RefreshPolicySetting::Interval),
                refresh_interval_secs: Some(30),
                confirm_dangerous: Some(false),
                requires_where: Some(true),
                requires_preview: Some(true),
            });
            profile.connection_settings = Some(FormValues::from([(
                "statement_timeout".to_string(),
                "15s".to_string(),
            )]));
            profile.hooks = Some(ConnectionHooks {
                post_connect: vec![command_hook("echo connected")],
                ..ConnectionHooks::default()
            });
            profile.hook_bindings = Some(ConnectionHookBindings {
                pre_disconnect: vec![hook_definition_id.to_string()],
                ..ConnectionHookBindings::default()
            });
            profile.proxy_profile_id = proxy_profile_id;
            profile.auth_profile_id = Some(auth_profile_id);
            profile.value_refs = HashMap::from([
                (
                    "password".to_string(),
                    ValueRef::secret("vault", "db/pw", Some("value".to_string())),
                ),
                ("host".to_string(), ValueRef::env("DB_HOST")),
                ("user".to_string(), ValueRef::literal("analyst")),
                (
                    "database".to_string(),
                    ValueRef::dotenv("/etc/db.env", "DB_NAME"),
                ),
                (
                    "ssl_root_cert_path".to_string(),
                    ValueRef::file("/etc/ca.json", Some("ca".to_string())),
                ),
                (
                    "port".to_string(),
                    ValueRef::Parameter {
                        provider: "ssm".to_string(),
                        name: "/db/port".to_string(),
                        json_key: Some("port".to_string()),
                    },
                ),
                (
                    "ssl_client_cert_path".to_string(),
                    ValueRef::Auth {
                        field: "certificate".to_string(),
                    },
                ),
            ]);
            profile.access_kind = Some(access_kind);
            profile.mcp_governance = Some(ConnectionMcpGovernance {
                enabled: true,
                policy_bindings: vec![
                    ConnectionMcpPolicyBinding {
                        actor_id: "claude-desktop".to_string(),
                        role_ids: vec!["analyst".to_string(), "operator".to_string()],
                        policy_ids: vec!["read-and-ask".to_string()],
                    },
                    ConnectionMcpPolicyBinding {
                        actor_id: "ci-bot".to_string(),
                        role_ids: vec![],
                        policy_ids: vec!["deny-all".to_string(), "read-only".to_string()],
                    },
                ],
            });
            profile.read_only_flag = true;
            profile.environment = Some(ConnectionEnvironment::Production);
            profile.navigator_view = NavigatorView::Compact;
            profile.show_all_databases = false;
            profile
        }

        fn saved_hook_definition_id(runtime: &StorageRuntime) -> String {
            let saved = save_hook_definitions(
                runtime,
                &[HookDefinitionSave {
                    id: None,
                    name: "notify".to_string(),
                    hook: command_hook("echo notify"),
                }],
                &[],
            )
            .expect("save hook definition");
            saved["notify"].id.clone().expect("generated definition id")
        }

        fn saved_auth_profile(runtime: &StorageRuntime) -> AuthProfile {
            let auth_profile = AuthProfile {
                id: Uuid::new_v4(),
                name: "corp sso".to_string(),
                provider_id: "aws-sso".to_string(),
                fields: HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
                secret_fields: HashMap::new(),
                enabled: false,
                read_only: false,
                dangling_origin: None,
            };
            save_auth_profiles(runtime, std::slice::from_ref(&auth_profile))
                .expect("save auth profile");
            auth_profile
        }

        fn auth_profile(name: &str, secret_keys: &[&str]) -> AuthProfile {
            AuthProfile {
                id: Uuid::new_v4(),
                name: name.to_string(),
                provider_id: "custom".to_string(),
                fields: HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
                secret_fields: secret_keys
                    .iter()
                    .map(|key| {
                        (
                            key.to_string(),
                            dbflux_core::secrecy::SecretString::from("fake-value"),
                        )
                    })
                    .collect(),
                enabled: true,
                read_only: false,
                dangling_origin: None,
            }
        }

        fn stored_auth_ids(runtime: &StorageRuntime) -> Vec<Uuid> {
            let mut ids: Vec<Uuid> = load_config(&fresh_reader(runtime))
                .expect("load configuration")
                .auth_profiles
                .iter()
                .map(|candidate| candidate.id)
                .collect();
            ids.sort();
            ids
        }

        #[test]
        fn the_path_taking_auth_profile_save_stores_what_the_runtime_taking_one_stores() {
            let by_runtime = StorageRuntime::in_memory().expect("runtime");
            let by_path = StorageRuntime::in_memory().expect("runtime");
            let profile = auth_profile("corp", &["token"]);
            let row = AuthProfileRow::from(&profile);

            save_auth_profile(&by_runtime, &row).expect("save by runtime");
            save_auth_profile_at(by_path.dbflux_db_path(), &row).expect("save by path");

            let from_runtime = load_config(&fresh_reader(&by_runtime)).expect("load");
            let from_path = load_config(&fresh_reader(&by_path)).expect("load");
            assert_eq!(from_path.auth_profiles.len(), 1);
            assert_eq!(from_path.auth_profiles[0].id, profile.id);
            assert_eq!(from_path.auth_profiles[0].name, "corp");
            assert_eq!(from_path.auth_profiles[0].fields, profile.fields);
            assert_eq!(
                from_path.auth_profiles[0].fields,
                from_runtime.auth_profiles[0].fields
            );
        }

        /// A secret field is stored as the keyring reference only.
        #[test]
        fn an_auth_profile_secret_field_is_stored_as_its_reference() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let profile = auth_profile("corp", &["token"]);

            save_auth_profile_at(writer.dbflux_db_path(), &AuthProfileRow::from(&profile))
                .expect("save");

            let rows = writer
                .auth_profiles()
                .fields_repo()
                .get_for_profile(&profile.id.to_string())
                .expect("field rows");
            let token = rows
                .iter()
                .find(|row| row.field_key == "token")
                .expect("secret marker row");
            assert_eq!(token.value_kind, "secret");
            assert!(token.value_text.is_none());
            assert_eq!(
                token.value_secret_ref.as_deref(),
                Some(dbflux_core::auth_field_secret_ref(&profile.id, "token").as_str())
            );
        }

        /// Saving one profile writes that record only: the others stay, and a
        /// stored row missing from the request is not deleted.
        #[test]
        fn saving_one_auth_profile_leaves_the_others_untouched() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let first = auth_profile("first", &[]);
            let second = auth_profile("second", &[]);
            save_auth_profiles(&writer, &[first.clone(), second.clone()]).expect("seed");

            let mut renamed = first.clone();
            renamed.name = "renamed".to_string();
            save_auth_profile_at(writer.dbflux_db_path(), &AuthProfileRow::from(&renamed))
                .expect("save one");

            let loaded = load_config(&fresh_reader(&writer))
                .expect("load")
                .auth_profiles;
            let names: std::collections::BTreeSet<String> = loaded
                .iter()
                .map(|candidate| candidate.name.clone())
                .collect();
            assert_eq!(
                names,
                std::collections::BTreeSet::from(["renamed".to_string(), "second".to_string()])
            );
        }

        #[test]
        fn deleting_an_auth_profile_removes_its_row_and_fields_only() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let doomed = auth_profile("doomed", &["token"]);
            let kept = auth_profile("kept", &[]);
            save_auth_profiles(&writer, &[doomed.clone(), kept.clone()]).expect("seed");

            delete_auth_profile_at(writer.dbflux_db_path(), doomed.id).expect("delete by path");

            assert_eq!(stored_auth_ids(&writer), vec![kept.id]);
            assert!(
                writer
                    .auth_profiles()
                    .fields_repo()
                    .get_for_profile(&doomed.id.to_string())
                    .expect("field rows")
                    .is_empty()
            );

            delete_auth_profile(&writer, kept.id).expect("delete by runtime");
            assert!(stored_auth_ids(&writer).is_empty());
        }

        /// Connection profiles reference auth profiles by id with no foreign
        /// key (migration 011), so a connection profile saves whether or not
        /// the auth profile row is stored yet, in either order.
        #[test]
        fn a_connection_profile_saves_with_an_auth_profile_row_that_is_not_stored() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let auth_id = Uuid::new_v4();
            let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
            profile.auth_profile_id = Some(auth_id);

            save_profiles(&writer, std::slice::from_ref(&profile))
                .expect("save the profile before its auth profile");
            save_auth_profile_at(
                writer.dbflux_db_path(),
                &AuthProfileRow::from(&AuthProfile {
                    id: auth_id,
                    ..auth_profile("late", &[])
                }),
            )
            .expect("save the auth profile afterwards");
            delete_auth_profile_at(writer.dbflux_db_path(), auth_id).expect("delete it again");

            let loaded = load_config(&fresh_reader(&writer)).expect("load");
            assert_eq!(loaded.profiles.len(), 1);
            assert_eq!(loaded.profiles[0].auth_profile_id, Some(auth_id));
        }

        /// The whole-collection save keeps deleting the rows missing from the
        /// given set and keeps skipping rows with an invalid id.
        #[test]
        fn the_whole_collection_save_still_deletes_the_missing_rows() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let kept = auth_profile("kept", &[]);
            let dropped = auth_profile("dropped", &[]);
            save_auth_profiles(&writer, &[kept.clone(), dropped]).expect("seed");
            dbflux_storage::test_support::execute_batch(
                &writer,
                "INSERT INTO cfg_auth_profiles (id, name, provider_id, enabled) \
                 VALUES ('not-a-uuid', 'invalid', 'custom', 1)",
            )
            .expect("insert a row with an invalid id");

            save_auth_profiles(&writer, std::slice::from_ref(&kept)).expect("save");

            assert_eq!(stored_auth_ids(&writer), vec![kept.id]);
            let invalid = dbflux_storage::test_support::query_column(
                &writer,
                "SELECT id FROM cfg_auth_profiles WHERE id = 'not-a-uuid'",
                &[],
            )
            .expect("read the invalid row");
            assert_eq!(invalid.len(), 1, "a row with an invalid id is left alone");
        }

        #[test]
        fn https_proxy_ca_path_round_trips_and_clears() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let mut with_ca = proxy(ProxyKind::Https, ProxyAuth::None, None, true);
            with_ca.ca_certificate_path = Some("~/certs/corp-ca.crt".to_string());

            save_proxy_profile(&writer, &with_ca).expect("save");
            let loaded = load_config(&fresh_reader(&writer)).expect("load configuration");
            assert_eq!(loaded.proxy_profiles, vec![with_ca.clone()]);

            with_ca.ca_certificate_path = None;
            save_proxy_profile(&writer, &with_ca).expect("save without the CA");
            let loaded = load_config(&fresh_reader(&writer)).expect("load configuration");
            assert_eq!(loaded.proxy_profiles, vec![with_ca]);
        }

        #[test]
        fn connection_profile_through_a_proxy_round_trips_with_the_proxy_profile_id() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let proxy_profile = proxy(ProxyKind::Socks5, ProxyAuth::None, None, true);
            save_proxy_profiles(&writer, std::slice::from_ref(&proxy_profile)).expect("save proxy");
            let auth_profile = saved_auth_profile(&writer);
            let definition_id = saved_hook_definition_id(&writer);

            let profile = full_profile(
                &definition_id,
                AccessKind::Proxy {
                    proxy_profile_id: proxy_profile.id,
                },
                Some(proxy_profile.id),
                auth_profile.id,
            );
            save_profiles(&writer, std::slice::from_ref(&profile)).expect("save profile");

            let loaded = load_config(&fresh_reader(&writer)).expect("load configuration");
            assert_eq!(loaded.profiles, vec![profile]);
            assert_eq!(loaded.proxy_profiles, vec![proxy_profile]);
            assert_eq!(loaded.auth_profiles.len(), 1);
            assert_eq!(loaded.auth_profiles[0].id, auth_profile.id);
        }

        #[test]
        fn connection_profile_through_an_ssh_tunnel_round_trips_with_both_references() {
            let writer = StorageRuntime::in_memory().expect("runtime");
            let ssh_tunnel = tunnel(
                SshAuthMethod::PrivateKey {
                    key_path: Some("/keys/bastion".into()),
                },
                Some("prod-bastion"),
                "bastion",
            );
            save_ssh_tunnels(&writer, std::slice::from_ref(&ssh_tunnel)).expect("save tunnel");
            let auth_profile = saved_auth_profile(&writer);
            let definition_id = saved_hook_definition_id(&writer);

            let profile = full_profile(
                &definition_id,
                AccessKind::Ssh {
                    ssh_tunnel_profile_id: ssh_tunnel.id,
                },
                None,
                auth_profile.id,
            );
            save_profiles(&writer, std::slice::from_ref(&profile)).expect("save profile");

            let loaded = load_config(&fresh_reader(&writer)).expect("load configuration");
            assert_eq!(loaded.profiles, vec![profile]);
            assert_eq!(loaded.ssh_tunnels, vec![ssh_tunnel]);
            assert_eq!(loaded.auth_profiles.len(), 1);
            assert_eq!(loaded.auth_profiles[0].id, auth_profile.id);
        }

        mod single_profile_writes {
            use super::{fresh_reader, full_profile, saved_auth_profile, saved_hook_definition_id};
            use crate::config_loader::{
                delete_profile, delete_profile_at, load_config, save_profile, save_profile_at,
                save_profiles,
            };
            use dbflux_core::{AccessKind, ConnectionProfile, DbConfig};
            use dbflux_storage::bootstrap::StorageRuntime;
            use dbflux_storage::test_support;
            use uuid::Uuid;

            /// The auth profile and hook definition the rich profiles refer
            /// to, stored once per database.
            struct SharedRows {
                auth_id: Uuid,
                definition_id: String,
            }

            fn shared_rows(writer: &StorageRuntime) -> SharedRows {
                SharedRows {
                    auth_id: saved_auth_profile(writer).id,
                    definition_id: saved_hook_definition_id(writer),
                }
            }

            fn rich_profile(shared: &SharedRows, name: &str) -> ConnectionProfile {
                let mut profile = full_profile(
                    &shared.definition_id,
                    AccessKind::Direct,
                    None,
                    shared.auth_id,
                );
                profile.name = name.to_string();
                profile.id = Uuid::new_v4();
                profile
            }

            fn count(writer: &StorageRuntime, table: &str, profile_id: Uuid) -> i64 {
                test_support::query_i64(
                    writer,
                    &format!("SELECT COUNT(*) FROM {table} WHERE profile_id = ?1"),
                    &[profile_id.to_string().into()],
                )
                .expect("count child rows")
            }

            #[test]
            fn one_profile_is_stored_with_all_its_child_rows() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                let profile = rich_profile(&shared, "rich");

                save_profile(&writer, &profile).expect("save one profile");

                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                assert_eq!(loaded.profiles, vec![profile]);
            }

            #[test]
            fn saving_by_path_stores_the_same_profile() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                let profile = rich_profile(&shared, "by path");

                save_profile_at(writer.dbflux_db_path(), &profile).expect("save by path");

                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                assert_eq!(loaded.profiles, vec![profile]);
            }

            #[test]
            fn saving_one_profile_leaves_the_others_as_stored() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                let first = rich_profile(&shared, "first");
                let second = rich_profile(&shared, "second");
                save_profiles(&writer, &[first.clone(), second.clone()]).expect("seed");

                // A row the save of `first` must not touch.
                test_support::execute_batch(
                    &writer,
                    &format!(
                        "UPDATE cfg_connection_profiles SET name = 'edited elsewhere' WHERE id = '{}'",
                        second.id
                    ),
                )
                .expect("edit the second row directly");

                let mut renamed = first.clone();
                renamed.name = "first, renamed".to_string();
                save_profile(&writer, &renamed).expect("save the first");

                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                let names: Vec<_> = loaded.profiles.iter().map(|p| p.name.as_str()).collect();
                assert!(names.contains(&"first, renamed"), "{names:?}");
                assert!(names.contains(&"edited elsewhere"), "{names:?}");
            }

            /// A profile is stored whole or not at all: a failing child table
            /// leaves the previous version of the profile as it was.
            #[test]
            fn a_failure_in_a_child_table_stores_nothing_of_the_profile() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                let stored = rich_profile(&shared, "stored");
                save_profile(&writer, &stored).expect("seed");

                test_support::execute_batch(
                    &writer,
                    "CREATE TRIGGER refuse_binding BEFORE INSERT ON \
                     cfg_connection_profile_governance_bindings \
                     BEGIN SELECT RAISE(ABORT, 'refused'); END;",
                )
                .expect("install trigger");

                let mut edited = stored.clone();
                edited.name = "edited".to_string();
                edited.hooks = None;
                edited.connection_settings = None;
                let governance = edited.mcp_governance.as_mut().expect("governance");
                governance
                    .policy_bindings
                    .push(governance.policy_bindings[0].clone());
                let result = save_profile(&writer, &edited);
                assert!(result.is_err(), "the governance binding insert is refused");

                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                assert_eq!(loaded.profiles.len(), 1);
                assert_eq!(loaded.profiles[0].name, "stored");
                assert!(
                    loaded.profiles[0].hooks.is_some()
                        && loaded.profiles[0].connection_settings.is_some(),
                    "rows deleted before the failing statement come back with the rollback"
                );
            }

            #[test]
            fn a_new_profile_whose_child_write_fails_is_not_stored_at_all() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                test_support::execute_batch(
                    &writer,
                    "CREATE TRIGGER refuse_binding BEFORE INSERT ON \
                     cfg_connection_profile_governance_bindings \
                     BEGIN SELECT RAISE(ABORT, 'refused'); END;",
                )
                .expect("install trigger");
                let profile = rich_profile(&shared, "never stored");

                assert!(save_profile(&writer, &profile).is_err());

                let rows = test_support::query_i64(
                    &writer,
                    "SELECT COUNT(*) FROM cfg_connection_profiles",
                    &[],
                )
                .expect("count rows");
                assert_eq!(rows, 0, "not even the profile row is left behind");
            }

            #[test]
            fn deleting_one_profile_removes_its_row_and_children_only() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                let doomed = rich_profile(&shared, "doomed");
                let kept = rich_profile(&shared, "kept");
                save_profiles(&writer, &[doomed.clone(), kept.clone()]).expect("seed");
                assert!(count(&writer, "cfg_connection_profile_hooks", doomed.id) > 0);

                delete_profile(&writer, doomed.id).expect("delete by runtime");

                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                assert_eq!(loaded.profiles, vec![kept.clone()]);
                assert_eq!(count(&writer, "cfg_connection_profile_hooks", doomed.id), 0);
                assert_eq!(
                    count(&writer, "cfg_connection_profile_settings", doomed.id),
                    0
                );

                delete_profile_at(writer.dbflux_db_path(), kept.id).expect("delete by path");
                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                assert!(loaded.profiles.is_empty());
            }

            #[test]
            fn deleting_a_profile_that_is_not_stored_succeeds() {
                let writer = StorageRuntime::in_memory().expect("runtime");

                delete_profile(&writer, Uuid::new_v4()).expect("nothing to delete");
            }

            /// The whole-list save keeps its contract: each profile in turn,
            /// each atomic, stopping at the first failure.
            #[test]
            fn the_list_save_stops_at_the_first_failure_and_keeps_the_ones_before_it() {
                let writer = StorageRuntime::in_memory().expect("runtime");
                let shared = shared_rows(&writer);
                let before = ConnectionProfile::new("before", DbConfig::default_postgres());
                let failing = rich_profile(&shared, "failing");
                let after = ConnectionProfile::new("after", DbConfig::default_postgres());
                test_support::execute_batch(
                    &writer,
                    "CREATE TRIGGER refuse_binding BEFORE INSERT ON \
                     cfg_connection_profile_governance_bindings \
                     BEGIN SELECT RAISE(ABORT, 'refused'); END;",
                )
                .expect("install trigger");

                let result = save_profiles(&writer, &[before.clone(), failing, after]);
                assert!(result.is_err());

                let loaded = load_config(&fresh_reader(&writer)).expect("load");
                let names: Vec<_> = loaded.profiles.iter().map(|p| p.name.as_str()).collect();
                assert_eq!(names, ["before"]);
            }
        }
    }
}
