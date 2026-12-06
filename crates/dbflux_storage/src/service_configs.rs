use dbflux_core::{RpcServiceKind, ServiceConfig, ServiceRpcApiContract};

use crate::bootstrap::StorageRuntime;
use crate::error::StorageError;

/// Reads every stored RPC service with its args and env. Any failed read is an
/// error: a service returned with empty args or env would be written back that
/// way by the next save.
pub fn try_load_service_configs(
    runtime: &StorageRuntime,
) -> Result<Vec<ServiceConfig>, StorageError> {
    let repo = runtime.services();

    repo.all()?
        .into_iter()
        .map(|dto| {
            let args = repo.get_args(&dto.socket_id)?;
            let env = repo.get_env(&dto.socket_id)?;
            let api_contract = service_api_contract_from_dto(&dto);

            Ok(ServiceConfig {
                socket_id: dto.socket_id,
                enabled: dto.enabled,
                command: dto.command,
                args,
                env,
                startup_timeout_ms: dto.startup_timeout_ms.map(|value| value as u64),
                kind: rpc_service_kind_from_storage(&dto.service_kind),
                api_contract,
            })
        })
        .collect()
}

/// Read-only convenience for callers that never write the list back: a failed
/// read is logged and yields no services. Code that saves services must use
/// [`try_load_service_configs`].
pub fn load_service_configs(runtime: &StorageRuntime) -> Vec<ServiceConfig> {
    try_load_service_configs(runtime).unwrap_or_else(|error| {
        log::error!("Failed to load RPC services: {error}");
        Vec::new()
    })
}

fn rpc_service_kind_from_storage(kind: &str) -> RpcServiceKind {
    match kind {
        "driver" => RpcServiceKind::Driver,
        "auth_provider" => RpcServiceKind::AuthProvider,
        "secret_provider" => RpcServiceKind::SecretProvider,
        other => {
            log::warn!(
                "Unknown RPC service kind '{}'; defaulting to driver for compatibility",
                other
            );
            RpcServiceKind::Driver
        }
    }
}

fn service_api_contract_from_dto(
    dto: &crate::repositories::services::ServiceDto,
) -> Option<ServiceRpcApiContract> {
    match (&dto.api_family, dto.api_major, dto.api_minor) {
        (Some(family), Some(major), Some(minor)) => {
            let major = match u16::try_from(major) {
                Ok(major) => major,
                Err(_) => {
                    log::warn!(
                        "Ignoring persisted RPC API contract for service '{}' because api_major={} is out of range for u16",
                        dto.socket_id,
                        major,
                    );
                    return None;
                }
            };

            let minor = match u16::try_from(minor) {
                Ok(minor) => minor,
                Err(_) => {
                    log::warn!(
                        "Ignoring persisted RPC API contract for service '{}' because api_minor={} is out of range for u16",
                        dto.socket_id,
                        minor,
                    );
                    return None;
                }
            };

            Some(ServiceRpcApiContract::new(family.clone(), major, minor))
        }
        _ => None,
    }
}
