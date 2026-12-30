//! `SecretStoreSource` over the driver protocol (v1.13).
//!
//! The stores a connection has are asked once, when it opens. A value is asked
//! for only by `get_value`, and nothing here keeps one.

use std::sync::Arc;

use dbflux_core::{
    DbError, DriverCapabilities, SecretCreateRequest, SecretCreated, SecretDeleteRequest,
    SecretDeletion, SecretDescriptionChange, SecretDescriptionUpdate, SecretDetails,
    SecretListPage, SecretListRequest, SecretPutRequest, SecretRollback, SecretRollbackRequest,
    SecretRotationChange, SecretRotationStart, SecretRotationUpdate, SecretStoreDescriptor,
    SecretStoreSource, SecretTagsUpdate, SecretValue, SecretVersionInfo,
};
use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody, DriverRpcErrorCode};
use dbflux_ipc::secret_store::{
    CreateRequest, SecretStoreRequest as Request, SecretStoreResponse as Response, WirePayload,
};
use uuid::Uuid;

use crate::connection::IpcConnection;
use crate::transport::RpcClient;

/// One store of the connection behind the session.
pub(crate) struct IpcSecretStore {
    client: Arc<RpcClient>,
    session_id: Uuid,
    descriptor: SecretStoreDescriptor,
}

fn unexpected() -> DbError {
    DbError::query_failed("Unexpected response to a secret store request")
}

#[allow(clippy::result_large_err)]
fn ask(client: &RpcClient, session_id: Uuid, request: Request) -> Result<Response, DbError> {
    let answer = client
        .kv_call(session_id, DriverRequestBody::SecretStore(request))
        .map_err(DbError::from)?;
    match answer {
        DriverResponseBody::SecretStore(Response::Failed { failure, .. }) => Err(failure.into()),
        DriverResponseBody::SecretStore(response) => Ok(response),
        DriverResponseBody::Error(error) => Err(match error.code {
            DriverRpcErrorCode::UnsupportedMethod => DbError::NotSupported(error.message),
            DriverRpcErrorCode::Timeout => DbError::Timeout,
            _ => DbError::query_failed(error.message),
        }),
        _ => Err(unexpected()),
    }
}

impl IpcSecretStore {
    #[allow(clippy::result_large_err)]
    fn ask(&self, request: Request) -> Result<Response, DbError> {
        ask(&self.client, self.session_id, request)
    }

    fn store_id(&self) -> String {
        self.descriptor.id.clone()
    }
}

#[allow(clippy::result_large_err)]
impl SecretStoreSource for IpcSecretStore {
    fn descriptor(&self) -> &SecretStoreDescriptor {
        &self.descriptor
    }

    fn list(&self, request: &SecretListRequest) -> Result<SecretListPage, DbError> {
        match self.ask(Request::List {
            store_id: self.store_id(),
            request: request.clone(),
        })? {
            Response::Page { page } => Ok(page),
            _ => Err(unexpected()),
        }
    }

    fn describe(&self, name: &str) -> Result<SecretDetails, DbError> {
        match self.ask(Request::Describe {
            store_id: self.store_id(),
            name: name.to_string(),
        })? {
            Response::Details { details } => Ok(*details),
            _ => Err(unexpected()),
        }
    }

    fn get_value(&self, name: &str, version: Option<&str>) -> Result<SecretValue, DbError> {
        match self.ask(Request::GetValue {
            store_id: self.store_id(),
            name: name.to_string(),
            version: version.map(str::to_string),
        })? {
            Response::Value { version, payload } => Ok(SecretValue {
                version,
                payload: payload.0,
            }),
            _ => Err(unexpected()),
        }
    }

    fn put_value(&self, request: &SecretPutRequest) -> Result<SecretValue, DbError> {
        match self.ask(Request::PutValue {
            store_id: self.store_id(),
            name: request.name.clone(),
            payload: WirePayload(request.payload.clone()),
            stage: request.stage,
        })? {
            Response::Written { version } => Ok(SecretValue {
                version,
                payload: request.payload.clone(),
            }),
            _ => Err(unexpected()),
        }
    }

    fn list_versions(&self, name: &str) -> Result<Vec<SecretVersionInfo>, DbError> {
        match self.ask(Request::Versions {
            store_id: self.store_id(),
            name: name.to_string(),
        })? {
            Response::Versions { versions } => Ok(versions),
            _ => Err(unexpected()),
        }
    }

    fn roll_back(&self, request: &SecretRollbackRequest) -> Result<SecretRollback, DbError> {
        match self.ask(Request::RollBack {
            store_id: self.store_id(),
            request: request.clone(),
        })? {
            Response::RolledBack { rollback } => Ok(rollback),
            _ => Err(unexpected()),
        }
    }

    fn delete_secret(&self, request: &SecretDeleteRequest) -> Result<SecretDeletion, DbError> {
        match self.ask(Request::Delete {
            store_id: self.store_id(),
            request: request.clone(),
        })? {
            Response::Deleted { deletion } => Ok(deletion),
            _ => Err(unexpected()),
        }
    }

    fn restore_secret(&self, name: &str) -> Result<(), DbError> {
        match self.ask(Request::Restore {
            store_id: self.store_id(),
            name: name.to_string(),
        })? {
            Response::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    fn rotate_now(&self, name: &str) -> Result<SecretRotationStart, DbError> {
        match self.ask(Request::RotateNow {
            store_id: self.store_id(),
            name: name.to_string(),
        })? {
            Response::RotationStarted { start } => Ok(start),
            _ => Err(unexpected()),
        }
    }

    fn update_rotation(
        &self,
        update: &SecretRotationUpdate,
    ) -> Result<SecretRotationChange, DbError> {
        match self.ask(Request::UpdateRotation {
            store_id: self.store_id(),
            update: update.clone(),
        })? {
            Response::RotationChanged { change } => Ok(change),
            _ => Err(unexpected()),
        }
    }

    fn create_secret(&self, request: &SecretCreateRequest) -> Result<SecretCreated, DbError> {
        let request = CreateRequest {
            name: request.name.clone(),
            payload: WirePayload(request.payload.clone()),
            description: request.description.clone(),
            value_type: request.value_type.clone(),
            tier: request.tier.clone(),
            encryption_key: request.encryption_key.clone(),
            tags: request.tags.clone(),
        };
        match self.ask(Request::Create {
            store_id: self.store_id(),
            request,
        })? {
            Response::Created { created } => Ok(created),
            _ => Err(unexpected()),
        }
    }

    fn update_tags(&self, update: &SecretTagsUpdate) -> Result<(), DbError> {
        match self.ask(Request::UpdateTags {
            store_id: self.store_id(),
            update: update.clone(),
        })? {
            Response::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    fn update_description(
        &self,
        update: &SecretDescriptionUpdate,
    ) -> Result<SecretDescriptionChange, DbError> {
        match self.ask(Request::UpdateDescription {
            store_id: self.store_id(),
            update: update.clone(),
        })? {
            Response::DescriptionChanged { change } => Ok(change),
            _ => Err(unexpected()),
        }
    }
}

impl IpcConnection {
    /// Asks, once, for the stores of the connection behind the session and the
    /// region it reaches.
    #[allow(clippy::result_large_err)]
    pub fn probe_secret_stores(mut self) -> Result<Self, DbError> {
        if !self.exposes_secret_stores {
            return Ok(self);
        }
        match ask(&self.client, self.session_id, Request::Stores) {
            Ok(Response::Stores { stores, region }) => {
                self.secret_stores = stores
                    .into_iter()
                    .map(|descriptor| IpcSecretStore {
                        client: Arc::clone(&self.client),
                        session_id: self.session_id,
                        descriptor,
                    })
                    .collect();
                self.region = region;
            }
            Ok(_) => return Err(unexpected()),
            Err(error) => return Err(error),
        }
        Ok(self)
    }

    /// Clears `REGION_SWITCH`, which only a server that holds the profile can
    /// serve.
    pub fn without_region_switch(mut self) -> Self {
        self.metadata
            .capabilities
            .remove(DriverCapabilities::REGION_SWITCH);
        self.capabilities.remove(DriverCapabilities::REGION_SWITCH);
        self
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn remote_regions(&self) -> Result<Vec<String>, DbError> {
        match ask(&self.client, self.session_id, Request::Regions)? {
            Response::Regions { regions } => Ok(regions),
            _ => Err(unexpected()),
        }
    }
}

#[cfg(test)]
mod tests;
