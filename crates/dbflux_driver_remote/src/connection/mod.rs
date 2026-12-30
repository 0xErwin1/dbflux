//! The connection of a remote profile: the driver protocol's own client over
//! the profile's tunnel.
//!
//! Nothing here implements a `Connection` method. [`IpcConnection`] already
//! serves every call of every driver through the driver protocol, with the
//! schema strategy, the version checks and the key-value and root-section
//! surfaces of a driver host; the tunnel only changes where its requests go.

use std::sync::Arc;

use dbflux_core::{DbError, DriverMetadata, SchemaLoadingStrategy, SchemaSnapshotAuthority};
use dbflux_driver_ipc::{IpcConnection, RpcClient};
use dbflux_ipc::driver_protocol::DriverResponseBody;

use crate::dialect::MetadataSqlDialect;
use crate::driver::remote_metadata;
use crate::language::RemoteLanguageService;

/// What a driver's `schema()` describes, from how its schema loads: a driver
/// that loads one database at a time answers `schema()` with the database
/// names and leaves the contents to `schema_for_database`, and the others
/// describe the current database in it. The protocol carries the strategy,
/// not this, and the two always go together.
fn snapshot_authority(strategy: SchemaLoadingStrategy) -> SchemaSnapshotAuthority {
    match strategy {
        SchemaLoadingStrategy::LazyPerDatabase => SchemaSnapshotAuthority::EnumerationOnly,
        SchemaLoadingStrategy::ConnectionPerDatabase | SchemaLoadingStrategy::SingleDatabase => {
            SchemaSnapshotAuthority::Authoritative
        }
    }
}

/// The connection the machine's `SessionOpened` answer describes.
#[allow(clippy::result_large_err)]
pub(crate) fn connect(
    client: Arc<RpcClient>,
    opened: DriverResponseBody,
) -> Result<IpcConnection, DbError> {
    let DriverResponseBody::SessionOpened {
        session_id,
        kind,
        metadata,
        schema_loading_strategy,
        schema_features,
        code_gen_capabilities,
    } = opened
    else {
        return Err(DbError::ConnectionFailed(
            "The machine answered the session request with a reply that does not belong to it"
                .into(),
        ));
    };

    let metadata: DriverMetadata = remote_metadata(&metadata);
    let dialect = MetadataSqlDialect::from_metadata(&metadata);
    let language = RemoteLanguageService::for_metadata(&metadata);
    let capabilities = metadata.capabilities;

    IpcConnection::new(
        client,
        session_id,
        kind,
        metadata,
        capabilities,
        schema_loading_strategy,
        schema_features,
        code_gen_capabilities,
    )
    .with_sql_services(Box::new(dialect), Box::new(language))
    .with_snapshot_authority(snapshot_authority(schema_loading_strategy))
    .probe_object_content()
    .probe_secret_stores()
}

#[cfg(test)]
mod tests;
