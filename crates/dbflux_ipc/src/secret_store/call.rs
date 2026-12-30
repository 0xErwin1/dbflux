//! Makes the `SecretStoreSource` call a request stands for, holding a write to
//! what the desktop's own window holds it to before the store is called.

use dbflux_core::{
    Connection, DbError, SecretCreateRequest, SecretDeleteRequest, SecretPayload, SecretPutRequest,
    SecretStoreCapabilities as Can, SecretStoreSource, require_name, scrub_echoed_values,
    scrub_submitted_payload,
};

use super::{
    CreateRequest, MAX_LISTED_ENTRIES, MAX_REGIONS, MAX_SECRET_VERSIONS, MAX_VALUE_BYTES,
    SecretFailure, SecretStoreRequest as Request, SecretStoreResponse as Response, WirePayload,
};

/// Why a request has no result, and whether the store was reached.
enum Stopped {
    Refused(DbError),
    Failed(DbError),
}

/// A store's own error for a call that submitted nothing.
fn failed(error: DbError) -> Stopped {
    Stopped::Failed(error)
}

/// A listing longer than a reply carries fails instead of being cut, since the
/// caller has no way to tell that entries are missing.
#[allow(clippy::result_large_err)]
fn within(count: usize, max: usize, what: &str) -> Result<(), DbError> {
    if count > max {
        return Err(DbError::query_failed(format!(
            "there are more than {max} {what}, more than one reply carries"
        )));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn fits(payload: &WirePayload) -> Result<(), DbError> {
    within(payload.byte_len(), MAX_VALUE_BYTES, "bytes in the value")
}

#[allow(clippy::result_large_err)]
fn store<'a>(
    connection: &'a dyn Connection,
    store_id: &str,
) -> Result<&'a dyn SecretStoreSource, Stopped> {
    connection.secret_store(store_id).ok_or_else(|| {
        Stopped::Refused(DbError::NotSupported(format!(
            "this connection has no store \"{store_id}\""
        )))
    })
}

/// The store, once it advertises what `operation` needs and the request passed
/// its own check.
#[allow(clippy::result_large_err)]
fn writable<'a>(
    connection: &'a dyn Connection,
    store_id: &str,
    required: Can,
    operation: &str,
    name: &str,
    valid: Result<(), DbError>,
) -> Result<&'a dyn SecretStoreSource, Stopped> {
    let store = store(connection, store_id)?;
    store
        .descriptor()
        .ensure_can(Can::WRITE | required, operation, name)
        .and(valid)
        .map_err(Stopped::Refused)?;
    Ok(store)
}

/// Blocking. The answer of a request that failed is `Failed`, never an error,
/// so its kind reaches the client.
pub fn call_secret_store(connection: &dyn Connection, request: Request) -> Response {
    let (response, refused) = match serve(connection, request) {
        Ok(response) => return response,
        Err(Stopped::Refused(error)) => (error, true),
        Err(Stopped::Failed(error)) => (error, false),
    };
    Response::Failed {
        failure: SecretFailure::from(&response),
        refused,
    }
}

#[allow(clippy::result_large_err)]
fn serve(connection: &dyn Connection, request: Request) -> Result<Response, Stopped> {
    match request {
        Request::OpenInRegion { .. } => Err(Stopped::Refused(DbError::NotSupported(
            "this server does not open a connection in another region".to_string(),
        ))),
        Request::Stores
        | Request::Regions
        | Request::List { .. }
        | Request::Describe { .. }
        | Request::Versions { .. }
        | Request::GetValue { .. } => serve_read(connection, request),
        Request::PutValue { .. } | Request::Create { .. } => serve_value_write(connection, request),
        _ => serve_write(connection, request),
    }
}

#[allow(clippy::result_large_err)]
fn serve_read(connection: &dyn Connection, request: Request) -> Result<Response, Stopped> {
    Ok(match request {
        Request::Stores => Response::Stores {
            stores: connection
                .secret_stores()
                .into_iter()
                .map(|store| store.descriptor().clone())
                .collect(),
            region: connection.current_region(),
        },
        Request::Regions => {
            let regions = connection.available_regions().map_err(failed)?;
            within(regions.len(), MAX_REGIONS, "regions").map_err(failed)?;
            Response::Regions { regions }
        }
        Request::List { store_id, request } => {
            let page = store(connection, &store_id)?
                .list(&request)
                .map_err(failed)?;
            within(
                page.entries.len() + page.child_paths.len(),
                MAX_LISTED_ENTRIES,
                "entries",
            )
            .map_err(failed)?;
            Response::Page { page }
        }
        Request::Describe { store_id, name } => {
            let store = store(connection, &store_id)?;
            Response::Details {
                details: Box::new(store.describe(&name).map_err(failed)?),
            }
        }
        Request::Versions { store_id, name } => {
            let versions = store(connection, &store_id)?
                .list_versions(&name)
                .map_err(failed)?;
            within(
                versions.len(),
                MAX_SECRET_VERSIONS,
                "versions of this secret",
            )
            .map_err(failed)?;
            Response::Versions { versions }
        }
        Request::GetValue {
            store_id,
            name,
            version,
        } => {
            let value = store(connection, &store_id)?
                .get_value(&name, version.as_deref())
                .map_err(failed)?;
            let payload = WirePayload(value.payload);
            fits(&payload).map_err(failed)?;
            Response::Value {
                version: value.version,
                payload,
            }
        }
        _ => {
            return Err(Stopped::Refused(DbError::NotSupported(
                "not a read".to_string(),
            )));
        }
    })
}

/// A failure with everything the call submitted taken out of it, in every form
/// a service may echo it.
fn scrubbed(error: DbError, payload: &SecretPayload, texts: &[&str]) -> Stopped {
    Stopped::Failed(scrub_echoed_values(
        scrub_submitted_payload(error, payload),
        texts,
    ))
}

#[allow(clippy::result_large_err)]
fn serve_value_write(connection: &dyn Connection, request: Request) -> Result<Response, Stopped> {
    match request {
        Request::PutValue {
            store_id,
            name,
            payload,
            stage,
        } => {
            let valid = require_name(&name).and_then(|()| fits(&payload));
            let store = writable(connection, &store_id, Can::empty(), "write", &name, valid)?;
            let put = SecretPutRequest {
                name,
                payload: payload.0,
                stage,
            };
            let value = store
                .put_value(&put)
                .map_err(|error| scrubbed(error, &put.payload, &[]))?;
            Ok(Response::Written {
                version: value.version,
            })
        }
        Request::Create { store_id, request } => create(connection, &store_id, request),
        _ => Err(Stopped::Refused(DbError::NotSupported(
            "not a value write".to_string(),
        ))),
    }
}

#[allow(clippy::result_large_err)]
fn create(
    connection: &dyn Connection,
    store_id: &str,
    request: CreateRequest,
) -> Result<Response, Stopped> {
    let size = fits(&request.payload);
    let create = SecretCreateRequest {
        name: request.name,
        payload: request.payload.0,
        description: request.description,
        value_type: request.value_type,
        tier: request.tier,
        encryption_key: request.encryption_key,
        tags: request.tags,
    };
    let valid = create.validate().and(size);
    let store = writable(
        connection,
        store_id,
        Can::CREATE,
        "create",
        &create.name,
        valid,
    )?;
    let texts: Vec<&str> = create
        .description
        .iter()
        .map(String::as_str)
        .chain(create.tags.iter().map(|tag| tag.value.as_str()))
        .collect();
    let created = store
        .create_secret(&create)
        .map_err(|error| scrubbed(error, &create.payload, &texts))?;
    Ok(Response::Created { created })
}

#[allow(clippy::result_large_err)]
fn serve_write(connection: &dyn Connection, request: Request) -> Result<Response, Stopped> {
    Ok(match request {
        Request::RollBack { store_id, request } => {
            let store = writable(
                connection,
                &store_id,
                Can::VERSION_LABELS,
                "roll back",
                &request.name,
                request.validate(),
            )?;
            Response::RolledBack {
                rollback: store.roll_back(&request).map_err(failed)?,
            }
        }
        Request::Delete { store_id, request } => delete(connection, &store_id, &request)?,
        Request::Restore { store_id, name } => {
            let valid = require_name(&name);
            writable(
                connection,
                &store_id,
                Can::SOFT_DELETE,
                "restore",
                &name,
                valid,
            )?
            .restore_secret(&name)
            .map_err(failed)?;
            Response::Done
        }
        Request::RotateNow { store_id, name } => {
            let valid = require_name(&name);
            let store = writable(connection, &store_id, Can::ROTATION, "rotate", &name, valid)?;
            Response::RotationStarted {
                start: store.rotate_now(&name).map_err(failed)?,
            }
        }
        Request::UpdateRotation { store_id, update } => {
            let store = writable(
                connection,
                &store_id,
                Can::ROTATION,
                "edit the rotation of",
                &update.name,
                update.validate(),
            )?;
            Response::RotationChanged {
                change: store.update_rotation(&update).map_err(failed)?,
            }
        }
        Request::UpdateTags { store_id, update } => {
            let store = writable(
                connection,
                &store_id,
                Can::TAGS,
                "edit the tags of",
                &update.name,
                update.validate(),
            )?;
            let texts: Vec<&str> = update.set.iter().map(|tag| tag.value.as_str()).collect();
            store
                .update_tags(&update)
                .map_err(|error| Stopped::Failed(scrub_echoed_values(error, &texts)))?;
            Response::Done
        }
        Request::UpdateDescription { store_id, update } => {
            let store = writable(
                connection,
                &store_id,
                Can::DESCRIPTION,
                "edit the description of",
                &update.name,
                update.validate(),
            )?;
            let change = store.update_description(&update).map_err(|error| {
                Stopped::Failed(scrub_echoed_values(error, &[&update.description]))
            })?;
            Response::DescriptionChanged { change }
        }
        _ => {
            return Err(Stopped::Refused(DbError::NotSupported(
                "not a write".to_string(),
            )));
        }
    })
}

/// A scheduled deletion needs a store with a recovery window; one without
/// recovery is refused by such a store and needs the exact name elsewhere.
#[allow(clippy::result_large_err)]
fn delete(
    connection: &dyn Connection,
    store_id: &str,
    request: &SecretDeleteRequest,
) -> Result<Response, Stopped> {
    let name = request.name();
    let required = match request {
        SecretDeleteRequest::Scheduled { .. } => Can::DELETE | Can::SOFT_DELETE,
        SecretDeleteRequest::Irreversible { .. } => Can::DELETE,
    };
    let store = writable(connection, store_id, required, "delete", name, Ok(()))?;
    if request.is_irreversible() && store.descriptor().supports(Can::SOFT_DELETE) {
        return Err(Stopped::Refused(DbError::NotSupported(format!(
            "Secret store \"{store_id}\" deletes with a recovery window only; refused to delete \
             \"{name}\" without recovery."
        ))));
    }
    request.validate().map_err(Stopped::Refused)?;
    Ok(Response::Deleted {
        deletion: store.delete_secret(request).map_err(failed)?,
    })
}
