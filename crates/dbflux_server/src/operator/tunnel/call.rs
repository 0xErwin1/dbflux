//! The connection calls a tunnelled request makes, one per request kind, with
//! the driver protocol's own answers.
//!
//! The mapping is the driver host's (`dbflux_driver_host`), kept in step with
//! it by hand: the host is a binary, so there is nothing to share, and what
//! differs is on purpose — a statement here runs under the daemon's read-only
//! enforcement and its rows are paged by the operator channel, never sent as
//! the driver protocol's chunks.

use dbflux_core::{
    CollectionBrowseRequest, CollectionCountRequest, Connection, DbError, DocumentDelete,
    DocumentInsert, DocumentUpdate, KeyValueApi, QueryResult,
};
use dbflux_ipc::driver_protocol::{
    DriverRequestBody, DriverResponseBody, DriverRpcError, DriverRpcErrorCode, QueryResultSetsDto,
};

/// A driver failure in the driver protocol's own shape.
pub(super) fn db_error_response(error: &DbError) -> DriverResponseBody {
    let (code, retriable) = match error {
        DbError::Timeout => (DriverRpcErrorCode::Timeout, true),
        DbError::NotSupported(_) => (DriverRpcErrorCode::UnsupportedMethod, false),
        DbError::ConnectionFailed(_) => (DriverRpcErrorCode::Transport, true),
        DbError::Cancelled => (DriverRpcErrorCode::Cancelled, false),
        _ => (DriverRpcErrorCode::Driver, false),
    };
    DriverResponseBody::Error(DriverRpcError {
        code,
        message: error.to_string(),
        retriable,
    })
}

fn rpc_error(code: DriverRpcErrorCode, message: &str) -> DriverResponseBody {
    DriverResponseBody::Error(DriverRpcError {
        code,
        message: message.to_string(),
        retriable: false,
    })
}

fn browsed(result: Result<QueryResult, DbError>) -> DriverResponseBody {
    match result {
        Ok(result) => DriverResponseBody::BrowseResultSets {
            results: QueryResultSetsDto::from(&result),
        },
        Err(error) => db_error_response(&error),
    }
}

fn crud(result: Result<dbflux_core::CrudResult, DbError>) -> DriverResponseBody {
    match result {
        Ok(result) => DriverResponseBody::CrudResult {
            result: result.into(),
        },
        Err(error) => db_error_response(&error),
    }
}

fn counted(result: Result<u64, DbError>) -> DriverResponseBody {
    match result {
        Ok(count) => DriverResponseBody::CountResult { count },
        Err(error) => db_error_response(&error),
    }
}

/// A driver's result as the response it stands for.
fn answer<T>(
    result: Result<T, DbError>,
    ok: impl FnOnce(T) -> DriverResponseBody,
) -> DriverResponseBody {
    match result {
        Ok(value) => ok(value),
        Err(error) => db_error_response(&error),
    }
}

fn flag(value: bool) -> DriverResponseBody {
    DriverResponseBody::KvBoolResult { value }
}

/// A write that answers no value is answered `true`, as the driver host does.
fn done() -> DriverResponseBody {
    flag(true)
}

fn key_value(
    connection: &dyn Connection,
    call: impl FnOnce(&dyn KeyValueApi) -> DriverResponseBody,
) -> DriverResponseBody {
    match connection.key_value_api() {
        Some(api) => call(api),
        None => rpc_error(
            DriverRpcErrorCode::UnsupportedMethod,
            "Driver does not support key-value operations",
        ),
    }
}

fn root_section(
    connection: &dyn Connection,
    call: impl FnOnce(&dyn dbflux_core::RootSectionSource) -> DriverResponseBody,
) -> DriverResponseBody {
    match connection.root_section_source() {
        Some(source) => call(source),
        None => rpc_error(
            DriverRpcErrorCode::UnsupportedMethod,
            "Driver does not declare root sections",
        ),
    }
}

/// Makes the connection call a request stands for and answers with the driver
/// protocol's response. Blocking: it runs on the blocking pool.
///
/// Statements, the handshake, the session lifecycle and the cancels never
/// arrive here; the pipeline answers them itself, so reaching their arms is
/// a bug, answered as an internal error instead of a call.
pub(super) fn call(connection: &dyn Connection, body: DriverRequestBody) -> DriverResponseBody {
    use DriverRequestBody as Body;

    match body {
        Body::Ping => match connection.ping() {
            Ok(()) => DriverResponseBody::Pong,
            Err(error) => db_error_response(&error),
        },
        Body::Schema => match connection.schema() {
            Ok(schema) => DriverResponseBody::Schema { schema },
            Err(error) => db_error_response(&error),
        },
        Body::ListDatabases => match connection.list_databases() {
            Ok(databases) => DriverResponseBody::Databases { databases },
            Err(error) => db_error_response(&error),
        },
        Body::SchemaForDatabase { database } => match connection.schema_for_database(&database) {
            Ok(schema) => DriverResponseBody::SchemaForDatabase { schema },
            Err(error) => db_error_response(&error),
        },
        Body::TableDetails {
            database,
            schema,
            table,
        } => match connection.table_details(&database, schema.as_deref(), &table) {
            Ok(table) => DriverResponseBody::TableDetails { table },
            Err(error) => db_error_response(&error),
        },
        Body::ViewDetails {
            database,
            schema,
            view,
        } => match connection.view_details(&database, schema.as_deref(), &view) {
            Ok(view) => DriverResponseBody::ViewDetails { view },
            Err(error) => db_error_response(&error),
        },
        Body::SetActiveDatabase { database } => {
            match connection.set_active_database(database.as_deref()) {
                Ok(()) => DriverResponseBody::ActiveDatabaseSet,
                Err(error) => db_error_response(&error),
            }
        }
        Body::ActiveDatabase => DriverResponseBody::ActiveDatabaseResult {
            database: connection.active_database(),
        },
        Body::SchemaTypes { database, schema } => {
            match connection.schema_types(&database, schema.as_deref()) {
                Ok(types) => DriverResponseBody::SchemaTypes { types },
                Err(error) => db_error_response(&error),
            }
        }
        Body::SchemaIndexes { database, schema } => {
            match connection.schema_indexes(&database, schema.as_deref()) {
                Ok(indexes) => DriverResponseBody::SchemaIndexes { indexes },
                Err(error) => db_error_response(&error),
            }
        }
        Body::SchemaForeignKeys { database, schema } => {
            match connection.schema_foreign_keys(&database, schema.as_deref()) {
                Ok(foreign_keys) => DriverResponseBody::SchemaForeignKeys { foreign_keys },
                Err(error) => db_error_response(&error),
            }
        }
        Body::SchemaColumns { database, schema } => {
            match connection.schema_columns(&database, schema.as_deref()) {
                Ok(columns) => DriverResponseBody::SchemaColumns { columns },
                Err(error) => db_error_response(&error),
            }
        }
        Body::PlanSemantic { request } => match connection.plan_semantic_request(&request) {
            Ok(plan) => DriverResponseBody::SemanticPlan { plan },
            Err(error) => db_error_response(&error),
        },
        Body::CodeGenerators => DriverResponseBody::CodeGeneratorsResult {
            generators: connection.code_generators(),
        },
        Body::GenerateCode {
            generator_id,
            table,
        } => match connection.generate_code(&generator_id, &table) {
            Ok(code) => DriverResponseBody::GenerateCodeResult { code },
            Err(error) => db_error_response(&error),
        },

        Body::BrowseTable { request } => browsed(connection.browse_table(&request)),
        Body::CountTable { request } => counted(connection.count_table(&request)),
        Body::BrowseCollection { request } => {
            let request: CollectionBrowseRequest = request.into();
            browsed(connection.browse_collection(&request))
        }
        Body::CountCollection { request } => {
            let request: CollectionCountRequest = request.into();
            counted(connection.count_collection(&request))
        }
        Body::Explain { request } => browsed(connection.explain(&request)),
        Body::DescribeTable { request } => browsed(connection.describe_table(&request)),

        Body::UpdateRow { patch } | Body::UpdateRowV2 { patch } => {
            crud(connection.update_row(&patch))
        }
        Body::InsertRow { insert } | Body::InsertRowV2 { insert } => {
            crud(connection.insert_row(&insert))
        }
        Body::DeleteRow { delete } => crud(connection.delete_row(&delete)),
        Body::UpdateDocument { update } => {
            let update: DocumentUpdate = update.into();
            crud(connection.update_document(&update))
        }
        Body::InsertDocument { insert } => {
            let insert: DocumentInsert = insert.into();
            crud(connection.insert_document(&insert))
        }
        Body::DeleteDocument { delete } => {
            let delete: DocumentDelete = delete.into();
            crud(connection.delete_document(&delete))
        }

        Body::RootSections => root_section(connection, |source| {
            answer(source.sections(), |sections| {
                DriverResponseBody::RootSections { sections }
            })
        }),
        Body::RootSectionItems {
            section_id,
            page_token,
        } => root_section(connection, |source| {
            answer(
                source.list_items(&section_id, page_token.as_deref()),
                |page| DriverResponseBody::RootSectionPage { page },
            )
        }),
        Body::ExecuteRootSectionAction {
            section_id,
            item_id,
            action_id,
        } => root_section(connection, |source| {
            answer(
                source.execute_action(&section_id, &item_id, &action_id),
                |()| DriverResponseBody::RootSectionActionDone,
            )
        }),

        Body::KvScanKeys { request } => key_value(connection, |api| {
            answer(api.scan_keys(&request), |page| {
                DriverResponseBody::KvScanResult { page }
            })
        }),
        Body::KvGetKey { request } => key_value(connection, |api| {
            answer(api.get_key(&request), |result| {
                DriverResponseBody::KvGetResult { result }
            })
        }),
        Body::KvSetKey { request } => key_value(connection, |api| {
            answer(api.set_key(&request), |()| done())
        }),
        Body::KvDeleteKey { request } => key_value(connection, |api| {
            answer(api.delete_key(&request), flag)
        }),
        Body::KvExistsKey { request } => key_value(connection, |api| {
            answer(api.exists_key(&request), flag)
        }),
        Body::KvKeyType { request } => key_value(connection, |api| {
            answer(api.key_type(&request), |key_type| {
                let value =
                    serde_json::to_string(&key_type).unwrap_or_else(|_| "\"String\"".to_string());
                DriverResponseBody::KvStringResult { value }
            })
        }),
        Body::KvKeyTtl { request } => key_value(connection, |api| {
            answer(api.key_ttl(&request), |ttl| {
                let value = serde_json::to_string(&ttl).unwrap_or_else(|_| "null".to_string());
                DriverResponseBody::KvStringResult { value }
            })
        }),
        Body::KvExpireKey { request } => key_value(connection, |api| {
            answer(api.expire_key(&request), flag)
        }),
        Body::KvPersistKey { request } => key_value(connection, |api| {
            answer(api.persist_key(&request), flag)
        }),
        Body::KvRenameKey { request } => key_value(connection, |api| {
            answer(api.rename_key(&request), |()| done())
        }),
        Body::KvBulkGet { request } => key_value(connection, |api| {
            answer(api.bulk_get(&request), |results| {
                DriverResponseBody::KvBulkGetResult { results }
            })
        }),
        Body::KvKeyCount { keyspace } => key_value(connection, |api| {
            answer(api.key_count(keyspace), |count| {
                DriverResponseBody::KvKeyCountResult { count }
            })
        }),
        Body::KvHashSet { request } => key_value(connection, |api| {
            answer(api.hash_set(&request), |()| done())
        }),
        Body::KvHashDelete { request } => key_value(connection, |api| {
            answer(api.hash_delete(&request), flag)
        }),
        Body::KvListSet { request } => key_value(connection, |api| {
            answer(api.list_set(&request), |()| done())
        }),
        Body::KvListPush { request } => key_value(connection, |api| {
            answer(api.list_push(&request), |()| done())
        }),
        Body::KvListRemove { request } => key_value(connection, |api| {
            answer(api.list_remove(&request), flag)
        }),
        Body::KvSetAdd { request } => key_value(connection, |api| {
            answer(api.set_add(&request), flag)
        }),
        Body::KvSetRemove { request } => key_value(connection, |api| {
            answer(api.set_remove(&request), flag)
        }),
        Body::KvZSetAdd { request } => key_value(connection, |api| {
            answer(api.zset_add(&request), flag)
        }),
        Body::KvZSetRemove { request } => key_value(connection, |api| {
            answer(api.zset_remove(&request), flag)
        }),
        Body::KvStreamAdd { request } => key_value(connection, |api| {
            answer(api.stream_add(&request), |value| {
                DriverResponseBody::KvStringResult { value }
            })
        }),
        Body::KvStreamDelete { request } => key_value(connection, |api| {
            answer(api.stream_delete(&request), |value| {
                DriverResponseBody::KvU64Result { value }
            })
        }),

        Body::Hello(_)
        | Body::OpenSession { .. }
        | Body::CloseSession
        | Body::Execute { .. }
        | Body::ExecuteWithHandle { .. }
        | Body::Cancel { .. }
        | Body::CancelActive
        | Body::CleanupAfterCancel => rpc_error(
            DriverRpcErrorCode::Internal,
            "this request is answered by the operator pipeline, not by a connection call",
        ),
    }
}
