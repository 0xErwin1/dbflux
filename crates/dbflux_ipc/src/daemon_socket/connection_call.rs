//! The one mapping from a driver protocol request to the `Connection` call it
//! stands for, and from the call's outcome to the protocol's response.
//!
//! Two processes serve driver requests: the driver host, for the desktop's
//! external drivers, and the daemon's operator tunnel, for a linked machine.
//! They differ in what surrounds the call (the host negotiates a protocol
//! version, the daemon applies a policy), never in which call a request
//! makes, so the mapping lives here and both use it.
//!
//! What a caller may vary is in [`ConnectionCallOptions`]; everything else is
//! the protocol's own answer.

use dbflux_core::{
    CollectionBrowseRequest, CollectionCountRequest, Connection, DbError, DocumentDelete,
    DocumentInsert, DocumentUpdate, KeyValueApi, QueryResult, ReadOnlyEnforcement,
};

use crate::driver_protocol::{
    DriverRequestBody, DriverResponseBody, DriverRpcError, DriverRpcErrorCode, QueryResultDto,
    QueryResultSetsDto,
};
use crate::object_store::call_object_store;
use crate::secret_store::call_secret_store;

/// How a caller wants the mapping applied.
#[derive(Clone, Copy)]
pub struct ConnectionCallOptions {
    /// The read-only enforcement of the calls that carry raw SQL the driver
    /// splices into a query of its own: a browse or count filter and an
    /// explained query. A request never carries it (it is not on the wire);
    /// whoever serves the request decides, and `Required` makes the driver
    /// run the call where the database refuses writes or refuse the call.
    pub read_only: ReadOnlyEnforcement,
    /// Whether a browse answers with every result set
    /// (`BrowseResultSets`) instead of the primary one (`BrowseResult`), as
    /// a peer that negotiated the protocol's result sets expects.
    pub browse_result_sets: bool,
    /// How a driver failure is answered.
    pub error_response: fn(DbError) -> DriverResponseBody,
}

/// A driver failure in the protocol's own shape: the mapping the daemon's
/// tunnel answers with.
pub fn db_error_response(error: &DbError) -> DriverResponseBody {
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

struct Call<'a> {
    options: ConnectionCallOptions,
    connection: &'a dyn Connection,
}

impl Call<'_> {
    /// A driver's result as the response it stands for.
    fn answer<T>(
        &self,
        result: Result<T, DbError>,
        ok: impl FnOnce(T) -> DriverResponseBody,
    ) -> DriverResponseBody {
        match result {
            Ok(value) => ok(value),
            Err(error) => (self.options.error_response)(error),
        }
    }

    fn browsed(&self, result: Result<QueryResult, DbError>) -> DriverResponseBody {
        let result_sets = self.options.browse_result_sets;
        self.answer(result, |result| {
            if result_sets {
                DriverResponseBody::BrowseResultSets {
                    results: QueryResultSetsDto::from(&result),
                }
            } else {
                DriverResponseBody::BrowseResult {
                    result: QueryResultDto::from(&result),
                }
            }
        })
    }

    fn counted(&self, result: Result<u64, DbError>) -> DriverResponseBody {
        self.answer(result, |count| DriverResponseBody::CountResult { count })
    }

    fn crud(&self, result: Result<dbflux_core::CrudResult, DbError>) -> DriverResponseBody {
        self.answer(result, |result| DriverResponseBody::CrudResult {
            result: result.into(),
        })
    }

    fn flag(&self, result: Result<bool, DbError>) -> DriverResponseBody {
        self.answer(result, |value| DriverResponseBody::KvBoolResult { value })
    }

    /// A write that answers no value is answered `true`.
    fn done(&self, result: Result<(), DbError>) -> DriverResponseBody {
        self.answer(result, |()| DriverResponseBody::KvBoolResult {
            value: true,
        })
    }

    fn key_value(
        &self,
        call: impl FnOnce(&dyn KeyValueApi) -> DriverResponseBody,
    ) -> DriverResponseBody {
        match self.connection.key_value_api() {
            Some(api) => call(api),
            None => rpc_error(
                DriverRpcErrorCode::UnsupportedMethod,
                "Driver does not support key-value operations",
            ),
        }
    }

    fn root_section(
        &self,
        call: impl FnOnce(&dyn dbflux_core::RootSectionSource) -> DriverResponseBody,
    ) -> DriverResponseBody {
        match self.connection.root_section_source() {
            Some(source) => call(source),
            None => rpc_error(
                DriverRpcErrorCode::UnsupportedMethod,
                "Driver does not declare root sections",
            ),
        }
    }
}

/// Makes the connection call a request stands for and answers with the
/// protocol's response. Blocking.
///
/// The handshake, the session lifecycle, the statements and the cancels are
/// not calls of this mapping: each caller answers them itself, because what
/// they mean depends on the caller's session, so reaching their arms is a bug
/// and is answered as an internal error instead of a call.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
pub fn call_connection(
    connection: &dyn Connection,
    body: DriverRequestBody,
    options: ConnectionCallOptions,
) -> DriverResponseBody {
    use DriverRequestBody as Body;

    let call = Call {
        options,
        connection,
    };
    match body {
        Body::Ping => call.answer(connection.ping(), |()| DriverResponseBody::Pong),
        Body::Schema => call.answer(connection.schema(), |schema| DriverResponseBody::Schema {
            schema,
        }),
        Body::ListDatabases => call.answer(connection.list_databases(), |databases| {
            DriverResponseBody::Databases { databases }
        }),
        Body::SchemaForDatabase { database } => call
            .answer(connection.schema_for_database(&database), |schema| {
                DriverResponseBody::SchemaForDatabase { schema }
            }),
        Body::TableDetails {
            database,
            schema,
            table,
        } => call.answer(
            connection.table_details(&database, schema.as_deref(), &table),
            |table| DriverResponseBody::TableDetails { table },
        ),
        Body::ViewDetails {
            database,
            schema,
            view,
        } => call.answer(
            connection.view_details(&database, schema.as_deref(), &view),
            |view| DriverResponseBody::ViewDetails { view },
        ),
        Body::SetActiveDatabase { database } => call
            .answer(connection.set_active_database(database.as_deref()), |()| {
                DriverResponseBody::ActiveDatabaseSet
            }),
        Body::ActiveDatabase => DriverResponseBody::ActiveDatabaseResult {
            database: connection.active_database(),
        },
        Body::SchemaTypes { database, schema } => call.answer(
            connection.schema_types(&database, schema.as_deref()),
            |types| DriverResponseBody::SchemaTypes { types },
        ),
        Body::SchemaIndexes { database, schema } => call.answer(
            connection.schema_indexes(&database, schema.as_deref()),
            |indexes| DriverResponseBody::SchemaIndexes { indexes },
        ),
        Body::SchemaForeignKeys { database, schema } => call.answer(
            connection.schema_foreign_keys(&database, schema.as_deref()),
            |foreign_keys| DriverResponseBody::SchemaForeignKeys { foreign_keys },
        ),
        Body::SchemaColumns { database, schema } => call.answer(
            connection.schema_columns(&database, schema.as_deref()),
            |columns| DriverResponseBody::SchemaColumns { columns },
        ),
        Body::PlanSemantic { request } => call
            .answer(connection.plan_semantic_request(&request), |plan| {
                DriverResponseBody::SemanticPlan { plan }
            }),
        Body::CodeGenerators => DriverResponseBody::CodeGeneratorsResult {
            generators: connection.code_generators(),
        },
        Body::GenerateCode {
            generator_id,
            table,
        } => call.answer(connection.generate_code(&generator_id, &table), |code| {
            DriverResponseBody::GenerateCodeResult { code }
        }),

        Body::BrowseTable { mut request } => {
            request.read_only = options.read_only;
            call.browsed(connection.browse_table(&request))
        }
        Body::CountTable { mut request } => {
            request.read_only = options.read_only;
            call.counted(connection.count_table(&request))
        }
        Body::BrowseCollection { request } => {
            let request: CollectionBrowseRequest = request.into();
            call.browsed(connection.browse_collection(&request))
        }
        Body::CountCollection { request } => {
            let request: CollectionCountRequest = request.into();
            call.counted(connection.count_collection(&request))
        }
        Body::Explain { mut request } => {
            request.read_only = options.read_only;
            call.browsed(connection.explain(&request))
        }
        Body::DescribeTable { request } => call.browsed(connection.describe_table(&request)),

        Body::UpdateRow { patch } | Body::UpdateRowV2 { patch } => {
            call.crud(connection.update_row(&patch))
        }
        Body::InsertRow { insert } | Body::InsertRowV2 { insert } => {
            call.crud(connection.insert_row(&insert))
        }
        Body::DeleteRow { delete } => call.crud(connection.delete_row(&delete)),
        Body::UpdateDocument { update } => {
            let update: DocumentUpdate = update.into();
            call.crud(connection.update_document(&update))
        }
        Body::InsertDocument { insert } => {
            let insert: DocumentInsert = insert.into();
            call.crud(connection.insert_document(&insert))
        }
        Body::DeleteDocument { delete } => {
            let delete: DocumentDelete = delete.into();
            call.crud(connection.delete_document(&delete))
        }

        Body::RootSections => call.root_section(|source| {
            call.answer(source.sections(), |sections| {
                DriverResponseBody::RootSections { sections }
            })
        }),
        Body::RootSectionItems {
            section_id,
            page_token,
        } => call.root_section(|source| {
            call.answer(
                source.list_items(&section_id, page_token.as_deref()),
                |page| DriverResponseBody::RootSectionPage { page },
            )
        }),
        Body::ExecuteRootSectionAction {
            section_id,
            item_id,
            action_id,
        } => call.root_section(|source| {
            call.answer(
                source.execute_action(&section_id, &item_id, &action_id),
                |()| DriverResponseBody::RootSectionActionDone,
            )
        }),

        Body::SecretStore(request) => {
            DriverResponseBody::SecretStore(call_secret_store(connection, request))
        }

        Body::ObjectStore(request) => match connection.object_store_api() {
            Some(store) => call.answer(
                call_object_store(store, request),
                DriverResponseBody::ObjectStore,
            ),
            None => rpc_error(
                DriverRpcErrorCode::UnsupportedMethod,
                "Driver does not support object storage",
            ),
        },

        Body::KvScanKeys { request } => call.key_value(|api| {
            call.answer(api.scan_keys(&request), |page| {
                DriverResponseBody::KvScanResult { page }
            })
        }),
        Body::KvGetKey { request } => call.key_value(|api| {
            call.answer(api.get_key(&request), |result| {
                DriverResponseBody::KvGetResult { result }
            })
        }),
        Body::KvSetKey { request } => call.key_value(|api| call.done(api.set_key(&request))),
        Body::KvDeleteKey { request } => call.key_value(|api| call.flag(api.delete_key(&request))),
        Body::KvExistsKey { request } => call.key_value(|api| call.flag(api.exists_key(&request))),
        Body::KvKeyType { request } => call.key_value(|api| {
            call.answer(api.key_type(&request), |key_type| {
                let value =
                    serde_json::to_string(&key_type).unwrap_or_else(|_| "\"String\"".to_string());
                DriverResponseBody::KvStringResult { value }
            })
        }),
        Body::KvKeyTtl { request } => call.key_value(|api| {
            call.answer(api.key_ttl(&request), |ttl| {
                let value = serde_json::to_string(&ttl).unwrap_or_else(|_| "null".to_string());
                DriverResponseBody::KvStringResult { value }
            })
        }),
        Body::KvExpireKey { request } => call.key_value(|api| call.flag(api.expire_key(&request))),
        Body::KvPersistKey { request } => {
            call.key_value(|api| call.flag(api.persist_key(&request)))
        }
        Body::KvRenameKey { request } => call.key_value(|api| call.done(api.rename_key(&request))),
        Body::KvBulkGet { request } => call.key_value(|api| {
            call.answer(api.bulk_get(&request), |results| {
                DriverResponseBody::KvBulkGetResult { results }
            })
        }),
        Body::KvKeyCount { keyspace } => call.key_value(|api| {
            call.answer(api.key_count(keyspace), |count| {
                DriverResponseBody::KvKeyCountResult { count }
            })
        }),
        Body::KvHashSet { request } => call.key_value(|api| call.done(api.hash_set(&request))),
        Body::KvHashDelete { request } => {
            call.key_value(|api| call.flag(api.hash_delete(&request)))
        }
        Body::KvListSet { request } => call.key_value(|api| call.done(api.list_set(&request))),
        Body::KvListPush { request } => call.key_value(|api| call.done(api.list_push(&request))),
        Body::KvListRemove { request } => {
            call.key_value(|api| call.flag(api.list_remove(&request)))
        }
        Body::KvSetAdd { request } => call.key_value(|api| call.flag(api.set_add(&request))),
        Body::KvSetRemove { request } => call.key_value(|api| call.flag(api.set_remove(&request))),
        Body::KvZSetAdd { request } => call.key_value(|api| call.flag(api.zset_add(&request))),
        Body::KvZSetRemove { request } => {
            call.key_value(|api| call.flag(api.zset_remove(&request)))
        }
        Body::KvStreamAdd { request } => call.key_value(|api| {
            call.answer(api.stream_add(&request), |value| {
                DriverResponseBody::KvStringResult { value }
            })
        }),
        Body::KvStreamDelete { request } => call.key_value(|api| {
            call.answer(api.stream_delete(&request), |value| {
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
            "this request is answered by its caller's session, not by a connection call",
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use dbflux_core::{
        DatabaseCategory, DbKind, DefaultSqlDialect, DriverMetadata, DriverMetadataBuilder,
        ExplainRequest, QueryLanguage, QueryRequest, SchemaLoadingStrategy, SchemaSnapshot,
        TableBrowseRequest, TableCountRequest, TableRef,
    };

    use super::*;

    /// A connection that records the enforcement each raw-SQL call arrives
    /// with, and fails the ones a test asks to fail.
    struct Recording {
        metadata: DriverMetadata,
        seen: Mutex<Vec<(&'static str, ReadOnlyEnforcement)>>,
        fail: bool,
    }

    impl Recording {
        fn new(fail: bool) -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .build(),
                seen: Mutex::new(Vec::new()),
                fail,
            }
        }

        fn seen(&self) -> Vec<(&'static str, ReadOnlyEnforcement)> {
            self.seen.lock().expect("lock").clone()
        }

        fn note(&self, call: &'static str, read_only: ReadOnlyEnforcement) {
            self.seen.lock().expect("lock").push((call, read_only));
        }

        #[allow(clippy::result_large_err)]
        fn outcome<T>(&self, value: T) -> Result<T, DbError> {
            if self.fail {
                Err(DbError::Timeout)
            } else {
                Ok(value)
            }
        }
    }

    impl Connection for Recording {
        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }
        fn ping(&self) -> Result<(), DbError> {
            self.outcome(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, _request: &QueryRequest) -> Result<QueryResult, DbError> {
            Ok(QueryResult::empty())
        }
        fn cancel(&self, _handle: &dbflux_core::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }
        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }
        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            SchemaLoadingStrategy::SingleDatabase
        }
        fn kind(&self) -> DbKind {
            DbKind::SQLite
        }
        fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
            &DefaultSqlDialect
        }
        fn browse_table(&self, request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
            self.note("browse_table", request.read_only);
            self.outcome(QueryResult::empty())
        }
        fn count_table(&self, request: &TableCountRequest) -> Result<u64, DbError> {
            self.note("count_table", request.read_only);
            self.outcome(7)
        }
        fn explain(&self, request: &ExplainRequest) -> Result<QueryResult, DbError> {
            self.note("explain", request.read_only);
            self.outcome(QueryResult::empty())
        }
    }

    fn options(read_only: ReadOnlyEnforcement, browse_result_sets: bool) -> ConnectionCallOptions {
        ConnectionCallOptions {
            read_only,
            browse_result_sets,
            error_response: |error| db_error_response(&error),
        }
    }

    fn raw_reads() -> [DriverRequestBody; 3] {
        let table = TableRef::new("orders");
        [
            DriverRequestBody::BrowseTable {
                request: TableBrowseRequest::new(table.clone()).with_filter("x > 0"),
            },
            DriverRequestBody::CountTable {
                request: TableCountRequest::new(table.clone()).with_filter("x > 0"),
            },
            DriverRequestBody::Explain {
                request: ExplainRequest::new(table).with_query("SELECT 1"),
            },
        ]
    }

    #[test]
    fn the_enforcement_of_the_options_reaches_every_raw_sql_call() {
        for enforcement in [ReadOnlyEnforcement::None, ReadOnlyEnforcement::Required] {
            let connection = Recording::new(false);

            for body in raw_reads() {
                call_connection(&connection, body, options(enforcement, true));
            }

            assert_eq!(
                connection.seen(),
                vec![
                    ("browse_table", enforcement),
                    ("count_table", enforcement),
                    ("explain", enforcement),
                ]
            );
        }
    }

    #[test]
    fn a_browse_answers_every_result_set_or_the_primary_one_as_the_options_say() {
        let connection = Recording::new(false);
        let [browse, ..] = raw_reads();

        let sets = call_connection(
            &connection,
            browse.clone(),
            options(ReadOnlyEnforcement::None, true),
        );
        let primary = call_connection(
            &connection,
            browse,
            options(ReadOnlyEnforcement::None, false),
        );

        assert!(matches!(sets, DriverResponseBody::BrowseResultSets { .. }));
        assert!(matches!(primary, DriverResponseBody::BrowseResult { .. }));
    }

    #[test]
    fn a_count_answers_the_number_of_rows() {
        let connection = Recording::new(false);
        let [_, count, _] = raw_reads();

        let answer = call_connection(&connection, count, options(ReadOnlyEnforcement::None, true));

        assert!(matches!(
            answer,
            DriverResponseBody::CountResult { count: 7 }
        ));
    }

    #[test]
    fn a_driver_failure_is_answered_in_the_shape_the_options_choose() {
        let connection = Recording::new(true);

        let answer = call_connection(
            &connection,
            DriverRequestBody::Ping,
            ConnectionCallOptions {
                read_only: ReadOnlyEnforcement::None,
                browse_result_sets: true,
                error_response: |_| {
                    rpc_error(DriverRpcErrorCode::Internal, "the caller's own mapping")
                },
            },
        );

        let DriverResponseBody::Error(error) = answer else {
            panic!("not an error: {answer:?}");
        };
        assert_eq!(error.code, DriverRpcErrorCode::Internal);
        assert_eq!(error.message, "the caller's own mapping");
    }

    #[test]
    fn the_daemons_failure_mapping_names_a_cancel_and_a_timeout() {
        let DriverResponseBody::Error(cancelled) = db_error_response(&DbError::Cancelled) else {
            panic!("not an error");
        };
        let DriverResponseBody::Error(timeout) = db_error_response(&DbError::Timeout) else {
            panic!("not an error");
        };

        assert_eq!(cancelled.code, DriverRpcErrorCode::Cancelled);
        assert!(!cancelled.retriable);
        assert_eq!(timeout.code, DriverRpcErrorCode::Timeout);
        assert!(timeout.retriable);
    }

    #[test]
    fn what_a_session_answers_itself_is_not_a_connection_call() {
        let connection = Recording::new(false);

        for body in [
            DriverRequestBody::CloseSession,
            DriverRequestBody::CancelActive,
            DriverRequestBody::CleanupAfterCancel,
        ] {
            let answer =
                call_connection(&connection, body, options(ReadOnlyEnforcement::None, true));

            let DriverResponseBody::Error(error) = answer else {
                panic!("not an error: {answer:?}");
            };
            assert_eq!(error.code, DriverRpcErrorCode::Internal);
        }
        assert!(connection.seen().is_empty());
    }

    #[test]
    fn a_driver_without_root_sections_answers_unsupported() {
        let connection = Recording::new(false);

        let answer = call_connection(
            &connection,
            DriverRequestBody::RootSections,
            options(ReadOnlyEnforcement::None, true),
        );

        let DriverResponseBody::Error(error) = answer else {
            panic!("not an error: {answer:?}");
        };
        assert_eq!(error.code, DriverRpcErrorCode::UnsupportedMethod);
        assert_eq!(error.message, "Driver does not declare root sections");
    }
}
