use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{Connection, DbError, ReadOnlyEnforcement};
use dbflux_ipc::ProtocolVersion;
use dbflux_ipc::driver_protocol::{
    DriverRequestBody, DriverResponseBody, DriverRpcErrorCode, QueryResultDto, QueryResultSetsDto,
    protocol_carries_object_content, protocol_carries_object_store,
    protocol_carries_request_row_limit, protocol_carries_result_sets,
    protocol_carries_root_sections, protocol_carries_secret_store,
};
use dbflux_ipc::{ConnectionCallOptions, ObjectTransfers, call_connection};
use uuid::Uuid;

/// Manages active sessions, each backed by a real `Connection`.
pub(crate) struct SessionManager {
    /// Shared with the threads of a transfer that reads or writes through one.
    sessions: HashMap<Uuid, Arc<dyn Connection>>,
    transfers: Arc<ObjectTransfers>,
}

impl SessionManager {
    pub(crate) fn new(transfers: Arc<ObjectTransfers>) -> Self {
        Self {
            sessions: HashMap::new(),
            transfers,
        }
    }

    pub(crate) fn insert(&mut self, id: Uuid, connection: Box<dyn Connection>) {
        self.sessions.insert(id, Arc::from(connection));
        self.transfers.open_owner(&id.to_string());
    }

    pub(crate) fn remove(&mut self, id: &Uuid) -> Option<Arc<dyn Connection>> {
        let connection = self.sessions.remove(id);
        if connection.is_some() {
            self.transfers.close_owner(&id.to_string());
        }
        connection
    }

    pub(crate) fn get(&self, id: &Uuid) -> Option<&Arc<dyn Connection>> {
        self.sessions.get(id)
    }

    pub(crate) fn close_all(&mut self) {
        for (_, conn) in self.sessions.drain() {
            if let Err(e) = close(conn) {
                log::warn!("Error closing session: {e}");
            }
        }
    }
}

/// Closes a session's connection. One a transfer still writes through closes
/// when that ends and drops it.
#[allow(clippy::result_large_err)]
pub(crate) fn close(mut conn: Arc<dyn Connection>) -> Result<(), DbError> {
    Arc::get_mut(&mut conn).map_or(Ok(()), Connection::close)
}

/// Maps a `DriverRequestBody` to the appropriate `Connection` method call
/// and returns the corresponding `DriverResponseBody`.
///
/// `Hello` and `OpenSession` are handled by the caller (main loop) since they
/// don't operate on an existing session. The statements, the cancels and the
/// version gates of this session are answered here; every other request is
/// the one mapping `dbflux_ipc::call_connection` shares with the daemon's
/// operator tunnel. `negotiated_version` is the version the connection
/// settled on in `Hello`.
#[allow(clippy::result_large_err)]
/// [`dispatch`] for a request of the session `session_id`: object content is
/// served by the session's transfers, which outlive one request.
pub(crate) fn serve(
    transfers: &Arc<ObjectTransfers>,
    session_id: Uuid,
    conn: &Arc<dyn Connection>,
    negotiated_version: ProtocolVersion,
    body: DriverRequestBody,
) -> DriverResponseBody {
    match body {
        DriverRequestBody::ObjectStore(request) if request.is_content() => {
            if !protocol_carries_object_content(negotiated_version) {
                return rpc_error(
                    DriverRpcErrorCode::VersionMismatch,
                    "object content requests require driver RPC protocol 1.12 or newer",
                );
            }
            // The daemon or the desktop on the other end keeps the audit.
            let handled =
                transfers.handle(&session_id.to_string(), conn, request, Box::new(|_| None));
            match handled {
                Ok(handled) => DriverResponseBody::ObjectStore(handled.response),
                Err(failure) => db_error_to_response(failure.error),
            }
        }
        body => {
            let _held = match &body {
                DriverRequestBody::ObjectStore(request) => match transfers.reserve(request) {
                    Ok(reservation) => reservation,
                    Err(error) => return db_error_to_response(error),
                },
                _ => None,
            };
            dispatch(conn.as_ref(), negotiated_version, body)
        }
    }
}

#[allow(clippy::result_large_err)]
pub(crate) fn dispatch(
    conn: &dyn Connection,
    negotiated_version: ProtocolVersion,
    body: DriverRequestBody,
) -> DriverResponseBody {
    let reports_truncation = protocol_carries_request_row_limit(negotiated_version);
    let carries_result_sets = protocol_carries_result_sets(negotiated_version);
    // An older session never sends these requests, so one arriving on it is
    // refused before the driver is reached.
    if let Some(needed) = unnegotiated(negotiated_version, &body) {
        return rpc_error(DriverRpcErrorCode::VersionMismatch, needed);
    }
    match body {
        DriverRequestBody::Execute { request } => {
            let req = request.into();
            if let Err(error) = reject_protected_query(&req, conn, reports_truncation) {
                return db_error_to_response(error);
            }
            match conn.execute(&req) {
                Ok(result) if carries_result_sets => DriverResponseBody::ExecuteResultSets {
                    results: QueryResultSetsDto::from(&result),
                },
                Ok(result) if reports_truncation => {
                    DriverResponseBody::ExecuteResultWithTruncation {
                        result: QueryResultDto::from(&result),
                        rows_truncated: result.rows_truncated(),
                    }
                }
                Ok(result) => DriverResponseBody::ExecuteResult {
                    result: QueryResultDto::from(&result),
                },
                Err(e) => db_error_to_response(e),
            }
        }

        DriverRequestBody::ExecuteWithHandle { request } => {
            let req = request.into();
            if let Err(error) = reject_protected_query(&req, conn, reports_truncation) {
                return db_error_to_response(error);
            }
            match conn.execute_with_handle(&req) {
                Ok((handle, result)) if carries_result_sets => {
                    DriverResponseBody::ExecuteWithHandleResultSets {
                        handle_id: handle.id,
                        results: QueryResultSetsDto::from(&result),
                    }
                }
                Ok((handle, result)) if reports_truncation => {
                    DriverResponseBody::ExecuteWithHandleResultWithTruncation {
                        handle_id: handle.id,
                        result: QueryResultDto::from(&result),
                        rows_truncated: result.rows_truncated(),
                    }
                }
                Ok((handle, result)) => DriverResponseBody::ExecuteWithHandleResult {
                    handle_id: handle.id,
                    result: QueryResultDto::from(&result),
                },
                Err(e) => db_error_to_response(e),
            }
        }

        DriverRequestBody::Cancel { handle_id } => {
            let handle = dbflux_core::QueryHandle { id: handle_id };
            match conn.cancel(&handle) {
                Ok(()) => DriverResponseBody::Cancelled,
                Err(e) => db_error_to_response(e),
            }
        }

        DriverRequestBody::CancelActive => match conn.cancel_active() {
            Ok(()) => DriverResponseBody::Cancelled,
            Err(e) => db_error_to_response(e),
        },

        DriverRequestBody::CleanupAfterCancel => match conn.cleanup_after_cancel() {
            Ok(()) => DriverResponseBody::CleanupComplete,
            Err(e) => db_error_to_response(e),
        },

        // Hello/OpenSession/CloseSession are handled by the main loop, not here.
        DriverRequestBody::Hello(_)
        | DriverRequestBody::OpenSession { .. }
        | DriverRequestBody::CloseSession => rpc_error(
            DriverRpcErrorCode::InvalidRequest,
            "Request type handled at session level, not dispatch level",
        ),

        body => call_connection(
            conn,
            body,
            ConnectionCallOptions {
                // The host serves the desktop's own drivers: nothing in the
                // request asks for more than the driver does by default.
                read_only: ReadOnlyEnforcement::None,
                browse_result_sets: carries_result_sets,
                error_response: db_error_to_response,
            },
        ),
    }
}

/// What a request needs that the session did not negotiate.
fn unnegotiated(version: ProtocolVersion, body: &DriverRequestBody) -> Option<&'static str> {
    match body {
        DriverRequestBody::RootSections
        | DriverRequestBody::RootSectionItems { .. }
        | DriverRequestBody::ExecuteRootSectionAction { .. }
            if !protocol_carries_root_sections(version) =>
        {
            Some("root section requests require driver RPC protocol 1.9 or newer")
        }
        DriverRequestBody::ObjectStore(_) if !protocol_carries_object_store(version) => {
            Some("object storage requests require driver RPC protocol 1.11 or newer")
        }
        DriverRequestBody::SecretStore(_) if !protocol_carries_secret_store(version) => {
            Some("secret store requests require driver RPC protocol 1.13 or newer")
        }
        _ => None,
    }
}

/// Refuses what the wrapped driver cannot be shown to enforce before it runs.
/// A row limit passes only on a session that reports truncation back (v1.6+)
/// and only to a driver whose metadata declares `REQUEST_ROW_LIMIT`.
#[allow(clippy::result_large_err)]
fn reject_protected_query(
    request: &dbflux_core::QueryRequest,
    conn: &dyn Connection,
    reports_truncation: bool,
) -> Result<(), DbError> {
    let limit_enforced = reports_truncation
        && conn
            .metadata()
            .supports(dbflux_core::DriverCapabilities::REQUEST_ROW_LIMIT);

    if (request.limit.is_some() && !limit_enforced) || request.statement_timeout.is_some() {
        return Err(DbError::NotSupported(
            "IPC drivers cannot certify query limit or statement timeout enforcement".into(),
        ));
    }
    Ok(())
}

fn db_error_to_response(err: DbError) -> DriverResponseBody {
    let (code, retriable) = match &err {
        DbError::Timeout => (DriverRpcErrorCode::Timeout, true),
        DbError::NotSupported(_) => (DriverRpcErrorCode::UnsupportedMethod, false),
        DbError::ConnectionFailed(_) => (DriverRpcErrorCode::Transport, true),
        _ => (DriverRpcErrorCode::Driver, false),
    };

    DriverResponseBody::Error(dbflux_ipc::driver_protocol::DriverRpcError {
        code,
        message: err.to_string(),
        retriable,
    })
}

fn rpc_error(code: DriverRpcErrorCode, message: &str) -> DriverResponseBody {
    DriverResponseBody::Error(dbflux_ipc::driver_protocol::DriverRpcError {
        code,
        message: message.to_string(),
        retriable: false,
    })
}

#[cfg(test)]
mod tests {
    use super::{DriverRpcErrorCode, dispatch, serve};
    use dbflux_core::{
        Connection, DatabaseCategory, DbError, DbKind, DefaultSqlDialect, DriverMetadataBuilder,
        QueryLanguage, QueryRequest, QueryResult, SchemaLoadingStrategy, SchemaSnapshot,
        SemanticPlan, SemanticPlanKind, SemanticRequest, TableBrowseRequest, TableRef,
    };
    use dbflux_ipc::driver_protocol::{DriverRequestBody, DriverResponseBody};
    use dbflux_ipc::{
        DRIVER_RPC_V1_5, DRIVER_RPC_V1_6, DRIVER_RPC_V1_7, DRIVER_RPC_V1_8, DRIVER_RPC_V1_9,
        DRIVER_RPC_VERSION,
    };
    use dbflux_ipc::{ObjectTransfers, TransferLimits};
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    struct SemanticPlanConnection {
        metadata: dbflux_core::DriverMetadata,
        plan: SemanticPlan,
    }

    impl SemanticPlanConnection {
        fn new(plan: SemanticPlan) -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .build(),
                plan,
            }
        }
    }

    impl Connection for SemanticPlanConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
            Err(DbError::NotSupported("execute not used in test".into()))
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

        fn plan_semantic_request(
            &self,
            _request: &SemanticRequest,
        ) -> Result<SemanticPlan, DbError> {
            Ok(self.plan.clone())
        }
    }

    struct UnsupportedSemanticPlanConnection {
        metadata: dbflux_core::DriverMetadata,
    }

    impl UnsupportedSemanticPlanConnection {
        fn new() -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .build(),
            }
        }
    }

    impl Connection for UnsupportedSemanticPlanConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
            Err(DbError::NotSupported("execute not used in test".into()))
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

        fn plan_semantic_request(
            &self,
            _request: &SemanticRequest,
        ) -> Result<SemanticPlan, DbError> {
            Err(DbError::NotSupported(
                "semantic planning is intentionally unsupported".into(),
            ))
        }
    }

    struct CountingConnection {
        metadata: dbflux_core::DriverMetadata,
        executes: Arc<AtomicUsize>,
        handles: Arc<AtomicUsize>,
    }

    impl Connection for CountingConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }
        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
            self.executes.fetch_add(1, Ordering::SeqCst);
            Ok(QueryResult::empty())
        }
        fn execute_with_handle(
            &self,
            _req: &QueryRequest,
        ) -> Result<(dbflux_core::QueryHandle, QueryResult), DbError> {
            self.handles.fetch_add(1, Ordering::SeqCst);
            Ok((
                dbflux_core::QueryHandle {
                    id: uuid::Uuid::nil(),
                },
                QueryResult::empty(),
            ))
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
    }

    #[test]
    fn protected_host_calls_do_not_reach_driver() {
        let executes = Arc::new(AtomicUsize::new(0));
        let handles = Arc::new(AtomicUsize::new(0));
        let connection = CountingConnection {
            metadata: DriverMetadataBuilder::new(
                "test",
                "Test",
                DatabaseCategory::Relational,
                QueryLanguage::Sql,
            )
            .build(),
            executes: executes.clone(),
            handles: handles.clone(),
        };
        for mut request in [
            QueryRequest::new("SELECT 1").with_limit(0),
            QueryRequest::new("SELECT 1"),
        ] {
            if request.limit.is_none() {
                request.statement_timeout = Some(Duration::ZERO);
            }
            for body in [
                DriverRequestBody::Execute {
                    request: (&request).into(),
                },
                DriverRequestBody::ExecuteWithHandle {
                    request: (&request).into(),
                },
            ] {
                match dispatch(&connection, DRIVER_RPC_V1_5, body) {
                    DriverResponseBody::Error(error) => {
                        assert_eq!(error.code, DriverRpcErrorCode::UnsupportedMethod);
                        assert!(!error.retriable);
                        assert!(error.message.contains("cannot certify"));
                    }
                    other => panic!("expected protected request rejection, got {other:?}"),
                }
            }
        }
        assert_eq!(executes.load(Ordering::SeqCst), 0);
        assert_eq!(handles.load(Ordering::SeqCst), 0);
        assert!(matches!(
            dispatch(
                &connection,
                DRIVER_RPC_V1_5,
                DriverRequestBody::Execute {
                    request: (&QueryRequest::new("SELECT 1")).into()
                }
            ),
            DriverResponseBody::ExecuteResult { .. }
        ));
        assert!(matches!(
            dispatch(
                &connection,
                DRIVER_RPC_V1_5,
                DriverRequestBody::ExecuteWithHandle {
                    request: (&QueryRequest::new("SELECT 1")).into()
                }
            ),
            DriverResponseBody::ExecuteWithHandleResult { .. }
        ));
        assert_eq!(executes.load(Ordering::SeqCst), 1);
        assert_eq!(handles.load(Ordering::SeqCst), 1);
    }

    /// Driver that declares `REQUEST_ROW_LIMIT`, records every limit it
    /// receives, and marks its result truncated whenever a limit was set.
    struct LimitingConnection {
        metadata: dbflux_core::DriverMetadata,
        received_limits: Arc<Mutex<Vec<Option<u32>>>>,
    }

    impl LimitingConnection {
        fn new(capabilities: dbflux_core::DriverCapabilities) -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .capabilities(capabilities)
                .build(),
                received_limits: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn run(&self, request: &QueryRequest) -> QueryResult {
            self.received_limits
                .lock()
                .expect("limits lock")
                .push(request.limit);
            let mut result = QueryResult::empty();
            result.set_rows_truncated(request.limit.is_some());
            result
        }

        fn received_limits(&self) -> Vec<Option<u32>> {
            self.received_limits.lock().expect("limits lock").clone()
        }
    }

    impl Connection for LimitingConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }
        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
            Ok(self.run(req))
        }
        fn execute_with_handle(
            &self,
            req: &QueryRequest,
        ) -> Result<(dbflux_core::QueryHandle, QueryResult), DbError> {
            Ok((
                dbflux_core::QueryHandle {
                    id: uuid::Uuid::nil(),
                },
                self.run(req),
            ))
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
    }

    /// Answers every query, execute and browse call with three result sets,
    /// the first and last of them truncated.
    struct MultiSetConnection {
        metadata: dbflux_core::DriverMetadata,
    }

    impl MultiSetConnection {
        fn new() -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .build(),
            }
        }

        fn result_sets() -> QueryResult {
            let labelled = |label: &str, truncated: bool| {
                let mut result = QueryResult::text(label.to_string(), Duration::from_millis(1));
                result.set_rows_truncated(truncated);
                result
            };
            let mut primary = labelled("primary", true);
            primary.push_additional_result(labelled("second", false));
            primary.push_additional_result(labelled("third", true));
            primary
        }
    }

    impl Connection for MultiSetConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }
        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
            Ok(Self::result_sets())
        }
        fn execute_with_handle(
            &self,
            _req: &QueryRequest,
        ) -> Result<(dbflux_core::QueryHandle, QueryResult), DbError> {
            Ok((
                dbflux_core::QueryHandle {
                    id: uuid::Uuid::nil(),
                },
                Self::result_sets(),
            ))
        }
        fn browse_table(&self, _request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
            Ok(Self::result_sets())
        }
        fn browse_collection(
            &self,
            _request: &dbflux_core::CollectionBrowseRequest,
        ) -> Result<QueryResult, DbError> {
            Ok(Self::result_sets())
        }
        fn explain(&self, _request: &dbflux_core::ExplainRequest) -> Result<QueryResult, DbError> {
            Ok(Self::result_sets())
        }
        fn describe_table(
            &self,
            _request: &dbflux_core::DescribeRequest,
        ) -> Result<QueryResult, DbError> {
            Ok(Self::result_sets())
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
    }

    /// Every request whose answer carries a `QueryResult`.
    fn result_set_bodies() -> Vec<DriverRequestBody> {
        let table = TableRef::new("events");
        let mut bodies = execute_bodies(&QueryRequest::new("SELECT 1; SELECT 2")).to_vec();
        bodies.extend([
            DriverRequestBody::BrowseTable {
                request: TableBrowseRequest::new(table.clone()),
            },
            DriverRequestBody::BrowseCollection {
                request: dbflux_core::CollectionBrowseRequest::new(
                    dbflux_core::CollectionRef::new("app", "events"),
                )
                .into(),
            },
            DriverRequestBody::Explain {
                request: dbflux_core::ExplainRequest::new(table.clone()),
            },
            DriverRequestBody::DescribeTable {
                request: dbflux_core::DescribeRequest::new(table),
            },
        ]);
        bodies
    }

    #[test]
    fn v1_7_host_sends_every_result_set_with_its_truncation_flag() {
        let connection = MultiSetConnection::new();

        for body in result_set_bodies() {
            let results = match dispatch(&connection, DRIVER_RPC_V1_7, body) {
                DriverResponseBody::ExecuteResultSets { results }
                | DriverResponseBody::BrowseResultSets { results } => results,
                DriverResponseBody::ExecuteWithHandleResultSets { handle_id, results } => {
                    assert_eq!(handle_id, uuid::Uuid::nil());
                    results
                }
                other => panic!("expected a result-sets response, got {other:?}"),
            };
            let restored = QueryResult::from(results);
            let sets: Vec<(Option<&str>, bool)> = restored
                .iter_result_sets()
                .map(|set| (set.text_body.as_deref(), set.rows_truncated()))
                .collect();
            assert_eq!(
                sets,
                vec![
                    (Some("primary"), true),
                    (Some("second"), false),
                    (Some("third"), true),
                ]
            );
        }
    }

    #[test]
    fn v1_6_host_keeps_the_v1_6_responses_for_a_v1_6_peer() {
        let connection = MultiSetConnection::new();

        let responses: Vec<DriverResponseBody> = result_set_bodies()
            .into_iter()
            .map(|body| dispatch(&connection, DRIVER_RPC_V1_6, body))
            .collect();

        match &responses[..] {
            [
                DriverResponseBody::ExecuteResultWithTruncation {
                    result: execute,
                    rows_truncated: true,
                },
                DriverResponseBody::ExecuteWithHandleResultWithTruncation {
                    result: execute_with_handle,
                    rows_truncated: true,
                    ..
                },
                DriverResponseBody::BrowseResult {
                    result: browse_table,
                },
                DriverResponseBody::BrowseResult {
                    result: browse_collection,
                },
                DriverResponseBody::BrowseResult { result: explain },
                DriverResponseBody::BrowseResult { result: describe },
            ] => {
                for result in [
                    execute,
                    execute_with_handle,
                    browse_table,
                    browse_collection,
                    explain,
                    describe,
                ] {
                    assert_eq!(result.text_body.as_deref(), Some("primary"));
                }
            }
            other => panic!("expected the v1.6 responses, got {other:?}"),
        }
    }

    fn execute_bodies(request: &QueryRequest) -> [DriverRequestBody; 2] {
        [
            DriverRequestBody::Execute {
                request: request.into(),
            },
            DriverRequestBody::ExecuteWithHandle {
                request: request.into(),
            },
        ]
    }

    fn assert_refused(response: DriverResponseBody) {
        match response {
            DriverResponseBody::Error(error) => {
                assert_eq!(error.code, DriverRpcErrorCode::UnsupportedMethod);
                assert!(!error.retriable);
                assert!(error.message.contains("cannot certify"));
            }
            other => panic!("expected protected request rejection, got {other:?}"),
        }
    }

    #[test]
    fn v1_6_host_forwards_limit_to_a_declaring_driver_and_reports_truncation() {
        let connection =
            LimitingConnection::new(dbflux_core::DriverCapabilities::REQUEST_ROW_LIMIT);

        let [execute, execute_with_handle] =
            execute_bodies(&QueryRequest::new("SELECT 1").with_limit(3));
        match dispatch(&connection, DRIVER_RPC_V1_6, execute) {
            DriverResponseBody::ExecuteResultWithTruncation { rows_truncated, .. } => {
                assert!(rows_truncated);
            }
            other => panic!("expected a truncation-carrying result, got {other:?}"),
        }
        match dispatch(&connection, DRIVER_RPC_V1_6, execute_with_handle) {
            DriverResponseBody::ExecuteWithHandleResultWithTruncation {
                rows_truncated, ..
            } => {
                assert!(rows_truncated);
            }
            other => panic!("expected a truncation-carrying result, got {other:?}"),
        }

        let [execute, _] = execute_bodies(&QueryRequest::new("SELECT 1"));
        match dispatch(&connection, DRIVER_RPC_V1_6, execute) {
            DriverResponseBody::ExecuteResultWithTruncation { rows_truncated, .. } => {
                assert!(!rows_truncated);
            }
            other => panic!("expected a truncation-carrying result, got {other:?}"),
        }

        assert_eq!(connection.received_limits(), vec![Some(3), Some(3), None]);
    }

    #[test]
    fn v1_6_host_still_refuses_statement_timeout() {
        let connection =
            LimitingConnection::new(dbflux_core::DriverCapabilities::REQUEST_ROW_LIMIT);
        let mut request = QueryRequest::new("SELECT 1").with_limit(3);
        request.statement_timeout = Some(Duration::ZERO);

        for body in execute_bodies(&request) {
            assert_refused(dispatch(&connection, DRIVER_RPC_V1_6, body));
        }
        assert!(connection.received_limits().is_empty());
    }

    #[test]
    fn v1_6_host_refuses_limit_for_a_driver_that_does_not_declare_it() {
        let connection = LimitingConnection::new(dbflux_core::DriverCapabilities::empty());

        for body in execute_bodies(&QueryRequest::new("SELECT 1").with_limit(3)) {
            assert_refused(dispatch(&connection, DRIVER_RPC_V1_6, body));
        }
        assert!(connection.received_limits().is_empty());
    }

    #[test]
    fn v1_5_host_refuses_limit_even_for_a_declaring_driver() {
        let connection =
            LimitingConnection::new(dbflux_core::DriverCapabilities::REQUEST_ROW_LIMIT);

        for body in execute_bodies(&QueryRequest::new("SELECT 1").with_limit(3)) {
            assert_refused(dispatch(&connection, DRIVER_RPC_V1_5, body));
        }
        assert!(connection.received_limits().is_empty());

        // A 1.5 peer cannot decode the 1.6 variants, so it keeps the old ones.
        let [execute, execute_with_handle] = execute_bodies(&QueryRequest::new("SELECT 1"));
        assert!(matches!(
            dispatch(&connection, DRIVER_RPC_V1_5, execute),
            DriverResponseBody::ExecuteResult { .. }
        ));
        assert!(matches!(
            dispatch(&connection, DRIVER_RPC_V1_5, execute_with_handle),
            DriverResponseBody::ExecuteWithHandleResult { .. }
        ));
    }

    #[test]
    fn dispatch_returns_semantic_plan_response() {
        let plan = SemanticPlan::single_query(
            SemanticPlanKind::Query,
            dbflux_core::PlannedQuery::new(QueryLanguage::Sql, "SELECT 1"),
        );
        let connection = SemanticPlanConnection::new(plan.clone());

        let response = dispatch(
            &connection,
            DRIVER_RPC_VERSION,
            DriverRequestBody::PlanSemantic {
                request: SemanticRequest::TableBrowse(TableBrowseRequest::new(TableRef::new(
                    "users",
                ))),
            },
        );

        match response {
            DriverResponseBody::SemanticPlan { plan: actual } => assert_eq!(actual, plan),
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[test]
    fn dispatch_maps_unsupported_semantic_plans_to_rpc_error() {
        let connection = UnsupportedSemanticPlanConnection::new();

        let response = dispatch(
            &connection,
            DRIVER_RPC_VERSION,
            DriverRequestBody::PlanSemantic {
                request: SemanticRequest::TableBrowse(TableBrowseRequest::new(TableRef::new(
                    "users",
                ))),
            },
        );

        match response {
            DriverResponseBody::Error(error) => {
                assert_eq!(
                    error.code,
                    dbflux_ipc::driver_protocol::DriverRpcErrorCode::UnsupportedMethod
                );
                assert!(error.message.contains("intentionally unsupported"));
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    /// Driver that declares one root section, serves pages keyed by token and
    /// records every action it runs.
    struct RootSectionConnection {
        metadata: dbflux_core::DriverMetadata,
        actions: Mutex<Vec<(String, String, String)>>,
        listed_tokens: Mutex<Vec<Option<String>>>,
        fail_sections: bool,
    }

    impl RootSectionConnection {
        fn new() -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::ObjectStorage,
                    QueryLanguage::Sql,
                )
                .capabilities(dbflux_core::DriverCapabilities::ROOT_SECTIONS)
                .build(),
                actions: Mutex::new(Vec::new()),
                listed_tokens: Mutex::new(Vec::new()),
                fail_sections: false,
            }
        }

        fn section() -> dbflux_core::RootSectionDef {
            dbflux_core::RootSectionDef {
                id: "buckets".into(),
                label: dbflux_core::LocalizedText::plain("Buckets"),
                counted_label_key: None,
                empty_label: dbflux_core::LocalizedText::plain("No buckets"),
                presentation: None,
                item_presentation: dbflux_core::RootItemPresentation::ObjectBrowser,
                opens_on_profile_activation: false,
                item_actions: Vec::new(),
            }
        }
    }

    impl dbflux_core::RootSectionSource for RootSectionConnection {
        fn sections(&self) -> Result<Vec<dbflux_core::RootSectionDef>, DbError> {
            if self.fail_sections {
                return Err(DbError::query_failed("catalog unavailable"));
            }
            Ok(vec![Self::section()])
        }

        fn list_items(
            &self,
            section_id: &str,
            page_token: Option<&str>,
        ) -> Result<dbflux_core::RootSectionPage, DbError> {
            if section_id != "buckets" {
                return Err(DbError::object_not_found(section_id));
            }
            self.listed_tokens
                .lock()
                .map_err(|_| DbError::QueryFailed("tokens lock poisoned".into()))?
                .push(page_token.map(str::to_string));
            Ok(dbflux_core::RootSectionPage {
                items: vec![dbflux_core::RootSectionItem {
                    id: "logs".into(),
                    label: "logs".into(),
                }],
                next_page_token: None,
            })
        }

        fn execute_action(
            &self,
            section_id: &str,
            item_id: &str,
            action_id: &str,
        ) -> Result<(), DbError> {
            self.actions
                .lock()
                .map_err(|_| DbError::QueryFailed("actions lock poisoned".into()))?
                .push((section_id.into(), item_id.into(), action_id.into()));
            Ok(())
        }
    }

    impl Connection for RootSectionConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }
        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
            Ok(QueryResult::empty())
        }
        fn execute_with_handle(
            &self,
            _req: &QueryRequest,
        ) -> Result<(dbflux_core::QueryHandle, QueryResult), DbError> {
            Err(DbError::NotSupported("not used in test".into()))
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
        fn root_section_source(&self) -> Option<&dyn dbflux_core::RootSectionSource> {
            Some(self)
        }
    }

    /// Driver that records the expression carried by every row write.
    struct RowWriteConnection {
        metadata: dbflux_core::DriverMetadata,
        expressions: Mutex<Vec<Option<String>>>,
    }

    impl RowWriteConnection {
        fn new() -> Self {
            Self {
                metadata: DriverMetadataBuilder::new(
                    "test",
                    "Test",
                    DatabaseCategory::Relational,
                    QueryLanguage::Sql,
                )
                .build(),
                expressions: Mutex::new(Vec::new()),
            }
        }

        #[allow(clippy::result_large_err)]
        fn record(&self, expression: Option<String>) -> Result<dbflux_core::CrudResult, DbError> {
            self.expressions
                .lock()
                .map_err(|_| DbError::QueryFailed("expressions lock poisoned".into()))?
                .push(expression);
            Ok(dbflux_core::CrudResult::new(1, None))
        }
    }

    impl Connection for RowWriteConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }
        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, _req: &QueryRequest) -> Result<QueryResult, DbError> {
            Ok(QueryResult::empty())
        }
        fn execute_with_handle(
            &self,
            _req: &QueryRequest,
        ) -> Result<(dbflux_core::QueryHandle, QueryResult), DbError> {
            Err(DbError::NotSupported("not used in test".into()))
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
        fn insert_row(
            &self,
            insert: &dbflux_core::RowInsert,
        ) -> Result<dbflux_core::CrudResult, DbError> {
            self.record(insert.assignments[0].expression.clone())
        }
        fn update_row(
            &self,
            patch: &dbflux_core::RowPatch,
        ) -> Result<dbflux_core::CrudResult, DbError> {
            self.record(patch.changes[0].expression.clone())
        }
    }

    #[test]
    fn host_serves_old_and_v2_row_writes_with_their_expressions() {
        use dbflux_core::{ColumnAssignment, RowIdentity, RowInsert, RowPatch, Value};

        let connection = RowWriteConnection::new();
        let identity = || RowIdentity::composite(vec!["id".into()], vec![Value::Int(1)]);
        let bodies = [
            DriverRequestBody::InsertRow {
                insert: RowInsert::with_typed_assignments(
                    "t".into(),
                    None,
                    vec![ColumnAssignment::new("name", Value::Text("Ada".into()))],
                ),
            },
            DriverRequestBody::UpdateRow {
                patch: RowPatch::with_typed_changes(
                    identity(),
                    "t".into(),
                    None,
                    vec![ColumnAssignment::new("name", Value::Text("Ada".into()))],
                ),
            },
            DriverRequestBody::InsertRowV2 {
                insert: RowInsert::with_typed_assignments(
                    "t".into(),
                    None,
                    vec![ColumnAssignment::expression("id", "gen_random_uuid()")],
                ),
            },
            DriverRequestBody::UpdateRowV2 {
                patch: RowPatch::with_typed_changes(
                    identity(),
                    "t".into(),
                    None,
                    vec![ColumnAssignment::expression("deleted_at", "now()")],
                ),
            },
        ];

        for body in bodies {
            assert!(matches!(
                dispatch(&connection, DRIVER_RPC_VERSION, body),
                DriverResponseBody::CrudResult { .. }
            ));
        }

        assert_eq!(
            *connection.expressions.lock().expect("expressions lock"),
            vec![
                None,
                None,
                Some("gen_random_uuid()".to_string()),
                Some("now()".to_string())
            ]
        );
    }

    fn root_section_bodies() -> [DriverRequestBody; 3] {
        [
            DriverRequestBody::RootSections,
            DriverRequestBody::RootSectionItems {
                section_id: "buckets".into(),
                page_token: Some("page-2".into()),
            },
            DriverRequestBody::ExecuteRootSectionAction {
                section_id: "buckets".into(),
                item_id: "logs".into(),
                action_id: "delete".into(),
            },
        ]
    }

    #[test]
    fn v1_9_host_serves_root_sections_pages_and_actions() {
        let connection = RootSectionConnection::new();
        let [sections, items, action] = root_section_bodies();

        match dispatch(&connection, DRIVER_RPC_V1_9, sections) {
            DriverResponseBody::RootSections { sections } => {
                assert_eq!(sections, vec![RootSectionConnection::section()]);
            }
            other => panic!("expected RootSections, got {other:?}"),
        }
        match dispatch(&connection, DRIVER_RPC_V1_9, items) {
            DriverResponseBody::RootSectionPage { page } => {
                assert_eq!(page.items.len(), 1);
                assert_eq!(page.items[0].id, "logs");
                assert_eq!(page.next_page_token, None);
            }
            other => panic!("expected RootSectionPage, got {other:?}"),
        }
        assert!(matches!(
            dispatch(&connection, DRIVER_RPC_V1_9, action),
            DriverResponseBody::RootSectionActionDone
        ));

        assert_eq!(
            *connection.listed_tokens.lock().expect("tokens lock"),
            vec![Some("page-2".to_string())]
        );
        assert_eq!(
            *connection.actions.lock().expect("actions lock"),
            vec![("buckets".into(), "logs".into(), "delete".into())]
        );
    }

    #[test]
    fn v1_9_host_reports_driver_errors_from_root_section_listings() {
        let connection = RootSectionConnection::new();
        let body = DriverRequestBody::RootSectionItems {
            section_id: "missing".into(),
            page_token: None,
        };

        match dispatch(&connection, DRIVER_RPC_V1_9, body) {
            DriverResponseBody::Error(error) => {
                assert_eq!(error.code, DriverRpcErrorCode::Driver);
                assert!(error.message.contains("missing"), "{}", error.message);
            }
            other => panic!("expected an error, got {other:?}"),
        }
    }

    /// A driver that cannot read its declarations answers with the ordinary
    /// driver error, so the host asks again instead of seeing no sections.
    #[test]
    fn v1_9_host_reports_driver_errors_from_root_section_declarations() {
        let connection = RootSectionConnection {
            fail_sections: true,
            ..RootSectionConnection::new()
        };

        match dispatch(
            &connection,
            DRIVER_RPC_V1_9,
            DriverRequestBody::RootSections,
        ) {
            DriverResponseBody::Error(error) => {
                assert_eq!(error.code, DriverRpcErrorCode::Driver);
                assert!(
                    error.message.contains("catalog unavailable"),
                    "{}",
                    error.message
                );
            }
            other => panic!("expected an error, got {other:?}"),
        }
    }

    #[test]
    fn pre_v1_9_host_refuses_root_section_requests_before_reaching_the_driver() {
        let connection = RootSectionConnection::new();

        for body in root_section_bodies() {
            match dispatch(&connection, DRIVER_RPC_V1_8, body) {
                DriverResponseBody::Error(error) => {
                    assert_eq!(error.code, DriverRpcErrorCode::VersionMismatch);
                    assert_eq!(
                        error.message,
                        "root section requests require driver RPC protocol 1.9 or newer"
                    );
                }
                other => panic!("expected a version mismatch, got {other:?}"),
            }
        }

        assert!(
            connection
                .listed_tokens
                .lock()
                .expect("tokens lock")
                .is_empty()
        );
        assert!(connection.actions.lock().expect("actions lock").is_empty());
    }

    #[test]
    fn a_host_refuses_object_requests_by_version_and_by_capability() {
        use dbflux_ipc::object_store::ObjectStoreRequest;

        let connection = UnsupportedSemanticPlanConnection::new();
        for (version, expected) in [
            (
                dbflux_ipc::DRIVER_RPC_V1_10,
                DriverRpcErrorCode::VersionMismatch,
            ),
            (DRIVER_RPC_VERSION, DriverRpcErrorCode::UnsupportedMethod),
        ] {
            let response = dispatch(
                &connection,
                version,
                DriverRequestBody::ObjectStore(ObjectStoreRequest::ListBuckets),
            );

            assert!(
                matches!(&response, DriverResponseBody::Error(error) if error.code == expected),
                "{response:?}"
            );
        }
    }

    #[test]
    fn a_host_serves_object_content_from_v1_12_through_its_transfers() {
        use dbflux_ipc::object_store::ObjectStoreRequest;

        let directory =
            std::env::temp_dir().join(format!("dbflux-host-test-{}", uuid::Uuid::new_v4()));
        let transfers = ObjectTransfers::new(directory, TransferLimits::default());
        let connection: Arc<dyn Connection> = Arc::new(UnsupportedSemanticPlanConnection::new());

        for (version, expected) in [
            (
                dbflux_ipc::DRIVER_RPC_V1_11,
                DriverRpcErrorCode::VersionMismatch,
            ),
            (DRIVER_RPC_VERSION, DriverRpcErrorCode::UnsupportedMethod),
        ] {
            let response = serve(
                &transfers,
                uuid::Uuid::nil(),
                &connection,
                version,
                DriverRequestBody::ObjectStore(ObjectStoreRequest::RangeReads),
            );

            assert!(
                matches!(&response, DriverResponseBody::Error(error) if error.code == expected),
                "{response:?}"
            );
        }
    }

    #[test]
    fn host_refuses_root_section_requests_for_a_driver_without_sections() {
        let connection = SemanticPlanConnection::new(SemanticPlan::single_query(
            SemanticPlanKind::Query,
            dbflux_core::PlannedQuery::new(QueryLanguage::Sql, "SELECT 1"),
        ));

        for body in root_section_bodies() {
            match dispatch(&connection, DRIVER_RPC_V1_9, body) {
                DriverResponseBody::Error(error) => {
                    assert_eq!(error.code, DriverRpcErrorCode::UnsupportedMethod);
                    assert_eq!(error.message, "Driver does not declare root sections");
                }
                other => panic!("expected an unsupported method, got {other:?}"),
            }
        }
    }
}
