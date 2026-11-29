//! A cancelled MCP request must reach the tool call's driver work.
//!
//! The client cancels a `tools/call` by sending `notifications/cancelled`;
//! rmcp turns that into a cancellation of the request's `RequestContext.ct`.
//! `DbFluxServer::call_tool` opens the call's `ToolExecution` from that token,
//! so a request that arrives already cancelled must stop before it sends
//! anything to the database — for a read and for a write alike.
//!
//! The connection layer decides what a cancel may reach: an owned execution
//! session is cancelled with `cancel_active`, a connection every request
//! shares is not, and a cancel that lands while the session is still opening —
//! or while a statement is still being prepared — stops the work before it is
//! sent. A cancel that only skips a follow-up lookup leaves the statements the
//! call already sent alone.

use super::*;

use std::sync::atomic::AtomicUsize;

use dbflux_core::{
    CancelOutcome, ColumnInfo, DriverCapabilities, DriverMetadata, ExecutionSession,
    ExecutionSessionFactory, PreparedTableAlter, QueryResult, TableAlterOutcome, TableAlterPlanner,
    TableAlterPreview, TableAlterRequest, TableAlterRoute, TableBrowseRequest, TableInfo,
};
use dbflux_mcp::{
    ConnectionPolicyAssignmentDto, ToolPolicyDto, TrustedClientDto, builtin_policies, builtin_roles,
};
use dbflux_policy::{ConnectionPolicyAssignment, PolicyBindingScope};
use dbflux_test_support::FakeTableDetails;
use rmcp::model::{CallToolRequestParams, RequestId};
use rmcp::service::{RequestContext, serve_directly};
use rmcp::transport::async_rw::AsyncRwTransport;
use tokio_util::sync::CancellationToken;

const ALLOW_ALL_POLICY: &str = "test/allow-all-without-approval";

/// A server whose runtime allows every tool and every classification without
/// approval, so a call reaches its handler instead of being denied or queued.
async fn allow_every_tool(state: &ServerState, connection_id: &str) {
    let mut runtime = state.runtime.write().await;

    for role in builtin_roles() {
        runtime
            .upsert_role_mut(role)
            .expect("register built-in role");
    }
    for policy in builtin_policies() {
        runtime
            .upsert_policy_mut(policy)
            .expect("register built-in policy");
    }

    let admin_tools = builtin_policies()
        .into_iter()
        .find(|policy| policy.id == "builtin/admin")
        .expect("the built-in admin policy exists")
        .allowed_tools;
    runtime
        .upsert_policy_mut(ToolPolicyDto {
            id: ALLOW_ALL_POLICY.to_string(),
            allowed_tools: admin_tools,
            allowed_classes: [
                "metadata",
                "read",
                "write",
                "destructive",
                "admin_safe",
                "admin",
                "admin_destructive",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
            approval_classes: Vec::new(),
        })
        .expect("register the allow-all policy");

    runtime
        .upsert_trusted_client_mut(TrustedClientDto {
            id: state.client_id.clone(),
            name: "cancellation test client".to_string(),
            issuer: None,
            active: true,
        })
        .expect("register the trusted client");
    runtime
        .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
            connection_id: String::new(),
            assignments: vec![ConnectionPolicyAssignment {
                actor_id: state.client_id.clone(),
                scope: PolicyBindingScope {
                    connection_id: String::new(),
                },
                role_ids: Vec::new(),
                policy_ids: vec![ALLOW_ALL_POLICY.to_string()],
            }],
        })
        .expect("assign the allow-all policy");
    runtime
        .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
            connection_id: connection_id.to_string(),
            assignments: vec![ConnectionPolicyAssignment {
                actor_id: state.client_id.clone(),
                scope: PolicyBindingScope {
                    connection_id: connection_id.to_string(),
                },
                role_ids: Vec::new(),
                policy_ids: vec![ALLOW_ALL_POLICY.to_string()],
            }],
        })
        .expect("assign the allow-all policy for the connection");

    runtime.drain_events();
}

/// The state every case starts from: one fake PostgreSQL connection, and a
/// runtime that lets the call through to its handler.
async fn state_with_fake_postgres(profile: &ConnectionProfile) -> (ServerState, FakeDriver) {
    let driver = FakeDriver::new(DbKind::Postgres);
    let state = test_state_with_driver(
        "postgres",
        Arc::new(driver.clone()) as Arc<dyn DbDriver>,
        profile.clone(),
    );
    allow_every_tool(&state, &profile.id.to_string()).await;
    (state, driver)
}

/// Calls `tool` with a request context whose cancellation token already fired,
/// the way a `notifications/cancelled` that arrives before the handler starts
/// leaves it. Returns the tool's error, which the tools report as a JSON-RPC
/// error rather than a result with `is_error`.
async fn call_with_a_cancelled_request(
    state: &ServerState,
    tool: &str,
    arguments: serde_json::Value,
) -> rmcp::model::ErrorData {
    let (server_io, client_io) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(server_io);
    let transport = AsyncRwTransport::new_server(read, write);
    let serving = serve_directly(DbFluxServer::new(state.clone()), transport, None);
    let _client_io = client_io;

    let context = RequestContext::new(RequestId::Number(1), serving.peer().clone());
    context.ct.cancel();

    let request = CallToolRequestParams::new(tool.to_owned())
        .with_arguments(arguments.as_object().cloned().unwrap_or_default());
    let server = DbFluxServer::new(state.clone());
    let result = server.call_tool(request, context).await;
    drop(serving);

    result.expect_err("a cancelled tool call must fail")
}

fn fake_postgres_profile() -> ConnectionProfile {
    ConnectionProfile::new("fake-pg", DbConfig::default_postgres())
}

/// Calls `tool` with a request whose cancellation token is `token`, so a test
/// can cancel while the call is running.
async fn call_tool_with_token(
    state: &ServerState,
    tool: &str,
    arguments: serde_json::Value,
    token: CancellationToken,
) -> Result<rmcp::model::CallToolResult, rmcp::model::ErrorData> {
    let (server_io, client_io) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(server_io);
    let transport = AsyncRwTransport::new_server(read, write);
    let serving = serve_directly(DbFluxServer::new(state.clone()), transport, None);
    let _client_io = client_io;

    let mut context = RequestContext::new(RequestId::Number(1), serving.peer().clone());
    context.ct = token;

    let request = CallToolRequestParams::new(tool.to_owned())
        .with_arguments(arguments.as_object().cloned().unwrap_or_default());
    let server = DbFluxServer::new(state.clone());
    let result = server.call_tool(request, context).await;
    drop(serving);

    result
}

/// Puts `connection` in the cache as the one every call on `connection_id`
/// uses, so a test controls what the driver does during the call.
async fn cache_connection(
    state: &ServerState,
    connection_id: &str,
    connection: Arc<dyn Connection>,
) {
    state.connection_cache.write().await.insert(
        connection_id.to_string(),
        Arc::new(crate::connection_cache::CachedConnection::new(
            connection, None,
        )),
    );
}

#[tokio::test]
async fn a_cancelled_read_sends_nothing_to_the_database() {
    let profile = fake_postgres_profile();
    let connection_id = profile.id.to_string();
    let (state, driver) = state_with_fake_postgres(&profile).await;

    let error = call_with_a_cancelled_request(
        &state,
        "select_data",
        serde_json::json!({
            "connection_id": connection_id,
            "table": "items",
        }),
    )
    .await;

    assert!(
        error
            .message
            .contains(crate::execution::CANCELLED_BEFORE_SEND),
        "the read must say it was cancelled before sending: {error:?}"
    );
    assert!(
        driver.stats().executed_requests.is_empty(),
        "the cancelled read must not reach the driver: {:?}",
        driver.stats().executed_requests
    );
}

#[tokio::test]
async fn a_cancelled_write_sends_nothing_to_the_database() {
    let profile = fake_postgres_profile();
    let connection_id = profile.id.to_string();
    let (state, driver) = state_with_fake_postgres(&profile).await;

    let error = call_with_a_cancelled_request(
        &state,
        "insert_record",
        serde_json::json!({
            "connection_id": connection_id,
            "table": "items",
            "records": [{ "id": 1, "label": "alpha" }],
        }),
    )
    .await;

    assert!(
        error
            .message
            .contains(crate::execution::CANCELLED_BEFORE_SEND),
        "the write must say it was cancelled before sending: {error:?}"
    );
    assert!(
        driver.stats().crud_ops.is_empty(),
        "the cancelled write must not reach the driver: {:?}",
        driver.stats().crud_ops
    );
}

/// A driver call that blocks until the test releases it, and reports when it
/// started so the test can cancel while it runs.
struct BlockingCall {
    started: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
}

impl BlockingCall {
    fn wait_started(&self) {
        let started = &self.started;
        tokio::task::block_in_place(|| started.recv_timeout(Duration::from_secs(5)))
            .expect("the driver call should start");
    }

    fn release(&self) {
        self.release.send(()).expect("release the driver call");
    }
}

fn blocking_connection_call() -> (
    BlockingCall,
    impl FnOnce(Arc<dyn Connection>) -> Result<String, String> + Send + 'static,
) {
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let call = move |_connection: Arc<dyn Connection>| -> Result<String, String> {
        started_tx.send(()).map_err(|error| error.to_string())?;
        release_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|error| error.to_string())?;
        Ok("rows".to_string())
    };
    (BlockingCall { started, release }, call)
}

/// Waits for the execution to record what its cancel achieved, so the test
/// releases the blocked call only after the cancel was handled.
async fn wait_for_cancel_outcome(execution: &ToolExecution) -> CancelOutcome {
    for _ in 0..500 {
        if let Some(outcome) = execution.cancel_outcome() {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the cancel outcome was not recorded within 5s");
}

/// The isolated session a factory-backed root opens: a driver connection of
/// its own, so cancelling this call's statement never reaches the shared root.
struct ObservedSession {
    connection: Arc<dyn Connection>,
    finish_calls: AtomicUsize,
    closed: AtomicBool,
}

impl ExecutionSession for ObservedSession {
    fn connection(&self) -> Arc<dyn Connection> {
        self.connection.clone()
    }

    fn close(&self) -> Result<(), DbError> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn finish_operation(&self) -> Result<(), DbError> {
        self.finish_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

/// Opens [`ObservedSession`]s. A gated factory blocks inside `open()` until
/// the test releases it, which is the window a cancel can land in while the
/// session is still being acquired.
struct GatedSessionFactory {
    session: Arc<ObservedSession>,
    opened: Option<mpsc::Sender<()>>,
    release: Option<Mutex<mpsc::Receiver<()>>>,
}

impl GatedSessionFactory {
    fn ungated(session: Arc<ObservedSession>) -> Self {
        Self {
            session,
            opened: None,
            release: None,
        }
    }

    fn gated(
        session: Arc<ObservedSession>,
        opened: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    ) -> Self {
        Self {
            session,
            opened: Some(opened),
            release: Some(Mutex::new(release)),
        }
    }
}

impl ExecutionSessionFactory for GatedSessionFactory {
    fn open(&self) -> Result<Arc<dyn ExecutionSession>, DbError> {
        if let Some(opened) = &self.opened {
            opened.send(()).map_err(|error| {
                DbError::connection_failed(format!("session observer disconnected: {error}"))
            })?;
        }
        if let Some(release) = &self.release {
            let release = release.lock().map_err(|error| {
                DbError::connection_failed(format!("session release lock poisoned: {error}"))
            })?;
            release
                .recv_timeout(Duration::from_secs(5))
                .map_err(|error| {
                    DbError::connection_failed(format!("session release never arrived: {error}"))
                })?;
        }
        let session = Arc::clone(&self.session);
        let session: Arc<dyn ExecutionSession> = session;
        Ok(session)
    }

    fn shutdown(&self) -> Result<(), DbError> {
        self.session.close()
    }
}

/// A root connection whose factory opens a session on a different connection,
/// the way a driver with a pooled session does. `inner` is the connection every
/// request shares.
struct SessionRoot {
    inner: Arc<dyn Connection>,
    factory: Arc<GatedSessionFactory>,
}

impl Connection for SessionRoot {
    fn metadata(&self) -> &DriverMetadata {
        self.inner.metadata()
    }

    fn ping(&self) -> Result<(), DbError> {
        self.inner.ping()
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        self.inner.execute(request)
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        self.inner.cancel(handle)
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        self.inner.schema()
    }

    fn kind(&self) -> DbKind {
        self.inner.kind()
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.inner.schema_loading_strategy()
    }

    fn dialect(&self) -> &dyn SqlDialect {
        self.inner.dialect()
    }

    fn execution_session_factory(&self) -> Option<&dyn ExecutionSessionFactory> {
        let factory: &dyn ExecutionSessionFactory = self.factory.as_ref();
        Some(factory)
    }
}

fn observed_session(driver: &FakeDriver, profile: &ConnectionProfile) -> Arc<ObservedSession> {
    Arc::new(ObservedSession {
        connection: driver
            .connect_arc(profile)
            .expect("the session connection should connect"),
        finish_calls: AtomicUsize::new(0),
        closed: AtomicBool::new(false),
    })
}

fn session_root(inner: Arc<dyn Connection>, factory: GatedSessionFactory) -> Arc<dyn Connection> {
    Arc::new(SessionRoot {
        inner,
        factory: Arc::new(factory),
    })
}

/// S2: a cancel may only stop a statement the call owns. A call on the shared
/// root reports `NotSupported` and touches nothing; a call on an owned session
/// asks that session's driver to stop and reports `Requested`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_session_is_cancelled_and_shared_root_is_not() {
    let profile = fake_postgres_profile();

    // (a) No execution-session factory: the call runs on the shared root.
    let shared_driver = FakeDriver::new(DbKind::Postgres);
    let shared_root = shared_driver
        .connect_arc(&profile)
        .expect("the shared fake connects");
    assert!(shared_root.supports(DriverCapabilities::QUERY_CANCELLATION));

    let shared_execution = ToolExecution::new(CancellationToken::new());
    let (shared_call, shared_work) = blocking_connection_call();
    let shared_run = tokio::spawn(shared_execution.clone().scope(
        DbFluxServer::execute_connection_blocking(
            shared_root,
            DriverWork::Cancellable,
            shared_work,
        ),
    ));
    shared_call.wait_started();

    shared_execution.cancel();
    let shared_outcome = wait_for_cancel_outcome(&shared_execution).await;
    shared_call.release();

    let shared_result = shared_run.await.expect("the tool task should join");
    assert_eq!(shared_result, Ok("rows".to_string()));
    assert_eq!(
        shared_driver.stats().cancel_active_calls,
        0,
        "cancelling a shared connection would stop another request's statement"
    );
    assert!(
        matches!(&shared_outcome, CancelOutcome::NotSupported { reason } if reason.contains("shared connection")),
        "a shared root must report NotSupported: {shared_outcome:?}"
    );

    // (b) A factory-backed root: the call runs on a session of its own.
    let root_driver = FakeDriver::new(DbKind::Postgres);
    let session_driver = FakeDriver::new(DbKind::Postgres);
    let session = observed_session(&session_driver, &profile);
    let root = session_root(
        root_driver
            .connect_arc(&profile)
            .expect("the root fake connects"),
        GatedSessionFactory::ungated(Arc::clone(&session)),
    );

    let execution = ToolExecution::new(CancellationToken::new());
    let (call, work) = blocking_connection_call();
    let running = tokio::spawn(
        execution
            .clone()
            .scope(DbFluxServer::execute_connection_blocking(
                root,
                DriverWork::Cancellable,
                work,
            )),
    );
    call.wait_started();

    execution.cancel();
    let outcome = wait_for_cancel_outcome(&execution).await;
    call.release();

    let result = running.await.expect("the tool task should join");
    assert_eq!(result, Ok("rows".to_string()));
    assert_eq!(outcome, CancelOutcome::Requested);
    assert_eq!(
        session_driver.stats().cancel_active_calls,
        1,
        "the owned session's driver is asked to stop exactly once"
    );
    assert_eq!(
        root_driver.stats().cancel_active_calls,
        0,
        "the shared root is never cancelled"
    );
    assert_eq!(
        session.finish_calls.load(Ordering::SeqCst),
        1,
        "the session is finished exactly once"
    );
}

/// S1/S3: a cancel that lands while the session is still opening stops the
/// statement before it is sent, and the execution reports `Stopped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_while_the_session_opens_sends_nothing_and_reads_stopped() {
    let profile = fake_postgres_profile();
    let root_driver = FakeDriver::new(DbKind::Postgres);
    let session_driver = FakeDriver::new(DbKind::Postgres);
    let session = observed_session(&session_driver, &profile);
    let (opened, opened_receiver) = mpsc::channel();
    let (release_open, release_open_receiver) = mpsc::channel::<()>();
    let root = session_root(
        root_driver
            .connect_arc(&profile)
            .expect("the root fake connects"),
        GatedSessionFactory::gated(Arc::clone(&session), opened, release_open_receiver),
    );

    let execution = ToolExecution::new(CancellationToken::new());
    let ran = Arc::new(AtomicBool::new(false));
    let running = tokio::spawn(
        execution
            .clone()
            .scope(DbFluxServer::execute_connection_blocking(
                root,
                DriverWork::Cancellable,
                {
                    let ran = Arc::clone(&ran);
                    move |_connection: Arc<dyn Connection>| -> Result<String, String> {
                        ran.store(true, Ordering::SeqCst);
                        Ok("rows".to_string())
                    }
                },
            )),
    );
    tokio::task::block_in_place(|| opened_receiver.recv_timeout(Duration::from_secs(5)))
        .expect("the session should open");

    execution.cancel();
    // While `open()` is blocked the worker has not reached its dispatch point,
    // so the cancel must not read as a refusal: nothing is recorded once the
    // runner has read the cancel, and the worker skips the statement.
    execution.cancel_decided().await;
    assert_eq!(
        execution.cancel_outcome(),
        None,
        "a call that has not dispatched reports no outcome yet"
    );
    release_open.send(()).expect("release the session open");

    let result = running.await.expect("the tool task should join");
    assert_eq!(
        result,
        Err(crate::execution::CANCELLED_BEFORE_SEND.to_string())
    );
    assert!(
        !ran.load(Ordering::SeqCst),
        "the cancelled call must not send anything"
    );
    assert_eq!(execution.cancel_outcome(), Some(CancelOutcome::Stopped));
    assert_eq!(
        session_driver.stats().cancel_active_calls,
        0,
        "the session was not yet owned when the cancel arrived"
    );
    assert_eq!(
        root_driver.stats().cancel_active_calls,
        0,
        "the shared root is never cancelled"
    );
    assert_eq!(
        session.finish_calls.load(Ordering::SeqCst),
        1,
        "the session is finished exactly once"
    );
}

/// S3: once an operation sent a statement the driver cannot stop, the
/// operation keeps running. A read that follows therefore still runs, and the
/// cancel keeps reporting `NotSupported` instead of claiming the work stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_after_the_point_of_no_return_does_not_stop_a_later_read() {
    let profile = fake_postgres_profile();
    let driver = FakeDriver::new(DbKind::Postgres);
    let root = driver.connect_arc(&profile).expect("the fake connects");
    let read_root = Arc::clone(&root);
    let execution = ToolExecution::new(CancellationToken::new());

    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let sent_work = move |_connection: Arc<dyn Connection>| -> Result<String, String> {
        started_tx.send(()).map_err(|error| error.to_string())?;
        release_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|error| error.to_string())?;
        Err("duplicate".to_string())
    };
    let sent_call = BlockingCall { started, release };

    let read_ran = Arc::new(AtomicBool::new(false));
    let running = tokio::spawn(execution.clone().scope({
        let read_ran = Arc::clone(&read_ran);
        async move {
            let sent = DbFluxServer::execute_connection_blocking(
                root,
                DriverWork::PointOfNoReturn,
                sent_work,
            )
            .await;
            let read = DbFluxServer::execute_connection_blocking(
                read_root,
                DriverWork::Cancellable,
                move |_connection: Arc<dyn Connection>| -> Result<String, String> {
                    read_ran.store(true, Ordering::SeqCst);
                    Ok("rows".to_string())
                },
            )
            .await;
            (sent, read)
        }
    }));
    sent_call.wait_started();

    execution.cancel();
    let cancelled = wait_for_cancel_outcome(&execution).await;
    sent_call.release();

    let (sent, read) = running.await.expect("the tool task should join");
    assert!(
        matches!(&cancelled, CancelOutcome::NotSupported { reason } if reason.contains("already sent")),
        "the sent statement keeps running under NotSupported: {cancelled:?}"
    );
    assert_eq!(sent, Err("duplicate".to_string()));
    assert_eq!(read, Ok("rows".to_string()));
    assert!(
        read_ran.load(Ordering::SeqCst),
        "past the point of no return a later read still runs to completion"
    );
    assert!(
        matches!(
            execution.cancel_outcome(),
            Some(CancelOutcome::NotSupported { .. })
        ),
        "the cancel must not be rewritten to Stopped: {:?}",
        execution.cancel_outcome()
    );
}

/// A connection that fires the request's cancel as a side effect of the call a
/// test wants it to happen in, then delegates to the fake driver.
struct CancelOnCall {
    inner: Arc<dyn Connection>,
    cancel: CancellationToken,
    when: CancelWhen,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CancelWhen {
    /// The call reads its current database, before the version probe.
    ActiveDatabase,
    /// The call browses a table, which then fails as a missing table does.
    BrowseTable,
}

impl Connection for CancelOnCall {
    fn metadata(&self) -> &DriverMetadata {
        self.inner.metadata()
    }

    fn ping(&self) -> Result<(), DbError> {
        self.inner.ping()
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        self.inner.execute(request)
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        self.inner.cancel(handle)
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        self.inner.schema()
    }

    fn kind(&self) -> DbKind {
        self.inner.kind()
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.inner.schema_loading_strategy()
    }

    fn dialect(&self) -> &dyn SqlDialect {
        self.inner.dialect()
    }

    fn execution_session_factory(&self) -> Option<&dyn ExecutionSessionFactory> {
        self.inner.execution_session_factory()
    }

    fn active_database(&self) -> Option<String> {
        if self.when == CancelWhen::ActiveDatabase {
            self.cancel.cancel();
        }
        self.inner.active_database()
    }

    fn browse_table(&self, request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
        if self.when == CancelWhen::BrowseTable {
            self.cancel.cancel();
            return Err(DbError::query_failed("relation \"missing\" does not exist"));
        }
        self.inner.browse_table(request)
    }
}

/// S3: a statement that is still being prepared is not past the point of no
/// return, so the GUI keeps its Cancel and a cancel that lands during the
/// preparation sends nothing. The `ALTER TABLE` planner path prepares inside the
/// tool and dispatches through exactly this entry point.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_preparation_sends_nothing_and_closes_the_session() {
    let profile = fake_postgres_profile();
    let root_driver = FakeDriver::new(DbKind::Postgres);
    let session_driver = FakeDriver::new(DbKind::Postgres);
    let session = observed_session(&session_driver, &profile);
    let root = session_root(
        root_driver
            .connect_arc(&profile)
            .expect("the root fake connects"),
        GatedSessionFactory::ungated(Arc::clone(&session)),
    );

    let execution = ToolExecution::new(CancellationToken::new());
    let (prepared, prepared_receiver) = mpsc::channel();
    let (release_preparation, release) = mpsc::channel::<()>();
    let ran = Arc::new(AtomicBool::new(false));
    let running = tokio::spawn(
        execution
            .clone()
            .scope(DbFluxServer::execute_connection_prepared(
                root,
                DriverWork::PointOfNoReturn,
                {
                    let ran = Arc::clone(&ran);
                    move |_connection: Arc<dyn Connection>, dispatch: crate::execution::Dispatch| {
                        prepared.send(()).expect("the test watches the preparation");
                        release
                            .recv_timeout(Duration::from_secs(5))
                            .expect("the test releases the preparation");
                        if !dispatch.enter() {
                            return crate::execution::SessionStep::Cancelled;
                        }
                        ran.store(true, Ordering::SeqCst);
                        crate::execution::SessionStep::Ran(Ok("altered".to_string()))
                    }
                },
            )),
    );
    tokio::task::block_in_place(|| prepared_receiver.recv_timeout(Duration::from_secs(5)))
        .expect("the call should reach its preparation");

    assert!(
        !execution.is_past_point_of_no_return(),
        "a call that is still preparing can still be cancelled"
    );
    execution.cancel();
    release_preparation
        .send(())
        .expect("release the preparation");

    let result = running.await.expect("the tool task should join");
    assert_eq!(
        result,
        Err(crate::execution::CANCELLED_BEFORE_SEND.to_string())
    );
    assert!(
        !ran.load(Ordering::SeqCst),
        "the cancelled statement must not be sent"
    );
    assert!(!execution.is_past_point_of_no_return());
    assert_eq!(execution.cancel_outcome(), Some(CancelOutcome::Stopped));
    assert_eq!(
        session.finish_calls.load(Ordering::SeqCst),
        1,
        "the session is finished exactly once"
    );
    assert_eq!(session_driver.stats().cancel_active_calls, 0);
}

/// A connection whose ALTER plan the test observes and gates, while every other
/// call goes to the fake driver. The real `alter_table` tool path runs its own
/// metadata lookup and preparation through this connection, so a cancel can be
/// placed exactly between the preparation and the statement it sends.
struct PlannedAlterRoot {
    inner: Arc<dyn Connection>,
    planner: GatedAlterPlanner,
}

impl Connection for PlannedAlterRoot {
    fn metadata(&self) -> &DriverMetadata {
        self.inner.metadata()
    }

    fn ping(&self) -> Result<(), DbError> {
        self.inner.ping()
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        self.inner.execute(request)
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        self.inner.cancel(handle)
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        self.inner.schema()
    }

    fn kind(&self) -> DbKind {
        self.inner.kind()
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.inner.schema_loading_strategy()
    }

    fn dialect(&self) -> &dyn SqlDialect {
        self.inner.dialect()
    }

    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        self.inner.table_details(database, schema, table)
    }

    fn table_alter_planner(&self) -> Option<&dyn TableAlterPlanner> {
        let planner: &dyn TableAlterPlanner = &self.planner;
        Some(planner)
    }
}

/// The driver-owned half of the plan: it reports that it prepared and then
/// blocks the dispatch point until the test releases it, recording any
/// statement the plan actually sends.
struct GatedAlterPlanner {
    prepared: Mutex<Option<mpsc::Sender<()>>>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
    executed: Arc<Mutex<Vec<String>>>,
}

/// The test's half of a gated ALTER plan: what it observes, what it releases and
/// the statements the plan sent.
struct GatedAlter {
    planner: GatedAlterPlanner,
    prepared: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
    executed: Arc<Mutex<Vec<String>>>,
}

impl GatedAlter {
    fn new() -> Self {
        let (prepared, prepared_receiver) = mpsc::channel();
        let (release, release_receiver) = mpsc::channel::<()>();
        let executed = Arc::new(Mutex::new(Vec::new()));
        Self {
            planner: GatedAlterPlanner {
                prepared: Mutex::new(Some(prepared)),
                release: Mutex::new(Some(release_receiver)),
                executed: Arc::clone(&executed),
            },
            prepared: prepared_receiver,
            release,
            executed,
        }
    }
}

impl GatedAlterPlanner {
    fn take_release(&self) -> Option<mpsc::Receiver<()>> {
        self.release
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

impl TableAlterPlanner for GatedAlterPlanner {
    fn prepare(
        &self,
        _request: &TableAlterRequest,
    ) -> Result<Box<dyn PreparedTableAlter>, DbError> {
        let prepared = self
            .prepared
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(prepared) = prepared {
            prepared.send(()).map_err(|_| {
                DbError::query_failed("the test stopped watching the prepared plan")
            })?;
        }

        Ok(Box::new(GatedPreparedAlter {
            preview: TableAlterPreview {
                route: TableAlterRoute::Native,
                statements: vec![GATED_ALTER.to_string()],
                warnings: Vec::new(),
                table_atomic: true,
                driver_managed: false,
            },
            release: Mutex::new(self.take_release()),
            executed: Arc::clone(&self.executed),
        }))
    }
}

/// The statement the gate records when the plan is executed.
const GATED_ALTER: &str = "ALTER TABLE items DROP COLUMN note";

struct GatedPreparedAlter {
    preview: TableAlterPreview,
    release: Mutex<Option<mpsc::Receiver<()>>>,
    executed: Arc<Mutex<Vec<String>>>,
}

impl PreparedTableAlter for GatedPreparedAlter {
    fn preview(&self) -> &TableAlterPreview {
        let release = self
            .release
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(release) = release {
            release
                .recv_timeout(Duration::from_secs(5))
                .expect("the test should release the prepared plan");
        }
        &self.preview
    }

    fn execute(self: Box<Self>) -> Result<TableAlterOutcome, DbError> {
        let Self {
            preview, executed, ..
        } = *self;
        executed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend(preview.statements);
        Ok(TableAlterOutcome {
            statement_count: 1,
            table_atomic: true,
        })
    }
}

fn items_table() -> TableInfo {
    TableInfo {
        name: "items".to_string(),
        schema: None,
        columns: Some(vec![ColumnInfo {
            name: "note".to_string(),
            type_name: "TEXT".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: None,
            enum_values: None,
        }]),
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

/// Runs `alter_table` through the tool's own entry point on a connection whose
/// plan waits between its preparation and its dispatch point. `cancel` fires the
/// request's token while the plan waits there. Returns the tool's answer and
/// every statement the plan sent.
async fn alter_table_while_the_plan_waits(
    cancel: bool,
) -> (
    Result<rmcp::model::CallToolResult, rmcp::model::ErrorData>,
    Vec<String>,
) {
    let profile = fake_postgres_profile();
    let connection_id = profile.id.to_string();
    let driver = FakeDriver::new(DbKind::Postgres)
        .with_table_details("items", FakeTableDetails::Info(Box::new(items_table())));
    let inner = driver.connect_arc(&profile).expect("the fake connects");
    let GatedAlter {
        planner,
        prepared,
        release,
        executed,
    } = GatedAlter::new();

    let state = test_state_with_driver(
        "postgres",
        Arc::new(driver.clone()) as Arc<dyn DbDriver>,
        profile.clone(),
    );
    allow_every_tool(&state, &connection_id).await;
    cache_connection(
        &state,
        &connection_id,
        Arc::new(PlannedAlterRoot { inner, planner }),
    )
    .await;

    let token = CancellationToken::new();
    let arguments = serde_json::json!({
        "connection_id": connection_id,
        "table": "items",
        "operations": [{ "action": "drop_column", "column": "note" }],
    });
    let running = tokio::spawn({
        let token = token.clone();
        async move { call_tool_with_token(&state, "alter_table", arguments, token).await }
    });

    tokio::task::block_in_place(|| prepared.recv_timeout(Duration::from_secs(5)))
        .expect("the tool should prepare its ALTER plan");
    assert_eq!(
        driver.table_details_calls(),
        1,
        "the tool reads the table before it plans the change"
    );
    if cancel {
        token.cancel();
    }
    release.send(()).expect("release the prepared plan");

    let result = running.await.expect("the tool task should join");
    let executed = executed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    (result, executed)
}

/// S3: a cancel that lands after the statement was prepared and before the tool
/// dispatches it sends nothing. The gate in `alter_table_impl` is what decides
/// that, so this exercises it instead of reading the source for its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_after_preparation_sends_no_alter_table() {
    let (result, executed) = alter_table_while_the_plan_waits(true).await;

    let error = result.expect_err("a cancelled ALTER TABLE must fail");
    assert!(
        error
            .message
            .contains(crate::execution::CANCELLED_BEFORE_SEND),
        "the call must say it sent nothing: {error:?}"
    );
    assert!(
        executed.is_empty(),
        "no ALTER may reach the driver after a cancel: {executed:?}"
    );
}

/// The same fixture without a cancel sends the prepared statement, so the test
/// above fails on a gate that refuses everything rather than on the cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_same_alter_table_without_a_cancel_reaches_the_driver() {
    let (result, executed) = alter_table_while_the_plan_waits(false).await;

    result.expect("an uncancelled ALTER TABLE runs");
    assert_eq!(
        executed,
        vec![GATED_ALTER.to_string()],
        "the prepared statement reaches the driver once the call is not cancelled"
    );
}

/// D: a cancel that lands after the database lookup and before the version probe
/// fails the call. Reporting the connection as successful while the panel is
/// told the probe never ran would be two different answers for one call.
#[tokio::test]
async fn a_cancel_before_the_version_probe_fails_the_call() {
    let profile = fake_postgres_profile();
    let connection_id = profile.id.to_string();
    let (state, driver) = state_with_fake_postgres(&profile).await;
    let token = CancellationToken::new();
    cache_connection(
        &state,
        &connection_id,
        Arc::new(CancelOnCall {
            inner: driver.connect_arc(&profile).expect("the fake connects"),
            cancel: token.clone(),
            when: CancelWhen::ActiveDatabase,
        }),
    )
    .await;

    let error = call_tool_with_token(
        &state,
        "get_connection_info",
        serde_json::json!({ "connection_id": connection_id }),
        token,
    )
    .await
    .expect_err("a cancelled probe must not report a successful connection");

    assert!(
        error
            .message
            .contains(crate::execution::CANCELLED_STEP_SKIPPED),
        "the call says the probe did not run instead of claiming success: {error:?}"
    );
}

/// D: a cancel that skips the not-found hint of a statement the driver already
/// rejected keeps that statement's outcome; the hint is diagnostic work, not the
/// call.
#[tokio::test]
async fn a_cancelled_hint_lookup_keeps_the_statement_failure() {
    let profile = fake_postgres_profile();
    let connection_id = profile.id.to_string();
    let (state, driver) = state_with_fake_postgres(&profile).await;
    let token = CancellationToken::new();
    cache_connection(
        &state,
        &connection_id,
        Arc::new(CancelOnCall {
            inner: driver.connect_arc(&profile).expect("the fake connects"),
            cancel: token.clone(),
            when: CancelWhen::BrowseTable,
        }),
    )
    .await;

    let error = call_tool_with_token(
        &state,
        "select_data",
        serde_json::json!({ "connection_id": connection_id, "table": "missing" }),
        token,
    )
    .await
    .expect_err("the failed statement fails the call");

    assert!(
        error
            .message
            .contains("relation \"missing\" does not exist"),
        "the statement's own failure is what the client gets: {error:?}"
    );
    assert!(
        !error.message.contains("Cancelled"),
        "the skipped hint must not be reported as the call's outcome: {error:?}"
    );
}
