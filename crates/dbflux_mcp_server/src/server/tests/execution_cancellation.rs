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
//! shares is not, and a cancel that lands while the session is still opening
//! stops the statement before it is sent.

use super::*;

use std::sync::atomic::AtomicUsize;

use dbflux_core::{
    CancelOutcome, DriverCapabilities, DriverMetadata, ExecutionSession, ExecutionSessionFactory,
};
use dbflux_mcp::{
    ConnectionPolicyAssignmentDto, ToolPolicyDto, TrustedClientDto, builtin_policies, builtin_roles,
};
use dbflux_policy::{ConnectionPolicyAssignment, PolicyBindingScope};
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
    // Handle the cancel while `open()` is still blocked, so the outcome is not
    // decided by whichever branch of the race resolves first.
    let intermediate = wait_for_cancel_outcome(&execution).await;
    assert!(
        matches!(&intermediate, CancelOutcome::NotSupported { reason } if reason.contains("shared connection")),
        "while the session opens the target is still shared: {intermediate:?}"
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
