//! Tests of the operator links: the per-link state and its teardown on every
//! exit, including a panic while the link is served.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbError, DbKind, ExecutionSession,
    ExecutionSessionFactory, QueryHandle, QueryRequest, QueryResult, SchemaLoadingStrategy,
    SchemaSnapshot, SqlDialect,
};
use dbflux_test_support::FakeDriver;

use super::super::DaemonLimits;
use super::super::DaemonServer;
use super::super::tests::daemon_state_with_audit;

struct ObservedFactory {
    calls: Arc<AtomicUsize>,
    failure: Option<&'static str>,
}

impl ExecutionSessionFactory for ObservedFactory {
    fn open(&self) -> Result<Arc<dyn ExecutionSession>, DbError> {
        Err(DbError::NotSupported("probe has no sessions".into()))
    }

    fn shutdown(&self) -> Result<(), DbError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.failure {
            Some(message) => Err(DbError::connection_failed(message)),
            None => Ok(()),
        }
    }
}

struct ObservedConnection {
    inner: Arc<dyn Connection>,
    factory: ObservedFactory,
}

impl Connection for ObservedConnection {
    fn metadata(&self) -> &dbflux_core::DriverMetadata {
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
        Some(&self.factory)
    }
}

async fn cache_observed_session(
    state: &crate::state::ServerState,
    calls: Arc<AtomicUsize>,
    failure: Option<&'static str>,
) {
    let profile = ConnectionProfile::new("linked", DbConfig::default_postgres());
    let inner = FakeDriver::new(DbKind::Postgres)
        .connect_arc(&profile)
        .expect("the fake driver connects");
    let connection = ObservedConnection {
        inner,
        factory: ObservedFactory { calls, failure },
    };
    state.connection_cache.write().await.insert(
        "linked-session".to_string(),
        Arc::new(crate::connection_cache::CachedConnection::new(
            Arc::new(connection),
            None,
        )),
    );
}

/// A panic that unwinds through a link's guard — the way a serving task that
/// panics does — removes the link's state without waiting for a clean return,
/// and the teardown it spawns runs within `shutdown_clients` before the rest.
#[tokio::test]
async fn a_panic_while_a_link_is_served_removes_its_state_and_tears_it_down() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_linked_panic.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let state = daemon.state.for_operator_link(4242, "claude");
    let shutdown_calls = Arc::new(AtomicUsize::new(0));
    cache_observed_session(&state, Arc::clone(&shutdown_calls), None).await;
    let link_id = daemon.register_linked("claude", 4242, state.clone());
    {
        let linked = daemon.linked.lock().expect("the linked registry");
        assert_eq!(linked.len(), 1, "the link is registered while it is served");
    }

    let guard = super::LinkedGuard {
        daemon: daemon.clone(),
        link_id,
        state: state.clone(),
        finished: false,
    };
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // The guard is on the panicking frame's stack, as `serve_linked`'s is;
        // the named binding owns it, so unwinding drops it.
        let _guard = guard;
        panic!("the link's serving task panicked");
    }));
    std::panic::set_hook(previous_hook);
    assert!(outcome.is_err(), "the test did unwind through the guard");

    {
        let linked = daemon.linked.lock().expect("the linked registry");
        assert!(
            linked.is_empty(),
            "a panicked link leaves no per-link state behind"
        );
    }
    let errors = daemon.shutdown_clients(Duration::from_secs(5)).await;
    assert!(
        errors.is_empty(),
        "the panicked link tears down cleanly: {errors:?}"
    );
    assert!(state.is_closing(), "the link's teardown ran");
    assert_eq!(
        shutdown_calls.load(Ordering::SeqCst),
        1,
        "the cached session's factory was shut down"
    );
    assert!(
        daemon
            .linked_teardowns
            .lock()
            .expect("the teardown registry")
            .is_empty(),
        "the teardown ran within shutdown"
    );
}

#[tokio::test]
async fn a_teardown_keeps_the_first_error_when_forced_cleanup_succeeds() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_linked_first_error.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let state = daemon_state_with_audit(audit_service);
    let shutdown_calls = Arc::new(AtomicUsize::new(0));
    let failure = "the session factory failed while closing";
    cache_observed_session(&state, Arc::clone(&shutdown_calls), Some(failure)).await;

    let error = DaemonServer::teardown_linked_state(state)
        .await
        .expect_err("the first teardown error is kept");

    assert!(error.contains(failure), "{error}");
    assert_eq!(shutdown_calls.load(Ordering::SeqCst), 1);
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn a_linked_teardown_that_misses_its_bound_is_aborted_and_forced() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_linked_bound.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let state = daemon.state.for_operator_link(4242, "claude");
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = DropFlag(Arc::clone(&dropped));
    let handle = tokio::spawn(async move {
        let _flag = flag;
        std::future::pending::<Result<(), String>>().await
    });
    daemon
        .linked_teardowns
        .lock()
        .expect("the teardown registry")
        .push(super::LinkedTeardown {
            state: state.clone(),
            handle,
            finished_cleanly: Arc::new(AtomicBool::new(false)),
        });

    let started = Instant::now();
    let errors = daemon
        .stop_linked_teardowns(Instant::now() + Duration::from_secs(10))
        .await;

    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("did not finish within"), "{errors:?}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "one link used the per-client bound, not the whole budget"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "the timed-out task was aborted"
    );
    assert!(state.is_closing(), "the retained state was forced to close");
}

#[tokio::test]
async fn a_panicked_linked_teardown_is_forced_and_reported_once() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_linked_panicked_task.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let state = daemon.state.for_operator_link(4242, "claude");
    let shutdown_calls = Arc::new(AtomicUsize::new(0));
    cache_observed_session(&state, Arc::clone(&shutdown_calls), None).await;
    let handle = tokio::spawn(async move {
        panic!("the linked teardown panicked");
    });
    daemon
        .linked_teardowns
        .lock()
        .expect("the teardown registry")
        .push(super::LinkedTeardown {
            state: state.clone(),
            handle,
            finished_cleanly: Arc::new(AtomicBool::new(false)),
        });

    let errors = daemon
        .stop_linked_teardowns(Instant::now() + Duration::from_secs(5))
        .await;

    assert_eq!(
        errors
            .iter()
            .filter(|error| error.contains("teardown panicked"))
            .count(),
        1,
        "the panic is reported once: {errors:?}"
    );
    assert!(state.is_closing(), "forced cleanup ran after the panic");
    let deadline = Instant::now() + Duration::from_secs(5);
    while shutdown_calls.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(shutdown_calls.load(Ordering::SeqCst), 1);
}
