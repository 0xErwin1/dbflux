use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use dbflux_core::{
    CancelOutcome, Connection, ConnectionProfile, DbConfig, DbKind, DriverCapabilities,
};
use dbflux_test_support::FakeDriver;
use tokio_util::sync::CancellationToken;

use super::{CANCELLED_BEFORE_SEND, CancelTarget, DriverWork, ToolExecution, run_driver_work};

fn fake_connection(kind: DbKind) -> (FakeDriver, Arc<dyn Connection>) {
    let driver = FakeDriver::new(kind);
    let profile = ConnectionProfile::new("fake", DbConfig::default_postgres());
    let connection = driver
        .connect_arc(&profile)
        .expect("fake connection should connect");
    (driver, connection)
}

/// A target pointing at the isolated session this call opened, which a cancel
/// may stop.
fn owned(connection: Arc<dyn Connection>) -> CancelTarget {
    let target = CancelTarget::default();
    target.set_owned_session(connection);
    target
}

/// A driver call that blocks until the test releases it, and reports when it
/// started so the test can cancel while it runs.
struct BlockingCall {
    started: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
}

fn blocking_call() -> (
    BlockingCall,
    impl FnOnce() -> Result<&'static str, String> + Send + 'static,
) {
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let call = move || {
        started_tx.send(()).map_err(|error| error.to_string())?;
        release_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|error| error.to_string())?;
        Ok("rows")
    };
    (BlockingCall { started, release }, call)
}

async fn wait_started(call: &BlockingCall) {
    let started = &call.started;
    tokio::task::block_in_place(|| started.recv_timeout(Duration::from_secs(5)))
        .expect("the driver call should start");
}

#[tokio::test]
async fn outside_a_tool_execution_the_call_runs() {
    let result = run_driver_work(CancelTarget::default(), DriverWork::PointOfNoReturn, || 7).await;

    assert_eq!(result, Ok(7));
}

#[tokio::test]
async fn cancel_before_a_read_starts_sends_nothing() {
    let execution = ToolExecution::new(CancellationToken::new());
    execution.cancel();
    let ran = Arc::new(AtomicBool::new(false));

    let result = execution
        .clone()
        .scope(run_driver_work(
            CancelTarget::default(),
            DriverWork::Cancellable,
            {
                let ran = ran.clone();
                move || {
                    ran.store(true, Ordering::SeqCst);
                }
            },
        ))
        .await;

    assert_eq!(result, Err(CANCELLED_BEFORE_SEND.to_string()));
    assert!(!ran.load(Ordering::SeqCst));
    assert_eq!(execution.cancel_outcome(), Some(CancelOutcome::Stopped));
}

#[tokio::test]
async fn cancel_before_a_mutation_is_sent_sends_nothing() {
    let execution = ToolExecution::new(CancellationToken::new());
    execution.cancel();
    let ran = Arc::new(AtomicBool::new(false));

    let result = execution
        .clone()
        .scope(run_driver_work(
            CancelTarget::default(),
            DriverWork::PointOfNoReturn,
            {
                let ran = ran.clone();
                move || {
                    ran.store(true, Ordering::SeqCst);
                }
            },
        ))
        .await;

    assert_eq!(result, Err(CANCELLED_BEFORE_SEND.to_string()));
    assert!(!ran.load(Ordering::SeqCst));
    assert!(!execution.is_past_point_of_no_return());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_after_a_mutation_was_sent_reports_not_supported_and_waits() {
    let (driver, connection) = fake_connection(DbKind::Postgres);
    let execution = ToolExecution::new(CancellationToken::new());
    let (call, work) = blocking_call();

    let running = tokio::spawn(execution.clone().scope(run_driver_work(
        owned(connection),
        DriverWork::PointOfNoReturn,
        work,
    )));
    wait_started(&call).await;
    assert!(execution.is_past_point_of_no_return());

    execution.cancel();
    wait_for(|| execution.cancel_outcome().is_some()).await;
    assert!(!running.is_finished(), "the mutation must keep running");
    call.release.send(()).expect("release the call");

    let result = running.await.expect("tool task should join");
    assert_eq!(result, Ok(Ok("rows")));
    assert!(matches!(
        execution.cancel_outcome(),
        Some(CancelOutcome::NotSupported { reason }) if reason.contains("already sent")
    ));
    assert_eq!(driver.stats().cancel_active_calls, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_between_point_of_no_return_calls_keeps_sending_and_reports_not_supported() {
    let execution = ToolExecution::new(CancellationToken::new());
    let (call, first_work) = blocking_call();
    let second_ran = Arc::new(AtomicBool::new(false));

    let running = tokio::spawn({
        let execution = execution.clone();
        let second_ran = second_ran.clone();
        execution.clone().scope(async move {
            let target = CancelTarget::default();
            let first =
                run_driver_work(target.clone(), DriverWork::PointOfNoReturn, first_work).await;
            let second = run_driver_work(
                target,
                DriverWork::PointOfNoReturn,
                move || -> Result<&'static str, String> {
                    second_ran.store(true, Ordering::SeqCst);
                    Ok("second")
                },
            )
            .await;
            (first, second)
        })
    });
    wait_started(&call).await;

    execution.cancel();
    wait_for(|| execution.cancel_outcome().is_some()).await;
    assert!(!running.is_finished(), "the first statement keeps running");
    call.release.send(()).expect("release the first call");

    let (first, second) = running.await.expect("tool task should join");
    assert_eq!(first, Ok(Ok("rows")));
    assert_eq!(second, Ok(Ok("second")));
    assert!(
        second_ran.load(Ordering::SeqCst),
        "the remaining statements of the operation are still sent"
    );
    assert!(execution.is_past_point_of_no_return());
    assert!(matches!(
        execution.cancel_outcome(),
        Some(CancelOutcome::NotSupported { reason }) if reason.contains("already sent")
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_a_read_asks_the_driver_to_stop() {
    let (driver, connection) = fake_connection(DbKind::Postgres);
    assert!(connection.supports(DriverCapabilities::QUERY_CANCELLATION));
    let execution = ToolExecution::new(CancellationToken::new());
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();

    let running = tokio::spawn(execution.clone().scope(run_driver_work(
        owned(connection),
        DriverWork::Cancellable,
        move || -> Result<(), String> {
            started_tx.send(()).map_err(|error| error.to_string())?;
            release_rx
                .recv_timeout(Duration::from_secs(5))
                .map_err(|error| error.to_string())?;
            Err("canceling statement due to user request".to_string())
        },
    )));
    tokio::task::block_in_place(|| started.recv_timeout(Duration::from_secs(5)))
        .expect("the driver call should start");

    execution.cancel();
    wait_for(|| driver.stats().cancel_active_calls == 1).await;
    release.send(()).expect("release the call");

    let result = running.await.expect("tool task should join");
    assert_eq!(
        result,
        Ok(Err("canceling statement due to user request".to_string()))
    );
    assert_eq!(execution.cancel_outcome(), Some(CancelOutcome::Requested));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_of_read_on_shared_root_does_not_call_cancel_active() {
    let (driver, connection) = fake_connection(DbKind::Postgres);
    assert!(connection.supports(DriverCapabilities::QUERY_CANCELLATION));
    let execution = ToolExecution::new(CancellationToken::new());
    let (call, work) = blocking_call();

    let running = tokio::spawn(execution.clone().scope(run_driver_work(
        CancelTarget::shared(connection),
        DriverWork::Cancellable,
        work,
    )));
    wait_started(&call).await;

    execution.cancel();
    wait_for(|| execution.cancel_outcome().is_some()).await;
    assert!(!running.is_finished(), "the read keeps running");
    call.release.send(()).expect("release the call");

    let result = running.await.expect("tool task should join");
    assert_eq!(result, Ok(Ok("rows")));
    assert!(
        matches!(
            execution.cancel_outcome(),
            Some(CancelOutcome::NotSupported { reason }) if reason.contains("shared connection")
        ),
        "a shared root must never be cancelled: {:?}",
        execution.cancel_outcome()
    );
    assert_eq!(
        driver.stats().cancel_active_calls,
        0,
        "cancelling a shared connection would stop another request's statement"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_a_read_without_driver_support_reports_not_supported() {
    let (driver, connection) = fake_connection(DbKind::Redis);
    assert!(!connection.supports(DriverCapabilities::QUERY_CANCELLATION));
    let execution = ToolExecution::new(CancellationToken::new());
    let (call, work) = blocking_call();

    let running = tokio::spawn(execution.clone().scope(run_driver_work(
        owned(connection),
        DriverWork::Cancellable,
        work,
    )));
    wait_started(&call).await;

    execution.cancel();
    wait_for(|| execution.cancel_outcome().is_some()).await;
    assert!(!running.is_finished(), "the read keeps running");
    call.release.send(()).expect("release the call");

    let result = running.await.expect("tool task should join");
    assert_eq!(result, Ok(Ok("rows")));
    assert!(matches!(
        execution.cancel_outcome(),
        Some(CancelOutcome::NotSupported { reason })
            if reason.contains("cannot cancel a running statement")
    ));
    assert_eq!(driver.stats().cancel_active_calls, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_after_read_refuses_later_mutation() {
    let execution = ToolExecution::new(CancellationToken::new());
    let (call, read_work) = blocking_call();
    let mutation_ran = Arc::new(AtomicBool::new(false));

    let running = tokio::spawn({
        let execution = execution.clone();
        let mutation_ran = mutation_ran.clone();
        execution.clone().scope(async move {
            let target = CancelTarget::default();
            let read = run_driver_work(target.clone(), DriverWork::Cancellable, read_work).await;
            let mutation = run_driver_work(
                target,
                DriverWork::PointOfNoReturn,
                move || -> Result<&'static str, String> {
                    mutation_ran.store(true, Ordering::SeqCst);
                    Ok("mutated")
                },
            )
            .await;
            (read, mutation)
        })
    });
    wait_started(&call).await;

    execution.cancel();
    wait_for(|| execution.cancel_outcome().is_some()).await;
    call.release.send(()).expect("release the read");

    let (read, mutation) = running.await.expect("tool task should join");
    assert_eq!(read, Ok(Ok("rows")));
    assert_eq!(mutation, Err(CANCELLED_BEFORE_SEND.to_string()));
    assert!(
        !mutation_ran.load(Ordering::SeqCst),
        "a cancelled call must not start a mutation"
    );
    assert!(!execution.is_past_point_of_no_return());
}

async fn wait_for(condition: impl Fn() -> bool) {
    for _ in 0..500 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached within 5s");
}

/// Every driver call a tool makes must observe the MCP request's cancellation.
#[test]
fn tools_run_driver_calls_through_run_driver_work() {
    let tools = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/tools");
    let mut offenders = Vec::new();
    let mut pending = vec![tools];

    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).expect("read src/tools") {
            let path = entry.expect("read src/tools entry").path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let source = std::fs::read_to_string(&path).expect("read tool source");
            for (index, line) in source.lines().enumerate() {
                if line.contains("spawn_blocking") {
                    offenders.push(format!("{}:{}", path.display(), index + 1));
                }
            }
        }
    }

    assert!(
        offenders.is_empty(),
        "A tool runs a driver call on a raw `spawn_blocking`, so cancelling the MCP request \
         neither stops it nor reports that it keeps running. Run it through \
         `crate::execution::run_driver_work` (or `DbFluxServer::execute_connection_blocking`) \
         with `DriverWork::Cancellable` for reads and metadata or \
         `DriverWork::PointOfNoReturn` for anything that changes data: {offenders:#?}"
    );
}

/// The `ALTER TABLE` planner path executes its prepared statements inside the
/// tool, so it must reach them through the point of no return.
#[test]
fn alter_table_planner_path_enters_the_point_of_no_return() {
    let source = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/tools/ddl.rs"),
    )
    .expect("read src/tools/ddl.rs");

    let planner_path = source
        .split("async fn alter_table_impl(")
        .nth(1)
        .expect("alter_table_impl exists in src/tools/ddl.rs")
        .split("async fn create_index_impl(")
        .next()
        .expect("create_index_impl follows alter_table_impl");

    assert!(
        planner_path.contains("prepared"),
        "the guard expects the planner path to prepare statements: src/tools/ddl.rs"
    );
    assert!(
        planner_path.contains("DriverWork::PointOfNoReturn"),
        "the ALTER TABLE planner executes DDL: run it with `DriverWork::PointOfNoReturn`, \
         otherwise a cancel claims it stopped a statement the driver cannot stop"
    );
    assert!(
        !planner_path.contains("DriverWork::Cancellable"),
        "the ALTER TABLE planner path both reads and executes; it must not be cancellable as \
         a whole, because its statements are already sent once the planner runs"
    );
}
