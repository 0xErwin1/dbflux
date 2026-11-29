use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use dbflux_core::{
    CancelOutcome, Connection, ConnectionProfile, DbConfig, DbKind, DriverCapabilities,
};
use dbflux_test_support::FakeDriver;
use tokio_util::sync::CancellationToken;

use super::{
    CANCELLED_BEFORE_SEND, CANCELLED_STEP_SKIPPED, CancelTarget, Dispatch, DispatchOutcome,
    DriverWork, ToolExecution, run_dispatching, run_driver_work,
};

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
    assert_eq!(mutation, Err(CANCELLED_STEP_SKIPPED.to_string()));
    assert!(
        !mutation_ran.load(Ordering::SeqCst),
        "a cancelled call must not start a mutation"
    );
    assert!(!execution.is_past_point_of_no_return());
    assert!(
        !matches!(execution.cancel_outcome(), Some(CancelOutcome::Stopped)),
        "the read was sent, so the call cannot claim it stopped everything: {:?}",
        execution.cancel_outcome()
    );
}

/// S3/cancel before dispatch: a call that is still preparing is not past its
/// point of no return, so the panel keeps its Cancel and a cancel during the
/// preparation sends nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_a_mutations_preparation_sends_nothing() {
    let execution = ToolExecution::new(CancellationToken::new());
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let sent = Arc::new(AtomicBool::new(false));

    let running = tokio::spawn(execution.clone().scope({
        let sent = sent.clone();
        run_dispatching(
            CancelTarget::default(),
            DriverWork::PointOfNoReturn,
            move |dispatch: Dispatch| {
                // Everything before this point is the session open and the
                // statement preparation, which a cancel can still stop.
                if started_tx.send(()).is_err()
                    || release_rx.recv_timeout(Duration::from_secs(5)).is_err()
                {
                    return DispatchOutcome::Ran(Err("the test lost the call".to_string()));
                }
                if !dispatch.enter() {
                    return DispatchOutcome::NotDispatched {
                        cleanup_error: None,
                    };
                }
                sent.store(true, Ordering::SeqCst);
                DispatchOutcome::Ran(Ok("mutated"))
            },
        )
    }));
    tokio::task::block_in_place(|| started.recv_timeout(Duration::from_secs(5)))
        .expect("the call should reach its preparation");

    assert!(
        !execution.is_past_point_of_no_return(),
        "preparing a statement is not past the point of no return"
    );
    execution.cancel();
    release.send(()).expect("release the preparation");

    let result = running.await.expect("tool task should join");
    assert_eq!(result, Err(CANCELLED_BEFORE_SEND.to_string()));
    assert!(
        !sent.load(Ordering::SeqCst),
        "the cancelled mutation must not be sent"
    );
    assert!(!execution.is_past_point_of_no_return());
    assert_eq!(
        execution.cancel_outcome(),
        Some(CancelOutcome::Stopped),
        "nothing was sent, so the cancel is never reported as unsupported work"
    );
}

/// A read that is still queued in the blocking pool when the cancel arrives is
/// stopped before it runs, and reports that instead of the shared-connection
/// reason that applies only once the read is running.
#[test]
fn a_read_cancelled_while_queued_never_runs() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("the test runtime builds");

    runtime.block_on(async {
        let (driver, connection) = fake_connection(DbKind::Postgres);
        let (started_tx, started) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        let occupying = tokio::task::spawn_blocking(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        tokio::task::block_in_place(|| started.recv_timeout(Duration::from_secs(5)))
            .expect("the pool thread should be busy");

        let execution = ToolExecution::new(CancellationToken::new());
        let ran = Arc::new(AtomicBool::new(false));
        let running = tokio::spawn(execution.clone().scope(run_driver_work(
            CancelTarget::shared(connection),
            DriverWork::Cancellable,
            {
                let ran = ran.clone();
                move || ran.store(true, Ordering::SeqCst)
            },
        )));

        execution.cancel();
        // While the read waits for a thread, the cancel can only ask the shared
        // root, which must never be interrupted; the read then never runs.
        let queued = wait_for_cancel_outcome(&execution).await;
        assert!(
            matches!(&queued, CancelOutcome::NotSupported { reason } if reason.contains("shared connection")),
            "the queued read reports the shared-connection reason while it waits: {queued:?}"
        );
        release.send(()).expect("free the pool thread");
        occupying.await.expect("the occupying task finishes");

        let result = running.await.expect("tool task should join");
        assert_eq!(result, Err(CANCELLED_BEFORE_SEND.to_string()));
        assert!(
            !ran.load(Ordering::SeqCst),
            "a read cancelled while queued must not be sent"
        );
        assert_eq!(execution.cancel_outcome(), Some(CancelOutcome::Stopped));
        assert_eq!(
            driver.stats().cancel_active_calls,
            0,
            "cancelling a shared connection would stop another request's statement"
        );
    });
}

async fn wait_for_cancel_outcome(execution: &ToolExecution) -> CancelOutcome {
    for _ in 0..500 {
        if let Some(outcome) = execution.cancel_outcome() {
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the cancel outcome was not recorded within 5s");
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
            offenders.extend(spawn_blocking_calls(&path.display().to_string(), &source));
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

/// The guard reads call expressions, so explaining in a comment why a tool must
/// not use `spawn_blocking`, or naming it in a diagnostic message, is not a call
/// and neither the comment nor the message may fail it.
#[test]
fn the_spawn_blocking_guard_reads_call_expressions_only() {
    let source = r#"
// a comment that mentions spawn_blocking(f) is not a call
let message = "spawn_blocking(f) inside a diagnostic string";
/* a block comment
   mentions spawn_blocking(f) too */
fn minted() {
    tokio::task::spawn_blocking(move || 1);
}
fn with_generics() {
    tokio::task::spawn_blocking::<fn() -> u8>(|| 1);
}
let lifetime: &'static str = "\"";
"#;

    assert_eq!(
        spawn_blocking_calls("fixture.rs", source),
        vec!["fixture.rs:7".to_string(), "fixture.rs:10".to_string()],
        "only the two real calls are reported, with the lines they are on"
    );
}

/// The lines of `source` that call `spawn_blocking`, as `path:line`.
fn spawn_blocking_calls(path: &str, source: &str) -> Vec<String> {
    let code = code_without_comments_or_literals(source);

    code.lines()
        .enumerate()
        .filter(|(_, line)| calls_spawn_blocking(line))
        .map(|(index, _)| format!("{path}:{}", index + 1))
        .collect()
}

/// Whether `code` calls `spawn_blocking`, ignoring its mention as a name.
fn calls_spawn_blocking(code: &str) -> bool {
    const NAME: &str = "spawn_blocking";

    let mut rest = code;
    while let Some(position) = rest.find(NAME) {
        if starts_a_call(&rest[position + NAME.len()..]) {
            return true;
        }
        rest = &rest[position + NAME.len()..];
    }

    false
}

/// Whether the text right after a name is a call's argument list, optionally
/// after its generic arguments.
fn starts_a_call(after: &str) -> bool {
    let after = after.trim_start();
    if after.starts_with('(') {
        return true;
    }

    after.starts_with("::") && after.contains('(')
}

/// `source` without comments or string and character literals, with line
/// numbers preserved so a reported line matches the file.
fn code_without_comments_or_literals(source: &str) -> String {
    let characters: Vec<char> = source.chars().collect();
    let mut code = String::with_capacity(source.len());
    let mut index = 0;

    while index < characters.len() {
        match characters[index] {
            '/' if characters.get(index + 1) == Some(&'/') => {
                while index < characters.len() && characters[index] != '\n' {
                    index += 1;
                }
            }
            '/' if characters.get(index + 1) == Some(&'*') => {
                index += 2;
                let mut depth = 1usize;
                while index < characters.len() && depth > 0 {
                    match (characters[index], characters.get(index + 1)) {
                        ('/', Some('*')) => {
                            depth += 1;
                            index += 2;
                        }
                        ('*', Some('/')) => {
                            depth -= 1;
                            index += 2;
                        }
                        ('\n', _) => {
                            code.push('\n');
                            index += 1;
                        }
                        _ => index += 1,
                    }
                }
            }
            'r' if raw_string_hashes(&characters, index).is_some() => {
                index = skip_raw_string(&characters, index, &mut code);
            }
            '"' => {
                index += 1;
                while index < characters.len() {
                    match characters[index] {
                        '\\' => index += 2,
                        '\n' => {
                            code.push('\n');
                            index += 1;
                        }
                        '"' => {
                            index += 1;
                            break;
                        }
                        _ => index += 1,
                    }
                }
            }
            '\'' => index = skip_char_literal_or_lifetime(&characters, index, &mut code),
            character => {
                code.push(character);
                index += 1;
            }
        }
    }

    code
}

/// The number of `#` of a raw string starting at `index`, when one starts there.
fn raw_string_hashes(characters: &[char], index: usize) -> Option<usize> {
    let mut hashes = 0;
    while characters.get(index + 1 + hashes) == Some(&'#') {
        hashes += 1;
    }
    (characters.get(index + 1 + hashes) == Some(&'"')).then_some(hashes)
}

fn skip_raw_string(characters: &[char], index: usize, code: &mut String) -> usize {
    let hashes = raw_string_hashes(characters, index).unwrap_or_default();
    let mut cursor = index + 2 + hashes;
    while cursor < characters.len() {
        if characters[cursor] == '\n' {
            code.push('\n');
        }
        if characters[cursor] == '"' {
            let closing = (1..=hashes).all(|offset| characters.get(cursor + offset) == Some(&'#'));
            if closing {
                return cursor + 1 + hashes;
            }
        }
        cursor += 1;
    }
    cursor
}

/// Skips a character literal, or only its quote when it opens a lifetime.
fn skip_char_literal_or_lifetime(characters: &[char], index: usize, code: &mut String) -> usize {
    let end = match characters.get(index + 1) {
        // An escape closes after the escaped character.
        Some('\\') if characters.get(index + 3) == Some(&'\'') => Some(index + 4),
        Some(_) if characters.get(index + 2) == Some(&'\'') => Some(index + 3),
        _ => None,
    };

    match end {
        Some(end) => end.min(characters.len()),
        None => {
            // A lifetime such as `'static`: keep the quote and read on.
            code.push('\'');
            index + 1
        }
    }
}

/// Reading a table's metadata and preparing the plan happen inside the tool, so
/// the `ALTER TABLE` planner path must reach its prepared statements through its
/// own dispatch point, immediately before they are sent.
#[test]
fn alter_table_planner_path_dispatches_right_before_executing() {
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
        planner_path.contains("execute_connection_prepared"),
        "the ALTER TABLE planner executes DDL: run it through \
         `execute_connection_prepared`, whose closure enters the point of no return at the \
         statement it sends, so a cancel during the lookup or the preparation still sends \
         nothing"
    );
    assert!(
        planner_path.contains("DriverWork::PointOfNoReturn"),
        "the ALTER TABLE planner executes DDL, so its dispatch point is the point of no return"
    );
    assert!(
        !planner_path.contains("DriverWork::Cancellable"),
        "the ALTER TABLE planner path both reads and executes; it must not be cancellable as \
         a whole, because its statements are already sent once the planner runs"
    );

    let prepared = planner_path
        .find("prepare_alter(")
        .expect("the planner path prepares the statements it sends");
    let gate = planner_path
        .rfind("dispatch.enter()")
        .expect("the planner path enters its dispatch point");
    let executed = planner_path
        .find("prepared.execute()")
        .expect("the planner path executes the prepared statements");

    assert_eq!(
        planner_path.matches("dispatch.enter()").count(),
        1,
        "the planner path has one dispatch point, and it is the one before it sends"
    );
    assert!(
        prepared < gate && gate < executed,
        "the point of no return must be entered after the preparation and immediately before \
         `prepared.execute()`, so a cancelled preparation changes nothing"
    );
    assert!(
        planner_path.contains("SessionStep::Cancelled"),
        "a cancel that wins the dispatch point must report that it sent nothing"
    );
}

/// a write tool reads first (column types), then a cancel lands
/// while the write prepares. The write is never sent, so the outcome must not
/// claim statements were sent and keep running.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_during_write_preparation_after_read_is_not_reported_as_running() {
    let execution = ToolExecution::new(CancellationToken::new());
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let sent = Arc::new(AtomicBool::new(false));

    let running = tokio::spawn(execution.clone().scope({
        let sent = sent.clone();
        async move {
            let read =
                run_driver_work(CancelTarget::default(), DriverWork::Cancellable, || "cols").await;
            let write = run_dispatching(
                CancelTarget::default(),
                DriverWork::PointOfNoReturn,
                move |dispatch: Dispatch| {
                    if started_tx.send(()).is_err()
                        || release_rx.recv_timeout(Duration::from_secs(5)).is_err()
                    {
                        return DispatchOutcome::Ran(Err("lost".to_string()));
                    }
                    if !dispatch.enter() {
                        return DispatchOutcome::NotDispatched {
                            cleanup_error: None,
                        };
                    }
                    sent.store(true, Ordering::SeqCst);
                    DispatchOutcome::Ran(Ok("mutated"))
                },
            )
            .await;
            (read, write)
        }
    }));
    tokio::task::block_in_place(|| started.recv_timeout(Duration::from_secs(5)))
        .expect("the write should reach its preparation");
    execution.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    release.send(()).expect("release");

    let (read, write) = running.await.expect("join");
    assert_eq!(read, Ok("cols"));
    assert_eq!(write, Err(CANCELLED_STEP_SKIPPED.to_string()));
    assert!(!sent.load(Ordering::SeqCst), "the write must not be sent");
    assert!(!execution.is_past_point_of_no_return());
    let outcome = execution.cancel_outcome();
    assert!(
        !matches!(&outcome, Some(CancelOutcome::NotSupported { reason }) if reason.contains("already sent statements")),
        "the write was never sent, yet the outcome says it keeps running: {outcome:?}"
    );
}

/// the cancel lands between a completed read and the write call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_between_read_and_write_is_not_reported_as_running() {
    let execution = ToolExecution::new(CancellationToken::new());
    let sent = Arc::new(AtomicBool::new(false));
    let result = execution
        .clone()
        .scope({
            let execution = execution.clone();
            let sent = sent.clone();
            async move {
                let read =
                    run_driver_work(CancelTarget::default(), DriverWork::Cancellable, || "cols")
                        .await;
                execution.cancel();
                let write = run_driver_work(
                    CancelTarget::default(),
                    DriverWork::PointOfNoReturn,
                    move || {
                        sent.store(true, Ordering::SeqCst);
                    },
                )
                .await;
                (read, write)
            }
        })
        .await;
    assert_eq!(result.0, Ok("cols"));
    assert_eq!(result.1, Err(CANCELLED_STEP_SKIPPED.to_string()));
    assert!(!sent.load(Ordering::SeqCst));
    let outcome = execution.cancel_outcome();
    assert!(
        !matches!(&outcome, Some(CancelOutcome::NotSupported { reason }) if reason.contains("already sent statements")),
        "the write was never sent, yet the outcome says it keeps running: {outcome:?}"
    );
}

/// once dispatched, a later cancel reports NotSupported (sticky PNR).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_after_dispatch_reports_not_supported() {
    let execution = ToolExecution::new(CancellationToken::new());
    let (sent_tx, sent_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let running = tokio::spawn(execution.clone().scope(run_driver_work(
        CancelTarget::default(),
        DriverWork::PointOfNoReturn,
        move || {
            let _sent = sent_tx.send(());
            release_rx.recv_timeout(Duration::from_secs(5)).is_ok()
        },
    )));
    tokio::task::block_in_place(|| sent_rx.recv_timeout(Duration::from_secs(5))).expect("sent");
    assert!(execution.is_past_point_of_no_return());
    execution.cancel();
    wait_for(|| execution.cancel_outcome().is_some()).await;
    release.send(()).expect("release");
    assert_eq!(running.await.expect("join"), Ok(true));
    assert!(
        matches!(execution.cancel_outcome(), Some(CancelOutcome::NotSupported { reason }) if reason.contains("already sent statements"))
    );
}
