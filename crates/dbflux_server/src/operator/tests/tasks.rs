//! The statement registry's end (F17): statements stop with their
//! connection.

use std::sync::Arc;
use std::time::Duration;

use crate::operator::tasks::{StatementTasks, run_after_cancellable_stage, run_to_completion};
use crate::operator::{
    Answered, OperatorResponse, SharedWriter, send_answered_releasing_admission,
};
use dbflux_mcp_server::daemon::{IdleDeadline, IdleTimeout};

#[tokio::test]
async fn dropping_the_statement_registry_aborts_the_tasks_it_tracks() {
    let tasks = StatementTasks::default();
    let alive = Arc::new(());
    let held = Arc::clone(&alive);
    tasks.remember(tokio::spawn(async move {
        let _held = held;
        std::future::pending::<()>().await;
    }));
    assert_eq!(Arc::strong_count(&alive), 2, "the task holds the value");

    // The daemon's shutdown aborts the connection task, which drops this
    // registry with it.
    drop(tasks);

    for _ in 0..100 {
        if Arc::strong_count(&alive) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        Arc::strong_count(&alive),
        1,
        "the statement task was aborted, not left detached"
    );
}

#[tokio::test]
async fn a_pending_reply_keeps_its_admission_until_the_writer_is_held() {
    let (stream, peer) = tokio::net::UnixStream::pair().expect("a socket pair");
    let (read_half, write_half) = tokio::io::split(stream);
    drop(read_half);
    let deadline = IdleDeadline::new(Duration::from_secs(30));
    let writer: SharedWriter = Arc::new(tokio::sync::Mutex::new(IdleTimeout::shared(
        write_half, deadline,
    )));
    let tasks = StatementTasks::default();
    let admission = tasks.try_admit().expect("one admission");
    let guard = writer.lock().await;
    let task = tokio::spawn({
        let writer = Arc::clone(&writer);
        async move {
            send_answered_releasing_admission(
                &writer,
                Answered::from(OperatorResponse::error(1, "internal", "test reply")),
                admission,
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    assert_eq!(
        tasks.in_flight(),
        1,
        "the admission stays held while the task waits for the writer"
    );
    drop(guard);
    assert!(
        task.await.expect("the reply task finishes"),
        "the reply is written"
    );
    assert_eq!(
        tasks.in_flight(),
        0,
        "the admission is released with the writer held before writing"
    );
    drop(peer);
}

#[tokio::test]
async fn work_run_to_completion_finishes_when_its_caller_is_aborted() {
    let (finished_sender, finished_receiver) = tokio::sync::oneshot::channel();
    let (started_sender, started_receiver) = tokio::sync::oneshot::channel();
    let (release_sender, release_receiver) = tokio::sync::oneshot::channel::<()>();

    let caller = tokio::spawn(run_to_completion(async move {
        started_sender.send(()).ok();
        release_receiver.await.ok();
        finished_sender.send(()).ok();
    }));
    started_receiver.await.expect("the work started");
    // The caller is torn down mid-work, as a connection task is at shutdown.
    caller.abort();
    assert!(
        caller
            .await
            .expect_err("the caller was aborted")
            .is_cancelled()
    );

    release_sender
        .send(())
        .expect("the work is still waiting for its release");
    finished_receiver
        .await
        .expect("the work ran to its end without its caller");
}

#[tokio::test]
async fn work_run_to_completion_returns_its_value() {
    assert_eq!(run_to_completion(async { 7 }).await.ok(), Some(7));
}

#[tokio::test]
async fn a_statement_aborted_before_dispatch_never_reaches_the_driver() {
    let (waiting_sender, waiting_receiver) = tokio::sync::oneshot::channel();
    let (release_sender, release_receiver) = tokio::sync::oneshot::channel::<()>();
    let driver_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));

    let calls = Arc::clone(&driver_calls);
    let caller = tokio::spawn(run_after_cancellable_stage(
        async move {
            // Lazy connection setup: parked until the peer is gone.
            waiting_sender.send(()).ok();
            release_receiver.await.ok();
        },
        move |()| async move {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        },
    ));
    waiting_receiver.await.expect("the setup started");
    caller.abort();
    assert!(caller.await.expect_err("aborted").is_cancelled());

    // The setup would finish now; the statement must not follow it.
    release_sender.send(()).ok();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        driver_calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "no statement reached the driver after its connection was gone"
    );
}

#[tokio::test]
async fn a_statement_aborted_after_dispatch_completes_with_its_audit_row() {
    let (dispatched_sender, dispatched_receiver) = tokio::sync::oneshot::channel();
    let (release_sender, release_receiver) = tokio::sync::oneshot::channel::<()>();
    let (row_sender, row_receiver) = tokio::sync::oneshot::channel();

    let caller = tokio::spawn(run_after_cancellable_stage(
        async {},
        move |()| async move {
            dispatched_sender.send(()).ok();
            release_receiver.await.ok();
            row_sender.send("audit row").ok();
        },
    ));
    dispatched_receiver
        .await
        .expect("the statement was dispatched");
    caller.abort();
    assert!(caller.await.expect_err("aborted").is_cancelled());

    release_sender
        .send(())
        .expect("the dispatch is still waiting");
    assert_eq!(
        row_receiver.await.expect("the audit row is written"),
        "audit row"
    );
}
