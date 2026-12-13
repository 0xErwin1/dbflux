//! The statement registry's end (F17): statements stop with their
//! connection.

use std::sync::Arc;

use crate::operator::tasks::{StatementTasks, run_to_completion};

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
