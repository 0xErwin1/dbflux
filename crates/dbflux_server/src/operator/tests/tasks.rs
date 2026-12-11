//! The statement registry's end (F17): statements stop with their
//! connection.

use std::sync::Arc;

use crate::operator::tasks::StatementTasks;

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
