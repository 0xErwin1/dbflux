use super::{
    EXECUTION_POLL_TIMEOUT, MAX_TRACKED_EXECUTIONS, McpExecutionRegistration, McpExecutions,
    SyncSummary,
};
use dbflux_core::{
    CancelOutcome, CancelRequestOutcome, TaskId, TaskKind, TaskManager, TaskStatus, TaskTarget,
};
use dbflux_ipc::protocol::{McpCancelOutcome, McpExecutionState, McpExecutionStatus};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

fn registration(profile_id: Uuid) -> McpExecutionRegistration {
    McpExecutionRegistration {
        execution_id: Uuid::now_v7(),
        client_id: "claude-code".to_string(),
        tool: "select_data".to_string(),
        connection_id: Some(profile_id.to_string()),
        profile_name: Some("Local".to_string()),
    }
}

/// A tracked execution and the task the UI loop started for it.
struct Fixture {
    executions: Arc<McpExecutions>,
    tasks: TaskManager,
    execution_id: Uuid,
    task_id: TaskId,
    profile_id: Uuid,
    now: Instant,
}

impl Fixture {
    fn new() -> Self {
        let profile_id = Uuid::new_v4();
        let executions = Arc::new(McpExecutions::new());
        let registration = registration(profile_id);
        let execution_id = registration.execution_id;
        let mut tasks = TaskManager::new();
        let now = Instant::now();

        assert!(
            executions.register(registration, now),
            "a registration is tracked"
        );
        let summary = executions.sync(&mut tasks, now);
        assert_eq!(
            summary,
            SyncSummary {
                started: 1,
                updated: 0,
                settled: 0
            }
        );

        let task_id = tasks
            .recent_tasks(1)
            .first()
            .map(|task| task.id)
            .expect("the panel shows the call");

        Self {
            executions,
            tasks,
            execution_id,
            task_id,
            profile_id,
            now,
        }
    }

    fn status(&self) -> TaskStatus {
        self.tasks.get(self.task_id).expect("task exists").status
    }

    fn poll(&mut self, state: McpExecutionState, outcome: Option<McpCancelOutcome>) -> bool {
        self.executions
            .poll(self.execution_id, state, outcome, self.now)
    }

    fn sync(&mut self) -> SyncSummary {
        self.executions.sync(&mut self.tasks, self.now)
    }
}

#[test]
fn a_registration_starts_one_row_with_the_profile_and_the_client() {
    let fixture = Fixture::new();
    let task = fixture.tasks.get(fixture.task_id).expect("task exists");

    assert_eq!(task.kind, TaskKind::McpTool);
    assert_eq!(task.description, "MCP · select_data");
    assert_eq!(task.status, TaskStatus::Running);
    assert!(task.is_cancellable, "a running call offers its cancel");
    assert_eq!(
        task.target,
        Some(TaskTarget::connection(fixture.profile_id))
    );
    assert_eq!(task.target_label.as_deref(), Some("Local"));
    assert_eq!(task.details.as_deref(), Some("MCP client: claude-code"));
}

#[test]
fn a_re_registration_refreshes_the_row_instead_of_adding_a_second_one() {
    let mut fixture = Fixture::new();
    let profile_id = fixture.profile_id;
    let refreshed = McpExecutionRegistration {
        execution_id: fixture.execution_id,
        ..registration(profile_id)
    };

    assert!(fixture.executions.register(refreshed, fixture.now));
    assert_eq!(fixture.sync(), SyncSummary::default());

    assert_eq!(fixture.tasks.recent_tasks(usize::MAX).len(), 1);
    assert_eq!(fixture.task_id, fixture.tasks.recent_tasks(1)[0].id);
    assert_eq!(fixture.status(), TaskStatus::Running);
}

#[test]
fn a_call_without_a_known_profile_keeps_its_display_name() {
    let executions = Arc::new(McpExecutions::new());
    let now = Instant::now();
    let registration = McpExecutionRegistration {
        connection_id: None,
        profile_name: None,
        ..registration(Uuid::new_v4())
    };
    let execution_id = registration.execution_id;
    executions.register(registration, now);

    let mut tasks = TaskManager::new();
    executions.sync(&mut tasks, now);

    let task = tasks.recent_tasks(1).first().cloned().expect("row");
    assert_eq!(task.status, TaskStatus::Running);
    assert_eq!(task.target, None);
    assert_eq!(task.target_label, None);
    assert_eq!(task.description, "MCP · select_data");
    assert!(
        !executions.poll(execution_id, McpExecutionState::Running, None, now),
        "nobody asked for a cancel"
    );
}

#[test]
fn the_cancel_the_user_asks_for_is_answered_to_the_next_poll() {
    let mut fixture = Fixture::new();

    assert_eq!(
        fixture.tasks.request_cancel(fixture.task_id),
        CancelRequestOutcome::Cancelling,
        "the row waits for the process to say whether it stopped"
    );
    assert_eq!(fixture.status(), TaskStatus::Cancelling);

    assert!(
        fixture.executions.poll(
            fixture.execution_id,
            McpExecutionState::Running,
            None,
            fixture.now
        ),
        "the process is told to stop the call"
    );
    assert!(
        !fixture.executions.poll(
            Uuid::new_v4(),
            McpExecutionState::Running,
            None,
            fixture.now
        ),
        "an unknown execution is never cancelled"
    );
}

#[test]
fn a_past_point_of_no_return_refusal_names_its_reason() {
    let mut fixture = Fixture::new();
    let reason = dbflux_i18n::t!("tasks_panel.mcp_point_of_no_return");

    assert!(
        !fixture.poll(McpExecutionState::PastPointOfNoReturn, None),
        "nobody asked for a cancel"
    );
    assert_eq!(
        fixture.sync(),
        SyncSummary {
            started: 0,
            updated: 1,
            settled: 0
        }
    );

    let task = fixture.tasks.get(fixture.task_id).expect("task exists");
    assert_eq!(task.status, TaskStatus::Running);
    assert!(!task.is_cancellable);
    assert_eq!(
        task.cancel_unavailable_reason.as_deref(),
        Some(reason.as_str())
    );
    assert_eq!(
        fixture.executions.request_cancel(fixture.execution_id),
        CancelOutcome::NotSupported {
            reason: reason.clone()
        }
    );
}

#[test]
fn a_cancel_the_process_does_not_support_returns_the_row_to_running_with_its_reason() {
    let mut fixture = Fixture::new();
    let reason = "SQLite runs this call on a shared connection";

    assert_eq!(
        fixture.tasks.request_cancel(fixture.task_id),
        CancelRequestOutcome::Cancelling,
        "the panel's cancel asks the process to stop the call"
    );
    assert_eq!(fixture.status(), TaskStatus::Cancelling);

    assert!(
        fixture.poll(
            McpExecutionState::Running,
            Some(McpCancelOutcome::NotSupported {
                reason: reason.to_string(),
            }),
        ),
        "the process picked up the cancel the panel asked for"
    );
    assert_eq!(
        fixture.sync(),
        SyncSummary {
            started: 0,
            updated: 1,
            settled: 0
        }
    );

    let task = fixture.tasks.get(fixture.task_id).expect("task exists");
    assert_eq!(task.status, TaskStatus::Running);
    assert!(!task.is_cancellable);
    assert_eq!(task.cancel_unavailable_reason.as_deref(), Some(reason));
}

#[test]
fn a_cancel_that_cannot_be_delivered_is_shown_and_never_reads_cancelled() {
    let mut fixture = Fixture::new();
    let reason = "The cancel request to SQLite failed: connection reset";

    assert_eq!(
        fixture.tasks.request_cancel(fixture.task_id),
        CancelRequestOutcome::Cancelling
    );
    assert!(
        fixture.poll(
            McpExecutionState::Running,
            Some(McpCancelOutcome::DeliveryFailed {
                reason: reason.to_string(),
            }),
        ),
        "the process picked up the cancel the panel asked for"
    );
    fixture.sync();

    let task = fixture.tasks.get(fixture.task_id).expect("task exists");
    assert_eq!(
        task.status,
        TaskStatus::Running,
        "a failed delivery is not a cancel"
    );
    assert!(!task.is_cancellable);
    assert_eq!(task.cancel_unavailable_reason.as_deref(), Some(reason));
    assert_eq!(
        fixture.executions.request_cancel(fixture.execution_id),
        CancelOutcome::NotSupported {
            reason: reason.to_string()
        },
        "the MCP cancel token is one-shot, so a delivery it already lost is never retried and \
         the row stays non-cancellable"
    );
}

#[test]
fn a_finish_settles_each_status_and_forgets_the_execution() {
    for (status, expected) in [
        (McpExecutionStatus::Completed, TaskStatus::Completed),
        (
            McpExecutionStatus::Failed,
            TaskStatus::Failed(dbflux_i18n::t!("tasks_panel.mcp_execution_failed")),
        ),
        (
            McpExecutionStatus::CancelledBeforeSend,
            TaskStatus::Cancelled,
        ),
    ] {
        let mut fixture = Fixture::new();

        assert!(
            fixture
                .executions
                .finish(fixture.execution_id, status, None)
        );
        assert_eq!(
            fixture.sync(),
            SyncSummary {
                started: 0,
                updated: 0,
                settled: 1
            }
        );
        assert_eq!(fixture.status(), expected);

        assert!(
            !fixture
                .executions
                .finish(fixture.execution_id, status, None),
            "a settled execution is no longer tracked"
        );
        assert!(
            !fixture.executions.poll(
                fixture.execution_id,
                McpExecutionState::Running,
                None,
                fixture.now
            ),
            "a settled execution offers no cancel"
        );
    }
}

#[test]
fn a_call_that_was_cancelled_from_outside_the_panel_still_settles_cancelled() {
    let mut fixture = Fixture::new();

    assert!(
        !fixture.executions.poll(
            fixture.execution_id,
            McpExecutionState::Running,
            None,
            fixture.now
        ),
        "nobody in the window asked for this"
    );
    fixture.executions.finish(
        fixture.execution_id,
        McpExecutionStatus::CancelledBeforeSend,
        Some(McpCancelOutcome::Stopped),
    );
    fixture.sync();

    assert_eq!(fixture.status(), TaskStatus::Cancelled);
}

#[test]
fn an_execution_whose_polls_stop_is_failed_with_that_reason() {
    let mut fixture = Fixture::new();

    fixture.now += EXECUTION_POLL_TIMEOUT;
    assert_eq!(
        fixture.sync(),
        SyncSummary::default(),
        "a poll exactly at the bound still counts"
    );

    assert!(!fixture.poll(McpExecutionState::Running, None));
    fixture.now += EXECUTION_POLL_TIMEOUT + Duration::from_millis(1);
    assert_eq!(
        fixture.sync(),
        SyncSummary {
            started: 0,
            updated: 0,
            settled: 1
        }
    );

    assert_eq!(
        fixture.status(),
        TaskStatus::Failed(dbflux_i18n::t!("tasks_panel.mcp_execution_lost"))
    );
    assert!(
        !fixture
            .executions
            .finish(fixture.execution_id, McpExecutionStatus::Completed, None),
        "the expired execution is forgotten"
    );
}

#[test]
fn a_window_that_tracks_enough_executions_refuses_more() {
    let executions = McpExecutions::new();
    let now = Instant::now();
    let mut tracked = Vec::new();

    for _ in 0..MAX_TRACKED_EXECUTIONS {
        let registration = registration(Uuid::new_v4());
        tracked.push((registration.execution_id, registration.profile_name.clone()));
        assert!(executions.register(registration, now));
    }

    assert!(
        !executions.register(registration(Uuid::new_v4()), now),
        "beyond the bound the process keeps its old behaviour"
    );
    let (known_id, known_profile) = tracked.first().cloned().expect("a tracked execution");
    assert!(
        executions.register(
            McpExecutionRegistration {
                execution_id: known_id,
                profile_name: known_profile,
                ..registration(Uuid::new_v4())
            },
            now
        ),
        "refreshing a known execution is not a new one"
    );
}

#[test]
fn a_cancel_after_the_finish_was_recorded_is_not_requested() {
    let mut fixture = Fixture::new();
    assert!(
        fixture
            .executions
            .finish(fixture.execution_id, McpExecutionStatus::Completed, None)
    );

    let outcome = fixture.executions.request_cancel(fixture.execution_id);

    assert!(
        matches!(&outcome, CancelOutcome::NotSupported { reason }
            if *reason == dbflux_i18n::t!("tasks_panel.mcp_cancel_already_finished")),
        "a finished call never claims a cancel: {outcome:?}"
    );
    fixture.executions.sync(&mut fixture.tasks, fixture.now);
    assert_eq!(fixture.status(), TaskStatus::Completed);
}

#[test]
fn a_failure_after_a_requested_cancel_says_a_cancel_was_requested() {
    let mut fixture = Fixture::new();
    assert!(matches!(
        fixture.executions.request_cancel(fixture.execution_id),
        CancelOutcome::Requested
    ));
    assert!(fixture.executions.finish(
        fixture.execution_id,
        McpExecutionStatus::Failed,
        Some(McpCancelOutcome::Requested)
    ));

    fixture.executions.sync(&mut fixture.tasks, fixture.now);

    assert_eq!(
        fixture.status(),
        TaskStatus::Failed(dbflux_i18n::t!(
            "tasks_panel.mcp_execution_failed_after_cancel"
        ))
    );
}

#[test]
fn a_panel_cancel_between_finish_and_sync_is_refused_with_its_reason_then_settles() {
    let mut fixture = Fixture::new();
    assert!(
        fixture
            .executions
            .finish(fixture.execution_id, McpExecutionStatus::Failed, None)
    );

    let reason = dbflux_i18n::t!("tasks_panel.mcp_cancel_already_finished");
    assert_eq!(
        fixture.tasks.request_cancel(fixture.task_id),
        CancelRequestOutcome::Refused {
            reason: reason.clone()
        }
    );
    let task = fixture.tasks.get(fixture.task_id).expect("task exists");
    assert_eq!(task.status, TaskStatus::Running);
    assert_eq!(
        task.cancel_unavailable_reason.as_deref(),
        Some(reason.as_str())
    );
    assert!(!task.is_cancellable);

    fixture.sync();
    assert_eq!(
        fixture.status(),
        TaskStatus::Failed(dbflux_i18n::t!("tasks_panel.mcp_execution_failed")),
        "a refused click is not a requested cancel"
    );
}

#[test]
fn a_finish_racing_a_cancel_never_claims_a_cancel_it_cannot_deliver() {
    for _ in 0..200 {
        let mut fixture = Fixture::new();
        let finisher = std::thread::spawn({
            let executions = fixture.executions.clone();
            let execution_id = fixture.execution_id;
            move || executions.finish(execution_id, McpExecutionStatus::Failed, None)
        });
        let outcome = fixture.tasks.request_cancel(fixture.task_id);
        assert!(finisher.join().expect("the finisher thread joins"));
        fixture.sync();

        let expected = match outcome {
            CancelRequestOutcome::Cancelling => "tasks_panel.mcp_execution_failed_after_cancel",
            CancelRequestOutcome::Refused { reason } => {
                assert_eq!(
                    reason,
                    dbflux_i18n::t!("tasks_panel.mcp_cancel_already_finished")
                );
                "tasks_panel.mcp_execution_failed"
            }
            other => panic!("unexpected cancel outcome {other:?}"),
        };
        assert_eq!(
            fixture.status(),
            TaskStatus::Failed(dbflux_i18n::t!(expected))
        );
    }
}
