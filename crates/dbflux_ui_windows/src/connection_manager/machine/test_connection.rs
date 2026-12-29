//! Test connection, run by the machine, with the result shown as a local one.

use std::time::Duration;

use dbflux_app::machine_links::{SignInAudit, SignInProgress};
use dbflux_core::{CancelPolicy, CancelToken, ConnectionProfile, PipelineState, TaskKind};
use dbflux_core::{TaskId, TaskRequest, TaskTarget, TestConnectionResult};
use dbflux_driver_remote::sanitize_machine_text;
use dbflux_ipc::daemon_socket::{OperatorReply, ProfileUpdate};
use dbflux_machine_link::{AdminRefusal, TestResult, cancel_test_op, read_test, test_op};
use dbflux_ui_base::machine_text::refusal_lines;
use dbflux_ui_base::machine_text::{sign_in_failure_text, waiting_for_login};
use dbflux_ui_base::{AppStateChanged, AppStateEntity, MachineSignInRequested};
use futures::future::{Either, select};
use gpui::{AsyncApp, Context, Entity, Task, Window};

use super::MachineTarget;
use crate::connection_manager::ConnectionManagerWindow;
use crate::connection_manager::form::{TestConnectionOrchestrationResult, TestSettlement};

/// The test the window waits for. Dropping it, with the window or for a
/// newer test, ends it on the machine.
pub(super) struct RunningTest {
    test_id: String,
    cancel: CancelToken,
}

impl Drop for RunningTest {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

enum Answer {
    Tested(TestResult),
    Cancelled,
}

/// How long before a cancel the machine did not take is sent again.
const CANCEL_RETRY: Duration = Duration::from_millis(500);

struct Test {
    app_state: Entity<AppStateEntity>,
    task_id: TaskId,
    target: MachineTarget,
    test_id: String,
    stored: bool,
    profile_id: uuid::Uuid,
    profile_name: String,
    cancel: CancelToken,
}

impl Test {
    /// Sends the settings once and waits for the machine's answer. After a
    /// cancel it waits until the machine stopped.
    async fn send(&self, settings: ProfileUpdate, cx: &mut AsyncApp) -> Answer {
        if self.cancel.is_cancelled() {
            return Answer::Cancelled;
        }
        let request = self.target.host.request(
            &self.target.machine_id,
            test_op(&self.test_id, self.stored, settings),
        );
        let answered = cx.background_executor().spawn(async move {
            match request.await {
                Ok(Ok(reply)) => read_test(&reply),
                Ok(Err(error)) => failed(AdminRefusal::unreachable(error.to_string())),
                Err(error) => failed(AdminRefusal::unreachable(error.to_string())),
            }
        });

        match select(answered, Box::pin(self.cancel.cancelled())).await {
            Either::Left((tested, _)) => Answer::Tested(tested),
            Either::Right((_, answered)) => {
                self.stop(answered, cx).await;
                Answer::Cancelled
            }
        }
    }

    /// Tells the machine to end the test until it has, by the cancel's reply
    /// or by the test's own, which a lost link also ends. A cancel that
    /// arrives before the test is refused, so it is sent again.
    async fn stop(&self, mut answered: Task<TestResult>, cx: &mut AsyncApp) {
        // Also when the window was closed, which no one asked the task list.
        self.app_state.update(cx, |state, cx| {
            state.cancel_task(self.task_id);
            cx.emit(AppStateChanged);
        });

        loop {
            let request = self
                .target
                .host
                .request(&self.target.machine_id, cancel_test_op(&self.test_id));
            let reply = cx.background_executor().spawn(request);
            let pending = match select(answered, reply).await {
                Either::Left(_) => return,
                Either::Right((reply, pending)) => {
                    match reply {
                        Ok(Ok(OperatorReply::ProfileTestCancelled { .. })) => return,
                        Ok(Ok(refused)) => log::debug!("the test is not cancelled: {refused:?}"),
                        Ok(Err(error)) => {
                            log::warn!("the machine was not told to stop the test: {error}")
                        }
                        Err(error) => {
                            log::warn!("the machine was not told to stop the test: {error}")
                        }
                    }
                    pending
                }
            };
            let pause = cx.background_executor().timer(CANCEL_RETRY);
            answered = match select(pending, pause).await {
                Either::Left(_) => return,
                Either::Right((_, pending)) => pending,
            };
        }
    }

    /// Waits on the machine's login behind the sign-in dialog. `Ok(true)` once
    /// signed in, `Ok(false)` when it was cancelled.
    async fn sign_in(&self, auth_profile: &str, cx: &mut AsyncApp) -> Result<bool, String> {
        let (state_tx, watcher) = dbflux_core::pipeline_state_channel();
        let notices = cx.update(|cx| {
            let notices = self.app_state.read(cx).remote_audit_notices().clone();
            self.app_state.update(cx, |state, cx| {
                state.await_form_test_sign_in(self.profile_id, self.task_id);
                cx.emit(MachineSignInRequested {
                    profile_id: self.profile_id,
                    profile_name: self.profile_name.clone(),
                    machine_name: self.target.machine_name.clone(),
                    watcher,
                });
            });
            notices
        });
        let publish = |state: PipelineState| {
            if state_tx.send(state).is_err() {
                log::debug!("the sign-in dialog is gone");
            }
        };
        publish(waiting_for_login(None));

        let audit = SignInAudit {
            machine_name: self.target.machine_name.clone(),
            notices,
        };
        let (mut wait, run) = self.target.host.join_sign_in(
            &self.target.machine_id,
            auth_profile,
            self.profile_id,
            audit,
        );
        if let Some(run) = run {
            cx.background_executor().spawn(run).detach();
        }
        loop {
            match wait.next(&self.cancel).await {
                SignInProgress::Starting => {}
                SignInProgress::Approve(url) => publish(waiting_for_login(Some(url.expose()))),
                SignInProgress::SignedIn => {
                    publish(PipelineState::Connected);
                    return Ok(true);
                }
                SignInProgress::Cancelled => {
                    publish(PipelineState::Cancelled);
                    return Ok(false);
                }
                SignInProgress::Failed(failure) => {
                    let reason = sign_in_failure_text(failure, &self.target.machine_name);
                    publish(PipelineState::Failed {
                        stage: "authentication".to_string(),
                        error: reason.clone(),
                    });
                    return Err(reason);
                }
            }
        }
    }

    /// `None` when the test was cancelled.
    async fn run(
        &self,
        settings: ProfileUpdate,
        cx: &mut AsyncApp,
    ) -> Option<Result<Option<u64>, String>> {
        let mut signed_in = false;
        loop {
            let tested = match self.send(settings.clone(), cx).await {
                Answer::Tested(tested) => tested,
                Answer::Cancelled => return None,
            };
            match tested {
                TestResult::Succeeded { rtt_ms } => return Some(Ok(rtt_ms)),
                TestResult::Failed { refusal, .. } => {
                    return Some(Err(
                        refusal_lines(&refusal, &self.target.machine_name).join("\n")
                    ));
                }
                TestResult::LoginRequired {
                    auth_profile,
                    message,
                } => {
                    if signed_in || !self.target.host.supports_sign_in(&self.target.machine_id) {
                        return Some(Err(sanitize_machine_text(&message)));
                    }
                    match self.sign_in(&auth_profile, cx).await {
                        Ok(true) => signed_in = true,
                        Ok(false) => return None,
                        Err(reason) => return Some(Err(reason)),
                    }
                }
            }
        }
    }
}

fn failed(refusal: AdminRefusal) -> TestResult {
    TestResult::Failed {
        refusal,
        file_kind: None,
    }
}

fn settlement(profile_name: String, result: Result<Option<u64>, String>) -> TestSettlement {
    TestSettlement {
        profile_name,
        probe_failure: result.as_ref().err().cloned(),
        result: result.map(|rtt_ms| TestConnectionOrchestrationResult {
            test_result: TestConnectionResult {
                rtt_ms,
                ..Default::default()
            },
            warnings: Vec::new(),
        }),
        hook_failure: None,
        cleanup_failure: None,
        ssh_target: None,
    }
}

impl ConnectionManagerWindow {
    pub(in crate::connection_manager) fn test_on_machine(
        &mut self,
        profile: ConnectionProfile,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(machine) = &self.machine else {
            return;
        };
        let target = machine.target.clone();
        let stored = machine.remote_id.is_some();
        let (profile_id, profile_name) = (profile.id, profile.name.clone());
        let pending = self.gather_for_machine(profile, false, cx);
        let app_state = self.app_state.clone();
        let task = app_state.update(cx, |state, cx| {
            let task = state.start_task_handle(
                TaskRequest::new(
                    TaskKind::TestConnection,
                    dbflux_i18n::t!("form.task.test_connection", name = profile_name.as_str()),
                )
                .target(TaskTarget {
                    profile_id,
                    database: None,
                })
                .target_label(profile_name.as_str())
                .policy(CancelPolicy::WorkerAcknowledged),
            );
            cx.emit(AppStateChanged);
            task
        });
        let task_id = task.id();
        let test = Test {
            app_state: app_state.clone(),
            task_id,
            target,
            test_id: uuid::Uuid::new_v4().to_string(),
            stored,
            profile_id,
            profile_name: profile_name.clone(),
            cancel: task.token().clone(),
        };
        if let Some(machine) = &mut self.machine {
            machine.test = Some(RunningTest {
                test_id: test.test_id.clone(),
                cancel: test.cancel.clone(),
            });
        }

        cx.spawn(async move |this, cx| {
            let resolved = cx
                .background_executor()
                .spawn(async move { pending.resolve() })
                .await;
            let result = match resolved {
                Ok(settings) => test.run(settings, cx).await,
                Err(unsent) => Some(Err(unsent.lines.join("\n"))),
            };

            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    match &result {
                        None => {
                            state.cancel_task(task_id);
                            state.acknowledge_task_cancelled(task_id);
                        }
                        Some(Ok(_)) => state.complete_task(task_id),
                        Some(Err(error)) => state.fail_task(task_id, error.clone()),
                    }
                    cx.emit(AppStateChanged);
                });
                this.update(cx, |this, cx| {
                    this.finish_machine_test(&test.test_id, profile_name, result, cx);
                })
                .ok();
            });
        })
        .detach();
    }

    fn finish_machine_test(
        &mut self,
        test_id: &str,
        profile_name: String,
        result: Option<Result<Option<u64>, String>>,
        cx: &mut Context<Self>,
    ) {
        let Some(machine) = &mut self.machine else {
            return;
        };
        if machine
            .test
            .as_ref()
            .is_none_or(|running| running.test_id != test_id)
        {
            return;
        }
        machine.test = None;
        match result {
            Some(result) => {
                self.apply_test_settlement(settlement(profile_name, result), false, cx);
            }
            None => {
                let empty = settlement(profile_name, Ok(None));
                self.apply_test_settlement(empty, true, cx);
            }
        }
    }
}
