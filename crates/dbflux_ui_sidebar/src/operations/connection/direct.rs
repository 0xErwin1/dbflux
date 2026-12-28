//! The direct connect: a profile with no auth provider, value refs or access
//! method connects in one blocking driver call instead of the pipeline.
//!
//! It is the same attempt as the pipeline connect: a Connect parent task
//! with its stages registered up front, the same hook phases, and the same
//! settling through `fail_connect`, `cancel_connect` and `register_connection`.

use super::connect_prepare_error_toast;
use super::machine_sign_in::LoginRefused;
use crate::operations::connect_stages::{ConnectAttempt, ConnectOutcome, ConnectStage};
use crate::operations::pipeline::{
    ConnectFailure, ConnectRun, HookStage, PrepareStop, RegisteredConnection,
    abandon_cancelled_connect, admit_connect, fail_connect, publish_state,
    record_connect_failure_audit, record_connect_success_audit, register_connect_stages,
    start_stage,
};
use crate::*;
use dbflux_core::observability::actions::CONNECTION_CONNECTING;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{ConnectProfileParams, ConnectProfileResult, PipelineState};
use dbflux_ssh::is_passphrase_required_error_str;
use dbflux_ui_base::toast::PendingToast;
use dbflux_ui_base::user_error::ErrorKind;

/// Why a direct connect stopped before it started.
enum DirectStop {
    /// The connect was refused or skipped before a task started.
    Refused(PrepareStop),
    /// The profile could not be prepared; the toast says why.
    Failed(PendingToast),
}

/// Everything the direct connect needs once its task and stages exist.
struct DirectConnect {
    params: ConnectProfileParams,
    pre_connect_hooks: Vec<dbflux_core::ConnectionHook>,
    post_connect_hooks: Vec<dbflux_core::ConnectionHook>,
    hook_context: dbflux_core::HookContext,
    attempt: ConnectAttempt,
    cancel_token: dbflux_core::CancelToken,
    login_refused: LoginRefused,
}

/// What the user typed for this connect, kept for a retry.
struct DirectRetry {
    session_password: Option<SecretString>,
    last_attempt_failed: bool,
    /// Set by a machine's driver; never by a local one.
    login_refused: LoginRefused,
}

/// The SSH tunnel a failed passphrase belongs to, for the passphrase modal.
struct TunnelAuthPrompt {
    tunnel_id: Uuid,
    tunnel_name: String,
    host: String,
    port: u16,
    user: String,
}

fn admit_direct_connect(
    state: &mut dbflux_ui_base::AppStateEntity,
    profile_id: Uuid,
    passphrase: Option<&str>,
    password: Option<SecretString>,
    cx: &mut Context<dbflux_ui_base::AppStateEntity>,
) -> Result<DirectConnect, DirectStop> {
    if state.is_task_target_claimed(&dbflux_core::TaskTarget::connection(profile_id)) {
        return Err(DirectStop::Refused(PrepareStop::Skipped(
            crate::labels::connection_already_pending_toast_label(),
        )));
    }

    let login_refused = LoginRefused::default();
    let result = if state.is_remote_profile(profile_id) {
        state.prepare_connect_remote_profile(profile_id, login_refused.clone())
    } else {
        state.prepare_connect_profile_with_secrets(profile_id, passphrase, password)
    };

    let params = match result {
        Ok(params) => params,
        Err(error) => {
            let diagnostic = error
                .socket_id()
                .and_then(|socket_id| state.external_driver_diagnostic(socket_id))
                .cloned();
            let toast = connect_prepare_error_toast(&error, diagnostic.as_ref());
            state.record_connect_failure(profile_id, toast.message.clone());
            return Err(DirectStop::Failed(toast));
        }
    };

    let handle = admit_connect(state, profile_id, crate::labels::connecting_task_label)
        .map_err(DirectStop::Refused)?;
    let hook_execution = params.prepare_hooks(state.resolve_profile_hooks(&params.profile));
    let attempt =
        register_connect_stages(state, &params.profile, None, &hook_execution.hooks, &handle);
    cx.emit(AppStateChanged);

    Ok(DirectConnect {
        params,
        pre_connect_hooks: hook_execution.hooks.pre_connect,
        post_connect_hooks: hook_execution.hooks.post_connect,
        hook_context: hook_execution.context,
        attempt,
        cancel_token: handle.token().clone(),
        login_refused,
    })
}

impl Sidebar {
    /// Connects a profile that needs no pipeline. `password` is the one typed
    /// into the connect prompt; it serves the whole live session.
    pub(super) fn connect_directly(
        &mut self,
        profile_id: Uuid,
        override_passphrase: Option<String>,
        last_attempt_failed: bool,
        password: Option<SecretString>,
        cx: &mut Context<Self>,
    ) {
        let retry_password = password.clone();
        let admitted = self.app_state.update(cx, |state, cx| {
            admit_direct_connect(
                state,
                profile_id,
                override_passphrase.as_deref(),
                password,
                cx,
            )
        });

        let DirectConnect {
            params,
            pre_connect_hooks,
            post_connect_hooks,
            hook_context,
            attempt,
            cancel_token,
            login_refused,
        } = match admitted {
            Ok(connect) => connect,
            Err(DirectStop::Refused(stop)) => {
                self.settle_prepare_stop(profile_id, stop, cx);
                return;
            }
            Err(DirectStop::Failed(toast)) => {
                // Same seam as the pipeline's preparation failures: one
                // report with its audit row and status-bar badge.
                let error = self.offer_diagnose_for_known_profile(
                    dbflux_ui_base::user_error::UserFacingError::new(
                        dbflux_ui_base::user_error::ErrorKind::Config,
                        toast.message,
                    ),
                    profile_id,
                    cx,
                );
                dbflux_ui_base::user_error::report_error(error, cx);
                self.refresh_tree(cx);
                cx.notify();
                return;
            }
        };

        self.refresh_tree(cx);

        // Nobody follows the progress of a direct connect: the receiver is
        // dropped and publishing the state is a no-op.
        let (state_tx, _watcher) = dbflux_core::pipeline_state_channel();

        let mut run = ConnectRun {
            app_state: self.app_state.clone(),
            sidebar: cx.entity().clone(),
            attempt,
            state_tx,
            cancel_token,
            profile_id,
            profile_name: params.profile.name.clone(),
            hook_context,
        };
        let retry = DirectRetry {
            session_password: retry_password,
            last_attempt_failed,
            login_refused,
        };

        cx.spawn(async move |_this, cx| {
            run.execute_direct(params, pre_connect_hooks, post_connect_hooks, retry, cx)
                .await
        })
        .detach();
    }
}

impl ConnectRun {
    async fn execute_direct(
        &mut self,
        params: ConnectProfileParams,
        pre_connect_hooks: Vec<dbflux_core::ConnectionHook>,
        post_connect_hooks: Vec<dbflux_core::ConnectionHook>,
        retry: DirectRetry,
        cx: &mut gpui::AsyncApp,
    ) {
        let Some(mut hook_warnings) = self
            .run_hooks(HookStage::pre_connect(), pre_connect_hooks, cx)
            .await
        else {
            return;
        };

        self.record_connecting_audit(&params, cx);

        let session_password = retry.session_password.clone();
        let Some(connected) = self.connect_direct(params, retry, cx).await else {
            return;
        };

        let Some(warnings) = self
            .run_hooks(HookStage::post_connect(), post_connect_hooks, cx)
            .await
        else {
            return;
        };
        hook_warnings.extend(warnings);

        // A cancel that arrived while the connection opened or the
        // post-connect hooks ran must not leave it open: drop it instead of
        // registering a connection the user already cancelled.
        if self.cancel_token.is_cancelled() {
            drop(connected);
            abandon_cancelled_connect(
                &self.app_state,
                &self.sidebar,
                &self.attempt,
                &self.state_tx,
                cx,
            );
            return;
        }

        publish_state(&self.state_tx, PipelineState::Connected);
        record_connect_success_audit(
            &self.app_state,
            self.profile_id,
            &connected.profile.name,
            connected.profile.driver_id.clone(),
            cx,
        );

        self.register_connection(
            RegisteredConnection {
                profile: connected.profile,
                connection: connected.connection,
                schema: connected.schema,
                tunnel_handle: connected.proxy_tunnel,
                probe: Some(connected.probe),
            },
            &hook_warnings,
            session_password,
            None,
            cx,
        );
    }

    fn record_connecting_audit(&self, params: &ConnectProfileParams, cx: &mut gpui::AsyncApp) {
        let started_ms = dbflux_core::chrono::Utc::now().timestamp_millis();
        let database = self.hook_context.database.clone();
        let driver_id = self.hook_context.db_kind.clone();
        let profile_id = self.profile_id;
        let summary = format!("Connecting to '{}'", params.profile.name);

        cx.update(|cx| {
            self.app_state.update(cx, |state, _cx| {
                if let Err(e) = state.audit_service().record(
                    dbflux_core::observability::EventRecord::new(
                        started_ms,
                        dbflux_core::observability::EventSeverity::Info,
                        dbflux_core::observability::EventCategory::Connection,
                        dbflux_core::observability::EventOutcome::Pending,
                    )
                    .with_typed_action(CONNECTION_CONNECTING)
                    .with_summary(summary)
                    .with_origin(dbflux_core::observability::EventOrigin::local())
                    .with_actor_id("local")
                    .with_connection_context(
                        profile_id.to_string(),
                        database.as_deref().unwrap_or(""),
                        driver_id,
                    )
                    .with_environment(state.environment_audit(profile_id, None).as_ref()),
                ) {
                    log::warn!("Failed to record connection_connecting audit event: {}", e);
                }
            });
        });
    }

    /// Opens the connection and fetches its schema, one blocking call with no
    /// way to interrupt it. A cancel that arrives meanwhile leaves the stage
    /// `Cancelling`; the result is dropped and the stage reads `Cancelled`
    /// only then. A machine that refuses for want of a login is signed in and
    /// asked once more. `None` when the attempt stopped here, which is settled
    /// by then.
    async fn connect_direct(
        &mut self,
        params: ConnectProfileParams,
        retry: DirectRetry,
        cx: &mut gpui::AsyncApp,
    ) -> Option<ConnectProfileResult> {
        let driver_id = params.profile.driver_id.clone();

        start_stage(
            &self.app_state,
            &self.attempt,
            ConnectStage::ConnectingDriver,
            cx,
        );
        let mut result = self.open_direct(params, cx).await?;

        if result.is_err()
            && let Some(auth_profile) = retry.login_refused.get()
            && let Some(machine) = self.signing_machine(cx)
        {
            self.sign_machine_in(machine, auth_profile, cx).await?;
            if self.cancel_token.is_cancelled() {
                abandon_cancelled_connect(
                    &self.app_state,
                    &self.sidebar,
                    &self.attempt,
                    &self.state_tx,
                    cx,
                );
                return None;
            }
            let prepared = cx.update(|cx| {
                self.app_state
                    .read(cx)
                    .prepare_connect_remote_profile(self.profile_id, LoginRefused::default())
            });
            result = match prepared {
                Ok(params) => self.open_direct(params, cx).await?,
                Err(error) => Err(error.to_string()),
            };
        }

        match result {
            Ok(connected) => Some(connected),
            Err(error) => {
                self.fail_driver_connect(error, driver_id, retry, cx);
                None
            }
        }
    }

    /// One blocking connect. `None` when the attempt was cancelled meanwhile.
    async fn open_direct(
        &self,
        params: ConnectProfileParams,
        cx: &mut gpui::AsyncApp,
    ) -> Option<Result<ConnectProfileResult, String>> {
        let result = cx
            .background_executor()
            .spawn(async move { params.execute(Some(dbflux_app::proxy::create_proxy_tunnel)) })
            .await;

        if self.cancel_token.is_cancelled() {
            log::info!("Connection task was cancelled, discarding result");
            drop(result);
            abandon_cancelled_connect(
                &self.app_state,
                &self.sidebar,
                &self.attempt,
                &self.state_tx,
                cx,
            );
            return None;
        }

        Some(result)
    }

    /// Settles a failed driver connect. A passphrase failure asks for the
    /// passphrase again instead of reporting the error, when the profile's
    /// tunnel is known.
    fn fail_driver_connect(
        &self,
        error: String,
        driver_id: Option<String>,
        retry: DirectRetry,
        cx: &mut gpui::AsyncApp,
    ) {
        let is_passphrase_error = is_passphrase_required_error_str(&error);

        publish_state(
            &self.state_tx,
            PipelineState::Failed {
                stage: "driver_connect".to_string(),
                error: error.clone(),
            },
        );
        record_connect_failure_audit(
            &self.app_state,
            self.profile_id,
            &self.profile_name,
            driver_id,
            &error,
            cx,
        );

        let prompt = is_passphrase_error
            .then(|| self.evict_passphrase_and_find_tunnel(cx))
            .flatten();

        let Some(prompt) = prompt else {
            let mut failure =
                ConnectFailure::new(ErrorKind::Driver, error).at(ConnectStage::ConnectingDriver);
            if !is_passphrase_error {
                failure = failure.forgetting_password();
            }
            fail_connect(&self.app_state, &self.sidebar, &self.attempt, failure, cx);
            return;
        };

        let profile_id = self.profile_id;

        cx.update(|cx| {
            self.app_state.update(cx, |state, cx| {
                self.attempt.finish(
                    state,
                    ConnectOutcome::Failed {
                        error: &error,
                        stage: Some(ConnectStage::ConnectingDriver),
                    },
                );
                state.record_connect_failure(profile_id, error.clone());
                cx.emit(AppStateChanged);
                cx.notify();
            });

            self.sidebar.update(cx, |sidebar, cx| {
                sidebar.pending_tunnel_auth_profile_id = Some(profile_id);
                sidebar.pending_tunnel_auth_password = retry.session_password;
                cx.emit(SidebarEvent::RequestTunnelAuth {
                    profile_id,
                    tunnel_id: prompt.tunnel_id,
                    tunnel_name: prompt.tunnel_name,
                    host: prompt.host,
                    port: prompt.port,
                    user: prompt.user,
                    last_attempt_failed: retry.last_attempt_failed,
                });
                sidebar.refresh_tree(cx);
            });
        });
    }

    /// Drops the cached passphrase, which is wrong or was never supplied, so
    /// it cannot block a future prompt, and finds the tunnel to ask about.
    fn evict_passphrase_and_find_tunnel(
        &self,
        cx: &mut gpui::AsyncApp,
    ) -> Option<TunnelAuthPrompt> {
        let profile_id = self.profile_id;

        cx.update(|cx| {
            self.app_state.update(cx, |state, _cx| {
                if let Some(tunnel_id) = state.ssh_tunnel_id_for_profile(profile_id)
                    && let Ok(mut guard) = state.session_passphrase_vault.write()
                {
                    guard.remove(&tunnel_id);
                }
            });

            let state = self.app_state.read(cx);
            let tunnel_id = state.ssh_tunnel_id_for_profile(profile_id)?;
            state
                .ssh_tunnel_profile(tunnel_id)
                .map(|tunnel| TunnelAuthPrompt {
                    tunnel_id,
                    tunnel_name: tunnel.name.clone(),
                    host: tunnel.config.host.clone(),
                    port: tunnel.config.port,
                    user: tunnel.config.user.clone(),
                })
        })
    }
}
