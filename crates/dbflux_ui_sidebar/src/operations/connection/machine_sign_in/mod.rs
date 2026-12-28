//! Signing a linked machine in when it refuses a connect for want of a login.
//!
//! The connect announces itself as a pipeline and publishes the same states a
//! local sign-in does, so the workspace's dialog, its cancel and its timeout
//! serve it unchanged.

#[cfg(test)]
mod tests;

use std::sync::{Arc, OnceLock};

use dbflux_app::machine_links::{MachinesHost, SignInAudit, SignInFailure, SignInProgress};
use dbflux_core::PipelineState;
use dbflux_driver_remote::AuditNoticeSink;
use dbflux_ui_base::user_error::ErrorKind;

use crate::SidebarEvent;
use crate::operations::pipeline::{
    ConnectFailure, ConnectRun, abandon_cancelled_connect, fail_connect, publish_state,
    record_connect_failure_audit,
};

/// The auth profile a machine's driver writes when the machine refuses a
/// connect for want of a login.
pub(super) type LoginRefused = Arc<OnceLock<String>>;

/// The provider the dialog names. The machine's login is AWS SSO, and its
/// reply names only the auth profile.
const PROVIDER_NAME: &str = "AWS SSO";

/// The stage a failed sign-in is reported under, as a local one is.
const STAGE: &str = "authentication";

/// The machine a connect can ask to sign in.
pub(super) struct SigningMachine {
    host: Arc<MachinesHost>,
    machine_id: String,
    machine_name: String,
    audit_notices: Arc<dyn AuditNoticeSink>,
}

fn failure_text(failure: SignInFailure, machine: &str) -> String {
    match failure {
        SignInFailure::AwsCliMissing => {
            dbflux_i18n::t!("login.error.aws_cli_missing", machine = machine)
        }
        SignInFailure::Denied => dbflux_i18n::t!("login.error.denied"),
        SignInFailure::Expired => dbflux_i18n::t!("login.error.expired"),
        SignInFailure::Ended => dbflux_i18n::t!("login.error.ended", machine = machine),
        SignInFailure::LinkLost => dbflux_i18n::t!("login.error.link_lost", machine = machine),
        SignInFailure::UntrustedAddress => {
            dbflux_i18n::t!("login.error.untrusted_url", machine = machine)
        }
        SignInFailure::Refused(reason) => reason,
    }
}

impl ConnectRun {
    /// The profile's machine, when it can sign in. A server without that
    /// keeps showing its refusal.
    pub(super) fn signing_machine(&self, cx: &mut gpui::AsyncApp) -> Option<SigningMachine> {
        cx.update(|cx| {
            let state = self.app_state.read(cx);
            let entry = state.remote_profile(self.profile_id)?;
            let host = state.machines_host().ok()?;
            host.supports_sign_in(&entry.machine_id)
                .then(|| SigningMachine {
                    host,
                    machine_id: entry.machine_id.clone(),
                    machine_name: entry.machine_name.clone(),
                    audit_notices: state.remote_audit_notices().clone(),
                })
        })
    }

    /// Waits on the machine's login behind the sign-in dialog. `None` when it
    /// did not sign in, which is settled by then.
    pub(super) async fn sign_machine_in(
        &mut self,
        machine: SigningMachine,
        auth_profile: &str,
        cx: &mut gpui::AsyncApp,
    ) -> Option<()> {
        let audit = SignInAudit {
            machine_name: machine.machine_name.clone(),
            notices: machine.audit_notices.clone(),
        };
        let (mut wait, run) =
            machine
                .host
                .join_sign_in(&machine.machine_id, auth_profile, self.profile_id, audit);
        if let Some(run) = run {
            cx.background_executor().spawn(run).detach();
        }
        self.show_sign_in(cx);

        loop {
            match wait.next(&self.cancel_token).await {
                SignInProgress::Starting => {}
                SignInProgress::Approve(url) => {
                    publish_state(&self.state_tx, waiting_for_login(Some(url.expose())));
                }
                SignInProgress::SignedIn => {
                    publish_state(
                        &self.state_tx,
                        PipelineState::Connecting {
                            driver_name: self.hook_context.db_kind.clone(),
                        },
                    );
                    return Some(());
                }
                SignInProgress::Cancelled => {
                    abandon_cancelled_connect(
                        &self.app_state,
                        &self.sidebar,
                        &self.attempt,
                        &self.state_tx,
                        cx,
                    );
                    return None;
                }
                SignInProgress::Failed(failure) => {
                    self.fail_sign_in(failure_text(failure, &machine.machine_name), cx);
                    return None;
                }
            }
        }
    }

    /// Announces the connect to the workspace, which opens the dialog. A
    /// direct connect has no follower until here.
    fn show_sign_in(&mut self, cx: &mut gpui::AsyncApp) {
        let (state_tx, watcher) = dbflux_core::pipeline_state_channel();
        self.state_tx = state_tx;
        publish_state(&self.state_tx, waiting_for_login(None));

        let profile_id = self.profile_id;
        let profile_name = self.profile_name.clone();
        cx.update(|cx| {
            self.sidebar.update(cx, |_, cx| {
                cx.emit(SidebarEvent::PipelineStarted {
                    profile_id,
                    profile_name,
                    watcher,
                });
            });
        });
    }

    fn fail_sign_in(&self, reason: String, cx: &mut gpui::AsyncApp) {
        publish_state(
            &self.state_tx,
            PipelineState::Failed {
                stage: STAGE.to_string(),
                error: reason.clone(),
            },
        );
        record_connect_failure_audit(
            &self.app_state,
            self.profile_id,
            &self.profile_name,
            Some(self.hook_context.db_kind.clone()),
            &reason,
            cx,
        );
        fail_connect(
            &self.app_state,
            &self.sidebar,
            &self.attempt,
            ConnectFailure::new(ErrorKind::Auth, reason),
            cx,
        );
    }
}

fn waiting_for_login(url: Option<&str>) -> PipelineState {
    PipelineState::WaitingForLogin {
        provider_name: PROVIDER_NAME.to_string(),
        verification_url: url.map(str::to_string),
    }
}
