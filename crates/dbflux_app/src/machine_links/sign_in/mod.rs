//! Signing a machine in for the connects that wait on it. One login runs per
//! machine and auth profile, however many connects need it, and it is
//! cancelled on the machine when the last of them leaves or the dialog that
//! shows it is closed.
//!
//! The machine gives two auth profiles of one SSO session the same login id,
//! and cancelling either name ends that login for both.
//!
//! So a login is only cancelled once no other sign-in of the machine can turn
//! out to wait for it.
//!
//! The machine takes one link's requests in the order they are written, but
//! requests are written by separate tasks. So a start that follows a cancel is
//! sent only once the machine has answered the cancel.
//!
//! The address is held as a [`SecretValue`], so no `Debug` shows it.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use dbflux_core::CancelToken;
use dbflux_driver_remote::{AuditNoticeSink, AuditUnavailable, sanitize_machine_text};
use dbflux_ipc::daemon_socket::{
    OperatorCapability, OperatorEvent, OperatorReply, SecretValue, SsoLoginOutcome,
    is_aws_verification_url,
};
use dbflux_machine_link::{
    ClientError, LinkError, LinkEvent, LinkState, SsoLoginPrompt, SsoLoginRefusal, SsoLoginStart,
    cancel_sso_login_op, read_sso_login_start, start_sso_login_op,
};
use futures::future::{Either, select};
use tokio::sync::watch;
use uuid::Uuid;

use super::{MachineEvents, MachinesHost};

/// The longest a result is awaited past the code's own lifetime, so that the
/// machine's own word on an expired code arrives first.
const MAX_EXPIRY_GRACE: Duration = Duration::from_secs(30);

/// Where a machine's login stands.
#[derive(Debug, Clone)]
pub enum SignInProgress {
    Starting,
    /// The person has to approve the sign-in at this address.
    Approve(SecretValue),
    SignedIn,
    Cancelled,
    Failed(SignInFailure),
}

/// Why a login did not sign the machine in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInFailure {
    AwsCliMissing,
    Denied,
    Expired,
    /// The machine ended a login nobody here cancelled.
    Ended,
    LinkLost,
    /// The machine sent an address that is not an AWS sign-in page.
    UntrustedAddress,
    /// The machine's own words.
    Refused(String),
}

/// The login's work. It runs on any executor and ends with the login.
pub type SignInRun = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The machine and the auth profile a login is for.
type Key = (String, String);

struct Shared {
    progress: watch::Receiver<SignInProgress>,
    cancel: CancelToken,
    waiting: Vec<Uuid>,
    /// The machine's id of the login, once it answered.
    login_id: Option<String>,
}

/// Held while a cancel is unanswered.
type PendingCancel = watch::Sender<()>;

#[derive(Default)]
pub(super) struct SignIns {
    running: Mutex<HashMap<Key, Shared>>,
    /// The machine and login id of each finished login already reported as
    /// unaudited: two auth profiles of one SSO session both hear its result.
    reported: Mutex<HashSet<(String, String)>>,
    /// The unanswered cancels of each machine. Locked after `running` when
    /// both are.
    cancelling: Mutex<HashMap<String, Vec<watch::Receiver<()>>>>,
}

impl SignIns {
    fn lock(&self) -> MutexGuard<'_, HashMap<Key, Shared>> {
        self.running.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn first_report(&self, machine_id: &str, login_id: &str) -> bool {
        self.reported
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((machine_id.to_string(), login_id.to_string()))
    }

    /// Removes the entry of the login `progress` reports, if it still is one.
    fn forget(&self, key: &Key, progress: &watch::Sender<SignInProgress>) {
        let mut sign_ins = self.lock();
        if sign_ins
            .get(key)
            .is_some_and(|shared| shared.progress.same_channel(&progress.subscribe()))
        {
            sign_ins.remove(key);
        }
    }

    fn begin_cancel(&self, machine_id: &str) -> PendingCancel {
        let (pending, answered) = watch::channel(());
        let mut cancelling = self
            .cancelling
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let of_machine = cancelling.entry(machine_id.to_string()).or_default();
        of_machine.retain(|answered| answered.has_changed().is_ok());
        of_machine.push(answered);
        pending
    }

    async fn cancels_answered(&self, machine_id: &str) {
        loop {
            let unanswered = self
                .cancelling
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(machine_id)
                .and_then(|of_machine| {
                    of_machine
                        .iter()
                        .find(|answered| answered.has_changed().is_ok())
                        .cloned()
                });
            let Some(mut unanswered) = unanswered else {
                return;
            };
            unanswered.changed().await.ok();
        }
    }

    /// A cancel to send, unless another sign-in of the machine is running.
    /// Both happen under one lock, so a later sign-in waits for the answer.
    fn cancel_if_alone(
        &self,
        key: &Key,
        progress: &watch::Sender<SignInProgress>,
    ) -> Option<PendingCancel> {
        let own = progress.subscribe();
        let sign_ins = self.lock();
        let has_others = sign_ins
            .iter()
            .any(|(other, shared)| other.0 == key.0 && !shared.progress.same_channel(&own));
        (!has_others).then(|| self.begin_cancel(&key.0))
    }

    /// A cancel to send, unless cancelling `login_id` by the name in `key`
    /// would end a login another sign-in waits on. A sign-in not yet answered
    /// may turn out to be one, so its answer is waited for.
    async fn cancel_if_unwaited(
        &self,
        key: &Key,
        progress: &watch::Sender<SignInProgress>,
        login_id: &str,
    ) -> Option<PendingCancel> {
        let own = progress.subscribe();
        loop {
            let mut unanswered = {
                let sign_ins = self.lock();
                let others = || {
                    sign_ins.iter().filter(|(other, shared)| {
                        other.0 == key.0 && !shared.progress.same_channel(&own)
                    })
                };
                let unanswered = others().find(|(_, shared)| {
                    shared.login_id.is_none()
                        && shared.progress.has_changed().is_ok()
                        && matches!(*shared.progress.borrow(), SignInProgress::Starting)
                });
                match unanswered {
                    Some((_, shared)) => shared.progress.clone(),
                    None => {
                        let waited_on = others().any(|(other, shared)| {
                            other == key || shared.login_id.as_deref() == Some(login_id)
                        });
                        return (!waited_on).then(|| self.begin_cancel(&key.0));
                    }
                }
            };
            unanswered
                .wait_for(|progress| !matches!(progress, SignInProgress::Starting))
                .await
                .ok();
        }
    }
}

/// Where a login says that the machine could not write its audit row.
pub struct SignInAudit {
    pub machine_name: String,
    pub notices: Arc<dyn AuditNoticeSink>,
}

impl SignInAudit {
    fn report(&self, auth_profile: &str, notice: Option<String>) {
        if let Some(detail) = notice {
            self.notices.audit_unavailable(AuditUnavailable {
                machine: self.machine_name.clone(),
                profile_name: auth_profile.to_string(),
                detail,
            });
        }
    }
}

/// One connect's place in a login. Dropping it leaves the login.
pub struct SignInWait {
    host: Arc<MachinesHost>,
    key: Key,
    profile_id: Uuid,
    progress: watch::Receiver<SignInProgress>,
}

impl SignInWait {
    /// The next thing the login did, or `Cancelled` once `connect` is.
    pub async fn next(&mut self, connect: &CancelToken) -> SignInProgress {
        if connect.is_cancelled() {
            return SignInProgress::Cancelled;
        }
        let ran = {
            let changed = std::pin::pin!(self.progress.changed());
            let cancelled = std::pin::pin!(connect.cancelled());
            match select(changed, cancelled).await {
                Either::Left((changed, _)) => changed.is_ok(),
                Either::Right(((), _)) => return SignInProgress::Cancelled,
            }
        };
        let progress = self.progress.borrow_and_update().clone();
        // The result and the cancel can arrive together.
        if connect.is_cancelled() {
            return SignInProgress::Cancelled;
        }
        match progress {
            SignInProgress::Starting | SignInProgress::Approve(_) if !ran => {
                SignInProgress::Cancelled
            }
            progress => progress,
        }
    }
}

impl Drop for SignInWait {
    fn drop(&mut self) {
        let mut sign_ins = self.host.sign_ins.lock();
        let Some(shared) = sign_ins.get_mut(&self.key) else {
            return;
        };
        if !shared.progress.same_channel(&self.progress) {
            return;
        }
        shared.waiting.retain(|waiting| *waiting != self.profile_id);
        if shared.waiting.is_empty() {
            shared.cancel.cancel();
            sign_ins.remove(&self.key);
        }
    }
}

impl MachinesHost {
    /// Whether the machine can be asked to sign in. A machine that is not
    /// connected is not ruled out: the login then says the link was lost.
    pub fn supports_sign_in(&self, machine_id: &str) -> bool {
        match self.link_state(machine_id) {
            Some(LinkState::Connected { capabilities, .. }) => {
                capabilities.contains(&OperatorCapability::SsoLogin)
            }
            _ => true,
        }
    }

    /// Joins the machine's login for `auth_profile`, starting one when none is
    /// running. The caller spawns the returned run, which only the first to
    /// join receives.
    pub fn join_sign_in(
        self: &Arc<Self>,
        machine_id: &str,
        auth_profile: &str,
        profile_id: Uuid,
        audit: SignInAudit,
    ) -> (SignInWait, Option<SignInRun>) {
        let key = (machine_id.to_string(), auth_profile.to_string());
        let mut run: Option<SignInRun> = None;
        let progress = {
            let mut sign_ins = self.sign_ins.lock();
            let shared = sign_ins.entry(key.clone()).or_insert_with(|| {
                let (sender, progress) = watch::channel(SignInProgress::Starting);
                let cancel = CancelToken::new();
                run = Some(Box::pin(drive(
                    self.clone(),
                    key.clone(),
                    cancel.clone(),
                    sender,
                    audit,
                )));
                Shared {
                    progress,
                    cancel,
                    waiting: Vec::new(),
                    login_id: None,
                }
            });
            shared.waiting.push(profile_id);
            let mut progress = shared.progress.clone();
            // A connect that joins a login already showing its address has to
            // be told it.
            if run.is_none() {
                progress.mark_changed();
            }
            progress
        };

        let wait = SignInWait {
            host: self.clone(),
            key,
            profile_id,
            progress,
        };
        (wait, run)
    }

    /// Cancels the login the connect of `profile_id` waits on, for every
    /// connect waiting on it: the one dialog stood for all of them.
    pub fn dismiss_sign_in(&self, profile_id: Uuid) {
        let mut sign_ins = self.sign_ins.lock();
        let dismissed: Vec<(String, Option<String>)> = sign_ins
            .iter()
            .filter(|(_, shared)| shared.waiting.contains(&profile_id))
            .map(|((machine_id, _), shared)| (machine_id.clone(), shared.login_id.clone()))
            .collect();
        sign_ins.retain(|(machine_id, _), shared| {
            let ends = shared.waiting.contains(&profile_id)
                || dismissed.iter().any(|(machine, login_id)| {
                    machine == machine_id && login_id.is_some() && *login_id == shared.login_id
                });
            if ends {
                shared.cancel.cancel();
            }
            !ends
        });
    }
}

async fn drive(
    host: Arc<MachinesHost>,
    key: Key,
    cancel: CancelToken,
    progress: watch::Sender<SignInProgress>,
    audit: SignInAudit,
) {
    let end = run_login(&host, &key, &cancel, &progress, &audit).await;
    host.sign_ins.forget(&key, &progress);
    progress.send_replace(end);
}

async fn cancel_login(
    host: &MachinesHost,
    (machine_id, auth_profile): &Key,
    _pending: PendingCancel,
) {
    let cancelled = host
        .request(machine_id, cancel_sso_login_op(auth_profile))
        .await;
    if !matches!(cancelled, Ok(Ok(OperatorReply::SsoLoginCancelled { .. }))) {
        log::warn!("a machine did not confirm that it cancelled a sign-in");
    }
}

async fn cancel_unshared(
    host: &MachinesHost,
    key: &Key,
    progress: &watch::Sender<SignInProgress>,
    login_id: &str,
) {
    if let Some(pending) = host
        .sign_ins
        .cancel_if_unwaited(key, progress, login_id)
        .await
    {
        cancel_login(host, key, pending).await;
    }
}

/// Ends the wait with `end` before the machine has answered the cancel, which
/// is only sent for a login nobody else waits for.
async fn give_up(
    host: &MachinesHost,
    key: &Key,
    progress: &watch::Sender<SignInProgress>,
    login_id: &str,
    end: SignInProgress,
) -> SignInProgress {
    host.sign_ins.forget(key, progress);
    progress.send_replace(end.clone());
    cancel_unshared(host, key, progress, login_id).await;
    end
}

fn request_failure(error: LinkError) -> SignInFailure {
    match error {
        LinkError::NotConnected | LinkError::Client(ClientError::Closed(_)) => {
            SignInFailure::LinkLost
        }
        other => SignInFailure::Refused(sanitize_machine_text(&other.to_string())),
    }
}

async fn run_login(
    host: &MachinesHost,
    key: &Key,
    cancel: &CancelToken,
    progress: &watch::Sender<SignInProgress>,
    audit: &SignInAudit,
) -> SignInProgress {
    let (machine_id, auth_profile) = key;
    {
        let answered = std::pin::pin!(host.sign_ins.cancels_answered(machine_id));
        let cancelled = std::pin::pin!(cancel.cancelled());
        if let Either::Right(_) = select(answered, cancelled).await {
            return SignInProgress::Cancelled;
        }
    }
    // Subscribed before the request, so the result cannot arrive unheard.
    let events = host.subscribe_events(machine_id);
    let Some(mut link) = host.subscribe(machine_id) else {
        return SignInProgress::Failed(SignInFailure::LinkLost);
    };
    // Any later change of the state means this connection ended.
    link.borrow_and_update();

    let start = host.request_noticed(machine_id, start_sso_login_op(auth_profile));
    let cancelled = std::pin::pin!(cancel.cancelled());
    let reply = match select(start, cancelled).await {
        Either::Left((reply, _)) => reply,
        Either::Right(((), start)) => {
            progress.send_replace(SignInProgress::Cancelled);
            // With another sign-in running, the machine may have put both in
            // one login, which only its answer tells.
            if let Some(pending) = host.sign_ins.cancel_if_alone(key, progress) {
                cancel_login(host, key, pending).await;
            }
            if let Ok(Ok((reply, notice))) = start.await {
                audit.report(auth_profile, notice);
                // The cancel above may have reached the machine before the
                // start did.
                if let OperatorReply::SsoLoginStarted { login_id, .. } = reply {
                    cancel_unshared(host, key, progress, &login_id).await;
                }
            }
            return SignInProgress::Cancelled;
        }
    };
    let (reply, notice) = match reply {
        Ok(Ok(answer)) => answer,
        Ok(Err(error)) => return SignInProgress::Failed(request_failure(error)),
        Err(error) => {
            return SignInProgress::Failed(SignInFailure::Refused(error.to_string()));
        }
    };

    audit.report(auth_profile, notice);

    let prompt = match read_sso_login_start(reply) {
        Ok(SsoLoginStart::SignedIn) => return SignInProgress::SignedIn,
        Ok(SsoLoginStart::Waiting(prompt)) => prompt,
        Err(SsoLoginRefusal::AwsCliMissing) => {
            return SignInProgress::Failed(SignInFailure::AwsCliMissing);
        }
        Err(SsoLoginRefusal::Other { message, .. }) => {
            return SignInProgress::Failed(SignInFailure::Refused(sanitize_machine_text(&message)));
        }
    };
    if !is_aws_verification_url(prompt.verification_url.expose()) {
        cancel_login(host, key, host.sign_ins.begin_cancel(machine_id)).await;
        return SignInProgress::Failed(SignInFailure::UntrustedAddress);
    }
    if let Some(shared) = host.sign_ins.lock().get_mut(key) {
        shared.login_id = Some(prompt.login_id.clone());
    }
    progress.send_replace(SignInProgress::Approve(prompt.verification_url.clone()));

    await_result(host, key, cancel, progress, audit, &prompt, (events, link)).await
}

/// Waits for the result of the login in `prompt`, for no longer than its code
/// lasts.
async fn await_result(
    host: &MachinesHost,
    key: &Key,
    cancel: &CancelToken,
    progress: &watch::Sender<SignInProgress>,
    audit: &SignInAudit,
    prompt: &SsoLoginPrompt,
    (mut events, mut link): (MachineEvents, watch::Receiver<LinkState>),
) -> SignInProgress {
    let (machine_id, auth_profile) = key;
    let grace = (prompt.expires_in / 10).min(MAX_EXPIRY_GRACE);
    let expired = {
        let _entered = host.runtime().enter();
        tokio::time::sleep(prompt.expires_in.saturating_add(grace))
    };
    tokio::pin!(expired);

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                return give_up(host, key, progress, &prompt.login_id, SignInProgress::Cancelled)
                    .await;
            }
            () = &mut expired => {
                let end = SignInProgress::Failed(SignInFailure::Expired);
                return give_up(host, key, progress, &prompt.login_id, end).await;
            }
            _ = link.changed() => return SignInProgress::Failed(SignInFailure::LinkLost),
            event = events.next() => match event {
                Some(LinkEvent::Frame(frame)) => {
                    if let OperatorEvent::SsoLoginFinished {
                        login_id,
                        outcome,
                        audit_unavailable,
                    } = frame.event
                        && login_id == prompt.login_id
                    {
                        if audit_unavailable.is_some()
                            && host.sign_ins.first_report(machine_id, &login_id)
                        {
                            audit.report(auth_profile, audit_unavailable);
                        }
                        return finished(outcome);
                    }
                }
                // Events were missed, the result maybe among them.
                Some(LinkEvent::Resync) if matches!(link.has_changed(), Ok(false)) => {}
                // The link connected again: the login belonged to the old one.
                Some(LinkEvent::Resync) | None => {
                    return SignInProgress::Failed(SignInFailure::LinkLost);
                }
            },
        }
    }
}

fn finished(outcome: SsoLoginOutcome) -> SignInProgress {
    let failure = match outcome {
        SsoLoginOutcome::SignedIn => return SignInProgress::SignedIn,
        SsoLoginOutcome::Denied => SignInFailure::Denied,
        SsoLoginOutcome::Expired => SignInFailure::Expired,
        SsoLoginOutcome::Cancelled | SsoLoginOutcome::Unknown => SignInFailure::Ended,
        SsoLoginOutcome::Failed { reason } => {
            SignInFailure::Refused(sanitize_machine_text(&reason))
        }
    };
    SignInProgress::Failed(failure)
}
