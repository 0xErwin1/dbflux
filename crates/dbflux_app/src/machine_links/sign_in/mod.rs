//! Signing a machine in for the connects that wait on it. One login runs per
//! machine and auth profile, however many connects need it, and it is
//! cancelled on the machine when the last of them leaves or the dialog that
//! shows it is closed.
//!
//! The machine gives two auth profiles of one SSO session the same login id,
//! and cancelling either name ends that login for both.
//!
//! The address is held as a [`SecretValue`], so no `Debug` shows it.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_core::CancelToken;
use dbflux_driver_remote::{AuditNoticeSink, AuditUnavailable, sanitize_machine_text};
use dbflux_ipc::daemon_socket::{
    OperatorCapability, OperatorEvent, OperatorReply, SecretValue, SsoLoginOutcome,
    is_aws_verification_url,
};
use dbflux_machine_link::{
    ClientError, LinkError, LinkEvent, LinkState, SsoLoginRefusal, SsoLoginStart,
    cancel_sso_login_op, read_sso_login_start, start_sso_login_op,
};
use futures::future::{Either, select};
use tokio::sync::watch;
use uuid::Uuid;

use super::MachinesHost;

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

#[derive(Default)]
pub(super) struct SignIns {
    running: Mutex<HashMap<Key, Shared>>,
    /// The machine and login id of each finished login already reported as
    /// unaudited: two auth profiles of one SSO session both hear its result.
    reported: Mutex<HashSet<(String, String)>>,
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
    {
        let mut sign_ins = host.sign_ins.lock();
        if sign_ins
            .get(&key)
            .is_some_and(|shared| shared.progress.same_channel(&progress.subscribe()))
        {
            sign_ins.remove(&key);
        }
    }
    progress.send_replace(end);
}

async fn cancel_login(host: &MachinesHost, (machine_id, auth_profile): &Key) {
    let cancelled = host
        .request(machine_id, cancel_sso_login_op(auth_profile))
        .await;
    if !matches!(cancelled, Ok(Ok(OperatorReply::SsoLoginCancelled { .. }))) {
        log::warn!("a machine did not confirm that it cancelled a sign-in");
    }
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
    // Subscribed before the request, so the result cannot arrive unheard.
    let mut events = host.subscribe_events(machine_id);
    let Some(mut link) = host.subscribe(machine_id) else {
        return SignInProgress::Failed(SignInFailure::LinkLost);
    };

    let start = host.request_noticed(machine_id, start_sso_login_op(auth_profile));
    let cancelled = std::pin::pin!(cancel.cancelled());
    let reply = match select(start, cancelled).await {
        Either::Left((reply, _)) => reply,
        Either::Right(((), start)) => {
            cancel_login(host, key).await;
            // The cancel may have reached the machine before the start did.
            if let Ok(Ok((reply, notice))) = start.await {
                audit.report(auth_profile, notice);
                if matches!(reply, OperatorReply::SsoLoginStarted { .. })
                    && !host.sign_ins.lock().contains_key(key)
                {
                    cancel_login(host, key).await;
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
        cancel_login(host, key).await;
        return SignInProgress::Failed(SignInFailure::UntrustedAddress);
    }
    if let Some(shared) = host.sign_ins.lock().get_mut(key) {
        shared.login_id = Some(prompt.login_id.clone());
    }
    progress.send_replace(SignInProgress::Approve(prompt.verification_url));

    loop {
        tokio::select! {
            () = cancel.cancelled() => {
                let waited_on_elsewhere = host.sign_ins.lock().iter().any(|(other, shared)| {
                    other.0 == key.0 && shared.login_id.as_deref() == Some(&prompt.login_id)
                });
                if !waited_on_elsewhere {
                    cancel_login(host, key).await;
                }
                return SignInProgress::Cancelled;
            }
            changed = link.changed() => {
                if changed.is_err() || !link.borrow_and_update().is_connected() {
                    return SignInProgress::Failed(SignInFailure::LinkLost);
                }
            }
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
