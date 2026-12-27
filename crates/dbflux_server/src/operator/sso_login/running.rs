//! The running logins and the two operations on them.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dbflux_core::AuthProfile;
use dbflux_ipc::daemon_socket::{
    OperatorEvent, OperatorReply, OperatorResponse, SecretValue, SsoLoginOutcome, error_code,
    is_aws_verification_url,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::super::dispatch::ConnectionRefs;
use super::super::tasks::StatementAdmission;
use super::super::{
    ChannelError, ClientFeatures, ConnectionIdentity, MAX_OUTSTANDING_STATEMENTS, OperatorServer,
    audit, lock_or_recover, random_token, send,
};

/// How long the CLI has to print the verification URL.
const URL_TIMEOUT: Duration = Duration::from_secs(30);

/// Added when the CLI never showed a URL: the daemon cannot tell why.
const UNREACHABLE: &str = "this server may not be able to reach AWS, and a proxy is not supported";

/// What a start request is answered with: the prompt, or `None` when the CLI
/// signed in without one.
type StartAnswer = Result<Option<Prompt>, StartFailure>;

/// What the person opens and checks. Deliberately not `Debug`.
#[derive(Clone)]
struct Prompt {
    url: SecretValue,
    user_code: SecretValue,
}

/// Why a login ended without a prompt.
#[derive(Clone)]
struct StartFailure {
    code: &'static str,
    message: String,
}

impl StartFailure {
    fn failed(message: impl Into<String>) -> Self {
        Self {
            code: error_code::SSO_LOGIN_FAILED,
            message: message.into(),
        }
    }

    fn cancelled() -> Self {
        Self::failed("the login was cancelled before the aws command showed a verification URL")
    }
}

/// What one login tells the connections that wait for it.
struct Login {
    id: String,
    expires_at: Instant,
    cancel: watch::Sender<bool>,
    prompt: watch::Sender<Option<StartAnswer>>,
    outcome: watch::Sender<Option<SsoLoginOutcome>>,
}

struct Active {
    login: Arc<Login>,
    /// The connections waiting. The login ends with the last of them.
    waiters: HashSet<u64>,
    /// The auth profiles it was asked for with, which is how it is cancelled.
    auth_profiles: HashSet<String>,
}

#[derive(Default)]
struct Registry {
    closed: bool,
    active: HashMap<PathBuf, Active>,
    tasks: Vec<JoinHandle<()>>,
}

/// The logins that are running, one per SSO session: the key is the SDK's
/// token file.
#[derive(Default)]
pub(crate) struct SsoLogins {
    registry: StdMutex<Registry>,
}

/// One request's place in a login.
struct Waiting {
    login: Arc<Login>,
    /// Whether this request is what made its connection a waiter, so it is
    /// the one that delivers the result.
    delivers: bool,
}

impl SsoLogins {
    /// The result of the one login running, for the tests of a connection that
    /// is gone before the result.
    #[cfg(test)]
    pub(crate) fn watch_outcome(&self) -> watch::Receiver<Option<SsoLoginOutcome>> {
        let registry = lock_or_recover(&self.registry);
        let active = registry.active.values().next().expect("a login is running");
        active.login.outcome.subscribe()
    }

    /// Takes `connection_id` out of every login and cancels those left with no
    /// waiter.
    pub(crate) fn leave(&self, connection_id: u64) {
        lock_or_recover(&self.registry).active.retain(|_, active| {
            active.waiters.remove(&connection_id);
            if !active.waiters.is_empty() {
                return true;
            }
            active.login.cancel.send_replace(true);
            false
        });
    }

    /// Ends the login asked for with `auth_profile` for everyone, if
    /// `connection_id` waits for it.
    fn cancel(&self, auth_profile: &str, connection_id: u64) -> bool {
        let mut registry = lock_or_recover(&self.registry);
        let mut cancelled = false;
        registry.active.retain(|_, active| {
            let asked = active.waiters.contains(&connection_id)
                && active.auth_profiles.contains(auth_profile);
            if asked {
                active.login.cancel.send_replace(true);
                cancelled = true;
            }
            !asked
        });
        cancelled
    }

    /// Forgets a login that ended, so the next request starts a new one.
    fn finished(&self, login: &Arc<Login>) {
        lock_or_recover(&self.registry)
            .active
            .retain(|_, active| !Arc::ptr_eq(&active.login, login));
    }

    /// Cancels every login, refuses new ones and waits, bounded, for each
    /// CLI to be reaped and each result to be audited.
    pub(crate) async fn stop_all(&self, timeout: Duration) -> Vec<String> {
        let tasks = {
            let mut registry = lock_or_recover(&self.registry);
            registry.closed = true;
            for (_, active) in registry.active.drain() {
                active.login.cancel.send_replace(true);
            }
            std::mem::take(&mut registry.tasks)
        };
        let deadline = Instant::now() + timeout;
        let mut reports = Vec::new();
        for task in tasks {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => reports.push(format!("an AWS SSO login failed: {error}")),
                Err(_) => reports.push("an AWS SSO login did not stop in time".to_string()),
            }
        }
        reports
    }
}

impl OperatorServer {
    /// Answers `start_sso_login`. The reply waits for the CLI's URL, and the
    /// result for the person, in a task of its own.
    pub(in crate::operator) async fn serve_sso_login_start(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        auth_profile: String,
    ) -> bool {
        let Some(admission) = connection.statements.try_admit() else {
            let refusal = OperatorResponse::error(
                id,
                error_code::TOO_MANY_STATEMENTS,
                format!(
                    "this connection already has {MAX_OUTSTANDING_STATEMENTS} operations in \
                     flight; wait for one before sending another"
                ),
            );
            return send(connection.writer, refusal).await;
        };
        match self
            .join_sso_login(connection.identity, connection.features, &auth_profile)
            .await
        {
            Ok(waiting) => {
                self.answer_sso_login(connection, id, waiting, admission);
                true
            }
            Err(failure) => send(connection.writer, failure.into_response(id)).await,
        }
    }

    /// Checks the request, audits it and joins the session's login, starting
    /// one when none runs.
    async fn join_sso_login(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        auth_profile: &str,
    ) -> Result<Waiting, ChannelError> {
        require_capabilities(features)?;
        let profile = self.sso_auth_profile(auth_profile).await?;
        let name = dbflux_aws::aws_profile_name(&profile).ok_or_else(|| {
            ChannelError::new(
                error_code::INVALID_PROFILE,
                "the auth profile names no AWS profile",
            )
        })?;
        let prepared = dbflux_aws::prepare_daemon_sso_login(name)
            .await
            .map_err(refused_start)?;

        audit::write_required(
            &self.state,
            audit::sso_login_requested_event(identity.uid, &profile),
            "the AWS SSO login",
        )
        .await
        .map_err(|failure| ChannelError::new(error_code::AUDIT_UNAVAILABLE, failure))?;

        let mut registry = lock_or_recover(&self.sso_logins.registry);
        if registry.closed {
            return Err(ChannelError::new(
                error_code::SSO_LOGIN_FAILED,
                "the daemon is shutting down",
            ));
        }
        let session = prepared.token_file().to_path_buf();
        if let Some(active) = registry.active.get_mut(&session) {
            active.auth_profiles.insert(profile.name.clone());
            return Ok(Waiting {
                delivers: active.waiters.insert(identity.connection_id),
                login: Arc::clone(&active.login),
            });
        }

        let login = Arc::new(Login {
            id: random_token()
                .ok_or_else(|| ChannelError::new(error_code::INTERNAL, "cannot draw a login id"))?,
            expires_at: Instant::now() + self.sso_login_lifetime,
            cancel: watch::Sender::new(false),
            prompt: watch::Sender::new(None),
            outcome: watch::Sender::new(None),
        });
        registry.active.insert(
            session,
            Active {
                login: Arc::clone(&login),
                waiters: HashSet::from([identity.connection_id]),
                auth_profiles: HashSet::from([profile.name.clone()]),
            },
        );
        registry.tasks.retain(|task| !task.is_finished());
        registry.tasks.push(tokio::spawn(drive_login(
            self.clone_shallow(),
            Arc::clone(&login),
            prepared,
            identity.uid,
            profile,
        )));
        Ok(Waiting {
            login,
            delivers: true,
        })
    }

    /// The enabled AWS SSO auth profile of that name.
    async fn sso_auth_profile(&self, name: &str) -> Result<AuthProfile, ChannelError> {
        let manager = self.state.auth_profile_manager.read().await;
        let mut named = manager
            .items
            .iter()
            .filter(|profile| profile.enabled && profile.name == name)
            .peekable();
        if named.peek().is_none() {
            return Err(ChannelError::new(
                error_code::UNKNOWN_PROFILE,
                "this daemon lists no auth profile of that name",
            ));
        }
        named
            .find(|profile| profile.provider_id == "aws-sso")
            .cloned()
            .ok_or_else(|| {
                ChannelError::new(
                    error_code::INVALID_REQUEST,
                    "the auth profile is not an AWS SSO profile",
                )
            })
    }

    /// Sends the prompt, then the result as an event of this connection. The
    /// task stops with the connection; the login does not depend on it.
    fn answer_sso_login(
        &self,
        connection: &ConnectionRefs<'_>,
        id: u64,
        waiting: Waiting,
        admission: StatementAdmission,
    ) {
        let writer = Arc::clone(connection.writer);
        let events = Arc::clone(&self.events);
        let connection_id = connection.identity.connection_id;
        let task = tokio::spawn(async move {
            let Waiting { login, delivers } = waiting;
            let response = match prompt_of(&login).await {
                Ok(None) => {
                    let reply = OperatorReply::SsoLoginSignedIn;
                    send(&writer, OperatorResponse { id, reply }).await;
                    return;
                }
                Ok(Some(prompt)) => OperatorResponse {
                    id,
                    reply: OperatorReply::SsoLoginStarted {
                        login_id: login.id.clone(),
                        verification_url: prompt.url,
                        user_code: prompt.user_code,
                        expires_in_seconds: login
                            .expires_at
                            .saturating_duration_since(Instant::now())
                            .as_secs(),
                    },
                },
                Err(failure) => {
                    let refusal = OperatorResponse::error(id, failure.code, failure.message);
                    send(&writer, refusal).await;
                    return;
                }
            };
            // The admission bounds the wait for the URL, not the person's.
            drop(admission);
            if !send(&writer, response).await || !delivers {
                return;
            }
            // Queued after the reply is written, so the result never arrives
            // before the id it names.
            if let Some(outcome) = outcome_of(&login).await {
                events.send_to(
                    connection_id,
                    OperatorEvent::SsoLoginFinished {
                        login_id: login.id.clone(),
                        outcome,
                    },
                );
            }
        });
        connection.statements.remember(task);
    }

    /// Answers `cancel_sso_login`.
    pub(in crate::operator) fn cancel_sso_login(
        &self,
        identity: ConnectionIdentity,
        features: ClientFeatures,
        auth_profile: String,
    ) -> Result<OperatorReply, ChannelError> {
        require_capabilities(features)?;
        if !self
            .sso_logins
            .cancel(&auth_profile, identity.connection_id)
        {
            return Err(ChannelError::new(
                error_code::OBJECT_NOT_FOUND,
                "this connection waits for no login of that auth profile",
            ));
        }
        Ok(OperatorReply::SsoLoginCancelled { auth_profile })
    }
}

fn require_capabilities(features: ClientFeatures) -> Result<(), ChannelError> {
    if features.sso_login && features.push_events {
        return Ok(());
    }
    Err(ChannelError::new(
        error_code::NOT_SUPPORTED,
        "this connection did not declare the sso_login and push_events capabilities in its \
         hello, so the daemon does not run a login on it",
    ))
}

fn refused_start(error: dbflux_aws::SsoLoginError) -> ChannelError {
    use dbflux_aws::SsoLoginError;

    match error {
        SsoLoginError::CliMissing => ChannelError::new(
            error_code::AWS_CLI_MISSING,
            "the AWS CLI is not installed on this server",
        ),
        SsoLoginError::Refused(reason) => ChannelError::new(error_code::INVALID_PROFILE, reason),
        SsoLoginError::Failed(reason) => ChannelError::new(error_code::SSO_LOGIN_FAILED, reason),
    }
}

async fn prompt_of(login: &Login) -> StartAnswer {
    let mut prompt = login.prompt.subscribe();
    match prompt.wait_for(Option::is_some).await {
        Ok(value) => value
            .clone()
            .unwrap_or_else(|| Err(StartFailure::cancelled())),
        Err(_) => Err(StartFailure::cancelled()),
    }
}

async fn outcome_of(login: &Login) -> Option<SsoLoginOutcome> {
    let mut outcome = login.outcome.subscribe();
    let value = outcome.wait_for(Option::is_some).await.ok()?;
    value.clone()
}

/// Runs one login to its end, audits it and tells whoever waits.
async fn drive_login(
    server: OperatorServer,
    login: Arc<Login>,
    prepared: dbflux_aws::DaemonSsoLogin,
    uid: u32,
    profile: AuthProfile,
) {
    let (outcome, unanswered) = run_login(&login, &prepared).await;
    log::debug!("AWS SSO login {} ended: {outcome:?}", login.id);
    server.sso_logins.finished(&login);
    audit::write(
        &server.state,
        audit::sso_login_result_event(uid, &profile, &outcome),
        "unable to record the result of an AWS SSO login",
    )
    .await;
    // Answered after the row, so a reply that says how it ended is audited.
    if let Some(answer) = unanswered {
        login.prompt.send_replace(Some(answer));
    }
    login.outcome.send_replace(Some(outcome));
}

/// Runs the CLI and returns only after it was reaped. A prompt is published at
/// once; when there was none, the answer still owed is returned.
async fn run_login(
    login: &Login,
    prepared: &dbflux_aws::DaemonSsoLogin,
) -> (SsoLoginOutcome, Option<StartAnswer>) {
    let mut cancel = login.cancel.subscribe();
    let failed = |failure: StartFailure| {
        let reason = failure.message.clone();
        (SsoLoginOutcome::Failed { reason }, Some(Err(failure)))
    };
    let cancelled = || {
        let answer = Err(StartFailure::cancelled());
        (SsoLoginOutcome::Cancelled, Some(answer))
    };
    if *cancel.borrow() {
        return cancelled();
    }

    let mut running = match prepared.start() {
        Ok(running) => running,
        Err(error) => {
            let refusal = refused_start(error);
            return failed(StartFailure {
                code: refusal.code,
                message: refusal.message,
            });
        }
    };

    let url_deadline = login.expires_at.min(Instant::now() + URL_TIMEOUT);
    let prompt = tokio::select! {
        prompt = read_prompt(&mut running) => prompt,
        _ = cancel.wait_for(|cancelled| *cancelled) => Err(StartFailure::cancelled()),
        () = tokio::time::sleep_until(url_deadline) => Err(StartFailure::failed(format!(
            "the aws command showed no verification URL in time; {UNREACHABLE}"
        ))),
    };
    match prompt {
        Ok(Some(prompt)) => {
            login.prompt.send_replace(Some(Ok(Some(prompt))));
        }
        Ok(None) => return (SsoLoginOutcome::SignedIn, Some(Ok(None))),
        Err(failure) => {
            running.stop().await;
            return if *cancel.borrow() {
                cancelled()
            } else {
                failed(failure)
            };
        }
    }

    let exit = tokio::select! {
        exit = running.wait() => Ok(exit),
        _ = cancel.wait_for(|cancelled| *cancelled) => Err(SsoLoginOutcome::Cancelled),
        () = tokio::time::sleep_until(login.expires_at) => Err(SsoLoginOutcome::Expired),
    };
    let outcome = match exit {
        Ok(exit) => outcome_from(exit),
        Err(outcome) => {
            running.stop().await;
            outcome
        }
    };
    (outcome, None)
}

const NO_TOKEN: &str = "the aws command reported success, but the token file holds no usable token";

fn outcome_from(exit: dbflux_aws::SsoLoginExit) -> SsoLoginOutcome {
    use dbflux_aws::SsoLoginExit;

    match exit {
        SsoLoginExit::SignedIn => SsoLoginOutcome::SignedIn,
        SsoLoginExit::Denied => SsoLoginOutcome::Denied,
        SsoLoginExit::Expired => SsoLoginOutcome::Expired,
        SsoLoginExit::NoUsableToken => SsoLoginOutcome::Failed {
            reason: NO_TOKEN.to_string(),
        },
        SsoLoginExit::Failed(reason) => SsoLoginOutcome::Failed { reason },
    }
}

/// Reads until the URL that carries the code, or until the CLI ends: `None`
/// when it signed in without showing one. A URL that is not AWS's ends the
/// login.
async fn read_prompt(running: &mut dbflux_aws::RunningSsoLogin) -> StartAnswer {
    use dbflux_aws::{SsoLoginExit, SsoLoginStep};

    let exit = loop {
        let url = match running.next_step().await {
            SsoLoginStep::Url(url) => url,
            SsoLoginStep::Exit(exit) => break exit,
        };
        if !is_aws_verification_url(&url) {
            return Err(StartFailure::failed(
                "the aws command showed a verification URL that is not an AWS https address",
            ));
        }
        if let Some(user_code) = user_code_of(&url) {
            return Ok(Some(Prompt {
                user_code: SecretValue::new(user_code),
                url: SecretValue::new(url),
            }));
        }
    };
    let ended = match exit {
        SsoLoginExit::SignedIn => return Ok(None),
        SsoLoginExit::NoUsableToken => return Err(StartFailure::failed(NO_TOKEN)),
        SsoLoginExit::Denied => "the request was denied".to_string(),
        SsoLoginExit::Expired => "the code expired".to_string(),
        SsoLoginExit::Failed(reason) => reason,
    };
    Err(StartFailure::failed(format!(
        "the aws command ended without showing a verification URL ({ended}); {UNREACHABLE}"
    )))
}

fn user_code_of(url: &str) -> Option<&str> {
    let (_, after) = url.split_once("user_code=")?;
    let code = after.split(['&', '#']).next()?;
    let plausible = !code.is_empty()
        && code.len() <= 32
        && code
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    plausible.then_some(code)
}
