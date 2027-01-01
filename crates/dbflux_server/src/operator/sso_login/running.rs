//! The running logins and the two operations on them.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;

use dbflux_core::AuthProfile;
use dbflux_ipc::daemon_socket::{
    OperatorEvent, OperatorReply, OperatorResponse, SecretValue, SsoLoginOutcome, error_code,
    is_aws_verification_url,
};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::super::dispatch::ConnectionRefs;
use super::super::tasks::StatementAdmission;
use super::super::{
    Answered, ChannelError, ClientFeatures, ConnectionIdentity, MAX_OUTSTANDING_STATEMENTS,
    OperatorServer, SharedWriter, audit, lock_or_recover, random_token, send,
    send_answered_releasing_admission, send_releasing_admission,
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
    /// Held while this login's CLI may run: one CLI per session, so a login
    /// that follows another waits until that one's CLI is reaped.
    session: Arc<Mutex<()>>,
    /// Why the result has no audit row. Set before the result is published.
    unaudited: OnceLock<String>,
    cancel: watch::Sender<bool>,
    prompt: watch::Sender<Option<StartAnswer>>,
    outcome: watch::Sender<Option<SsoLoginOutcome>>,
}

struct Active {
    login: Arc<Login>,
    /// The connections waiting, each with the auth profiles it asked with,
    /// which are the names it can cancel by. The login ends with the last of
    /// them.
    waiters: HashMap<u64, HashSet<String>>,
}

#[derive(Default)]
struct Registry {
    closed: bool,
    /// The logins a request can join. One that is ending is not here.
    active: HashMap<PathBuf, Active>,
    sessions: HashMap<PathBuf, Arc<Mutex<()>>>,
    tasks: Vec<JoinHandle<()>>,
}

/// The logins that are running, one per SSO session: the key is the SDK's
/// token file.
#[derive(Default)]
pub(crate) struct SsoLogins {
    registry: StdMutex<Registry>,
    #[cfg(test)]
    pub(crate) stop_gate: StopGate,
}

/// Lets a test hold a CLI that is about to be stopped, which is otherwise
/// killed and reaped before anything can be observed.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct StopGate {
    pub(crate) closed: watch::Sender<bool>,
    pub(crate) held: watch::Sender<usize>,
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

    /// Whether `connection_id` is waiting for a login that is still running.
    pub(crate) fn connection_has_pending(&self, connection_id: u64) -> bool {
        lock_or_recover(&self.registry)
            .active
            .values()
            .any(|active| active.waiters.contains_key(&connection_id))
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
            let asked = active
                .waiters
                .get(&connection_id)
                .is_some_and(|asked| asked.contains(auth_profile));
            if asked {
                active.login.cancel.send_replace(true);
                cancelled = true;
            }
            !asked
        });
        cancelled
    }

    /// Stops offering a login that is ending, so the next request starts a
    /// new one.
    fn retire(&self, login: &Login) {
        lock_or_recover(&self.registry)
            .active
            .retain(|_, active| !std::ptr::eq(Arc::as_ptr(&active.login), login));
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
        let mut found = self.sso_auth_profile(auth_profile).await;
        if matches!(&found, Err(error) if error.code == error_code::UNKNOWN_PROFILE) {
            // It may be in the AWS config since the daemon last read it.
            self.state.refresh_reflected_auth_profiles().await;
            found = self.sso_auth_profile(auth_profile).await;
        }
        let profile = found?;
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
            let asked = active.waiters.entry(identity.connection_id).or_default();
            let delivers = asked.is_empty();
            asked.insert(profile.name.clone());
            return Ok(Waiting {
                delivers,
                login: Arc::clone(&active.login),
            });
        }

        let login = Arc::new(Login {
            id: random_token()
                .ok_or_else(|| ChannelError::new(error_code::INTERNAL, "cannot draw a login id"))?,
            expires_at: Instant::now() + self.sso_login_lifetime,
            session: Arc::clone(registry.sessions.entry(session.clone()).or_default()),
            unaudited: OnceLock::new(),
            cancel: watch::Sender::new(false),
            prompt: watch::Sender::new(None),
            outcome: watch::Sender::new(None),
        });
        registry.active.insert(
            session,
            Active {
                login: Arc::clone(&login),
                waiters: HashMap::from([(
                    identity.connection_id,
                    HashSet::from([profile.name.clone()]),
                )]),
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
            let prompt = prompt_of(&login).await;
            // The admission bounds the wait for the URL and pending replies,
            // and is released once the writer is held, before any reply bytes.
            let response = match prompt {
                Ok(None) => {
                    let reply = OperatorReply::SsoLoginSignedIn;
                    send_ended(&writer, OperatorResponse { id, reply }, &login, admission).await;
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
                    send_ended(&writer, refusal, &login, admission).await;
                    return;
                }
            };
            if !send_releasing_admission(&writer, response, admission).await || !delivers {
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
                        audit_unavailable: login.unaudited.get().cloned(),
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

/// The reply to a start that ended with the login, with the notice that its
/// result has no audit row.
async fn send_ended(
    writer: &SharedWriter,
    response: OperatorResponse,
    login: &Login,
    admission: StatementAdmission,
) {
    let audit_unavailable = login.unaudited.get().cloned();
    let answered = Answered {
        response,
        audit_unavailable,
    };
    send_answered_releasing_admission(writer, answered, admission).await;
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
    let (outcome, unanswered) = run_login(&server.sso_logins, &login, &prepared).await;
    log::debug!("AWS SSO login {} ended: {outcome:?}", login.id);
    server.sso_logins.retire(&login);
    let notice = audit::write_after_effect(
        &server.state,
        audit::sso_login_result_event(uid, &profile, &outcome),
        "the AWS SSO login",
    )
    .await;
    if let Some(notice) = notice
        && login.unaudited.set(notice).is_err()
    {
        log::warn!("AWS SSO login {} was recorded twice", login.id);
    }
    // Answered after the row, so a reply that says how it ended is audited.
    if let Some(answer) = unanswered {
        login.prompt.send_replace(Some(answer));
    }
    login.outcome.send_replace(Some(outcome));
}

/// Kills the CLI and returns once it is reaped.
async fn stop_cli(logins: &SsoLogins, running: dbflux_aws::RunningSsoLogin) {
    #[cfg(test)]
    {
        logins.stop_gate.held.send_modify(|held| *held += 1);
        let mut closed = logins.stop_gate.closed.subscribe();
        closed
            .wait_for(|closed| !*closed)
            .await
            .expect("the gate outlives its logins");
    }
    #[cfg(not(test))]
    let _unused = logins;
    running.stop().await;
}

/// Runs the CLI and returns only after it was reaped. A prompt is published at
/// once; when there was none, the answer still owed is returned.
async fn run_login(
    logins: &SsoLogins,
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
    // One limit for the address, the wait for an earlier CLI included.
    let url_deadline = login.expires_at.min(Instant::now() + URL_TIMEOUT);
    let _reserved = match reserve(login, &mut cancel, url_deadline).await {
        Ok(reserved) => reserved,
        Err(failure) if !*cancel.borrow() => return failed(failure),
        Err(_) => return cancelled(),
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
            logins.retire(login);
            stop_cli(logins, running).await;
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
            logins.retire(login);
            stop_cli(logins, running).await;
            outcome
        }
    };
    (outcome, None)
}

/// Waits until no earlier CLI of this session is left.
async fn reserve(
    login: &Login,
    cancel: &mut watch::Receiver<bool>,
    deadline: Instant,
) -> Result<OwnedMutexGuard<()>, StartFailure> {
    tokio::select! {
        reserved = Arc::clone(&login.session).lock_owned() => Ok(reserved),
        _ = cancel.wait_for(|cancelled| *cancelled) => Err(StartFailure::cancelled()),
        () = tokio::time::sleep_until(deadline) => Err(StartFailure::failed(
            "the previous login of this SSO session has not ended yet; try again",
        )),
    }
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
