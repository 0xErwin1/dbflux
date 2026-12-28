//! The login a daemon runs for its operator.
//!
//! Nothing else in a daemon may start one: a connect, an agent call and a
//! value ref keep failing with `LoginRequired`. This is the explicit entry
//! point of the operator operation.
//!
//! Unlike the desktop's runner it is supervised: the CLI gets an allow-listed
//! environment and a private umask, none of its output is logged or returned
//! (it carries the URL and the code), and it runs in a process group of its
//! own that [`RunningSsoLogin`] kills as a whole, so a wrapper's children end
//! with it.

use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::Duration;

use aws_types::os_shim_internal::{Env, Fs};
use dbflux_core::auth::AuthSessionState;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// What the CLI needs from the daemon's environment: where it lives, the AWS
/// files of its user and the certificate authorities it trusts. Endpoint
/// variables are refused before this, and credential and proxy variables are
/// not passed on.
const CHILD_ENVIRONMENT: [&str; 7] = [
    "PATH",
    "HOME",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CA_BUNDLE",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
];

/// How long the output is read after the group was killed: a process that left
/// the group must not hold the result back.
const OUTPUT_DRAIN: Duration = Duration::from_secs(2);

/// The most of one line of output that is kept; the rest is read and dropped.
const MAX_LINE: usize = 8 * 1024;

/// Why a login could not be started. No variant carries CLI output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsoLoginError {
    /// There is no `aws` executable on this process's `PATH`.
    CliMissing,
    /// The environment or the AWS config is one a daemon must not run with.
    Refused(String),
    Failed(String),
}

/// How the CLI ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsoLoginExit {
    SignedIn,
    Denied,
    Expired,
    /// The CLI reported success, but the token file holds nothing the SDK can
    /// use.
    NoUsableToken,
    Failed(String),
}

/// What the running CLI did next.
pub enum SsoLoginStep {
    /// An `https://` line it printed, unchecked.
    Url(String),
    Exit(SsoLoginExit),
}

/// A login that passed the daemon's checks and has not started.
pub struct DaemonSsoLogin {
    profile_name: String,
    token_file: PathBuf,
    renewable: bool,
}

/// Checks that this process may run `aws sso login` for `profile_name`.
pub async fn prepare_daemon_sso_login(profile_name: &str) -> Result<DaemonSsoLogin, SsoLoginError> {
    let names: Vec<String> = std::env::vars_os()
        .filter_map(|(name, _)| name.into_string().ok())
        .collect();
    crate::egress::check_environment(names.iter().map(String::as_str))
        .map_err(|refusal| SsoLoginError::Refused(refusal.to_string()))?;
    crate::egress::AwsEgress::strict()
        .check_shared_config_files(
            &Env::real(),
            &Fs::real(),
            Some(profile_name),
            crate::egress::CredentialSource::Chain,
        )
        .await
        .map_err(|error| SsoLoginError::Refused(error.to_string()))?;
    let token = crate::auth::sdk_token_file(profile_name)
        .await
        .map_err(|error| SsoLoginError::Refused(error.to_string()))?;

    Ok(DaemonSsoLogin {
        profile_name: profile_name.to_string(),
        token_file: token.path,
        renewable: token.renewable,
    })
}

impl DaemonSsoLogin {
    /// The file the SDK reads the token from. Profiles that share an SSO
    /// session share it, so it names the session.
    pub fn token_file(&self) -> &Path {
        &self.token_file
    }

    /// Starts the CLI. Needs a Tokio runtime.
    pub fn start(&self) -> Result<RunningSsoLogin, SsoLoginError> {
        let mut command = super::login_command();
        // `=` keeps a profile name that starts with `-` from reading as an
        // option.
        command.arg(format!("--profile={}", self.profile_name));
        restrict(&self.token_file)?;
        confine(&mut command);
        command.env_clear();
        for name in CHILD_ENVIRONMENT {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }

        let mut command = Command::from(command);
        command.kill_on_drop(true);
        let child = command.spawn().map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => SsoLoginError::CliMissing,
            kind => SsoLoginError::Failed(format!("the aws command could not be started: {kind}")),
        })?;

        RunningSsoLogin::supervise(child, self.token_file.clone(), self.renewable)
    }
}

/// The CLI while it runs. Every method is safe to drop mid-way; dropping the
/// whole value kills its group, and [`Self::stop`] also reaps it.
pub struct RunningSsoLogin {
    child: Child,
    group: Option<i32>,
    urls: mpsc::Receiver<String>,
    stdout: Option<JoinHandle<()>>,
    stderr: Option<JoinHandle<Option<SsoLoginExit>>>,
    token_file: PathBuf,
    renewable: bool,
}

impl RunningSsoLogin {
    /// Takes over a child spawned as the leader of its own process group, with
    /// both outputs piped.
    pub(super) fn supervise(
        mut child: Child,
        token_file: PathBuf,
        renewable: bool,
    ) -> Result<Self, SsoLoginError> {
        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(SsoLoginError::Failed(
                "the output of the aws command could not be read".to_string(),
            ));
        };
        let (url_tx, urls) = mpsc::channel(8);
        // A child that was not waited for still has its id, which is also the
        // id of its group.
        let child_group = child.id().and_then(|id| i32::try_from(id).ok());

        Ok(Self {
            child,
            group: child_group,
            urls,
            stdout: Some(tokio::spawn(forward_urls(stdout, url_tx))),
            stderr: Some(tokio::spawn(classify_errors(stderr))),
            token_file,
            renewable,
        })
    }

    /// The next URL the CLI prints, or how it ended when it exits first.
    pub async fn next_step(&mut self) -> SsoLoginStep {
        let url = async {
            match self.urls.recv().await {
                Some(url) => Ok(url),
                None => std::future::pending().await,
            }
        };
        let exit = async { Err(self.child.wait().await) };
        match futures_lite::future::or(url, exit).await {
            Ok(url) => SsoLoginStep::Url(url),
            Err(status) => SsoLoginStep::Exit(self.ended(status).await),
        }
    }

    /// Waits for the CLI to exit and reaps it.
    pub async fn wait(&mut self) -> SsoLoginExit {
        let status = self.child.wait().await;
        self.ended(status).await
    }

    /// Kills the CLI and whatever it started, reaps it and waits for their
    /// output to close, so nothing is left that could store a token.
    pub async fn stop(mut self) {
        self.end_group();
        if self.child.id().is_some()
            && let Err(error) = self.child.kill().await
        {
            log::warn!("[aws sso login] could not stop the CLI: {error}");
        }
        drain(&mut self.stdout).await;
        drain(&mut self.stderr).await;
    }

    async fn ended(&mut self, status: std::io::Result<ExitStatus>) -> SsoLoginExit {
        // The CLI is gone; a child of its own must not outlive the login.
        self.end_group();
        drain(&mut self.stdout).await;
        let said = drain(&mut self.stderr).await.flatten();
        match status {
            Ok(status) if status.success() => self.signed_in(),
            Ok(status) => said.unwrap_or_else(|| failed_status(status)),
            Err(error) => SsoLoginExit::Failed(format!(
                "the aws command could not be waited for: {}",
                error.kind()
            )),
        }
    }

    /// Kills the group once: after it is empty its number can be reused, and a
    /// later signal would reach whoever got it.
    fn end_group(&mut self) {
        kill_group(self.group.take());
    }

    /// Success is what the SDK will find, not what the CLI says.
    fn signed_in(&self) -> SsoLoginExit {
        if let Err(SsoLoginError::Failed(reason)) = restrict(&self.token_file) {
            return SsoLoginExit::Failed(reason);
        }
        match crate::auth::sso_token_file_state(&self.token_file) {
            Some(AuthSessionState::Valid { .. }) => SsoLoginExit::SignedIn,
            // Due, with what renews it, which only an sso_session uses.
            None if self.renewable => SsoLoginExit::SignedIn,
            _ => SsoLoginExit::NoUsableToken,
        }
    }
}

impl Drop for RunningSsoLogin {
    fn drop(&mut self) {
        self.end_group();
        if let Some(task) = &self.stdout {
            task.abort();
        }
        if let Some(task) = &self.stderr {
            task.abort();
        }
    }
}

/// Waits, bounded, for a reader to reach the end of its stream, once.
async fn drain<T>(reader: &mut Option<JoinHandle<T>>) -> Option<T> {
    let task = reader.as_mut()?;
    let Ok(joined) = tokio::time::timeout(OUTPUT_DRAIN, task).await else {
        log::warn!("[aws sso login] a process still holds the CLI's output");
        return None;
    };
    *reader = None;
    joined.ok()
}

/// Puts the CLI in a process group of its own, with a umask that keeps what it
/// creates private whatever the daemon's umask is.
#[cfg(unix)]
fn confine(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;

    #[cfg(any(target_os = "macos", target_os = "freebsd"))]
    type Mode = u16;
    #[cfg(not(any(target_os = "macos", target_os = "freebsd")))]
    type Mode = u32;

    #[expect(
        unsafe_code,
        reason = "declaring the POSIX umask() symbol; the signature matches the libc contract"
    )]
    unsafe extern "C" {
        fn umask(mask: Mode) -> Mode;
    }

    command.process_group(0);
    // SAFETY: the closure runs in the forked child and only calls `umask`,
    // which is async-signal-safe, cannot fail and allocates nothing.
    #[expect(unsafe_code, reason = "sets the umask of the child only")]
    unsafe {
        command.pre_exec(|| {
            umask(0o077);
            Ok(())
        });
    }
}

#[cfg(not(unix))]
fn confine(_command: &mut std::process::Command) {}

// The groups this thread signalled: a test cannot see a signal sent to a
// group that is already empty.
#[cfg(all(test, unix))]
thread_local! {
    pub(super) static SIGNALLED: std::cell::RefCell<Vec<i32>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

/// Kills every process of the group, as `dbflux_core`'s hook runner does.
#[cfg(unix)]
fn kill_group(group: Option<i32>) {
    #[expect(
        unsafe_code,
        reason = "declaring the POSIX kill() symbol; the signature matches the libc contract"
    )]
    unsafe extern "C" {
        fn kill(pid: i32, signal: i32) -> i32;
    }

    const SIGKILL: i32 = 9;

    let Some(group) = group.filter(|group| *group > 0) else {
        return;
    };
    #[cfg(test)]
    SIGNALLED.with_borrow_mut(|signalled| signalled.push(group));
    // SAFETY: `-group` with `group > 0` addresses the group the child was
    // spawned into; a group that is already empty makes this fail harmlessly.
    #[expect(unsafe_code, reason = "signals the child's own process group")]
    unsafe {
        kill(-group, SIGKILL);
    }
}

#[cfg(not(unix))]
fn kill_group(_group: Option<i32>) {}

/// Leaves the token file, when there is one, to this user alone: a rewrite
/// keeps the mode a file already has.
fn restrict(token_file: &Path) -> Result<(), SsoLoginError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        match std::fs::set_permissions(token_file, std::fs::Permissions::from_mode(0o600)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(SsoLoginError::Failed(format!(
                    "the token file cannot be made private: {}",
                    error.kind()
                )));
            }
            _ => {}
        }
    }
    #[cfg(not(unix))]
    let _unused = token_file;
    Ok(())
}

fn failed_status(status: ExitStatus) -> SsoLoginExit {
    SsoLoginExit::Failed(match status.code() {
        Some(code) => format!("the aws command exited with status {code}"),
        None => "the aws command was ended by a signal".to_string(),
    })
}

/// Reads `output` to its end, so the CLI never blocks or takes a SIGPIPE, and
/// hands each line to `line`, cut at [`MAX_LINE`]; the flag says it was cut.
async fn each_line(output: impl AsyncRead + Unpin, mut line: impl FnMut(&str, bool)) {
    let mut reader = BufReader::new(output);
    let mut kept = Vec::new();
    let mut cut = false;
    loop {
        let buffer = match reader.fill_buf().await {
            Ok(buffer) if !buffer.is_empty() => buffer,
            _ => break,
        };
        let newline = buffer.iter().position(|byte| *byte == b'\n');
        let part = buffer
            .split(|byte| *byte == b'\n')
            .next()
            .unwrap_or_default();
        let room = MAX_LINE - kept.len();
        cut |= part.len() > room;
        kept.extend(part.iter().take(room));
        let used = newline.map_or(buffer.len(), |end| end + 1);
        reader.consume(used);
        if newline.is_some() {
            line(String::from_utf8_lossy(&kept).trim(), cut);
            kept.clear();
            cut = false;
        }
    }
    if !kept.is_empty() {
        line(String::from_utf8_lossy(&kept).trim(), cut);
    }
}

pub(super) async fn forward_urls(output: impl AsyncRead + Unpin, urls: mpsc::Sender<String>) {
    each_line(output, |line, cut| {
        // A cut URL is not the URL. A full or closed channel means nobody
        // needs more of them.
        if !cut && line.starts_with("https://") && urls.try_send(line.to_string()).is_err() {
            log::debug!("[aws sso login] a further URL was not forwarded");
        }
    })
    .await;
}

/// What the CLI's error output says happened, keeping none of it.
pub(super) async fn classify_errors(output: impl AsyncRead + Unpin) -> Option<SsoLoginExit> {
    let mut exit = None;
    each_line(output, |line, _cut| {
        if line.contains("AccessDeniedException") {
            exit = Some(SsoLoginExit::Denied);
        } else if line.contains("ExpiredTokenException")
            || line.contains("pending authorization to retrieve an SSO token has expired")
        {
            exit = Some(SsoLoginExit::Expired);
        }
    })
    .await;
    exit
}
