//! Running `aws sso login`: the desktop's blocking runner here, and the
//! daemon's supervised one in `daemon`.

#![allow(clippy::result_large_err)]

mod daemon;
#[cfg(test)]
mod tests;

use std::io::{BufRead, BufReader};
use std::process::{Child, ChildStderr, ChildStdout, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dbflux_core::DbError;

pub use daemon::{
    DaemonSsoLogin, RunningSsoLogin, SsoLoginError, SsoLoginExit, SsoLoginStep,
    prepare_daemon_sso_login,
};

/// How long the CLI has to print its first `https://` line.
const INITIAL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long to wait, after a first URL, for the `user_code=` variant.
const AUTOFILL_GRACE: Duration = Duration::from_millis(500);

type SharedChild = Arc<Mutex<Option<Child>>>;

pub struct SsoLoginHandle {
    /// The device-verification URL from `aws sso login` (e.g.
    /// `https://device.sso.us-east-1.amazonaws.com/?user_code=XXXX-XXXX`).
    /// `None` if the process started but did not emit a recognisable URL within
    /// the stdout-scan window.
    pub verification_url: Option<String>,

    /// Sender used to signal the background login thread to abort early.
    /// Sending any value sets `abort_flag` to `true`, which causes the drain
    /// thread to kill the CLI process and `wait_for_sso_session_blocking` to
    /// return an error immediately.
    pub abort_tx: SyncSender<()>,

    /// Shared abort flag, checked by the session-polling loop.
    /// Also accessible directly for callers that hold an `Arc` reference.
    pub(crate) abort_flag: Arc<AtomicBool>,
}

/// `aws sso login` without the profile.
///
/// `--use-device-code` forces the device-authorization grant instead of the
/// modern PKCE/loopback default. It yields a short verification URL with the
/// code autofilled (`...#/device?user_code=XXXX-YYYY`) — far cleaner to show
/// and copy than the long `/authorize?...&redirect_uri=127.0.0.1...` URL, and
/// it needs no local loopback listener (works on headless/remote setups).
fn login_command() -> Command {
    let mut command = Command::new("aws");
    command
        .args(["sso", "login", "--no-browser", "--use-device-code"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Starts `aws sso login --profile <name>`, reads stdout until the
/// verification URL appears, and returns an `SsoLoginHandle`.
///
/// This is a **blocking** function intended to be called inside a thread
/// (not on the GPUI background executor, which has no Tokio runtime).
/// After getting the handle, the caller must separately wait for the
/// SSO session to appear in the token cache via `wait_for_sso_session_blocking`.
///
/// `on_abort_ready` receives the abort sender as soon as it exists, before the
/// stdout scan that can last up to 30 seconds, so a caller can cancel the CLI
/// during that scan. Returning `false` aborts the login at once and makes this
/// function return a cancellation error. The same error is returned when the
/// login is aborted during the scan.
pub fn start_sso_login_blocking(
    profile_name: &str,
    on_abort_ready: impl FnOnce(&SyncSender<()>) -> bool,
) -> Result<SsoLoginHandle, DbError> {
    crate::egress::refuse_in_daemon_mode(
        "AWS SSO login",
        "it runs the `aws` command line tool and waits for a person at a browser, outside \
         the verified HTTP client; log in on a machine with a browser and give the daemon \
         the resulting credentials, or use static keys, a role or a web identity",
    )?;

    log::debug!(
        "Spawning 'aws sso login --no-browser --use-device-code --profile {}'",
        profile_name
    );
    let (child, stdout, stderr) = spawn_desktop_login(profile_name)?;

    // Shared abort flag. The drain thread and the session-polling loop both
    // check this flag; the caller signals abort by calling `abort_tx.send(())`.
    let abort_flag = Arc::new(AtomicBool::new(false));
    let (abort_tx, abort_rx) = std::sync::mpsc::sync_channel::<()>(1);
    // Share the child handle so the drain thread can kill the process on abort.
    let child_handle: SharedChild = Arc::new(Mutex::new(Some(child)));
    watch_abort(abort_rx, Arc::clone(&abort_flag), Arc::clone(&child_handle));

    notify_abort_ready(on_abort_ready, &abort_tx)?;

    log_stderr(stderr);
    let lines = read_stdout(stdout, Arc::clone(&abort_flag), child_handle);
    let verification_url = scan_verification_url(lines);

    // An abort during the scan kills the CLI, which closes its stdout and
    // ends the scan early; the login must not be reported as started.
    if abort_flag.load(Ordering::Acquire) {
        return Err(sso_login_cancelled_error());
    }

    log::debug!("AWS SSO login verification URL: {:?}", verification_url);

    Ok(SsoLoginHandle {
        verification_url,
        abort_tx,
        abort_flag,
    })
}

fn spawn_desktop_login(profile_name: &str) -> Result<(Child, ChildStdout, ChildStderr), DbError> {
    let mut command = login_command();
    command.args(["--profile", profile_name]);

    // The AWS CLI is an external program DBFlux starts for the user, so it runs with the
    // environment the user gave DBFlux, without this process's Vulkan driver selection.
    dbflux_core::child_environment::restore_child_environment(&mut command);

    let mut child = command.spawn().map_err(|err| {
        DbError::ValueResolutionFailed(format!(
            "Failed to spawn 'aws sso login': {}. Is the AWS CLI installed?",
            err
        ))
    })?;

    #[expect(
        clippy::expect_used,
        reason = "stdout was set to Stdio::piped, so the capture handle is guaranteed to exist; capture-handle invariant, not error recovery"
    )]
    let stdout = child.stdout.take().expect("stdout was piped");
    #[expect(
        clippy::expect_used,
        reason = "stderr was set to Stdio::piped, so the capture handle is guaranteed to exist; capture-handle invariant, not error recovery"
    )]
    let stderr = child.stderr.take().expect("stderr was piped");

    Ok((child, stdout, stderr))
}

/// Forwards abort channel signals to the shared flag, and stops the CLI right
/// away: after printing the URL it writes nothing more, so the stdout reader
/// would not notice the abort until the CLI exits on its own.
fn watch_abort(abort_rx: Receiver<()>, abort_flag: Arc<AtomicBool>, child: SharedChild) {
    std::thread::spawn(move || {
        if abort_rx.recv().is_ok() {
            abort_flag.store(true, Ordering::Release);
            if let Ok(mut guard) = child.lock()
                && let Some(mut child) = guard.take()
            {
                if let Err(error) = child.kill() {
                    log::warn!("[aws sso login] could not stop the CLI on abort: {}", error);
                }
                if let Err(error) = child.wait() {
                    log::warn!("[aws sso login] could not reap the CLI on abort: {}", error);
                }
            }
        }
    });
}

/// Drains stderr in a background thread so the process does not block on its
/// stderr buffer.
fn log_stderr(stderr: ChildStderr) {
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            log::debug!("[aws sso login stderr] {}", line);
        }
    });
}

/// Streams stdout into a channel from a reader thread.
///
/// stdout must NOT be dropped before the process exits: closing the read end
/// of the pipe sends SIGPIPE to the CLI, killing it before the user can
/// complete the browser flow. The thread keeps the pipe open until the process
/// exits, the abort flag fires, or the receiver goes away.
fn read_stdout(
    stdout: ChildStdout,
    abort_flag: Arc<AtomicBool>,
    child: SharedChild,
) -> Receiver<String> {
    let (line_tx, line_rx) = std::sync::mpsc::channel::<String>();

    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if abort_flag.load(Ordering::Acquire) {
                log::debug!("[aws sso login drain] abort signalled, killing process");
                if let Ok(mut guard) = child.lock()
                    && let Some(mut child) = guard.take()
                {
                    #[expect(
                        clippy::let_underscore_must_use,
                        reason = "legacy discard; handle the Result with ?, log_err or report_error"
                    )]
                    let _ = child.kill();
                }
                return;
            }
            log::debug!("[aws sso login stdout] {}", line);
            if line_tx.send(line).is_err() {
                // Receiver dropped — drain remaining output silently.
                break;
            }
        }
        // Process ended; if the URL-scanning side is still waiting it
        // will observe `Disconnected` and fall back to whatever it had.
    });

    line_rx
}

/// Picks the URL to surface. The CLI has two output flows:
///
/// 1. **Device-code flow** (older / `--use-device-code`) prints the plain URL,
///    the code, and then an autofill URL with `user_code=`, which is the one
///    to surface.
/// 2. **PKCE / loopback flow** (modern default for AWS CLI v2) prints one
///    `/authorize?...` URL and then nothing until the browser flow completes,
///    so waiting for a `user_code=` line would hang forever.
///
/// So: once the first `https://` URL is seen, wait a short grace period for a
/// `user_code=` variant and otherwise accept the first one.
fn scan_verification_url(line_rx: Receiver<String>) -> Option<String> {
    let mut found_url: Option<String> = None;
    let mut fallback_url: Option<String> = None;
    let deadline = Instant::now() + INITIAL_TIMEOUT;

    while found_url.is_none() {
        let now = Instant::now();
        let timeout = if fallback_url.is_some() {
            AUTOFILL_GRACE
        } else if now >= deadline {
            break;
        } else {
            deadline - now
        };

        match line_rx.recv_timeout(timeout) {
            Ok(line) => {
                let trimmed = line.trim().to_string();
                if trimmed.starts_with("https://") {
                    if trimmed.contains("user_code=") {
                        found_url = Some(trimmed);
                        break;
                    } else if fallback_url.is_none() {
                        fallback_url = Some(trimmed);
                    }
                }
            }
            Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
        }
    }

    // Drain remaining lines in a background thread so the pipe stays open
    // until the CLI exits. Without this drain the OS pipe buffer fills and the
    // CLI blocks on its writes.
    std::thread::spawn(move || {
        for _line in line_rx {
            // Already logged by the reader thread.
        }
    });

    found_url.or(fallback_url)
}

pub(crate) fn sso_login_cancelled_error() -> DbError {
    DbError::ValueResolutionFailed("AWS SSO login was cancelled".to_string())
}

/// Hands the abort sender to its owner. When the owner declines, the login is
/// aborted right away, so the CLI is stopped before anything waits on it.
fn notify_abort_ready(
    on_abort_ready: impl FnOnce(&SyncSender<()>) -> bool,
    abort_tx: &SyncSender<()>,
) -> Result<(), DbError> {
    if on_abort_ready(abort_tx) {
        return Ok(());
    }

    crate::auth::send_abort(abort_tx);
    Err(sso_login_cancelled_error())
}
