//! The production transport: the hardened `ssh` as a child process.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::AsyncReadExt as _;
use tokio::process::{Child, ChildStderr, Command};
use tokio::task::JoinHandle;

use super::{Connector, ExitReport, Transport, TransportProcess};
use crate::argv::ssh_argv;
use crate::record::MachineRecord;

/// How much of `ssh`'s stderr is kept. Its refusals are a few lines.
const STDERR_LIMIT: usize = 4096;
/// How long a finished link waits for `ssh` to exit before killing it.
const EXIT_GRACE: Duration = Duration::from_secs(2);

/// The variables `ssh` is allowed to inherit.
///
/// `ssh` needs `HOME` for the default identity, `SSH_AUTH_SOCK` for an agent
/// (the way a FIDO2 key is used without re-entering a PIN per connection) and
/// `PATH`. Everything else is dropped, so an `SSH_ASKPASS`, an `LD_PRELOAD` or
/// a locale cannot change what the bridge does or prints. `LC_ALL=C` fixes the
/// wording [`super::classify_exit`] reads.
const INHERITED_VARIABLES: [&str; 6] = [
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SSH_AUTH_SOCK",
    "XDG_RUNTIME_DIR",
];

#[cfg(windows)]
const INHERITED_VARIABLES_WINDOWS: [&str; 3] = ["SystemRoot", "USERPROFILE", "TEMP"];

/// Spawns `ssh` with the C7 argv.
pub struct SshConnector {
    program: PathBuf,
}

impl SshConnector {
    pub fn new() -> Self {
        Self {
            program: PathBuf::from("ssh"),
        }
    }

    /// Uses another `ssh` binary, for a packaged client or a test.
    pub fn with_program(program: PathBuf) -> Self {
        Self { program }
    }
}

impl Default for SshConnector {
    fn default() -> Self {
        Self::new()
    }
}

/// The variables to pass on, picked from `environment`.
pub(crate) fn bridge_environment(
    environment: impl IntoIterator<Item = (OsString, OsString)>,
) -> Vec<(OsString, OsString)> {
    #[cfg(windows)]
    let allowed: Vec<&str> = INHERITED_VARIABLES
        .into_iter()
        .chain(INHERITED_VARIABLES_WINDOWS)
        .collect();
    #[cfg(not(windows))]
    let allowed: Vec<&str> = INHERITED_VARIABLES.to_vec();

    environment
        .into_iter()
        .filter(|(name, _)| {
            name.to_str()
                .is_some_and(|name| is_allowed(name, &allowed, cfg!(windows)))
        })
        .collect()
}

/// Windows variable names are case-insensitive (`Path`, `SYSTEMROOT`), so the
/// allowlist would otherwise drop the very entries it names.
fn is_allowed(name: &str, allowed: &[&str], case_insensitive: bool) -> bool {
    allowed.iter().any(|allowed| {
        if case_insensitive {
            allowed.eq_ignore_ascii_case(name)
        } else {
            *allowed == name
        }
    })
}

/// Appends `bytes`, then drops the oldest ones past `limit`: the last lines of
/// stderr are the ones that say why ssh stopped.
fn push_tail(buffer: &mut Vec<u8>, bytes: &[u8], limit: usize) {
    buffer.extend_from_slice(bytes);
    let excess = buffer.len().saturating_sub(limit);
    buffer.drain(..excess);
}

#[async_trait]
impl Connector for SshConnector {
    async fn open(&self, machine: &MachineRecord, pin_file: &Path) -> Result<Transport, String> {
        let argv = ssh_argv(machine, pin_file).map_err(|error| error.to_string())?;
        let mut command = Command::new(&self.program);
        command
            .args(argv)
            .env_clear()
            .envs(bridge_environment(std::env::vars_os()))
            .env("LC_ALL", "C")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = command.spawn().map_err(|error| error.to_string())?;
        let stdin = child.stdin.take().ok_or("ssh has no stdin")?;
        let stdout = child.stdout.take().ok_or("ssh has no stdout")?;
        let stderr = child.stderr.take().ok_or("ssh has no stderr")?;

        let captured = Arc::new(Mutex::new(Vec::new()));
        let stderr_task = tokio::spawn(capture_stderr(stderr, captured.clone()));

        Ok(Transport {
            reader: Box::new(stdout),
            writer: Box::new(stdin),
            process: Box::new(SshProcess {
                child,
                captured,
                stderr_task,
            }),
        })
    }
}

async fn capture_stderr(mut stderr: ChildStderr, captured: Arc<Mutex<Vec<u8>>>) {
    let mut chunk = [0u8; 1024];
    loop {
        match stderr.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => {
                let mut buffer = captured.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(received) = chunk.get(..read) {
                    push_tail(&mut buffer, received, STDERR_LIMIT);
                }
            }
        }
    }
}

struct SshProcess {
    child: Child,
    captured: Arc<Mutex<Vec<u8>>>,
    stderr_task: JoinHandle<()>,
}

#[async_trait]
impl TransportProcess for SshProcess {
    async fn finish(mut self: Box<Self>) -> Option<ExitReport> {
        let code = match tokio::time::timeout(EXIT_GRACE, self.child.wait()).await {
            Ok(Ok(status)) => status.code(),
            Ok(Err(error)) => {
                log::debug!("could not wait for ssh: {error}");
                None
            }
            Err(_) => {
                if let Err(error) = self.child.kill().await {
                    log::debug!("could not kill ssh: {error}");
                }
                None
            }
        };
        if tokio::time::timeout(EXIT_GRACE, &mut self.stderr_task)
            .await
            .is_err()
        {
            self.stderr_task.abort();
        }

        let bytes = self
            .captured
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Some(ExitReport {
            code,
            stderr: String::from_utf8_lossy(&bytes).into_owned(),
        })
    }
}

#[cfg(test)]
mod tests;
