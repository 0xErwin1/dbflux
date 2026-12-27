//! The daemon's SSM hop: one `aws ssm start-session` per connection, whose
//! plugin forwards a loopback port to the database. The daemon dials that port
//! itself and hands the driver the stream, so the driver keeps the database's
//! real host name and verifies TLS against it.
//!
//! The plugin has no transport but a loopback port, so while the tunnel is open
//! other local users of the server can reach it: the one exception to C6, with
//! the database's own login still in front of them.
//!
//! The port is chosen before the plugin binds it, and another process can take
//! it first. It is therefore dialled only while every listener that would
//! accept the connection belongs to a process of the group started here, which
//! is checked before and after each dial.

use std::fmt;
use std::io::Read;
use std::net::{SocketAddr, TcpStream};
use std::process::Child;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use dbflux_aws::child_process::{
    BoundedLines, check_daemon_cli, confine, group_exists, interrupt_group, kill_group,
    restrict_environment,
};
use dbflux_core::{
    CancelToken, DbError, ProvidedStream, StreamDialer, TransportKind, TransportRoute,
};

mod listener;

use self::listener::SocketTable;

/// How long a tunnel has to start listening.
pub(super) const READY_LIMIT: Duration = Duration::from_secs(30);

/// How often a starting tunnel is checked: nothing signals that a listener
/// appeared.
const READY_POLL: Duration = Duration::from_millis(50);

/// How long the output of an ended CLI is read before it is given up on.
const OUTPUT_DRAIN: Duration = Duration::from_secs(2);

/// How long the plugin has to close its session before its group is killed.
const END_GRACE: Duration = Duration::from_secs(2);

const DIAL_LIMIT: Duration = Duration::from_secs(5);

/// Why a tunnel did not open. No variant carries CLI output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SsmTunnelError {
    CliMissing,
    PluginMissing,
    AccessDenied,
    NotConnected,
    TimedOut(Duration),
    Cancelled,
    /// The request, the environment or the AWS config is one a daemon must not
    /// run the CLI with.
    Refused(String),
    Failed(String),
}

impl fmt::Display for SsmTunnelError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CliMissing => formatter.write_str(
                "the SSM tunnel needs the AWS CLI (`aws`), which is not on this server's PATH",
            ),
            Self::PluginMissing => formatter.write_str(
                "the SSM tunnel needs `session-manager-plugin`, which the AWS CLI did not find \
                 on this server",
            ),
            Self::AccessDenied => formatter
                .write_str("AWS denied access to start the SSM session with this auth profile"),
            Self::NotConnected => formatter.write_str(
                "the instance is not connected to Systems Manager: check that it runs and that \
                 its SSM agent is online",
            ),
            Self::TimedOut(limit) => write!(
                formatter,
                "the SSM tunnel did not come up within {} seconds",
                limit.as_secs()
            ),
            Self::Cancelled => {
                formatter.write_str("the connect was cancelled while the SSM tunnel was starting")
            }
            Self::Refused(reason) | Self::Failed(reason) => formatter.write_str(reason),
        }
    }
}

impl std::error::Error for SsmTunnelError {}

/// What a tunnel leads to and through what.
pub(super) struct SsmRequest {
    pub(super) instance_id: String,
    pub(super) region: String,
    /// The database's host, as the profile names it.
    pub(super) host: String,
    /// The port the driver dials.
    pub(super) driver_port: u16,
    /// The port the tunnel leads to on that host.
    pub(super) remote_port: u16,
    pub(super) aws_profile: String,
}

/// The CLI and everything it started. One thread waits for the CLI and ends
/// what it leaves behind.
struct Process {
    group: Option<i32>,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    /// The CLI's status code, once it was reaped.
    exit: Option<Option<i32>>,
    /// The group was asked to end.
    ending: bool,
    /// Nothing of the group is left to signal.
    gone: bool,
}

impl Process {
    fn watch(mut child: Child) -> Arc<Self> {
        let process = Arc::new(Self {
            group: i32::try_from(child.id()).ok(),
            state: Mutex::default(),
            changed: Condvar::new(),
        });
        let watched = Arc::clone(&process);
        std::thread::spawn(move || {
            let status = child
                .wait()
                .inspect_err(|error| {
                    log::warn!("[ssm] the CLI could not be waited for: {}", error.kind());
                })
                .ok();
            lock(&watched.state).exit = Some(status.and_then(|status| status.code()));
            watched.changed.notify_all();
            // Once it is reaped, the group's id stays taken only while the
            // group has a member, so it is signalled only then.
            if group_exists(watched.group) {
                watched.end();
                let deadline = Instant::now() + END_GRACE * 2;
                while group_exists(watched.group) && Instant::now() < deadline {
                    std::thread::sleep(READY_POLL);
                }
            }
            lock(&watched.state).gone = true;
            watched.changed.notify_all();
        });
        process
    }

    /// Asks the group to end, so the plugin closes its session at AWS, and
    /// kills what is left after [`END_GRACE`]. Never waits.
    fn end(self: &Arc<Self>) {
        {
            let mut state = lock(&self.state);
            if state.gone || state.ending {
                return;
            }
            state.ending = true;
            interrupt_group(self.group);
        }
        let process = Arc::clone(self);
        std::thread::spawn(move || {
            if !process.wait_gone(Instant::now() + END_GRACE) {
                process.kill();
            }
        });
    }

    fn kill(&self) {
        let state = lock(&self.state);
        if !state.gone {
            kill_group(self.group);
        }
    }

    /// Whether nothing was left by `deadline`.
    fn wait_gone(&self, deadline: Instant) -> bool {
        let left = deadline.saturating_duration_since(Instant::now());
        let (state, _) = self
            .changed
            .wait_timeout_while(lock(&self.state), left, |state| !state.gone)
            .unwrap_or_else(PoisonError::into_inner);
        state.gone
    }

    fn exit(&self) -> Option<Option<i32>> {
        lock(&self.state).exit
    }

    /// Whether the CLI no longer runs, also before its thread has said so.
    fn has_exited(&self) -> bool {
        self.exit().is_some()
            || self.group.is_none_or(|cli| {
                std::fs::read_to_string(format!("/proc/{cli}/stat"))
                    .ok()
                    .and_then(|stat| {
                        stat.rsplit_once(')')
                            .map(|(_, rest)| rest.trim_start().starts_with('Z'))
                    })
                    .unwrap_or(true)
            })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Every tunnel of the daemon, so its shutdown ends those still starting, still
/// held by work that has not stopped, or still closing.
#[derive(Default)]
pub(crate) struct SsmTunnels {
    closed: AtomicBool,
    live: Mutex<Vec<Arc<Process>>>,
    table: SocketTable,
}

impl SsmTunnels {
    #[cfg(test)]
    pub(super) fn with_socket_table(table: &'static str) -> Self {
        Self {
            table: SocketTable(table),
            ..Self::default()
        }
    }

    /// Ends every tunnel, refuses new ones and returns once nothing is left to
    /// kill, within [`END_GRACE`].
    pub(crate) fn close(&self) {
        let processes = {
            let mut live = lock(&self.live);
            self.closed.store(true, Ordering::SeqCst);
            std::mem::take(&mut *live)
        };
        for process in &processes {
            process.end();
        }
        let deadline = Instant::now() + END_GRACE;
        for process in &processes {
            if !process.wait_gone(deadline) {
                process.kill();
            }
        }
    }
    /// Starts a tunnel and waits until its plugin listens. Blocks; needs a
    /// Tokio runtime to check the AWS config.
    pub(super) fn open(
        &self,
        request: SsmRequest,
        limit: Duration,
        cancel: &CancelToken,
    ) -> Result<SsmHop, SsmTunnelError> {
        if !cfg!(target_os = "linux") {
            return Err(SsmTunnelError::Refused(
                "this server cannot tell who listens on the tunnel's port, so it opens SSM \
                 tunnels on Linux only"
                    .to_string(),
            ));
        }
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|error| SsmTunnelError::Failed(error.to_string()))?;
        runtime
            .block_on(check_daemon_cli(&request.aws_profile))
            .map_err(SsmTunnelError::Refused)?;

        let port = dbflux_ssm::free_loopback_port()
            .map_err(|error| SsmTunnelError::Failed(error.to_string()))?;
        // Before anything is started: without the table, nobody could tell
        // whose the port is.
        self.table
            .is_owned_by(port, None)
            .map_err(SsmTunnelError::Failed)?;
        let (process, mut output) = self.spawn(&request, port)?;
        let deadline = Instant::now() + limit;
        let group = process.group;
        let table = self.table;
        loop {
            if cancel.is_cancelled() || self.closed.load(Ordering::SeqCst) {
                process.end();
                return Err(SsmTunnelError::Cancelled);
            }
            if let Some(code) = process.exit() {
                return Err(output.failure(code));
            }
            match table.is_owned_by(port, group) {
                Ok(true) => break,
                Ok(false) => {}
                Err(reason) => {
                    process.end();
                    return Err(SsmTunnelError::Failed(reason));
                }
            }
            if Instant::now() >= deadline {
                process.end();
                return Err(SsmTunnelError::TimedOut(limit));
            }
            std::thread::sleep(READY_POLL);
        }
        log::info!(
            "[ssm] tunnel to {}:{} is ready",
            request.host,
            request.remote_port
        );
        Ok(SsmHop {
            process,
            port,
            table,
            closed: AtomicBool::new(false),
            request,
        })
    }

    fn spawn(
        &self,
        request: &SsmRequest,
        port: u16,
    ) -> Result<(Arc<Process>, Output), SsmTunnelError> {
        let mut command = dbflux_ssm::start_session_command(
            &request.instance_id,
            &request.region,
            &request.host,
            request.remote_port,
            port,
        )
        .map_err(|error| SsmTunnelError::Refused(error.to_string()))?;
        confine(&mut command);
        restrict_environment(&mut command);
        command.env("AWS_REGION", &request.region);
        command.env("AWS_PROFILE", &request.aws_profile);

        // Held over the spawn, so a shutdown either sees this process or
        // refuses it.
        let mut live = lock(&self.live);
        if self.closed.load(Ordering::SeqCst) {
            return Err(SsmTunnelError::Cancelled);
        }
        let mut child = command.spawn().map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => SsmTunnelError::CliMissing,
            kind => SsmTunnelError::Failed(format!("the aws command could not be started: {kind}")),
        })?;
        let (said, output) = channel();
        let mut readers = 0;
        if let Some(stdout) = child.stdout.take() {
            read_output(stdout, said.clone());
            readers += 1;
        }
        if let Some(stderr) = child.stderr.take() {
            read_output(stderr, said);
            readers += 1;
        }
        let process = Process::watch(child);
        live.retain(|process| !lock(&process.state).gone);
        live.push(Arc::clone(&process));
        Ok((process, Output { output, readers }))
    }
}

/// What the readers of the CLI's output recognised in it.
struct Output {
    output: Receiver<Option<SsmTunnelError>>,
    readers: usize,
}

impl Output {
    /// Why the CLI ended with `code` before the tunnel was up.
    fn failure(&mut self, code: Option<i32>) -> SsmTunnelError {
        let said = (0..self.readers)
            .filter_map(|_| self.output.recv_timeout(OUTPUT_DRAIN).ok())
            .flatten()
            .next();
        said.unwrap_or_else(|| {
            SsmTunnelError::Failed(match code {
                Some(code) => format!("the aws command exited with status {code}"),
                None => "the aws command was ended by a signal".to_string(),
            })
        })
    }
}

/// Reads `output` to its end for as long as the tunnel lives, so the CLI never
/// blocks, keeping nothing but which failure it named.
fn read_output(mut output: impl Read + Send + 'static, said: Sender<Option<SsmTunnelError>>) {
    std::thread::spawn(move || {
        let mut found = None;
        let mut classify = |line: &str, _cut: bool| {
            let failure = if line.contains("SessionManagerPlugin is not found") {
                SsmTunnelError::PluginMissing
            } else if line.contains("AccessDeniedException") {
                SsmTunnelError::AccessDenied
            } else if line.contains("TargetNotConnected") {
                SsmTunnelError::NotConnected
            } else {
                return;
            };
            found = Some(failure);
        };
        let mut lines = BoundedLines::default();
        let mut buffer = [0_u8; 4096];
        loop {
            match output.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    lines.push(buffer.get(..read).unwrap_or_default(), &mut classify);
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        lines.finish(&mut classify);
        // Nobody listens once the tunnel is up.
        if said.send(found).is_err() {
            log::debug!("[ssm] the CLI's output closed");
        }
    });
}

/// One open tunnel. Dropping it ends the CLI and the plugin.
pub(crate) struct SsmHop {
    process: Arc<Process>,
    port: u16,
    table: SocketTable,
    closed: AtomicBool,
    request: SsmRequest,
}

impl SsmHop {
    /// Cheap enough to ask before every request: the CLI ends when its plugin
    /// does.
    fn ended(&self) -> Option<String> {
        (self.closed.load(Ordering::SeqCst) || self.process.has_exited())
            .then(|| self.ended_reason())
    }

    fn ended_reason(&self) -> String {
        format!(
            "the SSM tunnel to {}:{} ended; reconnect to open it again",
            self.request.host, self.request.remote_port
        )
    }

    /// [`Self::ended`], or the port no longer belongs to the tunnel.
    fn cannot_dial(&self) -> Option<String> {
        self.ended().or_else(
            || match self.table.is_owned_by(self.port, self.process.group) {
                Ok(true) => None,
                Ok(false) => Some(self.ended_reason()),
                Err(reason) => Some(reason),
            },
        )
    }
}

impl StreamDialer for SsmHop {
    #[allow(clippy::result_large_err)]
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        if let Some(reason) = self.ended() {
            return Err(DbError::connection_failed(reason));
        }
        if host != self.request.host || port != self.request.driver_port {
            return Err(DbError::connection_failed(format!(
                "the SSM tunnel leads to {}:{} only, and {host}:{port} was asked for",
                self.request.host, self.request.driver_port
            )));
        }
        let address = SocketAddr::from(([127, 0, 0, 1], self.port));
        dial_while_ours(
            || self.cannot_dial(),
            || TcpStream::connect_timeout(&address, DIAL_LIMIT),
        )
        .map(ProvidedStream::Tcp)
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::SsmTunnel,
            via: format!(
                "SSM tunnel through {} in {}",
                self.request.instance_id, self.request.region
            ),
        }
    }

    fn failure(&self) -> Option<String> {
        self.ended()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.process.end();
    }
}

impl Drop for SsmHop {
    fn drop(&mut self) {
        self.process.end();
    }
}

/// Connects only while the port is the tunnel's: it is asked before the dial,
/// and after it, because the listener may have changed hands in between.
#[allow(clippy::result_large_err)]
fn dial_while_ours<T>(
    refusal: impl Fn() -> Option<String>,
    connect: impl FnOnce() -> std::io::Result<T>,
) -> Result<T, DbError> {
    if let Some(reason) = refusal() {
        return Err(DbError::connection_failed(reason));
    }
    let stream = connect().map_err(|error| {
        DbError::connection_failed(format!(
            "the SSM tunnel did not take the connection: {}",
            error.kind()
        ))
    })?;
    match refusal() {
        Some(reason) => Err(DbError::connection_failed(reason)),
        None => Ok(stream),
    }
}

#[cfg(test)]
mod tests;
