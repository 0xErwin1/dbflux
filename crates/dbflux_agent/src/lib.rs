//! `dbflux-agent`: the forced command an agent's SSH key runs (C2', C4, S6).
//!
//! An agent reaches the daemon over SSH, and the key it authenticates with runs
//! this program instead of a shell:
//!
//! ```text
//! restrict,command="dbflux-agent" ssh-ed25519 AAAA... agent@example
//! ```
//!
//! It does one thing: it copies its stdin to the daemon's agent socket and the
//! socket's bytes back to its stdout, in both directions, until either side
//! closes. The daemon serves the MCP session on the other end of that socket.
//!
//! # There is no identity in this process
//!
//! The forwarder carries no client id and accepts none. The agent's identity is
//! the kernel-attested uid of this connection, which the daemon reads through
//! `SO_PEERCRED` and an SSH peer cannot forge (C2'). For the same reason the
//! forced command sets nothing: `restrict,command="dbflux-agent"` passes no
//! argument, and the socket path is compiled in.
//!
//! # It links nothing from DBFlux
//!
//! The process runs inside an agent's login account and holds no database, no
//! profile and no secret. Tokio is its only dependency, and `scripts/lint.py
//! agent-deps` fails when a `dbflux_*` crate, an embedded engine or a GUI crate
//! reaches it.
//!
//! # It verifies the server before it writes a byte
//!
//! A local process that could impersonate the daemon would receive the agent's
//! session, so the forwarder refuses to write anything until it knows who is on
//! the other end. The expected uid is the owner of the socket file, which is
//! trustworthy because C10' puts the socket in a root-owned directory: lstat the
//! path, refuse a symlink or anything that is not a socket, and require the
//! connected peer's uid to be that owner's. See [`verify`].
//!
//! # Stdout is the MCP stream
//!
//! Nothing but forwarded bytes goes to stdout. Diagnostics go to stderr, and the
//! exit code says what happened: [`EXIT_OK`] after a clean end, [`EXIT_REFUSED`]
//! when the daemon is unreachable or refused, [`EXIT_USAGE`] for an invocation
//! the forced command never makes.

#![cfg(unix)]

mod args;
mod hardening;
mod verify;

use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;

use args::{HELP, Invocation, Options, parse};

/// The socket the daemon serves agents on. An agent's forced command passes no
/// argument and uses this path; the operator's passes `--socket` with the
/// operator socket's path.
pub const DEFAULT_SOCKET_PATH: &str = "/run/dbflux/agent.sock";

/// How much of the daemon's stream is copied to stdout in one write. Small
/// enough that an interactive answer is not held back, large enough that a
/// result set is not written a few bytes at a time.
const FORWARD_BUFFER_SIZE: usize = 16 * 1024;

/// The session ended cleanly, or either side closed the stream.
pub const EXIT_OK: u8 = 0;
/// The daemon could not be reached, or the forwarder refused to talk to it.
pub const EXIT_REFUSED: u8 = 1;
/// The invocation is not one this program accepts.
pub const EXIT_USAGE: u8 = 2;

/// Runs one invocation and returns the process exit code.
pub fn run(arguments: impl IntoIterator<Item = std::ffi::OsString>) -> u8 {
    match parse(arguments) {
        Ok(Invocation::Help) => print_on_stdout(HELP),
        Ok(Invocation::Version) => {
            print_on_stdout(concat!("dbflux-agent ", env!("CARGO_PKG_VERSION"), "\n"))
        }
        Ok(Invocation::Run(options)) => forward(&options),
        Err(error) => {
            eprintln!("dbflux-agent: {error}");
            eprintln!("\n{HELP}");
            EXIT_USAGE
        }
    }
}

/// `--help` and `--version` print where a shell expects them. No MCP stream
/// exists in those invocations, which is why they are the only writes to stdout
/// that are not forwarded bytes.
fn print_on_stdout(text: &str) -> u8 {
    let mut stdout = io::stdout();
    match stdout
        .write_all(text.as_bytes())
        .and_then(|()| stdout.flush())
    {
        Ok(()) => EXIT_OK,
        Err(error) => {
            eprintln!("dbflux-agent: cannot write to stdout: {error}");
            EXIT_REFUSED
        }
    }
}

/// Connects to the daemon, verifies who it is, and copies until either side
/// closes.
fn forward(options: &Options) -> u8 {
    // Before the first byte: the operator's passphrase passes through this
    // process (C11), so a process that cannot be made undumpable does not run.
    if let Err(error) = hardening::forbid_memory_dumps() {
        eprintln!(
            "dbflux-agent: cannot disable core dumps and memory reads for this process: {error}"
        );
        return EXIT_REFUSED;
    }

    let stream = match connect_verified(options) {
        Ok(stream) => stream,
        Err(error) => {
            eprintln!("dbflux-agent: {error}");
            return EXIT_REFUSED;
        }
    };

    match copy_until_either_side_closes(stream) {
        Ok(Ended::DaemonClosed { forwarded: 0 }) => {
            eprintln!(
                "dbflux-agent: the daemon at {} closed the connection before replying; it closes \
                 a connection that sends nothing for a few seconds, and one that is over a limit",
                options.socket.display()
            );
            EXIT_REFUSED
        }
        Ok(Ended::DaemonClosed { .. } | Ended::StdoutClosed) => EXIT_OK,
        Err(error) => {
            eprintln!(
                "dbflux-agent: forwarding to {} failed: {error}",
                options.socket.display()
            );
            EXIT_REFUSED
        }
    }
}

/// Opens the agent socket and refuses it unless the peer is the user who owns
/// the socket file.
///
/// A root peer is retried with an exponential backoff bounded in total: the
/// kernel credits a connection queued before the daemon called `listen` to the
/// process that listened first, which under socket activation is PID 1. Nothing is written to such a connection — it is dropped
/// and a new one is opened, because the credentials are copied at connect time.
fn connect_verified(options: &Options) -> Result<UnixStream, AgentError> {
    // The directory first: the socket file's owner only means something if nobody
    // else could have created that file. Then the file itself, so a path that is a
    // symlink or not a socket is refused without touching it.
    verify::verify_socket_directory(&options.socket, options.development)?;
    let owner_uid = verify::socket_owner_uid(&options.socket)?;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .map_err(AgentError::Runtime)?;

    let mut schedule = verify::RetrySchedule::default();
    loop {
        if let Some(stream) = runtime.block_on(connect_once(options, owner_uid))? {
            return Ok(stream);
        }
        // Activation is still in progress: the queued connection belongs to the
        // process that listened, not to the daemon. Nothing was written to it.
        match schedule.next_delay() {
            Some(delay) => std::thread::sleep(delay),
            None => {
                return Err(AgentError::Refused(verify::Refusal::ServerStillRoot {
                    path: options.socket.clone(),
                    attempts: schedule.connections(),
                    waited: schedule.waited(),
                }));
            }
        }
    }
}

/// Opens one connection and decides whether it is the daemon.
///
/// `Ok(None)` means the connection was closed untouched and another attempt is
/// worth making.
async fn connect_once(options: &Options, owner_uid: u32) -> Result<Option<UnixStream>, AgentError> {
    let stream = tokio::net::UnixStream::connect(&options.socket)
        .await
        .map_err(|source| AgentError::Unreachable {
            path: options.socket.clone(),
            source,
        })?;
    let credentials = stream
        .peer_cred()
        .map_err(|source| AgentError::PeerCredentials {
            path: options.socket.clone(),
            source,
        })?;
    let decision = verify::decide_server(
        &options.socket,
        owner_uid,
        credentials.uid(),
        options.development,
    )?;
    if matches!(decision, verify::ServerDecision::Reconnect) {
        // `stream` is dropped here, before a byte is written.
        return Ok(None);
    }

    let stream = stream.into_std().map_err(|source| AgentError::Stream {
        path: options.socket.clone(),
        source,
    })?;
    stream
        .set_nonblocking(false)
        .map_err(|source| AgentError::Stream {
            path: options.socket.clone(),
            source,
        })?;
    Ok(Some(stream))
}

/// Which side ended the forwarding.
enum Ended {
    /// The daemon closed the socket after `forwarded` bytes reached stdout.
    DaemonClosed { forwarded: u64 },
    /// The consumer of stdout closed it, so the session ended locally even if the
    /// daemon had already replied.
    StdoutClosed,
}

/// Copies both directions until either side closes.
///
/// The reading half is this thread, so the process ends as soon as the daemon
/// closes the socket, whatever stdin is doing. The writing half runs on its own
/// thread and shuts the socket's write half down when stdin reaches EOF, so the
/// daemon sees the end of the agent's stream instead of waiting for more.
fn copy_until_either_side_closes(stream: UnixStream) -> io::Result<Ended> {
    let write_half = stream.try_clone()?;

    let stdin_forwarder = std::thread::spawn(move || {
        if let Err(error) = forward_stdin(write_half) {
            eprintln!("dbflux-agent: reading stdin failed: {error}");
        }
    });
    // Detached on purpose: when the daemon closes, this thread is still blocked
    // on stdin, and the process is about to end. Joining it would hang until the
    // agent typed something.
    drop(stdin_forwarder);

    forward_to_stdout(stream)
}

fn forward_stdin(mut socket: UnixStream) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdin = stdin.lock();
    match io::copy(&mut stdin, &mut socket) {
        Ok(_read) => socket.shutdown(std::net::Shutdown::Write),
        Err(error) if is_closed_stream(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

fn forward_to_stdout(mut socket: UnixStream) -> io::Result<Ended> {
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    let mut buffer = [0u8; FORWARD_BUFFER_SIZE];
    let mut forwarded: u64 = 0;

    loop {
        let read = match socket.read(&mut buffer) {
            Ok(0) => return Ok(Ended::DaemonClosed { forwarded }),
            Ok(read) => read,
            Err(error) if is_closed_stream(&error) => {
                return Ok(Ended::DaemonClosed { forwarded });
            }
            Err(error) => return Err(error),
        };
        let Some(chunk) = buffer.get(..read) else {
            return Ok(Ended::DaemonClosed { forwarded });
        };

        // Every chunk is written and flushed on its own: stdout is the MCP
        // stream, and the agent is waiting for this response. Leaving it in
        // `Stdout`'s buffer would hold the answer until the buffer filled or the
        // stream ended, which for a request/response protocol is a deadlock.
        if let Err(error) = stdout.write_all(chunk).and_then(|()| stdout.flush()) {
            if is_closed_stream(&error) {
                return Ok(Ended::StdoutClosed);
            }
            return Err(error);
        }
        forwarded = forwarded.saturating_add(read as u64);
    }
}

/// Whether the other side of a stream is gone.
///
/// A consumer that closed the pipe is an end of the forwarding, not a failure of
/// it: the same last frame would otherwise turn a client that hung up into exit
/// code 1.
fn is_closed_stream(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
    )
}

/// Why the forwarder did not forward.
#[derive(Debug)]
enum AgentError {
    /// The socket path is not the daemon's socket, or the peer is somebody else.
    Refused(verify::Refusal),
    Unreachable {
        path: PathBuf,
        source: io::Error,
    },
    PeerCredentials {
        path: PathBuf,
        source: io::Error,
    },
    Stream {
        path: PathBuf,
        source: io::Error,
    },
    Runtime(io::Error),
}

impl std::fmt::Display for AgentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => write!(formatter, "{refusal}"),
            Self::Unreachable { path, source } => write!(
                formatter,
                "cannot reach the daemon's agent socket at {}: {source}",
                path.display()
            ),
            Self::PeerCredentials { path, source } => write!(
                formatter,
                "cannot read the uid of the peer on {}: {source}",
                path.display()
            ),
            Self::Stream { path, source } => write!(
                formatter,
                "cannot use the connection to {}: {source}",
                path.display()
            ),
            Self::Runtime(source) => {
                write!(formatter, "cannot start the forwarding runtime: {source}")
            }
        }
    }
}

impl std::error::Error for AgentError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(refusal) => Some(refusal),
            Self::Unreachable { source, .. }
            | Self::PeerCredentials { source, .. }
            | Self::Stream { source, .. }
            | Self::Runtime(source) => Some(source),
        }
    }
}

impl From<verify::Refusal> for AgentError {
    fn from(refusal: verify::Refusal) -> Self {
        Self::Refused(refusal)
    }
}
