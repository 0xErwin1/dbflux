#![cfg(unix)]
//! The forwarder as the SSH forced command runs it: `dbflux-agent` (C2', C4, S6).
//!
//! These tests start the real binary with a stand-in daemon on the other end of
//! the socket, so what they observe is exactly what an agent would see: the bytes
//! that came back on stdout, the exit code, and what the forwarder said on stderr.
//!
//! A server owned by another uid cannot be built unprivileged — the test process
//! owns every socket it binds — so the uid decision is covered by
//! `verify::tests` with injected uids instead of here.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "forwarder acceptance harness: a failed scratch directory, socket or child process \
              means the test cannot run, and aborting is the intended signal"
)]

use std::ffi::OsStr;
use std::io::{Read, Write};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::time::Duration;

/// A scratch directory under the system temp directory, removed when the test
/// ends. Unix socket paths are length limited, so the path stays short.
struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(_label: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        // `/tmp`, not the inherited `TMPDIR`: a unix socket address is limited by
        // `sun_path` (108 bytes), so a long temporary directory would make every
        // bind in this file fail (L8).
        let path = PathBuf::from("/tmp").join(format!(
            "dbxa-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&path).expect("create the scratch directory");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn socket_path(&self) -> PathBuf {
        self.path.join("agent.sock")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.path) {
            eprintln!(
                "cannot remove the scratch directory {}: {error}",
                self.path.display()
            );
        }
    }
}

fn agent_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_dbflux-agent"))
}

fn spawn_agent(socket: &Path, extra: &[&str]) -> Child {
    Command::new(agent_binary())
        .arg("--socket")
        .arg(socket)
        .args(extra)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start dbflux-agent")
}

/// Waits for the child, which must not outlive the test.
fn wait_for_exit(child: &mut Child) -> ExitStatus {
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        match child.try_wait().expect("poll dbflux-agent") {
            Some(status) => return status,
            None if std::time::Instant::now() >= deadline => {
                let stopped = child.kill();
                panic!("dbflux-agent did not exit within 15s (kill requested: {stopped:?})");
            }
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

fn stderr_of(mut child: Child) -> String {
    let mut text = String::new();
    if let Some(stderr) = child.stderr.as_mut() {
        stderr
            .read_to_string(&mut text)
            .expect("read dbflux-agent's stderr");
    }
    text
}

/// A daemon stand-in that echoes every byte back and reports what it saw.
struct EchoServer {
    seen: Receiver<Vec<u8>>,
}

impl EchoServer {
    /// Binds `path` and serves one connection: every chunk is echoed, and the
    /// connection ends when the peer closes it.
    fn bind(path: &Path) -> Self {
        let listener = UnixListener::bind(path).expect("bind the stand-in agent socket");
        let (sender, seen) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _address) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) => {
                    sender.send(Vec::new()).expect("report a failed accept");
                    eprintln!("stand-in daemon could not accept: {error}");
                    return;
                }
            };
            let mut everything = Vec::new();
            let mut buffer = [0u8; 1024];
            loop {
                let read = match stream.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(read) => read,
                };
                let Some(chunk) = buffer.get(..read) else {
                    break;
                };
                everything.extend_from_slice(chunk);
                if stream.write_all(chunk).is_err() {
                    break;
                }
            }
            let _reported = sender.send(everything);
        });
        Self { seen }
    }

    fn what_the_daemon_saw(&self) -> Vec<u8> {
        self.seen
            .recv_timeout(Duration::from_secs(15))
            .expect("the stand-in daemon reports what it read")
    }
}

/// A daemon stand-in that greets the client before the client has written
/// anything, then holds the stream open until the client closes it.
struct GreetingServer {
    peer: Receiver<()>,
}

impl GreetingServer {
    fn bind(path: &Path, greeting: &'static [u8]) -> Self {
        let listener = UnixListener::bind(path).expect("bind the stand-in agent socket");
        let (sender, peer) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _address) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) => {
                    eprintln!("stand-in daemon could not accept: {error}");
                    return;
                }
            };
            let _greeted = sender.send(());
            if let Err(error) = stream.write_all(greeting) {
                eprintln!("stand-in daemon could not greet: {error}");
                return;
            }
            let mut buffer = [0u8; 256];
            while let Ok(read) = stream.read(&mut buffer) {
                if read == 0 {
                    break;
                }
            }
        });
        Self { peer }
    }

    fn wait_for_the_connection(&self) {
        self.peer
            .recv_timeout(Duration::from_secs(10))
            .expect("the stand-in daemon reports its client");
    }
}

/// A daemon stand-in that reads to EOF, reports the bytes, then writes `tail` and
/// closes. It only answers if the forwarder half-closes the socket when stdin
/// ends.
struct HalfCloseServer {
    seen: Receiver<Vec<u8>>,
}

impl HalfCloseServer {
    fn bind(path: &Path, tail: &'static [u8]) -> Self {
        let listener = UnixListener::bind(path).expect("bind the stand-in agent socket");
        let (sender, seen) = mpsc::channel();
        std::thread::spawn(move || {
            let (mut stream, _address) = match listener.accept() {
                Ok(connection) => connection,
                Err(error) => {
                    sender.send(Vec::new()).expect("report a failed accept");
                    eprintln!("stand-in daemon could not accept: {error}");
                    return;
                }
            };
            let mut everything = Vec::new();
            let mut buffer = [0u8; 1024];
            loop {
                let read = match stream.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(read) => read,
                    Err(error) => {
                        eprintln!("stand-in daemon stopped reading: {error}");
                        break;
                    }
                };
                let Some(chunk) = buffer.get(..read) else {
                    break;
                };
                everything.extend_from_slice(chunk);
            }
            let _reported = sender.send(everything);
            if let Err(error) = stream.write_all(tail) {
                eprintln!("stand-in daemon could not answer: {error}");
            }
        });
        Self { seen }
    }

    fn what_the_daemon_saw_before_eof(&self) -> Vec<u8> {
        self.seen
            .recv_timeout(Duration::from_secs(15))
            .expect("the stand-in daemon reports what it read before EOF")
    }
}

#[test]
fn bytes_round_trip_in_both_directions() {
    let scratch = ScratchDir::new("round-trip");
    let socket = scratch.socket_path();
    let server = EchoServer::bind(&socket);

    let mut child = spawn_agent(&socket, &["--dev"]);
    let mut stdin = child.stdin.take().expect("the forwarder's stdin");
    let mut stdout = child.stdout.take().expect("the forwarder's stdout");

    let sent = b"an-answer-from-the-agent\n";
    stdin.write_all(sent).expect("write to the forwarder");
    stdin.flush().expect("flush the forwarder's stdin");

    let mut received = vec![0u8; sent.len()];
    stdout
        .read_exact(&mut received)
        .expect("the daemon's bytes come back on stdout");
    assert_eq!(
        received.as_slice(),
        sent,
        "stdout carries exactly the bytes the daemon wrote"
    );

    drop(stdin);
    let status = wait_for_exit(&mut child);
    assert_eq!(status.code(), Some(0), "a closed daemon is a clean end");
    assert_eq!(
        server.what_the_daemon_saw(),
        sent,
        "the daemon received every byte the agent wrote"
    );

    let stderr = stderr_of(child);
    assert!(
        stderr.is_empty(),
        "a working forwarder says nothing on stderr: {stderr}"
    );
}

#[test]
fn stdin_eof_closes_the_socket_write_half_and_the_process_exits_after_the_server_closes() {
    let scratch = ScratchDir::new("half-close");
    let socket = scratch.socket_path();
    let server = HalfCloseServer::bind(&socket, b"the-daemon-had-the-last-word\n");

    let mut child = spawn_agent(&socket, &["--dev"]);
    let mut stdin = child.stdin.take().expect("the forwarder's stdin");
    let mut stdout = child.stdout.take().expect("the forwarder's stdout");

    let request = b"a-request-with-no-answer-needed\n";
    stdin.write_all(request).expect("write to the forwarder");
    stdin.flush().expect("flush the forwarder's stdin");
    // The agent is done talking; the forwarder must shut the socket's write half
    // down so the daemon sees EOF instead of waiting for more.
    drop(stdin);

    let mut tail = Vec::new();
    stdout
        .read_to_end(&mut tail)
        .expect("read what the daemon said after EOF");
    assert_eq!(
        tail, b"the-daemon-had-the-last-word\n",
        "the daemon's answer still reaches stdout after stdin ended"
    );

    let status = wait_for_exit(&mut child);
    assert_eq!(status.code(), Some(0));
    assert_eq!(
        server.what_the_daemon_saw_before_eof(),
        request,
        "the daemon saw the request and then EOF on the write half"
    );

    let stderr = stderr_of(child);
    assert!(
        stderr.is_empty(),
        "a clean half-close says nothing on stderr: {stderr}"
    );
}

#[test]
fn an_unreachable_socket_exits_one_with_an_error_on_stderr_and_nothing_on_stdout() {
    let scratch = ScratchDir::new("unreachable");
    let missing = scratch.socket_path();

    let output = Command::new(agent_binary())
        .arg("--socket")
        .arg(&missing)
        .arg("--dev")
        .output()
        .expect("run dbflux-agent");

    assert_eq!(
        output.status.code(),
        Some(1),
        "an unreachable daemon is a refusal, not a usage error"
    );
    assert!(
        output.stdout.is_empty(),
        "stdout is the MCP stream and carries nothing else"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&missing.display().to_string()),
        "the error names the socket it could not reach: {stderr}"
    );
}

#[test]
fn a_symlink_at_the_socket_path_is_refused() {
    let scratch = ScratchDir::new("symlink");
    let real_socket = scratch.path().join("real.sock");
    let listener = UnixListener::bind(&real_socket).expect("bind the real socket");
    listener
        .set_nonblocking(true)
        .expect("a probe accept must not block the test");
    let link = scratch.socket_path();
    std::os::unix::fs::symlink(&real_socket, &link).expect("link the socket");

    let output = Command::new(agent_binary())
        .arg("--socket")
        .arg(&link)
        .arg("--dev")
        .output()
        .expect("run dbflux-agent");

    assert_eq!(output.status.code(), Some(1));
    assert!(
        output.stdout.is_empty(),
        "nothing is written to a socket the forwarder refuses"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("symlink"), "the refusal says why: {stderr}");
    assert!(
        matches!(
            listener.accept(),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
        ),
        "the symlink target never received a connection"
    );
}

#[test]
fn a_client_id_argument_is_a_usage_error() {
    let scratch = ScratchDir::new("client-id");
    let socket = scratch.socket_path();

    let output = Command::new(agent_binary())
        .args([OsStr::new("--client-id"), OsStr::new("an-agent")])
        .arg("--socket")
        .arg(&socket)
        .output()
        .expect("run dbflux-agent");

    assert_eq!(
        output.status.code(),
        Some(2),
        "the forwarder takes no client id, so naming one is a usage error"
    );
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("uid"),
        "the error says where identity comes from instead: {stderr}"
    );
}

#[test]
fn a_socket_in_a_directory_the_forwarder_does_not_trust_is_refused() {
    let scratch = ScratchDir::new("untrusted-directory");
    let socket = scratch.socket_path();
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind the socket");
    listener
        .set_nonblocking(true)
        .expect("a probe accept must not block the test");

    // No `--dev`: the scratch directory belongs to this test's user, not to root,
    // so a socket in it could be planted by anybody who can write there.
    let output = Command::new(agent_binary())
        .arg("--socket")
        .arg(&socket)
        .output()
        .expect("run dbflux-agent");

    assert_eq!(
        output.status.code(),
        Some(1),
        "a directory the forwarder does not trust is a refusal, not a usage error"
    );
    assert!(
        output.stdout.is_empty(),
        "a refused forwarder writes nothing to the MCP stream"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&scratch.path().display().to_string()),
        "the refusal names the directory it does not trust: {stderr}"
    );
    assert!(
        matches!(
            listener.accept(),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
        ),
        "the forwarder never connected, so the directory check runs before the socket is used"
    );
}

#[test]
fn a_fifo_a_directory_and_an_empty_path_are_refused() {
    let scratch = ScratchDir::new("refused-paths");
    let fifo = scratch.path().join("agent.sock");
    let made = create_fifo(&fifo);
    assert!(made.is_ok(), "create the FIFO: {made:?}");

    let directory = scratch.path().join("a-directory");
    std::fs::create_dir(&directory).expect("create the directory to offer as a socket");

    let cases: [(&str, &std::path::Path); 3] = [
        ("a FIFO", &fifo),
        ("a directory", &directory),
        ("an empty path", std::path::Path::new("")),
    ];
    for (description, path) in cases {
        let case = ScratchDir::new("refused-path-case");
        let _keep = case;
        let output = Command::new(agent_binary())
            .arg("--socket")
            .arg(path)
            .arg("--dev")
            .output()
            .expect("run dbflux-agent");

        assert_eq!(
            output.status.code(),
            Some(1),
            "{description} given to --socket must be refused with exit 1"
        );
        assert!(
            output.stdout.is_empty(),
            "{description}: stdout carries only forwarded bytes"
        );
        assert!(
            !output.stderr.is_empty(),
            "{description}: the refusal says why on stderr"
        );
    }
}

#[cfg(unix)]
fn create_fifo(path: &std::path::Path) -> std::io::Result<()> {
    use std::os::unix::ffi::OsStrExt;

    let terminated = std::ffi::CString::new(path.as_os_str().as_bytes())
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidInput, error))?;
    // SAFETY: `mkfifo` reads a NUL-terminated path this call owns and a mode, and
    // its result is checked.
    #[expect(
        unsafe_code,
        reason = "libc FFI: `mkfifo` takes the NUL-terminated path this call built and a mode"
    )]
    let status = unsafe { libc::mkfifo(terminated.as_ptr(), 0o600) };
    if status == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Needs a root-owned unix socket on the host, which a test cannot create without
/// being root. It is `#[ignore]`d so every run reports it as skipped; the decision
/// itself is covered without a host fixture by
/// `verify::tests::a_daemon_owned_by_root_is_refused_unless_development_allows_it`.
/// Run it where D-Bus is present with `cargo nextest run --run-ignored only`; when
/// the socket is missing it then fails instead of passing silently.
#[test]
#[ignore = "needs a root-owned socket at /run/dbus/system_bus_socket on the host"]
fn a_socket_owned_by_root_is_refused_without_dev() {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    let root_socket = std::path::Path::new("/run/dbus/system_bus_socket");
    let metadata = std::fs::symlink_metadata(root_socket)
        .expect("this test needs the host's D-Bus system socket");
    assert!(
        metadata.file_type().is_socket(),
        "{} must be a unix socket",
        root_socket.display()
    );
    assert_eq!(
        metadata.uid(),
        0,
        "{} must be owned by root to show the root refusal",
        root_socket.display()
    );

    let output = Command::new(agent_binary())
        .arg("--socket")
        .arg(root_socket)
        .output()
        .expect("run dbflux-agent");

    assert_eq!(
        output.status.code(),
        Some(1),
        "a daemon owned by root is refused unless --dev says otherwise"
    );
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("uid 0"),
        "the refusal names the root-owned server: {stderr}"
    );
}

#[test]
fn an_answer_written_before_the_client_is_done_reaches_stdout_within_a_second() {
    let scratch = ScratchDir::new("prompt-answer");
    let socket = scratch.socket_path();
    let greeting: &'static [u8] = b"the-daemon-spoke-first\n";
    let server = GreetingServer::bind(&socket, greeting);

    let mut child = spawn_agent(&socket, &["--dev"]);
    let stdin = child.stdin.take().expect("the forwarder's stdin");
    let mut stdout = child.stdout.take().expect("the forwarder's stdout");

    server.wait_for_the_connection();

    // The client has written nothing and keeps its stdin open: a forwarder that
    // buffered the answer, or waited for EOF, would deadlock here.
    let (sender, answer) = mpsc::channel();
    std::thread::spawn(move || {
        let mut received = vec![0u8; greeting.len()];
        let read = stdout.read_exact(&mut received).map(|()| received);
        let _reported = sender.send(read);
    });
    let received = answer
        .recv_timeout(Duration::from_millis(1_500))
        .expect("the daemon's first frame reaches stdout within 1.5s");
    assert_eq!(
        received.expect("read the greeting"),
        greeting,
        "stdout carries exactly the bytes the daemon wrote"
    );

    drop(stdin);
    let status = wait_for_exit(&mut child);
    assert_eq!(status.code(), Some(0));
}

#[test]
fn a_daemon_that_closes_before_any_reply_is_reported_and_exits_non_zero() {
    let scratch = ScratchDir::new("closed-silent");
    let socket = scratch.socket_path();
    let listener = UnixListener::bind(&socket).expect("bind the stand-in agent socket");
    let closer = std::thread::spawn(move || {
        // Accepts and closes without a byte, as the daemon does with a client that
        // stayed silent past its first-byte deadline.
        listener.accept().map(|(stream, _address)| drop(stream))
    });

    let mut child = spawn_agent(&socket, &["--dev"]);
    let status = wait_for_exit(&mut child);
    closer
        .join()
        .expect("the stand-in thread")
        .expect("the stand-in accepts");

    assert_eq!(status.code(), Some(1), "no reply at all is a refusal");
    let stderr = stderr_of(child);
    assert!(
        stderr.contains("closed the connection before replying"),
        "the message says what happened: {stderr}"
    );
}

/// The consumer of stdout hanging up is the local end of the session, not the
/// daemon closing it: the daemon did reply, so the exit stays clean.
#[test]
fn a_closed_stdout_before_the_first_reply_is_a_clean_end_not_a_daemon_close() {
    let scratch = ScratchDir::new("stdout-closed");
    let socket = scratch.socket_path();
    let listener = UnixListener::bind(&socket).expect("bind the stand-in agent socket");
    let (connected, accepted) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let daemon = std::thread::spawn(move || {
        let (mut stream, _address) = listener.accept().expect("accept the forwarder");
        connected.send(()).expect("report the connection");
        released.recv().expect("wait until stdout is closed");
        stream
            .write_all(b"the-daemon-did-reply\n")
            .expect("the daemon writes its reply");
        let mut buffer = [0u8; 64];
        while matches!(stream.read(&mut buffer), Ok(read) if read > 0) {}
    });

    let mut child = spawn_agent(&socket, &["--dev"]);
    let stdin = child.stdin.take().expect("the forwarder's stdin");
    accepted
        .recv_timeout(Duration::from_secs(10))
        .expect("the forwarder connects");
    drop(child.stdout.take());
    release.send(()).expect("let the daemon reply");

    let status = wait_for_exit(&mut child);
    drop(stdin);
    daemon.join().expect("the stand-in daemon thread");

    assert_eq!(
        status.code(),
        Some(0),
        "a reader that closed stdout ended the session locally"
    );
    let stderr = stderr_of(child);
    assert!(
        !stderr.contains("closed the connection before replying"),
        "the daemon did reply, so it must not be blamed: {stderr}"
    );
}

#[cfg(target_os = "linux")]
/// The soft and hard core-file limits of a running process, from its
/// `/proc/<pid>/limits` table, or `None` when a `hidepid` mount hides the
/// process: a non-dumpable process belongs to root in `/proc`, so with
/// `hidepid=1|2` its own owner can no longer read it.
fn core_file_limits(pid: u32) -> Option<(String, String)> {
    let table = match std::fs::read_to_string(format!("/proc/{pid}/limits")) {
        Ok(table) => table,
        Err(error) if is_hidden_by_proc_policy(&error) => return None,
        Err(error) => panic!("read the forwarder's limits: {error}"),
    };
    let line = table
        .lines()
        .find(|line| line.starts_with("Max core file size"))
        .unwrap_or_else(|| panic!("the limits table has no core file row:\n{table}"));
    let columns: Vec<&str> = line.split_whitespace().skip(4).take(2).collect();
    let [soft, hard] = columns[..] else {
        panic!("the core file row has no soft and hard limit: {line}");
    };
    Some((soft.to_string(), hard.to_string()))
}

#[cfg(target_os = "linux")]
fn is_hidden_by_proc_policy(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound
    )
}

#[cfg(target_os = "linux")]
/// The uid the test itself runs as. `/proc/self` belongs to this process's
/// owner, because the test process stays dumpable.
fn test_process_uid() -> u32 {
    use std::os::unix::fs::MetadataExt;

    std::fs::metadata("/proc/self")
        .expect("stat /proc/self")
        .uid()
}

// C11: the operator's forced command carries the unlock passphrase through this
// process, so it must not be dumpable or leave a core file.
#[cfg(target_os = "linux")]
#[test]
fn a_running_forwarder_writes_no_core_file_and_is_not_dumpable() {
    use std::os::unix::fs::MetadataExt;

    let scratch = ScratchDir::new("hardening");
    let socket = scratch.socket_path();
    let _server = EchoServer::bind(&socket);

    let mut child = spawn_agent(&socket, &["--dev"]);
    let mut stdin = child.stdin.take().expect("the forwarder's stdin");
    let mut stdout = child.stdout.take().expect("the forwarder's stdout");

    // Once a byte has made the round trip the forwarder is past its startup.
    stdin.write_all(b"x").expect("write to the forwarder");
    stdin.flush().expect("flush the forwarder's stdin");
    let mut echoed = [0u8; 1];
    stdout
        .read_exact(&mut echoed)
        .expect("the daemon's byte comes back");

    let limits = core_file_limits(child.id());
    // The kernel gives the files under a non-dumpable process's /proc entry to root.
    let owner = match std::fs::metadata(format!("/proc/{}/status", child.id())) {
        Ok(metadata) => Some(metadata.uid()),
        Err(error) if is_hidden_by_proc_policy(&error) => None,
        Err(error) => panic!("stat the forwarder's /proc status file: {error}"),
    };

    drop(stdin);
    let status = wait_for_exit(&mut child);
    assert_eq!(status.code(), Some(0));
    let (Some((soft, hard)), Some(owner)) = (limits, owner) else {
        eprintln!(
            "SKIPPED: /proc hides the non-dumpable forwarder (hidepid mount); \
             the core limit and dumpable checks did not run"
        );
        return;
    };
    assert_eq!(
        (soft.as_str(), hard.as_str()),
        ("0", "0"),
        "the core file limit is zero, soft and hard"
    );
    // Only meaningful when the test itself is not root.
    if test_process_uid() != 0 {
        assert_eq!(
            owner, 0,
            "PR_SET_DUMPABLE=0 makes the kernel give /proc/<pid>/status to root"
        );
    }
}
