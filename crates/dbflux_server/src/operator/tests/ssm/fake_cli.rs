//! The fake `aws`, the fake plugin and the isolated child process every test
//! of this module runs in.

use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use super::super::harness::drop_endpoint_variables;
use super::super::sso_login::TOKEN_FILE;

pub(super) const HOME_MARKER: &str = "DBFLUX_TEST_SSM_HOME";
const PLUGIN_PORT: &str = "DBFLUX_FAKE_PLUGIN_PORT";
const PLUGIN_TARGET: &str = "DBFLUX_FAKE_PLUGIN_TARGET";
const PLUGIN_STATE: &str = "DBFLUX_FAKE_PLUGIN_STATE";
const PLUGIN_STUBBORN: &str = "DBFLUX_FAKE_PLUGIN_STUBBORN";
/// The longest one isolated test may take.
const TEST_LIMIT: Duration = Duration::from_secs(90);
/// The longest anything inside a test is waited for.
pub(super) const BOUND: Duration = Duration::from_secs(10);
/// The longest an orphaned fake plugin lives.
const PLUGIN_LIFE: Duration = Duration::from_secs(60);
const CONFIG: &str = "[profile team]\nsso_session = corp\nsso_account_id = 111122223333\n\
    sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
    sso_start_url = https://fake-org.awsapps.com/start\n";
const VALID: &str = r#"{"accessToken":"fake-token","expiresAt":"2999-01-01T00:00:00Z"}"#;

fn write_executable(path: &Path, contents: &str) {
    std::fs::write(path, contents).expect("write the script");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).expect("executable");
}

/// The fake CLI. `state/mode` says how it behaves; it records how it was
/// called and the processes it started.
fn fake_aws(home: &Path) -> String {
    let state = home.join("state");
    let state = state.display();
    let binary = std::env::current_exe().expect("this test binary");
    let (_, module) = module_path!().split_once("::").expect("a module path");
    let library_path = std::env::var("LD_LIBRARY_PATH").unwrap_or_default();
    format!(
        r#"#!/bin/sh
state='{state}'
echo $$ >> "$state/pids"
printf '%s\n' "$@" > "$state/args"
env > "$state/env"
params=
while [ $# -gt 0 ]; do
  [ "$1" = --parameters ] && params=$2
  shift
done
port=$(printf '%s' "$params" | sed 's/.*"localPortNumber":\["\([0-9]*\)".*/\1/')
case "$(cat "$state/mode" 2>/dev/null)" in
  no-plugin)
    echo "SessionManagerPlugin is not found. SECRET-OUTPUT" >&2; exit 255 ;;
  denied)
    echo "An error occurred (AccessDeniedException) SECRET-OUTPUT" >&2; exit 254 ;;
  offline)
    echo "An error occurred (TargetNotConnected) SECRET-OUTPUT" >&2; exit 254 ;;
  broken)
    echo "SECRET-OUTPUT" >&2; exit 3 ;;
  silent)
    echo "$port" > "$state/port"
    sleep 60 &
    wait ;;
  *)
    # The CLI ignores SIGINT while its plugin runs.
    trap '' INT
    mode=$(cat "$state/mode" 2>/dev/null)
    echo "$port" > "$state/port"
    stubborn=
    [ "$mode" = stubborn ] && stubborn=1
    {PLUGIN_PORT}=$port {PLUGIN_TARGET}="$(cat "$state/target")" \
      {PLUGIN_STATE}="$state" {PLUGIN_STUBBORN}="$stubborn" \
      LD_LIBRARY_PATH='{library_path}' \
      '{binary}' --exact '{module}::fake_plugin' --nocapture &
    echo $! > "$state/plugin"
    wait
    [ "$mode" = lingering ] && exec sleep 60 ;;
esac
"#,
        binary = binary.display(),
    )
}

static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn interrupted(_signal: libc::c_int) {
    INTERRUPTED.store(true, Ordering::SeqCst);
}

/// What the real plugin does on SIGINT: close the session, which the fake
/// records, and exit. A stubborn one records it and stays.
fn close_on_interrupt(state: PathBuf, stubborn: bool) {
    let handler = interrupted as extern "C" fn(libc::c_int) as libc::sighandler_t;
    #[expect(unsafe_code, reason = "the handler only stores an atomic")]
    // SAFETY: storing to an atomic is async-signal-safe.
    unsafe {
        libc::signal(libc::SIGINT, handler);
    }
    std::thread::spawn(move || {
        while !INTERRUPTED.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::fs::write(state.join("interrupted"), "SIGINT").expect("record it");
        if !stubborn {
            std::process::exit(0);
        }
    });
}

/// A loopback port held without listening on it. The fake plugin holds its
/// port the same way, so a test can hold it too while the plugin still runs,
/// and no other process gets it when the plugin dies.
pub(super) struct HeldPort(OwnedFd);

impl HeldPort {
    #[expect(
        unsafe_code,
        reason = "a tokio socket only gives its descriptor away raw"
    )]
    pub(super) fn hold(port: u16) -> Self {
        use std::os::fd::IntoRawFd;

        let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
        socket.set_reuseaddr(true).expect("reuse the address");
        socket.set_reuseport(true).expect("share the port");
        socket
            .bind((Ipv4Addr::LOCALHOST, port).into())
            .expect("hold the tunnel's port");
        // SAFETY: `into_raw_fd` gives up the ownership this takes.
        Self(unsafe { OwnedFd::from_raw_fd(socket.into_raw_fd()) })
    }

    #[expect(unsafe_code, reason = "libc FFI: `listen` on a socket that is bound")]
    pub(super) fn listen(self) -> TcpListener {
        // SAFETY: `listen` takes the descriptor this value owns and no memory.
        let listening = unsafe { libc::listen(self.0.as_raw_fd(), 128) };
        assert_eq!(listening, 0, "{}", std::io::Error::last_os_error());
        TcpListener::from(self.0)
    }
}

/// The plugin, when this process was started as one by the fake CLI.
#[test]
fn fake_plugin() {
    let (Ok(port), Ok(target)) = (std::env::var(PLUGIN_PORT), std::env::var(PLUGIN_TARGET)) else {
        return;
    };
    std::thread::spawn(|| {
        std::thread::sleep(PLUGIN_LIFE);
        std::process::exit(1);
    });
    let state = PathBuf::from(std::env::var_os(PLUGIN_STATE).expect("the state"));
    let stubborn = std::env::var(PLUGIN_STUBBORN).is_ok_and(|value| value == "1");
    close_on_interrupt(state, stubborn);
    let port: u16 = port.parse().expect("a port");
    let listener = HeldPort::hold(port).listen();
    listener.set_nonblocking(false).expect("blocking");
    for client in listener.incoming().flatten() {
        let Ok(server) = TcpStream::connect(&target) else {
            continue;
        };
        let (Ok(client_reader), Ok(server_reader)) = (client.try_clone(), server.try_clone())
        else {
            continue;
        };
        for (mut from, mut to) in [(client_reader, server), (server_reader, client)] {
            std::thread::spawn(move || {
                // Either side closing ends the copy.
                drop(std::io::copy(&mut from, &mut to));
                drop(to.shutdown(std::net::Shutdown::Write));
            });
        }
    }
}

/// How an isolated test starts.
#[derive(Clone, Copy)]
pub(super) struct Start {
    pub(super) signed_in: bool,
    /// Whether the fake `aws` is on the `PATH`; without it there is none at
    /// all, not even the machine's own.
    pub(super) cli: bool,
}

pub(super) const SIGNED_IN: Start = Start {
    signed_in: true,
    cli: true,
};

/// The temporary `HOME` when this process is the isolated child of this test;
/// otherwise runs that child, asserts it passed and returns `None`.
pub(super) fn isolated(start: Start) -> Option<PathBuf> {
    if let Some(home) = std::env::var_os(HOME_MARKER) {
        dbflux_aws::egress::enter_daemon_mode();
        return Some(PathBuf::from(home));
    }
    let scratch = tempfile::tempdir().expect("a temporary HOME");
    let home = scratch.path();
    for directory in [".aws/sso/cache", "bin", "empty", "state"] {
        std::fs::create_dir_all(home.join(directory)).expect("a directory");
    }
    std::fs::write(home.join(".aws/config"), CONFIG).expect("the config");
    std::fs::write(home.join("state/target"), "127.0.0.1:9").expect("the target");
    if start.signed_in {
        std::fs::write(home.join(".aws/sso/cache").join(TOKEN_FILE), VALID).expect("the token");
    }
    let path = if start.cli {
        write_executable(&home.join("bin/aws"), &fake_aws(home));
        format!(
            "{}:{}",
            home.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        )
    } else {
        home.join("empty").display().to_string()
    };

    // The harness names each test's thread after the test.
    let test = std::thread::current().name()?.to_string();
    let log = home.join("test.log");
    let output = std::fs::File::create(&log).expect("the test's log");
    let mut command = Command::new(std::env::current_exe().expect("this test binary"));
    drop_endpoint_variables(&mut command);
    let mut child = command
        .args(["--exact", &test, "--nocapture"])
        .env("HOME", home)
        .env(HOME_MARKER, home)
        .env("PATH", path)
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("AWS_CONFIG_FILE")
        .env_remove("AWS_SHARED_CREDENTIALS_FILE")
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_REGION")
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .env_remove("AWS_SESSION_TOKEN")
        .stdout(output.try_clone().expect("the log"))
        .stderr(output)
        .spawn()
        .expect("run the isolated test");
    let deadline = Instant::now() + TEST_LIMIT;
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for the test") {
            break Some(status);
        }
        if Instant::now() >= deadline {
            child.kill().expect("stop the test");
            child.wait().expect("reap the test");
            break None;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let said = std::fs::read_to_string(&log).unwrap_or_default();
    assert!(
        status.is_some_and(|status| status.success()) && said.contains("1 passed"),
        "the isolated test failed ({status:?}):\n{said}"
    );
    None
}

/// The test's view of the fake CLI.
pub(super) struct Cli {
    state: PathBuf,
}

impl Cli {
    pub(super) fn new(home: &Path) -> Self {
        Self {
            state: home.join("state"),
        }
    }

    pub(super) fn set(&self, file: &str, contents: &str) {
        std::fs::write(self.state.join(file), contents).expect("the fake's state");
    }

    pub(super) fn read(&self, file: &str) -> String {
        std::fs::read_to_string(self.state.join(file)).unwrap_or_default()
    }

    /// The process groups the CLI was started in, one per tunnel.
    /// The number the fake wrote to `file`, once it has.
    pub(super) async fn number<T: std::str::FromStr>(&self, file: &str) -> T {
        let deadline = Instant::now() + BOUND;
        loop {
            if let Ok(number) = self.read(file).trim().parse() {
                return number;
            }
            assert!(Instant::now() < deadline, "the CLI never wrote {file}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub(super) fn groups(&self) -> Vec<i32> {
        self.read("pids")
            .lines()
            .filter_map(|line| line.trim().parse().ok())
            .collect()
    }
}

/// Whether a process of `group` still runs.
fn group_runs(group: i32) -> bool {
    std::fs::read_dir("/proc")
        .expect("/proc")
        .flatten()
        .filter_map(|process| std::fs::read_to_string(process.path().join("stat")).ok())
        .any(|stat| {
            let Some((_, after_name)) = stat.rsplit_once(')') else {
                return false;
            };
            let mut fields = after_name.split_whitespace();
            fields.next() != Some("Z") && fields.nth(1) == Some(&group.to_string())
        })
}

/// Waits for every process of `groups` to be gone.
pub(super) async fn assert_gone(groups: &[i32]) {
    assert!(!groups.is_empty(), "no tunnel was ever started");
    let deadline = Instant::now() + BOUND;
    while groups.iter().any(|group| group_runs(*group)) {
        assert!(
            Instant::now() < deadline,
            "a process of {groups:?} is still running"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(super) async fn assert_running(group: i32) {
    assert!(group_runs(group), "the tunnel's processes are gone");
}
