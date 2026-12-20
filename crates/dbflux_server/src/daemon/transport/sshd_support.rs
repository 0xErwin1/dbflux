//! A throwaway `sshd` on a loopback port for the tests that need a real
//! bastion. They are `#[ignore]`d: they need `sshd` and `ssh-keygen` on the
//! machine, as the SSH layer's own dial tests do.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

/// Sockets are process-wide: one test at a time starts a server or counts
/// listeners, the way the SSH layer's dial tests serialize on theirs.
static SOCKET_TESTS: Mutex<()> = Mutex::new(());

pub(super) fn hold_the_socket_lock() -> std::sync::MutexGuard<'static, ()> {
    SOCKET_TESTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(super) struct Sshd {
    child: Child,
    pub(super) port: u16,
    pub(super) directory: tempfile::TempDir,
    pub(super) fingerprint: String,
}

fn locate(program: &str) -> PathBuf {
    let candidates = [
        "/run/current-system/sw/bin",
        "/usr/sbin",
        "/usr/bin",
        "/usr/local/sbin",
        "/usr/local/bin",
        "/sbin",
    ];
    std::env::var_os("PATH")
        .map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>())
        .into_iter()
        .flatten()
        .chain(candidates.iter().map(PathBuf::from))
        .map(|directory| directory.join(program))
        .find(|path| path.is_file())
        .unwrap_or_else(|| panic!("{program} is needed for this test and was not found"))
}

fn keygen(path: &Path, comment: &str) {
    let status = Command::new(locate("ssh-keygen"))
        .args(["-q", "-t", "ed25519", "-N", "", "-C", comment, "-f"])
        .arg(path)
        .stdout(Stdio::null())
        .status()
        .expect("run ssh-keygen");
    assert!(status.success(), "ssh-keygen failed");
}

pub(super) fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Sshd {
    pub(super) fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        keygen(&root.join("host_key"), "host");
        keygen(&root.join("user_key"), "user");
        std::fs::copy(root.join("user_key.pub"), root.join("authorized_keys")).unwrap();
        let fingerprint = {
            let output = Command::new(locate("ssh-keygen"))
                .args(["-l", "-E", "sha256", "-f"])
                .arg(root.join("host_key.pub"))
                .output()
                .unwrap();
            String::from_utf8(output.stdout)
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .to_string()
        };
        let port = free_port();
        let config = format!(
            "Port {port}\nListenAddress 127.0.0.1\nHostKey {host}\nAuthorizedKeysFile {authorized}\n\
             PidFile {pid}\nUsePAM no\nStrictModes no\nPasswordAuthentication no\n\
             PubkeyAuthentication yes\nAllowTcpForwarding yes\nLogLevel ERROR\n",
            host = root.join("host_key").display(),
            authorized = root.join("authorized_keys").display(),
            pid = root.join("sshd.pid").display(),
        );
        std::fs::write(root.join("sshd_config"), config).unwrap();
        let child = Command::new(locate("sshd"))
            .args(["-D", "-e", "-f"])
            .arg(root.join("sshd_config"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("start sshd");
        let deadline = Instant::now() + Duration::from_secs(10);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(Instant::now() < deadline, "sshd did not start");
            thread::sleep(Duration::from_millis(50));
        }
        Self {
            child,
            port,
            directory,
            fingerprint,
        }
    }

    pub(super) fn user() -> String {
        std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .unwrap_or_else(|_| "dbflux".to_string())
    }

    /// The private key the server authorizes, as text.
    pub(super) fn user_key_content(&self) -> String {
        std::fs::read_to_string(self.directory.path().join("user_key")).unwrap()
    }
}

impl Drop for Sshd {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

/// A target that echoes the bytes of its first connection back.
pub(super) fn echo_target() -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        if let Ok((mut connection, _)) = listener.accept() {
            let mut buffer = [0_u8; 64];
            while let Ok(count) = std::io::Read::read(&mut connection, &mut buffer) {
                if count == 0
                    || std::io::Write::write_all(&mut connection, &buffer[..count]).is_err()
                {
                    break;
                }
            }
        }
    });
    (port, handle)
}
