//! The throwaway sshd and the echo target shared by the dialer unit tests and
//! the no-listener integration test.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use dbflux_core::{SshAuthMethod, SshTunnelConfig};

/// A throwaway sshd on a loopback port, run as the current user, with one
/// authorized key and a pinned host key. The tests that use it are ignored
/// because they need `sshd` and `ssh-keygen` on the machine; run them with
/// `cargo nextest run -p dbflux_ssh --run-ignored all`.
pub(super) struct Sshd {
    pub(super) child: Child,
    pub(super) port: u16,
    pub(super) directory: tempfile::TempDir,
    pub(super) fingerprint: String,
}

pub(super) fn locate(program: &str) -> PathBuf {
    let candidates = [
        "/run/current-system/sw/bin",
        "/usr/sbin",
        "/usr/bin",
        "/usr/local/sbin",
        "/usr/local/bin",
        "/sbin",
    ];
    let from_path =
        std::env::var_os("PATH").map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>());
    from_path
        .into_iter()
        .flatten()
        .chain(candidates.iter().map(PathBuf::from))
        .map(|directory| directory.join(program))
        .find(|path| path.is_file())
        .unwrap_or_else(|| panic!("{program} is needed for this test and was not found"))
}

pub(super) fn run_keygen(path: &Path, comment: &str) {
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
        run_keygen(&root.join("host_key"), "host");
        run_keygen(&root.join("user_key"), "user");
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

    pub(super) fn config(&self) -> SshTunnelConfig {
        SshTunnelConfig {
            host: "127.0.0.1".to_string(),
            port: self.port,
            user: std::env::var("USER").unwrap_or_else(|_| "iperez".to_string()),
            auth_method: SshAuthMethod::PrivateKey {
                key_path: Some(self.directory.path().join("user_key")),
            },
            ssh_config_host: None,
        }
    }

    pub(super) fn known_hosts(&self) -> PathBuf {
        self.directory.path().join("known_hosts")
    }
}

impl Drop for Sshd {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

/// A target that echoes one connection's bytes back.
pub(super) fn echo_target() -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        for connection in listener.incoming().take(2) {
            let mut connection = connection.unwrap();
            thread::spawn(move || {
                let mut buffer = [0_u8; 1024];
                while let Ok(count) = connection.read(&mut buffer) {
                    if count == 0 || connection.write_all(&buffer[..count]).is_err() {
                        break;
                    }
                }
            });
        }
    });
    (port, handle)
}
