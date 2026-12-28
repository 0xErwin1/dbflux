//! What a daemon does for every `aws` process it starts: the same checks
//! before it, an allow-listed environment, a private umask, a process group of
//! its own that is killed as a whole, and bounded reading of its output.

use std::process::Command;

use aws_types::os_shim_internal::{Env, Fs};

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

/// The most of one line of output that is kept; the rest is read and dropped.
const MAX_LINE: usize = 8 * 1024;

/// Checks that the environment and the AWS config of `profile_name` are ones a
/// daemon may run the CLI with; the error says why not.
pub async fn check_daemon_cli(profile_name: &str) -> Result<(), String> {
    let names: Vec<String> = std::env::vars_os()
        .filter_map(|(name, _)| name.into_string().ok())
        .collect();
    crate::egress::check_environment(names.iter().map(String::as_str))
        .map_err(|refusal| refusal.to_string())?;
    crate::egress::AwsEgress::strict()
        .check_shared_config_files(
            &Env::real(),
            &Fs::real(),
            Some(profile_name),
            crate::egress::CredentialSource::Chain,
        )
        .await
        .map_err(|error| error.to_string())
}

/// Replaces the command's environment with what the CLI needs of this
/// process's.
pub fn restrict_environment(command: &mut Command) {
    command.env_clear();
    for name in CHILD_ENVIRONMENT {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
}

/// Puts the CLI in a process group of its own, with a umask that keeps what it
/// creates private whatever the daemon's umask is.
#[cfg(unix)]
pub fn confine(command: &mut Command) {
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
pub fn confine(_command: &mut Command) {}

/// Kills every process of the group, as `dbflux_core`'s hook runner does.
pub fn kill_group(group: Option<i32>) {
    const SIGKILL: i32 = 9;
    signal_group(group, SIGKILL);
}

/// Asks the group to end. `session-manager-plugin` closes its session on this
/// signal and on no other one that ends it.
pub fn interrupt_group(group: Option<i32>) {
    const SIGINT: i32 = 2;
    signal_group(group, SIGINT);
}

/// Whether the group still has a process, one not yet reaped included.
pub fn group_exists(group: Option<i32>) -> bool {
    signal_group(group, 0)
}

/// Signals every process of the group; `false` when it has none.
#[cfg(unix)]
fn signal_group(group: Option<i32>, signal: i32) -> bool {
    #[expect(
        unsafe_code,
        reason = "declaring the POSIX kill() symbol; the signature matches the libc contract"
    )]
    unsafe extern "C" {
        fn kill(pid: i32, signal: i32) -> i32;
    }

    let Some(group) = group.filter(|group| *group > 0) else {
        return false;
    };
    // SAFETY: `-group` with `group > 0` addresses the group the child was
    // spawned into; a group that is already empty makes this fail harmlessly.
    #[expect(unsafe_code, reason = "signals the child's own process group")]
    let delivered = unsafe { kill(-group, signal) };
    delivered == 0
}

#[cfg(not(unix))]
fn signal_group(_group: Option<i32>, _signal: i32) -> bool {
    false
}

/// Splits output into lines of at most [`MAX_LINE`] bytes, whatever reads it.
#[derive(Default)]
pub struct BoundedLines {
    kept: Vec<u8>,
    cut: bool,
}

impl BoundedLines {
    /// Hands each line `bytes` completes to `line`; the flag says it was cut.
    pub fn push(&mut self, bytes: &[u8], line: &mut impl FnMut(&str, bool)) {
        for piece in bytes.split_inclusive(|byte| *byte == b'\n') {
            let part = piece.strip_suffix(b"\n");
            let ends = part.is_some();
            let part = part.unwrap_or(piece);
            let room = MAX_LINE - self.kept.len();
            self.cut |= part.len() > room;
            self.kept.extend(part.iter().take(room));
            if ends {
                self.emit(line);
            }
        }
    }

    /// Hands over what no newline ended.
    pub fn finish(&mut self, line: &mut impl FnMut(&str, bool)) {
        if !self.kept.is_empty() {
            self.emit(line);
        }
    }

    fn emit(&mut self, line: &mut impl FnMut(&str, bool)) {
        line(String::from_utf8_lossy(&self.kept).trim(), self.cut);
        self.kept.clear();
        self.cut = false;
    }
}
