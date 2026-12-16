//! The `ssh` command line of the bridge (C7).
//!
//! The bridge runs `ssh -F /dev/null` and sets every option that decides trust
//! or reach explicitly, so nothing in the user's SSH client configuration, the
//! system-wide one or the environment can weaken the channel: not a `Host *`
//! block that turns on agent forwarding, not a `KnownHostsCommand` that vouches
//! for a key, not a `ControlMaster` that multiplexes onto a connection the pin
//! never checked.
//!
//! `-F /dev/null` alone would leave OpenSSH's built-in defaults, and a
//! default is a decision somebody else may change in a later release, so each
//! option below is stated even when it equals the default.
//!
//! # No jump hosts
//!
//! `ProxyJump` is fixed to `none`. OpenSSH applies command-line `-o` options
//! to the destination only, never to a jump host (`ssh(1)`, `-J`), so a hop
//! would be checked against default host-key settings instead of a pin. C7
//! allows a jump host only "with every hop pinned"; until a hop can be
//! pinned, the bridge allows none and fails closed.

use std::ffi::OsString;
use std::fmt;
use std::path::Path;

use crate::record::MachineRecord;

/// The `ssh` options the bridge sets. The pin file and the machine's
/// destination are the only values that vary; the test pins the whole list.
const FIXED_OPTIONS: [&str; 24] = [
    "BatchMode=yes",
    "StrictHostKeyChecking=yes",
    "GlobalKnownHostsFile=/dev/null",
    "KnownHostsCommand=none",
    "HostKeyAlgorithms=ssh-ed25519",
    "UpdateHostKeys=no",
    "CheckHostIP=no",
    "VerifyHostKeyDNS=no",
    "HashKnownHosts=no",
    "ControlMaster=no",
    "ControlPath=none",
    "ProxyCommand=none",
    "ProxyJump=none",
    "ForwardAgent=no",
    "ForwardX11=no",
    "ClearAllForwardings=yes",
    "PermitLocalCommand=no",
    "PasswordAuthentication=no",
    "KbdInteractiveAuthentication=no",
    "RequestTTY=no",
    "ServerAliveInterval=15",
    "ServerAliveCountMax=3",
    "ConnectTimeout=10",
    "LogLevel=ERROR",
];

/// A path that cannot be handed to `ssh -o` without OpenSSH reading something
/// other than the path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsafeSshPath {
    pub what: &'static str,
    pub reason: &'static str,
}

impl fmt::Display for UnsafeSshPath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "the {} {}", self.what, self.reason)
    }
}

impl std::error::Error for UnsafeSshPath {}

/// Characters OpenSSH's config parser reads as something other than part of a
/// path inside double quotes: `%` introduces a token (`%d`, `%h`), `$` an
/// environment reference (`${HOME}`), quotes and the backslash end or escape
/// the quoted value, and `#` starts a comment. Refusing them keeps the file
/// `ssh` opens identical to the one the record names. A Windows path keeps its
/// backslashes, which the quoted form passes through.
#[cfg(not(windows))]
const REFUSED_CHARACTERS: [char; 6] = ['%', '$', '"', '\'', '\\', '#'];
#[cfg(windows)]
const REFUSED_CHARACTERS: [char; 5] = ['%', '$', '"', '\'', '#'];

/// Checks that `path` survives OpenSSH's option parsing unchanged once
/// quoted by [`quoted_option`]. Spaces are fine: the quotes keep them in one
/// value.
pub(crate) fn check_ssh_path(what: &'static str, path: &Path) -> Result<(), UnsafeSshPath> {
    let refuse = |reason| Err(UnsafeSshPath { what, reason });
    let Some(text) = path.to_str() else {
        return refuse("must be valid UTF-8");
    };
    if text.chars().any(char::is_control) {
        return refuse("must not contain control characters or newlines");
    }
    if cfg!(windows) && has_openssh_backslash_escape(text) {
        return refuse(
            "must not contain a backslash before a quote, another backslash or the end, which OpenSSH reads as an escape",
        );
    }
    if text.contains(REFUSED_CHARACTERS) {
        return refuse(
            "must not contain % $ \" ' \\ or #, which OpenSSH reads as tokens, quotes or comments",
        );
    }
    Ok(())
}

/// Whether OpenSSH would read a backslash in `text` as an escape inside a
/// quoted value: one before a quote, another backslash, or at the end (where
/// it would escape the closing quote). A backslash before a space is an escape
/// only outside quotes, and the path is always quoted. Plain Windows
/// separators such as `C:\Users\Jane` are passed through.
pub(crate) fn has_openssh_backslash_escape(text: &str) -> bool {
    let mut characters = text.chars().peekable();
    while let Some(character) = characters.next() {
        if character != '\\' {
            continue;
        }
        match characters.peek() {
            None | Some('\'' | '"' | '\\') => return true,
            Some(_) => {}
        }
    }
    false
}

/// `name="path"`, the one form in which OpenSSH keeps a path with a space as
/// a single value (an unquoted `UserKnownHostsFile` is a whitespace-separated
/// list and an unquoted `IdentityFile` with a space is a parse error).
fn quoted_option(name: &str, what: &'static str, path: &Path) -> Result<OsString, UnsafeSshPath> {
    check_ssh_path(what, path)?;
    let mut option = OsString::from(format!("{name}=\""));
    option.push(path);
    option.push("\"");
    Ok(option)
}

/// The arguments for `ssh`, without the program name.
///
/// `host`, `port` and `user` come from the machine record only, and the
/// record's validation guarantees none can be read as an option. The
/// destination follows `--` as a second line of defence. The two paths are
/// quoted and checked with [`check_ssh_path`]; a path that fails is an error
/// here rather than a different file at `ssh`.
pub fn ssh_argv(machine: &MachineRecord, pin_file: &Path) -> Result<Vec<OsString>, UnsafeSshPath> {
    let mut argv: Vec<OsString> = Vec::new();

    argv.push("-F".into());
    argv.push("/dev/null".into());
    argv.push("-T".into());

    for option in FIXED_OPTIONS {
        argv.push("-o".into());
        argv.push(option.into());
    }

    argv.push("-o".into());
    argv.push(quoted_option("UserKnownHostsFile", "pin file", pin_file)?);

    for option in [
        format!("HostName={}", machine.host()),
        format!("Port={}", machine.port()),
        format!("User={}", machine.user()),
    ] {
        argv.push("-o".into());
        argv.push(option.into());
    }

    if let Some(identity) = machine.identity_file() {
        argv.push("-o".into());
        argv.push("IdentitiesOnly=yes".into());
        argv.push("-o".into());
        argv.push(quoted_option("IdentityFile", "identity file", identity)?);
    }

    argv.push("--".into());
    argv.push(machine.host().into());
    argv.push(machine.remote_command().into());
    Ok(argv)
}

#[cfg(test)]
mod tests;
