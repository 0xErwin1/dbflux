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

/// The arguments for `ssh`, without the program name.
///
/// `host`, `port` and `user` come from the machine record only, and the
/// record's validation guarantees none can be read as an option. The
/// destination follows `--` as a second line of defence.
pub fn ssh_argv(machine: &MachineRecord, pin_file: &Path) -> Vec<OsString> {
    let mut argv: Vec<OsString> = Vec::new();

    argv.push("-F".into());
    argv.push("/dev/null".into());
    argv.push("-T".into());

    for option in FIXED_OPTIONS {
        argv.push("-o".into());
        argv.push(option.into());
    }

    let mut known_hosts = OsString::from("UserKnownHostsFile=");
    known_hosts.push(pin_file);
    argv.push("-o".into());
    argv.push(known_hosts);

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
        let mut identity_option = OsString::from("IdentityFile=");
        identity_option.push(identity);
        argv.push("-o".into());
        argv.push(identity_option);
    }

    argv.push("--".into());
    argv.push(machine.host().into());
    argv.push(machine.remote_command().into());
    argv
}

#[cfg(test)]
mod tests;
