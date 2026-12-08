use dbflux_ipc::protocol::IpcMessage;
use dbflux_ipc::{
    APP_CONTROL_STARTUP_TIMEOUT, APP_CONTROL_TIMEOUT, send_app_control_request_within,
    send_focus_request,
};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

const CONNECT_RETRIES: usize = 20;
const RETRY_DELAY_MS: u64 = 50;

use crate::interface::Dispatch;

/// Focuses an already-running instance, or asks the binary to start the GUI
/// when none is listening. An instance that is running but does not answer is
/// reported instead: starting another GUI would take over its socket.
pub(crate) fn focus_or_start() -> Dispatch {
    focus_or_start_with(send_focus_request)
}

fn focus_or_start_with(send_focus: impl FnOnce() -> io::Result<()>) -> Dispatch {
    match send_focus() {
        Ok(()) => Dispatch::Exit(0),
        Err(error) if is_unresponsive(&error) => {
            report_unresponsive(&error);
            Dispatch::Exit(1)
        }
        Err(_) => Dispatch::RunGui,
    }
}

/// A timeout means an instance accepted the connection and then stalled, as
/// opposed to no instance listening at all.
fn is_unresponsive(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::TimedOut
}

fn report_unresponsive(error: &io::Error) {
    eprintln!("DBFlux is running but did not respond ({error}). Close it and try again.");
}

/// Opens every path in the running instance, spawning a detached GUI first if
/// none is running. A path that cannot be resolved or opened is reported and
/// does not stop the others. Returns the process exit code.
pub(crate) fn open_or_spawn(paths: &[PathBuf]) -> i32 {
    open_all(paths, send_app_control_request_within, spawn_gui)
}

fn open_all(
    paths: &[PathBuf],
    mut send: impl FnMut(IpcMessage, Duration) -> io::Result<()>,
    spawn: impl FnOnce() -> io::Result<()>,
) -> i32 {
    let mut exit_code = 0;
    let mut messages = Vec::with_capacity(paths.len());

    for path in paths {
        match open_script_message(path) {
            Ok(message) => messages.push(message),
            Err(error) => {
                eprintln!("{error}");
                exit_code = 1;
            }
        }
    }

    let mut messages = messages.into_iter();
    let Some(first) = messages.next() else {
        return exit_code;
    };

    match send(first.clone(), APP_CONTROL_TIMEOUT) {
        Ok(()) => {}
        Err(error) if is_unresponsive(&error) => {
            report_unresponsive(&error);
            return 1;
        }
        Err(_) => {
            if let Err(error) = spawn() {
                eprintln!("Failed to spawn GUI: {error}");
                return 1;
            }
            if let Err(error) = retry_send(&first, &mut send) {
                if is_unresponsive(&error) {
                    report_unresponsive(&error);
                } else {
                    eprintln!("Failed to connect after spawn: {error}");
                }
                return 1;
            }
        }
    }

    for message in messages {
        match send(message, APP_CONTROL_TIMEOUT) {
            Ok(()) => {}
            Err(error) if is_unresponsive(&error) => {
                report_unresponsive(&error);
                return 1;
            }
            Err(error) => {
                eprintln!("Failed to open script: {error}");
                exit_code = 1;
            }
        }
    }

    exit_code
}

/// Builds the request that opens `path`. A relative path is resolved against
/// this process's working directory, since the running instance has its own.
/// `std::path::absolute` keeps paths free of Windows `\\?\` prefixes and
/// accepts files that do not exist yet.
fn open_script_message(path: &Path) -> Result<IpcMessage, String> {
    std::path::absolute(path)
        .map(|absolute| IpcMessage::OpenScript { path: absolute })
        .map_err(|error| format!("Invalid path {}: {error}", path.display()))
}

/// Sends the first request to the instance just spawned. Connection failures
/// are retried until it binds its socket; once a connection is accepted, the
/// request waits up to [`APP_CONTROL_STARTUP_TIMEOUT`] and is never resent, so
/// a slow start cannot open the same script twice.
fn retry_send(
    message: &IpcMessage,
    send: &mut impl FnMut(IpcMessage, Duration) -> io::Result<()>,
) -> io::Result<()> {
    for _ in 0..CONNECT_RETRIES {
        std::thread::sleep(Duration::from_millis(RETRY_DELAY_MS));
        match send(message.clone(), APP_CONTROL_STARTUP_TIMEOUT) {
            Ok(()) => return Ok(()),
            Err(error) if is_unresponsive(&error) => return Err(error),
            Err(_) => {}
        }
    }
    Err(io::Error::other("connection timeout"))
}

fn spawn_gui() -> io::Result<()> {
    let exe = std::env::current_exe()?;

    let mut cmd = Command::new(exe);
    cmd.arg("--gui")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(unix)]
    #[expect(
        unsafe_code,
        reason = "`CommandExt::pre_exec` is the documented unsafe API for \
                  post-fork, pre-exec setup; the closure only calls `setsid()` \
                  and maps `errno`, both async-signal-safe"
    )]
    {
        use std::os::unix::process::CommandExt;
        unsafe {
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    cmd.spawn()?;
    Ok(())
}

#[cfg(test)]
mod tests;
