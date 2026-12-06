use dbflux_ipc::protocol::IpcMessage;
use dbflux_ipc::{send_app_control_request, send_focus_request};
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

const CONNECT_RETRIES: usize = 20;
const RETRY_DELAY_MS: u64 = 50;

/// Focuses an already-running instance; `false` means none answered.
pub(crate) fn focus_running_instance() -> bool {
    send_focus_request().is_ok()
}

/// Opens every path in the running instance, spawning a detached GUI first if
/// none is running. A path that cannot be resolved or opened is reported and
/// does not stop the others. Returns the process exit code.
pub(crate) fn open_or_spawn(paths: &[PathBuf]) -> i32 {
    open_all(paths, send_app_control_request, spawn_gui)
}

fn open_all(
    paths: &[PathBuf],
    mut send: impl FnMut(IpcMessage) -> io::Result<()>,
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

    if send(first.clone()).is_err() {
        if let Err(error) = spawn() {
            eprintln!("Failed to spawn GUI: {error}");
            return 1;
        }
        if let Err(error) = retry_send(&first, &mut send) {
            eprintln!("Failed to connect after spawn: {error}");
            return 1;
        }
    }

    for message in messages {
        if let Err(error) = send(message) {
            eprintln!("Failed to open script: {error}");
            exit_code = 1;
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

fn retry_send(
    message: &IpcMessage,
    send: &mut impl FnMut(IpcMessage) -> io::Result<()>,
) -> io::Result<()> {
    for _ in 0..CONNECT_RETRIES {
        std::thread::sleep(Duration::from_millis(RETRY_DELAY_MS));
        if send(message.clone()).is_ok() {
            return Ok(());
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
