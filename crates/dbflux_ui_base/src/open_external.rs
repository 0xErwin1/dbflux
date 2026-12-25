//! Handing a local file to the operating system's default application.
//!
//! Used by surfaces that cannot render a file themselves (PDFs, archives, and
//! any other binary payload) and instead download it and let the desktop open
//! it. The spawn is deliberately fire-and-forget: the handler process outlives
//! the call and DBFlux never waits on it.

#[cfg(not(target_os = "windows"))]
use dbflux_core::LogErr;
use std::path::{Path, PathBuf};
#[cfg(not(target_os = "windows"))]
use std::process::Command;
use std::sync::{Mutex, PoisonError};

/// Directory holding files downloaded only so they can be opened by an
/// external application. It is private to this run of DBFlux and scoped under
/// the OS temp dir so the platform's own cleanup eventually reclaims it.
pub fn external_open_dir() -> Result<PathBuf, String> {
    static RUN_DIR: Mutex<Option<PathBuf>> = Mutex::new(None);

    let mut run_dir = RUN_DIR.lock().unwrap_or_else(PoisonError::into_inner);

    if let Some(dir) = run_dir.as_deref().filter(|dir| is_private_dir(dir)) {
        return Ok(dir.to_path_buf());
    }

    let dir = std::env::temp_dir().join(format!("dbflux-open-{}", uuid::Uuid::new_v4()));
    create_private_dir(&dir).map_err(|e| format!("Failed to create {}: {}", dir.display(), e))?;
    *run_dir = Some(dir.clone());

    Ok(dir)
}

/// Fails when `dir` already exists, so nothing planted there is ever reused.
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();

    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;

        builder.mode(0o700);
    }

    builder.create(dir)
}

/// A temp cleaner may remove the directory during a run, after which another
/// user could put something else under its name.
fn is_private_dir(dir: &Path) -> bool {
    let Ok(metadata) = std::fs::symlink_metadata(dir) else {
        return false;
    };

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        metadata.is_dir() && metadata.permissions().mode() & 0o777 == 0o700
    }

    #[cfg(not(unix))]
    {
        metadata.is_dir()
    }
}

/// The operating system whose rules decide what runs as a program.
#[derive(Clone, Copy, Debug)]
enum HostSystem {
    Linux,
    MacOs,
    Windows,
}

/// Extensions Windows runs rather than shows, besides those in `PATHEXT`.
const WINDOWS_PROGRAM_EXTENSIONS: &[&str] = &[
    "appinstaller",
    "application",
    "appref-ms",
    "appx",
    "appxbundle",
    "bat",
    "cmd",
    "com",
    "cpl",
    "exe",
    "gadget",
    "hta",
    "inf",
    "jar",
    "js",
    "jse",
    "lnk",
    "msc",
    "msi",
    "msix",
    "msixbundle",
    "msp",
    "pif",
    "ps1",
    "py",
    "pyw",
    "reg",
    "scf",
    "scr",
    "settingcontent-ms",
    "url",
    "vb",
    "vbe",
    "vbs",
    "ws",
    "wsf",
    "wsh",
];

/// Whether this system would execute a file of this name when asked to open it.
pub fn runs_as_program(file_name: &str) -> bool {
    let system = if cfg!(target_os = "windows") {
        HostSystem::Windows
    } else if cfg!(target_os = "macos") {
        HostSystem::MacOs
    } else {
        HostSystem::Linux
    };
    let pathext = std::env::var("PATHEXT").unwrap_or_default();

    runs_as_program_on(file_name, system, &pathext)
}

fn runs_as_program_on(file_name: &str, system: HostSystem, pathext: &str) -> bool {
    // Windows ignores trailing dots and spaces: `a.bat.` runs as `a.bat`.
    let Some((_, extension)) = file_name.trim_end_matches(['.', ' ']).rsplit_once('.') else {
        return false;
    };
    let listed = |extensions: &[&str]| {
        extensions
            .iter()
            .any(|listed| listed.eq_ignore_ascii_case(extension))
    };

    match system {
        HostSystem::Linux => listed(&["desktop"]),
        HostSystem::MacOs => listed(&["app", "command", "fileloc", "terminal", "tool"]),
        HostSystem::Windows => {
            listed(WINDOWS_PROGRAM_EXTENSIONS)
                || pathext.split(';').any(|entry| {
                    entry
                        .trim_start_matches('.')
                        .eq_ignore_ascii_case(extension)
                })
        }
    }
}

/// Opens `path` with the system's default handler for its type. A file the
/// system would execute is never opened.
///
/// Returns `false` when the file is such a program or the handler could not be
/// spawned at all; a handler that starts and then fails on its own is outside
/// what the OS reports back here, so a `true` return only means "the launch was
/// accepted".
pub fn open_external(path: &Path) -> bool {
    if path
        .file_name()
        .is_some_and(|name| runs_as_program(&name.to_string_lossy()))
    {
        log::warn!("refused to open a program: {}", path.display());
        return false;
    }

    launch(path)
}

#[cfg(not(target_os = "windows"))]
fn launch(path: &Path) -> bool {
    handler_command(path)
        .spawn()
        .log_err_with("failed to open file with the system handler")
        .is_some()
}

/// Asks the shell API directly: going through `cmd /C start` would let `&` and
/// friends in a file name run commands.
#[cfg(target_os = "windows")]
#[expect(unsafe_code, reason = "ShellExecuteW is only reachable through FFI")]
fn launch(path: &Path) -> bool {
    use std::os::windows::ffi::OsStrExt;
    use std::ptr::{null, null_mut};
    use windows_sys::Win32::UI::Shell::ShellExecuteW;
    use windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;

    let file: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();

    // SAFETY: `file` is NUL-terminated and outlives the call; every other
    // pointer argument is documented as optional and passed as null.
    let result = unsafe {
        ShellExecuteW(
            null_mut(),
            null(),
            file.as_ptr(),
            null(),
            null(),
            SW_SHOWNORMAL,
        )
    };

    // Values of 32 and below are error codes.
    let accepted = result as usize > 32;
    if !accepted {
        log::warn!(
            "failed to open file with the system handler: ShellExecuteW returned {}",
            result as usize
        );
    }

    accepted
}

#[cfg(target_os = "linux")]
fn handler_command(path: &Path) -> Command {
    let mut command = Command::new("xdg-open");
    command.arg(path);
    // The handler runs with the environment the user gave DBFlux: the Vulkan driver selection
    // this process may carry is not the handler's.
    crate::child_environment::restore_child_environment(&mut command);
    command
}

#[cfg(target_os = "macos")]
fn handler_command(path: &Path) -> Command {
    let mut command = Command::new("open");
    command.arg(path);
    command
}

#[cfg(test)]
mod tests {
    use super::{HostSystem, external_open_dir, runs_as_program_on};

    #[test]
    fn external_open_dir_is_private_random_and_stable_within_a_run() {
        let dir = external_open_dir().expect("scratch directory");

        assert_eq!(external_open_dir().expect("scratch directory"), dir);
        assert_ne!(dir, std::env::temp_dir().join("dbflux-open"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let metadata = std::fs::symlink_metadata(&dir).expect("metadata");
            assert!(metadata.is_dir());
            assert_eq!(metadata.permissions().mode() & 0o777, 0o700);
        }
    }

    #[test]
    fn windows_programs_are_recognised() {
        for name in [
            "report.bat",
            "a.EXE",
            "a.cmd",
            "a.com",
            "a.js",
            "a.hta",
            "a.lnk",
            "a.msi",
            "a.ps1",
            "a.scr",
            "a.url",
            "a.reg",
            "a.vbs",
            "a.wsf",
            ".bat",
            "report.bat. ",
        ] {
            assert!(runs_as_program_on(name, HostSystem::Windows, ""), "{name}");
        }
        assert!(runs_as_program_on("a.rb", HostSystem::Windows, ".COM;.RB"));
    }

    #[test]
    fn linux_and_macos_programs_are_recognised() {
        assert!(runs_as_program_on("a.Desktop", HostSystem::Linux, ""));
        assert!(runs_as_program_on("a.app", HostSystem::MacOs, ""));
        assert!(runs_as_program_on("a.command", HostSystem::MacOs, ""));
    }

    #[test]
    fn ordinary_documents_are_not_programs() {
        for system in [HostSystem::Linux, HostSystem::MacOs, HostSystem::Windows] {
            for name in [
                "q1.pdf",
                "data.csv",
                "photo.jpg",
                "notes",
                "bat",
                "a.json",
                "a.txt",
            ] {
                assert!(!runs_as_program_on(name, system, ".EXE;.BAT"), "{name}");
            }
        }
    }

    /// The scratch directory is created on demand so callers can write into it
    /// straight away.
    #[test]
    fn external_open_dir_is_created_on_demand() {
        let dir = external_open_dir().expect("scratch directory");

        assert!(dir.is_dir());
        assert!(
            dir.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("dbflux-open-"))
        );
    }
}
