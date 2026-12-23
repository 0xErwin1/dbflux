//! Reading the files a connection names by path, so the copy can carry their
//! content (C5).
//!
//! Each file is read once, when the copy is prepared: bounded, as text, and
//! never logged. A file that cannot be read is a refusal with its reason, not
//! a path the machine is left to find missing.

use std::io::Read as _;
use std::path::{Path, PathBuf};

use dbflux_core::{CarriedFileKind, MAX_CARRIED_FILE_BYTES, ProxyProfile};
use dbflux_ipc::daemon_socket::SecretValue;
use zeroize::Zeroize as _;

use super::CopySource;

/// A file the connection names, and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarriedFileRef {
    pub kind: CarriedFileKind,
    pub path: String,
}

/// Why a file cannot travel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileProblem {
    /// It could not be opened or read; `reason` is the system's.
    Unreadable { reason: String },
    /// It holds more than the machine's store keeps for one file.
    TooLarge { bytes: u64 },
    /// It is not PEM text: a certificate, a key or a CA bundle starts with a
    /// `-----BEGIN` line.
    NotPem,
}

/// A file that could not be read, for the preview to refuse the copy with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileProblemEntry {
    pub kind: CarriedFileKind,
    pub path: String,
    pub problem: FileProblem,
}

impl CopySource {
    /// The files the connection names that this computer reads and sends,
    /// in the order the preview lists them. A kind the machine has its own
    /// copy of is not among them: it is never opened here.
    pub fn carried_files(&self) -> Vec<CarriedFileRef> {
        self.named_files()
            .filter(|file| self.machine_path(file.kind).is_none())
            .collect()
    }

    /// Every file the connection names, whichever machine's copy it uses.
    pub(super) fn named_files(&self) -> impl Iterator<Item = CarriedFileRef> + '_ {
        CarriedFileKind::ALL
            .into_iter()
            .filter_map(|kind| self.path_of(kind).map(|path| CarriedFileRef { kind, path }))
    }

    pub(super) fn machine_path(&self, kind: CarriedFileKind) -> Option<&str> {
        self.server_local_files
            .iter()
            .find(|file| file.kind == kind)
            .map(|file| file.path.as_str())
    }

    fn path_of(&self, kind: CarriedFileKind) -> Option<String> {
        if kind == CarriedFileKind::SshPrivateKey
            && let Some(saved) = &self.ssh_tunnel
        {
            return saved
                .config
                .private_key_path()
                .and_then(Path::to_str)
                .map(str::to_string);
        }
        if kind == CarriedFileKind::ProxyCa {
            return self
                .proxy
                .as_ref()
                .and_then(ProxyProfile::ca_certificate_file)
                .map(|path| path.trim().to_string());
        }
        self.profile.config.carried_file_path(kind)
    }
}

/// Reads every file the connection names. Content and problems come back
/// apart: a copy with any problem is refused, and the content is dropped.
pub fn read_carried_files(
    source: &CopySource,
) -> (Vec<(CarriedFileKind, SecretValue)>, Vec<FileProblemEntry>) {
    let mut content = Vec::new();
    let mut problems = Vec::new();
    for file in source.carried_files() {
        match read_carried_file(&file.path) {
            Ok(value) => content.push((file.kind, value)),
            Err(problem) => problems.push(FileProblemEntry {
                kind: file.kind,
                path: file.path,
                problem,
            }),
        }
    }
    (content, problems)
}

/// Reads one file as the text that travels. A leading `~/` is this user's
/// home, as the SSH layer reads it.
pub fn read_carried_file(path: &str) -> Result<SecretValue, FileProblem> {
    let expanded = expand_home(path);
    let unreadable = |error: std::io::Error| FileProblem::Unreadable {
        reason: error.to_string(),
    };
    let metadata = std::fs::metadata(&expanded).map_err(unreadable)?;
    if !metadata.is_file() {
        return Err(FileProblem::Unreadable {
            reason: "it is not a regular file".to_string(),
        });
    }
    if metadata.len() > MAX_CARRIED_FILE_BYTES as u64 {
        return Err(FileProblem::TooLarge {
            bytes: metadata.len(),
        });
    }
    let file = std::fs::File::open(&expanded).map_err(unreadable)?;
    // The size above is only what the file held a moment ago: the read itself
    // is bounded too.
    let mut bytes = Vec::new();
    file.take(MAX_CARRIED_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() > MAX_CARRIED_FILE_BYTES {
        bytes.zeroize();
        return Err(FileProblem::TooLarge {
            bytes: bytes.len() as u64,
        });
    }
    match String::from_utf8(bytes) {
        Ok(text) if text.trim_start().starts_with("-----BEGIN ") => Ok(SecretValue::new(text)),
        Ok(mut text) => {
            text.zeroize();
            Err(FileProblem::NotPem)
        }
        Err(error) => {
            let mut bytes = error.into_bytes();
            bytes.zeroize();
            Err(FileProblem::NotPem)
        }
    }
}

fn expand_home(path: &str) -> PathBuf {
    match path.strip_prefix("~/") {
        Some(rest) => home_directory().map_or_else(|| PathBuf::from(path), |home| home.join(rest)),
        None => PathBuf::from(path),
    }
}

fn home_directory() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}
