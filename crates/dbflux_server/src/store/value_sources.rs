//! The one place daemon mode refuses the desktop's value sources (C5).
//!
//! A profile that resolves a password through an environment variable, a
//! dotenv file or an arbitrary file would take its secrets from wherever the
//! daemon's process happens to run, which is exactly what a headless machine
//! cannot vouch for. Only two sources are allowed: the encrypted store, and
//! files under the unit's own credentials directory. The desktop resolves all
//! of them exactly as before; this check runs where the daemon loads its
//! profiles, next to the store resolution, and a refusal names the profile and
//! the source so an operator can fix the profile.

use std::fmt;
use std::path::{Path, PathBuf};

use dbflux_core::{ConnectionProfile, ValueRef};

/// The desktop value source a profile reached for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueSourceKind {
    Env,
    Dotenv,
    File,
}

impl ValueSourceKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::Dotenv => "dotenv",
            Self::File => "file",
        }
    }
}

/// A profile the daemon refuses, with everything an operator needs to fix it.
#[derive(Debug)]
pub struct ForbiddenValueSource {
    pub profile_id: String,
    pub profile_name: String,
    pub field: String,
    pub source: ValueSourceKind,
    pub detail: String,
}

impl fmt::Display for ForbiddenValueSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "profile '{}' ({}) resolves field '{}' through the {} value source ({}), which \
             daemon mode refuses: only the encrypted store and files under the unit's \
             credentials directory may hold secrets",
            self.profile_name,
            self.profile_id,
            self.field,
            self.source.as_str(),
            self.detail
        )
    }
}

impl std::error::Error for ForbiddenValueSource {}

/// Refuses every profile whose value refs reach outside the two allowed
/// sources.
///
/// A `File` ref is allowed only when the path resolves to something under
/// `credentials_directory`; a file that does not exist, or a credentials
/// directory that cannot be resolved, leaves the ref refused, because it
/// cannot be proven to be a credential.
pub fn enforce_daemon_value_sources(
    profiles: &[ConnectionProfile],
    credentials_directory: Option<&Path>,
) -> Result<(), ForbiddenValueSource> {
    let credentials = credentials_directory
        .map(PathBuf::from)
        .and_then(|directory| std::fs::canonicalize(&directory).ok());

    for profile in profiles {
        for (field, value_ref) in &profile.value_refs {
            match value_ref {
                ValueRef::Env { key } => {
                    return Err(ForbiddenValueSource {
                        profile_id: profile.id.to_string(),
                        profile_name: profile.name.clone(),
                        field: field.clone(),
                        source: ValueSourceKind::Env,
                        detail: format!("environment variable '{key}'"),
                    });
                }
                ValueRef::Dotenv { path, key } => {
                    return Err(ForbiddenValueSource {
                        profile_id: profile.id.to_string(),
                        profile_name: profile.name.clone(),
                        field: field.clone(),
                        source: ValueSourceKind::Dotenv,
                        detail: format!("dotenv file '{path}', key '{key}'"),
                    });
                }
                ValueRef::File { path, .. } => {
                    let allowed = credentials.as_ref().is_some_and(|directory| {
                        normalized_credential_path(path)
                            .and_then(|path| std::fs::canonicalize(path).ok())
                            .is_some_and(|resolved| resolved.starts_with(directory))
                    });
                    if !allowed {
                        return Err(ForbiddenValueSource {
                            profile_id: profile.id.to_string(),
                            profile_name: profile.name.clone(),
                            field: field.clone(),
                            source: ValueSourceKind::File,
                            detail: format!("file '{path}'"),
                        });
                    }
                }
                // Literals, the encrypted store, parameter providers and auth
                // fields are the allowed sources.
                _ => continue,
            }
        }
    }

    Ok(())
}

/// The reader's own path normalization, mirrored here so startup accepts
/// exactly the paths resolution accepts: trim the string, expand `~/`, and
/// require an absolute path.
fn normalized_credential_path(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("~/") {
        let home = dirs::home_dir()?;
        return Some(home.join(rest));
    }
    let candidate = PathBuf::from(trimmed);
    candidate.is_absolute().then_some(candidate)
}
