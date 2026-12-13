//! The one place daemon mode refuses the desktop's value sources (C5).
//!
//! A profile that resolves a password through an environment variable, a
//! dotenv file, an arbitrary file, a parameter or auth-profile value, or a
//! secret provider other than the store would take its secrets from wherever
//! the daemon's process happens to run or from a service the daemon cannot
//! vouch for. Only three sources are allowed: a literal, the profile's own
//! entries in the encrypted store, and files under the unit's own credentials
//! directory. The desktop resolves all of them exactly as before; this check
//! runs where the daemon loads its profiles, next to the store resolution, and
//! a refusal names the profile, the field and the source so an operator can fix
//! the profile.

use std::fmt;
use std::path::{Path, PathBuf};

use dbflux_core::{ConnectionProfile, ValueRef};

use super::STORE_PROVIDER_ID;

/// The desktop value source a profile reached for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueSourceKind {
    Env,
    Dotenv,
    File,
    /// A `Secret` ref to a provider other than the encrypted store.
    Secret,
    /// A store locator that names another profile's entry, or is malformed.
    StoreLocator,
    Parameter,
    Auth,
}

impl ValueSourceKind {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::Dotenv => "dotenv",
            Self::File => "file",
            Self::Secret => "secret provider",
            Self::StoreLocator => "store locator",
            Self::Parameter => "parameter",
            Self::Auth => "auth",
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
             daemon mode refuses: only literals, this profile's own entries in the encrypted store, and files \
             under the unit's credentials directory may supply a value",
            self.profile_name,
            self.profile_id,
            self.field,
            self.source.as_str(),
            self.detail
        )
    }
}

impl std::error::Error for ForbiddenValueSource {}

/// Refuses every profile whose value refs reach outside the allowed sources:
/// a literal, an entry of the encrypted store that belongs to the profile
/// itself, and a file under the unit's credentials directory.
///
/// A `File` ref is allowed only when the path resolves to something under
/// `credentials_directory`; a file that does not exist, or a credentials
/// directory that cannot be resolved, leaves the ref refused, because it
/// cannot be proven to be a credential. A store locator is allowed only when
/// its profile id is the id of the profile that carries it: the store provider
/// receives a locator and not the profile asking for it, so this check, which
/// runs for every profile the daemon loads, is the only place the binding is
/// enforced at resolution time.
pub fn enforce_daemon_value_sources(
    profiles: &[ConnectionProfile],
    credentials_directory: Option<&Path>,
) -> Result<(), ForbiddenValueSource> {
    let credentials = credentials_directory.and_then(CredentialsDirectory::resolve);

    for profile in profiles {
        for (field, value_ref) in &profile.value_refs {
            if let Some((source, detail)) =
                forbidden_source(profile, value_ref, credentials.as_ref())
            {
                return Err(ForbiddenValueSource {
                    profile_id: profile.id.to_string(),
                    profile_name: profile.name.clone(),
                    field: field.clone(),
                    source,
                    detail,
                });
            }
        }
    }

    Ok(())
}

/// The source and description of a ref daemon mode refuses, or `None` for an
/// allowed one.
fn forbidden_source(
    profile: &ConnectionProfile,
    value_ref: &ValueRef,
    credentials: Option<&CredentialsDirectory>,
) -> Option<(ValueSourceKind, String)> {
    match value_ref {
        ValueRef::Literal { .. } => None,
        ValueRef::Env { key } => Some((
            ValueSourceKind::Env,
            format!("environment variable '{key}'"),
        )),
        ValueRef::Dotenv { path, key } => Some((
            ValueSourceKind::Dotenv,
            format!("dotenv file '{path}', key '{key}'"),
        )),
        ValueRef::File { path, .. } => {
            let allowed = credentials.is_some_and(|directory| directory.holds(path));
            (!allowed).then(|| (ValueSourceKind::File, format!("file '{path}'")))
        }
        ValueRef::Secret {
            provider, locator, ..
        } if provider == STORE_PROVIDER_ID => store_locator_refusal(profile, locator)
            .map(|detail| (ValueSourceKind::StoreLocator, detail)),
        ValueRef::Secret {
            provider, locator, ..
        } => Some((
            ValueSourceKind::Secret,
            format!("provider '{provider}', locator '{locator}'"),
        )),
        ValueRef::Parameter { provider, name, .. } => Some((
            ValueSourceKind::Parameter,
            format!("provider '{provider}', parameter '{name}'"),
        )),
        ValueRef::Auth { field } => Some((
            ValueSourceKind::Auth,
            format!("auth-profile field '{field}'"),
        )),
    }
}

/// The unit's credentials directory as given and as it resolves.
struct CredentialsDirectory {
    given: PathBuf,
    canonical: PathBuf,
}

impl CredentialsDirectory {
    /// `None` when the directory cannot be resolved, which leaves every file
    /// ref refused.
    fn resolve(directory: &Path) -> Option<Self> {
        Some(Self {
            given: directory.to_path_buf(),
            canonical: std::fs::canonicalize(directory).ok()?,
        })
    }

    /// Whether a file ref reads a credential: the path as the reader will
    /// open it must itself start with the directory, and it must still
    /// resolve inside it. The first rules out a link placed outside that
    /// points in (the link, not the credential, is what the reader opens, and
    /// its owner is not the unit); the second a link or `..` inside that leads
    /// out. A `..` component is refused whatever it resolves to: the prefix
    /// test is lexical, so `<directory>/../elsewhere/link` would pass it, and
    /// the link's owner could retarget it after startup.
    fn holds(&self, raw: &str) -> bool {
        let Some(path) = normalized_credential_path(raw) else {
            return false;
        };
        if path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
        {
            return false;
        }
        (path.starts_with(&self.given) || path.starts_with(&self.canonical))
            && std::fs::canonicalize(&path)
                .is_ok_and(|resolved| resolved.starts_with(&self.canonical))
    }
}

/// Why a store locator is refused, or `None` when it is this profile's own:
/// `<profile-id>/<entry-name>` with the id of the profile that carries it.
fn store_locator_refusal(profile: &ConnectionProfile, locator: &str) -> Option<String> {
    match locator.split_once('/') {
        Some((owner, name)) if !name.is_empty() && owner == profile.id.to_string() => None,
        Some((owner, name)) if !name.is_empty() && !owner.is_empty() => Some(format!(
            "locator '{locator}' names the entries of profile '{owner}', not this profile"
        )),
        _ => Some(format!(
            "locator '{locator}' is not '<profile-id>/<entry-name>'"
        )),
    }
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
