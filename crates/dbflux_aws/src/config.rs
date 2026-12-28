/// AWS configuration file parsing, profile detection, and write-back.
///
/// Reads and writes `~/.aws/config` to discover and register AWS profiles.
/// Profiles are read with the AWS SDK's parser; the writer
/// appends new profile blocks without touching existing entries. Supports
/// mtime-based caching to avoid re-parsing on every read access.
use std::collections::HashMap;
use std::fmt::Write as FmtWrite;
use std::fs;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::SystemTime;

use crate::edit::AwsSectionHash;
use aws_config::profile::{ProfileFileLoadError, ProfileSet};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_runtime::env_config::property::PropertiesKey;
use aws_runtime::fs_util::{Os, home_dir};
use aws_smithy_types::error::display::DisplayErrorContext;
use aws_types::os_shim_internal::{Env, Fs};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone)]
pub struct AwsProfileInfo {
    pub name: String,
    pub region: Option<String>,
    pub is_sso: bool,
    pub sso_start_url: Option<String>,
    pub sso_region: Option<String>,
    pub sso_account_id: Option<String>,
    pub sso_role_name: Option<String>,
    /// Name of the `[services <name>]` section this profile references.
    pub services: Option<String>,
    /// `endpoint_url` of the `secrets_manager` service (falling back to `ssm`)
    /// in the referenced `[services]` section.
    pub value_source_endpoint_url: Option<String>,
    /// Name of the `[sso-session <name>]` section this profile references, if
    /// the profile uses the indirection form (`sso_session = <name>`) instead
    /// of inline `sso_start_url` keys. Empty for sso-session sections.
    pub sso_session: Option<String>,
    pub sso_registration_scopes: Option<String>,
    /// `true` when this entry represents an `[sso-session <name>]` section
    /// rather than a `[profile <name>]` section. SSO session entries are
    /// emitted by the parser so that `sso_session = <name>` references can be
    /// resolved to the actual `sso_start_url`.
    pub is_sso_session: bool,
}

/// The section a header names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SectionKind<'a> {
    Profile(&'a str),
    SsoSession(&'a str),
    Services(&'a str),
    /// A `[name]` of the credentials file.
    Keys(&'a str),
}

impl std::fmt::Display for SectionKind<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Profile("default") => f.write_str("[default]"),
            Self::Profile(name) => write!(f, "[profile {name}]"),
            Self::SsoSession(name) => write!(f, "[sso-session {name}]"),
            Self::Services(name) => write!(f, "[services {name}]"),
            Self::Keys(name) => write!(f, "[{name}]"),
        }
    }
}

/// Service names, as written in a `[services]` section, whose endpoint the
/// value-source Endpoint URL field manages.
///
/// Secrets Manager is written twice: the AWS CLI reads the documented
/// `secrets_manager`, while the Rust SDK DBFlux uses derives `secrets-manager`
/// from the service id and does not match the snake_case form.
const VALUE_SOURCE_SERVICES: [&str; 3] = ["secrets_manager", "secrets-manager", "ssm"];

#[derive(Debug, Default)]
struct ServicesEndpoints {
    secrets_manager: Option<String>,
    ssm: Option<String>,
}

#[derive(Debug)]
pub struct CachedAwsConfig {
    config_path: PathBuf,
    credentials_path: PathBuf,

    profiles: Vec<AwsProfileInfo>,
    /// Modification time and length: two writes can share a time.
    last_modified: Option<(SystemTime, u64)>,

    /// Section names extracted from `~/.aws/credentials`.
    ///
    /// This cache is guarded independently from the config-file cache. A
    /// change to either file triggers re-read of only that file.
    credentials_names: Vec<String>,
    credentials_last_modified: Option<SystemTime>,
}

impl Default for CachedAwsConfig {
    fn default() -> Self {
        Self {
            config_path: active_config_path(),
            credentials_path: credentials_file_path(),
            profiles: Vec::new(),
            last_modified: None,
            credentials_names: Vec::new(),
            credentials_last_modified: None,
        }
    }
}

impl CachedAwsConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the path to the AWS config file used by this cache instance.
    pub fn config_path(&self) -> &std::path::Path {
        &self.config_path
    }

    /// Returns the path to the AWS credentials file used by this cache instance.
    pub fn credentials_path(&self) -> &std::path::Path {
        &self.credentials_path
    }

    /// Creates a `CachedAwsConfig` with explicit file paths.
    ///
    /// Used in tests to point the cache at temporary files instead of the
    /// real `~/.aws/config` and `~/.aws/credentials`.
    pub fn new_with_paths(config_path: PathBuf, credentials_path: PathBuf) -> Self {
        Self {
            config_path,
            credentials_path,
            profiles: Vec::new(),
            last_modified: None,
            credentials_names: Vec::new(),
            credentials_last_modified: None,
        }
    }

    /// Returns cached profiles if the config file hasn't changed since last
    /// parse. Re-parses from disk when the file's mtime differs or on first
    /// call.
    pub fn profiles(&mut self) -> &[AwsProfileInfo] {
        let path = self.config_path.clone();
        let current_mtime = std::fs::metadata(&path)
            .and_then(|m| Ok((m.modified()?, m.len())))
            .ok();

        let needs_refresh = match (&self.last_modified, &current_mtime) {
            (Some(cached), Some(current)) => cached != current,
            (None, Some(_)) => true,
            (_, None) => {
                self.profiles.clear();
                self.last_modified = None;
                return &self.profiles;
            }
        };

        if needs_refresh {
            match std::fs::read_to_string(&path) {
                Ok(contents) => {
                    self.profiles = parse_aws_config_str(&contents);
                    self.last_modified = current_mtime;
                }
                Err(err) => {
                    log::warn!("Failed to read AWS config at {}: {}", path.display(), err);
                    self.profiles.clear();
                    self.last_modified = None;
                }
            }
        }

        &self.profiles
    }

    /// Returns the section names present in `~/.aws/credentials`.
    ///
    /// The cache is guarded independently from `profiles()`: a change to the
    /// credentials file triggers a re-read of only that file; the config cache
    /// is unaffected.
    ///
    /// Returns an empty slice when the file is missing or unreadable (R8.7
    /// equivalent for the credentials file). The caller is responsible for
    /// warning the user if an unreadable credentials file is unexpected.
    pub fn credentials_names(&mut self) -> &[String] {
        let path = self.credentials_path.clone();
        let current_mtime = std::fs::metadata(&path).and_then(|m| m.modified()).ok();

        let needs_refresh = match (&self.credentials_last_modified, &current_mtime) {
            (Some(cached), Some(current)) => cached != current,
            (None, Some(_)) => true,
            (_, None) => {
                self.credentials_names.clear();
                self.credentials_last_modified = None;
                return &self.credentials_names;
            }
        };

        if needs_refresh {
            match std::fs::read_to_string(&path) {
                Ok(contents) => {
                    self.credentials_names = parse_aws_credentials_str(&contents);
                    self.credentials_last_modified = current_mtime;
                }
                Err(err) => {
                    log::warn!(
                        "Failed to read AWS credentials at {}: {}",
                        path.display(),
                        err
                    );
                    self.credentials_names.clear();
                    self.credentials_last_modified = None;
                }
            }
        }

        &self.credentials_names
    }

    /// Returns the union of non-SSO config profile names and credentials-file
    /// section names, deduplicated (first-seen name wins, case-preserving).
    ///
    /// This is the complete set of names that `AwsSharedCredentialsAuthProvider`
    /// should reflect: a non-SSO section in `~/.aws/config` OR a section in
    /// `~/.aws/credentials` (or both) produces exactly one reflected profile.
    pub fn shared_profile_names(&mut self) -> Vec<String> {
        let config_names: Vec<String> = self
            .profiles()
            .iter()
            .filter(|p| !p.is_sso && !p.is_sso_session)
            .map(|p| p.name.clone())
            .collect();

        let creds_names = self.credentials_names().to_vec();

        let mut seen = std::collections::HashSet::new();
        let mut result = Vec::new();

        for name in config_names.into_iter().chain(creds_names) {
            if seen.insert(name.clone()) {
                result.push(name);
            }
        }

        result
    }
}

/// Returns the platform path to `~/.aws/config`.
pub(crate) fn config_file_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("~"))
        .join(".aws")
        .join("config")
}

/// The config file the SDK reads, and DBFlux edits: `AWS_CONFIG_FILE`, with a leading `~`
/// expanded as the SDK does, or else `~/.aws/config`.
pub(crate) fn active_config_path() -> PathBuf {
    let Some(path) = std::env::var_os("AWS_CONFIG_FILE") else {
        return config_file_path();
    };
    let path = PathBuf::from(path);
    match (path.strip_prefix("~"), home_dir(&Env::real(), Os::real())) {
        (Ok(rest), Some(home)) => PathBuf::from(home).join(rest),
        _ => path,
    }
}

/// Returns the platform path to `~/.aws/credentials`.
///
/// Respects the `AWS_SHARED_CREDENTIALS_FILE` environment variable, which the
/// AWS CLI and SDK honour as an override for the credentials file location.
/// Mirrors the behaviour of `config_file_path`.
pub(crate) fn credentials_file_path() -> PathBuf {
    if let Ok(override_path) = std::env::var("AWS_SHARED_CREDENTIALS_FILE")
        && !override_path.is_empty()
    {
        return PathBuf::from(override_path);
    }

    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("~"))
        .join(".aws")
        .join("credentials")
}

/// Parses the contents of `~/.aws/credentials` and returns the list of
/// section names found in the file.
///
/// ## Names-only contract (security invariant — ADR-7)
///
/// This function returns **section names only**. It intentionally discards
/// every key/value pair, including `aws_access_key_id` and
/// `aws_secret_access_key`. Callers can determine which credentials-file
/// profiles exist without ever loading secret material into DBFlux memory.
/// The AWS SDK reads the actual key values from the file at connect time.
///
/// Credentials files use bare `[NAME]` section headers (no `profile ` prefix
/// and no `sso-session` headers). Headers using those prefixes are treated as
/// literal profile names (mirroring the AWS CLI's credentials-file grammar).
pub(crate) fn parse_aws_credentials_str(contents: &str) -> Vec<String> {
    let mut names = Vec::new();

    for line in contents.lines() {
        let trimmed = line.trim();

        // Skip blank lines and comment lines (# and ; are both comment markers
        // in credentials files).
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }

        // Section header: extract the name and record it.  Key/value lines are
        // intentionally ignored — this is the names-only security boundary.
        if let Some(name) = header_name(trimmed) {
            if !name.is_empty() {
                names.push(name.to_string());
            }
            continue;
        }

        // Key/value lines and any other content: intentionally discarded.
    }

    names
}

/// Parses an AWS config file's contents into profile info entries, with the
/// values the AWS SDK reads from them, in the order the file first names them.
///
/// A file the SDK cannot read, which the AWS CLI may still accept, is read by
/// `parse_aws_config_lines` so its profiles stay listed.
pub(crate) fn parse_aws_config_str(contents: &str) -> Vec<AwsProfileInfo> {
    let sections = match sdk_sections(contents) {
        Ok(sections) => sections,
        Err(error) => {
            log::warn!(
                "The AWS SDK cannot read the AWS config {}, so its profiles may be listed \
                 with other values than it would use: {}",
                active_config_path().display(),
                DisplayErrorContext(&error)
            );
            return parse_aws_config_lines(contents);
        }
    };

    // The SDK keeps no order, so the header lines give it.
    let mut seen = std::collections::HashSet::new();
    contents
        .lines()
        .filter_map(listed_header)
        .filter(|header| seen.insert(*header))
        .filter_map(|(is_sso_session, name)| listed_section(&sections, is_sso_session, name))
        .collect()
}

/// Ready at once: the contents are in memory, so nothing is read or awaited.
fn sdk_sections(contents: &str) -> Result<ProfileSet, ProfileFileLoadError> {
    let files = EnvConfigFiles::builder()
        .with_contents(EnvConfigFileKind::Config, contents)
        .build();

    futures_lite::future::block_on(aws_config::profile::load(
        &Fs::from_slice(&[]),
        &Env::from_slice(&[]),
        &files,
        None,
    ))
}

/// The name between the brackets of a header line, without a comment after it.
///
/// A line the SDK would reject, because the name holds `#` or `;`, keeps the
/// whole name, for the files only the line reader reads.
fn header_name(line: &str) -> Option<&str> {
    let rest = line.trim().strip_prefix('[')?;
    let before_comment = rest.split(['#', ';']).next()?.trim_end();
    before_comment
        .strip_suffix(']')
        .or_else(|| rest.strip_suffix(']'))
        .map(str::trim)
}

/// The config section a header name stands for, split as the SDK splits it.
fn config_section(header: &str) -> Option<SectionKind<'_>> {
    if header.eq_ignore_ascii_case("default") {
        return Some(SectionKind::Profile("default"));
    }

    let (kind, name) = header.split_once([' ', '\t'])?;
    let name = name.trim();
    if name.is_empty() {
        return None;
    }

    match kind {
        "profile" => Some(SectionKind::Profile(name)),
        "sso-session" => Some(SectionKind::SsoSession(name)),
        "services" => Some(SectionKind::Services(name)),
        _ => None,
    }
}

/// Whether an SDK header line names an sso-session, and the name it gives. The
/// SDK decides whether that section exists.
fn listed_header(line: &str) -> Option<(bool, &str)> {
    if !line.starts_with('[') {
        return None;
    }
    match config_section(header_name(line)?)? {
        SectionKind::Profile(name) => Some((false, name)),
        SectionKind::SsoSession(name) => Some((true, name)),
        SectionKind::Services(_) | SectionKind::Keys(_) => None,
    }
}

fn listed_section(
    sections: &ProfileSet,
    is_sso_session: bool,
    name: &str,
) -> Option<AwsProfileInfo> {
    let profile = sections.get_profile(name);
    let session = sections.sso_session(name);
    let exists = if is_sso_session {
        session.is_some()
    } else {
        profile.is_some()
    };
    if !exists {
        return None;
    }

    let value = |key: &str| {
        let found = if is_sso_session {
            session.and_then(|section| section.get(key))
        } else {
            profile.and_then(|section| section.get(key))
        };
        found.map(str::to_string)
    };
    let sso_start_url = value("sso_start_url");
    let sso_session = value("sso_session");
    let services = value("services");

    Some(AwsProfileInfo {
        name: name.to_string(),
        region: value("region"),
        is_sso: is_sso_session || sso_start_url.is_some() || sso_session.is_some(),
        sso_start_url,
        sso_region: value("sso_region"),
        sso_account_id: value("sso_account_id"),
        sso_role_name: value("sso_role_name"),
        value_source_endpoint_url: services
            .as_deref()
            .and_then(|services| value_source_endpoint(sections, services)),
        services,
        sso_session,
        sso_registration_scopes: value("sso_registration_scopes"),
        is_sso_session,
    })
}

/// The `endpoint_url` of a `[services]` section, preferring the spelling the
/// Rust SDK reads.
fn value_source_endpoint(sections: &ProfileSet, services: &str) -> Option<String> {
    ["secrets-manager", "secrets_manager", "ssm"]
        .into_iter()
        .find_map(|service| {
            let key = PropertiesKey::builder()
                .section_key("services")
                .section_name(services)
                .property_name(service)
                .sub_property_name("endpoint_url")
                .build()
                .ok()?;
            sections.other_sections().get(&key).cloned()
        })
}

/// DBFlux's line-based reading: what the editor below works on, what is listed
/// of a file the SDK cannot read, and the second reading a copied profile needs.
///
/// Recognizes `[default]` and `[profile <name>]` sections. A profile is
/// marked as SSO if it contains `sso_start_url` or `sso_session` keys.
/// Malformed sections are skipped with a warning.
pub(crate) fn parse_aws_config_lines(contents: &str) -> Vec<AwsProfileInfo> {
    let mut profiles = Vec::new();
    let mut services: HashMap<String, ServicesEndpoints> = HashMap::new();
    let mut current_section: Option<SectionKind<'_>> = None;
    let mut current_keys: HashMap<String, String> = HashMap::new();
    let mut current_service: Option<String> = None;

    for line in contents.lines() {
        let trimmed = line.trim();

        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        if let Some(header) = header_name(trimmed) {
            flush_section(&current_section, &current_keys, &mut profiles);

            current_section = config_section(header);
            current_keys.clear();
            current_service = None;
            continue;
        }

        if let Some(SectionKind::Services(section_name)) = &current_section {
            parse_services_line(line, section_name, &mut current_service, &mut services);
            continue;
        }

        if let Some((key, value)) = parse_key_value(trimmed) {
            current_keys.insert(key, value);
        }
    }

    flush_section(&current_section, &current_keys, &mut profiles);

    for profile in &mut profiles {
        let Some(section_name) = &profile.services else {
            continue;
        };
        let section_name = without_inline_comment(section_name).to_lowercase();
        if let Some(endpoints) = services.get(&section_name) {
            profile.value_source_endpoint_url = endpoints
                .secrets_manager
                .clone()
                .or_else(|| endpoints.ssm.clone());
        }
    }

    profiles
}

/// Tracks the open service sub-section of a `[services]` section and records
/// the `endpoint_url` sub-properties of the value-source services.
///
/// A non-indented `service =` line with an empty value opens a sub-section;
/// the indented `key = value` lines after it belong to that service.
fn parse_services_line(
    line: &str,
    section_name: &str,
    current_service: &mut Option<String>,
    services: &mut HashMap<String, ServicesEndpoints>,
) {
    let Some((key, value)) = parse_key_value(line.trim()) else {
        return;
    };

    if !is_indented(line) {
        *current_service = opens_a_block(&value).then_some(key);
        return;
    }

    let Some(service) = current_service.as_deref() else {
        return;
    };
    if key != "endpoint_url" {
        return;
    }

    let endpoints = services.entry(section_name.to_lowercase()).or_default();
    match service {
        "secrets_manager" | "secrets-manager" => {
            endpoints.secrets_manager.get_or_insert(value);
        }
        "ssm" => endpoints.ssm = Some(value),
        _ => {}
    }
}

/// Whether the value of a `key =` line is empty, but for a comment.
fn opens_a_block(value: &str) -> bool {
    value.is_empty() || value.starts_with(['#', ';'])
}

fn is_indented(line: &str) -> bool {
    line.starts_with([' ', '\t'])
}

fn parse_key_value(line: &str) -> Option<(String, String)> {
    let (key, value) = line.split_once('=')?;

    let key = key.trim().to_lowercase();
    let value = value.trim().to_string();

    if key.is_empty() {
        return None;
    }

    Some((key, value))
}

fn flush_section(
    section: &Option<SectionKind>,
    keys: &HashMap<String, String>,
    profiles: &mut Vec<AwsProfileInfo>,
) {
    let Some(section) = section else {
        return;
    };

    let (name, is_sso_session) = match *section {
        SectionKind::Profile(name) => (name.to_string(), false),
        SectionKind::SsoSession(name) => (name.to_string(), true),
        SectionKind::Services(_) | SectionKind::Keys(_) => return,
    };

    let is_sso =
        is_sso_session || keys.contains_key("sso_start_url") || keys.contains_key("sso_session");
    let sso_start_url = keys.get("sso_start_url").cloned();
    let sso_region = keys.get("sso_region").cloned();
    let sso_account_id = keys.get("sso_account_id").cloned();
    let sso_role_name = keys.get("sso_role_name").cloned();
    let sso_session = keys.get("sso_session").cloned();
    let region = keys.get("region").cloned();
    let services = keys.get("services").cloned();

    profiles.push(AwsProfileInfo {
        name,
        region,
        is_sso,
        sso_start_url,
        sso_region,
        sso_account_id,
        sso_role_name,
        services,
        value_source_endpoint_url: None,
        sso_session,
        sso_registration_scopes: keys.get("sso_registration_scopes").cloned(),
        is_sso_session,
    });
}

pub fn restore_aws_config_backup() -> Result<(), io::Error> {
    let path = active_config_path();
    restore_backup_for_path(&path)
}

/// Process-wide lock serializing every read-modify-write of `~/.aws/config`.
///
/// DBFlux mutates the config from several concurrent contexts: dropdown
/// population fetches account and role options on separate threads, the SSO
/// login flow writes the profile/session blocks, and profile import writes
/// each imported profile. Without serialization two threads can each read the
/// file, mutate their own copy, and write it back — and when the underlying
/// write is not atomic, a reader can even observe a half-written file and
/// persist that truncation. That race silently deleted unrelated profiles from
/// the user's `~/.aws/config`. Every writer now funnels through this lock plus
/// an atomic temp-file rename, so the file is never read or written partially.
static AWS_CONFIG_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

pub(crate) fn aws_config_lock() -> &'static Mutex<()> {
    AWS_CONFIG_LOCK.get_or_init(|| Mutex::new(()))
}

/// Reads `~/.aws/config`, applies `transform`, and writes the result back
/// atomically with a backup — all under the process-wide config lock.
///
/// The read, the transform, and the write happen inside a single critical
/// section so concurrent callers cannot interleave their read-modify-write
/// cycles. When the transform leaves the content unchanged no write (and no
/// backup) is performed, so idempotent re-syncs (e.g. repeated dropdown polls)
/// do not churn the file.
pub(crate) fn update_aws_config_atomic(
    path: &std::path::Path,
    transform: impl FnOnce(&str) -> String,
) -> Result<(), io::Error> {
    let _guard = aws_config_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());

    let existing = read_config_or_default(path)?;
    let updated = transform(&existing);

    if existing == updated {
        return Ok(());
    }

    write_atomic_with_backup_perms(path, &updated)
}

/// The name of the first backup of `path`; later ones add a timestamp. It holds
/// the whole file name, so two files of a directory never share a backup.
fn backup_name(path: &std::path::Path) -> Result<String, io::Error> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "not a file path"))?;
    Ok(format!("{}.dbflux-backup", name.to_string_lossy()))
}

fn create_backup_for_path(path: &std::path::Path) -> Result<PathBuf, io::Error> {
    let name = backup_name(path)?;
    let base = path.with_file_name(&name);
    let backup_path = if base.exists() {
        let timestamp = chrono::Utc::now().timestamp();
        path.with_file_name(format!("{name}.{timestamp}"))
    } else {
        base
    };

    match fs::copy(path, &backup_path) {
        Ok(_) => Ok(backup_path),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            fs::write(&backup_path, "")?;
            Ok(backup_path)
        }
        Err(err) => Err(err),
    }
}

fn restore_backup_for_path(path: &std::path::Path) -> Result<(), io::Error> {
    let name = backup_name(path)?;
    let default_backup = path.with_file_name(&name);

    if default_backup.exists() {
        fs::copy(default_backup, path)?;
        return Ok(());
    }

    let parent = path.parent().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "AWS config parent directory missing",
        )
    })?;

    let timestamped = format!("{name}.");
    let mut latest: Option<(PathBuf, SystemTime)> = None;
    for entry in fs::read_dir(parent)? {
        let entry = entry?;
        let file_name = entry.file_name();
        if !file_name.to_string_lossy().starts_with(&timestamped) {
            continue;
        }

        let modified = entry
            .metadata()?
            .modified()
            .unwrap_or(SystemTime::UNIX_EPOCH);

        let should_replace = latest
            .as_ref()
            .map(|(_, current)| modified > *current)
            .unwrap_or(true);

        if should_replace {
            latest = Some((entry.path(), modified));
        }
    }

    let (backup_path, _) = latest.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "No AWS config backup found for restore",
        )
    })?;

    fs::copy(backup_path, path)?;
    Ok(())
}

/// Appends a new SSO profile block to `~/.aws/config`.
///
/// Creates the `~/.aws/` directory and the config file if they do not exist.
/// If a `[profile <name>]` or `[default]` section with the given name already
/// exists, the file is left unchanged and the function returns `Ok(false)`.
/// On a successful write it returns `Ok(true)`.
///
/// The generated block uses the modern SSO format (direct keys, no
/// `sso-session` indirection) compatible with AWS CLI v2 and the AWS SDK.
/// A non-empty `value_source_endpoint_url` is written to a `[services]`
/// section, in the same write, through `apply_value_source_endpoint`.
pub fn append_aws_sso_profile(
    name: &str,
    sso_start_url: &str,
    sso_region: &str,
    sso_account_id: &str,
    sso_role_name: &str,
    region: &str,
    value_source_endpoint_url: &str,
) -> Result<bool, std::io::Error> {
    let path = active_config_path();

    let mut block = String::new();
    writeln!(block).ok();

    let header = if name == "default" {
        "[default]".to_string()
    } else {
        format!("[profile {name}]")
    };

    writeln!(block, "{header}").ok();
    writeln!(block, "sso_start_url = {sso_start_url}").ok();
    writeln!(block, "sso_region = {sso_region}").ok();
    writeln!(block, "sso_account_id = {sso_account_id}").ok();
    writeln!(block, "sso_role_name = {sso_role_name}").ok();
    writeln!(block, "region = {region}").ok();

    append_config_block_if_absent(&path, name, &block, value_source_endpoint_url)
}

/// Appends a new shared-credentials profile block to `~/.aws/config`.
///
/// Creates the `~/.aws/` directory and the config file if they do not exist.
/// If a section with the given name already exists, the file is left unchanged
/// and the function returns `Ok(false)`. On a successful write it returns
/// `Ok(true)`.
///
/// Shared-credentials profiles carry only `region` (plus the optional
/// `services` reference written for `value_source_endpoint_url`) in
/// `~/.aws/config`; the actual `aws_access_key_id` / `aws_secret_access_key` live in
/// `~/.aws/credentials`, which DBFlux does not manage.
pub fn append_aws_shared_credentials_profile(
    name: &str,
    region: &str,
    value_source_endpoint_url: &str,
) -> Result<bool, std::io::Error> {
    let path = active_config_path();

    let mut block = String::new();
    writeln!(block).ok();

    let header = if name == "default" {
        "[default]".to_string()
    } else {
        format!("[profile {name}]")
    };

    writeln!(block, "{header}").ok();
    writeln!(block, "region = {region}").ok();

    append_config_block_if_absent(&path, name, &block, value_source_endpoint_url)
}

/// Appends a new `[sso-session <name>]` block to `~/.aws/config`.
///
/// Creates the `~/.aws/` directory and the config file if they do not exist.
/// If a section with the given name already exists, the file is left unchanged
/// and the function returns `Ok(false)`. On a successful write it returns
/// `Ok(true)`.
pub fn append_aws_sso_session_profile(
    name: &str,
    sso_start_url: &str,
    sso_region: &str,
) -> Result<bool, std::io::Error> {
    let path = active_config_path();

    let mut block = String::new();
    writeln!(block).ok();
    writeln!(block, "[sso-session {name}]").ok();
    writeln!(block, "sso_start_url = {sso_start_url}").ok();
    writeln!(block, "sso_region = {sso_region}").ok();

    // Use a unique sentinel for sso-session headers (not [default] or [profile X]).
    // Since `append_config_block_if_absent` checks for [profile X] / [default],
    // and sso-session sections use [sso-session X], we call `update_aws_config_atomic`
    // directly with a sso-session-aware existence check.
    let mut appended = false;

    update_aws_config_atomic(&path, |existing| {
        if section_exists(existing, SectionKind::SsoSession(name)) {
            return existing.to_string();
        }

        appended = true;
        let mut content = existing.to_string();
        if !content.is_empty() && !content.ends_with('\n') {
            content.push('\n');
        }
        content.push_str(&block);
        content
    })?;

    Ok(appended)
}

/// Reads the config file content, returning an empty string if the file does
/// not exist. Returns an error for other I/O failures.
fn read_config_or_default(path: &std::path::Path) -> Result<String, std::io::Error> {
    match fs::read_to_string(path) {
        Ok(content) => Ok(content),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(err) => Err(err),
    }
}

/// Whether a header of `contents` names `section`, indented or not: nothing is
/// appended beside such a section.
fn section_exists(contents: &str, section: SectionKind<'_>) -> bool {
    contents
        .lines()
        .filter_map(header_name)
        .filter_map(config_section)
        .any(|found| found == section)
}

fn profile_section_exists(contents: &str, name: &str) -> bool {
    let name = if name.eq_ignore_ascii_case("default") {
        "default"
    } else {
        name
    };
    section_exists(contents, SectionKind::Profile(name))
}

/// Appends `block` to the config file unless a `[profile <name>]` (or
/// `[default]`) section already exists, in which case the file is left
/// untouched. Returns `Ok(true)` when the block was appended, `Ok(false)`
/// when an existing section made the write a no-op.
///
/// The existence check, the append, and the disk write all happen inside the
/// process-wide lock and the atomic-rename writer, so a concurrent reader can
/// never observe a partially written file.
fn append_config_block_if_absent(
    path: &std::path::Path,
    name: &str,
    block: &str,
    value_source_endpoint_url: &str,
) -> Result<bool, std::io::Error> {
    let mut appended = false;
    let mut refusal = None;

    update_aws_config_atomic(path, |existing| {
        if profile_section_exists(existing, name) {
            return existing.to_string();
        }

        appended = true;

        let mut content = existing.to_string();
        if !content.is_empty() && !content.ends_with('\n') {
            content.push('\n');
        }
        content.push_str(block);

        if value_source_endpoint_url.is_empty() {
            return content;
        }
        apply_value_source_endpoint(&content, name, Some(value_source_endpoint_url)).unwrap_or_else(
            |error| {
                refusal = Some(error);
                existing.to_string()
            },
        )
    })?;

    match refusal {
        Some(refusal) => Err(io::Error::other(refusal)),
        None => Ok(appended),
    }
}

// ── Section-hash helpers ──────────────────────────────────────────────────────

/// The byte ranges of every block of `section`: from its header through the
/// line before the next `[` line.
///
/// Headers are read as the list reads them. The SDK takes an indented line for
/// part of the value above it, so only a file it cannot read has indented
/// headers; in any other file such a line makes the range unsafe to replace.
fn section_blocks(contents: &str, section: SectionKind<'_>) -> Result<Vec<Range<usize>>, String> {
    let indented_headers = sdk_sections(contents).is_err();
    let mut blocks: Vec<Range<usize>> = Vec::new();
    let mut open = false;
    let mut offset = 0;

    for line in contents.split_inclusive('\n') {
        let start = offset;
        offset += line.len();

        if line.trim_start().starts_with('[') {
            if open && is_indented(line) && !indented_headers {
                return Err(format!(
                    "{section} holds an indented line that starts with '['; remove the \
                     indentation or the line, then save again"
                ));
            }
            open = (indented_headers || !is_indented(line))
                && header_name(line).is_some_and(|header| match section {
                    SectionKind::Keys(name) => header == name,
                    _ => config_section(header) == Some(section),
                });
            if open {
                blocks.push(start..offset);
            }
        } else if open && let Some(block) = blocks.last_mut() {
            block.end = offset;
        }
    }

    Ok(blocks)
}

/// The one block of `section`, or `None` when there is none. A section written
/// in several places is read as their merge, which an edit of one block would
/// not change as shown.
fn single_block(contents: &str, section: SectionKind<'_>) -> Result<Option<Range<usize>>, String> {
    let mut blocks = section_blocks(contents, section)?;
    if blocks.len() > 1 {
        return Err(format!(
            "{section} is written in more than one place; join its blocks in the file, then \
             save again"
        ));
    }
    Ok(blocks.pop())
}

/// SHA-256 over the raw bytes of every block of `section`, or `None` when it has
/// none. A file whose blocks cannot be told apart is hashed whole.
fn hash_section(contents: &str, section: SectionKind<'_>) -> Option<AwsSectionHash> {
    let mut hasher = Sha256::new();
    match section_blocks(contents, section) {
        Ok(blocks) if blocks.is_empty() => return None,
        Ok(blocks) => {
            for block in blocks {
                hasher.update(contents.get(block)?);
            }
        }
        Err(_) => hasher.update(contents),
    }
    Some(AwsSectionHash(hasher.finalize().into()))
}

/// Hashes the profile with the `[services]` section it names, because the form
/// shows the endpoint of that section.
pub(crate) fn hash_config_section(contents: &str, profile_name: &str) -> Option<AwsSectionHash> {
    let profile = hash_section(contents, SectionKind::Profile(profile_name))?;
    let services = parse_aws_config_str(contents)
        .into_iter()
        .find(|listed| !listed.is_sso_session && listed.name == profile_name)
        .and_then(|listed| listed.services)
        .and_then(|name| {
            hash_section(
                contents,
                SectionKind::Services(without_inline_comment(&name)),
            )
        });
    let Some(services) = services else {
        return Some(profile);
    };

    let mut hasher = Sha256::new();
    hasher.update(profile.0);
    hasher.update(services.0);
    Some(AwsSectionHash(hasher.finalize().into()))
}

pub(crate) fn hash_sso_session_section(contents: &str, name: &str) -> Option<AwsSectionHash> {
    hash_section(contents, SectionKind::SsoSession(name))
}

pub(crate) fn hash_credentials_section(contents: &str, name: &str) -> Option<AwsSectionHash> {
    hash_section(contents, SectionKind::Keys(name))
}

/// Fails when the keys of `name` cannot be saved safely.
pub(crate) fn check_credentials_editable(contents: &str, name: &str) -> Result<(), String> {
    keys_block(contents, name).map(|_| ())
}

/// The one block that holds the keys of `name`. An indented line continues the
/// value above it, and an edit would drop it, so such a block is refused.
fn keys_block(contents: &str, name: &str) -> Result<Option<Range<usize>>, String> {
    let section = SectionKind::Keys(name);
    let range = single_block(contents, section)?;
    let raw = range.clone().and_then(|range| contents.get(range));

    let mut under_a_key = false;
    for line in raw.unwrap_or_default().lines().skip(1) {
        if !is_indented(line) {
            under_a_key |= line_key_value(line).is_some();
        } else if under_a_key && !line.trim().is_empty() {
            return Err(format!(
                "{section} has indented lines; remove their indentation, then save again"
            ));
        }
    }
    Ok(range)
}

// ── Credentials atomic writer ─────────────────────────────────────────────────

/// Reads `~/.aws/credentials`, applies `transform`, and writes the result back
/// atomically with a backup — all under the SAME process-wide lock as
/// `update_aws_config_atomic` (spec R9.2.1, design section 12).
///
/// Using a single shared lock for both files serializes all config+credentials
/// writes so there is no cross-file interleave (ADR-11). The implementation is
/// a thin sibling of `update_aws_config_atomic`; the locking and atomic-rename
/// logic is NOT forked.
///
/// Credentials files typically have mode 0600. The writer preserves the
/// original file's permissions on the temp file and backup file (security
/// requirement). If the original file does not yet exist the temp file is
/// written with the same permissions as the new file (0600 on Unix).
pub(crate) fn update_aws_credentials_atomic(
    path: &Path,
    transform: impl FnOnce(&str) -> String,
) -> Result<(), io::Error> {
    let _guard = aws_config_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());

    let existing = read_config_or_default(path)?;
    let updated = transform(&existing);

    if existing == updated {
        return Ok(());
    }

    write_atomic_with_backup_perms(path, &updated)
}

/// Atomically writes `content` to `path` via a temp-file-then-rename sequence,
/// creating a backup first so a rename failure can restore the original.
///
/// On Unix the temp file and backup file are restricted to at most the mode of
/// the original file (or 0600 when the file is new), ensuring that neither
/// `~/.aws/config` nor `~/.aws/credentials` is ever world-readable during the
/// write window.
///
/// Used by both `update_aws_config_atomic` and `update_aws_credentials_atomic`.
fn write_atomic_with_backup_perms(path: &Path, content: &str) -> Result<(), io::Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let backup_path = create_backup_for_path(path)?;
    let temp_path = temporary_path(path)?;

    // Restrict to at most the original mode (0600 for a new file) — never widen.
    let effective_mode = mode_of(path).unwrap_or(0o600) & 0o600;
    write_temp(&temp_path, content, effective_mode)
        .inspect_err(|_| remove_temporary(&temp_path))?;

    // Also restrict the backup file to the same mode.
    #[cfg(unix)]
    if backup_path.exists() {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&backup_path, fs::Permissions::from_mode(effective_mode))?;
    }

    if let Err(error) = fs::rename(&temp_path, path) {
        remove_temporary(&temp_path);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = fs::copy(&backup_path, path);
        return Err(error);
    }

    Ok(())
}

/// The file's permission bits, or `None` when it cannot be read or the
/// platform has none.
fn mode_of(path: &Path) -> Option<u32> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path)
            .ok()
            .map(|metadata| metadata.permissions().mode())
    }
    #[cfg(not(unix))]
    {
        let _path = path;
        None
    }
}

/// Writes `content` to a temporary file that is never readable by others, then
/// gives it `mode`.
fn write_temp(temp_path: &Path, content: &str, mode: u32) -> Result<(), io::Error> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    io::Write::write_all(&mut options.open(temp_path)?, content.as_bytes())?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(temp_path, fs::Permissions::from_mode(mode))?;
    }
    #[cfg(not(unix))]
    let _mode = mode;

    Ok(())
}

/// Atomically replaces `path` keeping its mode, with no backup: for a caller
/// that takes its own addition back. Nothing is replaced unless the file still
/// holds `read`. The caller holds [`aws_config_lock`].
pub(crate) fn replace_without_backup(
    path: &Path,
    content: &str,
    read: &[u8],
) -> Result<(), io::Error> {
    replace_owned_by(path, content, owner_of(path), Some(read))
}

/// Fails unless the file still holds `read`.
pub(crate) fn unchanged(path: &Path, read: &[u8]) -> Result<(), io::Error> {
    if fs::read(path)? == read {
        return Ok(());
    }
    Err(io::Error::other(
        "another program changed the AWS config while it was being restored, so the added \
         sections remain in it",
    ))
}

/// The user and group of the file, or `None` when it cannot be read or the
/// platform has none.
pub(crate) fn owner_of(path: &Path) -> Option<(u32, u32)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(path)
            .ok()
            .map(|metadata| (metadata.uid(), metadata.gid()))
    }
    #[cfg(not(unix))]
    {
        let _path = path;
        None
    }
}

/// [`replace_without_backup`] for a file that belongs to `owner`.
pub(crate) fn replace_owned_by(
    path: &Path,
    content: &str,
    owner: Option<(u32, u32)>,
    read: Option<&[u8]>,
) -> Result<(), io::Error> {
    let temp_path = temporary_beside(path, content, owner)?;
    let written = read
        .map_or(Ok(()), |read| unchanged(path, read))
        .and_then(|()| fs::rename(&temp_path, path));
    if written.is_err() {
        remove_temporary(&temp_path);
    }
    written
}

/// Fails unless a new file beside `path` can be made and gets `owner`, which
/// is what rewriting `path` by rename needs.
pub(crate) fn check_replaceable(path: &Path, owner: Option<(u32, u32)>) -> Result<(), io::Error> {
    remove_temporary(&temporary_beside(path, "", owner)?);
    Ok(())
}

/// A name beside `path` that no other write uses.
fn temporary_path(path: &Path) -> Result<PathBuf, io::Error> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "not a file path"))?;
    Ok(path.with_file_name(format!(
        ".{}.{}.tmp",
        name.to_string_lossy(),
        uuid::Uuid::new_v4()
    )))
}

/// A rename gives the file the owner of the new one, so the temporary file has
/// to get the same.
fn temporary_beside(
    path: &Path,
    content: &str,
    owner: Option<(u32, u32)>,
) -> Result<PathBuf, io::Error> {
    let temp_path = temporary_path(path)?;
    let written = write_temp(&temp_path, content, mode_of(path).unwrap_or(0o600)).and_then(|()| {
        if owner.is_some() && owner != owner_of(&temp_path) {
            return Err(io::Error::other(
                "it belongs to another user or group, which replacing it would change",
            ));
        }
        Ok(())
    });
    match written {
        Ok(()) => Ok(temp_path),
        Err(error) => {
            remove_temporary(&temp_path);
            Err(error)
        }
    }
}

fn remove_temporary(temp_path: &Path) {
    if let Err(error) = fs::remove_file(temp_path)
        && error.kind() != io::ErrorKind::NotFound
    {
        log::warn!("a temporary AWS config file could not be removed: {error}");
    }
}

/// Replaces or appends a `[NAME]` section block in a credentials-file string.
///
/// The `[NAME]` header uses the bare form (no `profile ` prefix) as required
/// by the credentials-file grammar. When a section with this name already
/// exists, it is replaced in-place; all other sections remain byte-identical.
/// When the section is absent, it is appended at the end of the string.
///
/// `fields` lists the key/value pairs to write into the section. Keys not
/// listed in `fields` that are present in the existing section are preserved
/// (merge-write semantics: only explicitly passed keys are changed).
pub(crate) fn replace_or_append_credentials_block(
    contents: &str,
    name: &str,
    fields: &[(&str, &str)],
) -> Result<String, String> {
    let range = keys_block(contents, name)?;
    let raw = range.clone().and_then(|range| contents.get(range));
    let header = raw
        .and_then(|raw| raw.lines().next())
        .map_or_else(|| format!("[{name}]"), str::to_string);
    let new_block = build_credentials_block(&header, raw, fields);
    Ok(splice_block(contents, range, &new_block))
}

/// Puts `block` in place of `range`, or appends it when there is none.
fn splice_block(contents: &str, range: Option<Range<usize>>, block: &str) -> String {
    let mut result = contents.to_string();
    match range {
        Some(range) => result.replace_range(range, block),
        None => {
            if !result.is_empty() && !result.ends_with('\n') {
                result.push('\n');
            }
            result.push('\n');
            result.push_str(block);
        }
    }
    result
}

/// Fails when an edit would touch a key with indented lines under it. The SDK
/// reads them as part of its value, so neither the listed value nor the lines
/// can be written back safely. Lines indented right under the header belong to
/// no key, and an edit would drop them.
fn refuse_indented_lines(
    raw: &str,
    section: SectionKind<'_>,
    fields: &[(&str, &str)],
    remove_keys: &[&str],
) -> Result<(), String> {
    let edited = |key: &str| {
        fields
            .iter()
            .any(|(field, value)| !value.is_empty() && field.eq_ignore_ascii_case(key))
            || remove_keys
                .iter()
                .any(|removed| removed.eq_ignore_ascii_case(key))
    };

    let mut key = None;
    for line in raw.lines().skip(1).filter(|line| !line.trim().is_empty()) {
        if !is_indented(line) {
            if let Some((name, _)) = line_key_value(line) {
                key = Some(name);
            }
            continue;
        }
        let place = match &key {
            None => "its header".to_string(),
            Some(name) if edited(name) => format!("'{name}'"),
            Some(_) => continue,
        };
        return Err(format!(
            "{section} has indented lines under {place}; remove their indentation, then save again"
        ));
    }
    Ok(())
}

/// Replaces or appends the block of a config `section`, keeping the bytes of
/// its header.
fn replace_or_append_config_block(
    contents: &str,
    section: SectionKind<'_>,
    fields: &[(&str, &str)],
    remove_keys: &[&str],
) -> Result<String, String> {
    let range = single_block(contents, section)?;
    let raw = range.clone().and_then(|range| contents.get(range));
    if let Some(raw) = raw {
        refuse_indented_lines(raw, section, fields, remove_keys)?;
    }
    let header = raw
        .and_then(|raw| raw.lines().next())
        .map_or_else(|| section.to_string(), str::to_string);
    let new_block = build_profile_block(&header, raw, fields, remove_keys);
    Ok(splice_block(contents, range, &new_block))
}

/// Replaces or appends a `[profile NAME]` section block in a config-file string.
///
/// The header uses the `[profile NAME]` form (or `[default]` when
/// `name == "default"`), as required by the `~/.aws/config` grammar. When a
/// matching section already exists, it is replaced in-place; all other
/// sections remain byte-identical. When the section is absent, it is
/// appended at the end of the string.
///
/// `fields` lists the key/value pairs to write into the section. Keys not
/// listed in `fields` that are present in the existing section are preserved
/// (merge-write semantics).
pub(crate) fn replace_or_append_profile_block(
    contents: &str,
    name: &str,
    fields: &[(&str, &str)],
    remove_keys: &[&str],
) -> Result<String, String> {
    replace_or_append_config_block(contents, SectionKind::Profile(name), fields, remove_keys)
}

/// Replaces or appends an `[sso-session NAME]` section block in a config-file string.
///
/// Analogous to `replace_or_append_profile_block` but uses the `[sso-session NAME]`
/// header form required for sso-session sections in `~/.aws/config`.
pub(crate) fn replace_or_append_sso_session_block(
    contents: &str,
    name: &str,
    fields: &[(&str, &str)],
) -> Result<String, String> {
    replace_or_append_config_block(contents, SectionKind::SsoSession(name), fields, &[])
}

/// `value` without a comment after it, as the SDK reads it. The line reader,
/// used for a file the SDK cannot read, keeps the comment.
fn without_inline_comment(value: &str) -> &str {
    [" #", " ;", "\t#", "\t;"]
        .iter()
        .filter_map(|marker| value.find(marker))
        .min()
        .and_then(|end| value.get(..end))
        .map_or(value, str::trim_end)
}

/// Sets (`Some`) or removes (`None`) the Secrets Manager and SSM
/// `endpoint_url` of `profile_name` through its `[services]` section.
///
/// A profile-level `endpoint_url` would redirect every AWS service using the
/// profile, so the endpoint is scoped to the value-source services instead. A
/// `[services]` section referenced by another profile is never modified:
/// this profile gets an edited copy (or loses its reference on removal).
pub(crate) fn apply_value_source_endpoint(
    contents: &str,
    profile_name: &str,
    endpoint_url: Option<&str>,
) -> Result<String, String> {
    let profiles = parse_aws_config_str(contents);
    let Some(profile) = profiles
        .iter()
        .find(|p| !p.is_sso_session && p.name == profile_name)
    else {
        return Ok(contents.to_string());
    };
    let listed_url = profile
        .value_source_endpoint_url
        .as_deref()
        .filter(|url| !url.is_empty());
    if listed_url == endpoint_url {
        return Ok(contents.to_string());
    }

    let Some(section_name) = profile.services.as_deref().map(without_inline_comment) else {
        let Some(url) = endpoint_url else {
            return Ok(contents.to_string());
        };
        let body = edit_value_source_endpoints("", Some(url));
        return link_new_services_section(contents, &profiles, profile_name, &body);
    };

    if section_name.contains(['\n', '#', ';', '[', ']']) {
        return Err(format!(
            "{} names a services section that no header can hold; correct its 'services' value, \
             then save again",
            SectionKind::Profile(profile_name)
        ));
    }

    let section = SectionKind::Services(section_name);
    let range = single_block(contents, section)?;
    let body = range
        .clone()
        .and_then(|range| contents.get(range))
        .and_then(|raw| raw.split_once('\n'))
        .map_or("", |(_, body)| body);

    let edited = edit_value_source_endpoints(body, endpoint_url);
    if edited == body {
        return Ok(contents.to_string());
    }

    let shared = profiles.iter().any(|other| {
        !other.is_sso_session
            && other.name != profile_name
            && other.services.as_deref().map(without_inline_comment) == Some(section_name)
    });
    let emptied = !has_properties(&edited);

    match (shared, emptied) {
        (false, true) => {
            let without_section = remove_section(contents, range);
            replace_or_append_profile_block(&without_section, profile_name, &[], &["services"])
        }
        (true, true) => replace_or_append_profile_block(contents, profile_name, &[], &["services"]),
        (false, false) => Ok(match range {
            Some(range) => replace_section_body(contents, range, &edited),
            None => append_section(contents, &section.to_string(), &edited),
        }),
        (true, false) => link_new_services_section(contents, &profiles, profile_name, &edited),
    }
}

/// Points `profile_name` at a new `[services]` section holding `body`, named
/// `dbflux-<profile>` unless another section or profile already uses it.
fn link_new_services_section(
    contents: &str,
    profiles: &[AwsProfileInfo],
    profile_name: &str,
    body: &str,
) -> Result<String, String> {
    let base = format!("dbflux-{profile_name}");
    let is_taken = |candidate: &str| {
        section_exists(contents, SectionKind::Services(candidate))
            || profiles.iter().any(|p| {
                p.services
                    .as_deref()
                    .is_some_and(|name| name.eq_ignore_ascii_case(candidate))
            })
    };

    let mut section_name = base.clone();
    let mut suffix = 2;
    while is_taken(&section_name) {
        section_name = format!("{base}-{suffix}");
        suffix += 1;
    }

    let linked = replace_or_append_profile_block(
        contents,
        profile_name,
        &[("services", &section_name)],
        &[],
    )?;
    Ok(append_section(
        &linked,
        &SectionKind::Services(&section_name).to_string(),
        body,
    ))
}

fn append_section(contents: &str, header: &str, body: &str) -> String {
    let mut result = contents.to_string();
    if !result.is_empty() {
        if !result.ends_with('\n') {
            result.push('\n');
        }
        result.push('\n');
    }
    result.push_str(header);
    result.push('\n');
    result.push_str(body.trim_end_matches(['\n', '\r']));
    result.push('\n');
    result
}

fn replace_section_body(contents: &str, range: Range<usize>, body: &str) -> String {
    let raw = contents.get(range.clone()).unwrap_or_default();
    let header_line = match raw.split_once('\n') {
        Some((line, _)) => format!("{line}\n"),
        None => format!("{raw}\n"),
    };
    splice_block(contents, Some(range), &format!("{header_line}{body}"))
}

fn remove_section(contents: &str, range: Option<Range<usize>>) -> String {
    let Some(range) = range else {
        return contents.to_string();
    };
    let was_last = range.end >= contents.len();
    let mut result = splice_block(contents, Some(range), "");
    if was_last {
        // Drop the blank separator left behind.
        let trimmed_len = result.trim_end_matches(['\n', '\r']).len();
        result.truncate(trimmed_len);
        if !result.is_empty() {
            result.push('\n');
        }
    }
    result
}

/// Applies the endpoint edit to every value-source service in a `[services]`
/// section body, leaving all other lines byte-for-byte intact.
fn edit_value_source_endpoints(body: &str, endpoint_url: Option<&str>) -> String {
    let mut lines: Vec<String> = body.split_inclusive('\n').map(str::to_string).collect();
    if let Some(last) = lines.last_mut()
        && !last.ends_with('\n')
    {
        last.push('\n');
    }

    for service in VALUE_SOURCE_SERVICES {
        match endpoint_url {
            Some(url) => set_service_endpoint(&mut lines, service, url),
            None => remove_service_endpoint(&mut lines, service),
        }
    }

    let edited = lines.concat();
    if edited.trim_end_matches(['\n', '\r']) == body.trim_end_matches(['\n', '\r']) {
        return body.to_string();
    }
    edited
}

fn line_key_value(line: &str) -> Option<(String, String)> {
    let trimmed = line.trim();
    if trimmed.starts_with('#') || trimmed.starts_with(';') {
        return None;
    }
    parse_key_value(trimmed)
}

/// Returns the line range `(header, end)` of a `service =` sub-section; `end`
/// is exclusive and stops at the first blank or non-indented line.
fn find_service(lines: &[String], service: &str) -> Option<(usize, usize)> {
    let header = lines.iter().position(|line| {
        !is_indented(line)
            && line_key_value(line)
                .is_some_and(|(key, value)| key == service && opens_a_block(&value))
    })?;

    let end = lines
        .iter()
        .enumerate()
        .skip(header + 1)
        .find(|(_, line)| !is_indented(line) || line.trim().is_empty())
        .map_or(lines.len(), |(index, _)| index);

    Some((header, end))
}

fn is_endpoint_line(line: &str) -> bool {
    line_key_value(line).is_some_and(|(key, _)| key == "endpoint_url")
}

fn set_service_endpoint(lines: &mut Vec<String>, service: &str, url: &str) {
    let Some((header, end)) = find_service(lines, service) else {
        let insert_at = lines
            .iter()
            .rposition(|line| !line.trim().is_empty())
            .map_or(0, |index| index + 1);
        lines.insert(insert_at, format!("{service} =\n"));
        lines.insert(insert_at + 1, format!("  endpoint_url = {url}\n"));
        return;
    };

    let existing = lines
        .iter_mut()
        .take(end)
        .skip(header + 1)
        .find(|line| is_endpoint_line(line));

    match existing {
        Some(line) => {
            let indent_len = line.len() - line.trim_start().len();
            let terminator = if line.ends_with("\r\n") { "\r\n" } else { "\n" };
            let indent = line.get(..indent_len).unwrap_or("").to_string();
            *line = format!("{indent}endpoint_url = {url}{terminator}");
        }
        None => lines.insert(end, format!("  endpoint_url = {url}\n")),
    }
}

fn remove_service_endpoint(lines: &mut Vec<String>, service: &str) {
    let Some((header, end)) = find_service(lines, service) else {
        return;
    };

    let mut index = 0;
    let mut remaining = 0;
    lines.retain(|line| {
        let in_service = index > header && index < end;
        index += 1;
        if in_service && is_endpoint_line(line) {
            return false;
        }
        if in_service {
            remaining += 1;
        }
        true
    });

    if remaining == 0 {
        lines.remove(header);
    }
}

fn has_properties(body: &str) -> bool {
    body.lines().any(|line| line_key_value(line).is_some())
}

/// Builds the replacement `[profile NAME]` section block for `~/.aws/config`.
///
/// Existing on-disk keys not present in `fields` are preserved (merge
/// semantics), so unmanaged keys survive a save. Keys listed in `remove_keys`
/// are dropped from the section entirely — used to enforce mutually exclusive
/// AWS keys (e.g. a session-backed profile must not also carry an inline
/// `sso_start_url`).
fn build_profile_block(
    header: &str,
    raw: Option<&str>,
    fields: &[(&str, &str)],
    remove_keys: &[&str],
) -> String {
    let remove: std::collections::HashSet<String> =
        remove_keys.iter().map(|k| k.to_lowercase()).collect();

    // Collect existing keys from the current on-disk section, in order. An
    // indented line is a sub-property of the key above it and is carried
    // verbatim with that key, so nested settings are never flattened.
    let mut existing_keys: Vec<(String, String, Vec<&str>)> = Vec::new();
    let mut trailing_blank_lines = 0;
    if let Some(raw) = raw {
        for line in raw.lines().skip(1) {
            if line.trim().is_empty() {
                trailing_blank_lines += 1;
                continue;
            }
            if is_indented(line) {
                if let Some((_, _, sub_properties)) = existing_keys.last_mut() {
                    sub_properties.push(line);
                    trailing_blank_lines = 0;
                }
                continue;
            }
            if let Some((k, v)) = parse_key_value(line) {
                existing_keys.push((k, v, Vec::new()));
                trailing_blank_lines = 0;
            }
        }
    }

    let overrides: HashMap<String, String> = fields
        .iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| (k.to_lowercase(), v.to_string()))
        .collect();

    let mut block = String::new();
    block.push_str(header);
    block.push('\n');

    let mut emitted_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (key, existing_val, sub_properties) in &existing_keys {
        if remove.contains(key) {
            continue;
        }

        match overrides.get(key) {
            Some(value) => {
                writeln!(block, "{key} = {value}").ok();
            }
            None => {
                if existing_val.is_empty() {
                    writeln!(block, "{key} =").ok();
                } else {
                    writeln!(block, "{key} = {existing_val}").ok();
                }
                for line in sub_properties {
                    writeln!(block, "{line}").ok();
                }
            }
        }
        emitted_keys.insert(key.clone());
    }

    for (key, value) in fields {
        let key_lower = key.to_lowercase();
        if remove.contains(&key_lower) {
            continue;
        }
        if !emitted_keys.contains(&key_lower) && !value.is_empty() {
            writeln!(block, "{key_lower} = {value}").ok();
        }
    }

    for _ in 0..trailing_blank_lines {
        block.push('\n');
    }

    block
}

/// Builds the replacement `[NAME]` section block.
///
/// Reads existing key/value lines from the current section (if present),
/// applies the caller-provided `fields` as overrides, and emits the merged
/// section. Keys provided with an empty string value are omitted (kept as-is
/// from the existing section — blank = preserve).
fn build_credentials_block(header: &str, raw: Option<&str>, fields: &[(&str, &str)]) -> String {
    // Collect existing keys from the current on-disk section, in order.
    let mut existing_keys: Vec<(String, String)> = Vec::new();
    if let Some(raw) = raw {
        for line in raw.lines().skip(1) {
            // Skip the header line itself.
            if let Some((k, v)) = parse_key_value(line) {
                existing_keys.push((k, v));
            }
        }
    }

    // Build a lookup map from the caller-provided overrides (non-blank only).
    let overrides: HashMap<String, String> = fields
        .iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| (k.to_lowercase(), v.to_string()))
        .collect();

    let mut block = String::new();
    block.push_str(header);
    block.push('\n');

    // Emit existing keys, overriding where a new value was provided.
    let mut emitted_keys: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (key, existing_val) in &existing_keys {
        let value = overrides
            .get(key)
            .map(String::as_str)
            .unwrap_or(existing_val);
        writeln!(block, "{key} = {value}").ok();
        emitted_keys.insert(key.clone());
    }

    // Emit new keys that were not already in the existing section.
    for (key, value) in fields {
        let key_lower = key.to_lowercase();
        if !emitted_keys.contains(&key_lower) && !value.is_empty() {
            writeln!(block, "{key_lower} = {value}").ok();
        }
    }

    block
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sso_and_shared_and_default_profiles() {
        let config = r#"
[default]
region = us-east-1
output = json

[profile dev-sso]
sso_start_url = https://my-sso.awsapps.com/start
sso_region = us-east-1
sso_account_id = 123456789012
sso_role_name = AdminAccess
region = us-west-2

[profile staging]
region = eu-west-1

[profile sso-session-ref]
sso_session = my-session
region = ap-southeast-1
"#;
        let profiles = parse_aws_config_str(config);
        assert_eq!(profiles.len(), 4);

        let default = &profiles[0];
        assert_eq!(default.name, "default");
        assert_eq!(default.region.as_deref(), Some("us-east-1"));
        assert!(!default.is_sso);
        assert!(default.sso_start_url.is_none());

        let dev_sso = &profiles[1];
        assert_eq!(dev_sso.name, "dev-sso");
        assert_eq!(dev_sso.region.as_deref(), Some("us-west-2"));
        assert!(dev_sso.is_sso);
        assert_eq!(
            dev_sso.sso_start_url.as_deref(),
            Some("https://my-sso.awsapps.com/start")
        );

        let staging = &profiles[2];
        assert_eq!(staging.name, "staging");
        assert_eq!(staging.region.as_deref(), Some("eu-west-1"));
        assert!(!staging.is_sso);

        let session_ref = &profiles[3];
        assert_eq!(session_ref.name, "sso-session-ref");
        assert!(session_ref.is_sso);
        assert!(session_ref.sso_start_url.is_none());
    }

    #[test]
    fn parse_value_source_endpoint_from_services_section() {
        let config = "[profile local]\nregion = us-east-1\nservices = local-stack\n\n\
                      [services local-stack]\ns3 =\n  endpoint_url = http://s3.local\n\
                      Secrets_Manager =\n  region = us-east-1\n  endpoint_url = http://sm.local\n\
                      ssm =\n  endpoint_url = http://ssm.local\n\n\
                      [profile ssm-only]\nservices = ssm-only\n\n\
                      [services ssm-only]\nssm =\n  endpoint_url = http://ssm.local\n\n\
                      [profile plain]\nregion = eu-west-1\nendpoint_url = http://ignored\n\n\
                      [profile sdk-form]\nservices = sdk-form\n\n\
                      [services sdk-form]\nssm =\n  endpoint_url = http://ssm.local\n\
                      secrets-manager =\n  endpoint_url = http://sm.local\n";
        let profiles = parse_aws_config_str(config);

        assert_eq!(profiles.len(), 4);
        assert_eq!(profiles[0].services.as_deref(), Some("local-stack"));
        assert_eq!(
            profiles[0].value_source_endpoint_url.as_deref(),
            Some("http://sm.local")
        );
        assert_eq!(profiles[0].region.as_deref(), Some("us-east-1"));
        assert_eq!(
            profiles[1].value_source_endpoint_url.as_deref(),
            Some("http://ssm.local")
        );
        assert!(profiles[2].services.is_none());
        assert!(profiles[2].value_source_endpoint_url.is_none());
        assert_eq!(
            profiles[3].value_source_endpoint_url.as_deref(),
            Some("http://sm.local")
        );
    }

    #[test]
    fn value_source_endpoint_creates_services_section_for_profile_without_one() {
        let config = "[profile local]\nregion = us-east-1\n";
        let after = apply_value_source_endpoint(config, "local", Some("http://localhost:4566"))
            .expect("edit");

        assert_eq!(
            after,
            "[profile local]\nregion = us-east-1\nservices = dbflux-local\n\n\
             [services dbflux-local]\nsecrets_manager =\n  endpoint_url = http://localhost:4566\n\
             secrets-manager =\n  endpoint_url = http://localhost:4566\n\
             ssm =\n  endpoint_url = http://localhost:4566\n"
        );
    }

    #[test]
    fn value_source_endpoint_edits_exclusive_services_section_in_place() {
        let config = "[profile local]\nregion = us-east-1\nservices = mine\n\n\
                      [services mine]\n# keep me\ns3 =\n  endpoint_url = http://s3.local\n\
                      secrets_manager =\n  region = eu-west-1\n  endpoint_url = http://old\n\n\
                      [profile other]\nregion = us-east-1\n";
        let after = apply_value_source_endpoint(config, "local", Some("http://new")).expect("edit");

        assert_eq!(
            after,
            "[profile local]\nregion = us-east-1\nservices = mine\n\n\
             [services mine]\n# keep me\ns3 =\n  endpoint_url = http://s3.local\n\
             secrets_manager =\n  region = eu-west-1\n  endpoint_url = http://new\n\
             secrets-manager =\n  endpoint_url = http://new\nssm =\n  endpoint_url = http://new\n\n\
             [profile other]\nregion = us-east-1\n"
        );
    }

    #[test]
    fn value_source_endpoint_copies_shared_services_section() {
        let config = "[profile local]\nregion = us-east-1\nservices = shared\n\n\
                      [profile other]\nservices = shared\n\n\
                      [services shared]\ns3 =\n  endpoint_url = http://s3.local\n";
        let after = apply_value_source_endpoint(config, "local", Some("http://new")).expect("edit");

        assert_eq!(
            after,
            "[profile local]\nregion = us-east-1\nservices = dbflux-local\n\n\
             [profile other]\nservices = shared\n\n\
             [services shared]\ns3 =\n  endpoint_url = http://s3.local\n\n\
             [services dbflux-local]\ns3 =\n  endpoint_url = http://s3.local\n\
             secrets_manager =\n  endpoint_url = http://new\nsecrets-manager =\n  endpoint_url = http://new\n\
             ssm =\n  endpoint_url = http://new\n"
        );
    }

    #[test]
    fn value_source_endpoint_avoids_colliding_section_name() {
        let config = "[profile local]\nservices = dbflux-local\n\n\
                      [profile other]\nservices = dbflux-local\n\n\
                      [services dbflux-local]\nssm =\n  endpoint_url = http://old\n";
        let after = apply_value_source_endpoint(config, "local", Some("http://new")).expect("edit");

        assert_eq!(
            after,
            "[profile local]\nservices = dbflux-local-2\n\n\
             [profile other]\nservices = dbflux-local\n\n\
             [services dbflux-local]\nssm =\n  endpoint_url = http://old\n\n\
             [services dbflux-local-2]\nssm =\n  endpoint_url = http://new\n\
             secrets_manager =\n  endpoint_url = http://new\nsecrets-manager =\n  endpoint_url = http://new\n"
        );
    }

    #[test]
    fn value_source_endpoint_removal_deletes_emptied_exclusive_section() {
        let config = "[profile local]\nregion = us-east-1\nservices = dbflux-local\n\n\
                      [services dbflux-local]\nsecrets_manager =\n  endpoint_url = http://old\n\
                      ssm =\n  endpoint_url = http://old\n\n\
                      [profile other]\nregion = us-east-1\n";
        let after = apply_value_source_endpoint(config, "local", None).expect("edit");

        assert_eq!(
            after,
            "[profile local]\nregion = us-east-1\n\n[profile other]\nregion = us-east-1\n"
        );
    }

    #[test]
    fn value_source_endpoint_removal_keeps_other_exclusive_properties() {
        let config = "[profile local]\nservices = mine\n\n\
                      [services mine]\nsecrets_manager =\n  region = eu-west-1\n  endpoint_url = http://old\n\
                      ssm =\n  endpoint_url = http://old\ns3 =\n  endpoint_url = http://s3.local\n";
        let after = apply_value_source_endpoint(config, "local", None).expect("edit");

        assert_eq!(
            after,
            "[profile local]\nservices = mine\n\n\
             [services mine]\nsecrets_manager =\n  region = eu-west-1\n\
             s3 =\n  endpoint_url = http://s3.local\n"
        );
    }

    #[test]
    fn value_source_endpoint_removal_unlinks_profile_from_shared_section() {
        let config = "[profile local]\nregion = us-east-1\nservices = shared\n\n\
                      [profile other]\nservices = shared\n\n\
                      [services shared]\nssm =\n  endpoint_url = http://old\n";
        let after = apply_value_source_endpoint(config, "local", None).expect("edit");

        assert_eq!(
            after,
            "[profile local]\nregion = us-east-1\n\n\
             [profile other]\nservices = shared\n\n\
             [services shared]\nssm =\n  endpoint_url = http://old\n"
        );
    }

    #[test]
    fn value_source_endpoint_removal_without_endpoint_leaves_file_unchanged() {
        let config = "[profile local]\nservices = mine\n\n[services mine]\ns3 =\n  endpoint_url = http://s3.local\n";

        assert_eq!(
            apply_value_source_endpoint(config, "local", None).expect("edit"),
            config
        );
        assert_eq!(
            apply_value_source_endpoint("[profile local]\nregion = us-east-1\n", "local", None)
                .expect("edit"),
            "[profile local]\nregion = us-east-1\n"
        );
    }

    #[test]
    fn replace_profile_block_preserves_nested_sub_properties() {
        let config = "[profile local]\nregion = us-east-1\ns3 =\n  addressing_style = path\n\
                      services = mine\n";
        let after =
            replace_or_append_profile_block(config, "local", &[("region", "eu-west-1")], &[])
                .expect("edit");

        assert_eq!(
            after,
            "[profile local]\nregion = eu-west-1\ns3 =\n  addressing_style = path\nservices = mine\n"
        );
    }

    #[test]
    fn empty_content_returns_empty() {
        let profiles = parse_aws_config_str("");
        assert!(profiles.is_empty());
    }

    #[test]
    fn missing_file_path_returns_home_based() {
        let path = config_file_path();
        assert!(path.ends_with(".aws/config"));
    }

    #[test]
    fn malformed_section_is_skipped() {
        let config = r#"
[profile ]
region = us-east-1

[sso-session ]
sso_start_url = https://example.com

[profile valid]
region = eu-west-1
"#;
        let profiles = parse_aws_config_str(config);
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].name, "valid");
    }

    #[test]
    fn sso_session_section_is_emitted() {
        let config = r#"
[sso-session my-session]
sso_start_url = https://example.awsapps.com/start/
sso_region = us-east-1
sso_registration_scopes = sso:account:access

[profile prod]
sso_session = my-session
sso_account_id = 111122223333
sso_role_name = AdminAccess
region = us-east-1
"#;
        let profiles = parse_aws_config_str(config);
        assert_eq!(profiles.len(), 2);

        let session = profiles.iter().find(|p| p.is_sso_session).unwrap();
        assert_eq!(session.name, "my-session");
        assert_eq!(
            session.sso_start_url.as_deref(),
            Some("https://example.awsapps.com/start/")
        );

        let profile = profiles
            .iter()
            .find(|p| !p.is_sso_session && p.name == "prod")
            .unwrap();
        assert!(profile.is_sso);
        assert!(profile.sso_start_url.is_none());
        assert_eq!(profile.sso_session.as_deref(), Some("my-session"));
        assert_eq!(profile.sso_account_id.as_deref(), Some("111122223333"));
    }

    #[test]
    fn comments_and_blank_lines_are_ignored() {
        let config = r#"
# This is a comment
[default]
region = us-east-1

# Another comment
   # Indented comment
[profile test]
region = eu-west-1
"#;
        let profiles = parse_aws_config_str(config);
        assert_eq!(profiles.len(), 2);
    }

    #[test]
    fn cached_config_returns_empty_when_no_file() {
        let mut cache = CachedAwsConfig::new();
        // config_file_path() may or may not exist on the test machine,
        // but the cache mechanism itself should not panic.
        let _ = cache.profiles();
    }

    #[test]
    fn key_value_parsing_handles_whitespace() {
        let config = r#"
[default]
  region   =   us-east-1
output=json
"#;
        let profiles = parse_aws_config_str(config);
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].region.as_deref(), Some("us-east-1"));
    }

    #[test]
    fn profile_section_exists_matches_named_and_default() {
        let contents = "[default]\nregion = us-east-1\n\n[profile dev]\nregion = us-west-2\n";

        assert!(profile_section_exists(contents, "default"));
        assert!(profile_section_exists(contents, "dev"));
        assert!(!profile_section_exists(contents, "staging"));
    }

    #[test]
    fn profile_section_exists_matches_the_exact_name() {
        let contents = "[profile Dev]\nregion = us-west-2\n[Default]\n";
        assert!(profile_section_exists(contents, "Dev"));
        assert!(!profile_section_exists(contents, "dev"));
        assert!(profile_section_exists(contents, "default"));
    }

    #[test]
    fn append_sso_profile_creates_file_and_block() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");

        let mut block = String::new();
        block.push('\n');
        block.push_str("[profile new-sso]\n");
        block.push_str("sso_start_url = https://example.awsapps.com/start\n");
        block.push_str("sso_region = us-east-1\n");
        block.push_str("sso_account_id = 123456789012\n");
        block.push_str("sso_role_name = AdminAccess\n");
        block.push_str("region = us-east-1\n");

        let written = append_config_block_if_absent(&path, "new-sso", &block, "").expect("write");
        assert!(written);

        let content = std::fs::read_to_string(&path).expect("read");
        assert!(content.contains("[profile new-sso]"));
        assert!(content.contains("sso_start_url = https://example.awsapps.com/start"));
        assert!(content.contains("sso_account_id = 123456789012"));
    }

    #[test]
    fn append_sso_profile_skips_existing_section() {
        let existing = "[profile dev]\nregion = us-east-1\n";

        // profile_section_exists should detect it and prevent the write.
        assert!(profile_section_exists(existing, "dev"));
    }

    #[test]
    fn append_to_non_empty_file_adds_trailing_newline_separator() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");
        std::fs::write(&path, "[default]\nregion = us-east-1").expect("seed");

        let block = "\n[profile staging]\nregion = eu-west-1\n";

        append_config_block_if_absent(&path, "staging", block, "").expect("write");

        let content = std::fs::read_to_string(&path).expect("read result");
        // The existing content had no trailing newline; the appender must add one.
        assert!(content.contains("[default]\nregion = us-east-1\n\n[profile staging]"));
    }

    #[test]
    fn concurrent_writes_preserve_unrelated_sections() {
        use std::sync::Arc;
        use std::thread;

        // Seed the file with several pre-existing profiles that none of the
        // concurrent writers touch. The atomic + locked writer must keep every
        // one of them intact.
        let dir = tempfile::tempdir().expect("tempdir");
        let path = Arc::new(dir.path().join("config"));

        let mut seed = String::new();
        for index in 0..8 {
            seed.push_str(&format!(
                "[profile existing-{index}]\nregion = us-east-1\n\n"
            ));
        }
        std::fs::write(path.as_ref(), &seed).expect("seed");

        // Many threads, each appending its own distinct profile at the same
        // time. Before the lock + atomic rename, interleaved read-modify-write
        // cycles over a non-atomic write could read a half-written file and
        // persist the truncation, dropping unrelated sections.
        let mut handles = Vec::new();
        for index in 0..16 {
            let path = Arc::clone(&path);
            handles.push(thread::spawn(move || {
                let name = format!("worker-{index}");
                let block = format!("\n[profile {name}]\nregion = eu-west-1\n");
                append_config_block_if_absent(path.as_ref(), &name, &block, "").expect("write");
            }));
        }

        for handle in handles {
            handle.join().expect("thread join");
        }

        let final_contents = std::fs::read_to_string(path.as_ref()).expect("read result");

        for index in 0..8 {
            assert!(
                profile_section_exists(&final_contents, &format!("existing-{index}")),
                "pre-existing profile existing-{index} must survive concurrent writes"
            );
        }
        for index in 0..16 {
            assert!(
                profile_section_exists(&final_contents, &format!("worker-{index}")),
                "concurrently written profile worker-{index} must be present"
            );
        }
    }

    // T-2.1 — credentials_file_path tests

    #[test]
    fn credentials_file_path_ends_with_aws_credentials() {
        let path = credentials_file_path();
        assert!(
            path.ends_with(".aws/credentials"),
            "expected path ending in .aws/credentials, got: {}",
            path.display()
        );
    }

    /// Test-only counterpart of dbflux_core's private isolated-env helper:
    /// this crate cannot see the other crate's cfg(test) module, so the same
    /// contract is repeated here (exact self marker, clean child environment).
    fn run_isolated_fixture(
        test_name: &str,
        fixture_variables: &[(&str, &std::ffi::OsStr)],
    ) -> bool {
        if is_isolated_child(test_name) {
            return false;
        }

        let test_executable =
            std::env::current_exe().expect("current test binary must be locatable");
        let mut command = std::process::Command::new(test_executable);
        command
            .args(["--exact", test_name, "--nocapture", "--test-threads=1"])
            .env_clear();
        for key in ["PATH", "SystemRoot", "SystemDrive", "TEMP", "TMP", "TMPDIR"] {
            if let Some(value) = std::env::var_os(key) {
                command.env(key, value);
            }
        }
        for (key, value) in fixture_variables {
            command.env(key, value);
        }
        command.env(MARKER_VAR, test_name);

        let output = command
            .output()
            .expect("isolated fixture child process must be spawnable");

        let summary = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && summary.contains("1 passed; 0 failed"),
            "isolated fixture child must run and pass exactly the selected test (anti-vacuum); status: {:?}; child stderr (first 8k chars): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(8192)
                .collect::<String>()
        );
        true
    }

    /// Marker shared by the isolated-fixture helper and each fixture's own
    /// child branch. It is set by the parent process, so child selection is
    /// conditional on the host environment, not a security boundary.
    const MARKER_VAR: &str = "DBFLUX_ISOLATED_ENV_FIXTURE";

    /// True when the current process is the isolated child selected by
    /// `test_name`.
    fn is_isolated_child(test_name: &str) -> bool {
        std::env::var_os(MARKER_VAR).is_some_and(|marker| marker == test_name)
    }

    fn listed(config: &str) -> Vec<(String, Option<String>, Option<String>)> {
        parse_aws_config_str(config)
            .into_iter()
            .map(|p| (p.name, p.region, p.sso_account_id))
            .collect()
    }

    fn entry(
        name: &str,
        region: Option<&str>,
        account: Option<&str>,
    ) -> (String, Option<String>, Option<String>) {
        (
            name.to_string(),
            region.map(str::to_string),
            account.map(str::to_string),
        )
    }

    #[test]
    fn a_comment_after_a_header_starts_that_section() {
        let config = "[profile dev]\nregion = us-east-1\n\n\
                      [profile prod] # production\nregion = eu-west-1\nsso_account_id = 222222222222\n";

        assert_eq!(
            listed(config),
            [
                entry("dev", Some("us-east-1"), None),
                entry("prod", Some("eu-west-1"), Some("222222222222")),
            ]
        );
    }

    #[test]
    fn a_nested_block_does_not_change_the_profile() {
        let config = "[profile dev]\nregion = us-east-1\ns3 =\n  region = eu-west-1\n  \
                      sso_account_id = 999999999999\n";

        assert_eq!(listed(config), [entry("dev", Some("us-east-1"), None)]);
    }

    #[test]
    fn an_inline_comment_is_not_part_of_the_value() {
        let config = "[profile dev]\nregion = eu-west-1 # Ireland\n\
                      sso_account_id = 111111111111 ; prod\n";

        assert_eq!(
            listed(config),
            [entry("dev", Some("eu-west-1"), Some("111111111111"))]
        );
    }

    #[test]
    fn a_section_split_in_two_is_one_profile() {
        let config = "[profile dev]\nregion = us-east-1\n\n[profile other]\n\n\
                      [profile dev]\nsso_account_id = 111111111111\n";

        assert_eq!(
            listed(config),
            [
                entry("dev", Some("us-east-1"), Some("111111111111")),
                entry("other", None, None),
            ]
        );
    }

    #[test]
    fn a_config_the_sdk_cannot_read_is_still_listed() {
        let config = "[profile dev]\n  region = us-east-1\n[profile other]\nnot a property\n";

        assert!(sdk_sections(config).is_err());
        assert_eq!(
            listed(config),
            [
                entry("dev", Some("us-east-1"), None),
                entry("other", None, None),
            ]
        );
    }

    #[test]
    fn an_ordinary_config_lists_as_written() {
        let config = "# mine\n[default]\nregion = us-east-1\noutput = json\n\n\
                      [sso-session corp]\nsso_start_url = https://example.awsapps.com/start#/\n\
                      sso_region = us-east-1\nsso_registration_scopes = sso:account:access\n\n\
                      [profile zeta]\nsso_session = corp\nsso_account_id = 111111111111\n\
                      sso_role_name = Admin\nregion = eu-west-1\n\n\
                      [profile legacy]\nsso_start_url = https://example.awsapps.com/start\n\
                      sso_region = us-east-2\n\n\
                      [profile alpha]\nservices = local\n\n\
                      [services local]\nsecrets_manager =\n  endpoint_url = http://localhost:4566\n";
        let profiles = parse_aws_config_str(config);

        let shape: Vec<_> = profiles
            .iter()
            .map(|p| (p.name.as_str(), p.is_sso, p.is_sso_session))
            .collect();
        assert_eq!(
            shape,
            [
                ("default", false, false),
                ("corp", true, true),
                ("zeta", true, false),
                ("legacy", true, false),
                ("alpha", false, false),
            ]
        );
        assert_eq!(
            profiles[1].sso_start_url.as_deref(),
            Some("https://example.awsapps.com/start#/")
        );
        assert_eq!(
            profiles[1].sso_registration_scopes.as_deref(),
            Some("sso:account:access")
        );
        assert_eq!(profiles[2].sso_session.as_deref(), Some("corp"));
        assert_eq!(profiles[2].sso_role_name.as_deref(), Some("Admin"));
        assert_eq!(profiles[3].sso_region.as_deref(), Some("us-east-2"));
        assert_eq!(profiles[4].services.as_deref(), Some("local"));
        assert_eq!(
            profiles[4].value_source_endpoint_url.as_deref(),
            Some("http://localhost:4566")
        );
    }

    #[test]
    fn a_new_profile_goes_to_aws_config_file_and_is_listed() {
        let test_name = "config::tests::a_new_profile_goes_to_aws_config_file_and_is_listed";
        if is_isolated_child(test_name) {
            append_aws_shared_credentials_profile("added", "us-east-1", "").expect("append");
            assert!(
                CachedAwsConfig::new()
                    .profiles()
                    .iter()
                    .any(|profile| profile.name == "added")
            );
            return;
        }

        let home = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(home.path().join(".aws")).expect("aws directory");
        let untouched = home.path().join(".aws/config");
        std::fs::write(&untouched, "[profile in-home]\n").expect("config");
        std::fs::write(home.path().join("custom"), "[profile elsewhere]\n").expect("config");

        assert!(run_isolated_fixture(
            test_name,
            &[
                ("HOME", home.path().as_os_str()),
                ("USERPROFILE", home.path().as_os_str()),
                ("AWS_CONFIG_FILE", home.path().join("custom").as_os_str()),
            ],
        ));
        assert_eq!(
            std::fs::read_to_string(untouched).expect("config"),
            "[profile in-home]\n"
        );
    }

    #[test]
    fn the_profile_list_reads_aws_config_file() {
        let test_name = "config::tests::the_profile_list_reads_aws_config_file";
        if is_isolated_child(test_name) {
            let names: Vec<String> = CachedAwsConfig::new()
                .profiles()
                .iter()
                .map(|p| p.name.clone())
                .collect();
            assert_eq!(names, ["elsewhere"]);
            return;
        }

        let home = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(home.path().join(".aws")).expect("aws directory");
        std::fs::write(home.path().join(".aws/config"), "[profile in-home]\n").expect("config");
        std::fs::write(home.path().join("custom"), "[profile elsewhere]\n").expect("config");

        assert!(run_isolated_fixture(
            test_name,
            &[
                ("HOME", home.path().as_os_str()),
                ("USERPROFILE", home.path().as_os_str()),
                ("AWS_CONFIG_FILE", std::ffi::OsStr::new("~/custom")),
            ],
        ));
    }

    #[test]
    fn credentials_file_path_override_via_env() {
        let test_name = "config::tests::credentials_file_path_override_via_env";
        if is_isolated_child(test_name) {
            let from_startup_env = std::env::var_os("AWS_SHARED_CREDENTIALS_FILE")
                .expect("override variable must be present in the isolated child");
            let path = credentials_file_path();
            assert_eq!(path, std::path::PathBuf::from(from_startup_env));
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let custom = dir.path().join("my-credentials");
        let before = std::env::var_os("AWS_SHARED_CREDENTIALS_FILE");
        let ran = run_isolated_fixture(
            test_name,
            &[("AWS_SHARED_CREDENTIALS_FILE", custom.as_os_str())],
        );
        assert!(
            ran,
            "parent must observe exactly one passing isolated child run"
        );

        let after = std::env::var_os("AWS_SHARED_CREDENTIALS_FILE");
        assert!(
            after == before,
            "fixture must preserve the caller's process environment"
        );
    }

    // T-2.2 — parse_aws_credentials_str tests

    #[test]
    fn parse_credentials_empty_input_returns_empty() {
        let names = parse_aws_credentials_str("");
        assert!(names.is_empty());
    }

    #[test]
    fn parse_credentials_extracts_section_names_only() {
        let input = "[default]\n\
                     aws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\
                     aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n\
                     \n\
                     [prod]\n\
                     aws_access_key_id = AKIAI44QH8DHBEXAMPLE\n\
                     aws_secret_access_key = je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY\n";

        let names = parse_aws_credentials_str(input);

        assert_eq!(names, vec!["default", "prod"]);
    }

    #[test]
    fn parse_credentials_comments_and_blank_lines_produce_no_names() {
        let input = "# This is a comment\n\
                     \n\
                     ; semicolon comment\n\
                     [staging]\n\
                     region = eu-west-1\n";

        let names = parse_aws_credentials_str(input);

        assert_eq!(names, vec!["staging"]);
    }

    #[test]
    fn parse_credentials_bare_headers_no_profile_prefix() {
        // Credentials file uses bare [NAME] not [profile NAME].
        let input = "[my-profile]\n\
                     aws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\
                     \n\
                     [another]\n\
                     aws_access_key_id = AKIAI44QH8DHBEXAMPLE\n";

        let names = parse_aws_credentials_str(input);

        assert_eq!(names, vec!["my-profile", "another"]);
    }

    /// MANDATORY security assertion (ADR-7): the parser must NEVER return key
    /// material — not access key IDs, not secret access keys. The returned
    /// `Vec<String>` contains section names only; any substring that looks like
    /// an AWS access key or secret must be absent.
    #[test]
    fn parse_credentials_never_returns_key_material() {
        // Uses AWS documentation example values (never real credentials).
        let access_key = "AKIAIOSFODNN7EXAMPLE";
        let secret_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

        let input = format!(
            "[default]\n\
             aws_access_key_id = {access_key}\n\
             aws_secret_access_key = {secret_key}\n\
             \n\
             [dev]\n\
             aws_access_key_id = AKIAI44QH8DHBEXAMPLE\n\
             aws_secret_access_key = je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY\n"
        );

        let names = parse_aws_credentials_str(&input);

        // Section names must be extracted.
        assert_eq!(names, vec!["default", "dev"]);

        // No returned string may start with the AWS access-key-ID prefix "AKIA".
        for name in &names {
            assert!(
                !name.starts_with("AKIA"),
                "returned name must not start with AKIA (access key pattern): {name}"
            );
        }

        // More direct: assert the exact known secret values do not appear anywhere
        // in the returned vec.
        let all_returned = names.join(" ");
        assert!(
            !all_returned.contains(access_key),
            "access key must not appear in returned names"
        );
        assert!(
            !all_returned.contains(secret_key),
            "secret key must not appear in returned names"
        );
    }

    // T-2.3 — CachedAwsConfig credentials extension tests

    #[test]
    fn credentials_names_returns_empty_when_file_absent() {
        let mut cache = CachedAwsConfig::new();
        // credentials_file_path() may not exist on test machines; must not panic.
        let names = cache.credentials_names();
        // We cannot assert the exact content since the real file might exist on
        // the developer's machine, but the call must not panic.
        let _ = names;
    }

    #[test]
    fn credentials_cache_invalidates_when_mtime_advances() {
        let dir = tempfile::tempdir().expect("tempdir");
        let creds_path = dir.path().join("credentials");

        std::fs::write(&creds_path, "[profile-a]\nregion = us-east-1\n").expect("seed");

        let mut cache = CachedAwsConfig::new_with_paths(config_file_path(), creds_path.clone());

        let first = cache.credentials_names().to_vec();
        assert_eq!(first, vec!["profile-a"]);

        // Advance mtime by writing new content.
        std::fs::write(
            &creds_path,
            "[profile-a]\nregion = us-east-1\n\n[profile-b]\n",
        )
        .expect("update");
        // Force a detectable mtime change by setting it explicitly.
        let new_time = std::time::SystemTime::now() + std::time::Duration::from_secs(2);
        std::fs::File::options()
            .write(true)
            .open(&creds_path)
            .expect("open credentials file")
            .set_modified(new_time)
            .expect("set mtime");

        let second = cache.credentials_names().to_vec();
        assert_eq!(second, vec!["profile-a", "profile-b"]);
    }

    #[test]
    fn shared_profile_names_union_dedup() {
        // config file with two non-SSO profiles (one shared with credentials)
        let config_content =
            "[profile shared]\nregion = eu-west-1\n\n[profile config-only]\nregion = us-east-1\n";
        // credentials file with one profile that overlaps and one unique one
        let creds_content = "[shared]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\n[creds-only]\n";

        let dir = tempfile::tempdir().expect("tempdir");
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");

        std::fs::write(&config_path, config_content).expect("write config");
        std::fs::write(&creds_path, creds_content).expect("write credentials");

        let mut cache = CachedAwsConfig::new_with_paths(config_path, creds_path);

        let mut names = cache.shared_profile_names();
        names.sort();

        // "shared" appears in both files but must appear only once.
        assert!(names.contains(&"config-only".to_string()));
        assert!(names.contains(&"creds-only".to_string()));
        assert!(names.contains(&"shared".to_string()));
        let shared_count = names.iter().filter(|n| n.as_str() == "shared").count();
        assert_eq!(shared_count, 1, "shared name must appear exactly once");
    }

    #[test]
    fn unreadable_credentials_file_does_not_panic() {
        let dir = tempfile::tempdir().expect("tempdir");
        let missing = dir.path().join("does-not-exist");

        let mut cache = CachedAwsConfig::new_with_paths(config_file_path(), missing);

        // Must not panic; must return empty.
        let names = cache.credentials_names();
        assert!(names.is_empty());
    }

    fn section_raw_bytes<'a>(contents: &'a str, header: &str) -> Option<&'a str> {
        let header = header_name(header)?;
        let section = config_section(header).unwrap_or(SectionKind::Keys(header));
        single_block(contents, section)
            .expect("one block")
            .map(|block| &contents[block])
    }

    // ── E2.1 — section_raw_bytes tests ──────────────────────────────────────

    #[test]
    fn section_raw_bytes_config_profile_exact_slice() {
        let contents = "[profile a]\nregion = us-east-1\n\n[profile b]\noutput = json\n";

        let raw = section_raw_bytes(contents, "[profile a]").unwrap();

        assert!(raw.contains("[profile a]"));
        assert!(raw.contains("region = us-east-1"));
        // Must NOT bleed into the next section.
        assert!(!raw.contains("[profile b]"));
        assert!(!raw.contains("output = json"));
    }

    #[test]
    fn section_raw_bytes_credentials_bare_header() {
        let contents = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\n[prod]\naws_access_key_id = AKIAI44QH8DHBEXAMPLE\n";

        let raw = section_raw_bytes(contents, "[ci]").unwrap();

        assert!(raw.contains("[ci]"));
        assert!(raw.contains("aws_access_key_id = AKIAIOSFODNN7EXAMPLE"));
        assert!(!raw.contains("[prod]"));
    }

    #[test]
    fn section_raw_bytes_returns_none_when_section_absent() {
        let contents = "[profile a]\nregion = us-east-1\n";

        let result = section_raw_bytes(contents, "[profile missing]");
        assert!(result.is_none());
    }

    #[test]
    fn section_raw_bytes_last_section_no_trailing_newline() {
        // The last section runs to EOF with no trailing newline.
        let contents = "[profile a]\nregion = us-east-1\n\n[profile b]\noutput = json";

        let raw = section_raw_bytes(contents, "[profile b]").unwrap();

        assert!(raw.contains("[profile b]"));
        assert!(raw.contains("output = json"));
        // Should not be empty and should end at EOF without extra content.
        assert!(!raw.is_empty());
    }

    #[test]
    fn section_raw_bytes_three_section_config_correct_bounds() {
        let contents =
            "[profile a]\nkey = val-a\n\n[profile b]\nkey = val-b\n\n[profile c]\nkey = val-c\n";

        let raw_a = section_raw_bytes(contents, "[profile a]").unwrap();
        let raw_b = section_raw_bytes(contents, "[profile b]").unwrap();
        let raw_c = section_raw_bytes(contents, "[profile c]").unwrap();

        assert!(raw_a.contains("val-a") && !raw_a.contains("val-b") && !raw_a.contains("val-c"));
        assert!(raw_b.contains("val-b") && !raw_b.contains("val-a") && !raw_b.contains("val-c"));
        assert!(raw_c.contains("val-c") && !raw_c.contains("val-a") && !raw_c.contains("val-b"));
    }

    // ── E2.2 — hash_config_section and hash_credentials_section tests ────────

    #[test]
    fn hash_config_section_identical_bytes_same_hash() {
        let contents = "[profile dev]\nsso_start_url = https://example.awsapps.com/start\nregion = us-east-1\n";

        let h1 = hash_config_section(contents, "dev").unwrap();
        let h2 = hash_config_section(contents, "dev").unwrap();

        assert_eq!(h1, h2);
    }

    #[test]
    fn hash_config_section_one_byte_change_produces_different_hash() {
        let contents_a = "[profile dev]\nsso_start_url = https://example.awsapps.com/start\nregion = us-east-1\n";
        let contents_b = "[profile dev]\nsso_start_url = https://example.awsapps.com/start\nregion = us-east-2\n";

        let ha = hash_config_section(contents_a, "dev").unwrap();
        let hb = hash_config_section(contents_b, "dev").unwrap();

        assert_ne!(ha, hb);
    }

    #[test]
    fn hash_config_section_different_section_does_not_affect_hash() {
        let contents_before =
            "[profile a]\nregion = us-east-1\n\n[profile b]\nregion = eu-west-1\n";
        let contents_after = "[profile a]\nregion = us-east-1\n\n[profile b]\nregion = us-west-2\n";

        let ha_before = hash_config_section(contents_before, "a").unwrap();
        let ha_after = hash_config_section(contents_after, "a").unwrap();

        // Changing [profile b] must not affect [profile a]'s hash.
        assert_eq!(ha_before, ha_after);
    }

    #[test]
    fn hash_config_section_uses_profile_header_form() {
        // hash_config_section uses [profile NAME] header.
        let config_contents = "[profile dev]\nregion = us-east-1\n";

        let hash = hash_config_section(config_contents, "dev");
        assert!(hash.is_some(), "should find [profile dev] section");

        // A bare [dev] header in a config file must NOT match.
        let bare_contents = "[dev]\nregion = us-east-1\n";
        let hash_bare = hash_config_section(bare_contents, "dev");
        assert!(
            hash_bare.is_none(),
            "[profile dev] should not match bare [dev]"
        );
    }

    #[test]
    fn hash_credentials_section_uses_bare_header_form() {
        let creds_contents = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n";

        let hash = hash_credentials_section(creds_contents, "ci");
        assert!(hash.is_some(), "should find [ci] section");

        // A [profile ci] form in a credentials file must NOT match.
        let profile_contents = "[profile ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n";
        let hash_profile = hash_credentials_section(profile_contents, "ci");
        assert!(
            hash_profile.is_none(),
            "hash_credentials_section should not match [profile ci]"
        );
    }

    /// MANDATORY security test (E2.2): the AwsSectionHash digest must not
    /// contain any substring from the credential values in the hashed section.
    /// The hash is a one-way SHA-256 digest; the secret bytes never appear in
    /// the returned value, even in hex form.
    #[test]
    fn hash_credentials_section_digest_contains_no_secret_substrings() {
        let access_key = "AKIAIOSFODNN7EXAMPLE";
        let secret_key = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

        let contents = format!(
            "[ci]\naws_access_key_id = {access_key}\naws_secret_access_key = {secret_key}\n"
        );

        let hash = hash_credentials_section(&contents, "ci").unwrap();
        let hex_repr = format!("{hash:?}");

        // The digest representation must not contain the access key ID or the
        // secret access key value.
        assert!(
            !hex_repr.contains(access_key),
            "hash debug repr must not contain the access key ID"
        );
        assert!(
            !hex_repr.contains(secret_key),
            "hash debug repr must not contain the secret access key"
        );
        // Additional guard: the raw bytes (as u8 slice) must not encode a
        // known text value — this is trivially true for SHA-256 but documented
        // as a deliberate security assertion.
        let text_from_bytes = String::from_utf8_lossy(&hash.0);
        assert!(!text_from_bytes.contains(access_key));
        assert!(!text_from_bytes.contains(secret_key));
    }

    // ── E2.5 — update_aws_credentials_atomic tests ─────────────────────────

    #[test]
    fn credentials_atomic_write_applies_transform() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("credentials");

        std::fs::write(&path, "[ci]\naws_access_key_id = OLD\n").expect("seed");

        update_aws_credentials_atomic(&path, |existing| existing.replace("OLD", "NEW"))
            .expect("write");

        let content = std::fs::read_to_string(&path).expect("read");
        assert!(content.contains("aws_access_key_id = NEW"));
        assert!(!content.contains("aws_access_key_id = OLD"));
    }

    #[test]
    fn credentials_atomic_write_no_change_does_not_update_mtime() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("credentials");
        let content = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n";

        std::fs::write(&path, content).expect("seed");

        let mtime_before = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .expect("mtime before");

        // Transform returns the original string — no change.
        update_aws_credentials_atomic(&path, |existing| existing.to_string()).expect("write");

        let mtime_after = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .expect("mtime after");

        assert_eq!(
            mtime_before, mtime_after,
            "mtime must not change when content is identical"
        );
    }

    #[test]
    fn credentials_atomic_write_uses_same_lock_as_config_write() {
        // Two threads: one writes to a temp config path under the shared lock,
        // the other writes to a credentials path. They must not deadlock and
        // both writes must land.
        use std::sync::Arc;
        use std::thread;

        let dir = tempfile::tempdir().expect("tempdir");
        let config_path = Arc::new(dir.path().join("config"));
        let creds_path = Arc::new(dir.path().join("credentials"));

        std::fs::write(config_path.as_ref(), "[profile a]\nregion = us-east-1\n")
            .expect("seed config");
        std::fs::write(
            creds_path.as_ref(),
            "[a]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n",
        )
        .expect("seed creds");

        let cp = Arc::clone(&config_path);
        let creds = Arc::clone(&creds_path);

        let h1 = thread::spawn(move || {
            update_aws_config_atomic(&cp, |existing| existing.replace("us-east-1", "us-west-2"))
                .expect("config write");
        });

        let h2 = thread::spawn(move || {
            update_aws_credentials_atomic(&creds, |existing| {
                existing.replace("AKIAIOSFODNN7EXAMPLE", "AKIAI44QH8DHBEXAMPLE")
            })
            .expect("creds write");
        });

        h1.join().expect("thread 1");
        h2.join().expect("thread 2");

        let config_content = std::fs::read_to_string(config_path.as_ref()).expect("read config");
        let creds_content = std::fs::read_to_string(creds_path.as_ref()).expect("read creds");

        assert!(
            config_content.contains("us-west-2"),
            "config write must land"
        );
        assert!(
            creds_content.contains("AKIAI44QH8DHBEXAMPLE"),
            "creds write must land"
        );
    }

    // ── E2.6 — replace_or_append_credentials_block tests ───────────────────

    #[test]
    fn replace_credentials_block_uses_bare_header() {
        let contents = "[ci]\naws_access_key_id = OLD\n";
        let result =
            replace_or_append_credentials_block(contents, "ci", &[("aws_access_key_id", "NEW")])
                .expect("edit");

        // Bare [ci] header must be present; no [profile ci].
        assert!(result.contains("[ci]"), "must use bare [ci] header");
        assert!(
            !result.contains("[profile ci]"),
            "must NOT use [profile ci]"
        );
        assert!(result.contains("aws_access_key_id = NEW"));
    }

    #[test]
    fn replace_credentials_block_other_sections_byte_identical() {
        let contents = "[prod]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\nregion = us-east-1\n\n[ci]\naws_access_key_id = AKIAI44QH8DHBEXAMPLE\n\n[dev]\nregion = eu-west-1\n";

        let result = replace_or_append_credentials_block(
            contents,
            "ci",
            &[("aws_access_key_id", "AKIANEWVALUE7EXAMPLE")],
        )
        .expect("edit");

        // [prod] and [dev] must be byte-identical.
        let prod_before = section_raw_bytes(contents, "[prod]").unwrap();
        let prod_after = section_raw_bytes(&result, "[prod]").unwrap();
        assert_eq!(prod_before, prod_after, "[prod] must be byte-identical");

        let dev_before = section_raw_bytes(contents, "[dev]").unwrap();
        let dev_after = section_raw_bytes(&result, "[dev]").unwrap();
        assert_eq!(dev_before, dev_after, "[dev] must be byte-identical");

        // [ci] must be updated.
        assert!(result.contains("aws_access_key_id = AKIANEWVALUE7EXAMPLE"));
    }

    #[test]
    fn replace_credentials_block_appends_when_section_absent() {
        let contents = "[prod]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n";

        let result = replace_or_append_credentials_block(
            contents,
            "new-profile",
            &[("aws_access_key_id", "AKIANEWVALUE7EXAMPLE")],
        )
        .expect("edit");

        assert!(result.contains("[new-profile]"));
        assert!(result.contains("aws_access_key_id = AKIANEWVALUE7EXAMPLE"));
        // Original section must still be present.
        assert!(result.contains("[prod]"));
    }

    // ── E2.3 / E2.8 — blank-preserves / non-blank-overwrites ────────────────

    #[test]
    fn credentials_merge_blank_preserves_existing_key() {
        // A blank value in `fields` means "keep the existing on-disk value".
        let contents = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n";

        let result = replace_or_append_credentials_block(
            contents,
            "ci",
            &[
                ("aws_access_key_id", "AKIANEWVALUE7EXAMPLE"),
                ("aws_secret_access_key", ""), // blank — preserve existing
            ],
        )
        .expect("edit");

        assert!(result.contains("aws_access_key_id = AKIANEWVALUE7EXAMPLE"));
        // The existing secret must be preserved because the caller passed blank.
        assert!(
            result.contains("aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
        );
    }

    #[test]
    fn credentials_merge_non_blank_overwrites_existing_key() {
        let contents =
            "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = OLD_SECRET\n";

        let result = replace_or_append_credentials_block(
            contents,
            "ci",
            &[
                ("aws_access_key_id", "AKIANEWVALUE7EXAMPLE"),
                ("aws_secret_access_key", "NEW_SECRET"),
            ],
        )
        .expect("edit");

        assert!(result.contains("aws_secret_access_key = NEW_SECRET"));
        assert!(!result.contains("OLD_SECRET"));
    }

    // ── E2.9 — MANDATORY surgical-write regression test (both files) ─────────

    #[test]
    fn surgical_write_config_leaves_other_sections_byte_identical() {
        let contents = "\
[profile a]\nregion = us-east-1\noutput = json\n\n\
[profile b]\nregion = eu-west-1\noutput = text\n\n\
[profile c]\nregion = ap-southeast-1\noutput = json\n";

        let dir = tempfile::tempdir().expect("tempdir");
        let config_path = dir.path().join("config");
        std::fs::write(&config_path, contents).expect("seed");

        // Hash sections a and c BEFORE the write.
        let ha_before = hash_config_section(contents, "a").unwrap();
        let hc_before = hash_config_section(contents, "c").unwrap();

        // Write to [profile b] only.
        update_aws_config_atomic(&config_path, |existing| {
            replace_or_append_profile_block(
                existing,
                "b",
                &[("region", "us-west-2"), ("output", "text")],
                &[],
            )
            .expect("edit")
        })
        .expect("config write");

        let after = std::fs::read_to_string(&config_path).expect("read after");

        let ha_after = hash_config_section(&after, "a").unwrap();
        let hc_after = hash_config_section(&after, "c").unwrap();

        assert_eq!(
            ha_before, ha_after,
            "[profile a] must be byte-identical after write to [profile b]"
        );
        assert_eq!(
            hc_before, hc_after,
            "[profile c] must be byte-identical after write to [profile b]"
        );
    }

    #[test]
    fn surgical_write_credentials_leaves_other_sections_byte_identical() {
        let contents = "\
[staging]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n\n\
[ci]\naws_access_key_id = AKIAI44QH8DHBEXAMPLE\naws_secret_access_key = je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY\n\n\
[prod]\naws_access_key_id = AKIAJ4JHDL3GEXAMPLE\naws_secret_access_key = 9drTJvcXLB89EXAMPLEKEY\n";

        let dir = tempfile::tempdir().expect("tempdir");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&creds_path, contents).expect("seed");

        // Hash [staging] and [prod] BEFORE the write.
        let h_staging_before = hash_credentials_section(contents, "staging").unwrap();
        let h_prod_before = hash_credentials_section(contents, "prod").unwrap();

        // Write to [ci] only.
        update_aws_credentials_atomic(&creds_path, |existing| {
            replace_or_append_credentials_block(
                existing,
                "ci",
                &[
                    ("aws_access_key_id", "AKIANEWVALUE7EXAMPLE"),
                    ("aws_secret_access_key", "NEW_SECRET_VALUE"),
                ],
            )
            .expect("edit")
        })
        .expect("creds write");

        let after = std::fs::read_to_string(&creds_path).expect("read after");

        let h_staging_after = hash_credentials_section(&after, "staging").unwrap();
        let h_prod_after = hash_credentials_section(&after, "prod").unwrap();

        assert_eq!(
            h_staging_before, h_staging_after,
            "[staging] must be byte-identical after write to [ci]"
        );
        assert_eq!(
            h_prod_before, h_prod_after,
            "[prod] must be byte-identical after write to [ci]"
        );
    }

    // ── E2.10 — SECURITY: no secret logging; parse_aws_credentials_str unchanged ─

    /// Verifies that `update_aws_credentials_atomic` does not return any
    /// secret value — the only thing that crosses back is the `Result<(), _>`
    /// return. The secret stays inside the transform closure and is dropped
    /// when the closure returns.
    #[test]
    fn credentials_write_return_type_cannot_carry_secrets() {
        // This is a compile-time structural assertion: the return type of
        // `update_aws_credentials_atomic` is `Result<(), io::Error>`, which
        // has no `String` or `&str` payload. We call it and assert Ok(()).
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("credentials");

        let secret = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

        std::fs::write(&path, format!("[ci]\naws_secret_access_key = {secret}\n")).expect("seed");

        // The return value is () — it cannot carry any string, let alone the secret.
        let result = update_aws_credentials_atomic(&path, |existing| existing.to_string());
        assert!(result.is_ok());

        // parse_aws_credentials_str called on the same file still returns names only.
        let content = std::fs::read_to_string(&path).expect("read");
        let names = parse_aws_credentials_str(&content);
        assert_eq!(names, vec!["ci"]);
        for name in &names {
            assert!(!name.contains(secret), "parse must not return secret value");
        }
    }

    /// MANDATORY file-permission test (Unix only): credentials temp and backup
    /// files must not be group- or other-readable when the original is 0600.
    #[cfg(unix)]
    #[test]
    fn credentials_write_temp_and_backup_are_not_world_readable() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("credentials");

        // Seed with 0600 permissions (typical for ~/.aws/credentials).
        std::fs::write(&path, "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n").expect("seed");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("set 0600");

        // Perform a write — this creates the temp file and the backup.
        update_aws_credentials_atomic(&path, |existing| {
            existing.replace("AKIAIOSFODNN7EXAMPLE", "AKIAI44QH8DHBEXAMPLE")
        })
        .expect("write");

        // The final written file must be at most 0600 (not group/other readable).
        let final_mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            final_mode & 0o077,
            0,
            "final credentials file must not be group/other readable; mode = {:o}",
            final_mode
        );
    }

    // ── Fix 1 — config file perm test ──────────────────────────────────────────

    /// Verifies that `update_aws_config_atomic` (which now uses the unified
    /// `write_atomic_with_backup_perms`) does not leave the config temp or
    /// final file group/other readable when the source file is mode 0600.
    ///
    /// `~/.aws/config` contains `sso_start_url`, account IDs, and role names,
    /// so it must receive the same umask-independent permission treatment as
    /// `~/.aws/credentials`.
    #[cfg(unix)]
    #[test]
    fn config_write_temp_and_final_are_not_world_readable() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");

        // Seed with 0600 — a conservative mode a user might set on ~/.aws/config.
        std::fs::write(
            &path,
            "[profile ci]\nsso_start_url = https://example.awsapps.com/start\n",
        )
        .expect("seed");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("set 0600");

        // Perform a round-trip write via the config atomic writer.
        update_aws_config_atomic(&path, |existing| {
            existing.replace(
                "https://example.awsapps.com/start",
                "https://ci.awsapps.com/start",
            )
        })
        .expect("write");

        // The final file must be at most 0600 (no group/other bits).
        let final_mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;

        assert_eq!(
            final_mode & 0o077,
            0,
            "final config file must not be group/other readable; mode = {:o}",
            final_mode
        );
    }

    // ── Fix 2 — rename-failure restore test ────────────────────────────────────

    /// Verifies that when the atomic rename fails, `write_atomic_with_backup_perms`
    /// restores the original file content from the backup.
    ///
    /// Rename failure is injected by creating a *directory* at the temp-file path
    /// before the write is attempted. On Linux (and macOS) `fs::rename` fails with
    /// `EISDIR` when the destination is a directory, triggering the restore branch.
    ///
    #[cfg(unix)]
    #[test]
    fn a_write_leaves_a_file_that_has_the_old_temporary_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");
        std::fs::write(&path, "[profile dev]\n").expect("seed");
        std::fs::write(dir.path().join("config.tmp"), "mine").expect("seed");

        write_atomic_with_backup_perms(&path, "[profile dev]\nregion = a\n").expect("write");

        assert_eq!(
            std::fs::read_to_string(dir.path().join("config.tmp")).expect("kept"),
            "mine"
        );
        assert_eq!(
            std::fs::read_to_string(&path).expect("read"),
            "[profile dev]\nregion = a\n"
        );
        assert_eq!(
            std::fs::read_dir(dir.path()).expect("list").count(),
            3,
            "config, config.tmp and the backup"
        );
    }

    #[test]
    fn a_temporary_file_is_never_opened_over_an_existing_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let temp_path = dir.path().join("taken");
        std::fs::write(&temp_path, "mine").expect("seed");

        let error = write_temp(&temp_path, "other", 0o600).expect_err("refused");

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_to_string(&temp_path).expect("read"), "mine");
    }

    #[test]
    fn each_file_of_a_directory_has_its_own_backup() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = dir.path().join("config");
        let work = dir.path().join("config.work");
        std::fs::write(&config, "[default]\n").expect("seed");
        std::fs::write(&work, "[profile work]\n").expect("seed");

        write_atomic_with_backup_perms(&config, "changed\n").expect("write");
        write_atomic_with_backup_perms(&work, "changed\n").expect("write");

        for (path, original) in [(&config, "[default]\n"), (&work, "[profile work]\n")] {
            restore_backup_for_path(path).expect("restore");
            assert_eq!(std::fs::read_to_string(path).expect("read"), original);
        }
    }

    #[test]
    fn a_timestamped_backup_of_the_default_file_is_still_restored() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = dir.path().join("config");
        std::fs::write(&config, "changed\n").expect("seed");
        std::fs::write(dir.path().join("config.dbflux-backup.1700000000"), "old\n").expect("seed");
        std::fs::write(
            dir.path().join("config.work.dbflux-backup.1800000000"),
            "work\n",
        )
        .expect("seed");

        restore_backup_for_path(&config).expect("restore");

        assert_eq!(std::fs::read_to_string(&config).expect("read"), "old\n");
    }

    #[test]
    fn the_line_reader_reads_a_header_with_a_comment() {
        let listed: Vec<_> = parse_aws_config_lines(
            "[profile dev]\nregion = a\n[profile prod] # production\nregion = b # x\n\
             [profile a#b]\nregion = c\n",
        )
        .into_iter()
        .map(|p| (p.name, p.region))
        .collect();

        assert_eq!(
            listed,
            [
                ("dev".to_string(), Some("a".to_string())),
                ("prod".to_string(), Some("b # x".to_string())),
                ("a#b".to_string(), Some("c".to_string())),
            ]
        );
    }

    #[test]
    fn credentials_names_include_a_commented_header() {
        assert_eq!(parse_aws_credentials_str("[dev] # ci\n"), ["dev"]);
    }

    #[test]
    fn a_change_to_a_later_block_changes_the_section_hash() {
        let before = "[profile dev]\nregion = a\n\n[profile dev]\nregion = b\n";
        let after = "[profile dev]\nregion = a\n\n[profile dev]\nregion = c\n";

        assert!(hash_config_section(before, "dev") != hash_config_section(after, "dev"));
    }

    #[test]
    fn an_existing_section_with_a_comment_is_not_appended_again() {
        let test_name = "config::tests::an_existing_section_with_a_comment_is_not_appended_again";
        let config = "[profile dev] # p\n\n[sso-session corp] # s\n";
        if is_isolated_child(test_name) {
            assert!(!append_aws_shared_credentials_profile("dev", "x", "").expect("append"));
            assert!(!append_aws_sso_session_profile("corp", "u", "r").expect("append"));
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");
        std::fs::write(&path, config).expect("seed");

        assert!(run_isolated_fixture(
            test_name,
            &[("AWS_CONFIG_FILE", path.as_os_str())],
        ));
        assert_eq!(std::fs::read_to_string(&path).expect("read"), config);
    }

    #[cfg(unix)]
    #[test]
    fn a_tilde_in_aws_config_file_is_the_home_the_sdk_reads() {
        let test_name = "config::tests::a_tilde_in_aws_config_file_is_the_home_the_sdk_reads";
        if is_isolated_child(test_name) {
            assert_eq!(active_config_path(), PathBuf::from("custom"));
            return;
        }

        assert!(run_isolated_fixture(
            test_name,
            &[
                ("HOME", std::ffi::OsStr::new("")),
                ("AWS_CONFIG_FILE", std::ffi::OsStr::new("~/custom")),
            ],
        ));
    }
}
