//! Putting an AWS SSO profile that arrived from another computer into this
//! user's `~/.aws/config`, by appending only: no byte that is there changes.
//!
//! The decision (reuse, or add under a free name) and the write happen in one
//! critical section of the config writer, so two callers in this process
//! cannot pick the same name. Another program is not held back by it, so the
//! sections are appended in one write and the file is read back: a profile is
//! accepted only when each added section is there once, and the SDK's parser,
//! which reads it at connect time, and the one DBFlux lists profiles with
//! both read exactly the copied values.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use aws_config::profile::ProfileSet;
use dbflux_core::auth::AuthProfile;
use uuid::Uuid;

use crate::auth::AwsSsoAuthProvider;
use crate::config::{
    aws_config_lock, check_replaceable, config_file_path, credentials_file_path, owner_of,
    parse_aws_config_lines, replace_without_backup, unchanged,
};

const MAX_NAME: usize = 128;

/// Profile keys that change where credentials come from or where calls go. A
/// profile that has one does not mean the same as a plain SSO profile.
const DIVERGENT_KEYS: &[&str] = &[
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "ca_bundle",
    "credential_process",
    "credential_source",
    "endpoint_url",
    "external_id",
    "ignore_configured_endpoint_urls",
    "use_dualstack_endpoint",
    "use_fips_endpoint",
    "login_session",
    "mfa_serial",
    "role_arn",
    "role_session_name",
    "services",
    "source_profile",
    "web_identity_token_file",
];

/// The fields of an SSO profile, validated: nothing in them can end its line or
/// open another section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SsoProfileSpec {
    name: String,
    session: Option<String>,
    start_url: String,
    sso_region: String,
    account_id: String,
    role_name: String,
    region: Option<String>,
    /// Comma separated; only an `[sso-session]` has them.
    scopes: Option<String>,
}

impl SsoProfileSpec {
    /// Reads the fields an SSO profile needs. Any other field is refused by
    /// name, and no refusal repeats a value.
    pub fn from_fields(name: &str, fields: &BTreeMap<String, String>) -> Result<Self, String> {
        let mut known: BTreeMap<&str, String> = BTreeMap::new();
        for (field, value) in fields {
            if value.chars().any(char::is_control) {
                return Err(refused(field, "has a control character or a line break"));
            }
            let value = value.trim();
            let limit = match field.as_str() {
                "sso_session" => MAX_NAME,
                "sso_start_url" => 2048,
                "sso_region" | "region" => 32,
                "sso_account_id" => 12,
                "sso_role_name" => 64,
                "sso_registration_scopes" => 512,
                _ => {
                    return Err(format!(
                        "the auth profile's field '{}' is not one an SSO profile needs, so the \
                         daemon does not write it",
                        field.escape_default()
                    ));
                }
            };
            if value.len() > limit {
                return Err(refused(field, &format!("is longer than {limit} bytes")));
            }
            // `key = #x` reads back as an empty value.
            let commented = |value: &str| value.starts_with(['#', ';']);
            if commented(value) || scope_list(value).iter().any(|scope| commented(scope)) {
                return Err(refused(
                    field,
                    "starts with '#' or ';', which an AWS config reads as a comment",
                ));
            }
            let valid = match field.as_str() {
                "sso_session" => is_section_name(value),
                "sso_start_url" => is_config_value(value),
                "sso_region" | "region" => is_region(value),
                "sso_account_id" => value.bytes().all(|byte| byte.is_ascii_digit()),
                "sso_role_name" => value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"+=,.@_-".contains(&byte)),
                _ => scope_list(value).iter().all(|s| is_config_value(s)),
            };
            if value.is_empty() {
                continue;
            }
            if !valid {
                return Err(refused(
                    field,
                    "has characters an AWS config value cannot have",
                ));
            }
            known.insert(field.as_str(), value.to_string());
        }
        if name.len() > MAX_NAME || !is_section_name(name) {
            return Err(refused(
                "profile_name",
                "is not a name an AWS config section can have",
            ));
        }
        if name.eq_ignore_ascii_case("default") {
            return Err(refused(
                "profile_name",
                "is 'default', which this daemon does not write; rename the profile on the \
                 desktop and copy the connection again",
            ));
        }
        let mut required = |field: &str| {
            known
                .remove(field)
                .ok_or_else(|| refused(field, "is missing"))
        };
        let start_url = required("sso_start_url")?;
        let sso_region = required("sso_region")?;
        let account_id = required("sso_account_id")?;
        let role_name = required("sso_role_name")?;
        let session = known.remove("sso_session");
        let scopes = known
            .remove("sso_registration_scopes")
            .map(|value| scope_list(&value).join(","));
        if session.is_none() && scopes.is_some() {
            return Err(refused(
                "sso_registration_scopes",
                "needs an sso_session to be written to",
            ));
        }
        Ok(Self {
            name: name.to_string(),
            session,
            start_url,
            sso_region,
            account_id,
            role_name,
            region: known.remove("region"),
            scopes,
        })
    }

    /// The profile's name on the computer it came from.
    pub fn name(&self) -> &str {
        &self.name
    }
}

fn refused(field: &str, reason: &str) -> String {
    format!(
        "the auth profile's field '{}' {reason}",
        field.escape_default()
    )
}

fn is_section_name(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-./%@:+".contains(&byte))
}

fn is_config_value(value: &str) -> bool {
    !value
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || c == '[' || c == ']')
}

fn is_region(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn scope_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|scope| !scope.is_empty())
        .map(str::to_string)
        .collect()
}

/// Where the profile ended up.
#[derive(Debug)]
pub struct PlacedSsoProfile {
    /// The profile's name in this user's config.
    pub name: String,
    /// The id DBFlux reflects that profile under.
    pub profile_id: Uuid,
    /// The way back, when the profile was written; `None` when an identical
    /// one was already there and nothing changed.
    pub undo: Option<ConfigUndo>,
}

/// Takes one write of [`place_sso_profile`] back.
#[derive(Debug)]
pub struct ConfigUndo {
    /// The file that was written, with symlinks followed.
    path: PathBuf,
    /// Whether the write made the file.
    created: bool,
    /// The bytes the write added at the end of the file.
    appended: Vec<u8>,
}

impl ConfigUndo {
    /// Removes the appended sections and nothing else. It is an error when
    /// they cannot be removed without changing what another program wrote,
    /// which includes a change made while they are being removed.
    pub fn undo(&self) -> io::Result<()> {
        let _guard = aws_config_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        self.take_back()
    }

    /// [`Self::undo`] for a caller that holds the config lock.
    fn take_back(&self) -> io::Result<()> {
        let current = match fs::read(&self.path) {
            Ok(current) => current,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };

        // Cutting our bytes off the end keeps the file, and a file another
        // program has meanwhile put in its place is left alone.
        if current.ends_with(&self.appended) {
            let kept = current.len() - self.appended.len();
            if self.created && kept == 0 {
                unchanged(&self.path, &current)?;
                return fs::remove_file(&self.path);
            }
            return truncate_if_unchanged(&self.path, &current, kept);
        }

        let text = String::from_utf8_lossy(&current);
        let appended = String::from_utf8_lossy(&self.appended);
        if let Ok(exact) = std::str::from_utf8(&current)
            && let Some((before, after)) = exact.split_once(appended.as_ref())
            && starts_a_section(after)
        {
            let mut kept = before.to_string();
            if !after.is_empty() && !kept.is_empty() && !kept.ends_with('\n') {
                kept.push('\n');
            }
            kept.push_str(after);
            return replace_without_backup(&self.path, &kept, &current);
        }

        let left = section_names(&text);
        let remains = text.contains(appended.as_ref())
            || section_names(&appended)
                .iter()
                .any(|name| left.contains(name));
        if remains {
            Err(io::Error::other(
                "another program edited the AWS config, so the added sections remain in it",
            ))
        } else {
            Ok(())
        }
    }
}

/// Appends `sections` to `target`, which `path` leads to and which held
/// `previous` when it was read. The file is opened for appending and written
/// once, so nothing another program wrote meanwhile is written over.
fn append_sections(
    path: &Path,
    target: &Path,
    previous: Option<&str>,
    sections: &str,
) -> io::Result<ConfigUndo> {
    if let Some(directory) = path.parent() {
        create_private_directory(directory)?;
    }
    // Taking the sections back may need a rewrite that keeps the owner.
    check_replaceable(target, owner_of(target))?;

    let mut options = fs::OpenOptions::new();
    options.append(true);
    if previous.is_none() {
        options.create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    }
    let mut file = options.open(target)?;

    // The leading line break also ends a line another program left open.
    let separator = match previous {
        Some(previous) if !previous.is_empty() && !previous.ends_with('\n') => "\n\n",
        _ => "\n",
    };
    let mut undo = ConfigUndo {
        path: target.to_path_buf(),
        created: previous.is_none(),
        appended: format!("{separator}{sections}").into_bytes(),
    };
    let (count, result) = match file.write(&undo.appended) {
        Ok(count) if count == undo.appended.len() => (count, file.sync_all()),
        Ok(count) => (
            count,
            Err(io::Error::other(
                "only part of the sections could be written",
            )),
        ),
        Err(error) => (0, Err(error)),
    };
    let Err(error) = result else {
        return Ok(undo);
    };
    undo.appended.truncate(count);
    match undo.take_back() {
        Ok(()) => Err(error),
        Err(failure) => Err(io::Error::other(format!("{error}; and {failure}"))),
    }
}

/// Whether each section of `sections` is in `current` exactly once, however
/// its header is spelled.
fn added_once(current: &str, sections: &str) -> bool {
    let present = section_names(current);
    section_names(sections)
        .iter()
        .all(|added| present.iter().filter(|name| *name == added).count() == 1)
}

fn section_names(config: &str) -> Vec<String> {
    headers_of(config, "")
        .into_iter()
        .map(|header| header.text)
        .filter(|text| !text.is_empty())
        .collect()
}

/// Cuts `path` to `length`, unless it no longer holds `read`.
fn truncate_if_unchanged(path: &Path, read: &[u8], length: usize) -> io::Result<()> {
    let file = fs::OpenOptions::new().write(true).open(path)?;
    unchanged(path, read)?;
    file.set_len(length as u64)
}

/// Whether what follows the appended text stays where it is without it.
fn starts_a_section(rest: &str) -> bool {
    rest.lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with(['#', ';']))
        .is_none_or(|line| line.starts_with('['))
}

/// The name of the profile [`place_sso_profile`] would reuse for `spec`, or
/// `None` when it would add one. Writes nothing. Blocks.
pub fn find_sso_profile(spec: &SsoProfileSpec) -> Result<Option<String>, String> {
    let path = written_config_path()?;
    let _guard = aws_config_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let existing = resolve_links(&path)
        .and_then(|target| read_if_present(&target))
        .map_err(|error| format!("the AWS config cannot be read: {error}"))?
        .unwrap_or_default();
    let credentials = read_credentials()?;
    let headers = headers_of(&existing, &credentials);
    Ok(match slot(&load_config()?, &existing, &headers, spec)? {
        Slot::Reuse(name) => Some(name),
        Slot::Free(_) => None,
    })
}

fn written_config_path() -> Result<PathBuf, String> {
    let path = config_file_path();
    if std::env::var_os("AWS_CONFIG_FILE")
        .is_some_and(|other| !other.is_empty() && Path::new(&other) != path)
    {
        return Err(
            "AWS_CONFIG_FILE points this daemon's AWS config somewhere other than \
             ~/.aws/config, which is the only file it writes and lists profiles from"
                .to_string(),
        );
    }
    Ok(path)
}

/// Where a copied profile goes.
enum Slot {
    /// A profile that already means the same.
    Reuse(String),
    /// The first name free for adding it.
    Free(String),
}

fn slot(
    sections: &ProfileSet,
    existing: &str,
    headers: &[Header<'_>],
    spec: &SsoProfileSpec,
) -> Result<Slot, String> {
    let mut number = 1;
    loop {
        let candidate = numbered(&spec.name, number);
        number += 1;
        if sections.get_profile(&candidate).is_some()
            && accepts(sections, existing, &candidate, spec)?
        {
            return Ok(Slot::Reuse(candidate));
        }
        if !headers
            .iter()
            .any(|header| header.names_profile(&candidate))
        {
            return Ok(Slot::Free(candidate));
        }
    }
}

/// Finds a profile of this user's AWS config that means the same as `spec`, or
/// else appends one under `spec`'s name or the first free `name-N`, with its
/// `[sso-session]` handled the same way. Blocks.
pub fn place_sso_profile(spec: &SsoProfileSpec) -> Result<PlacedSsoProfile, String> {
    let path = written_config_path()?;
    let unreadable = |error: io::Error| format!("the AWS config cannot be read: {error}");

    let (name, undo) = {
        let _guard = aws_config_lock()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let target = resolve_links(&path).map_err(unreadable)?;
        let previous = read_if_present(&target).map_err(unreadable)?;
        let (name, sections) = plan(previous.as_deref().unwrap_or_default(), spec)?;
        let undo = sections
            .map(|sections| {
                append_sections(&path, &target, previous.as_deref(), &sections).map_err(|error| {
                    format!(
                        "the AWS config at {} is not writable by this daemon: {error}",
                        target.display()
                    )
                })
            })
            .transpose()?;
        (name, undo)
    };

    // The added profile has to pass the same judgement as a reused one.
    if let Some(undo) = &undo
        && let Err(error) = read_back(&path, undo, &name, spec)
    {
        undo.undo()
            .map_err(|failure| format!("{error}; and {failure}"))?;
        return Err(error);
    }
    Ok(PlacedSsoProfile {
        profile_id: dbflux_core::auth::aws_profile_uuid("aws-sso", &name),
        name,
        undo,
    })
}

/// Reads the config again after the write, as `path` leads to it now, so a
/// file another program put in its place or edited is judged as it is.
fn read_back(
    path: &Path,
    undo: &ConfigUndo,
    name: &str,
    spec: &SsoProfileSpec,
) -> Result<(), String> {
    let current = resolve_links(path)
        .and_then(|target| read_if_present(&target))
        .map_err(|error| format!("the AWS config cannot be read: {error}"))?
        .unwrap_or_default();
    let sections = load_config()?;
    if added_once(&current, &String::from_utf8_lossy(&undo.appended))
        && accepts(&sections, &current, name, spec)?
    {
        return Ok(());
    }
    Err(format!(
        "the AWS config of this machine does not read the added profile '{name}' back as it was \
         copied"
    ))
}

/// The file a write to `path` has to change, so a symlinked config stays one.
fn resolve_links(path: &Path) -> io::Result<PathBuf> {
    let mut resolved = path.to_path_buf();
    for _ in 0..40 {
        match fs::symlink_metadata(&resolved) {
            Ok(metadata) if metadata.is_symlink() => {
                let target = fs::read_link(&resolved)?;
                resolved = match resolved.parent() {
                    Some(parent) => parent.join(target),
                    None => target,
                };
            }
            Ok(_) => return Ok(resolved),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(resolved),
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::other("too many levels of symbolic links"))
}

fn read_if_present(path: &Path) -> io::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// The name the profile has after this call, and the sections to append when
/// something has to be written.
fn plan(existing: &str, spec: &SsoProfileSpec) -> Result<(String, Option<String>), String> {
    let sections = load_config()?;
    let credentials = read_credentials()?;
    let headers = headers_of(existing, &credentials);

    let name = match slot(&sections, existing, &headers, spec)? {
        Slot::Reuse(name) => return Ok((name, None)),
        Slot::Free(name) => name,
    };

    let mut content = String::new();
    let session = spec.session.as_deref().map(|wanted| {
        let mut number = 1;
        loop {
            let candidate = numbered(wanted, number);
            number += 1;
            if session_reads_the_same(&sections, existing, &candidate, spec) {
                return candidate;
            }
            if !headers
                .iter()
                .any(|header| header.names_session(&candidate))
            {
                append_section(
                    &mut content,
                    &format!("sso-session {candidate}"),
                    &[
                        ("sso_start_url", &spec.start_url),
                        ("sso_region", &spec.sso_region),
                        (
                            "sso_registration_scopes",
                            spec.scopes.as_deref().unwrap_or_default(),
                        ),
                    ],
                );
                return candidate;
            }
        }
    });

    let mut fields = match &session {
        Some(session) => vec![("sso_session", session.as_str())],
        None => vec![
            ("sso_start_url", spec.start_url.as_str()),
            ("sso_region", spec.sso_region.as_str()),
        ],
    };
    fields.extend([
        ("sso_account_id", spec.account_id.as_str()),
        ("sso_role_name", spec.role_name.as_str()),
        ("region", spec.region.as_deref().unwrap_or_default()),
    ]);
    append_section(&mut content, &format!("profile {name}"), &fields);
    Ok((name, Some(content)))
}

fn append_section(content: &mut String, header: &str, fields: &[(&str, &str)]) {
    if !content.is_empty() {
        content.push('\n');
    }
    content.push_str(&format!("[{header}]\n"));
    for (key, value) in fields.iter().filter(|(_, value)| !value.is_empty()) {
        content.push_str(&format!("{key} = {value}\n"));
    }
}

/// A section of either file as its header names it, whether or not the SDK
/// accepts that header: lowercased, without comment or extra spacing.
struct Header<'a> {
    text: String,
    body: Vec<&'a str>,
}

impl Header<'_> {
    fn names_profile(&self, name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        self.text == name
            || self
                .text
                .strip_prefix("profile")
                .is_some_and(|rest| rest.trim() == name)
    }

    fn names_session(&self, name: &str) -> bool {
        self.text
            .strip_prefix("sso-session")
            .is_some_and(|rest| rest.trim().eq_ignore_ascii_case(name))
    }

    /// Whether a nested block, such as `s3 =`, changes where calls go.
    fn nests_an_endpoint(&self) -> bool {
        self.body.iter().any(|line| {
            line.starts_with([' ', '\t'])
                && line
                    .split_once('=')
                    .is_some_and(|(key, _)| key.to_ascii_lowercase().contains("endpoint"))
        })
    }
}

fn headers_of<'a>(config: &'a str, credentials: &'a str) -> Vec<Header<'a>> {
    let mut headers: Vec<Header<'a>> = Vec::new();
    for line in config.lines().chain(["[]"]).chain(credentials.lines()) {
        let trimmed = line.trim_start_matches('\u{feff}').trim();
        if let Some(rest) = trimmed.strip_prefix('[') {
            let inner = rest.split([']', '#', ';']).next().unwrap_or_default();
            // A quoted name is one the SDK ignores, and still a name in use.
            let inner = inner.replace('"', "");
            headers.push(Header {
                text: inner
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .to_ascii_lowercase(),
                body: Vec::new(),
            });
        } else if let Some(header) = headers.last_mut() {
            header.body.push(line);
        }
    }
    headers
}

fn read_credentials() -> Result<String, String> {
    read_if_present(&credentials_file_path())
        .map(Option::unwrap_or_default)
        .map_err(|error| format!("the AWS shared keys file cannot be read: {error}"))
}

/// Whether the profile `name` is the copied one, to the SDK, to the list DBFlux
/// shows and to the line parser.
///
/// The server also runs the `aws` CLI with the profile (login, SSM), whose
/// reader keeps an inline comment in a value, much as the line parser does
/// (seen with aws-cli 2.34.24).
fn accepts(
    sections: &ProfileSet,
    config: &str,
    name: &str,
    spec: &SsoProfileSpec,
) -> Result<bool, String> {
    let credentials = read_credentials()?;
    Ok(means_the_same(sections, name, spec)
        && !headers_of(config, &credentials)
            .iter()
            .any(|header| header.names_profile(name) && header.nests_an_endpoint())
        && listed_as_copied(AwsSsoAuthProvider::new().reflect_profiles(), name, spec)
        && listed_as_copied(
            AwsSsoAuthProvider::reflect_sections(&parse_aws_config_lines(config)),
            name,
            spec,
        ))
}

/// Whether every entry of `name` in a listing holds the copied values.
fn listed_as_copied(listing: Vec<AuthProfile>, name: &str, spec: &SsoProfileSpec) -> bool {
    let mut listed = listing
        .into_iter()
        .filter(|profile| profile.name == name)
        .peekable();
    listed.peek().is_some()
        && listed.all(|profile| {
            let value = |key: &str| profile.fields.get(key).map(String::as_str);
            value("sso_start_url") == Some(&spec.start_url)
                && value("sso_region") == Some(&spec.sso_region)
                && value("sso_account_id") == Some(&spec.account_id)
                && value("sso_role_name") == Some(&spec.role_name)
                && value("region") == spec.region.as_deref()
                && value("endpoint_url").is_none()
                && same_scopes(value("sso_registration_scopes"), spec)
        })
}

fn session_reads_the_same(
    sections: &ProfileSet,
    config: &str,
    name: &str,
    spec: &SsoProfileSpec,
) -> bool {
    let same = |start_url: Option<&str>, sso_region: Option<&str>, scopes: Option<&str>| {
        start_url.map(str::trim) == Some(&spec.start_url)
            && sso_region.map(str::trim) == Some(&spec.sso_region)
            && same_scopes(scopes, spec)
    };
    let mut listed = parse_aws_config_lines(config)
        .into_iter()
        .filter(|section| section.is_sso_session && section.name.eq_ignore_ascii_case(name))
        .peekable();
    sections.sso_session(name).is_some_and(|session| {
        same(
            session.get("sso_start_url"),
            session.get("sso_region"),
            session.get("sso_registration_scopes"),
        )
    }) && listed.peek().is_some()
        && listed.all(|section| {
            same(
                section.sso_start_url.as_deref(),
                section.sso_region.as_deref(),
                section.sso_registration_scopes.as_deref(),
            )
        })
}

fn load_config() -> Result<ProfileSet, String> {
    futures_lite::future::block_on(crate::egress::load_shared_config(
        &aws_types::os_shim_internal::Env::real(),
        &aws_types::os_shim_internal::Fs::real(),
        None,
    ))
    .map_err(|error| format!("the AWS config of this machine cannot be read: {error}"))
}

fn numbered(name: &str, number: u32) -> String {
    if number == 1 {
        name.to_string()
    } else {
        format!("{name}-{number}")
    }
}

fn same_scopes(found: Option<&str>, spec: &SsoProfileSpec) -> bool {
    let sorted = |value: Option<&str>| {
        let mut scopes = scope_list(value.unwrap_or_default());
        scopes.sort();
        scopes
    };
    sorted(found) == sorted(spec.scopes.as_deref())
}

fn means_the_same(sections: &ProfileSet, name: &str, spec: &SsoProfileSpec) -> bool {
    let Some(profile) = sections.get_profile(name) else {
        return false;
    };
    if DIVERGENT_KEYS.iter().any(|key| profile.get(key).is_some()) {
        return false;
    }
    let value = |key: &str| profile.get(key).map(str::trim);
    let session = value("sso_session").map(|session| sections.sso_session(session));
    let (start_url, sso_region, scopes) = match (session, &spec.session) {
        (Some(Some(session)), Some(_)) => {
            let start_url = session.get("sso_start_url").map(str::trim);
            let sso_region = session.get("sso_region").map(str::trim);
            // A profile may repeat them, but not contradict its session.
            if value("sso_start_url").is_some_and(|own| Some(own) != start_url)
                || value("sso_region").is_some_and(|own| Some(own) != sso_region)
            {
                return false;
            }
            (
                start_url,
                sso_region,
                session.get("sso_registration_scopes"),
            )
        }
        (None, None) => (value("sso_start_url"), value("sso_region"), None),
        _ => return false,
    };
    start_url == Some(spec.start_url.as_str())
        && sso_region == Some(spec.sso_region.as_str())
        && same_scopes(scopes, spec)
        && value("sso_account_id") == Some(spec.account_id.as_str())
        && value("sso_role_name") == Some(spec.role_name.as_str())
        && value("region") == spec.region.as_deref()
}

fn create_private_directory(directory: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(directory)
}

#[cfg(test)]
mod tests;
