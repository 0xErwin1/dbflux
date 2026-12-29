//! The literal secrets a stored connection can hold in its own settings. None
//! of them is sent to the desktop, and no setting is ever cut apart or put
//! together from two texts. Two rules:
//!
//! 1. A connection URI whose only credential is a user info password that
//!    `strip_uri_password` removes exactly is sent without it, as the desktop
//!    does when it edits a local connection.
//! 2. Any other text that may hold a credential, a literal secret value and a
//!    secret field of a driver are sent empty or not at all.
//!
//! A setting that comes back as it was sent keeps the stored text. A new text
//! replaces the stored one.

use std::collections::{BTreeSet, HashSet};

use dbflux_core::{
    ConnectionProfile, DbConfig, FormFieldKind, SENSITIVE_URI_PARAMETERS, ValueRef, sanitize_uri,
};
use serde_json::Value;

use super::slots::DATABASE_PASSWORD_ENTRY;
use crate::operator::{ChannelError, OperatorServer};
use dbflux_ipc::daemon_socket::error_code;

/// Parameter names that carry a password of the database.
const PASSWORD_PARAMETERS: &[&str] = &[
    "password",
    "passwd",
    "pwd",
    "pass",
    "token",
    "authtoken",
    "auth_token",
    "access_token",
];

/// A parameter name, or a text searched for names, as they are compared:
/// percent-decoded, in lower case, with `_` for `-`.
fn normalized(text: &str) -> String {
    let mut bytes = text.bytes();
    let mut decoded = Vec::with_capacity(text.len());
    while let Some(byte) = bytes.next() {
        let mut rest = bytes.clone();
        let digit = |byte: Option<u8>| (byte? as char).to_digit(16);
        match (byte, digit(rest.next()), digit(rest.next())) {
            (b'%', Some(high), Some(low)) => {
                decoded.push((high * 16 + low) as u8);
                bytes = rest;
            }
            _ => decoded.push(byte),
        }
    }
    String::from_utf8_lossy(&decoded)
        .to_ascii_lowercase()
        .replace('-', "_")
}

/// Whether `text` assigns a value to one of `names`, wherever it does, even as
/// the end of a longer name.
fn assigns(text: &str, names: &[&str]) -> bool {
    let text = normalized(text);
    names.iter().any(|name| {
        text.match_indices(&normalized(name)).any(|(at, found)| {
            text.get(at + found.len()..)
                .is_some_and(|rest| rest.trim_start().starts_with('='))
        })
    })
}

/// Whether `text` has user info with a password before a host.
fn has_login_password(text: &str) -> bool {
    let rest = text.split_once("://").map_or(text, |(_, rest)| rest);
    rest.rsplit_once('@').is_some_and(|(login, _)| {
        login
            .split_once(':')
            .is_some_and(|(_, password)| !password.is_empty())
    })
}

/// InfluxDB 1.x also takes a password in the `p` query parameter.
fn has_influx_password(text: &str) -> bool {
    text.contains("?p=") || text.contains("&p=")
}

/// Whether `text` looks as if it carried a password: the broad reading, which
/// only decides what is withheld.
fn may_hold_password(text: &str) -> bool {
    has_login_password(text) || has_influx_password(text) || assigns(text, PASSWORD_PARAMETERS)
}

/// Errs on the side of withholding.
fn may_hold_credential(text: &str) -> bool {
    may_hold_password(text)
        || assigns(text, SENSITIVE_URI_PARAMETERS)
        || sanitize_uri(text).trim_start() != text.trim_start()
}

/// Whether a text carries a password of its own, read strictly: a harmless URI
/// must keep its stored password and take a new one.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Password {
    Present,
    /// It cannot be told: the stored password is kept, and no other is taken
    /// beside the text.
    Undecided,
    Absent,
}

/// Whether a parameter whose whole name is a password's has a value.
///
/// One pass over the text: only the first `=` after a word names a parameter,
/// the rest belong to its value.
fn assigns_password(text: &str) -> bool {
    let mut name = None;
    let mut in_word = false;
    for (at, character) in text.char_indices() {
        let next = at + character.len_utf8();
        match character {
            '?' | '&' | ';' => {
                name = None;
                in_word = false;
            }
            '=' => {
                if let Some((start, end)) = name.take()
                    && text.get(start..end).is_some_and(is_password_name)
                    && text.get(next..).is_some_and(starts_with_a_value)
                {
                    return true;
                }
                in_word = true;
            }
            _ if character.is_whitespace() => in_word = false,
            _ if in_word => {
                if let Some((_, end)) = &mut name {
                    *end = next;
                }
            }
            _ => {
                name = Some((at, next));
                in_word = true;
            }
        }
    }
    false
}

fn is_password_name(name: &str) -> bool {
    let name = normalized(name.trim_matches(['"', '\'']));
    PASSWORD_PARAMETERS
        .iter()
        .any(|password| normalized(password) == name)
}

fn starts_with_a_value(text: &str) -> bool {
    let value = text.trim_start_matches('=').trim_start();
    !value.is_empty() && !value.starts_with(['&', ';'])
}

fn has_port_that_is_not_a_number(host: &str) -> bool {
    let after_address = host.rsplit_once(']').map_or(host, |(_, after)| after);
    after_address
        .rsplit_once(':')
        .is_some_and(|(_, port)| port.is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()))
}

/// The password of the user info, read from the authority alone.
fn login_password(text: &str) -> Password {
    let rest = match text.split_once("://") {
        Some((_, rest)) => rest,
        // A keyword or ADO.NET string has no authority.
        None if !text.contains([';', ' ']) => text,
        None => return Password::Absent,
    };
    let jdbc = text.starts_with("jdbc:");
    let end = rest
        .find(|character| matches!(character, '/' | '?' | '#') || (jdbc && character == ';'))
        .unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);

    match authority.rsplit_once('@') {
        Some((login, _))
            if login
                .split_once(':')
                .is_some_and(|(_, password)| !password.is_empty()) =>
        {
            Password::Present
        }
        Some(_) => Password::Absent,
        // `app:pa/ss@host`: the separator may belong to a password.
        None if tail.contains('@') && authority.split(',').any(has_port_that_is_not_a_number) => {
            Password::Undecided
        }
        None => Password::Absent,
    }
}

fn password_in(text: &str, influx: bool) -> Password {
    if assigns_password(text) || (influx && has_influx_password(text)) {
        Password::Present
    } else {
        login_password(text)
    }
}

fn is_influx(profile: &Value) -> bool {
    profile
        .get("config")
        .is_some_and(|config| config.get("InfluxDB").is_some())
}

/// Whether `path` leads into the settings of a driver `profile` no longer uses.
fn driver_section_is_gone(profile: &Value, path: &[String]) -> bool {
    match path {
        [section, variant, ..] if section == "config" => profile
            .get(section)
            .is_none_or(|config| config.get(variant).is_none()),
        _ => false,
    }
}

/// The keys of a serialized `DbConfig` leading to the connection URI in use.
fn uri_path(config: &Value) -> Option<Vec<String>> {
    let (variant, body) = config.as_object()?.iter().next()?;
    if body.get("use_uri").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let key = ["uri", "url"]
        .into_iter()
        .find(|key| body.get(key).is_some_and(Value::is_string))?;
    Some(
        ["config", variant, key]
            .into_iter()
            .map(str::to_string)
            .collect(),
    )
}

/// The URI a serialized profile connects with, when it connects with one.
pub(super) fn connection_uri(profile: &Value) -> Option<&str> {
    let path = uri_path(profile.get("config")?)?;
    value_at(profile, &path)?.as_str()
}

/// Whether `updated` connects with a URI that is not `stored`'s and carries its
/// own password.
pub(super) fn brings_its_own_password(stored: &Value, updated: &Value) -> bool {
    connection_uri(updated).is_some_and(|uri| {
        Some(uri) != connection_uri(stored)
            && password_in(uri, is_influx(updated)) == Password::Present
    })
}

fn without_login(uri: &str) -> String {
    let Some((scheme, rest)) = uri.split_once("://") else {
        return uri.to_string();
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, tail) = rest.split_at(end);
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    format!("{scheme}://{host}{tail}")
}

/// `config` without the password of its URI, and that password, when rule 1
/// applies to it.
pub(super) fn stripped_login(config: &DbConfig) -> Option<(DbConfig, String)> {
    let mut stripped = config.clone();
    let password = stripped.strip_uri_password()?;
    let text = |config: &DbConfig| {
        let value = serde_json::to_value(config).ok()?;
        let (_, body) = value.as_object()?.iter().next()?;
        let uri = body.get("uri").or_else(|| body.get("url"))?.as_str()?;
        Some(uri.trim_start().to_string())
    };
    let (before, after) = (text(config)?, text(&stripped)?);
    // What `sanitize_uri` marks, taken out. A cut that differs would leave part
    // of the password behind or change the rest.
    let marked = sanitize_uri(&before);
    let cut = if marked.contains("://:***@") {
        marked.replacen(":***@", "", 1)
    } else {
        marked.replacen(":***@", "@", 1)
    };
    let exact = after == cut || after == without_login(&cut);
    (exact && !may_hold_credential(&after)).then_some((stripped, password))
}

fn value_at<'a>(root: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(root, |value, key| value.get(key))
}

/// Writes `value` at `path`, creating the objects that are not there.
fn set_at(root: &mut Value, path: &[String], value: Value) {
    let Some((last, parents)) = path.split_last() else {
        return;
    };
    let mut current = root;
    for key in parents {
        let Some(object) = current.as_object_mut() else {
            return;
        };
        current = object.entry(key.clone()).or_insert(Value::Null);
        if current.is_null() {
            *current = Value::Object(Default::default());
        }
    }
    if let Some(object) = current.as_object_mut() {
        object.insert(last.clone(), value);
    }
}

fn is_blank(value: Option<&Value>) -> bool {
    value.is_none_or(|value| value.is_null() || value == "")
}

/// A setting that was sent empty or not at all.
struct Hidden {
    path: Vec<String>,
    name: String,
    original: Value,
}

/// The URI rule 1 applies to, and the user field a driver's strip fills from
/// it.
struct Login {
    path: Vec<String>,
    original: Value,
    shown: Value,
    user: Option<(Vec<String>, Value, Value)>,
    password: String,
}

/// A connection as it may be sent, and what was left out of it.
pub(super) struct Withholding {
    pub profile: ConnectionProfile,
    /// The names of the values that are stored but not sent.
    pub names: BTreeSet<String>,
    login: Option<Login>,
    hidden: Vec<Hidden>,
}

impl Withholding {
    /// Puts back into `updated` what it hands back as it was sent. Returns the
    /// URI's password when the row no longer carries it and the store has to.
    ///
    /// `Err` names a connection URI that holds its own password while the
    /// update sends or clears the password: the URI's would still be used.
    pub(super) fn restore(
        &self,
        updated: &mut Value,
        sent: &HashSet<String>,
        cleared: &HashSet<String>,
    ) -> Result<Option<&str>, String> {
        let password_decided =
            sent.contains(DATABASE_PASSWORD_ENTRY) || cleared.contains(DATABASE_PASSWORD_ENTRY);
        let used_uri = updated.get("config").and_then(uri_path);
        let influx = is_influx(updated);

        for hidden in &self.hidden {
            if driver_section_is_gone(updated, &hidden.path)
                || !is_blank(value_at(updated, &hidden.path))
                || sent.contains(&hidden.name)
                || cleared.contains(&hidden.name)
            {
                continue;
            }
            let is_used_uri = used_uri.as_ref() == Some(&hidden.path);
            if is_used_uri
                && password_decided
                && hidden
                    .original
                    .as_str()
                    .is_some_and(|text| password_in(text, influx) != Password::Absent)
            {
                return Err(hidden.name.clone());
            }
            set_at(updated, &hidden.path, hidden.original.clone());
        }

        let Some(login) = self
            .login
            .as_ref()
            .filter(|login| !driver_section_is_gone(updated, &login.path))
        else {
            return Ok(None);
        };
        let field = login.path.last().map_or("", String::as_str);
        let current = value_at(updated, &login.path);
        let as_sent = current == Some(&login.shown)
            && login
                .user
                .as_ref()
                .is_none_or(|(path, _, shown)| value_at(updated, path) == Some(shown));

        if cleared.contains(field) && (as_sent || is_blank(current)) {
            set_at(updated, &login.path, Value::String(String::new()));
            return Ok(None);
        }
        let in_use = used_uri.as_ref() == Some(&login.path);
        if password_decided {
            return Ok(None);
        }
        if as_sent && in_use {
            set_at(updated, &login.path, login.original.clone());
            if let Some((path, original, _)) = &login.user {
                set_at(updated, path, original.clone());
            }
            return Ok(None);
        }
        let brings_one = current
            .and_then(Value::as_str)
            .is_some_and(|text| password_in(text, influx) == Password::Present);
        Ok((!brings_one).then_some(login.password.as_str()))
    }
}

/// Empties every text below `value` that may hold a credential.
fn hide_texts(value: &mut Value, path: &mut Vec<String>, found: &mut Vec<Hidden>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                path.push(key.clone());
                hide_texts(value, path, found);
                path.pop();
            }
        }
        Value::String(text) if may_hold_credential(text) => {
            // A literal value reference is known by its field.
            let name = match path.as_slice() {
                [section, field, ..] if section == "value_refs" => field.clone(),
                keys => keys.last().cloned().unwrap_or_default(),
            };
            found.push(Hidden {
                path: path.clone(),
                name,
                original: Value::String(std::mem::take(text)),
            });
        }
        _ => {}
    }
}

fn to_json(profile: &ConnectionProfile) -> Result<Value, ChannelError> {
    serde_json::to_value(profile).map_err(|error| {
        ChannelError::new(
            error_code::INTERNAL,
            format!("the connection could not be written as JSON: {error}"),
        )
    })
}

/// Takes the secret fields of `shown` out whole.
fn remove_secret_fields(
    shown: &mut ConnectionProfile,
    secrets: &HashSet<String>,
    original: &Value,
) -> Vec<Hidden> {
    let mut removed = Vec::new();
    let mut keep = |parents: &[&str], field: &String, value: &str| {
        if !secrets.contains(field) || value.is_empty() {
            return true;
        }
        let path: Vec<String> = parents
            .iter()
            .map(|key| (*key).to_string())
            .chain([field.clone()])
            .collect();
        if let Some(value) = value_at(original, &path) {
            removed.push(Hidden {
                name: field.clone(),
                original: value.clone(),
                path,
            });
        }
        false
    };
    shown.value_refs.retain(|field, value_ref| match value_ref {
        ValueRef::Literal { value } => keep(&["value_refs"], field, value),
        _ => true,
    });
    if let Some(settings) = &mut shown.connection_settings {
        settings.retain(|field, value| keep(&["connection_settings"], field, value));
    }
    removed
}

/// Rule 1: takes the URI password out of `shown`.
fn take_login(
    shown: &mut ConnectionProfile,
    original: &Value,
) -> Result<Option<Login>, ChannelError> {
    let Some((stripped, password)) = stripped_login(&shown.config) else {
        return Ok(None);
    };
    shown.config = stripped;
    let after = to_json(shown)?;
    // The URI may be stored without being the one in use.
    let Some(mut path) = original
        .get("config")
        .and_then(Value::as_object)
        .and_then(|config| config.keys().next())
        .map(|variant| vec!["config".to_string(), variant.clone()])
    else {
        return Ok(None);
    };
    let at = |key: &str, parents: &[String]| {
        let mut path = parents.to_vec();
        path.push(key.to_string());
        path
    };
    let user_path = at("user", &path);
    let user = match (value_at(original, &user_path), value_at(&after, &user_path)) {
        (Some(before), Some(now)) if before != now => {
            Some((user_path, before.clone(), now.clone()))
        }
        _ => None,
    };
    let key = if value_at(original, &at("uri", &path)).is_some_and(Value::is_string) {
        "uri"
    } else {
        "url"
    };
    path = at(key, &path);
    Ok(match (value_at(original, &path), value_at(&after, &path)) {
        (Some(before), Some(now)) => Some(Login {
            original: before.clone(),
            shown: now.clone(),
            path,
            user,
            password,
        }),
        _ => None,
    })
}

impl OperatorServer {
    /// The field ids the profile's driver declares as secrets.
    fn secret_fields(&self, profile: &ConnectionProfile) -> HashSet<String> {
        let mut fields = HashSet::from([DATABASE_PASSWORD_ENTRY.to_string()]);
        let Some(driver) = self.state.driver_registry.get(&profile.driver_id()) else {
            return fields;
        };
        let settings = driver.settings_schema();
        let forms = std::iter::once(driver.form_definition()).chain(settings.as_deref());
        for field in forms
            .flat_map(|form| &form.tabs)
            .flat_map(|tab| &tab.sections)
            .flat_map(|section| &section.fields)
        {
            if matches!(
                field.kind,
                FormFieldKind::Password | FormFieldKind::WriteOnly
            ) {
                fields.insert(field.id.clone());
            }
        }
        fields
    }

    /// `profile` without its literal secrets.
    pub(super) fn withhold(
        &self,
        profile: &ConnectionProfile,
    ) -> Result<Withholding, ChannelError> {
        let secrets = self.secret_fields(profile);
        let original = to_json(profile)?;
        let mut shown = profile.clone();
        let mut hidden = remove_secret_fields(&mut shown, &secrets, &original);
        let login = take_login(&mut shown, &original)?;

        let mut json = to_json(&shown)?;
        for section in ["config", "connection_settings"] {
            if let Some(value) = json.get_mut(section) {
                hide_texts(value, &mut vec![section.to_string()], &mut hidden);
            }
        }
        for (field, value_ref) in &shown.value_refs {
            if matches!(value_ref, ValueRef::Literal { .. })
                && let Some(value) = json
                    .get_mut("value_refs")
                    .and_then(|refs| refs.get_mut(field))
            {
                let mut path = vec!["value_refs".to_string(), field.clone()];
                hide_texts(value, &mut path, &mut hidden);
            }
        }

        let mut names: BTreeSet<String> = hidden.iter().map(|item| item.name.clone()).collect();
        if login.is_some() {
            names.insert(DATABASE_PASSWORD_ENTRY.to_string());
        }
        let profile: ConnectionProfile = serde_json::from_value(json).map_err(|error| {
            ChannelError::new(
                error_code::INTERNAL,
                format!("the redacted connection is not a connection: {error}"),
            )
        })?;
        Ok(Withholding {
            profile,
            names,
            login,
            hidden,
        })
    }
}
