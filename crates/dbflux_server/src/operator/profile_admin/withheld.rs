//! The literal secrets a stored connection can hold in its own settings: a
//! literal reference or a secret field of a driver, left out whole, and a
//! credential written inside a URI, URL or connection string, which is cut out
//! of the text. None of them is sent to the desktop.
//!
//! What is sent carries no placeholder, so nothing sent can be stored in the
//! place of a credential. An update that hands a setting back as it was sent
//! keeps the stored text; one that changes it gets the credential put into the
//! new text, or is refused.

use std::collections::{BTreeSet, HashSet};

use dbflux_core::{ConnectionProfile, DbConfig, FormFieldKind, ValueRef, sanitize_uri};
use serde_json::Value;

use super::slots::DATABASE_PASSWORD_ENTRY;
use crate::operator::{ChannelError, OperatorServer};
use dbflux_ipc::daemon_socket::error_code;

/// What `sanitize_uri` writes where a credential was.
const MARKER: &str = "***";

/// One place where two connections differ.
pub(super) struct Difference {
    pub path: Vec<String>,
}

/// The user and password written before the host of a URI.
struct Login {
    user: String,
    password: String,
}

/// A `key=value` credential of a URI or connection string.
struct Parameter {
    separator: char,
    text: String,
}

/// A text without its credentials, and those.
#[derive(Default)]
struct Split {
    shown: String,
    login: Option<Login>,
    parameters: Vec<Parameter>,
}

/// A setting sent without the credentials written inside it.
struct Trimmed {
    path: Vec<String>,
    original: String,
    split: Split,
    /// Whether the login's password is the one the desktop would keep in its
    /// keyring, which an edit of the URI moves into the store.
    holds_password: bool,
}

impl Trimmed {
    /// The setting's name: the field of a value reference, else the key.
    fn field(&self) -> &str {
        match self.path.as_slice() {
            [section, field, ..] if section == "value_refs" => field,
            path => path.last().map_or("", String::as_str),
        }
    }

    /// What the operator knows the withheld value by.
    fn name(&self) -> &str {
        if self.holds_password {
            DATABASE_PASSWORD_ENTRY
        } else {
            self.field()
        }
    }

    /// The setting after an update that changed it, or that replaces or
    /// clears part of what it held. `Err` names the field whose credential has
    /// no place in the new text.
    fn carried_into(&self, current: &str, superseded: &HashSet<String>) -> Result<String, String> {
        let mut text = current.to_string();
        if let Some(login) = &self.split.login
            && !self.holds_password
            && !superseded.contains(self.name())
        {
            text = with_login(&text, login).ok_or_else(|| self.field().to_string())?;
        }
        if !superseded.contains(self.field()) {
            text = self.split.parameters.iter().fold(text, with_parameter);
            // Nothing of the old text could be shown, so nothing was typed
            // over it.
            if text.is_empty() && self.split.shown.is_empty() {
                text.clone_from(&self.original);
            }
        }
        Ok(text)
    }
}

/// A connection as it may be sent, and what was left out of it.
pub(super) struct Withholding {
    pub profile: ConnectionProfile,
    /// The names of the values that are stored but not sent.
    pub names: BTreeSet<String>,
    /// The password the stored URI carries.
    uri_password: Option<String>,
    /// Values left out whole, by where they are.
    removed: Vec<(Vec<String>, Value)>,
    trimmed: Vec<Trimmed>,
}

/// The places where `before` and `after` differ, objects walked key by key.
pub(super) fn differences(before: &Value, after: &Value) -> Vec<Difference> {
    fn walk(
        path: &mut Vec<String>,
        before: Option<&Value>,
        after: Option<&Value>,
        found: &mut Vec<Difference>,
    ) {
        if before == after {
            return;
        }
        if let (Some(Value::Object(left)), Some(Value::Object(right))) = (before, after) {
            let keys: BTreeSet<&String> = left.keys().chain(right.keys()).collect();
            for key in keys {
                path.push(key.clone());
                walk(path, left.get(key), right.get(key), found);
                path.pop();
            }
            return;
        }
        found.push(Difference { path: path.clone() });
    }

    let mut found = Vec::new();
    walk(&mut Vec::new(), Some(before), Some(after), &mut found);
    found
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

/// `sanitize_uri`, plus the `p` query parameter InfluxDB 1.x takes a password
/// in.
fn redact(text: &str, influx: bool) -> String {
    let redacted = sanitize_uri(text);
    match redacted.split_once('?') {
        Some((base, query)) if influx => {
            let query: Vec<String> = query
                .split('&')
                .map(|parameter| match parameter.split_once('=') {
                    Some(("p", value)) if !value.is_empty() => format!("p={MARKER}"),
                    _ => parameter.to_string(),
                })
                .collect();
            format!("{base}?{}", query.join("&"))
        }
        _ => redacted,
    }
}

/// The text each marker of `redacted` stands for in `text`.
fn values_behind_markers<'a>(text: &'a str, redacted: &str) -> Option<Vec<&'a str>> {
    let mut chunks = redacted.split(MARKER);
    let mut rest = text.strip_prefix(chunks.next()?)?;
    let chunks: Vec<&str> = chunks.collect();
    let (last, between) = chunks.split_last()?;

    let mut values = Vec::with_capacity(chunks.len());
    for chunk in between {
        if chunk.is_empty() {
            return None;
        }
        let (value, after) = rest.split_once(chunk)?;
        values.push(value);
        rest = after;
    }
    values.push(rest.strip_suffix(last)?);
    Some(values)
}

/// The separators of the parameters of `text`: an ADO.NET or JDBC string has
/// spaces inside its keys, a libpq keyword string between them.
fn separators(text: &str) -> &'static [char] {
    if text.contains(';') {
        &['?', '&', ';']
    } else {
        &['?', '&', ' ']
    }
}

/// Cuts the credentials `redacted` marks out of `text`. `None` when they
/// cannot be told apart from the rest. The shown text is built from `redacted`
/// alone, so it never holds any part of a credential.
fn split(text: &str, redacted: &str) -> Option<Split> {
    let values = values_behind_markers(text, redacted)?;
    let separators = separators(redacted);
    let mut split = Split::default();
    let mut cursor = 0;

    for ((at, _), value) in redacted.match_indices(MARKER).zip(values) {
        let before = redacted.get(..at)?;
        let after_marker = at + MARKER.len();
        let after = redacted.get(after_marker..)?;

        if before.ends_with(':') && after.starts_with('@') {
            let colon = at - 1;
            let user_start = redacted.get(..colon)?.rfind("://")? + 3;
            let user = redacted.get(user_start..colon)?;
            split.login = Some(Login {
                user: user.to_string(),
                password: value.to_string(),
            });
            split.shown.push_str(redacted.get(cursor..colon)?);
            cursor = after_marker + usize::from(user.is_empty());
            continue;
        }

        let equals = before.rfind('=')?;
        if !before.get(equals + 1..)?.trim().is_empty() {
            return None;
        }
        let key_end = before.get(..equals)?.trim_end().len();
        let start = before
            .get(..key_end)?
            .rfind(separators)
            .map_or(0, |index| index + 1);
        let separator = redacted
            .get(..start)?
            .chars()
            .next_back()
            .unwrap_or(if redacted.contains(';') { ';' } else { ' ' });
        split.parameters.push(Parameter {
            separator,
            text: format!("{}{value}", redacted.get(start..at)?),
        });

        // The parameter goes with one of the separators around it.
        let (from, to) = if start == 0 {
            (0, after_marker + usize::from(after.starts_with(separators)))
        } else if separator == '?' && after.starts_with('&') {
            (start, after_marker + 1)
        } else {
            (start - 1, after_marker)
        };
        split
            .shown
            .push_str(redacted.get(cursor..from.max(cursor))?);
        cursor = to;
    }

    split.shown.push_str(redacted.get(cursor..)?);
    if !split.parameters.is_empty() {
        let length = split.shown.trim_end_matches(['?', '&']).len();
        split.shown.truncate(length);
    }
    (sanitize_uri(&split.shown) == split.shown).then_some(split)
}

/// Puts `login`'s password into `text`. `None` when `text` does not sign in as
/// that user; a password typed into it stays.
fn with_login(text: &str, login: &Login) -> Option<String> {
    let start = text.find("://")? + 3;
    let rest = text.get(start..)?;
    let authority = rest.get(..rest.find(['/', '?', '#', ';']).unwrap_or(rest.len()))?;
    let (at, inserted) = match authority.rsplit_once('@') {
        Some((user, _)) if user.contains(':') => return Some(text.to_string()),
        Some((user, _)) if user == login.user => {
            (start + user.len(), format!(":{}", login.password))
        }
        None if login.user.is_empty() => (start, format!(":{}@", login.password)),
        _ => return None,
    };
    let mut restored = text.to_string();
    restored.insert_str(at, &inserted);
    Some(restored)
}

/// Adds `parameter` to `text`, unless `text` already gives its key or is empty.
fn with_parameter(text: String, parameter: &Parameter) -> String {
    let key_of = |segment: &str| {
        segment
            .split_once('=')
            .map(|(key, _)| key.trim().to_ascii_lowercase())
    };
    let key = key_of(&parameter.text);
    if text.is_empty()
        || text
            .split(separators(&text))
            .any(|segment| key_of(segment) == key)
    {
        return text;
    }
    match parameter.separator {
        separator @ (';' | ' ') => format!(
            "{}{separator}{}",
            text.trim_end_matches(separator),
            parameter.text
        ),
        _ => {
            let (base, fragment) = text.split_at(text.find('#').unwrap_or(text.len()));
            let separator = if base.contains('?') { '&' } else { '?' };
            format!("{base}{separator}{}{fragment}", parameter.text)
        }
    }
}

impl Withholding {
    /// Puts back into `updated` what was withheld. Returns the URI's password
    /// when `updated` no longer carries it and the store has to; `Err` names a
    /// field whose credential cannot be put back.
    ///
    /// A value the update replaces or clears (`superseded`) stays out.
    pub(super) fn restore(
        &self,
        updated: &mut Value,
        superseded: &HashSet<String>,
    ) -> Result<Option<&str>, String> {
        for (path, value) in &self.removed {
            let blank =
                value_at(updated, path).is_none_or(|current| current.is_null() || current == "");
            if blank && path.last().is_some_and(|name| !superseded.contains(name)) {
                set_at(updated, path, value.clone());
            }
        }

        let mut moved = None;
        for trimmed in &self.trimmed {
            let current = value_at(updated, &trimmed.path).and_then(Value::as_str);
            let replaced =
                superseded.contains(trimmed.name()) || superseded.contains(trimmed.field());
            let restored = current == Some(trimmed.split.shown.as_str()) && !replaced;
            if !restored && trimmed.holds_password && !superseded.contains(DATABASE_PASSWORD_ENTRY)
            {
                moved = self.uri_password.as_deref();
            }
            let text = match current {
                Some(_) if restored => trimmed.original.clone(),
                Some(current) => trimmed.carried_into(current, superseded)?,
                None => continue,
            };
            set_at(updated, &trimmed.path, Value::String(text));
        }
        Ok(moved)
    }
}

/// Cuts the credentials out of every string below `value`.
fn trim_strings(value: &mut Value, path: &mut Vec<String>, influx: bool, found: &mut Vec<Trimmed>) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                path.push(key.clone());
                trim_strings(value, path, influx, found);
                path.pop();
            }
        }
        Value::String(text) => {
            let original = text.trim_start();
            let redacted = redact(original, influx);
            if redacted == original {
                return;
            }
            let split = split(original, &redacted).unwrap_or_default();
            let shown = split.shown.clone();
            found.push(Trimmed {
                path: path.clone(),
                original: std::mem::replace(text, shown),
                split,
                holds_password: false,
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
        let hidden = self.secret_fields(profile);
        let original = to_json(profile)?;
        let mut shown = profile.clone();
        let mut removed = Vec::new();

        let mut keep = |path: &[&str], field: &String, value: &str| {
            if !hidden.contains(field) || value.is_empty() {
                return true;
            }
            let path: Vec<String> = path
                .iter()
                .map(|key| (*key).to_string())
                .chain([field.clone()])
                .collect();
            if let Some(value) = value_at(&original, &path) {
                removed.push((path, value.clone()));
            }
            false
        };
        shown.value_refs.retain(|field, value_ref| match value_ref {
            ValueRef::Literal { value } => keep(&["value_refs"], field, value),
            _ => true,
        });
        if let DbConfig::External { values, .. } = &mut shown.config {
            values.retain(|field, value| keep(&["config", "External", "values"], field, value));
        }
        if let Some(settings) = &mut shown.connection_settings {
            settings.retain(|field, value| keep(&["connection_settings"], field, value));
        }

        let influx = matches!(profile.config, DbConfig::InfluxDB { .. });
        let mut json = to_json(&shown)?;
        let mut trimmed = Vec::new();
        for section in ["config", "connection_settings", "value_refs"] {
            if let Some(value) = json.get_mut(section) {
                trim_strings(value, &mut vec![section.to_string()], influx, &mut trimmed);
            }
        }

        // The password the desktop's save moves to its keyring, unless the
        // cut it makes would not be the whole password.
        let uri_password = profile.config.clone().strip_uri_password();
        for item in &mut trimmed {
            item.holds_password = uri_password.is_some()
                && item.path.first().is_some_and(|section| section == "config")
                && matches!(item.field(), "uri" | "url")
                && item
                    .split
                    .login
                    .as_ref()
                    .is_some_and(|login| !login.password.contains(['/', '?', '#']));
        }

        let names = removed
            .iter()
            .filter_map(|(path, _)| path.last().cloned())
            .chain(trimmed.iter().map(|item| item.name().to_string()))
            .collect();
        let profile: ConnectionProfile = serde_json::from_value(json).map_err(|error| {
            ChannelError::new(
                error_code::INTERNAL,
                format!("the redacted connection is not a connection: {error}"),
            )
        })?;
        Ok(Withholding {
            profile,
            names,
            uri_password,
            removed,
            trimmed,
        })
    }
}
