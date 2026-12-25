//! What a bundle will install on this machine, listed for the import preview.
//!
//! Hooks run code and value references read local data when a connection
//! opens. The preview lists them, and what a permission would grant, from the
//! same restore functions `apply` uses, so what the user reads is what gets
//! imported.

use dbflux_core::values::ValueRef;
use dbflux_core::{
    ConnectionHook, ConnectionProfile, DbConfig, DbDriver, FormValues, HookKind, HookPhase,
    LocalAccess, ScriptSource, sanitize_uri,
};

use crate::bundle::{AccessEntry, AuthEntry, ConnectionEntry};
use crate::import::{
    MANAGED_AUTH_PROFILE, connection_grant, preview_ids, reads_outside_bundle, restore_hooks,
    restore_value_refs,
};
use crate::{EntryKey, ImportPlan, ParsedBundle};
use std::collections::HashMap;
use uuid::Uuid;

/// Characters of a field's text shown before it is cut.
const SHOWN_TEXT: usize = 200;

/// Something a connection carries that runs on connect or reaches this machine
/// or its credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalAccessReview {
    /// The field or access parameter, e.g. `init_sql`.
    pub key: String,
    pub access: LocalAccess,
    /// What the field holds, escaped and shortened for display.
    pub text: String,
}

/// One hook a connection carries, with the text a user needs to judge it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookReview {
    /// Phase label as `HookPhase::label` renders it, e.g. `Pre-connect`.
    pub phase: &'static str,
    /// `command`, `script` or `lua`.
    pub kind: &'static str,
    /// The command line, or the script path or inline source. Control
    /// characters are escaped so the text cannot hide what it does.
    pub detail: String,
}

/// One value reference a connection carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueRefReview {
    /// The field the reference fills, e.g. `password`.
    pub key: String,
    /// The source name as the bundle spells it: `env`, `file`, `dotenv`,
    /// `secret`, `parameter`, `auth` or `literal`.
    pub source: &'static str,
    /// What the source reads: the variable, file path and key, or the
    /// provider and locator. Empty for a literal.
    pub target: String,
    /// Whether resolving it reads something on this machine or through its
    /// providers; such a reference is imported only when the user allows it.
    pub reads_outside_bundle: bool,
}

/// Hooks and value references of one bundle connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionReview {
    /// The key of this connection in `ResolutionChoices::allowed_connections`.
    pub key: EntryKey,
    pub name: String,
    /// The host the connect pipeline will use, escaped for display: a literal
    /// `host` reference wins over a `host` field, and `local_path_fields` wins
    /// over `fields`, as in `apply`. `None` when the host is not known from
    /// the bundle alone (a non-literal `host` reference, or a connection URI).
    pub host: Option<String>,
    pub hooks: Vec<HookReview>,
    pub value_refs: Vec<ValueRefReview>,
    pub local_access: Vec<LocalAccessReview>,
}

impl ConnectionReview {
    pub fn is_empty(&self) -> bool {
        self.hooks.is_empty() && self.value_refs.is_empty() && self.local_access.is_empty()
    }
}

/// A value of a connection that reaches this machine or its credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalAccessValue {
    pub field: String,
    pub access: LocalAccess,
    pub value: String,
}

/// Every value of an imported connection that reaches this machine, sorted by
/// field: what the driver's form declares (a Startup section or an auth
/// profile) and what `DbDriver::imported_local_access` names. The preview lists
/// these and the import drops them from a connection that was not allowed.
///
/// A literal reference replaces its field when the connection opens, but not
/// every field is replaced, so both the field and the reference are checked, and
/// a field whose two values differ is listed with each of them.
pub fn local_access_values(
    profile: &ConnectionProfile,
    driver: &dyn DbDriver,
) -> Vec<LocalAccessValue> {
    let DbConfig::External { values, .. } = &profile.config else {
        return Vec::new();
    };
    let mut effective = values.clone();
    for (field, value_ref) in &profile.value_refs {
        if let ValueRef::Literal { value } = value_ref {
            effective.insert(field.clone(), value.clone());
        }
    }
    let views: [&FormValues; 2] = [&effective, values];
    let form = driver.form_definition();

    let declared_by_form = views.iter().flat_map(|view| {
        view.iter()
            .filter(|(_, value)| !value.trim().is_empty())
            .filter_map(|(field, _)| Some((field.as_str(), form.local_access(field)?, *view)))
    });
    let declared_by_driver = views.iter().flat_map(|view| {
        driver
            .imported_local_access(view)
            .into_iter()
            .map(|(field, access)| (field, access, *view))
    });

    let mut found = std::collections::BTreeMap::new();
    for (field, access, view) in declared_by_form.chain(declared_by_driver) {
        let value = view.get(field).cloned().unwrap_or_default();
        found.entry((field.to_string(), value)).or_insert(access);
    }
    found
        .into_iter()
        .map(|((field, value), access)| LocalAccessValue {
            field,
            access,
            value,
        })
        .collect()
}

/// Lists, per connection of the bundle, everything an import would restore that
/// runs code or reaches this machine. Connections that carry none are left out.
///
/// `driver_of` finds an entry's driver by id; without one (the driver is not
/// installed, so the connection is not imported) no field is listed by it.
pub fn review_connections<'a>(
    parsed: &ParsedBundle,
    plan: &ImportPlan,
    driver_of: impl Fn(&str) -> Option<&'a dyn DbDriver>,
) -> Vec<ConnectionReview> {
    let ids = preview_ids(parsed, plan);
    parsed
        .bundle
        .connections
        .iter()
        .map(|entry| review_connection(parsed, plan, &ids, entry, driver_of(&entry.driver_id)))
        .filter(|review| !review.is_empty())
        .collect()
}

fn review_connection(
    parsed: &ParsedBundle,
    plan: &ImportPlan,
    ids: &HashMap<EntryKey, Uuid>,
    entry: &ConnectionEntry,
    driver: Option<&dyn DbDriver>,
) -> ConnectionReview {
    let mut hooks = Vec::new();

    if entry.include_hooks
        && let Some(restored) = entry
            .hooks_payload
            .as_ref()
            .and_then(|payload| restore_hooks(payload, &entry.local_id, None))
    {
        for phase in [
            HookPhase::PreConnect,
            HookPhase::PostConnect,
            HookPhase::PreDisconnect,
            HookPhase::PostDisconnect,
        ] {
            hooks.extend(
                restored
                    .phase_hooks(phase)
                    .iter()
                    .map(|hook| review_hook(phase, hook)),
            );
        }
    }

    let restored_refs = restore_value_refs(entry);
    let host = effective_host(entry, restored_refs.get("host"));
    let mut value_refs: Vec<ValueRefReview> = restored_refs
        .iter()
        .map(|(key, value_ref)| review_value_ref(key, value_ref))
        .collect();
    value_refs.sort_by(|a, b| a.key.cmp(&b.key));

    let local_access = review_local_access(parsed, plan, ids, entry, driver);

    ConnectionReview {
        key: EntryKey::connection(&entry.local_id),
        name: escape(&entry.name),
        host,
        hooks,
        value_refs,
        local_access,
    }
}

fn review_local_access(
    parsed: &ParsedBundle,
    plan: &ImportPlan,
    ids: &HashMap<EntryKey, Uuid>,
    entry: &ConnectionEntry,
    driver: Option<&dyn DbDriver>,
) -> Vec<LocalAccessReview> {
    let Some(grant) = connection_grant(parsed, plan, ids, entry) else {
        return Vec::new();
    };

    let mut lines: Vec<LocalAccessReview> = driver
        .map(|driver| local_access_values(&grant.profile, driver))
        .unwrap_or_default()
        .into_iter()
        .map(|found| {
            // Startup text is code, shown as written; elsewhere a password in a
            // URI is of no use to the reader.
            let text = match found.access {
                LocalAccess::RunsOnConnect => shorten(&found.value),
                _ => shorten(&sanitize_uri(&found.value)),
            };
            LocalAccessReview {
                key: escape(&found.field),
                access: found.access,
                text,
            }
        })
        .collect();

    lines.extend(grant.bindings.into_iter().map(|key| {
        let text = shorten(&describe_binding(&parsed.bundle.auth_profiles, entry, &key));
        LocalAccessReview {
            key,
            access: LocalAccess::AuthProfile,
            text,
        }
    }));

    lines
}

/// The auth profile the binding `key` of `entry` would use.
fn describe_binding(auth_profiles: &[AuthEntry], entry: &ConnectionEntry, key: &str) -> String {
    let bundled = |id: &str| auth_profiles.iter().find(|auth| auth.local_id == id);

    if key == MANAGED_AUTH_PROFILE {
        let Some(AccessEntry::Managed { params, .. }) = &entry.access else {
            return String::new();
        };
        return params.get(key).map_or_else(String::new, |id| {
            bundled(id).map_or_else(|| id.clone(), describe_auth_profile)
        });
    }

    match &entry.auth_ref {
        Some(auth_ref) => format!("{} ({})", auth_ref.name, auth_ref.provider_id),
        None => entry
            .auth_profile_local_id
            .as_deref()
            .and_then(bundled)
            .map(describe_auth_profile)
            .unwrap_or_default(),
    }
}

/// The provider of a bundle's auth profile and what it is set to use.
fn describe_auth_profile(auth: &AuthEntry) -> String {
    let mut fields: Vec<String> = auth
        .fields
        .iter()
        .filter(|(_, value)| !value.is_empty())
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    fields.sort_unstable();

    let profile = format!("{} ({})", auth.name, auth.provider_id);
    if fields.is_empty() {
        profile
    } else {
        format!("{profile}: {}", fields.join(", "))
    }
}

fn shorten(text: &str) -> String {
    let mut shown = escape(&text.chars().take(SHOWN_TEXT).collect::<String>());
    let hidden = text.chars().count().saturating_sub(SHOWN_TEXT);
    if hidden > 0 {
        shown.push_str(&format!("… (+{hidden})"));
    }
    shown
}

fn effective_host(entry: &ConnectionEntry, host_ref: Option<&ValueRef>) -> Option<String> {
    let field = |name: &str| {
        entry
            .local_path_fields
            .get(name)
            .or_else(|| entry.fields.get(name))
    };

    if field("use_uri").is_some_and(|value| value == "true") {
        return None;
    }

    match host_ref {
        Some(ValueRef::Literal { value }) => Some(escape(value)),
        Some(_) => None,
        None => field("host").map(|host| escape(host)),
    }
}

fn review_hook(phase: HookPhase, hook: &ConnectionHook) -> HookReview {
    let (kind, detail) = match &hook.kind {
        HookKind::Command { command, args } => {
            let mut line = quote_if_ambiguous(command);
            for arg in args {
                line.push(' ');
                line.push_str(&quote_if_ambiguous(arg));
            }
            ("command", line)
        }
        HookKind::Script {
            language,
            source,
            interpreter,
        } => {
            let interpreter = interpreter
                .clone()
                .unwrap_or_else(|| format!("{language:?}").to_lowercase());
            (
                "script",
                format!("{} {}", escape(&interpreter), describe_source(source)),
            )
        }
        HookKind::Lua { source, .. } => ("lua", describe_source(source)),
    };

    HookReview {
        phase: phase.label(),
        kind,
        detail,
    }
}

fn describe_source(source: &ScriptSource) -> String {
    match source {
        ScriptSource::Inline { content } => escape(content),
        ScriptSource::File { path } => escape(&path.to_string_lossy()),
    }
}

fn review_value_ref(key: &str, value_ref: &ValueRef) -> ValueRefReview {
    let with_json_key = |base: String, json_key: &Option<String>| match json_key {
        Some(json_key) => format!("{base} [{}]", escape(json_key)),
        None => base,
    };

    let (source, target) = match value_ref {
        ValueRef::Literal { .. } => ("literal", String::new()),
        ValueRef::Env { key } => ("env", escape(key)),
        ValueRef::Dotenv { path, key } => ("dotenv", format!("{} [{}]", escape(path), escape(key))),
        ValueRef::File { path, json_key } => ("file", with_json_key(escape(path), json_key)),
        ValueRef::Secret {
            provider,
            locator,
            json_key,
        } => (
            "secret",
            with_json_key(
                format!("{}: {}", escape(provider), escape(locator)),
                json_key,
            ),
        ),
        ValueRef::Parameter {
            provider,
            name,
            json_key,
        } => (
            "parameter",
            with_json_key(format!("{}: {}", escape(provider), escape(name)), json_key),
        ),
        ValueRef::Auth { field } => ("auth", escape(field)),
    };

    ValueRefReview {
        key: escape(key),
        source,
        target,
        reads_outside_bundle: reads_outside_bundle(value_ref),
    }
}

/// Shows one command-line word so its boundary stays visible: a word that is
/// empty or holds whitespace, a quote or a backslash is wrapped in double
/// quotes, with `"` and `\` backslash-escaped. Other words stay as written.
fn quote_if_ambiguous(word: &str) -> String {
    let ambiguous = word.is_empty()
        || word
            .chars()
            .any(|character| character.is_whitespace() || matches!(character, '"' | '\\'));
    if !ambiguous {
        return escape(word);
    }

    let mut quoted = String::from("\"");
    for character in word.chars() {
        if matches!(character, '"' | '\\') {
            quoted.push('\\');
        }
        quoted.push_str(&escape(&character.to_string()));
    }
    quoted.push('"');
    quoted
}

/// Escapes control characters and invisible or direction-changing characters
/// (newlines, bidi overrides, zero-width marks) so a displayed value cannot
/// hide or reorder what follows it. Quotes and backslashes stay as written.
pub fn escape(text: &str) -> String {
    text.chars()
        .map(|character| {
            let hidden = character.is_control()
                || matches!(
                    character,
                    '\u{200B}'..='\u{200F}'
                        | '\u{2028}'..='\u{202E}'
                        | '\u{2060}'..='\u{2069}'
                        | '\u{061C}'
                        | '\u{0085}'
                        | '\u{FEFF}'
                );
            if hidden {
                format!("\\u{{{:x}}}", u32::from(character))
            } else {
                character.to_string()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
