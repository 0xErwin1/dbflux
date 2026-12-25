//! What a bundle will install on this machine, listed for the import preview.
//!
//! Hooks run code and value references read local data when a connection
//! opens. The preview lists both from the same restore functions `apply` uses,
//! so what the user reads is what gets imported.

use dbflux_core::values::ValueRef;
use dbflux_core::{ConnectionHook, DriverFormDef, HookKind, HookPhase, LocalAccess, ScriptSource};

use crate::bundle::{AccessEntry, AuthEntry, ConnectionEntry};
use crate::import::{
    MANAGED_AUTH_PROFILE, reads_outside_bundle, restore_hooks, restore_value_refs,
};

/// Characters of a field's text shown before it is cut.
const SHOWN_TEXT: usize = 200;

/// Something a connection carries that runs on connect or signs in with a
/// profile of this machine.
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
    /// Position in `Bundle::connections`, the key of
    /// `ResolutionChoices::allowed_value_refs`.
    pub connection_index: usize,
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

/// Lists everything an import would restore for `entry` that runs code or
/// reaches this machine. The review is empty when the connection carries none.
///
/// `form` is the form of the entry's driver; without one (the driver is not
/// installed, so the connection is not imported) no field is listed by it.
/// `bundle_auth_profiles` are the auth profiles the bundle itself carries.
pub fn review_connection(
    connection_index: usize,
    entry: &ConnectionEntry,
    form: Option<&DriverFormDef>,
    bundle_auth_profiles: &[AuthEntry],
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

    let local_access = review_local_access(entry, &restored_refs, form, bundle_auth_profiles);

    ConnectionReview {
        connection_index,
        name: escape(&entry.name),
        host,
        hooks,
        value_refs,
        local_access,
    }
}

fn review_local_access(
    entry: &ConnectionEntry,
    value_refs: &std::collections::HashMap<String, ValueRef>,
    form: Option<&DriverFormDef>,
    bundle_auth_profiles: &[AuthEntry],
) -> Vec<LocalAccessReview> {
    let mut texts: std::collections::BTreeMap<&str, &str> = entry
        .fields
        .iter()
        .chain(entry.local_path_fields.iter())
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    // A literal reference is what the connection ends up using.
    for (key, value_ref) in value_refs {
        if let ValueRef::Literal { value } = value_ref {
            texts.insert(key, value);
        }
    }

    let mut lines: Vec<LocalAccessReview> = texts
        .into_iter()
        .filter(|(_, text)| !text.trim().is_empty())
        .filter_map(|(key, text)| {
            Some(LocalAccessReview {
                key: escape(key),
                access: form?.local_access(key)?,
                text: shorten(text),
            })
        })
        .collect();

    let bundled = |id: &str| bundle_auth_profiles.iter().find(|auth| auth.local_id == id);
    let direct = match &entry.auth_ref {
        Some(auth_ref) => Some(format!("{} ({})", auth_ref.name, auth_ref.provider_id)),
        None => entry
            .auth_profile_local_id
            .as_deref()
            .and_then(bundled)
            .map(describe_auth_profile),
    };
    if let Some(text) = direct {
        lines.push(LocalAccessReview {
            key: "auth_profile".to_string(),
            access: LocalAccess::AuthProfile,
            text: shorten(&text),
        });
    }

    if let Some(AccessEntry::Managed { params, .. }) = &entry.access
        && let Some(id) = params.get(MANAGED_AUTH_PROFILE)
    {
        let text = bundled(id).map_or_else(|| id.clone(), describe_auth_profile);
        lines.push(LocalAccessReview {
            key: MANAGED_AUTH_PROFILE.to_string(),
            access: LocalAccess::AuthProfile,
            text: shorten(&text),
        });
    }

    lines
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
