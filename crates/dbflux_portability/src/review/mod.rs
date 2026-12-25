//! What a bundle will install on this machine, listed for the import preview.
//!
//! Hooks run code and value references read local data when a connection
//! opens. The preview lists both from the same restore functions `apply` uses,
//! so what the user reads is what gets imported.

use dbflux_core::values::ValueRef;
use dbflux_core::{ConnectionHook, HookKind, HookPhase, ScriptSource};

use crate::bundle::ConnectionEntry;
use crate::import::{reads_outside_bundle, restore_hooks, restore_value_refs};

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
}

impl ConnectionReview {
    pub fn is_empty(&self) -> bool {
        self.hooks.is_empty() && self.value_refs.is_empty()
    }
}

/// Lists everything `apply` would restore for `entry` that runs code or reads
/// local data. The review is empty when the connection carries neither.
pub fn review_connection(connection_index: usize, entry: &ConnectionEntry) -> ConnectionReview {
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

    ConnectionReview {
        connection_index,
        name: escape(&entry.name),
        host,
        hooks,
        value_refs,
    }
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
fn escape(text: &str) -> String {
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
