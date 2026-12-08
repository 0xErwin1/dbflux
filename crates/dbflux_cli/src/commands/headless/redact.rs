//! The one function every message printed by a headless command passes through.

use dbflux_app::headless::SecretRegistry;
use dbflux_core::redact_uri_credentials;
use dbflux_core::secrecy::ExposeSecret;

const REPLACEMENT: &str = "[redacted]";

/// Stands in for a registered value between the passes; letters only, so it
/// is a valid URI scheme and URI user-info.
const PLACEHOLDER: &str = "dbfluxredactedvalue";

/// Removes secret values and URI credentials from the text of a message.
///
/// The secrets are the ones `connect` resolved, shared through a
/// [`SecretRegistry`], plus any the command read itself. Result rows are not
/// messages: they are printed as the driver returned them.
#[derive(Debug, Default)]
pub(super) struct Redactor {
    secrets: SecretRegistry,
}

impl Redactor {
    /// The registry to hand to `connect`, so what it resolves is removed too.
    pub(super) fn registry(&self) -> SecretRegistry {
        self.secrets.clone()
    }

    /// Registers a value to remove wherever it appears. An empty value is
    /// ignored, because removing it would mangle every message.
    pub(super) fn add_secret(&mut self, secret: &str) {
        self.secrets.record_str(secret);
    }

    /// Registered values are found in the original text and marked with a
    /// letters-only placeholder before URI credentials are removed: the whole
    /// value is covered even when it holds characters that end a URI's
    /// credentials (a space), and a value equal to a URI scheme (`postgres`)
    /// leaves a scheme the URI pass still recognizes. JSON-escaped forms are
    /// removed last.
    pub(super) fn redact(&self, text: &str) -> String {
        let values = self.secrets.values();
        let mut exposed: Vec<&str> = values
            .iter()
            .map(ExposeSecret::expose_secret)
            .filter(|value| !value.is_empty())
            .collect();
        exposed.sort_by_key(|value| std::cmp::Reverse(value.len()));

        let marked = mark_occurrences(text, &exposed);
        let without_uris = redact_uri_credentials(&marked, REPLACEMENT).0;
        self.secrets
            .scrub(&without_uris.replace(PLACEHOLDER, REPLACEMENT))
    }
}

/// Replaces every occurrence of every value with the placeholder. Occurrences
/// are found in the original text and overlapping ones are merged, so a value
/// that overlaps itself (`apassworda` in `apasswordapassworda`) is covered
/// whole instead of leaving the part an earlier match consumed.
fn mark_occurrences(text: &str, values: &[&str]) -> String {
    let mut spans: Vec<(usize, usize)> = Vec::new();
    for value in values {
        let mut from = 0;
        while let Some(offset) = text.get(from..).and_then(|rest| rest.find(value)) {
            let start = from + offset;
            spans.push((start, start + value.len()));
            // The next search starts one character later, so overlapping
            // occurrences are found too.
            from = start
                + text
                    .get(start..)
                    .and_then(|rest| rest.chars().next())
                    .map_or(1, char::len_utf8);
        }
    }
    spans.sort_unstable();

    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }

    let mut marked = String::with_capacity(text.len());
    let mut cursor = 0;
    for (start, end) in merged {
        marked.push_str(text.get(cursor..start).unwrap_or_default());
        marked.push_str(PLACEHOLDER);
        cursor = end;
    }
    marked.push_str(text.get(cursor..).unwrap_or_default());
    marked
}
