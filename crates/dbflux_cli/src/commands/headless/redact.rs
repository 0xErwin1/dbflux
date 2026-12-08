//! The one function every message printed by a headless command passes through.

use dbflux_core::redact_uri_credentials;

const REPLACEMENT: &str = "[redacted]";

/// Removes secret values and URI credentials from the text of a message.
///
/// Result rows are not messages: they are printed as the driver returned them.
#[derive(Debug, Default)]
pub(super) struct Redactor {
    secrets: Vec<String>,
}

impl Redactor {
    /// Registers a value to remove wherever it appears. An empty value is
    /// ignored, because removing it would mangle every message.
    pub(super) fn add_secret(&mut self, secret: &str) {
        if secret.is_empty() || self.secrets.iter().any(|known| known == secret) {
            return;
        }
        self.secrets.push(secret.to_string());
        // Longest first, so a secret that contains another is removed whole.
        self.secrets
            .sort_by_key(|known| std::cmp::Reverse(known.len()));
    }

    pub(super) fn redact(&self, text: &str) -> String {
        let without_secrets = self.secrets.iter().fold(text.to_string(), |text, secret| {
            text.replace(secret.as_str(), REPLACEMENT)
        });
        redact_uri_credentials(&without_secrets, REPLACEMENT).0
    }
}
