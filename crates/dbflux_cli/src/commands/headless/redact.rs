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

        let mut marked = text.to_string();
        for value in exposed {
            marked = marked.replace(value, PLACEHOLDER);
        }
        let without_uris = redact_uri_credentials(&marked, REPLACEMENT).0;
        self.secrets
            .scrub(&without_uris.replace(PLACEHOLDER, REPLACEMENT))
    }
}
