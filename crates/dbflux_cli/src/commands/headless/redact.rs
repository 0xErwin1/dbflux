//! The one function every message printed by a headless command passes through.

use dbflux_app::headless::SecretRegistry;
use dbflux_core::redact_uri_credentials;

const REPLACEMENT: &str = "[redacted]";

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

    pub(super) fn redact(&self, text: &str) -> String {
        redact_uri_credentials(&self.secrets.scrub(text), REPLACEMENT).0
    }
}
