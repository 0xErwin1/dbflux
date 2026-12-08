//! The secret values one headless connect resolved, for the caller to keep
//! out of everything it prints.

use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{DbError, scrub_echoed_values};

/// Collects the secret values a connect resolves: the password from any
/// source, SSH and proxy secrets, and values a value ref resolved. Clones
/// share one list, so a caller keeps a handle while `connect` fills it, on
/// success and on failure alike.
#[derive(Clone, Default)]
pub struct SecretRegistry {
    values: Arc<Mutex<Vec<SecretString>>>,
}

impl std::fmt::Debug for SecretRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SecretRegistry")
            .field("count", &self.lock().len())
            .finish()
    }
}

impl SecretRegistry {
    /// Records a value. An empty value is ignored, because removing it would
    /// mangle every message.
    pub fn record(&self, secret: &SecretString) {
        self.record_str(secret.expose_secret());
    }

    pub fn record_str(&self, value: &str) {
        if value.is_empty() {
            return;
        }
        let mut values = self.lock();
        if values.iter().any(|known| known.expose_secret() == value) {
            return;
        }
        values.push(SecretString::from(value.to_string()));
    }

    pub fn record_optional(&self, secret: Option<&SecretString>) {
        if let Some(secret) = secret {
            self.record(secret);
        }
    }

    pub fn values(&self) -> Vec<SecretString> {
        self.lock().clone()
    }

    /// Removes every recorded value from `text`, also when it is echoed
    /// JSON-escaped.
    pub fn scrub(&self, text: &str) -> String {
        let values = self.values();
        let exposed: Vec<&str> = values.iter().map(ExposeSecret::expose_secret).collect();
        scrub_values(text, &exposed)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<SecretString>> {
        self.values.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Removes each value from `text` in its verbatim and JSON-escaped forms,
/// with `dbflux_core`'s `scrub_echoed_values`. Empty values scrub nothing.
pub fn scrub_values(text: &str, values: &[&str]) -> String {
    match scrub_echoed_values(DbError::Parse(text.to_string()), values) {
        DbError::Parse(scrubbed) => scrubbed,
        _ => text.to_string(),
    }
}
