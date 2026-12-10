//! The seam the MCP layer resolves store secrets through: `dbflux_core`'s
//! `DynSecretProvider`, registered under [`STORE_PROVIDER_ID`].
//!
//! The MCP layer never learns the file format; it sees a secret provider whose
//! locators are `<profile-id>/<entry-name>`, which is also what a profile
//! copied onto the machine carries (T6). While the store is locked, every
//! resolution answers with a message that starts with `secrets_locked:`, so an
//! agent or an operator can tell the lock from every other failure.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dbflux_core::DbError;
use dbflux_core::DynSecretProvider;
use dbflux_mcp_server::state::ServerState;
use secrecy::SecretString;

use super::SecretStoreHandle;

/// The provider id a profile's value ref names to resolve through the store.
pub const STORE_PROVIDER_ID: &str = "store";

/// Adapts the shared store handle to the secret-provider trait the MCP layer
/// already resolves through.
pub struct StoreSecretProvider {
    store: SecretStoreHandle,
}

impl StoreSecretProvider {
    pub fn new(store: SecretStoreHandle) -> Self {
        Self { store }
    }
}

#[async_trait]
impl DynSecretProvider for StoreSecretProvider {
    fn provider_id(&self) -> &str {
        STORE_PROVIDER_ID
    }

    fn display_name(&self) -> &str {
        "Encrypted secret store"
    }

    /// Zero, so no decrypted secret sits in the resolver's cache: the file is
    /// re-read and one entry re-opened per resolution, which also means an
    /// entry added with `dbflux-server store set` resolves immediately.
    fn cache_ttl(&self) -> Option<Duration> {
        Some(Duration::ZERO)
    }

    async fn get_secret(
        &self,
        locator: &str,
        _json_key: Option<&str>,
    ) -> Result<SecretString, DbError> {
        let Some((profile_id, name)) = locator.split_once('/') else {
            return Err(DbError::value_resolution_failed(format!(
                "invalid_store_locator: a store secret locator must be \
                 '<profile-id>/<entry-name>'; got '{locator}'"
            )));
        };

        self.store.get(profile_id, name).map_err(|error| {
            if matches!(error, super::StoreError::Locked) {
                // The typed refusal the MCP layer surfaces verbatim.
                DbError::value_resolution_failed(error.to_string())
            } else {
                DbError::value_resolution_failed(format!(
                    "the encrypted secret store refused '{locator}': {error}"
                ))
            }
        })
    }
}

/// Registers the store into the state every connection resolves through.
///
/// The daemon calls this once at startup, next to the unlock, so the MCP layer
/// resolves `store` locators without knowing anything about the file.
pub fn register_store_provider(state: &mut ServerState, store: SecretStoreHandle) {
    let mut registry = HashMap::clone(&state.secret_provider_registry);
    registry.insert(
        STORE_PROVIDER_ID.to_string(),
        Arc::new(StoreSecretProvider::new(store)),
    );
    state.secret_provider_registry = Arc::new(registry);
}
