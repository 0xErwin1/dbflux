//! The seam the MCP layer resolves store secrets through: `dbflux_core`'s
//! `DynSecretProvider`, registered under [`STORE_PROVIDER_ID`].
//!
//! The MCP layer never learns the file format; it sees a secret provider whose
//! locators are `<profile-id>/<entry-name>`, which is also what a profile
//! copied onto the machine carries (T6). While the store is locked, every
//! resolution answers with a message that starts with `secrets_locked:`, so an
//! agent or an operator can tell the lock from every other failure.
//!
//! The provider interface hands a provider the locator, not the profile that
//! asks for it, so this provider cannot compare the locator's profile id with
//! the requester's. That binding is enforced where the daemon loads its
//! profiles ([`super::enforce_daemon_value_sources`]): a profile whose store
//! locator names another profile is refused at startup, so no resolution ever
//! carries one.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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
    lock_observed: Option<Arc<AtomicBool>>,
    /// Whether a refusal because the store cannot resolve is counted on the
    /// store handle as a refusal of the agent socket.
    counts_agent_refusals: bool,
}

impl StoreSecretProvider {
    /// The provider the agent socket resolves through: every resolution the
    /// locked or missing store refuses is counted on the handle, which is what
    /// the operator's store status reports.
    pub fn new(store: SecretStoreHandle) -> Self {
        Self {
            store,
            lock_observed: None,
            counts_agent_refusals: true,
        }
    }

    /// A provider that sets `observed` when the store refuses a resolution
    /// because it cannot resolve right now (locked, missing, replaced).
    ///
    /// The flag is the typed cause of a failed resolution: it comes from the
    /// store's own error at the moment of the refusal, so neither a later
    /// change of the store's status nor the text of a message decides it.
    pub fn observing_lock(store: SecretStoreHandle, observed: Arc<AtomicBool>) -> Self {
        Self {
            store,
            lock_observed: Some(observed),
            counts_agent_refusals: false,
        }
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
        json_key: Option<&str>,
    ) -> Result<SecretString, DbError> {
        let Some((profile_id, name)) = locator.split_once('/') else {
            return Err(DbError::value_resolution_failed(format!(
                "invalid_store_locator: a store secret locator must be \
                 '<profile-id>/<entry-name>'; got '{locator}'"
            )));
        };

        // The store holds one entry per locator; selecting a JSON field of it
        // is not something it can do, and silently handing the whole entry
        // out as that field would be worse than refusing.
        if let Some(key) = json_key {
            return Err(DbError::value_resolution_failed(format!(
                "the encrypted secret store does not select JSON fields: '{locator}' asked \
                 for '{key}'; store the selected field as its own entry"
            )));
        }

        self.store.get(profile_id, name).map_err(|error| {
            if let Some(refusal) = super::secrets_locked_message(&error) {
                if let Some(observed) = &self.lock_observed {
                    observed.store(true, Ordering::SeqCst);
                }
                if self.counts_agent_refusals {
                    self.store.note_agent_refusal();
                }
                // The typed refusal the MCP layer surfaces verbatim: the lock
                // itself, and the stale unlocked slot whose store was removed
                // or replaced — the operator's step is the same either way.
                DbError::value_resolution_failed(refusal)
            } else {
                DbError::value_resolution_failed(format!(
                    "the encrypted secret store refused '{locator}': {error}"
                ))
            }
        })
    }
}

/// Inserts the store provider into `registry` under its reserved id.
///
/// Split out of [`register_store_provider`] so the collision rule is testable
/// without a whole daemon state.
pub(crate) fn insert_store_provider(
    registry: &mut HashMap<String, Arc<dyn DynSecretProvider>>,
    store: SecretStoreHandle,
) -> Result<(), StoreProviderConflict> {
    if registry.contains_key(STORE_PROVIDER_ID) {
        return Err(StoreProviderConflict {
            message: format!(
                "an RPC secret provider is already registered under the id \
                 '{STORE_PROVIDER_ID}', which the encrypted store uses; rename the RPC \
                 service or disable it, then start the daemon again"
            ),
        });
    }
    registry.insert(
        STORE_PROVIDER_ID.to_string(),
        Arc::new(StoreSecretProvider::new(store)),
    );
    Ok(())
}

/// The daemon refuses to start rather than replace a secret provider another
/// source (an RPC service) registered under the encrypted store's id: a
/// profile's value ref must keep reaching the source it named.
#[derive(Debug)]
pub struct StoreProviderConflict {
    pub message: String,
}

impl fmt::Display for StoreProviderConflict {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for StoreProviderConflict {}

/// Registers the store into the state every connection resolves through.
///
/// The daemon calls this once at startup, next to the unlock, so the MCP layer
/// resolves `store` locators without knowing anything about the file. It
/// refuses to start when an RPC provider already claimed the store's id,
/// instead of silently changing what a profile's value ref resolves to.
pub fn register_store_provider(
    state: &mut ServerState,
    store: SecretStoreHandle,
) -> Result<(), StoreProviderConflict> {
    let mut registry = HashMap::clone(&state.secret_provider_registry);
    insert_store_provider(&mut registry, store)?;
    state.secret_provider_registry = Arc::new(registry);
    Ok(())
}
