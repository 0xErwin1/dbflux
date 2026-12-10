//! Environment catalog writes: each change is stored first and the in-memory
//! catalog follows only once the write succeeded, so a failed write leaves
//! what the gates read untouched.

use dbflux_core::{EnvironmentRef, EnvironmentRule, EnvironmentTone};
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::environments::{EnvironmentDeleteOutcome, EnvironmentDto};
use uuid::Uuid;

use super::AppState;

impl AppState {
    /// Sets the safety rule of a known environment. Returns `Ok(false)` when
    /// the catalog does not know `reference`; nothing is written then.
    pub fn save_environment_rule(
        &mut self,
        reference: EnvironmentRef,
        rule: EnvironmentRule,
    ) -> Result<bool, StorageError> {
        let Some(definition) = self.environment_catalog.definition(reference) else {
            return Ok(false);
        };

        let row = EnvironmentDto {
            // A custom environment's row id is the bare uuid; the `custom:`
            // prefix is only for references, and upserting under it would
            // insert a second row the loader ignores.
            id: match reference {
                EnvironmentRef::BuiltIn(_) => reference.storage_id(),
                EnvironmentRef::Custom(id) => id.to_string(),
            },
            name: definition.name.clone(),
            tone: definition.tone.as_str().to_string(),
            rule: rule.as_str().to_string(),
            built_in: matches!(reference, EnvironmentRef::BuiltIn(_)),
        };
        self.storage_runtime().environments().upsert(&row)?;

        Ok(self.environment_catalog.set_rule(reference, rule))
    }

    /// Adds a custom environment, or updates the name, tone and rule of an
    /// existing one.
    pub fn save_custom_environment(
        &mut self,
        id: Uuid,
        name: String,
        tone: EnvironmentTone,
        rule: EnvironmentRule,
    ) -> Result<(), StorageError> {
        let row = EnvironmentDto {
            id: id.to_string(),
            name: Some(name.clone()),
            tone: tone.as_str().to_string(),
            rule: rule.as_str().to_string(),
            built_in: false,
        };
        self.storage_runtime().environments().upsert(&row)?;
        self.environment_catalog.upsert_custom(id, name, tone, rule);

        Ok(())
    }

    /// Deletes a custom environment. One still assigned to profiles is kept,
    /// and the outcome says how many use it.
    pub fn delete_custom_environment(
        &mut self,
        id: Uuid,
    ) -> Result<EnvironmentDeleteOutcome, StorageError> {
        let outcome = self
            .storage_runtime()
            .environments()
            .delete_custom(&id.to_string())?;

        if matches!(
            outcome,
            EnvironmentDeleteOutcome::Deleted | EnvironmentDeleteOutcome::NotFound
        ) {
            self.environment_catalog.remove_custom(id);
        }

        Ok(outcome)
    }
}
