use std::sync::{Arc, Mutex};

use crate::{CopyStore, Marks, Messages, StoreError};

#[derive(Default)]
struct Held {
    messages: Messages,
    fail_appends: bool,
    fail_clears: bool,
    appends: usize,
}

/// Clones share one copy.
#[derive(Clone, Default)]
pub(crate) struct MemoryStore(Arc<Mutex<Held>>);

impl MemoryStore {
    pub(crate) fn messages(&self) -> Messages {
        self.0.lock().unwrap().messages.clone()
    }

    pub(crate) fn set(&self, messages: Messages) {
        self.0.lock().unwrap().messages = messages;
    }

    pub(crate) fn fail_appends(&self, fail: bool) {
        self.0.lock().unwrap().fail_appends = fail;
    }

    pub(crate) fn fail_clears(&self, fail: bool) {
        self.0.lock().unwrap().fail_clears = fail;
    }

    pub(crate) fn appends(&self) -> usize {
        self.0.lock().unwrap().appends
    }
}

impl CopyStore for MemoryStore {
    fn load(&self) -> Result<Messages, StoreError> {
        Ok(self.messages())
    }

    fn append(&self, base: &Marks, added: &Messages) -> Result<(), StoreError> {
        let mut held = self.0.lock().unwrap();

        if held.fail_appends {
            return Err(StoreError::Failed("disk full".to_owned()));
        }
        if held.messages.marks() != *base {
            return Err(StoreError::Changed);
        }

        let wrote = !added.identity.is_empty()
            || added
                .spaces
                .values()
                .any(|space| !space.entries.is_empty() || !space.commits.is_empty());
        held.messages.append(added);
        held.appends += usize::from(wrote);
        Ok(())
    }

    fn clear(&self) -> Result<(), StoreError> {
        let mut held = self.0.lock().unwrap();

        if held.fail_clears {
            return Err(StoreError::Failed("disk full".to_owned()));
        }
        held.messages = Messages::default();
        Ok(())
    }
}
