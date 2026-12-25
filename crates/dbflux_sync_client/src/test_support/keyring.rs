//! A keyring and a flow store in memory, which can be made to fail.

use std::{collections::BTreeMap, sync::Mutex};

use zeroize::Zeroizing;

use crate::{FlowStore, KeyRef, Keyring, KeyringError, Saved, StoreError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    Missing,
    Locked,
    /// Writes report success and keep nothing.
    LosesWrites,
    /// Gives another value than the one stored.
    Garbles,
}

#[derive(Default)]
struct Ring {
    entries: BTreeMap<String, String>,
    /// The calls left before the fault, and the fault.
    fault: Option<(usize, Fault)>,
}

#[derive(Default)]
pub(crate) struct MemoryKeyring(Mutex<Ring>);

impl MemoryKeyring {
    /// From the call after the next `left` on, until healed.
    pub(crate) fn fail_after(&self, left: usize, fault: Fault) {
        self.0.lock().unwrap().fault = Some((left, fault));
    }

    pub(crate) fn heal(&self) {
        self.0.lock().unwrap().fault = None;
    }

    pub(crate) fn names(&self) -> Vec<String> {
        self.0.lock().unwrap().entries.keys().cloned().collect()
    }

    pub(crate) fn values(&self) -> Vec<String> {
        self.0.lock().unwrap().entries.values().cloned().collect()
    }

    /// Puts the same value under every name.
    pub(crate) fn replace_all(&self, value: &str) {
        for held in self.0.lock().unwrap().entries.values_mut() {
            *held = value.to_owned();
        }
    }

    fn call(&self) -> Result<(std::sync::MutexGuard<'_, Ring>, Option<Fault>), KeyringError> {
        let mut ring = self.0.lock().unwrap();
        let fault = match &mut ring.fault {
            Some((0, fault)) => Some(*fault),
            Some((left, _)) => {
                *left -= 1;
                None
            }
            None => None,
        };

        match fault {
            Some(Fault::Missing) => Err(KeyringError::Unavailable),
            Some(Fault::Locked) => Err(KeyringError::Locked),
            fault => Ok((ring, fault)),
        }
    }
}

impl Keyring for MemoryKeyring {
    fn store(&self, key: &KeyRef, secret: &str) -> Result<(), KeyringError> {
        let (mut ring, fault) = self.call()?;

        if fault != Some(Fault::LosesWrites) {
            ring.entries.insert(key.name(), secret.to_owned());
        }
        Ok(())
    }

    fn load(&self, key: &KeyRef) -> Result<Zeroizing<String>, KeyringError> {
        let (ring, fault) = self.call()?;
        let held = ring
            .entries
            .get(&key.name())
            .ok_or(KeyringError::NotFound)?;

        Ok(Zeroizing::new(match fault {
            Some(Fault::Garbles) => format!("{held}x"),
            _ => held.clone(),
        }))
    }

    fn delete(&self, key: &KeyRef) -> Result<(), KeyringError> {
        let (mut ring, _) = self.call()?;

        ring.entries
            .remove(&key.name())
            .map(drop)
            .ok_or(KeyringError::NotFound)
    }
}

#[derive(Default)]
struct Held {
    /// As an application would keep it.
    json: Option<String>,
    /// The saves left before every further one fails.
    fail_after: Option<usize>,
}

#[derive(Default)]
pub(crate) struct MemoryFlows(Mutex<Held>);

impl MemoryFlows {
    pub(crate) fn json(&self) -> String {
        self.0.lock().unwrap().json.clone().unwrap_or_default()
    }

    pub(crate) fn fail_saves_after(&self, left: Option<usize>) {
        self.0.lock().unwrap().fail_after = left;
    }
}

impl FlowStore for MemoryFlows {
    fn load(&self) -> Result<Saved, StoreError> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .json
            .as_deref()
            .map(|json| serde_json::from_str(json).unwrap())
            .unwrap_or_default())
    }

    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError> {
        let mut held = self.0.lock().unwrap();
        let current: Saved = held
            .json
            .as_deref()
            .map(|json| serde_json::from_str(json).unwrap())
            .unwrap_or_default();
        if current != *base {
            return Err(StoreError::Changed);
        }

        match &mut held.fail_after {
            Some(0) => return Err(StoreError::Failed("disk full".to_owned())),
            Some(left) => *left -= 1,
            None => {}
        }
        held.json = Some(serde_json::to_string(saved).unwrap());
        Ok(())
    }
}
