//! What an item names of another kind, by id: a reference that may be
//! missing, because the record it names has not arrived on this desktop
//! (odd/tasks/sync-connections.md, S4).
//!
//! A synced item may name a record that is not here: a connection names its
//! SSH tunnel, its proxy, its auth profile, its folder and its environments.
//! The reference is stored and read as an id that may not resolve — never a
//! foreign key that aborts a write and never a cascade that deletes — so an
//! item whose reference is missing is kept, and:
//!
//! - [`Engine::lacking`] tells what it lacks, for the view to show it as
//!   missing and connecting to say so;
//! - [`Engine::editable`] keeps editing it read-only here until the missing
//!   piece arrives, while connecting is not gated: the connection opens with
//!   what this desktop has, and its password can be changed;
//! - when the missing piece arrives the item is whole without a new edit, and
//!   deleting a referenced piece deletes nothing else here.
//!
//! What an item names is a rule of its kind, so it is asked of its descriptor,
//! [`Kind::names`](crate::kind::Kind::names); the kinds of today name none.

use dbflux_storage::{ChangeTracking, SyncCollection, error::StorageError};

#[cfg(test)]
use dbflux_storage::{RecordContent, SavedQueryContent, Snapshot};

use crate::kind;
#[cfg(test)]
use crate::kind::Kind;
use crate::round::{Engine, RoundError};

/// What one item names of another kind, by the id of the record: a reference
/// that may be missing, because the record it names has not arrived on this
/// desktop. It is an id that may not resolve, stored and read as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ref {
    /// The kind of the record named.
    pub kind: SyncCollection,
    /// The id of the record named, which may name nothing here.
    pub id: String,
}

/// An item here and the references it names that are not here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lacking {
    /// The kind of the item.
    pub kind: SyncCollection,
    /// The id of the item.
    pub id: String,
    /// The references that are missing, in the order the item names them.
    pub missing: Vec<Ref>,
}

/// The references of one item that are not here, in the order it names them.
pub(crate) fn not_here(tracking: &ChangeTracking, names: &[Ref]) -> Result<Vec<Ref>, StorageError> {
    let mut missing = Vec::new();
    for named in names {
        if !tracking.has(named.kind, &named.id)? {
            missing.push(named.clone());
        }
    }

    Ok(missing)
}

impl Engine {
    /// The items here that are not whole: each with the references it names
    /// that are not here, for the view to show what is missing. An item that
    /// names a missing reference is kept as it is: nothing of it is refused,
    /// held or deleted, and no round fails because of it. When the missing
    /// piece arrives the item is whole, without a new edit; when one that is
    /// named is deleted elsewhere, nothing else here is deleted with it.
    ///
    /// This asks the local items only — no round, no server — so it answers
    /// with the server away, as connecting does.
    pub fn lacking(&self, tracking: &ChangeTracking) -> Result<Vec<Lacking>, RoundError> {
        let mut lacking = Vec::new();
        for kind in SyncCollection::ALL {
            for record in tracking.rows(kind)? {
                let missing = not_here(tracking, &kind::names(&record.content))?;
                if missing.is_empty() {
                    continue;
                }

                lacking.push(Lacking {
                    kind,
                    id: record.id,
                    missing,
                });
            }
        }

        Ok(lacking)
    }

    /// Whether the person can edit one item here. An item that names a
    /// reference that is missing is read-only until the piece arrives;
    /// connecting is not gated by it — the connection opens with what this
    /// desktop has, and its password can be changed. This asks the local
    /// items only, so it answers with the server away. An item that is not
    /// stored here is not this rule's to gate.
    pub fn editable(
        &self,
        tracking: &ChangeTracking,
        kind: SyncCollection,
        id: &str,
    ) -> Result<bool, RoundError> {
        let Some(record) = tracking
            .rows(kind)?
            .into_iter()
            .find(|record| record.id == id)
        else {
            return Ok(true);
        };

        Ok(not_here(tracking, &kind::names(&record.content))?.is_empty())
    }
}

/// The stand-in of a kind whose items name records of other kinds by id: what
/// the connection kind will be. Every rule of a kind is asked of its
/// descriptor, so what its items name is asked there too; the kinds of today
/// name none, which is why the tests ask of the stand-in.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ConnectionStandIn {
    inner: SavedQueryContent,
    named: Vec<Ref>,
}

#[cfg(test)]
impl ConnectionStandIn {
    /// An item that names `named`, by kind and id.
    pub(crate) fn naming(named: &[(SyncCollection, &str)]) -> Self {
        Self {
            inner: SavedQueryContent {
                name: "a connection".into(),
                sql: "SELECT 1".into(),
                is_favorite: false,
                created_at: "2026-01-01T00:00:00Z".into(),
            },
            named: named
                .iter()
                .map(|(kind, id)| Ref {
                    kind: *kind,
                    id: id.to_string(),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
impl Kind for ConnectionStandIn {
    const COLLECTION: SyncCollection = SyncCollection::SavedSqlQuery;

    fn read(bytes: &[u8]) -> Option<RecordContent> {
        SavedQueryContent::read(bytes)
    }

    fn encoded(&self) -> Result<Vec<u8>, serde_json::Error> {
        self.inner.encoded()
    }

    fn kept_out(id: &str, snapshot: &Snapshot) -> bool {
        SavedQueryContent::kept_out(id, snapshot)
    }

    fn equal_by(&self) -> [String; 4] {
        self.inner.equal_by()
    }

    fn called(&self) -> &str {
        self.inner.called()
    }

    fn conflicting_name(&mut self, device: &str) -> String {
        self.inner.conflicting_name(device)
    }

    fn names(&self) -> Vec<Ref> {
        self.named.clone()
    }
}

#[cfg(test)]
mod tests;
