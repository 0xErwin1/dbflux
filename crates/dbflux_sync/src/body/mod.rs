//! The bodies of the records, format 1.

use std::{borrow::Cow, fmt};

use dbflux_storage::{Digest, RecordContent, SavedQueryContent, SnippetDraft, SyncCollection};
use dbflux_sync_protocol::{DeviceName, DeviceSystem, ids::collections};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use crate::choice::{KindPreference, Preferences};

/// The body layout this build writes and reads.
pub const FORMAT: u32 = 1;
/// The collection of the record that holds the choice of kinds.
pub const PREFERENCES: &str = collections::PREFERENCES;
/// Its local id, the only one of that collection.
pub const PREFERENCES_ID: &str = "sync";

/// The collection of the names of the devices, one record for each, under its
/// device id. It is not a kind of items.
pub(crate) const DEVICE_INFO: &str = collections::DEVICE_INFO;

/// What a device says about itself. Any device of the account can write it, so
/// it is a help next to the device id and proves nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeviceInfo {
    pub name: DeviceName,
    pub system: DeviceSystem,
}

impl DeviceInfo {
    pub(crate) fn encode(&self) -> Result<Zeroizing<Vec<u8>>, serde_json::Error> {
        serde_json::to_vec(self).map(Zeroizing::new)
    }

    /// `None` for what is not format 1.
    pub(crate) fn decode(format: u32, bytes: &[u8]) -> Option<Self> {
        (format == FORMAT).then(|| strict(bytes)).flatten()
    }
}

/// What the body of a record holds.
#[derive(Clone, PartialEq, Eq)]
pub enum Body {
    Item(RecordContent),
    Preferences(Preferences),
    KindChoice {
        kind: String,
        choice: KindPreference,
    },
}

impl fmt::Debug for Body {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.collection())
    }
}

/// Why a record that opens is not used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotUnderstood {
    UnknownCollection,
    NewerFormat,
    /// It is not what format 1 of its collection says, or storage would not
    /// keep it as it is.
    Invalid,
}

impl Body {
    pub fn collection(&self) -> &'static str {
        match self {
            Self::Item(content) => content.collection().name(),
            Self::Preferences(_) | Self::KindChoice { .. } => PREFERENCES,
        }
    }

    pub fn encode(&self) -> Result<Zeroizing<Vec<u8>>, serde_json::Error> {
        let bytes = match self {
            Self::Item(RecordContent::SavedSqlQuery(query)) => {
                serde_json::to_vec(&SavedQueryBody {
                    name: Cow::Borrowed(&query.name),
                    sql: Cow::Borrowed(&query.sql),
                    is_favorite: query.is_favorite,
                    created_at: Cow::Borrowed(&query.created_at),
                })?
            }
            Self::Item(RecordContent::Snippet(snippet)) => serde_json::to_vec(&SnippetBody {
                name: Cow::Borrowed(&snippet.name),
                prefix: Cow::Borrowed(&snippet.prefix),
                language: Cow::Borrowed(&snippet.language),
                body: Cow::Borrowed(&snippet.body),
            })?,
            Self::Preferences(preferences) => serde_json::to_vec(preferences)?,
            Self::KindChoice { choice, .. } => serde_json::to_vec(choice)?,
        };

        Ok(Zeroizing::new(bytes))
    }

    /// The body of a record that is not deleted, from its header and bytes.
    pub fn decode(collection: &str, format: u32, bytes: &[u8]) -> Result<Self, NotUnderstood> {
        let id = if collection == PREFERENCES {
            PREFERENCES_ID
        } else {
            ""
        };
        Self::decode_record(collection, id, format, bytes)
    }

    /// The body of a record that is not deleted, with its local id.
    pub fn decode_record(
        collection: &str,
        local_id: &str,
        format: u32,
        bytes: &[u8],
    ) -> Result<Self, NotUnderstood> {
        check_header(collection, format)?;

        if collection == PREFERENCES {
            if local_id == PREFERENCES_ID {
                return strict(bytes)
                    .filter(Preferences::has_valid_counters)
                    .map(Self::Preferences)
                    .ok_or(NotUnderstood::Invalid);
            }
            let kind = local_id
                .strip_prefix(PREFERENCES_ID)
                .and_then(|rest| rest.strip_prefix(':'))
                .filter(|kind| !kind.is_empty())
                .ok_or(NotUnderstood::Invalid)?;
            let choice: KindPreference = strict(bytes).ok_or(NotUnderstood::Invalid)?;
            if !choice.has_valid_counter() {
                return Err(NotUnderstood::Invalid);
            }
            return Ok(Self::KindChoice {
                kind: kind.to_string(),
                choice,
            });
        }

        let body = if collection == SyncCollection::SavedSqlQuery.name() {
            strict(bytes).map(|query: SavedQueryBody<'static>| {
                Self::Item(RecordContent::SavedSqlQuery(SavedQueryContent {
                    name: query.name.into_owned(),
                    sql: query.sql.into_owned(),
                    is_favorite: query.is_favorite,
                    created_at: query.created_at.into_owned(),
                }))
            })
        } else {
            strict(bytes).and_then(snippet)
        };

        body.ok_or(NotUnderstood::Invalid)
    }

    /// SHA-256 of the collection and the encoded body.
    pub fn digest(&self) -> Result<Digest, serde_json::Error> {
        let mut hash = Sha256::new();
        hash.update(self.collection());
        // No collection name holds it, so the two parts cannot run together.
        hash.update([0]);
        hash.update(self.encode()?.as_slice());

        Ok(hash.finalize().into())
    }
}

/// Whether this build knows the collection and the layout of a record.
pub(crate) fn check_header(collection: &str, format: u32) -> Result<(), NotUnderstood> {
    let known = collection == PREFERENCES
        || SyncCollection::ALL
            .iter()
            .any(|kind| kind.name() == collection);

    match format {
        _ if !known => Err(NotUnderstood::UnknownCollection),
        FORMAT => Ok(()),
        newer if newer > FORMAT => Err(NotUnderstood::NewerFormat),
        _ => Err(NotUnderstood::Invalid),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedQueryBody<'a> {
    name: Cow<'a, str>,
    sql: Cow<'a, str>,
    is_favorite: bool,
    created_at: Cow<'a, str>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnippetBody<'a> {
    name: Cow<'a, str>,
    prefix: Cow<'a, str>,
    language: Cow<'a, str>,
    body: Cow<'a, str>,
}

fn strict<T: Serialize + DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    let body: T = serde_json::from_slice(bytes).ok()?;
    let written: serde_json::Value = serde_json::from_slice(bytes).ok()?;

    // serde also reads a struct from an array, which is not format 1.
    (written == serde_json::to_value(&body).ok()?).then_some(body)
}

/// Only what storage keeps unchanged. A prefix that begins with a control
/// character is refused too: storage parks prefixes under one while it applies a
/// batch.
fn snippet(snippet: SnippetBody<'static>) -> Option<Body> {
    let draft = SnippetDraft {
        name: snippet.name.into_owned(),
        prefix: snippet.prefix.into_owned(),
        language: snippet.language.into_owned(),
        body: snippet.body.into_owned(),
    };
    let storable = draft.validate().is_ok_and(|stored| stored == draft)
        && !draft.prefix.starts_with(char::is_control);

    storable.then_some(Body::Item(RecordContent::Snippet(draft)))
}

#[cfg(test)]
mod tests;
