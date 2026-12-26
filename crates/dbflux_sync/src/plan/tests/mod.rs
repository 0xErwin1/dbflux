use std::collections::BTreeMap;

use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support::{self, SqlValue};
use dbflux_storage::{
    ChangeTracking, RecordContent, RemoteBatch, RemoteOp, SavedQueryContent, Snapshot,
    SnippetDraft, SyncCollection,
};
use dbflux_sync_client::records::{Record, Unread, Why};
use dbflux_sync_protocol::{CollectionName, DeviceId, LocalId, RecordHeader, RecordId};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::*;
use crate::body::{Body, FORMAT, PREFERENCES, PREFERENCES_ID};
use crate::choice::{KindPreference, KindStep, Preferences};

mod choice;
mod conflicts;
mod property;
mod simulation;
mod table;

pub(super) const SPACE: &str = "space-a";
pub(super) const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;
pub(super) const SNIPPET: SyncCollection = SyncCollection::Snippet;

pub(super) fn query_body(name: &str, sql: &str) -> Body {
    Body::Item(query_content(name, sql))
}

pub(super) fn query_content(name: &str, sql: &str) -> RecordContent {
    RecordContent::SavedSqlQuery(SavedQueryContent {
        name: name.into(),
        sql: sql.into(),
        is_favorite: false,
        created_at: "2026-01-01T00:00:00Z".into(),
    })
}

pub(super) fn snippet_content(name: &str, prefix: &str, body: &str) -> RecordContent {
    RecordContent::Snippet(SnippetDraft {
        name: name.into(),
        prefix: prefix.into(),
        language: "sql".into(),
        body: body.into(),
    })
}

pub(super) fn snippet_body(name: &str, prefix: &str, body: &str) -> Body {
    Body::Item(snippet_content(name, prefix, body))
}

fn record_id(collection: &str, id: &str) -> RecordId {
    let mut bytes = [0u8; 16];
    for (at, byte) in collection.bytes().chain([0]).chain(id.bytes()).enumerate() {
        bytes[at % 16] = bytes[at % 16].wrapping_mul(31).wrapping_add(byte);
    }
    RecordId::new(Uuid::from_bytes(bytes))
}

pub(super) fn raw_record(
    collection: &str,
    id: &str,
    format: u32,
    version: u64,
    body: Option<&[u8]>,
) -> Record {
    Record {
        record_id: record_id(collection, id),
        header: RecordHeader {
            collection: CollectionName::new(collection).expect("collection"),
            local_id: LocalId::new(id).expect("local id"),
            format,
        },
        body: body.map(|bytes| Zeroizing::new(bytes.to_vec())),
        version,
        written_by: DeviceId::new(Uuid::nil()),
        written_at_ms: 0,
    }
}

pub(super) fn record(id: &str, version: u64, body: &Body) -> Record {
    let bytes = body.encode().expect("encode");
    raw_record(body.collection(), id, FORMAT, version, Some(&bytes))
}

pub(super) fn tombstone(collection: SyncCollection, id: &str, version: u64) -> Record {
    raw_record(collection.name(), id, FORMAT, version, None)
}

pub(super) fn record_of(collection: &str, id: &str) -> String {
    record_id(collection, id).to_string()
}

/// A deterministic generator (xorshift).
pub(super) struct Dice(pub(super) u64);

impl Dice {
    pub(super) fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % limit as u64) as usize
    }

    pub(super) fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub(super) fn one<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

/// Empties a device, so that one database serves many cases.
pub(super) fn reset(device: &Device) {
    for collection in SyncCollection::ALL {
        device.tracking.disable(collection).expect("disable");
    }
    device.sql("DELETE FROM st_saved_queries", &[]);
    device.sql("DELETE FROM snp_snippets", &[]);
}

/// Every item of a device, tracked or not.
pub(super) fn contents(device: &Device) -> BTreeMap<(SyncCollection, String), RecordContent> {
    SyncCollection::ALL
        .into_iter()
        .flat_map(|kind| device.tracking.rows(kind).expect("rows"))
        .map(|row| ((row.content.collection(), row.id), row.content))
        .collect()
}

/// One installation, on its own database.
pub(super) struct Device {
    pub(super) runtime: StorageRuntime,
    pub(super) tracking: ChangeTracking,
    pub(super) name: &'static str,
    ids: u32,
}

impl Device {
    pub(super) fn off(name: &'static str) -> Self {
        let runtime = StorageRuntime::in_memory().expect("runtime");
        let tracking = runtime.change_tracking().expect("tracking");
        let device = Self {
            runtime,
            tracking,
            name,
            ids: 0,
        };
        // The seeded built-ins are replaced by the ones a test names.
        device.sql("DELETE FROM snp_snippets", &[]);
        device
    }

    /// Both kinds on, their first sync finished.
    pub(super) fn on() -> Self {
        let device = Self::first_sync();
        device.finish_first_sync();
        device
    }

    pub(super) fn first_sync() -> Self {
        let device = Self::off("laptop");
        device.enable();
        device
    }

    pub(super) fn enable(&self) {
        for collection in SyncCollection::ALL {
            self.tracking.enable(SPACE, collection, 0).expect("enable");
        }
    }

    pub(super) fn finish_first_sync(&self) {
        let enabled = self.tracking.enabled().expect("enabled");
        self.apply(&RemoteBatch {
            space_id: SPACE.into(),
            first_sync_done: enabled
                .iter()
                .map(|kind| (kind.collection, kind.generation))
                .collect(),
            ..RemoteBatch::default()
        });
    }

    pub(super) fn apply(&self, batch: &RemoteBatch) {
        self.tracking.apply(batch).expect("apply");
    }

    pub(super) fn sql(&self, sql: &str, values: &[&str]) {
        let values: Vec<SqlValue> = values.iter().map(|value| SqlValue::from(*value)).collect();
        test_support::execute(&self.runtime, sql, &values).expect("sql");
    }

    pub(super) fn query(&self, id: &str, name: &str, sql: &str) {
        self.sql(
            "INSERT INTO st_saved_queries (id, name, sql, created_at)
             VALUES (?1, ?2, ?3, '2026-01-01T00:00:00Z')",
            &[id, name, sql],
        );
    }

    pub(super) fn set_sql(&self, id: &str, sql: &str) {
        self.sql(
            "UPDATE st_saved_queries SET sql = ?2 WHERE id = ?1",
            &[id, sql],
        );
    }

    pub(super) fn delete_query(&self, id: &str) {
        self.sql("DELETE FROM st_saved_queries WHERE id = ?1", &[id]);
    }

    pub(super) fn snippet(&self, id: &str, name: &str, prefix: &str, body: &str) {
        self.sql(
            "INSERT INTO snp_snippets
                 (id, name, prefix, language, body, created_at, updated_at)
             VALUES (?1, ?2, ?3, 'sql', ?4, 0, 0)",
            &[id, name, prefix, body],
        );
    }

    pub(super) fn built_in(&self, id: &str, prefix: &str) {
        self.sql(
            "INSERT INTO snp_snippets
                 (id, name, prefix, language, body, builtin_key, created_at, updated_at)
             VALUES (?1, 'built in', ?2, 'sql', 'SELECT', ?1, 0, 0)",
            &[id, prefix],
        );
    }

    /// Stores `content` as version `version` of the account.
    pub(super) fn synced(&self, id: &str, version: i64, content: RecordContent) {
        let digest = Body::Item(content.clone()).digest().expect("digest");
        self.apply(&RemoteBatch {
            space_id: SPACE.into(),
            operations: vec![RemoteOp::Put {
                id: id.into(),
                version,
                content,
                digest: Some(digest),
                upload: false,
            }],
            resolved: self.snapshot().pending,
            ..RemoteBatch::default()
        });
    }

    pub(super) fn snapshot(&self) -> Snapshot {
        self.tracking.snapshot().expect("snapshot")
    }

    pub(super) fn plan_of(&mut self, records: &[Record], unread: &[Unread], position: u64) -> Plan {
        self.plan_with(records, unread, position, true)
    }

    pub(super) fn plan_with(
        &mut self,
        records: &[Record],
        unread: &[Unread],
        position: u64,
        choice_understood: bool,
    ) -> Plan {
        let snapshot = self.snapshot();
        let enabled = self.tracking.enabled().expect("enabled");
        let preferences = self.tracking.preferences().expect("preferences");
        let mut states = States::new();
        for record in records {
            let Some(collection) = SyncCollection::ALL
                .into_iter()
                .find(|c| c.name() == record.header.collection.as_str())
            else {
                continue;
            };
            let id = record.header.local_id.as_str();
            if let Some(state) = self.tracking.state(collection, id).expect("state") {
                states.insert((collection, id.to_string()), state);
            }
        }

        let (name, ids) = (self.name, &mut self.ids);
        plan(
            &Incoming {
                space_id: SPACE,
                records,
                unread,
                position,
                choice_understood,
            },
            &Local {
                snapshot: &snapshot,
                states: &states,
                enabled: &enabled,
                preferences,
                device_name: name,
            },
            || {
                *ids += 1;
                format!("{name}-{ids}")
            },
        )
        .expect("plan")
    }

    /// Plans and applies, as the engine does.
    pub(super) fn pull(&mut self, records: &[Record]) -> Plan {
        let plan = self.plan_of(records, &[], 7);
        self.apply(&plan.batch);
        plan
    }

    /// `(name, sql)` of each saved query by id.
    pub(super) fn queries(&self) -> BTreeMap<String, (String, String)> {
        self.tracking
            .rows(QUERY)
            .expect("rows")
            .into_iter()
            .filter_map(|record| match record.content {
                RecordContent::SavedSqlQuery(query) => Some((record.id, (query.name, query.sql))),
                RecordContent::Snippet(_) => None,
            })
            .collect()
    }

    /// The prefix of each snippet by id, built-in ones included.
    pub(super) fn prefixes(&self) -> BTreeMap<String, String> {
        let column = |sql| {
            test_support::query_column(&self.runtime, sql, &[])
                .expect("column")
                .into_iter()
                .map(|value| match value {
                    SqlValue::Text(text) => text,
                    other => panic!("not text: {other:?}"),
                })
                .collect::<Vec<_>>()
        };
        let ids = column("SELECT id FROM snp_snippets ORDER BY id");

        ids.into_iter()
            .zip(column("SELECT prefix FROM snp_snippets ORDER BY id"))
            .collect()
    }

    pub(super) fn dirty(&self, collection: SyncCollection, id: &str) -> bool {
        self.tracking
            .state(collection, id)
            .expect("state")
            .is_some_and(|state| state.dirty)
    }
}
