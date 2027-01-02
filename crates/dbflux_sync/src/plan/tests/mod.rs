use std::collections::BTreeMap;

use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support::{self, SqlValue};
use dbflux_storage::{
    ChangeTracking, PreferenceRecord, PreferencesState, RecordContent, RemoteBatch, RemoteOp,
    SavedQueryContent, Snapshot, SnippetDraft, SshTunnelAuth, SshTunnelContent, SyncCollection,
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

pub(crate) use simulation::Book;

pub(crate) const SPACE: &str = "space-a";
pub(crate) const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;
pub(crate) const SNIPPET: SyncCollection = SyncCollection::Snippet;

pub(crate) fn query_body(name: &str, sql: &str) -> Body {
    Body::Item(query_content(name, sql))
}

pub(crate) fn query_content(name: &str, sql: &str) -> RecordContent {
    RecordContent::SavedSqlQuery(SavedQueryContent {
        name: name.into(),
        sql: sql.into(),
        is_favorite: false,
        created_at: "2026-01-01T00:00:00Z".into(),
    })
}

pub(crate) fn snippet_content(name: &str, prefix: &str, body: &str) -> RecordContent {
    RecordContent::Snippet(SnippetDraft {
        name: name.into(),
        prefix: prefix.into(),
        language: "sql".into(),
        body: body.into(),
    })
}

pub(crate) fn tunnel_content(name: &str, host: &str) -> RecordContent {
    RecordContent::SshTunnel(SshTunnelContent {
        name: name.into(),
        host: host.into(),
        port: 22,
        user: "me".into(),
        auth: SshTunnelAuth::Key,
        save_secret: true,
    })
}

pub(crate) fn snippet_body(name: &str, prefix: &str, body: &str) -> Body {
    Body::Item(snippet_content(name, prefix, body))
}

fn record_id(collection: &str, id: &str) -> RecordId {
    let mut bytes = [0u8; 16];
    for (at, byte) in collection.bytes().chain([0]).chain(id.bytes()).enumerate() {
        bytes[at % 16] = bytes[at % 16].wrapping_mul(31).wrapping_add(byte);
    }
    RecordId::new(Uuid::from_bytes(bytes))
}

pub(crate) fn raw_record(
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

pub(crate) fn record(id: &str, version: u64, body: &Body) -> Record {
    let bytes = body.encode().expect("encode");
    raw_record(body.collection(), id, FORMAT, version, Some(&bytes))
}

pub(crate) fn tombstone(collection: SyncCollection, id: &str, version: u64) -> Record {
    raw_record(collection.name(), id, FORMAT, version, None)
}

/// What storage keeps of the preferences record at `version`.
pub(crate) fn saved_choice(version: i64, body: &Body) -> PreferencesState {
    PreferencesState {
        version,
        digest: body.digest().expect("digest"),
        body: String::from_utf8(body.encode().expect("encode").to_vec()).expect("text"),
    }
}

pub(crate) fn record_of(collection: &str, id: &str) -> String {
    record_id(collection, id).to_string()
}

/// A deterministic generator (xorshift).
pub(crate) struct Dice(pub(crate) u64);

impl Dice {
    pub(crate) fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % limit as u64) as usize
    }

    pub(crate) fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub(crate) fn one<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

/// Empties a device, so that one database serves many cases.
pub(crate) fn reset(device: &Device) {
    for collection in SyncCollection::ALL {
        device.tracking.disable(collection).expect("disable");
    }
    device.sql("DELETE FROM st_saved_queries", &[]);
    device.sql("DELETE FROM snp_snippets", &[]);
    device.sql("DELETE FROM cfg_ssh_tunnel_profiles", &[]);
}

/// Every item of a device, tracked or not.
pub(crate) fn contents(device: &Device) -> BTreeMap<(SyncCollection, String), RecordContent> {
    SyncCollection::ALL
        .into_iter()
        .flat_map(|kind| device.tracking.rows(kind).expect("rows"))
        .map(|row| ((row.content.collection(), row.id), row.content))
        .collect()
}

/// One installation, on its own database.
pub(crate) struct Device {
    pub(crate) runtime: StorageRuntime,
    pub(crate) tracking: ChangeTracking,
    pub(crate) name: &'static str,
    ids: u32,
}

impl Device {
    pub(crate) fn off(name: &'static str) -> Self {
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

    /// The same database through another connection, as a second process or a
    /// writer beside the engine has it.
    pub(crate) fn shadow(&self) -> Self {
        let runtime =
            StorageRuntime::for_path(self.runtime.dbflux_db_path().to_path_buf()).expect("runtime");
        let tracking = runtime.change_tracking().expect("tracking");

        Self {
            runtime,
            tracking,
            name: self.name,
            ids: 0,
        }
    }

    /// Both kinds on, their first sync finished.
    pub(crate) fn on() -> Self {
        let device = Self::first_sync();
        device.finish_first_sync();
        device
    }

    pub(crate) fn first_sync() -> Self {
        let device = Self::off("laptop");
        device.enable();
        device
    }

    pub(crate) fn enable(&self) {
        for collection in SyncCollection::FIRST {
            self.tracking.enable(SPACE, collection, 0).expect("enable");
        }
    }

    pub(crate) fn finish_first_sync(&self) {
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

    pub(crate) fn apply(&self, batch: &RemoteBatch) {
        self.tracking.apply(batch).expect("apply");
    }

    pub(crate) fn sql(&self, sql: &str, values: &[&str]) {
        let values: Vec<SqlValue> = values.iter().map(|value| SqlValue::from(*value)).collect();
        test_support::execute(&self.runtime, sql, &values).expect("sql");
    }

    pub(crate) fn query(&self, id: &str, name: &str, sql: &str) {
        self.sql(
            "INSERT INTO st_saved_queries (id, name, sql, created_at)
             VALUES (?1, ?2, ?3, '2026-01-01T00:00:00Z')",
            &[id, name, sql],
        );
    }

    pub(crate) fn set_sql(&self, id: &str, sql: &str) {
        self.sql(
            "UPDATE st_saved_queries SET sql = ?2 WHERE id = ?1",
            &[id, sql],
        );
    }

    pub(crate) fn delete_query(&self, id: &str) {
        self.sql("DELETE FROM st_saved_queries WHERE id = ?1", &[id]);
    }

    pub(crate) fn snippet(&self, id: &str, name: &str, prefix: &str, body: &str) {
        self.sql(
            "INSERT INTO snp_snippets
                 (id, name, prefix, language, body, created_at, updated_at)
             VALUES (?1, ?2, ?3, 'sql', ?4, 0, 0)",
            &[id, name, prefix, body],
        );
    }

    /// A tunnel with a key, as its path is here only.
    pub(crate) fn tunnel(&self, id: &str, name: &str, host: &str) {
        self.sql(
            "INSERT INTO cfg_ssh_tunnel_profiles (id, name, host, user, auth_method)
             VALUES (?1, ?2, ?3, 'me', 'key')",
            &[id, name, host],
        );
    }

    /// Turns tunnels on too, which [`Self::enable`] leaves off.
    pub(crate) fn enable_tunnels(&self) {
        self.tracking
            .enable(SPACE, SyncCollection::SshTunnel, 0)
            .expect("enable");
    }

    pub(crate) fn built_in(&self, id: &str, prefix: &str) {
        self.sql(
            "INSERT INTO snp_snippets
                 (id, name, prefix, language, body, builtin_key, created_at, updated_at)
             VALUES (?1, 'built in', ?2, 'sql', 'SELECT', ?1, 0, 0)",
            &[id, prefix],
        );
    }

    /// Stores `content` as version `version` of the account.
    pub(crate) fn synced(&self, id: &str, version: i64, content: RecordContent) {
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

    pub(crate) fn snapshot(&self) -> Snapshot {
        self.tracking.snapshot(&[]).expect("snapshot")
    }

    pub(crate) fn saved_preferences(&self) -> Vec<PreferenceRecord> {
        let mut records = Vec::new();
        if let Some(state) = self.tracking.preferences().expect("preferences") {
            records.push(PreferenceRecord {
                record_id: "sync".into(),
                state,
            });
        }
        records
    }

    pub(crate) fn plan_of(&mut self, records: &[Record], unread: &[Unread], position: u64) -> Plan {
        self.plan_with(records, unread, position, true)
    }

    pub(crate) fn plan_with(
        &mut self,
        records: &[Record],
        unread: &[Unread],
        position: u64,
        choice_understood: bool,
    ) -> Plan {
        let snapshot = self.snapshot();
        let enabled = self.tracking.enabled().expect("enabled");
        let preferences = self.saved_preferences();
        let (name, ids) = (self.name, &mut self.ids);
        plan(
            &Incoming {
                space_id: SPACE,
                records,
                unread,
                position,
                choice_understood,
                not_understood: &[],
            },
            &Local {
                snapshot: &snapshot,
                enabled: &enabled,
                preferences: &preferences,
                directions: &[],
                device_name: name,
            },
            || {
                *ids += 1;
                format!("{name}-{ids}")
            },
        )
        .expect("plan")
    }

    pub(crate) fn plan_kinds(
        &mut self,
        records: &[Record],
        unread: &[Unread],
        position: u64,
        choice_understood: bool,
        kinds: &[&'static str],
        preference_records: &[PreferenceRecord],
    ) -> Plan {
        let snapshot = self.snapshot();
        let enabled = self.tracking.enabled().expect("enabled");
        let (name, ids) = (self.name, &mut self.ids);
        super::plan_with_kinds(
            &Incoming {
                space_id: SPACE,
                records,
                unread,
                position,
                choice_understood,
                not_understood: &[],
            },
            &Local {
                snapshot: &snapshot,
                enabled: &enabled,
                preferences: preference_records,
                directions: &[],
                device_name: name,
            },
            kinds,
            || {
                *ids += 1;
                format!("{name}-{ids}")
            },
        )
        .expect("plan")
    }

    /// Plans and applies, as the engine does.
    pub(crate) fn pull(&mut self, records: &[Record]) -> Plan {
        let plan = self.plan_of(records, &[], 7);
        self.apply(&plan.batch);
        plan
    }

    /// `(name, sql)` of each saved query by id.
    pub(crate) fn queries(&self) -> BTreeMap<String, (String, String)> {
        self.tracking
            .rows(QUERY)
            .expect("rows")
            .into_iter()
            .filter_map(|record| match record.content {
                RecordContent::SavedSqlQuery(query) => Some((record.id, (query.name, query.sql))),
                RecordContent::Snippet(_) | RecordContent::SshTunnel(_) => None,
            })
            .collect()
    }

    /// The prefix of each snippet by id, built-in ones included.
    pub(crate) fn prefixes(&self) -> BTreeMap<String, String> {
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

    pub(crate) fn dirty(&self, collection: SyncCollection, id: &str) -> bool {
        self.tracking
            .state(collection, id)
            .expect("state")
            .is_some_and(|state| state.dirty)
    }
}
