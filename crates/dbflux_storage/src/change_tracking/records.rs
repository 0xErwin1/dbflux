//! The synced items as plain values, and the operations that apply remote ones.

use rusqlite::{Connection, Row};

use super::collections::SyncCollection;
use super::{Digest, PendingChange};
use crate::error::StorageError;
use crate::repositories::snp_snippets::SnippetDraft;

/// The synced fields of a saved SQL query. Its connection and folder are not
/// synced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SavedQueryContent {
    pub name: String,
    pub sql: String,
    pub is_favorite: bool,
    pub created_at: String,
}

/// The synced fields of an SSH tunnel. The path of its key, its alias in the
/// SSH configuration and its secrets belong to each desktop and are not synced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SshTunnelContent {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub auth: SshTunnelAuth,
    /// Whether the secret is kept in the keyring, not the secret.
    pub save_secret: bool,
}

/// How a tunnel proves who connects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SshTunnelAuth {
    Password,
    Key,
}

impl SshTunnelAuth {
    /// As the column and the record hold it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Password => "password",
            Self::Key => "key",
        }
    }

    /// `None` for a method this build does not know.
    pub fn from_name(name: &str) -> Option<Self> {
        [Self::Password, Self::Key]
            .into_iter()
            .find(|auth| auth.as_str() == name)
    }
}

/// The synced fields of one item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordContent {
    SavedSqlQuery(SavedQueryContent),
    Snippet(SnippetDraft),
    SshTunnel(SshTunnelContent),
}

impl RecordContent {
    pub fn collection(&self) -> SyncCollection {
        match self {
            Self::SavedSqlQuery(_) => SyncCollection::SavedSqlQuery,
            Self::Snippet(_) => SyncCollection::Snippet,
            Self::SshTunnel(_) => SyncCollection::SshTunnel,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub id: String,
    pub content: RecordContent,
}

/// An item of a tracked collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedItem {
    pub record: Record,
    /// The version last synced, 0 if never.
    pub version: i64,
    /// Of the content last synced, `None` at version 0 and if the synced
    /// version is a deletion.
    pub digest: Option<Digest>,
}

/// A synced deletion with nothing left to push: the item has no row and no
/// pending change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteMark {
    pub collection: SyncCollection,
    pub record_id: String,
    pub version: i64,
    /// Of what the feed holds at `version`, `None` for a deletion.
    pub digest: Option<Digest>,
}

/// The tracking state of one record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordState {
    pub synced_version: i64,
    /// Of the content at `synced_version`, `None` at version 0 and if that
    /// version is a deletion.
    pub digest: Option<Digest>,
    pub dirty: bool,
    pub deleted: bool,
    pub change_counter: i64,
}

/// A tracked collection and the choice counter it was enabled with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnabledCollection {
    pub collection: SyncCollection,
    pub generation: i64,
    /// Whether a batch has ended the first sync of this collection.
    pub first_sync_done: bool,
}

/// The items, their unsynced changes and delete marks, as of one moment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub items: Vec<TrackedItem>,
    pub pending: Vec<PendingChange>,
    pub delete_marks: Vec<DeleteMark>,
    /// The prefixes the built-in snippets hold, which an incoming snippet has
    /// to know. Empty while snippets are neither tracked nor previewed.
    pub built_ins: Vec<BuiltInPrefix>,
}

/// The prefix a built-in snippet holds in its language.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltInPrefix {
    pub id: String,
    pub language: String,
    pub prefix: String,
}

/// One write of [`super::ChangeTracking::apply`]. An id is the target of one
/// operation of a batch only, except that a `Put` may follow the `Rename` that
/// gave an item that id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteOp {
    /// Stores `content` under `id` as of the feed's `version`, inserting or
    /// updating. With `upload`, `content` differs from what the feed holds and
    /// the record stays pending.
    Put {
        id: String,
        version: i64,
        content: RecordContent,
        /// Of what the feed holds at `version`, which with `upload` is not
        /// `content`. `None` if that is a deletion.
        digest: Option<Digest>,
        upload: bool,
    },
    /// Removes the item and keeps its delete mark.
    Delete {
        collection: SyncCollection,
        id: String,
        version: i64,
    },
    /// The local item takes another id and keeps everything else. It is at
    /// version 0 of that id, and pending unless a `Put` follows. Without the
    /// `Put`, an id that has a state is refused. No change of the collection
    /// read before the batch matches afterwards: take a new snapshot.
    Rename {
        collection: SyncCollection,
        from: String,
        to: String,
    },
    /// Stores a new item that has to go up. A saved query takes the connection
    /// and folder of `local_values_of`, and an SSH tunnel its key path and SSH
    /// configuration alias. `local_values_of` has to be stored under that id
    /// once the renames of the batch are done.
    Add {
        id: String,
        content: RecordContent,
        local_values_of: Option<String>,
    },
    /// Moves the synced version and digest of a record that has a state, and
    /// nothing else: not the item, not whether it is pending or deleted, not
    /// what a change read before matches. For a version of the feed that holds
    /// what was last synced. It loses nothing, so it is allowed on a record
    /// with an unsynced change that is not in `resolved`.
    Raise {
        collection: SyncCollection,
        id: String,
        version: i64,
        /// Of what the feed holds at `version`, `None` if that is a deletion.
        digest: Option<Digest>,
    },
    /// Changes the prefix of a built-in snippet, which is never synced. The
    /// new prefix has to be free before the batch: one that the same batch
    /// frees is refused.
    RenameBuiltIn { id: String, prefix: String },
}

impl RemoteOp {
    /// The collection, the id written and, for a rename, the id taken.
    pub(super) fn targets(&self) -> (SyncCollection, &str, Option<&str>) {
        match self {
            Self::Put { id, content, .. } | Self::Add { id, content, .. } => {
                (content.collection(), id, None)
            }
            Self::Delete { collection, id, .. } | Self::Raise { collection, id, .. } => {
                (*collection, id, None)
            }
            Self::Rename {
                collection,
                from,
                to,
            } => (*collection, from, Some(to)),
            Self::RenameBuiltIn { id, .. } => (SyncCollection::Snippet, id, None),
        }
    }
}

/// What one pull changes, applied as a whole or not at all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteBatch {
    /// The space the pull was made from.
    pub space_id: String,
    pub feed_position: i64,
    pub operations: Vec<RemoteOp>,
    /// The unsynced changes the caller has merged into `operations`. A record
    /// that changed again after its entry was read, or whose collection was
    /// turned off, forgotten, had a rename or lost a snippet to the built-in
    /// ones since, is still refused.
    pub resolved: Vec<PendingChange>,
    /// Records of the feed that this pull could not use.
    pub unread: Vec<String>,
    /// Records that were unread and need not be asked for again.
    pub settled: Vec<String>,
    /// Collections whose first sync ends with this batch.
    /// Each with the generation it was synced with: one that is not the
    /// current one of its collection refuses the batch.
    pub first_sync_done: Vec<(SyncCollection, i64)>,
}

pub(super) fn read(
    conn: &Connection,
    collection: SyncCollection,
) -> Result<Vec<Record>, StorageError> {
    select(conn, collection, "", "", |_, record| Ok(record))
}

/// How many rows [`read`] gives.
pub(super) fn count(conn: &Connection, collection: SyncCollection) -> Result<usize, StorageError> {
    let definition = collection.definition();
    let count: i64 = conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM {table} WHERE {filter}",
            table = definition.table,
            filter = definition.filter(definition.table),
        ),
        [],
        |row| row.get(0),
    )?;

    Ok(usize::try_from(count).unwrap_or_default())
}

/// Whether a record of `collection` with this id is stored here, tracked or
/// not: the question a reference that may be missing asks.
pub(super) fn has(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
) -> Result<bool, StorageError> {
    let definition = collection.definition();
    let here: bool = conn.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {table} WHERE {id} = ?1 AND {filter})",
            table = definition.table,
            id = definition.id_column,
            filter = definition.filter(definition.table),
        ),
        [id],
        |row| row.get(0),
    )?;

    Ok(here)
}

/// [`read`] with the digest of each state, for a tracked collection.
pub(super) fn read_tracked(
    conn: &Connection,
    collection: SyncCollection,
) -> Result<Vec<TrackedItem>, StorageError> {
    let definition = collection.definition();
    let state = format!(
        "LEFT JOIN syn_records ON space_id = (SELECT space_id FROM syn_meta)
             AND collection = '{name}' AND record_id = {table}.{id}",
        name = definition.name,
        table = definition.table,
        id = definition.id_column,
    );

    select(
        conn,
        collection,
        ", digest, synced_version",
        &state,
        |row, record| {
            Ok(TrackedItem {
                record,
                digest: row.get("digest")?,
                version: row
                    .get::<_, Option<i64>>("synced_version")?
                    .unwrap_or_default(),
            })
        },
    )
}

/// The items of a collection that is off, as enabling it would give them.
pub(super) fn read_untracked(
    conn: &Connection,
    collection: SyncCollection,
) -> Result<Vec<TrackedItem>, StorageError> {
    select(conn, collection, "", "", |_, record| {
        Ok(TrackedItem {
            record,
            version: 0,
            digest: None,
        })
    })
}

pub(super) fn read_delete_marks(
    conn: &Connection,
    collection: SyncCollection,
) -> Result<Vec<DeleteMark>, StorageError> {
    let mut statement = conn.prepare(
        "SELECT record_id, synced_version, digest FROM syn_records
         WHERE space_id = (SELECT space_id FROM syn_meta)
           AND collection = ?1 AND deleted = 1 AND dirty = 0
         ORDER BY record_id",
    )?;

    let marks = statement
        .query_map([collection.name()], |row| {
            Ok(DeleteMark {
                collection,
                record_id: row.get(0)?,
                version: row.get(1)?,
                digest: row.get(2)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(marks)
}

/// The items of `collection`, each mapped from its record and its row, which
/// has `more` after the columns of the record.
fn select<T>(
    conn: &Connection,
    collection: SyncCollection,
    more: &str,
    join: &str,
    item: impl Fn(&Row<'_>, Record) -> rusqlite::Result<T>,
) -> Result<Vec<T>, StorageError> {
    let definition = collection.definition();
    let (columns, content): (_, fn(&Row<'_>) -> rusqlite::Result<RecordContent>) = match collection
    {
        SyncCollection::SavedSqlQuery => ("name, sql, is_favorite, created_at", saved_query),
        SyncCollection::Snippet => ("name, prefix, language, body", snippet),
        SyncCollection::SshTunnel => (
            "name, host, port, user, auth_method, save_secret",
            ssh_tunnel,
        ),
    };

    let mut statement = conn.prepare(&format!(
        "SELECT {id}, {columns}{more} FROM {table} {join} WHERE {filter} ORDER BY {id}",
        id = definition.id_column,
        table = definition.table,
        filter = definition.filter(definition.table),
    ))?;

    let items = statement
        .query_map([], |row| {
            let record = Record {
                id: row.get(0)?,
                content: content(row)?,
            };
            item(row, record)
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(items)
}

pub(super) fn read_built_ins(conn: &Connection) -> Result<Vec<BuiltInPrefix>, StorageError> {
    let mut statement = conn.prepare(
        "SELECT id, language, prefix FROM snp_snippets WHERE builtin_key IS NOT NULL ORDER BY id",
    )?;

    let built_ins = statement
        .query_map([], |row| {
            Ok(BuiltInPrefix {
                id: row.get(0)?,
                language: row.get(1)?,
                prefix: row.get(2)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(built_ins)
}

fn saved_query(row: &Row<'_>) -> rusqlite::Result<RecordContent> {
    Ok(RecordContent::SavedSqlQuery(SavedQueryContent {
        name: row.get(1)?,
        sql: row.get(2)?,
        is_favorite: row.get(3)?,
        created_at: row.get(4)?,
    }))
}

fn snippet(row: &Row<'_>) -> rusqlite::Result<RecordContent> {
    Ok(RecordContent::Snippet(SnippetDraft {
        name: row.get(1)?,
        prefix: row.get(2)?,
        language: row.get(3)?,
        body: row.get(4)?,
    }))
}

/// The port and the method as the application reads them, which takes what it
/// does not know for a password.
fn ssh_tunnel(row: &Row<'_>) -> rusqlite::Result<RecordContent> {
    let port: i64 = row.get(3)?;
    let auth: String = row.get(5)?;

    Ok(RecordContent::SshTunnel(SshTunnelContent {
        name: row.get(1)?,
        host: row.get(2)?,
        port: port as u16,
        user: row.get(4)?,
        auth: SshTunnelAuth::from_name(&auth).unwrap_or(SshTunnelAuth::Password),
        save_secret: row.get::<_, Option<bool>>(6)?.unwrap_or_default(),
    }))
}
