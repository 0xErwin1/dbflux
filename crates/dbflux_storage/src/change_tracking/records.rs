//! The synced items as plain values, and the operations that apply remote ones.

use rusqlite::{Connection, Row};

use super::PendingChange;
use super::collections::SyncCollection;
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

/// The synced fields of one item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordContent {
    SavedSqlQuery(SavedQueryContent),
    Snippet(SnippetDraft),
}

impl RecordContent {
    pub fn collection(&self) -> SyncCollection {
        match self {
            Self::SavedSqlQuery(_) => SyncCollection::SavedSqlQuery,
            Self::Snippet(_) => SyncCollection::Snippet,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub id: String,
    pub content: RecordContent,
}

/// The tracking state of one record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordState {
    pub synced_version: i64,
    pub dirty: bool,
    pub deleted: bool,
    pub change_counter: i64,
}

/// A tracked collection and the choice counter it was enabled with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnabledCollection {
    pub collection: SyncCollection,
    pub generation: i64,
}

/// One write of [`super::ChangeTracking::apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteOp {
    /// Stores `content` under `id` as of the feed's `version`, inserting or
    /// updating. With `upload`, `content` differs from what the feed holds and
    /// the record stays pending.
    Put {
        id: String,
        version: i64,
        content: RecordContent,
        upload: bool,
    },
    /// Removes the item and keeps its delete mark.
    Delete {
        collection: SyncCollection,
        id: String,
        version: i64,
    },
    /// The local item takes another id and keeps everything else.
    Rename {
        collection: SyncCollection,
        from: String,
        to: String,
    },
    /// Stores a new item that has to go up. A saved query takes the connection
    /// and folder of `local_values_of`.
    Add {
        id: String,
        content: RecordContent,
        local_values_of: Option<String>,
    },
    /// Changes the prefix of a built-in snippet, which is never synced.
    RenameBuiltIn { id: String, prefix: String },
}

/// What one pull changes, applied as a whole or not at all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteBatch {
    pub feed_position: i64,
    pub operations: Vec<RemoteOp>,
    /// The unsynced changes the caller has merged into `operations`. A record
    /// that changed again after its entry was read is still refused.
    pub resolved: Vec<PendingChange>,
}

pub(super) fn read(
    conn: &Connection,
    collection: SyncCollection,
) -> Result<Vec<Record>, StorageError> {
    let definition = collection.definition();
    let (columns, content): (_, fn(&Row<'_>) -> rusqlite::Result<RecordContent>) = match collection
    {
        SyncCollection::SavedSqlQuery => ("name, sql, is_favorite, created_at", saved_query),
        SyncCollection::Snippet => ("name, prefix, language, body", snippet),
    };

    let mut statement = conn.prepare(&format!(
        "SELECT {id}, {columns} FROM {table} WHERE {filter} ORDER BY {id}",
        id = definition.id_column,
        table = definition.table,
        filter = definition.filter(definition.table),
    ))?;

    let records = statement
        .query_map([], |row| {
            Ok(Record {
                id: row.get(0)?,
                content: content(row)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(records)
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
