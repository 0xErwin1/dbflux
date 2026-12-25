//! Writes one [`RemoteBatch`] inside the caller's transaction, with the
//! tracking triggers silenced.

use rusqlite::{Connection, OptionalExtension, params};

use super::{RecordContent, RemoteBatch, RemoteOp, SyncCollection};
use crate::error::StorageError;
use crate::repositories::snp_snippets::{SnippetDraft, now_millis, validate};

pub(super) fn batch(conn: &Connection, batch: &RemoteBatch) -> Result<(), StorageError> {
    check(conn, batch)?;

    for operation in &batch.operations {
        match operation {
            RemoteOp::Rename {
                collection,
                from,
                to,
            } => rename(conn, *collection, from, to)?,
            RemoteOp::RenameBuiltIn { id, prefix } => rename_built_in(conn, id, prefix)?,
            _ => {}
        }
    }

    park_prefixes(conn, &batch.operations)?;

    for operation in &batch.operations {
        match operation {
            RemoteOp::Put {
                id,
                version,
                content,
                upload,
            } => {
                store(conn, id, content)?;
                set_state(conn, content.collection(), id, *version, *upload, false)?;
            }
            RemoteOp::Delete {
                collection,
                id,
                version,
            } => {
                delete(conn, *collection, id)?;
                set_state(conn, *collection, id, *version, false, true)?;
            }
            RemoteOp::Add {
                id,
                content,
                local_values_of,
            } => add(conn, id, content, local_values_of.as_deref())?,
            RemoteOp::Rename { .. } | RemoteOp::RenameBuiltIn { .. } => {}
        }
    }

    conn.execute(
        "UPDATE syn_meta SET feed_position = MAX(feed_position, ?1)",
        [batch.feed_position],
    )?;
    Ok(())
}

/// Every refusal that depends on what was stored before the batch.
fn check(conn: &Connection, batch: &RemoteBatch) -> Result<(), StorageError> {
    if !super::is_on(conn)? {
        return Err(StorageError::TrackingOff {
            collection: "every collection",
        });
    }

    let enabled = super::enabled_collections(conn)?;
    let require = |collection: SyncCollection| {
        if enabled.iter().any(|kind| kind.collection == collection) {
            Ok(())
        } else {
            Err(StorageError::TrackingOff {
                collection: collection.name(),
            })
        }
    };

    for operation in &batch.operations {
        let (collection, ids, version) = match operation {
            RemoteOp::Put {
                id,
                version,
                content,
                ..
            } => (content.collection(), [Some(id), None], Some(*version)),
            RemoteOp::Delete {
                collection,
                id,
                version,
            } => (*collection, [Some(id), None], Some(*version)),
            RemoteOp::Rename {
                collection,
                from,
                to,
            } => (*collection, [Some(from), Some(to)], None),
            RemoteOp::Add { id, content, .. } => (content.collection(), [Some(id), None], None),
            RemoteOp::RenameBuiltIn { .. } => (SyncCollection::Snippet, [None, None], None),
        };

        require(collection)?;

        for id in ids.into_iter().flatten() {
            check_record(conn, batch, collection, id, version)?;
        }
    }

    Ok(())
}

fn check_record(
    conn: &Connection,
    batch: &RemoteBatch,
    collection: SyncCollection,
    id: &str,
    version: Option<i64>,
) -> Result<(), StorageError> {
    if collection == SyncCollection::Snippet && is_built_in(conn, id)? {
        return Err(StorageError::BuiltInSnippet { id: id.to_string() });
    }

    let Some(state) = super::record_state(conn, collection, id)? else {
        return Ok(());
    };

    let resolved = batch.resolved.iter().any(|change| {
        change.collection == collection
            && change.record_id == id
            && change.change_counter == state.change_counter
    });
    if state.dirty && !resolved {
        return Err(StorageError::UnsyncedChange {
            collection: collection.name(),
            id: id.to_string(),
        });
    }

    match version {
        Some(version) if version < state.synced_version => Err(StorageError::StaleRemoteVersion {
            collection: collection.name(),
            id: id.to_string(),
            version,
            applied: state.synced_version,
        }),
        _ => Ok(()),
    }
}

fn is_built_in(conn: &Connection, id: &str) -> Result<bool, StorageError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM snp_snippets WHERE id = ?1 AND builtin_key IS NOT NULL)",
        [id],
        |row| row.get(0),
    )?)
}

/// Moves the snippets the batch rewrites out of the way of each other, so that
/// prefixes traded between them do not collide halfway through. Each of them is
/// stored or deleted afterwards.
fn park_prefixes(conn: &Connection, operations: &[RemoteOp]) -> Result<(), StorageError> {
    for operation in operations {
        let id = match operation {
            RemoteOp::Put {
                id,
                content: RecordContent::Snippet(_),
                ..
            }
            | RemoteOp::Delete {
                collection: SyncCollection::Snippet,
                id,
                ..
            } => id,
            _ => continue,
        };

        conn.execute(
            "UPDATE snp_snippets SET prefix = char(1) || id WHERE id = ?1",
            [id],
        )?;
    }

    Ok(())
}

fn store(conn: &Connection, id: &str, content: &RecordContent) -> Result<(), StorageError> {
    match content {
        RecordContent::SavedSqlQuery(query) => {
            // The connection and folder of an existing query are not written.
            conn.execute(
                "INSERT INTO st_saved_queries (id, name, sql, is_favorite, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (id) DO UPDATE SET name = excluded.name, sql = excluded.sql,
                     is_favorite = excluded.is_favorite, created_at = excluded.created_at",
                params![
                    id,
                    query.name,
                    query.sql,
                    query.is_favorite,
                    query.created_at
                ],
            )?;
        }
        RecordContent::Snippet(draft) => store_snippet(conn, id, draft)?,
    }

    Ok(())
}

fn store_snippet(conn: &Connection, id: &str, draft: &SnippetDraft) -> Result<(), StorageError> {
    let draft = validate(draft).map_err(|error| StorageError::Data(error.to_string()))?;
    require_free_prefix(conn, id, &draft.language, &draft.prefix)?;

    conn.execute(
        "INSERT INTO snp_snippets (id, name, prefix, language, body, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
         ON CONFLICT (id) DO UPDATE SET name = excluded.name, prefix = excluded.prefix,
             language = excluded.language, body = excluded.body,
             updated_at = excluded.updated_at",
        params![
            id,
            draft.name,
            draft.prefix,
            draft.language,
            draft.body,
            now_millis()
        ],
    )?;
    Ok(())
}

fn require_free_prefix(
    conn: &Connection,
    id: &str,
    language: &str,
    prefix: &str,
) -> Result<(), StorageError> {
    let holder: Option<String> = conn
        .query_row(
            "SELECT id FROM snp_snippets WHERE language = ?1 AND prefix = ?2 AND id <> ?3",
            [language, prefix, id],
            |row| row.get(0),
        )
        .optional()?;

    match holder {
        Some(holder) => Err(StorageError::SnippetPrefixTaken {
            id: id.to_string(),
            language: language.to_string(),
            prefix: prefix.to_string(),
            holder,
        }),
        None => Ok(()),
    }
}

fn add(
    conn: &Connection,
    id: &str,
    content: &RecordContent,
    local_values_of: Option<&str>,
) -> Result<(), StorageError> {
    let collection = content.collection();
    let definition = collection.definition();
    let exists: bool = conn.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} = ?1)",
            definition.table, definition.id_column
        ),
        [id],
        |row| row.get(0),
    )?;
    if exists {
        return Err(StorageError::Data(format!(
            "{} {id} already exists",
            collection.name()
        )));
    }

    store(conn, id, content)?;

    if let (SyncCollection::SavedSqlQuery, Some(source)) = (collection, local_values_of) {
        conn.execute(
            "UPDATE st_saved_queries SET (folder_id, connection_id) =
                 (SELECT folder_id, connection_id FROM st_saved_queries WHERE id = ?2)
             WHERE id = ?1",
            [id, source],
        )?;
    }

    set_state(conn, collection, id, 0, true, false)
}

fn delete(conn: &Connection, collection: SyncCollection, id: &str) -> Result<(), StorageError> {
    let definition = collection.definition();
    conn.execute(
        &format!(
            "DELETE FROM {} WHERE {} = ?1",
            definition.table, definition.id_column
        ),
        [id],
    )?;
    Ok(())
}

fn rename(
    conn: &Connection,
    collection: SyncCollection,
    from: &str,
    to: &str,
) -> Result<(), StorageError> {
    let definition = collection.definition();
    let renamed = conn.execute(
        &format!(
            "UPDATE {table} SET {id} = ?2 WHERE {id} = ?1",
            table = definition.table,
            id = definition.id_column
        ),
        [from, to],
    )?;
    if renamed == 0 {
        return Err(StorageError::Data(format!(
            "{} {from} does not exist",
            collection.name()
        )));
    }

    conn.execute(
        "DELETE FROM syn_records WHERE collection = ?1 AND record_id = ?2",
        [collection.name(), to],
    )?;
    conn.execute(
        "UPDATE syn_records SET record_id = ?3 WHERE collection = ?1 AND record_id = ?2",
        [collection.name(), from, to],
    )?;
    Ok(())
}

fn rename_built_in(conn: &Connection, id: &str, prefix: &str) -> Result<(), StorageError> {
    let language: Option<String> = conn
        .query_row(
            "SELECT language FROM snp_snippets WHERE id = ?1 AND builtin_key IS NOT NULL",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(language) = language else {
        return Err(StorageError::Data(format!(
            "snippet {id} is not a built-in one"
        )));
    };

    require_free_prefix(conn, id, &language, prefix)?;
    conn.execute(
        "UPDATE snp_snippets SET prefix = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, prefix, now_millis()],
    )?;
    Ok(())
}

/// The version never goes down. A pending record counts one more change, so
/// that an acknowledgement read earlier does not settle it.
fn set_state(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
    version: i64,
    dirty: bool,
    deleted: bool,
) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO syn_records
             (space_id, collection, record_id, synced_version, dirty, deleted, change_counter)
         SELECT space_id, ?1, ?2, ?3, ?4, ?5, ?4 FROM syn_meta WHERE TRUE
         ON CONFLICT (space_id, collection, record_id) DO UPDATE
         SET synced_version = MAX(synced_version, excluded.synced_version),
             dirty = excluded.dirty, deleted = excluded.deleted,
             change_counter = change_counter + excluded.dirty",
        params![collection.name(), id, version, dirty, deleted],
    )?;
    Ok(())
}
