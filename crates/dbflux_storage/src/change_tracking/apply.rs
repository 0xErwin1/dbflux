//! Writes one [`RemoteBatch`] inside the caller's transaction, with the
//! tracking triggers silenced.

use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension, params};

use super::{
    Digest, EnabledCollection, RecordContent, RemoteBatch, RemoteOp, SshTunnelContent,
    SyncCollection, renames, unread,
};
use crate::error::StorageError;
use crate::repositories::snp_snippets::{SnippetDraft, now_millis};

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
                digest,
                upload,
            } => {
                store(conn, id, content)?;
                let state = NewState {
                    version: *version,
                    digest: *digest,
                    dirty: *upload,
                    deleted: false,
                };
                set_state(conn, content.collection(), id, state)?;
            }
            RemoteOp::Delete {
                collection,
                id,
                version,
            } => {
                delete(conn, *collection, id)?;
                let state = NewState {
                    version: *version,
                    digest: None,
                    dirty: false,
                    deleted: true,
                };
                set_state(conn, *collection, id, state)?;
            }
            RemoteOp::Add {
                id,
                content,
                local_values_of,
            } => add(conn, id, content, local_values_of.as_deref())?,
            RemoteOp::Raise {
                collection,
                id,
                version,
                digest,
            } => raise(conn, *collection, id, *version, *digest)?,
            RemoteOp::Rename { .. } | RemoteOp::RenameBuiltIn { .. } => {}
        }
    }

    conn.execute(
        "UPDATE syn_meta SET feed_position = MAX(feed_position, ?1)",
        [batch.feed_position],
    )?;
    unread::write(conn, &batch.unread, &batch.settled)?;
    for (collection, _) in &batch.first_sync_done {
        conn.execute(
            "UPDATE syn_kinds SET first_sync_done = 1 WHERE collection = ?1",
            [collection.name()],
        )?;
    }
    Ok(())
}

/// Every refusal that depends on what was stored before the batch.
fn check(conn: &Connection, batch: &RemoteBatch) -> Result<(), StorageError> {
    if !super::is_on(conn)? {
        return Err(StorageError::TrackingOff {
            collection: "every collection",
        });
    }

    let enabled_space: String =
        conn.query_row("SELECT space_id FROM syn_meta", [], |row| row.get(0))?;
    if enabled_space != batch.space_id {
        return Err(StorageError::TrackingSpaceMismatch {
            enabled: enabled_space,
            requested: batch.space_id.clone(),
        });
    }

    require_single_targets(&batch.operations)?;

    let enabled = super::enabled_collections(conn)?;
    let require_on = |collection: SyncCollection| {
        if enabled.iter().any(|kind| kind.collection == collection) {
            return Ok(());
        }
        Err(StorageError::TrackingOff {
            collection: collection.name(),
        })
    };
    for &(collection, generation) in &batch.first_sync_done {
        require_on(collection)?;
        require_generation(&enabled, collection, generation)?;
    }
    for operation in &batch.operations {
        let (collection, id, taken) = operation.targets();
        require_on(collection)?;

        match operation {
            RemoteOp::Put { version, .. } => {
                check_record(conn, batch, collection, id, Some(*version))?;
                require_state(conn, collection, id)?;
            }
            RemoteOp::Delete { version, .. } => {
                check_record(conn, batch, collection, id, Some(*version))?;
                require_state(conn, collection, id)?;
            }
            RemoteOp::Rename { .. } => {
                check_record(conn, batch, collection, id, None)?;
                if let Some(taken) = taken {
                    check_record(conn, batch, collection, taken, None)?;
                    check_rename(conn, &batch.operations, collection, id, taken)?;
                }
            }
            RemoteOp::Add { .. } => check_record(conn, batch, collection, id, None)?,
            RemoteOp::Raise { version, .. } => check_raise(conn, collection, id, *version)?,
            // Checked against what is stored before the batch, so that no
            // built-in takes a prefix another leaves, whatever their order.
            RemoteOp::RenameBuiltIn { id, prefix } => {
                renamed_built_in(conn, id, prefix)?;
            }
        }
    }

    Ok(())
}

/// A first sync read before the kind was forgotten did not sync what it is now.
fn require_generation(
    enabled: &[EnabledCollection],
    collection: SyncCollection,
    generation: i64,
) -> Result<(), StorageError> {
    let current = enabled.iter().find(|kind| kind.collection == collection);

    match current {
        Some(kind) if kind.generation != generation => {
            Err(StorageError::TrackingGenerationMismatch {
                collection: collection.name(),
                enabled: kind.generation,
                requested: generation,
            })
        }
        _ => Ok(()),
    }
}

fn require_single_targets(operations: &[RemoteOp]) -> Result<(), StorageError> {
    let mut targets = HashSet::new();
    let mut renamed_to = HashSet::new();

    for operation in operations {
        let (collection, id, taken) = operation.targets();
        let follows_rename =
            matches!(operation, RemoteOp::Put { .. }) && renamed_to.remove(&(collection, id));

        for id in std::iter::once(id).chain(taken) {
            if !follows_rename && !targets.insert((collection, id)) {
                return Err(StorageError::Data(format!(
                    "{} {id} is the target of two operations",
                    collection.name()
                )));
            }
        }

        renamed_to.extend(taken.map(|taken| (collection, taken)));
    }

    Ok(())
}

/// With a `Put` the renamed item is overwritten. Alone it cannot take an id
/// that has a state, whose version and delete mark would be lost.
fn check_rename(
    conn: &Connection,
    operations: &[RemoteOp],
    collection: SyncCollection,
    from: &str,
    to: &str,
) -> Result<(), StorageError> {
    let is_put = operations.iter().any(|operation| {
        matches!(operation, RemoteOp::Put { .. }) && operation.targets() == (collection, to, None)
    });
    if is_put {
        return require_state(conn, collection, from);
    }

    if super::record_state(conn, collection, to)?.is_some() {
        return Err(StorageError::Data(format!(
            "{} {to} has a tracking state, so an item takes its id only with a Put",
            collection.name()
        )));
    }

    Ok(())
}

/// An item that is stored but not tracked may hold what was never synced.
fn require_state(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
) -> Result<(), StorageError> {
    if super::record_state(conn, collection, id)?.is_none() && row_exists(conn, collection, id)? {
        return Err(StorageError::Data(format!(
            "{} {id} has no tracking state, so it is not overwritten or deleted",
            collection.name()
        )));
    }

    Ok(())
}

fn row_exists(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
) -> Result<bool, StorageError> {
    let definition = collection.definition();

    Ok(conn.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM {} WHERE {} = ?1)",
            definition.table, definition.id_column
        ),
        [id],
        |row| row.get(0),
    )?)
}

fn check_record(
    conn: &Connection,
    batch: &RemoteBatch,
    collection: SyncCollection,
    id: &str,
    version: Option<i64>,
) -> Result<(), StorageError> {
    require_own(conn, collection, id)?;

    let Some(state) = super::record_state(conn, collection, id)? else {
        return Ok(());
    };

    if state.dirty && !is_resolved(conn, batch, collection, id, state.change_counter)? {
        return Err(StorageError::UnsyncedChange {
            collection: collection.name(),
            id: id.to_string(),
        });
    }

    match version {
        Some(version) => require_not_older(collection, id, version, state.synced_version),
        None => Ok(()),
    }
}

/// An unsynced change is no reason to refuse a raise, which does not touch it.
fn check_raise(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
    version: i64,
) -> Result<(), StorageError> {
    require_own(conn, collection, id)?;

    let Some(state) = super::record_state(conn, collection, id)? else {
        return Err(StorageError::Data(format!(
            "{} {id} has no tracking state, so its version is not raised",
            collection.name()
        )));
    };

    require_not_older(collection, id, version, state.synced_version)
}

fn require_own(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
) -> Result<(), StorageError> {
    if collection == SyncCollection::Snippet && is_built_in(conn, id)? {
        return Err(StorageError::BuiltInSnippet { id: id.to_string() });
    }

    Ok(())
}

fn require_not_older(
    collection: SyncCollection,
    id: &str,
    version: i64,
    applied: i64,
) -> Result<(), StorageError> {
    if version < applied {
        return Err(StorageError::StaleRemoteVersion {
            collection: collection.name(),
            id: id.to_string(),
            version,
            applied,
        });
    }

    Ok(())
}

fn is_resolved(
    conn: &Connection,
    batch: &RemoteBatch,
    collection: SyncCollection,
    id: &str,
    change_counter: i64,
) -> Result<bool, StorageError> {
    let read = batch.resolved.iter().find(|change| {
        change.collection == collection
            && change.record_id == id
            && change.change_counter == change_counter
    });

    match read {
        Some(change) => super::is_of_this_life(conn, collection.name(), change.life),
        None => Ok(false),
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
        RecordContent::SshTunnel(tunnel) => store_ssh_tunnel(conn, id, tunnel)?,
    }

    Ok(())
}

/// The key path, the SSH configuration alias and the secret references of a
/// tunnel that is here are not written.
fn store_ssh_tunnel(
    conn: &Connection,
    id: &str,
    tunnel: &SshTunnelContent,
) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO cfg_ssh_tunnel_profiles
             (id, name, host, port, user, auth_method, save_secret)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT (id) DO UPDATE SET name = excluded.name, host = excluded.host,
             port = excluded.port, user = excluded.user, auth_method = excluded.auth_method,
             save_secret = excluded.save_secret, updated_at = datetime('now')",
        params![
            id,
            tunnel.name,
            tunnel.host,
            tunnel.port,
            tunnel.user,
            tunnel.auth.as_str(),
            tunnel.save_secret
        ],
    )?;
    Ok(())
}

fn store_snippet(conn: &Connection, id: &str, draft: &SnippetDraft) -> Result<(), StorageError> {
    let draft = storable(id, draft)?;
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

fn storable(id: &str, draft: &SnippetDraft) -> Result<SnippetDraft, StorageError> {
    draft
        .validate()
        .map_err(|error| StorageError::Data(format!("snippet {id}: {error}")))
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
    if row_exists(conn, collection, id)? {
        return Err(StorageError::Data(format!(
            "{} {id} already exists",
            collection.name()
        )));
    }

    if let Some(source) = local_values_of
        && !row_exists(conn, collection, source)?
    {
        return Err(StorageError::Data(format!(
            "{} {source} does not exist",
            collection.name()
        )));
    }

    store(conn, id, content)?;

    if let Some(source) = local_values_of {
        copy_local_values(conn, collection, source, id)?;
    }

    let state = NewState {
        version: 0,
        digest: None,
        dirty: true,
        deleted: false,
    };
    set_state(conn, collection, id, state)
}

/// What an item keeps only on this desktop, from `source` to its new copy
/// `id`. The secret of a tunnel is in the keyring under its id and is not
/// copied, so the copy asks for it.
fn copy_local_values(
    conn: &Connection,
    collection: SyncCollection,
    source: &str,
    id: &str,
) -> Result<(), StorageError> {
    match collection {
        SyncCollection::SavedSqlQuery => {
            conn.execute(
                "UPDATE st_saved_queries SET (folder_id, connection_id) =
                     (SELECT folder_id, connection_id FROM st_saved_queries WHERE id = ?2)
                 WHERE id = ?1",
                [id, source],
            )?;
        }
        SyncCollection::SshTunnel => {
            conn.execute(
                "UPDATE cfg_ssh_tunnel_profiles SET (key_path, ssh_config_host) =
                     (SELECT key_path, ssh_config_host FROM cfg_ssh_tunnel_profiles
                      WHERE id = ?2)
                 WHERE id = ?1",
                [id, source],
            )?;
            conn.execute(
                "INSERT INTO cfg_ssh_tunnel_auth (ssh_tunnel_profile_id, key_path)
                 SELECT ?1, key_path FROM cfg_ssh_tunnel_auth WHERE ssh_tunnel_profile_id = ?2",
                [id, source],
            )?;
        }
        SyncCollection::Snippet => {}
    }

    Ok(())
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
    // The auth row of a tunnel follows its id after it, in `move_references`.
    conn.execute_batch("PRAGMA defer_foreign_keys = ON")?;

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

    if collection == SyncCollection::SshTunnel {
        renames::record(conn, from, to)?;
    }
    move_references(conn, collection, from, to)?;

    // Each statement names the whole key: without the space it reads every state.
    conn.execute(
        "DELETE FROM syn_records
         WHERE space_id = (SELECT space_id FROM syn_meta)
           AND collection = ?1 AND record_id = ?2",
        [collection.name(), to],
    )?;
    conn.execute(
        "UPDATE syn_records SET record_id = ?3, synced_version = 0, digest = NULL, dirty = 1
         WHERE space_id = (SELECT space_id FROM syn_meta)
           AND collection = ?1 AND record_id = ?2",
        [collection.name(), from, to],
    )?;
    // An id can be left and taken again, so a change read before the rename
    // must not match by id and counter.
    conn.execute(
        "UPDATE syn_kinds SET life = random() WHERE collection = ?1",
        [collection.name()],
    )?;
    Ok(())
}

/// The rows that name an item by its id name it by the new one.
fn move_references(
    conn: &Connection,
    collection: SyncCollection,
    from: &str,
    to: &str,
) -> Result<(), StorageError> {
    let references: &[&str] = match collection {
        SyncCollection::SshTunnel => &["cfg_ssh_tunnel_auth", "cfg_connection_profiles"],
        SyncCollection::SavedSqlQuery | SyncCollection::Snippet => &[],
    };

    for table in references {
        conn.execute(
            &format!(
                "UPDATE {table} SET ssh_tunnel_profile_id = ?2 WHERE ssh_tunnel_profile_id = ?1"
            ),
            [from, to],
        )?;
    }

    Ok(())
}

fn rename_built_in(conn: &Connection, id: &str, prefix: &str) -> Result<(), StorageError> {
    let renamed = renamed_built_in(conn, id, prefix)?;
    conn.execute(
        "UPDATE snp_snippets SET prefix = ?2, updated_at = ?3 WHERE id = ?1",
        params![id, renamed.prefix, now_millis()],
    )?;
    Ok(())
}

/// The built-in `id` as it would be with `prefix`, if it can take it now.
fn renamed_built_in(
    conn: &Connection,
    id: &str,
    prefix: &str,
) -> Result<SnippetDraft, StorageError> {
    let stored: Option<SnippetDraft> = conn
        .query_row(
            "SELECT name, language, body FROM snp_snippets
             WHERE id = ?1 AND builtin_key IS NOT NULL",
            [id],
            |row| {
                Ok(SnippetDraft {
                    name: row.get(0)?,
                    prefix: prefix.to_string(),
                    language: row.get(1)?,
                    body: row.get(2)?,
                })
            },
        )
        .optional()?;
    let Some(stored) = stored else {
        return Err(StorageError::Data(format!(
            "snippet {id} is not a built-in one"
        )));
    };

    let renamed = storable(id, &stored)?;
    require_free_prefix(conn, id, &renamed.language, &renamed.prefix)?;
    Ok(renamed)
}

fn raise(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
    version: i64,
    digest: Option<Digest>,
) -> Result<(), StorageError> {
    conn.execute(
        "UPDATE syn_records SET synced_version = ?1, digest = ?2
         WHERE space_id = (SELECT space_id FROM syn_meta)
           AND collection = ?3 AND record_id = ?4",
        params![version, digest, collection.name(), id],
    )?;
    Ok(())
}

/// What an operation leaves in the state of its record.
struct NewState {
    version: i64,
    digest: Option<Digest>,
    dirty: bool,
    deleted: bool,
}

/// The version never goes down, and the digest stays with the version. A
/// pending record counts one more change, so that an acknowledgement read
/// earlier does not settle it.
fn set_state(
    conn: &Connection,
    collection: SyncCollection,
    id: &str,
    state: NewState,
) -> Result<(), StorageError> {
    conn.execute(
        "INSERT INTO syn_records
             (space_id, collection, record_id, synced_version, digest, dirty, deleted,
              change_counter)
         SELECT space_id, ?1, ?2, ?3, ?4, ?5, ?6, ?5 FROM syn_meta WHERE TRUE
         ON CONFLICT (space_id, collection, record_id) DO UPDATE
         SET synced_version = MAX(synced_version, excluded.synced_version),
             digest = CASE WHEN excluded.synced_version >= synced_version
                 THEN excluded.digest ELSE digest END,
             dirty = excluded.dirty, deleted = excluded.deleted,
             change_counter = change_counter + excluded.dirty",
        params![
            collection.name(),
            id,
            state.version,
            state.digest,
            state.dirty,
            state.deleted
        ],
    )?;
    Ok(())
}
