//! Repository for connection folders in dbflux.db.
//!
//! Connection folders store the hierarchical folder structure for organizing
//! connection profiles in the connection tree.

use log::{info, warn};
use rusqlite::{Connection, Transaction, TransactionBehavior, params, types::Value};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use uuid::Uuid;

use super::changed_rows::{self, Row, Stamp, Table};
use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

const ROOT_FOLDER_SENTINEL_ID: &str = "00000000-0000-0000-0000-000000000001";
const ROOT_FOLDER_SENTINEL_NAME: &str = "__dbflux_root__";

const FOLDERS: Table = Table {
    name: "cfg_connection_folders",
    owned_by: "",
    key: &["id"],
    stamp: Some(Stamp::Rfc3339),
};

const ITEMS: Table = Table {
    name: "cfg_connection_folder_items",
    owned_by: "",
    key: &["id"],
    stamp: None,
};

/// Data transfer object for a connection folder.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionFolderDto {
    pub id: String,
    pub parent_id: Option<String>,
    pub name: String,
    pub position: i32,
    pub collapsed: bool,
    pub created_at: String,
    pub updated_at: String,
}

/// Data transfer object for a connection folder item (folder -> profile relationship).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionFolderItemDto {
    pub id: String,
    pub folder_id: String,
    pub profile_id: String,
    pub position: i32,
}

/// Repository for managing connection folders and their items.
pub struct ConnectionFoldersRepository {
    conn: OwnedConnection,
}

impl ConnectionFoldersRepository {
    /// Creates a new repository instance.
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Borrows the underlying connection.
    fn conn(&self) -> &Connection {
        &self.conn
    }

    fn is_root_folder_sentinel(folder_id: &str) -> bool {
        folder_id == ROOT_FOLDER_SENTINEL_ID
    }

    fn root_folder_sentinel() -> ConnectionFolderDto {
        let timestamp = chrono::Utc::now().to_rfc3339();

        ConnectionFolderDto {
            id: ROOT_FOLDER_SENTINEL_ID.to_string(),
            parent_id: None,
            name: ROOT_FOLDER_SENTINEL_NAME.to_string(),
            position: i32::MIN,
            collapsed: false,
            created_at: timestamp.clone(),
            updated_at: timestamp,
        }
    }

    fn parse_uuid(value: &str, field: &str) -> Result<Uuid, StorageError> {
        Uuid::parse_str(value).map_err(|error| {
            StorageError::Data(format!("invalid {} uuid '{}': {}", field, value, error))
        })
    }

    fn parse_optional_uuid(
        value: Option<String>,
        field: &str,
    ) -> Result<Option<Uuid>, StorageError> {
        value
            .map(|value| Self::parse_uuid(&value, field))
            .transpose()
    }

    /// Checks if a profile exists in cfg_connection_profiles.
    fn profile_exists(&self, profile_id: &str) -> bool {
        let result = self.conn().query_row(
            "SELECT 1 FROM cfg_connection_profiles WHERE id = ?1",
            [profile_id],
            |_row| Ok(()),
        );
        result.is_ok()
    }

    /// Fetches all folders.
    pub fn all_folders(&self) -> Result<Vec<ConnectionFolderDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, parent_id, name, position, collapsed, created_at, updated_at
                FROM cfg_connection_folders
                ORDER BY position ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let folders = stmt
            .query_map([], |row| {
                Ok(ConnectionFolderDto {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    position: row.get(3)?,
                    collapsed: row.get::<_, i32>(4)? != 0,
                    created_at: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for folder in folders {
            match folder {
                Ok(f) => result.push(f),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result
            .into_iter()
            .filter(|folder| !Self::is_root_folder_sentinel(&folder.id))
            .collect())
    }

    /// Fetches a single folder by ID.
    pub fn get_folder(&self, id: &str) -> Result<Option<ConnectionFolderDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, parent_id, name, position, collapsed, created_at, updated_at
                FROM cfg_connection_folders
                WHERE id = ?1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let folder = stmt
            .query_row(params![id], |row| {
                Ok(ConnectionFolderDto {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    position: row.get(3)?,
                    collapsed: row.get::<_, i32>(4)? != 0,
                    created_at: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })
            .ok();

        Ok(folder.filter(|folder| !Self::is_root_folder_sentinel(&folder.id)))
    }

    /// Fetches all root folders (folders with no parent).
    pub fn root_folders(&self) -> Result<Vec<ConnectionFolderDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, parent_id, name, position, collapsed, created_at, updated_at
                FROM cfg_connection_folders
                WHERE parent_id IS NULL
                ORDER BY position ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let folders = stmt
            .query_map([], |row| {
                Ok(ConnectionFolderDto {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    position: row.get(3)?,
                    collapsed: row.get::<_, i32>(4)? != 0,
                    created_at: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for folder in folders {
            match folder {
                Ok(f) => result.push(f),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result
            .into_iter()
            .filter(|folder| !Self::is_root_folder_sentinel(&folder.id))
            .collect())
    }

    /// Fetches child folders of a given parent folder.
    pub fn child_folders(&self, parent_id: &str) -> Result<Vec<ConnectionFolderDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, parent_id, name, position, collapsed, created_at, updated_at
                FROM cfg_connection_folders
                WHERE parent_id = ?1
                ORDER BY position ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let folders = stmt
            .query_map(params![parent_id], |row| {
                Ok(ConnectionFolderDto {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    position: row.get(3)?,
                    collapsed: row.get::<_, i32>(4)? != 0,
                    created_at: row.get(5)?,
                    updated_at: row.get(6)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for folder in folders {
            match folder {
                Ok(f) => result.push(f),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result
            .into_iter()
            .filter(|folder| !Self::is_root_folder_sentinel(&folder.id))
            .collect())
    }

    /// Inserts a new folder.
    pub fn insert_folder(&self, dto: &ConnectionFolderDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_folders (id, parent_id, name, position, collapsed, created_at, updated_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                "#,
                params![
                    dto.id,
                    dto.parent_id,
                    dto.name,
                    dto.position,
                    dto.collapsed as i32,
                    dto.created_at,
                    dto.updated_at,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Updates an existing folder.
    pub fn update_folder(&self, dto: &ConnectionFolderDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                UPDATE cfg_connection_folders
                SET parent_id = ?2, name = ?3, position = ?4, collapsed = ?5, updated_at = datetime('now')
                WHERE id = ?1
                "#,
                params![
                    dto.id,
                    dto.parent_id,
                    dto.name,
                    dto.position,
                    dto.collapsed as i32,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Deletes a folder and all its items (cascade).
    pub fn delete_folder(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM cfg_connection_folders WHERE id = ?1",
                params![id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Fetches all items in a folder.
    pub fn folder_items(
        &self,
        folder_id: &str,
    ) -> Result<Vec<ConnectionFolderItemDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, folder_id, profile_id, position
                FROM cfg_connection_folder_items
                WHERE folder_id = ?1
                ORDER BY position ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let items = stmt
            .query_map(params![folder_id], |row| {
                Ok(ConnectionFolderItemDto {
                    id: row.get(0)?,
                    folder_id: row.get(1)?,
                    profile_id: row.get(2)?,
                    position: row.get(3)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for item in items {
            match item {
                Ok(i) => result.push(i),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    /// Fetches all items (folder -> profile relationships).
    pub fn all_items(&self) -> Result<Vec<ConnectionFolderItemDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, folder_id, profile_id, position
                FROM cfg_connection_folder_items
                ORDER BY position ASC
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let items = stmt
            .query_map([], |row| {
                Ok(ConnectionFolderItemDto {
                    id: row.get(0)?,
                    folder_id: row.get(1)?,
                    profile_id: row.get(2)?,
                    position: row.get(3)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for item in items {
            match item {
                Ok(i) => result.push(i),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    /// Fetches an item by profile ID.
    pub fn get_item_by_profile(
        &self,
        profile_id: &str,
    ) -> Result<Option<ConnectionFolderItemDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                r#"
                SELECT id, folder_id, profile_id, position
                FROM cfg_connection_folder_items
                WHERE profile_id = ?1
                "#,
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let item = stmt
            .query_row(params![profile_id], |row| {
                Ok(ConnectionFolderItemDto {
                    id: row.get(0)?,
                    folder_id: row.get(1)?,
                    profile_id: row.get(2)?,
                    position: row.get(3)?,
                })
            })
            .ok();

        Ok(item)
    }

    /// Updates an existing folder item.
    pub fn update_item(&self, dto: &ConnectionFolderItemDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                UPDATE cfg_connection_folder_items
                SET folder_id = ?2, profile_id = ?3, position = ?4
                WHERE id = ?1
                "#,
                params![dto.id, dto.folder_id, dto.profile_id, dto.position],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Deletes a folder item.
    pub fn delete_item(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM cfg_connection_folder_items WHERE id = ?1",
                params![id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Deletes a folder item by profile ID.
    pub fn delete_item_by_profile(&self, profile_id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM cfg_connection_folder_items WHERE profile_id = ?1",
                params![profile_id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Makes the stored folders and items be those of `tree`, in one
    /// transaction that writes only the rows that differ.
    pub fn save_tree(&self, tree: &dbflux_core::ConnectionTree) -> Result<(), StorageError> {
        let sqlite_error = |source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        };
        let transaction = Transaction::new_unchecked(self.conn(), TransactionBehavior::Immediate)
            .map_err(sqlite_error)?;

        let folders = Self::folder_rows(tree);
        let items = self.item_rows(tree);
        let folder_changes = changed_rows::compare(self.conn(), &FOLDERS, None, &folders)?;
        let item_changes = changed_rows::compare(self.conn(), &ITEMS, None, &items)?;

        // Folders are deleted last: deleting one cascades over whatever is
        // still in it, so what moved out has to be written first.
        folder_changes.write(self.conn())?;
        item_changes.delete_gone(self.conn())?;
        item_changes.write(self.conn())?;
        folder_changes.delete_gone(self.conn())?;

        transaction.commit().map_err(sqlite_error)?;

        info!(
            "Saved connection tree with {} folders and {} items",
            folders.len() - 1,
            items.len()
        );

        Ok(())
    }

    /// The root sentinel and every folder, parents before their children.
    fn folder_rows(tree: &dbflux_core::ConnectionTree) -> Vec<Row> {
        fn depth(
            node: &dbflux_core::ConnectionTreeNode,
            tree: &dbflux_core::ConnectionTree,
        ) -> i32 {
            node.parent_id
                .and_then(|parent_id| tree.find_by_id(parent_id))
                .map_or(0, |parent| depth(parent, tree) + 1)
        }

        let row = |id: String, parent_id: Option<String>, name: String, position, collapsed| {
            vec![
                ("id", Value::from(id)),
                ("parent_id", Value::from(parent_id)),
                ("name", Value::from(name)),
                ("position", Value::Integer(i64::from(position))),
                ("collapsed", Value::from(collapsed)),
            ]
        };

        let mut folders = tree.folders();
        folders.sort_by_key(|node| depth(node, tree));

        let root = Self::root_folder_sentinel();
        std::iter::once(row(root.id, None, root.name, root.position, root.collapsed))
            .chain(folders.into_iter().map(|node| {
                row(
                    node.id.to_string(),
                    node.parent_id.map(|id| id.to_string()),
                    node.name.clone(),
                    node.sort_index,
                    node.collapsed,
                )
            }))
            .collect()
    }

    /// One row for each profile in each folder. A node whose profile is not
    /// stored (deleted, or not written yet) has none.
    fn item_rows(&self, tree: &dbflux_core::ConnectionTree) -> Vec<Row> {
        let mut placed = HashSet::new();
        let mut rows = Vec::new();

        for node in tree.nodes.iter().filter(|n| n.is_connection_ref()) {
            let Some(profile_id) = node.profile_id.map(|id| id.to_string()) else {
                continue;
            };
            let folder_id = node
                .parent_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| ROOT_FOLDER_SENTINEL_ID.to_string());

            if !self.profile_exists(&profile_id) {
                info!(
                    "Skipping folder item for non-existent profile '{}' in folder '{}'",
                    profile_id, folder_id
                );
                continue;
            }

            if placed.insert((folder_id.clone(), profile_id.clone())) {
                rows.push(vec![
                    ("id", Value::from(node.id.to_string())),
                    ("folder_id", Value::from(folder_id)),
                    ("profile_id", Value::from(profile_id)),
                    ("position", Value::Integer(i64::from(node.sort_index))),
                ]);
            }
        }

        rows
    }

    /// Loads a ConnectionTree from the database.
    pub fn load_tree(&self) -> Result<dbflux_core::TreeLoadResult, StorageError> {
        use dbflux_core::ConnectionTreeNode;
        use dbflux_core::ConnectionTreeNodeKind;

        let mut tree = dbflux_core::ConnectionTree::new();
        let mut recovered_from_error = false;

        // Load folders as nodes
        let folders = self.all_folders()?;
        for folder in folders {
            let folder_id = match Self::parse_uuid(&folder.id, "folder.id") {
                Ok(folder_id) => folder_id,
                Err(error) => {
                    recovered_from_error = true;
                    warn!(
                        "Skipping invalid connection folder '{}': {}",
                        folder.id, error
                    );
                    continue;
                }
            };

            let parent_id = match Self::parse_optional_uuid(folder.parent_id, "folder.parent_id") {
                Ok(parent_id) => parent_id,
                Err(error) => {
                    recovered_from_error = true;
                    warn!(
                        "Loading connection folder '{}' at root because its parent is invalid: {}",
                        folder_id, error
                    );
                    None
                }
            };

            let node = ConnectionTreeNode {
                id: folder_id,
                kind: ConnectionTreeNodeKind::Folder,
                parent_id,
                sort_index: folder.position,
                name: folder.name,
                profile_id: None,
                collapsed: folder.collapsed,
            };
            tree.add_node(node);
        }

        // Load items as connection ref nodes
        let items = self.all_items()?;
        for item in items {
            let parent_id = if item.folder_id.is_empty()
                || Self::is_root_folder_sentinel(&item.folder_id)
            {
                None
            } else {
                match Self::parse_uuid(&item.folder_id, "folder_item.folder_id") {
                    Ok(folder_id) => Some(folder_id),
                    Err(error) => {
                        recovered_from_error = true;
                        warn!(
                            "Loading connection folder item '{}' at root because its folder is invalid: {}",
                            item.id, error
                        );
                        None
                    }
                }
            };

            let profile_id = match Self::parse_uuid(&item.profile_id, "folder_item.profile_id") {
                Ok(profile_id) => profile_id,
                Err(error) => {
                    recovered_from_error = true;
                    warn!(
                        "Skipping connection folder item '{}' because its profile id is invalid: {}",
                        item.id, error
                    );
                    continue;
                }
            };

            // Rows written before the item id carried the node id hold a random
            // id that still parses, so only an unparsable id gets a fresh one.
            let node = ConnectionTreeNode {
                id: Uuid::parse_str(&item.id).unwrap_or_else(|_| Uuid::new_v4()),
                kind: ConnectionTreeNodeKind::ConnectionRef,
                parent_id,
                sort_index: item.position,
                name: String::new(),
                profile_id: Some(profile_id),
                collapsed: false,
            };
            tree.add_node(node);
        }

        let repaired_orphans = tree.repair_orphans();
        if repaired_orphans > 0 {
            recovered_from_error = true;
            warn!(
                "Repaired {} orphaned connection tree nodes after loading persisted folders",
                repaired_orphans
            );
        }

        Ok(dbflux_core::TreeLoadResult {
            tree,
            recovered_from_error,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bootstrap::StorageRuntime;

    fn temp_repo() -> (tempfile::TempDir, ConnectionFoldersRepository) {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let runtime = StorageRuntime::for_path(temp_dir.path().join("dbflux.db")).expect("runtime");

        let repo = ConnectionFoldersRepository::new(runtime.dbflux_db());

        (temp_dir, repo)
    }

    #[test]
    fn load_tree_skips_invalid_folder_item_profile_uuid_without_failing() {
        let (_temp_dir, repo) = temp_repo();
        let folder_id = Uuid::new_v4().to_string();
        let valid_profile_id = Uuid::new_v4().to_string();

        repo.insert_folder(&ConnectionFolderDto {
            id: folder_id.clone(),
            parent_id: None,
            name: "Work".to_string(),
            position: 0,
            collapsed: false,
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
        })
        .expect("insert folder");

        repo.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profiles (
                    id, name, driver_id, kind, created_at, updated_at
                ) VALUES (?1, 'Valid Profile', 'postgres', 'postgres', datetime('now'), datetime('now'))
                "#,
                params![valid_profile_id],
            )
            .expect("insert valid profile id row");

        repo.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profiles (
                    id, name, driver_id, kind, created_at, updated_at
                ) VALUES (?1, 'Broken Profile', 'postgres', 'postgres', datetime('now'), datetime('now'))
                "#,
                params!["not-a-uuid"],
            )
            .expect("insert invalid profile id row");

        repo.conn()
            .execute(
                "INSERT INTO cfg_connection_folder_items (id, folder_id, profile_id, position) VALUES (?1, ?2, ?3, 1000)",
                params![Uuid::new_v4().to_string(), folder_id, valid_profile_id],
            )
            .expect("insert valid folder item");

        repo.conn()
            .execute(
                "INSERT INTO cfg_connection_folder_items (id, folder_id, profile_id, position) VALUES (?1, ?2, ?3, 0)",
                params![Uuid::new_v4().to_string(), folder_id, "not-a-uuid"],
            )
            .expect("insert invalid folder item");

        let load_result = repo
            .load_tree()
            .expect("invalid folder item should be skipped, not fail");

        assert!(load_result.recovered_from_error);
        assert_eq!(load_result.tree.folders().len(), 1);
        assert_eq!(
            load_result
                .tree
                .nodes
                .iter()
                .filter(|node| node.is_connection_ref())
                .count(),
            1
        );
    }

    #[test]
    fn load_tree_repairs_invalid_folder_references_without_failing() {
        let (_temp_dir, repo) = temp_repo();
        let valid_folder_id = Uuid::new_v4().to_string();
        let valid_profile_id = Uuid::new_v4().to_string();

        repo.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_folders (
                    id, parent_id, name, position, collapsed, created_at, updated_at
                ) VALUES (?1, NULL, 'Broken Parent', 0, 0, datetime('now'), datetime('now'))
                "#,
                params!["not-a-uuid"],
            )
            .expect("insert invalid parent folder");

        repo.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_folders (
                    id, parent_id, name, position, collapsed, created_at, updated_at
                ) VALUES (?1, NULL, 'Valid Folder', 500, 0, datetime('now'), datetime('now'))
                "#,
                params![valid_folder_id],
            )
            .expect("insert valid folder");

        repo.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_folders (
                    id, parent_id, name, position, collapsed, created_at, updated_at
                ) VALUES (?1, ?2, 'Broken Child', 1000, 0, datetime('now'), datetime('now'))
                "#,
                params![Uuid::new_v4().to_string(), "not-a-uuid"],
            )
            .expect("insert invalid child folder");

        repo.conn()
            .execute(
                r#"
                INSERT INTO cfg_connection_profiles (
                    id, name, driver_id, kind, created_at, updated_at
                ) VALUES (?1, 'Valid Profile', 'postgres', 'postgres', datetime('now'), datetime('now'))
                "#,
                params![valid_profile_id],
            )
            .expect("insert valid profile");

        repo.conn()
            .execute(
                "INSERT INTO cfg_connection_folder_items (id, folder_id, profile_id, position) VALUES (?1, ?2, ?3, 0)",
                params![Uuid::new_v4().to_string(), valid_folder_id, valid_profile_id],
            )
            .expect("insert valid folder item");

        let load_result = repo
            .load_tree()
            .expect("invalid folders should be repaired, not fail");

        let folders = load_result.tree.folders();
        let repaired_child = folders
            .iter()
            .find(|folder| folder.name == "Broken Child")
            .expect("broken child folder should be kept");

        assert!(load_result.recovered_from_error);
        assert_eq!(folders.len(), 2);
        assert!(repaired_child.parent_id.is_none());
    }
}
