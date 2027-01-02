//! Resolves the live sides of a schema comparison.
//!
//! Both sides and Apply go through [`resolve_live_side`], so the tables that
//! are compared, the connection their details are read through and the database
//! the DDL runs in always describe the same place.

use std::collections::HashSet;
use std::sync::Arc;

use dbflux_core::{
    Connection, DriverCapabilities, DriverMetadata, SchemaLoadingStrategy, TableInfo, TableRef,
};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::object_tree::{implicit_database_name, project_database_with_metadata};
use uuid::Uuid;

use super::changeset::qualified;
use super::view::ReferenceMetadataMap;

/// One live database: its loaded tables and the connection that reaches it.
pub(super) struct LiveSide {
    pub(super) connection: Arc<dyn Connection>,
    /// Empty only for an engine with a single, unnamed database.
    pub(super) database: String,
    pub(super) tables: Vec<TableInfo>,
}

impl LiveSide {
    /// The database and the connection that reaches it, for telling whether
    /// this is still the same place.
    pub(super) fn identity(&self) -> (String, usize) {
        (self.database.clone(), self.connection_identity())
    }

    pub(super) fn connection_identity(&self) -> usize {
        Arc::as_ptr(&self.connection) as *const () as usize
    }
}

/// The database a comparison opened without one refers to: the database the
/// session was opened on, or the empty name of an unnamed single database.
pub(super) fn default_database(state: &AppStateEntity, profile_id: Uuid) -> Option<String> {
    let connected = state.connections().get(&profile_id)?;
    implicit_database_name(state, profile_id).or_else(|| {
        (connected.connection.schema_loading_strategy() == SchemaLoadingStrategy::SingleDatabase)
            .then(String::new)
    })
}

/// Resolves `database` of a connected profile, or its default database.
///
/// Returns `Ok(None)` when the profile is not connected. A schema that is not
/// loaded is an error, never an empty table list: an empty side would read as
/// creating or dropping every table.
pub(super) fn resolve_live_side(
    state: &AppStateEntity,
    profile_id: Uuid,
    database: Option<&str>,
) -> Result<Option<LiveSide>, String> {
    let Some(connected) = state.connections().get(&profile_id) else {
        return Ok(None);
    };

    let database = database
        .map(str::to_string)
        .or_else(|| default_database(state, profile_id))
        .ok_or_else(|| {
            dbflux_i18n::t!(
                "document.schema_diff.source.database_not_selected",
                connection = connected.profile.name
            )
        })?;

    let not_loaded = || {
        let label = if database.is_empty() {
            &connected.profile.name
        } else {
            &database
        };
        dbflux_i18n::t!(
            "document.schema_diff.source.schema_not_loaded",
            database = label
        )
    };

    let connection = connected
        .resolve_connection_for_execution(Some(&database))
        .map_err(|_| not_loaded())?;

    let tables: Vec<TableInfo> = project_database_with_metadata(state, profile_id, &database)
        .and_then(|projected| projected.tables())
        .ok_or_else(not_loaded)?
        .into_iter()
        .cloned()
        .collect();

    // A lazy connection's first snapshot can list databases without their
    // tables, so only a database loaded on its own is known to be empty.
    if tables.is_empty()
        && connection.schema_loading_strategy() == SchemaLoadingStrategy::LazyPerDatabase
        && !connected.database_schemas.contains_key(&database)
    {
        return Err(not_loaded());
    }

    Ok(Some(LiveSide {
        connection,
        database,
        tables,
    }))
}

/// Where a driver keeps the tables of a database that name no other schema.
enum HomeSchema {
    /// A schema with a fixed name, such as `public` or `dbo`.
    Named(String),
    /// The engine has no schemas inside a database. Its tables carry the
    /// database name as their schema, or none at all.
    Database,
    /// The engine has schemas but declares no default one.
    Undeclared,
}

fn home_schema(metadata: &DriverMetadata) -> HomeSchema {
    if let Some(schema) = metadata
        .syntax
        .as_ref()
        .and_then(|syntax| syntax.default_schema.clone())
    {
        HomeSchema::Named(schema)
    } else if metadata.capabilities.contains(DriverCapabilities::SCHEMAS) {
        HomeSchema::Undeclared
    } else {
        HomeSchema::Database
    }
}

/// The schema the target's own connection can read the reference tables under,
/// on an engine whose schema is the database.
///
/// `None` when the reference is on another connection: a database of the same
/// name there can hold a different table.
pub(super) fn copy_schema(target: &LiveSide, reference: &LiveSide) -> Option<String> {
    let reachable = Arc::ptr_eq(&target.connection, &reference.connection)
        && matches!(
            home_schema(reference.connection.metadata()),
            HomeSchema::Database
        );

    Some(reference.database.clone()).filter(|database| reachable && !database.is_empty())
}

/// One side as the schema translation sees it.
pub(super) struct SchemaSide<'a> {
    pub(super) metadata: &'a DriverMetadata,
    pub(super) database: &'a str,
}

/// Renames the reference's home schema to the target's.
///
/// Tables are matched by `(schema, name)`. On an engine whose schema is the
/// database itself, such as MySQL, no table of one database would match the
/// other, and the comparison would propose dropping every target table. The
/// translated names also make the generated DDL address the target.
///
/// Fails when two reference tables end up with the same name, since only one of
/// them could be compared.
pub(super) fn translate_reference_schema(
    target: &SchemaSide<'_>,
    target_tables: &[TableInfo],
    reference: &SchemaSide<'_>,
    tables: Vec<TableInfo>,
    creation_metadata: ReferenceMetadataMap,
) -> Result<(Vec<TableInfo>, ReferenceMetadataMap), String> {
    let from = match home_schema(reference.metadata) {
        HomeSchema::Named(schema) => schema,
        HomeSchema::Database => reference.database.to_string(),
        HomeSchema::Undeclared => return Ok((tables, creation_metadata)),
    };

    let to = match home_schema(target.metadata) {
        HomeSchema::Named(schema) => Some(schema),
        HomeSchema::Undeclared => return Ok((tables, creation_metadata)),
        HomeSchema::Database => match target_tables.first() {
            Some(table) => table.schema.clone(),
            None => tables
                .iter()
                .any(|table| table.schema.as_deref() == Some(from.as_str()))
                .then(|| target.database.to_string())
                .filter(|database| !database.is_empty()),
        },
    };

    let is_home = |schema: &Option<String>| {
        schema
            .as_deref()
            .is_none_or(|schema| schema == from.as_str())
    };

    let mut translated = HashSet::new();
    for table in &tables {
        let schema = if is_home(&table.schema) {
            to.as_deref()
        } else {
            table.schema.as_deref()
        };
        if !translated.insert((schema, table.name.as_str())) {
            return Err(dbflux_i18n::t!(
                "document.schema_diff.source.table_names_collide",
                table = qualified(&TableRef {
                    schema: schema.map(str::to_string),
                    name: table.name.clone(),
                })
            ));
        }
    }

    let tables = tables
        .into_iter()
        .map(|mut table| {
            if is_home(&table.schema) {
                table.schema = to.clone();
            }
            for foreign_key in table.foreign_keys.iter_mut().flatten() {
                if foreign_key.referenced_schema.as_deref() == Some(from.as_str()) {
                    foreign_key.referenced_schema = to.clone();
                }
            }
            table
        })
        .collect();

    let creation_metadata = creation_metadata
        .into_iter()
        .map(|((schema, name), mut metadata)| {
            if is_home(&schema) {
                metadata.schema = to.clone();
                ((to.clone(), name), metadata)
            } else {
                ((schema, name), metadata)
            }
        })
        .collect();

    Ok((tables, creation_metadata))
}

#[cfg(test)]
mod tests;
