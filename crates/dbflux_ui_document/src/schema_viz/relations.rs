use gpui::*;

use dbflux_core::{
    CancelToken, CollectionPresentation, ColumnInfo, Connection, DbError, DbSchemaInfo,
    DriverMetadata, ForeignKeyInfo, IndexData, IndexInfo, SchemaColumnInfo, SchemaForeignKeyInfo,
    SchemaIndexInfo, TableInfo,
};
use dbflux_schema_viz::{
    graph::SchemaGraph,
    layout::{LayoutFormat, LayoutResult},
};
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::Arc;

use super::{SchemaVizDocument, SchemaVizMode};

/// Tests for SchemaVizDocument logic (pure unit tests — no GPUI harness required).
/// Bulk metadata fetched for one schema. `columns_ok` is false when the
/// driver has no bulk column path and the schema keeps the per-table path.
pub(super) struct SchemaBulk {
    pub(super) columns: HashMap<String, Vec<ColumnInfo>>,
    pub(super) indexes: HashMap<String, Vec<IndexInfo>>,
    pub(super) foreign_keys: Vec<SchemaForeignKeyInfo>,
    pub(super) columns_ok: bool,
    /// Exactly what each bulk seam returned, kept so the loader can hand the
    /// unfiltered result back for cache seeding. `None` means the seam was
    /// never called or it failed — the cache must never be seeded from a
    /// degraded empty stand-in.
    pub(super) fetched_columns: Option<Vec<SchemaColumnInfo>>,
    pub(super) fetched_indexes: Option<Vec<SchemaIndexInfo>>,
    pub(super) fetched_foreign_keys: Option<Vec<SchemaForeignKeyInfo>>,
}

impl SchemaBulk {
    pub(super) fn relation_is_complete(&self, table: &TableInfo) -> bool {
        // A relation present in the column map always takes the fabrication
        // path. Its Some(empty) indexes/FKs may be stand-ins for failed seams,
        // so only successful bulk results prove those parts were loaded. Any
        // other relation came from `table_details`, which never merges the
        // bulk results, so only the fields it returned prove completeness.
        let fabricated = self.columns.contains_key(&table.name);
        if fabricated {
            self.fetched_indexes.is_some() && self.fetched_foreign_keys.is_some()
        } else {
            table.columns.is_some() && table.indexes.is_some() && table.foreign_keys.is_some()
        }
    }

    /// The cache-seed view of this schema's bulk result: the rows exactly as
    /// fetched, including every relation the diagram itself did not use.
    pub(super) fn cache_seed(&self, database: &str, schema: Option<&str>) -> FetchedSchemaBulk {
        FetchedSchemaBulk {
            database: database.to_string(),
            schema: schema.map(str::to_string),
            columns: self.fetched_columns.clone(),
            indexes: self.fetched_indexes.clone(),
            foreign_keys: self.fetched_foreign_keys.clone(),
        }
    }
}

/// One schema's unfiltered bulk metadata, handed back by the loader so the
/// caller can seed the connection manager's per-schema caches. A populated
/// schema key in those caches means "fully loaded", so these carry the whole
/// per-schema result — including relations the diagram filtered out.
pub(super) struct FetchedSchemaBulk {
    pub(super) database: String,
    pub(super) schema: Option<String>,
    pub(super) columns: Option<Vec<SchemaColumnInfo>>,
    pub(super) indexes: Option<Vec<SchemaIndexInfo>>,
    pub(super) foreign_keys: Option<Vec<SchemaForeignKeyInfo>>,
}

/// What `load_focused_schema_blocking` produced for one diagram load.
pub(super) struct LoadedSchemaData {
    pub(super) complete: bool,
    pub(super) tables: Vec<TableInfo>,
    pub(super) graph: SchemaGraph,
    pub(super) layout: LayoutResult,
    pub(super) capped: bool,
    /// Relations assembled from either path — bulk or per-table
    /// `table_details` (useful for audit events on cancel).
    pub(super) tables_loaded: usize,
    /// One entry per distinct schema whose bulk data was fetched.
    pub(super) bulk: Vec<FetchedSchemaBulk>,
}

/// Outcome of loading one relation for the diagram.
pub(super) enum LoadedRelation {
    Loaded(TableInfo),
    Failed(DbError),
    Cancelled,
}

/// Metadata seam for the schema-diagram loader so it can be unit-tested with
/// a fake instead of a live connection. Every schema-scoped method carries
/// the database name: `ConnectionPerDatabase` drivers and the MySQL and MSSQL
/// `schema_for_database` implementations treat it as load-bearing.
pub(super) trait MetadataSource {
    #[allow(clippy::result_large_err)]
    fn metadata(&self) -> &DriverMetadata;

    #[allow(clippy::result_large_err)]
    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError>;

    #[allow(clippy::result_large_err)]
    fn schema_columns(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaColumnInfo>, DbError>;

    #[allow(clippy::result_large_err)]
    fn schema_indexes(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaIndexInfo>, DbError>;

    #[allow(clippy::result_large_err)]
    fn schema_foreign_keys(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaForeignKeyInfo>, DbError>;

    #[allow(clippy::result_large_err)]
    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError>;
}

#[allow(clippy::result_large_err)]
impl MetadataSource for Arc<dyn Connection> {
    fn metadata(&self) -> &DriverMetadata {
        self.as_ref().metadata()
    }

    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        self.as_ref().table_details(database, schema, table)
    }

    fn schema_columns(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaColumnInfo>, DbError> {
        self.as_ref().schema_columns(database, schema)
    }

    fn schema_indexes(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaIndexInfo>, DbError> {
        self.as_ref().schema_indexes(database, schema)
    }

    fn schema_foreign_keys(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaForeignKeyInfo>, DbError> {
        self.as_ref().schema_foreign_keys(database, schema)
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        self.as_ref().schema_for_database(database)
    }
}

impl SchemaVizDocument {
    /// Fabricates a `TableInfo` for one relation from that relation's
    /// schema-scoped bulk data. Pure, so tests can drive it directly.
    ///
    /// Returns `None` when the relation is absent from the column map so the
    /// caller can fall back to `table_details` for that relation alone. The
    /// column and index maps are keyed per schema and are never merged across
    /// schemas: `SchemaColumnInfo` carries no schema field, so a same-named
    /// table in two schemas must not cross-contaminate.
    pub(super) fn fabricated_table_from_bulk(
        name: &str,
        schema: Option<&str>,
        columns: &HashMap<String, Vec<ColumnInfo>>,
        indexes: &HashMap<String, Vec<IndexInfo>>,
        foreign_keys: &[SchemaForeignKeyInfo],
    ) -> Option<TableInfo> {
        let table_columns = columns.get(name)?;
        let table_indexes = indexes.get(name).cloned().unwrap_or_default();
        let foreign_keys = foreign_keys
            .iter()
            .filter(|fk| fk.table_name == name)
            .map(|fk| ForeignKeyInfo {
                name: fk.name.clone(),
                columns: fk.columns.clone(),
                referenced_table: fk.referenced_table.clone(),
                referenced_schema: fk.referenced_schema.clone(),
                referenced_columns: fk.referenced_columns.clone(),
                on_delete: fk.on_delete.clone(),
                on_update: fk.on_update.clone(),
            })
            .collect();

        Some(TableInfo {
            name: name.to_owned(),
            schema: schema.map(str::to_owned),
            columns: Some(table_columns.clone()),
            indexes: Some(IndexData::Relational(table_indexes)),
            foreign_keys: Some(foreign_keys),
            constraints: None,
            sample_fields: None,
            presentation: CollectionPresentation::DataGrid,
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        })
    }

    /// Bulk metadata for one schema, from one attempt per method. When
    /// `schema_columns` is not supported the whole schema keeps the per-table
    /// path (`columns_ok: false`); index and foreign-key failures only log and
    /// degrade to empty, they never fail the load.
    pub(super) fn bulk_metadata(
        source: &dyn MetadataSource,
        database: &str,
        schema: Option<&str>,
        foreign_keys_when_unsupported: bool,
    ) -> SchemaBulk {
        let (columns, columns_ok, fetched_columns) = match source.schema_columns(database, schema) {
            Ok(rows) => {
                let mut map: HashMap<String, Vec<ColumnInfo>> = HashMap::new();
                for row in &rows {
                    map.entry(row.table_name.clone())
                        .or_default()
                        .push(row.column.clone());
                }
                (map, true, Some(rows))
            }
            Err(error) => {
                log::debug!(
                    "Bulk column load not supported for schema {:?}: {}",
                    schema,
                    error
                );
                (HashMap::new(), false, None)
            }
        };

        let (indexes, fetched_indexes) = if columns_ok {
            match source.schema_indexes(database, schema) {
                Ok(rows) => {
                    let mut map: HashMap<String, Vec<IndexInfo>> = HashMap::new();
                    for row in &rows {
                        map.entry(row.table_name.clone())
                            .or_default()
                            .push(IndexInfo {
                                name: row.name.clone(),
                                columns: row.columns.clone(),
                                is_unique: row.is_unique,
                                is_primary: row.is_primary,
                            });
                    }
                    (map, Some(rows))
                }
                Err(error) => {
                    log::warn!("Failed to list indexes for schema {:?}: {}", schema, error);
                    (HashMap::new(), None)
                }
            }
        } else {
            (HashMap::new(), None)
        };

        let (foreign_keys, fetched_foreign_keys) = if columns_ok || foreign_keys_when_unsupported {
            match source.schema_foreign_keys(database, schema) {
                Ok(foreign_keys) => (foreign_keys.clone(), Some(foreign_keys)),
                Err(error) => {
                    log::warn!(
                        "Failed to list foreign keys for schema {:?}: {}",
                        schema,
                        error
                    );
                    (Vec::new(), None)
                }
            }
        } else {
            (Vec::new(), None)
        };

        SchemaBulk {
            columns,
            indexes,
            foreign_keys,
            columns_ok,
            fetched_columns,
            fetched_indexes,
            fetched_foreign_keys,
        }
    }

    /// Loads one relation, preferring the bulk data of its schema and falling
    /// back to `table_details` for the relation alone. The schema's bulk
    /// attempt happens here if it has not run yet — once per distinct schema.
    pub(super) fn load_relation(
        source: &dyn MetadataSource,
        database: &str,
        schema: Option<&str>,
        name: &str,
        bulk: &mut HashMap<Option<String>, SchemaBulk>,
        cancel_token: &CancelToken,
    ) -> LoadedRelation {
        let schema_bulk = match bulk.entry(schema.map(str::to_owned)) {
            Entry::Vacant(slot) => {
                slot.insert(Self::bulk_metadata(source, database, schema, false))
            }
            Entry::Occupied(slot) => slot.into_mut(),
        };

        if schema_bulk.columns_ok
            && let Some(assembled) = Self::fabricated_table_from_bulk(
                name,
                schema,
                &schema_bulk.columns,
                &schema_bulk.indexes,
                &schema_bulk.foreign_keys,
            )
        {
            return LoadedRelation::Loaded(assembled);
        }

        if cancel_token.is_cancelled() {
            return LoadedRelation::Cancelled;
        }

        match source.table_details(database, schema, name) {
            Ok(details) => LoadedRelation::Loaded(normalize_table_identity(details, schema)),
            Err(error) => LoadedRelation::Failed(error),
        }
    }

    /// Loads schema data (blocking, runs on background executor).
    /// The connection must be the correct per-database connection (obtained via
    /// `connection_for_task_target` in `SchemaVizDocument::new`), not the primary connection.
    ///
    /// The `cancel_token` is checked at key points to allow cancellation.
    /// Returns the diagram data plus, in `LoadedSchemaData::bulk`, every
    /// schema's unfiltered bulk result so the caller can seed the connection
    /// manager's per-schema caches.
    #[allow(clippy::collapsible_if)]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn load_focused_schema_blocking(
        database: Option<String>,
        mode: SchemaVizMode,
        source: &dyn MetadataSource,
        cancel_token: Arc<CancelToken>,
    ) -> Result<LoadedSchemaData, String> {
        // A driver with no database dimension, such as a single-file database,
        // names its sidebar nodes with the schema alone, so the diagram is
        // opened without a database. Its schema stands in for the database
        // name, which is how the sidebar's other consumers of those ids
        // resolve it (`database.as_deref().unwrap_or(schema)` when a table is
        // dropped). An empty name names nothing either, so the load only fails
        // when neither input carries one.
        let db_name = database
            .filter(|database| !database.is_empty())
            .or_else(|| match &mode {
                SchemaVizMode::Focused { schema, .. } => {
                    schema.clone().filter(|schema| !schema.is_empty())
                }
                SchemaVizMode::Global => None,
            })
            .ok_or_else(|| dbflux_i18n::t!("document.schema_viz.error.no_database"))?;

        match mode {
            SchemaVizMode::Focused { table, schema } => {
                let metadata = source.metadata();
                if !metadata
                    .capabilities
                    .contains(dbflux_core::DriverCapabilities::FOREIGN_KEYS)
                {
                    return Err(dbflux_i18n::t!(
                        "document.schema_viz.error.foreign_keys_unsupported"
                    ));
                }

                if cancel_token.is_cancelled() {
                    return Err("Cancelled".into());
                }

                // Bulk metadata is attempted once per distinct schema and the
                // bulk-vs-per-table decision is made once per schema. The
                // focal schema is attempted first, so discovering outbound
                // references never triggers a second call for it.
                let mut bulk: HashMap<Option<String>, SchemaBulk> = HashMap::new();
                bulk.insert(
                    schema.clone(),
                    Self::bulk_metadata(source, &db_name, schema.as_deref(), true),
                );

                let focal_table = match Self::load_relation(
                    source,
                    &db_name,
                    schema.as_deref(),
                    &table,
                    &mut bulk,
                    &cancel_token,
                ) {
                    LoadedRelation::Loaded(details) => details,
                    LoadedRelation::Failed(e) => {
                        return Err(dbflux_i18n::t!(
                            "document.schema_viz.error.fetch_table_details_failed",
                            error = e
                        ));
                    }
                    LoadedRelation::Cancelled => return Err("Cancelled".into()),
                };

                if cancel_token.is_cancelled() {
                    return Err("Cancelled".into());
                }

                let mut all_table_names: HashSet<(Option<String>, String)> = HashSet::new();
                all_table_names.insert((schema.clone(), table.clone()));

                if let Some(ref fks) = focal_table.foreign_keys {
                    for fk in fks {
                        all_table_names
                            .insert((fk.referenced_schema.clone(), fk.referenced_table.clone()));
                    }
                }

                // The focal table's own foreign keys only name the tables it
                // references. Tables that reference *it* declare that in their own
                // DDL, so ask the driver for every foreign key in the schema and
                // keep the ones pointing here. A driver without the batch query
                // returns an empty list, and the scan over the loaded tables below
                // still finds whatever it can see.
                // The focal schema's foreign keys arrived with the bulk
                // attempt above (also on the fallback path — `bulk_metadata`
                // fetches them when asked); failures already degraded to an
                // empty list with a warning.
                let focal_foreign_keys = bulk
                    .get(&schema)
                    .map(|schema_bulk| schema_bulk.foreign_keys.clone())
                    .unwrap_or_default();
                for name in
                    Self::inbound_neighbor_names(&focal_foreign_keys, &table, schema.as_deref())
                {
                    all_table_names.insert((schema.clone(), name));
                }

                let mut all_tables = Vec::with_capacity(all_table_names.len());
                all_tables.push(focal_table.clone());
                let mut tables_loaded = 1; // focal table already loaded

                for (tbl_schema, tbl_name) in &all_table_names {
                    if tbl_name == &table && tbl_schema.as_deref() == schema.as_deref() {
                        continue;
                    }

                    if cancel_token.is_cancelled() {
                        return Err("Cancelled".into());
                    }

                    match Self::load_relation(
                        source,
                        &db_name,
                        tbl_schema.as_deref(),
                        tbl_name,
                        &mut bulk,
                        &cancel_token,
                    ) {
                        LoadedRelation::Loaded(details) => {
                            tables_loaded += 1;
                            all_tables.push(details);
                        }
                        LoadedRelation::Failed(e) => {
                            log::warn!(
                                "Failed to fetch details for table {}.{:?}: {}",
                                tbl_schema.as_deref().unwrap_or("<default>"),
                                tbl_name,
                                e
                            );
                        }
                        LoadedRelation::Cancelled => return Err("Cancelled".into()),
                    }
                }

                let inbound_neighbors =
                    Self::find_inbound_references(&all_tables, schema.as_deref(), &table);

                for (s, n) in inbound_neighbors {
                    all_table_names.insert((Some(s), n));
                }

                for (tbl_schema, tbl_name) in &all_table_names {
                    if !all_tables.iter().any(|t| {
                        t.name == *tbl_name && t.schema.as_deref() == tbl_schema.as_deref()
                    }) {
                        if cancel_token.is_cancelled() {
                            return Err("Cancelled".into());
                        }

                        match Self::load_relation(
                            source,
                            &db_name,
                            tbl_schema.as_deref(),
                            tbl_name,
                            &mut bulk,
                            &cancel_token,
                        ) {
                            LoadedRelation::Loaded(details) => {
                                tables_loaded += 1;
                                all_tables.push(details);
                            }
                            LoadedRelation::Failed(_) => {}
                            LoadedRelation::Cancelled => return Err("Cancelled".into()),
                        }
                    }
                }

                // Judge the final required relation set: the existing second
                // pass can recover a neighbor whose first detail request failed.
                let complete = bulk
                    .get(&schema)
                    .is_some_and(|schema_bulk| schema_bulk.fetched_foreign_keys.is_some())
                    && all_table_names.iter().all(|(schema, name)| {
                        all_tables.iter().any(|table| {
                            table.name == *name
                                && table.schema == *schema
                                && bulk.get(schema).is_some_and(|schema_bulk| {
                                    schema_bulk.relation_is_complete(table)
                                })
                        })
                    });
                let graph = SchemaGraph::build(&all_tables);
                let focused_graph = graph.neighborhood(&table, schema.as_deref(), 1);
                let layout = dbflux_schema_viz::layout::compute_layout(
                    &focused_graph,
                    LayoutFormat::LeftRight,
                    Some((table.as_str(), schema.as_deref())),
                    true,
                    false,
                );

                Ok(LoadedSchemaData {
                    tables: all_tables,
                    graph: focused_graph,
                    layout,
                    capped: false,
                    tables_loaded,
                    complete,
                    bulk: bulk
                        .into_iter()
                        .map(|(schema, schema_bulk)| {
                            schema_bulk.cache_seed(&db_name, schema.as_deref())
                        })
                        .collect(),
                })
            }
            SchemaVizMode::Global => {
                let metadata = source.metadata();
                if !metadata
                    .capabilities
                    .contains(dbflux_core::DriverCapabilities::FOREIGN_KEYS)
                {
                    return Err(dbflux_i18n::t!(
                        "document.schema_viz.error.foreign_keys_unsupported"
                    ));
                }

                // Load ALL tables in the database
                let schema_info = source.schema_for_database(&db_name).map_err(|e| {
                    dbflux_i18n::t!("document.schema_viz.error.list_tables_failed", error = e)
                })?;

                if cancel_token.is_cancelled() {
                    return Err("Cancelled".into());
                }

                const TABLE_CAP: usize = 100;
                let capped = schema_info.tables.len() > TABLE_CAP;
                let tables_to_load: Vec<_> =
                    schema_info.tables.into_iter().take(TABLE_CAP).collect();

                let mut all_table_details = Vec::with_capacity(tables_to_load.len());
                let mut tables_loaded = 0;

                let mut bulk: HashMap<Option<String>, SchemaBulk> = HashMap::new();

                for tbl in &tables_to_load {
                    if cancel_token.is_cancelled() {
                        return Err("Cancelled".into());
                    }

                    // One bulk attempt per distinct schema, on the first
                    // relation seen from it; the fallback decision is made
                    // once per schema.
                    match Self::load_relation(
                        source,
                        &db_name,
                        tbl.schema.as_deref(),
                        &tbl.name,
                        &mut bulk,
                        &cancel_token,
                    ) {
                        LoadedRelation::Loaded(details) => {
                            tables_loaded += 1;
                            all_table_details.push(details);
                        }
                        LoadedRelation::Failed(e) => {
                            log::warn!("Failed to fetch details for {}: {}", tbl.name, e)
                        }
                        LoadedRelation::Cancelled => return Err("Cancelled".into()),
                    }
                }

                let complete = tables_to_load.iter().all(|required| {
                    all_table_details.iter().any(|table| {
                        table.name == required.name
                            && table.schema == required.schema
                            && bulk
                                .get(&required.schema)
                                .is_some_and(|schema_bulk| schema_bulk.relation_is_complete(table))
                    })
                });
                let graph = SchemaGraph::build(&all_table_details);
                let layout = Self::initial_global_layout(&graph);

                Ok(LoadedSchemaData {
                    tables: all_table_details,
                    graph,
                    layout,
                    capped,
                    tables_loaded,
                    complete,
                    bulk: bulk
                        .into_iter()
                        .map(|(schema, schema_bulk)| {
                            schema_bulk.cache_seed(&db_name, schema.as_deref())
                        })
                        .collect(),
                })
            }
        }
    }

    pub(super) fn initial_global_layout(graph: &SchemaGraph) -> LayoutResult {
        dbflux_schema_viz::layout::compute_layout(graph, LayoutFormat::LeftRight, None, true, false)
    }

    /// Finds tables that reference the focal table via FK.
    /// Uses the already-fetched tables (which have FK data populated via table_details).
    pub(super) fn find_inbound_references(
        tables: &[TableInfo],
        focal_schema: Option<&str>,
        focal_table: &str,
    ) -> Vec<(String, String)> {
        let mut neighbors = Vec::new();

        for tbl in tables {
            let Some(ref fks) = tbl.foreign_keys else {
                continue;
            };
            for fk in fks {
                if fk.referenced_table == focal_table
                    && fk.referenced_schema.as_deref() == focal_schema
                {
                    neighbors.push((
                        tbl.schema.clone().unwrap_or_else(|| "main".to_string()),
                        tbl.name.clone(),
                    ));
                }
            }
        }

        neighbors
    }

    /// Names of the tables that declare a foreign key pointing at `focal_table`.
    ///
    /// `schema_foreign_keys` is scoped to one schema and reports the keys that
    /// schema's tables declare, so the declaring table lives in that same schema.
    pub(super) fn inbound_neighbor_names(
        schema_foreign_keys: &[dbflux_core::SchemaForeignKeyInfo],
        focal_table: &str,
        focal_schema: Option<&str>,
    ) -> Vec<String> {
        let mut names: Vec<String> = schema_foreign_keys
            .iter()
            .filter(|fk| {
                fk.table_name != focal_table
                    && fk.referenced_table == focal_table
                    && Self::same_namespace(fk.referenced_schema.as_deref(), focal_schema)
            })
            .map(|fk| fk.table_name.clone())
            .collect();
        names.sort();
        names.dedup();
        names
    }

    /// Whether a foreign key's referenced schema and the focal node's schema mean
    /// the same namespace. A driver that reports no referenced schema and a node
    /// the sidebar opened without one are the same place, not different ones.
    pub(super) fn same_namespace(referenced: Option<&str>, focal: Option<&str>) -> bool {
        match (referenced, focal) {
            (Some(referenced), Some(focal)) => referenced == focal,
            _ => true,
        }
    }
}

/// Gives a table read from the driver the identity it was requested under.
///
/// A driver with an implicit schema reports `None` on its table details and on
/// the foreign keys that point inside the same namespace, while the sidebar
/// names the same tables with the schema they are listed under. The request
/// names the identity, so a table that reports no schema takes the requested
/// one, and so do its keys that name none; otherwise the graph, the focused
/// lookup and the designer disagree on what a table is. A table that reports
/// its own schema is left as the driver said.
pub(super) fn normalize_table_identity(
    mut table: TableInfo,
    requested_schema: Option<&str>,
) -> TableInfo {
    let (None, Some(requested)) = (table.schema.as_ref(), requested_schema) else {
        return table;
    };

    table.schema = Some(requested.to_owned());
    if let Some(foreign_keys) = table.foreign_keys.as_mut() {
        for foreign_key in foreign_keys
            .iter_mut()
            .filter(|foreign_key| foreign_key.referenced_schema.is_none())
        {
            foreign_key.referenced_schema = Some(requested.to_owned());
        }
    }
    table
}
