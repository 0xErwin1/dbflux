//! Which database, tables and connection a comparison reads, and where Apply
//! writes.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use dbflux_core::{
    CodeGenerator, ColumnInfo, Connection, ConnectionProfile, DatabaseCategory, DbConfig, DbDriver,
    DbError, DbKind, DbSchemaInfo, DefaultSqlDialect, DriverCapabilities, DriverMetadata,
    DriverMetadataBuilder, ForeignKeyInfo, NoOpCodeGenerator, QueryHandle, QueryLanguage,
    QueryRequest, QueryResult, RelationalSchema, SchemaLoadingStrategy, SchemaSnapshot,
    SchemaSnapshotRecord, SnapshotDepth, SqlDialect, SyntaxInfo, TableChange, TableInfo,
    WritePrivilege, diff_schema,
};
use dbflux_driver_sqlite::SqliteDriver;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::{AppStateChanged, AppStateEntity};
use gpui::{AppContext, Entity, TestAppContext, WindowHandle, WindowOptions};
use uuid::Uuid;

use super::{SchemaSide, default_database, resolve_live_side, translate_reference_schema};
use crate::schema_diff::SchemaDiffDocument;
use crate::schema_diff::diff_source::DiffMode;

fn metadata(default_schema: Option<&str>, schemas: bool) -> DriverMetadata {
    let capabilities = if schemas {
        DriverCapabilities::SCHEMAS
    } else {
        DriverCapabilities::empty()
    };
    let syntax = SyntaxInfo {
        default_schema: default_schema.map(str::to_string),
        ..SyntaxInfo::default()
    };

    DriverMetadataBuilder::new(
        "test",
        "Test",
        DatabaseCategory::Relational,
        QueryLanguage::Sql,
    )
    .capabilities(capabilities)
    .syntax(syntax)
    .build()
}

fn mysql_like() -> DriverMetadata {
    metadata(None, false)
}

fn postgres_like() -> DriverMetadata {
    metadata(Some("public"), true)
}

fn table(schema: Option<&str>, name: &str) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: schema.map(str::to_string),
        columns: Some(vec![ColumnInfo {
            name: "id".to_string(),
            type_name: "integer".to_string(),
            nullable: false,
            is_primary_key: true,
            default_value: None,
            enum_values: None,
        }]),
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn with_foreign_key(mut table: TableInfo, referenced_schema: Option<&str>) -> TableInfo {
    table.foreign_keys = Some(vec![ForeignKeyInfo {
        name: "fk_owner".to_string(),
        columns: vec!["id".to_string()],
        referenced_table: "users".to_string(),
        referenced_schema: referenced_schema.map(str::to_string),
        referenced_columns: vec!["id".to_string()],
        on_delete: None,
        on_update: None,
    }]);
    table
}

fn translated_diff(
    target: (&DriverMetadata, &str, &[TableInfo]),
    reference: (&DriverMetadata, &str, Vec<TableInfo>),
) -> Vec<TableChange> {
    let (target_metadata, target_database, before) = target;
    let (reference_metadata, reference_database, tables) = reference;
    let (after, _) = translate_reference_schema(
        &SchemaSide {
            metadata: target_metadata,
            database: target_database,
        },
        before,
        &SchemaSide {
            metadata: reference_metadata,
            database: reference_database,
        },
        tables,
        HashMap::new(),
    )
    .expect("distinct names");
    diff_schema(before, &after)
}

#[test]
fn equal_databases_named_as_their_schema_have_no_differences() {
    let driver = mysql_like();
    let before = [
        table(Some("shop"), "users"),
        with_foreign_key(table(Some("shop"), "orders"), Some("shop")),
    ];
    let after = vec![
        table(Some("shop_dev"), "users"),
        with_foreign_key(table(Some("shop_dev"), "orders"), Some("shop_dev")),
    ];

    let changes = translated_diff((&driver, "shop", &before), (&driver, "shop_dev", after));

    assert!(changes.is_empty(), "{changes:?}");
}

#[test]
fn a_table_missing_from_the_target_is_created_in_the_target_database() {
    let driver = mysql_like();

    for before in [vec![table(Some("shop"), "users")], Vec::new()] {
        let after = vec![
            table(Some("shop_dev"), "users"),
            table(Some("shop_dev"), "orders"),
        ];
        let changes = translated_diff((&driver, "shop", &before), (&driver, "shop_dev", after));

        assert!(!changes.is_empty());
        for change in changes {
            let TableChange::TableAdded(added) = change else {
                panic!("only additions expected, got {change:?}");
            };
            assert_eq!(added.schema.as_deref(), Some("shop"));
        }
    }
}

#[test]
fn a_schema_named_like_its_database_is_not_renamed_on_an_engine_with_schemas() {
    let driver = postgres_like();
    let before = [table(Some("app"), "users")];

    let changes = translated_diff(
        (&driver, "app_dev", &before),
        (&driver, "app", vec![table(Some("app"), "users")]),
    );

    assert!(changes.is_empty(), "{changes:?}");
}

#[test]
fn engines_that_name_schemas_differently_match_on_their_home_schema() {
    let postgres = postgres_like();
    let mysql = mysql_like();

    let into_postgres = translated_diff(
        (&postgres, "app", &[table(Some("public"), "users")]),
        (&mysql, "shop", vec![table(Some("shop"), "users")]),
    );
    assert!(into_postgres.is_empty(), "{into_postgres:?}");

    let into_sqlite = translated_diff(
        (&mysql, "main", &[table(None, "users")]),
        (&postgres, "app", vec![table(Some("public"), "users")]),
    );
    assert!(into_sqlite.is_empty(), "{into_sqlite:?}");
}

#[test]
fn two_reference_tables_with_the_same_target_name_are_refused() {
    let sql_server = metadata(Some("dbo"), true);
    let postgres = postgres_like();

    let error = translate_reference_schema(
        &SchemaSide {
            metadata: &postgres,
            database: "app",
        },
        &[table(Some("public"), "users")],
        &SchemaSide {
            metadata: &sql_server,
            database: "app",
        },
        vec![table(Some("dbo"), "users"), table(Some("public"), "users")],
        HashMap::new(),
    )
    .expect_err("ambiguous tables");

    assert!(error.contains("public.users"), "{error}");
}

/// A connection to one database that records where its work is sent.
struct RecordingConnection {
    metadata: DriverMetadata,
    dialect: DefaultSqlDialect,
    code_generator: NoOpCodeGenerator,
    strategy: SchemaLoadingStrategy,
}

fn recording_connection(
    metadata: DriverMetadata,
    strategy: SchemaLoadingStrategy,
) -> Arc<dyn Connection> {
    Arc::new(RecordingConnection {
        metadata,
        dialect: DefaultSqlDialect,
        code_generator: NoOpCodeGenerator,
        strategy,
    })
}

impl Connection for RecordingConnection {
    fn metadata(&self) -> &DriverMetadata {
        &self.metadata
    }
    fn ping(&self) -> Result<(), DbError> {
        Ok(())
    }
    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }
    fn execute(&self, _request: &QueryRequest) -> Result<QueryResult, DbError> {
        Ok(QueryResult::empty())
    }
    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        Ok(())
    }
    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        Err(DbError::NotSupported("stub".to_string()))
    }
    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }
    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.strategy
    }
    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }
    fn code_generator(&self) -> &dyn CodeGenerator {
        &self.code_generator
    }
}

fn snapshot(current: Option<&str>, schema: &str, tables: &[&str]) -> SchemaSnapshot {
    SchemaSnapshot::relational(RelationalSchema {
        current_database: current.map(str::to_string),
        schemas: vec![DbSchemaInfo {
            name: schema.to_string(),
            tables: tables
                .iter()
                .map(|name| table(Some(schema), name))
                .collect(),
            views: Vec::new(),
            custom_types: None,
        }],
        ..Default::default()
    })
}

fn app_state(cx: &mut TestAppContext) -> Entity<AppStateEntity> {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(StorageRuntime::in_memory().expect("storage"))
                .expect("app state")
        })
    })
}

fn connect(
    app_state: &Entity<AppStateEntity>,
    name: &str,
    config: DbConfig,
    connection: Arc<dyn Connection>,
    schema: Option<SchemaSnapshot>,
    cx: &mut TestAppContext,
) -> Uuid {
    let profile = ConnectionProfile::new(name, config);
    let profile_id = profile.id;
    app_state.update(cx, |state, cx| {
        state.add_profile_in_folder(profile.clone(), None);
        state.apply_connect_profile(
            profile,
            connection,
            schema,
            None,
            false,
            WritePrivilege::Writable,
        );
        cx.emit(AppStateChanged);
    });
    profile_id
}

fn names(tables: &[TableInfo]) -> Vec<&str> {
    tables.iter().map(|table| table.name.as_str()).collect()
}

#[gpui::test]
fn a_database_other_than_the_primary_resolves_to_its_own_connection(cx: &mut TestAppContext) {
    let state = app_state(cx);
    let primary = recording_connection(
        postgres_like(),
        SchemaLoadingStrategy::ConnectionPerDatabase,
    );
    let secondary = recording_connection(
        postgres_like(),
        SchemaLoadingStrategy::ConnectionPerDatabase,
    );
    let profile_id = connect(
        &state,
        "server",
        DbConfig::default_postgres(),
        Arc::clone(&primary),
        Some(snapshot(Some("app"), "public", &["users"])),
        cx,
    );

    let error = state.read_with(cx, |state, _| {
        resolve_live_side(state, profile_id, Some("reports"))
            .err()
            .expect("a database without a connection is not loaded")
    });
    assert!(error.contains("reports"), "{error}");

    state.update(cx, |state, _| {
        state.facade.connections.add_database_connection(
            profile_id,
            "reports".to_string(),
            Arc::clone(&secondary),
            Some(snapshot(Some("reports"), "public", &["totals"])),
        );
    });

    state.read_with(cx, |state, _| {
        let reports = resolve_live_side(state, profile_id, Some("reports"))
            .expect("loaded")
            .expect("connected");
        assert!(Arc::ptr_eq(&reports.connection, &secondary));
        assert_eq!(names(&reports.tables), ["totals"]);

        let default = resolve_live_side(state, profile_id, None)
            .expect("loaded")
            .expect("connected");
        assert_eq!(default.database, "app");
        assert!(Arc::ptr_eq(&default.connection, &primary));
        assert_eq!(names(&default.tables), ["users"]);
    });
}

#[gpui::test]
fn a_lazy_database_is_refused_until_it_is_loaded(cx: &mut TestAppContext) {
    let state = app_state(cx);
    let profile_id = connect(
        &state,
        "server",
        DbConfig::default_mysql(),
        recording_connection(mysql_like(), SchemaLoadingStrategy::LazyPerDatabase),
        None,
        cx,
    );

    state.read_with(cx, |state, _| {
        assert_eq!(default_database(state, profile_id), None);
        let unnamed = resolve_live_side(state, profile_id, None).err();
        assert!(unnamed.is_some_and(|error| error.contains("server")));

        let unloaded = resolve_live_side(state, profile_id, Some("shop")).err();
        assert!(unloaded.is_some_and(|error| error.contains("shop")));
    });

    let listed_only = connect(
        &state,
        "listed",
        DbConfig::default_mysql(),
        recording_connection(mysql_like(), SchemaLoadingStrategy::LazyPerDatabase),
        Some(snapshot(Some("shop"), "shop", &[])),
        cx,
    );
    state.read_with(cx, |state, _| {
        assert!(resolve_live_side(state, listed_only, Some("shop")).is_err());
    });

    state.update(cx, |state, _| {
        state.facade.connections.set_database_schema(
            profile_id,
            "shop".to_string(),
            DbSchemaInfo {
                name: "shop".to_string(),
                tables: vec![table(Some("shop"), "users")],
                views: Vec::new(),
                custom_types: None,
            },
        );
    });

    state.read_with(cx, |state, _| {
        let side = resolve_live_side(state, profile_id, Some("shop"))
            .expect("loaded")
            .expect("connected");
        assert_eq!(names(&side.tables), ["users"]);
    });
}

fn open_sqlite(
    state: &Entity<AppStateEntity>,
    directory: &Path,
    name: &str,
    setup: &str,
    cx: &mut TestAppContext,
) -> (Uuid, Arc<dyn Connection>) {
    let config = DbConfig::SQLite {
        path: directory.join(format!("{name}.db")),
        connection_id: None,
    };
    let connection: Arc<dyn Connection> = Arc::from(
        SqliteDriver::new()
            .connect(&ConnectionProfile::new(name, config.clone()))
            .expect("open SQLite"),
    );
    connection
        .execute(&QueryRequest::new(setup))
        .expect("create schema");
    let schema = connection.schema().expect("read schema");
    let profile_id = connect(
        state,
        name,
        config,
        Arc::clone(&connection),
        Some(schema),
        cx,
    );
    (profile_id, connection)
}

fn open_document(
    state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    cx: &mut TestAppContext,
) -> WindowHandle<SchemaDiffDocument> {
    let state = state.clone();
    cx.foreground_executor()
        .block_test(cx.update(|cx| {
            cx.open_window(WindowOptions::default(), move |window, cx| {
                cx.new(|cx| SchemaDiffDocument::new(profile_id, None, state, window, cx))
            })
        }))
        .expect("window")
}

#[gpui::test]
fn two_sqlite_connections_report_only_their_real_differences(cx: &mut TestAppContext) {
    let directory = tempfile::tempdir().expect("directory");
    let state = app_state(cx);
    let (target, _) = open_sqlite(
        &state,
        directory.path(),
        "target",
        "CREATE TABLE users (id INTEGER PRIMARY KEY); CREATE TABLE same (id INTEGER PRIMARY KEY)",
        cx,
    );
    let (reference, _) = open_sqlite(
        &state,
        directory.path(),
        "reference",
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT); \
         CREATE TABLE same (id INTEGER PRIMARY KEY); \
         CREATE TABLE orders (id INTEGER PRIMARY KEY)",
        cx,
    );

    let window = open_document(&state, target, cx);
    cx.run_until_parked();
    window
        .update(cx, |document, _, cx| {
            let (databases, _) = document.live_reference_candidates(cx);
            assert!(databases.is_empty(), "its own database: {databases:?}");

            document.select_reference_connection(reference, cx);
            document.compute_diff(cx);
        })
        .expect("compute");
    cx.run_until_parked();

    window
        .read_with(cx, |document, _| {
            let mut headers: Vec<_> = document
                .groups()
                .iter()
                .map(|group| (group.header(), group.table_action.is_some()))
                .collect();
            headers.sort_unstable();
            assert_eq!(headers, [("orders", true), ("users", false)]);
        })
        .expect("read");
}

/// Reads a live table to create it, as MySQL does with `SHOW CREATE TABLE`.
struct ShowCreateConnection(RecordingConnection);

impl ShowCreateConnection {
    const TABLES: [(&'static str, &'static str); 3] = [
        ("shop", "users"),
        ("shop_dev", "users"),
        ("shop_dev", "orders"),
    ];

    /// Why the live table cannot be read, if it does not exist.
    fn missing(table: &TableInfo) -> Option<DbError> {
        let schema = table.schema.as_deref().unwrap_or_default();
        (!Self::TABLES.contains(&(schema, table.name.as_str()))).then(|| {
            DbError::query_failed(format!("Table '{schema}.{}' doesn't exist", table.name))
        })
    }
}

impl Connection for ShowCreateConnection {
    fn metadata(&self) -> &DriverMetadata {
        self.0.metadata()
    }
    fn ping(&self) -> Result<(), DbError> {
        Ok(())
    }
    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }
    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        self.0.execute(request)
    }
    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        Ok(())
    }
    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        self.0.schema()
    }
    fn kind(&self) -> DbKind {
        DbKind::MySQL
    }
    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.0.strategy
    }
    fn dialect(&self) -> &dyn SqlDialect {
        self.0.dialect()
    }
    fn code_generator(&self) -> &dyn CodeGenerator {
        self.0.code_generator()
    }
    fn table_details(
        &self,
        _database: &str,
        schema: Option<&str>,
        name: &str,
    ) -> Result<TableInfo, DbError> {
        let details = table(schema, name);
        Self::missing(&details).map_or(Ok(details), Err)
    }
    fn generate_code(&self, generator: &str, table: &TableInfo) -> Result<String, DbError> {
        assert_eq!(generator, "create_table");
        match Self::missing(table) {
            Some(error) => Err(error),
            None => Ok(format!("CREATE TABLE {} (id INTEGER)", table.name)),
        }
    }
}

fn connect_show_create(
    state: &Entity<AppStateEntity>,
    name: &str,
    cx: &mut TestAppContext,
) -> (Uuid, Arc<dyn Connection>) {
    let connection: Arc<dyn Connection> = Arc::new(ShowCreateConnection(RecordingConnection {
        metadata: mysql_like(),
        dialect: DefaultSqlDialect,
        code_generator: NoOpCodeGenerator,
        strategy: SchemaLoadingStrategy::LazyPerDatabase,
    }));
    let profile_id = connect(
        state,
        name,
        DbConfig::default_mysql(),
        Arc::clone(&connection),
        None,
        cx,
    );
    state.update(cx, |state, _| {
        for (database, tables) in [
            ("shop", ["users"].as_slice()),
            ("shop_dev", ["users", "orders"].as_slice()),
        ] {
            state.facade.connections.set_database_schema(
                profile_id,
                database.to_string(),
                DbSchemaInfo {
                    name: database.to_string(),
                    tables: tables
                        .iter()
                        .map(|name| table(Some(database), name))
                        .collect(),
                    views: Vec::new(),
                    custom_types: None,
                },
            );
        }
        state.set_active_database(profile_id, Some("shop_dev".to_string()));
    });
    (profile_id, connection)
}

#[test]
fn a_copy_that_fails_says_why_the_reference_could_not_be_read() {
    use crate::schema_diff::apply::{TableLevelAction, build_statements_for_copied_table_action};

    let connection = ShowCreateConnection(RecordingConnection {
        metadata: mysql_like(),
        dialect: DefaultSqlDialect,
        code_generator: NoOpCodeGenerator,
        strategy: SchemaLoadingStrategy::LazyPerDatabase,
    });
    let action = TableLevelAction::Create(Box::new(table(Some("shop"), "gone")), None);

    let rejection =
        build_statements_for_copied_table_action(&connection, &action, Some("shop_dev"))
            .expect_err("the table is in neither database");
    assert!(
        rejection.reason.contains("shop_dev.gone"),
        "{}",
        rejection.reason
    );
}

/// The list follows the session's database when the document names none, both
/// while it loads and after.
#[gpui::test]
fn snapshots_follow_the_database_being_compared(cx: &mut TestAppContext) {
    let state = app_state(cx);
    let (profile_id, _) = connect_show_create(&state, "target", cx);
    let repo = cx.update(|cx| Arc::clone(&state.read(cx).inner.schema_snapshot_repo));
    let [shop, shop_dev] = ["shop", "shop_dev"].map(|database| {
        let id = Uuid::now_v7();
        repo.insert(&SchemaSnapshotRecord {
            id,
            profile_id,
            database: Some(database.to_string()),
            captured_at: 1,
            fingerprint: database.to_string(),
            depth: SnapshotDepth::Shallow,
            tables: Vec::new(),
            creation_metadata: Vec::new(),
        })
        .expect("snapshot");
        id
    });
    let window = open_document(&state, profile_id, cx);
    cx.run_until_parked();

    let listed = |cx: &mut TestAppContext| {
        cx.run_until_parked();
        window
            .read_with(cx, |document, cx| {
                let options = document.snapshot_options(cx);
                options.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
            })
            .expect("read")
    };

    window
        .update(cx, |document, _, cx| {
            document.set_mode(DiffMode::SnapshotVsLive, cx);
        })
        .expect("load");
    state.update(cx, |state, _| {
        state.set_active_database(profile_id, Some("shop".to_string()));
    });
    assert_eq!(listed(cx), [shop]);

    state.update(cx, |state, cx| {
        state.set_active_database(profile_id, Some("shop_dev".to_string()));
        cx.emit(AppStateChanged);
    });
    assert_eq!(listed(cx), [shop_dev]);
}

/// The new table exists only in the reference database, so a driver that reads
/// it to create it must read it there. On another server the same name can be a
/// different table, so the creation stays refused.
#[gpui::test]
fn a_new_table_is_copied_only_within_the_same_connection(cx: &mut TestAppContext) {
    use crate::schema_diff::apply::DdlApplyDeps;
    use crate::schema_diff::apply_session::prepare_changeset;
    use crate::schema_diff::diff_source::TableActionOutcome;
    use dbflux_core::MutationPolicy;

    let state = app_state(cx);
    let (target, connection) = connect_show_create(&state, "target", cx);
    let (other, _) = connect_show_create(&state, "other", cx);

    let document_state = state.clone();
    let window = cx
        .foreground_executor()
        .block_test(cx.update(|cx| {
            cx.open_window(WindowOptions::default(), move |window, cx| {
                cx.new(|cx| {
                    let shop = Some("shop".to_string());
                    SchemaDiffDocument::new(target, shop, document_state, window, cx)
                })
            })
        }))
        .expect("window");
    cx.run_until_parked();

    for (same_connection, pick) in [(true, None), (false, Some(other))] {
        window
            .update(cx, |document, _, cx| {
                match pick {
                    Some(profile_id) => document.select_reference_connection(profile_id, cx),
                    None => document.select_same_connection_database("shop_dev".to_string(), cx),
                }
                document.compute_diff(cx);
            })
            .expect("compute");
        cx.run_until_parked();

        let selection = window
            .read_with(cx, |document, _| {
                let [group] = document.groups() else {
                    panic!("only the missing table is different");
                };
                assert_eq!(group.header(), "shop.orders");
                assert_eq!(
                    matches!(
                        group.table_action,
                        Some(TableActionOutcome::Applicable { .. })
                    ),
                    same_connection
                );
                document.selected_changes()
            })
            .expect("read");
        if !same_connection {
            assert!(selection.changes.is_empty());
            continue;
        }

        let deps = DdlApplyDeps {
            connection: Arc::clone(&connection),
            database: Some("shop".to_string()),
            event_sink: None,
            connection_id: "connection".to_string(),
            driver_id: "test".to_string(),
            policy: MutationPolicy::Allowed,
            read_only_reason: None,
            notices: Default::default(),
        };
        let prepared = prepare_changeset(
            &connection,
            deps,
            &[table(Some("shop"), "users")],
            &selection,
        )
        .expect("prepare");
        assert!(
            prepared
                .executable_preview()
                .contains("CREATE TABLE orders (id INTEGER)")
        );
    }
}

/// Statements reach the driver with the database they belong to.
#[test]
fn apply_sends_every_statement_to_the_compared_database() {
    use crate::schema_diff::apply::{DdlApplyDeps, FrozenDdlApply};
    use dbflux_core::{MutationPolicy, TableRef};

    struct Databases(Mutex<Vec<(String, Option<String>)>>, RecordingConnection);

    impl Connection for Databases {
        fn metadata(&self) -> &DriverMetadata {
            self.1.metadata()
        }
        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }
        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }
        fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
            self.0
                .lock()
                .map_err(|error| DbError::query_failed(error.to_string()))?
                .push((request.sql.clone(), request.database.clone()));
            Ok(QueryResult::empty())
        }
        fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
            Ok(())
        }
        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            self.1.schema()
        }
        fn kind(&self) -> DbKind {
            DbKind::Postgres
        }
        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.1.strategy
        }
        fn dialect(&self) -> &dyn SqlDialect {
            self.1.dialect()
        }
        fn code_generator(&self) -> &dyn CodeGenerator {
            self.1.code_generator()
        }
        fn supports_transactional_ddl(&self) -> bool {
            self.1
                .metadata
                .capabilities
                .contains(DriverCapabilities::SCHEMAS)
        }
    }

    for metadata in [postgres_like(), mysql_like()] {
        let connection = Arc::new(Databases(
            Mutex::default(),
            RecordingConnection {
                metadata,
                dialect: DefaultSqlDialect,
                code_generator: NoOpCodeGenerator,
                strategy: SchemaLoadingStrategy::LazyPerDatabase,
            },
        ));
        let deps = DdlApplyDeps {
            connection: Arc::clone(&connection) as Arc<dyn Connection>,
            database: Some("shop".to_string()),
            event_sink: None,
            connection_id: "connection".to_string(),
            driver_id: "test".to_string(),
            policy: MutationPolicy::Allowed,
            read_only_reason: None,
            notices: Default::default(),
        };

        FrozenDdlApply::legacy_unit(
            TableRef::new("users"),
            deps,
            vec!["ALTER TABLE users ADD COLUMN email TEXT".to_string()],
        )
        .execute()
        .expect("apply");

        let sent = connection.0.lock().expect("requests");
        assert!(!sent.is_empty());
        for (sql, database) in sent.iter() {
            assert_eq!(database.as_deref(), Some("shop"), "{sql}");
        }
    }
}
