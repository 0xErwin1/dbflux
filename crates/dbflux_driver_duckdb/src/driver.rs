//! Driver registration surface: metadata, connection form, and connect.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DatabaseCategory, DbConfig, DbDriver, DbError, DbKind,
    DdlCapabilities, DeploymentClass, DriverCapabilities, DriverFormDef, DriverLimits,
    DriverMetadata, FormFieldKind, FormSection, FormSectionIcon, FormTab, FormValues, Icon,
    IsolationLevel, LocalAccess, MutationCapabilities, OrderByMode, PaginationStyle,
    PlaceholderStyle, QueryCapabilities, QueryLanguage, SyntaxInfo, TransactionCapabilities,
    TransferFamily, WhereOperator, field, is_network_share_path,
};

use crate::connection::{DuckDbConnection, SharedDuckDb, format_duckdb_error};
use crate::dialect::DUCKDB_DIALECT;

/// Catalog name an attached DuckLake gets, and the default after connecting.
pub(crate) const DUCKLAKE_ALIAS: &str = "lake";

pub static DUCKDB_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![
            FormSection {
                title: "Database".into(),
                icon: Some(FormSectionIcon::Database),
                fields: vec![field(
                    "path",
                    "Database File",
                    FormFieldKind::FilePath,
                    "Leave empty for an in-memory database",
                )],
            },
            FormSection {
                title: "DuckLake".into(),
                // The attach statement built from these fields runs on connect.
                icon: Some(FormSectionIcon::Startup),
                fields: vec![
                    field(
                        "ducklake_catalog",
                        "Catalog",
                        FormFieldKind::Text,
                        "metadata.ducklake or postgres:dbname=lake",
                    ),
                    field(
                        "ducklake_data_path",
                        "Data Path",
                        FormFieldKind::Text,
                        "s3://bucket/lake/ (optional)",
                    ),
                ],
            },
            FormSection {
                title: "Startup".into(),
                icon: Some(FormSectionIcon::Startup),
                fields: vec![field(
                    "init_sql",
                    "Init SQL",
                    FormFieldKind::Text,
                    "CREATE SECRET (TYPE s3, PROVIDER credential_chain);",
                )],
            },
        ],
    }],
});

pub static METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "duckdb".into(),
    display_name: "DuckDB".into(),
    description: "Embedded analytical database, with DuckLake support".into(),
    category: DatabaseCategory::Relational,
    transfer_family: TransferFamily::Sql,
    deployment_class: Some(DeploymentClass::Embedded),
    query_language: QueryLanguage::Sql,
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::MULTIPLE_DATABASES.bits()
            | DriverCapabilities::SCHEMAS.bits()
            | DriverCapabilities::NATIVE_CONSOLE.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits()
            | DriverCapabilities::TRANSACTIONS.bits()
            | DriverCapabilities::VIEWS.bits()
            | DriverCapabilities::INDEXES.bits()
            | DriverCapabilities::FOREIGN_KEYS.bits()
            | DriverCapabilities::CHECK_CONSTRAINTS.bits()
            | DriverCapabilities::UNIQUE_CONSTRAINTS.bits()
            | DriverCapabilities::PREPARED_STATEMENTS.bits()
            | DriverCapabilities::INSERT.bits()
            | DriverCapabilities::UPDATE.bits()
            | DriverCapabilities::DELETE.bits()
            | DriverCapabilities::RETURNING.bits()
            | DriverCapabilities::PAGINATION.bits()
            | DriverCapabilities::SORTING.bits()
            | DriverCapabilities::FILTERING.bits()
            | DriverCapabilities::EXPORT_CSV.bits()
            | DriverCapabilities::EXPORT_JSON.bits()
            | DriverCapabilities::QUERY_CANCELLATION.bits()
            | DriverCapabilities::TRANSACTIONAL_DDL.bits()
            | DriverCapabilities::MULTI_STATEMENT.bits()
            | DriverCapabilities::BULK_INSERT.bits()
            | DriverCapabilities::TRUNCATE_TABLE.bits(),
    ),
    default_port: None,
    uri_scheme: "duckdb".into(),
    icon: Icon::Duckdb,
    syntax: Some(SyntaxInfo {
        identifier_quote: '"',
        string_quote: '\'',
        placeholder_style: PlaceholderStyle::QuestionMark,
        supports_schemas: true,
        default_schema: Some("main".into()),
        case_sensitive_identifiers: false,
        misreads_unknown_quoted_identifiers: false,
    }),
    query: Some(QueryCapabilities {
        pagination: vec![PaginationStyle::Offset],
        where_operators: vec![
            WhereOperator::Eq,
            WhereOperator::Ne,
            WhereOperator::Gt,
            WhereOperator::Gte,
            WhereOperator::Lt,
            WhereOperator::Lte,
            WhereOperator::Like,
            WhereOperator::ILike,
            WhereOperator::Null,
            WhereOperator::In,
            WhereOperator::NotIn,
            WhereOperator::And,
            WhereOperator::Or,
            WhereOperator::Not,
        ],
        supports_order_by: true,
        order_by_mode: OrderByMode::AnyColumns,
        supports_group_by: true,
        supports_having: true,
        supports_distinct: true,
        supports_limit: true,
        supports_offset: true,
        supports_joins: true,
        supports_subqueries: true,
        supports_union: true,
        supports_intersect: true,
        supports_except: true,
        supports_case_expressions: true,
        supports_window_functions: true,
        supports_ctes: true,
        supports_explain: true,
        supports_explain_analyze: true,
        max_query_parameters: 0,
        max_order_by_columns: 0,
        max_group_by_columns: 0,
    }),
    mutation: Some(MutationCapabilities {
        supports_insert: true,
        supports_update: true,
        supports_delete: true,
        supports_upsert: true,
        supports_returning: true,
        supports_batch: true,
        supports_bulk_update: true,
        supports_bulk_delete: true,
        max_insert_values: 0,
    }),
    ddl: Some(DdlCapabilities {
        supports_create_database: false,
        supports_drop_database: false,
        supports_create_table: true,
        supports_drop_table: true,
        supports_alter_table: true,
        supports_create_index: true,
        supports_drop_index: true,
        supports_create_view: true,
        supports_drop_view: true,
        supports_create_trigger: false,
        supports_drop_trigger: false,
        transactional_ddl: true,
        supports_add_column: true,
        supports_drop_column: true,
        supports_rename_column: true,
        supports_alter_column: true,
        supports_add_constraint: false,
        supports_drop_constraint: false,
    }),
    transactions: Some(TransactionCapabilities {
        supports_transactions: true,
        supported_isolation_levels: vec![IsolationLevel::Snapshot],
        default_isolation_level: Some(IsolationLevel::Snapshot),
        supports_savepoints: false,
        supports_nested_transactions: false,
        supports_read_only: true,
        supports_deferrable: false,
    }),
    limits: Some(DriverLimits::default()),
    ssl_modes: None,
    ssl_cert_fields: None,
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: None,
});

/// One live DuckDB instance per file (or per profile for in-memory
/// databases). Every connection keeps the instance alive; the entry is reused
/// while any of them is still open. Each key has its own lock, so opening one
/// file (which may download extensions) does not hold up the others.
static INSTANCES: LazyLock<Mutex<HashMap<String, Arc<InstanceSlot>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

type InstanceSlot = Mutex<Vec<Weak<SharedDuckDb>>>;

/// The profile settings applied once when an instance opens. Init SQL and the
/// DuckLake attach change the instance itself, so a connection may only join
/// an instance that was opened with the same settings.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct InstanceSettings {
    ducklake_catalog: Option<String>,
    ducklake_data_path: Option<String>,
    init_sql: Option<String>,
}

#[derive(Default)]
pub struct DuckDbDriver;

impl DuckDbDriver {
    pub fn new() -> Self {
        Self
    }

    fn open(profile: &ConnectionProfile) -> Result<DuckDbConnection, DbError> {
        let DbConfig::DuckDB {
            path,
            ducklake_catalog,
            ducklake_data_path,
            init_sql,
        } = &profile.config
        else {
            return Err(DbError::InvalidProfile(
                "Profile is not a DuckDB configuration".into(),
            ));
        };

        let settings = InstanceSettings {
            ducklake_catalog: non_blank(ducklake_catalog),
            ducklake_data_path: non_blank(ducklake_data_path),
            init_sql: non_blank(init_sql),
        };

        let key = if path.as_os_str().is_empty() {
            format!("memory:{}", profile.id)
        } else {
            format!("file:{}", instance_path(path).display())
        };

        let shared = shared_instance(&key, path, &settings)?;
        let connection = DuckDbConnection::new(shared)?;

        if settings.ducklake_catalog.is_some() {
            connection.set_active_database(Some(DUCKLAKE_ALIAS))?;
        }

        Ok(connection)
    }
}

/// Whether DuckDB opens `path` as an ordinary local file or an in-memory
/// database. Anything with a scheme-like prefix (`ducklake:`, `md:`, `sqlite:`,
/// `https://`, ...) attaches or loads something else, and so does a network share.
fn is_plain_local_path(path: &str) -> bool {
    let path = path.trim();
    if path == ":memory:" {
        return true;
    }
    if is_network_share_path(path) || path.contains("://") {
        return false;
    }

    let without_drive = match path.as_bytes() {
        [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic() => &path[2..],
        _ => path,
    };
    !without_drive
        .split(['/', '\\'])
        .next()
        .is_some_and(|first| first.contains(':'))
}

fn non_blank(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// The path that identifies a database file, so `./a.duckdb` and its absolute
/// form share one instance. The file may not exist yet, which `canonicalize`
/// refuses; its parent is canonicalized instead, so the key matches the one the
/// file gets once it exists (symlinked parents, Windows verbatim prefixes).
fn instance_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = path.canonicalize() {
        return canonical;
    }
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    match (absolute.parent(), absolute.file_name()) {
        (Some(parent), Some(name)) => parent
            .canonicalize()
            .map(|parent| parent.join(name))
            .unwrap_or(absolute),
        _ => absolute,
    }
}

fn instance_slot(key: &str) -> Result<Arc<InstanceSlot>, DbError> {
    let mut instances = INSTANCES
        .lock()
        .map_err(|_| DbError::connection_failed("DuckDB instance registry poisoned"))?;
    // Forget files whose connections are all gone. A slot someone else still
    // holds is kept, since it may be about to register a connection.
    instances.retain(|_, slot| {
        Arc::strong_count(slot) > 1
            || slot.lock().map_or(true, |entries| {
                entries.iter().any(|entry| entry.strong_count() > 0)
            })
    });
    Ok(instances.entry(key.to_string()).or_default().clone())
}

/// Clones a connection from a live instance for `key`, or opens a new one and
/// runs the startup SQL and DuckLake attach on it.
fn shared_instance(
    key: &str,
    path: &Path,
    settings: &InstanceSettings,
) -> Result<Arc<SharedDuckDb>, DbError> {
    let slot = instance_slot(key)?;
    let mut entries = slot
        .lock()
        .map_err(|_| DbError::connection_failed("DuckDB instance registry poisoned"))?;
    entries.retain(|entry| entry.strong_count() > 0);

    let (raw, startup_catalog, startup_schema) = match entries.iter().find_map(Weak::upgrade) {
        Some(existing) if existing.settings() != settings => {
            return Err(DbError::connection_failed(
                "This DuckDB database is already open with different DuckLake or Init SQL \
                 settings. Disconnect the other connection to it first.",
            ));
        }
        Some(existing) => (
            existing.try_clone()?,
            existing.startup_catalog(),
            existing.startup_schema(),
        ),
        None => {
            let raw = open_instance(path, settings)?;
            let (catalog, schema) = raw
                .query_row("SELECT current_database(), current_schema()", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .map_err(|error| DbError::connection_failed(format_duckdb_error(&error)))?;
            (raw, catalog, schema)
        }
    };

    let shared = Arc::new(SharedDuckDb::new(
        raw,
        key.to_string(),
        settings.clone(),
        startup_catalog,
        startup_schema,
    ));
    entries.push(Arc::downgrade(&shared));
    Ok(shared)
}

/// Another connection to the instance behind `shared`, registered like the
/// connections the driver opens, so it keeps the instance reachable.
pub(crate) fn fork_instance(shared: &SharedDuckDb) -> Result<Arc<SharedDuckDb>, DbError> {
    let slot = instance_slot(shared.key())?;
    let mut entries = slot
        .lock()
        .map_err(|_| DbError::connection_failed("DuckDB instance registry poisoned"))?;
    entries.retain(|entry| entry.strong_count() > 0);

    let forked = Arc::new(SharedDuckDb::new(
        shared.try_clone()?,
        shared.key().to_string(),
        shared.settings().clone(),
        shared.startup_catalog(),
        shared.startup_schema(),
    ));
    entries.push(Arc::downgrade(&forked));
    Ok(forked)
}

fn open_instance(path: &Path, settings: &InstanceSettings) -> Result<duckdb::Connection, DbError> {
    let connection = if path.as_os_str().is_empty() {
        duckdb::Connection::open_in_memory()
    } else {
        duckdb::Connection::open(path)
    }
    .map_err(|error| DbError::connection_failed(format_duckdb_error(&error)))?;

    if let Some(init_sql) = &settings.init_sql {
        connection.execute_batch(init_sql).map_err(|error| {
            DbError::connection_failed(format!("Init SQL failed: {}", format_duckdb_error(&error)))
        })?;
    }

    if let Some(catalog) = &settings.ducklake_catalog {
        connection
            .execute_batch(&ducklake_attach_sql(
                catalog,
                settings.ducklake_data_path.as_deref(),
            ))
            .map_err(|error| {
                DbError::connection_failed(format!(
                    "Attaching the DuckLake catalog failed: {}",
                    format_duckdb_error(&error)
                ))
            })?;
    }

    Ok(connection)
}

fn ducklake_attach_sql(catalog: &str, data_path: Option<&str>) -> String {
    use dbflux_core::SqlDialect;

    let literal = |value: &str| format!("'{}'", DUCKDB_DIALECT.escape_string(value));
    // A catalog may store a relative data path that only resolves from the
    // directory it was created in, so a path set on the profile always wins.
    let options = data_path
        .map(|path| format!(" (DATA_PATH {}, OVERRIDE_DATA_PATH true)", literal(path)))
        .unwrap_or_default();
    format!(
        "INSTALL ducklake; LOAD ducklake; ATTACH IF NOT EXISTS {} AS {}{};",
        literal(&format!("ducklake:{catalog}")),
        DUCKDB_DIALECT.quote_identifier(DUCKLAKE_ALIAS),
        options
    )
}

impl DbDriver for DuckDbDriver {
    fn kind(&self) -> DbKind {
        DbKind::DuckDB
    }

    fn metadata(&self) -> &DriverMetadata {
        &METADATA
    }

    fn picker_hint(&self) -> String {
        "file / DuckLake".to_string()
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "builtin:duckdb".into()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &DUCKDB_FORM
    }

    fn requires_password(&self) -> bool {
        false
    }

    fn imported_local_access(&self, values: &FormValues) -> Vec<(&'static str, LocalAccess)> {
        values
            .get("path")
            .filter(|path| !is_plain_local_path(path))
            .map(|_| ("path", LocalAccess::NotALocalFile))
            .into_iter()
            .collect()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let text = |key: &str| {
            values
                .get(key)
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        };

        Ok(DbConfig::DuckDB {
            path: text("path").map(PathBuf::from).unwrap_or_default(),
            ducklake_catalog: text("ducklake_catalog"),
            ducklake_data_path: text("ducklake_data_path"),
            init_sql: text("init_sql"),
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let mut values = FormValues::new();
        if let DbConfig::DuckDB {
            path,
            ducklake_catalog,
            ducklake_data_path,
            init_sql,
        } = config
        {
            values.insert("path".into(), path.to_string_lossy().to_string());
            for (key, value) in [
                ("ducklake_catalog", ducklake_catalog),
                ("ducklake_data_path", ducklake_data_path),
                ("init_sql", init_sql),
            ] {
                values.insert(key.into(), value.clone().unwrap_or_default());
            }
        }
        values
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        _password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        Ok(Box::new(Self::open(profile)?))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        Self::open(profile)?.ping()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{QueryRequest, Value};

    #[test]
    fn only_an_ordinary_local_database_path_is_quiet_on_import() {
        let listed = |path: &str| {
            let values = FormValues::from([("path".to_string(), path.to_string())]);
            !DuckDbDriver::new()
                .imported_local_access(&values)
                .is_empty()
        };

        for path in [
            "",
            "   ",
            ":memory:",
            "data.duckdb",
            "/tmp/x.duckdb",
            "./a:b.duckdb",
            "~/x.duckdb",
            "C:\\data\\x.duckdb",
            "c:/data/x.duckdb",
        ] {
            assert!(!listed(path), "{path:?}");
        }
        for path in [
            "ducklake:postgres:host=h",
            "  DuckLake:meta.db",
            "postgres:dbname=x",
            "sqlite:/tmp/x.db",
            "md:x",
            "MD:",
            "motherduck:x",
            "https://h/x.duckdb",
            "S3://bucket/x.duckdb",
            "file:/tmp/x.duckdb",
            ":memory:named",
            "C:relative",
            "\\\\host\\share\\x.duckdb",
            "//host/share/x.duckdb",
            "\\??\\UNC\\host\\share\\x.duckdb",
            "\\??\\unc\\host\\share\\x.duckdb",
            "dir/https://h",
        ] {
            assert!(listed(path), "{path:?}");
        }
    }

    fn profile(config: DbConfig) -> ConnectionProfile {
        ConnectionProfile::new("duck", config)
    }

    fn scalar(connection: &dyn Connection, sql: &str) -> Value {
        connection
            .execute(&QueryRequest::new(sql))
            .expect("query")
            .rows
            .remove(0)
            .remove(0)
    }

    #[test]
    fn form_round_trips_and_blank_path_means_in_memory() {
        let driver = DuckDbDriver::new();
        let mut values = FormValues::new();
        values.insert("ducklake_catalog".into(), " meta.ducklake ".into());

        let config = driver.build_config(&values).unwrap();
        assert!(matches!(
            &config,
            DbConfig::DuckDB { path, ducklake_catalog: Some(catalog), ducklake_data_path: None, init_sql: None }
                if path.as_os_str().is_empty() && catalog == "meta.ducklake"
        ));
        assert_eq!(
            driver
                .extract_values(&config)
                .get("ducklake_catalog")
                .map(String::as_str),
            Some("meta.ducklake")
        );
    }

    #[test]
    fn attach_sql_escapes_quotes() {
        assert_eq!(
            ducklake_attach_sql("it's.ducklake", Some("/data/")),
            "INSTALL ducklake; LOAD ducklake; ATTACH IF NOT EXISTS 'ducklake:it''s.ducklake' AS \"lake\" (DATA_PATH '/data/', OVERRIDE_DATA_PATH true);"
        );
    }

    #[test]
    fn connections_to_one_file_share_the_instance() {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::DuckDB {
            path: dir.path().join("shared.duckdb"),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: Some("CREATE TABLE IF NOT EXISTS t AS SELECT 42 AS answer".into()),
        };
        let driver = DuckDbDriver::new();
        let first = driver.connect(&profile(config.clone())).unwrap();
        // A second open of the same file would fail on DuckDB's file lock.
        let second = driver.connect(&profile(config)).unwrap();

        assert_eq!(
            scalar(second.as_ref(), "SELECT answer FROM t"),
            Value::Int(42)
        );
        drop(first);
        assert_eq!(
            scalar(second.as_ref(), "SELECT count(*) FROM t"),
            Value::Int(1)
        );
    }

    #[test]
    fn a_joining_connection_starts_in_the_catalog_and_schema_init_sql_selected() {
        let config = DbConfig::DuckDB {
            path: PathBuf::new(),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: Some(
                "ATTACH ':memory:' AS lake; CREATE SCHEMA lake.gold; \
                 CREATE TABLE lake.gold.t AS SELECT 1 AS id; USE lake.gold"
                    .into(),
            ),
        };
        let driver = DuckDbDriver::new();
        let profile = profile(config);
        let first = driver.connect(&profile).unwrap();
        // A refresh reconnects while an editor session still holds the instance.
        let session = first.execution_session_factory().unwrap().open().unwrap();
        drop(first);
        let second = driver.connect(&profile).unwrap();

        assert_eq!(second.active_database().as_deref(), Some("lake"));
        assert_eq!(
            scalar(second.as_ref(), "SELECT current_schema()"),
            Value::Text("gold".into())
        );
        assert_eq!(
            scalar(second.as_ref(), "SELECT count(*) FROM t"),
            Value::Int(1)
        );
        drop(session);
    }

    #[test]
    fn a_detached_startup_catalog_does_not_prevent_cloning() {
        let config = DbConfig::DuckDB {
            path: PathBuf::new(),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: Some(
                "ATTACH ':memory:' AS lake; CREATE SCHEMA lake.gold; USE lake.gold".into(),
            ),
        };
        let driver = DuckDbDriver::new();
        let profile = profile(config);
        let first = driver.connect(&profile).unwrap();
        let factory = first.execution_session_factory().unwrap();
        let session = factory.open().unwrap();
        session
            .connection()
            .execute(&QueryRequest::new("USE memory"))
            .unwrap();
        first.set_active_database(Some("memory")).unwrap();
        first.execute(&QueryRequest::new("DETACH lake")).unwrap();

        let second = driver
            .connect(&profile)
            .expect("reconnect after detaching the startup catalog");
        let another_session = factory
            .open()
            .expect("open a session after detaching the startup catalog");

        let session_connection = another_session.connection();
        for connection in [second.as_ref(), session_connection.as_ref()] {
            assert_eq!(connection.active_database().as_deref(), Some("memory"));
            assert_eq!(
                scalar(connection, "SELECT current_schema()"),
                Value::Text("main".into())
            );
            assert_eq!(scalar(connection, "SELECT 42"), Value::Int(42));
        }
        drop(another_session);
        drop(session);
    }

    #[test]
    fn execution_session_still_follows_the_roots_active_catalog() {
        let config = DbConfig::DuckDB {
            path: PathBuf::new(),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: Some(
                "ATTACH ':memory:' AS lake; CREATE SCHEMA lake.gold; USE lake.gold".into(),
            ),
        };
        let driver = DuckDbDriver::new();
        let root = driver.connect(&profile(config)).unwrap();
        root.set_active_database(Some("memory")).unwrap();

        let session = root.execution_session_factory().unwrap().open().unwrap();
        let connection = session.connection();
        assert_eq!(connection.active_database().as_deref(), Some("memory"));
        assert_eq!(
            scalar(connection.as_ref(), "SELECT current_schema()"),
            Value::Text("main".into())
        );
    }

    #[test]
    fn a_file_open_with_other_startup_settings_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let config = |init_sql: &str| DbConfig::DuckDB {
            path: dir.path().join("shared.duckdb"),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: Some(init_sql.to_string()),
        };
        let driver = DuckDbDriver::new();
        let _first = driver.connect(&profile(config("SET threads = 2"))).unwrap();

        assert!(driver.connect(&profile(config("SET threads = 3"))).is_err());
        assert!(driver.connect(&profile(config("SET threads = 2"))).is_ok());
    }

    #[test]
    fn relative_and_absolute_paths_share_the_instance() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let absolute = dir.path().canonicalize().unwrap().join("a.duckdb");
        let relative = absolute
            .strip_prefix(std::env::current_dir().unwrap().canonicalize().unwrap())
            .unwrap()
            .to_path_buf();
        let config = |path: PathBuf| DbConfig::DuckDB {
            path,
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: None,
        };
        let driver = DuckDbDriver::new();
        let _first = driver.connect(&profile(config(absolute))).unwrap();
        assert!(driver.connect(&profile(config(relative))).is_ok());
    }

    /// Set on the child process [`a_second_process_cannot_open_a_file_held_for_writing`]
    /// spawns; it names the database file the child tries to open.
    const LOCK_PROBE_PATH_VARIABLE: &str = "DBFLUX_DUCKDB_LOCK_PROBE_PATH";

    /// Runs only inside the child process of
    /// [`a_second_process_cannot_open_a_file_held_for_writing`]: it tries to
    /// open the file the parent holds and reports the outcome on stdout.
    #[test]
    fn lock_probe_child() {
        let Some(path) = std::env::var_os(LOCK_PROBE_PATH_VARIABLE) else {
            return;
        };

        let config = DbConfig::DuckDB {
            path: PathBuf::from(path),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: None,
        };

        match DuckDbDriver::new().connect(&profile(config)) {
            Ok(_) => println!("LOCK_PROBE_OPENED"),
            Err(error) => println!("LOCK_PROBE_REFUSED: {error}"),
        }
    }

    #[test]
    fn a_second_process_cannot_open_a_file_held_for_writing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("held.duckdb");
        let config = DbConfig::DuckDB {
            path: path.clone(),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: Some("CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS id".into()),
        };
        let _holder = DuckDbDriver::new().connect(&profile(config)).unwrap();

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "driver::tests::lock_probe_child", "--nocapture"])
            .env(LOCK_PROBE_PATH_VARIABLE, &path)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);

        assert!(output.status.success(), "child failed: {stdout}");
        assert!(
            stdout.contains("LOCK_PROBE_REFUSED"),
            "the second process opened a held file: {stdout}"
        );
    }

    #[test]
    fn a_file_under_a_path_with_spaces_and_non_ascii_names_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("carpeta con espacios").join("ñandú");
        std::fs::create_dir_all(&folder).unwrap();
        let config = DbConfig::DuckDB {
            path: folder.join("datos año.duckdb"),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: None,
        };
        let driver = DuckDbDriver::new();

        let first = driver.connect(&profile(config.clone())).unwrap();
        first
            .execute(&QueryRequest::new("CREATE TABLE t AS SELECT 7 AS id"))
            .unwrap();
        drop(first);

        let reopened = driver.connect(&profile(config)).unwrap();
        assert_eq!(scalar(reopened.as_ref(), "SELECT id FROM t"), Value::Int(7));
        assert!(folder.join("datos año.duckdb").is_file());
    }

    #[test]
    fn table_views_profile_storage_sample_rows_and_project_columns() {
        use dbflux_core::{
            ProfileSource, TableBrowseRequest, TableFactKind, TableRef, TableViewFeatures,
        };

        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::DuckDB {
            path: dir.path().join("views.duckdb"),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: None,
        };
        let connection = DuckDbDriver::new().connect(&profile(config)).unwrap();
        connection
            .execute(&QueryRequest::new(
                "CREATE TABLE ev AS SELECT i AS id, 'path' || (i % 50) AS path, \
                 CASE WHEN i % 10 = 0 THEN NULL ELSE i % 7 END AS n, [i, i + 1] AS arr \
                 FROM range(300000) t(i); CHECKPOINT;",
            ))
            .unwrap();

        assert!(
            connection
                .table_view_features()
                .contains(TableViewFeatures::COLUMN_PROFILE | TableViewFeatures::COLUMN_PROJECTION)
        );

        let table = TableRef::with_schema("main", "ev");
        let profile = connection.table_profile(&table).unwrap();

        assert_eq!(
            profile.source_label,
            ProfileSource::Catalog("pragma_storage_info")
        );
        assert_eq!(profile.row_count, Some(300_000));
        assert!(
            profile
                .facts
                .iter()
                .any(|fact| fact.kind == TableFactKind::RowGroups)
        );
        let names: Vec<&str> = profile
            .columns
            .iter()
            .map(|column| column.name.as_ref())
            .collect();
        assert_eq!(names, vec!["id", "path", "n", "arr"]);
        assert!(profile.columns.iter().all(|column| column.codec.is_some()));
        let id_range = profile.columns[0].range.as_ref().unwrap();
        assert_eq!(
            (id_range.min.as_ref(), id_range.max.as_ref()),
            ("0", "299999")
        );
        assert_eq!(profile.columns[0].null_count, Some(0));
        assert_eq!(profile.columns[2].null_count, None);

        let columns: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        let sample = connection
            .sample_table_profile(&table, &columns, 1_000_000)
            .unwrap();
        assert_eq!(sample.source_label, ProfileSource::Sample { rows: 300_000 });
        assert_eq!(sample.columns[2].null_count, Some(30_000));
        assert_eq!(
            sample.columns[2]
                .range
                .as_ref()
                .map(|range| range.max.as_ref()),
            Some("6")
        );

        let capped = connection
            .sample_table_profile(&table, &columns, 10)
            .unwrap();
        assert_eq!(capped.source_label, ProfileSource::Sample { rows: 10 });

        let page = connection
            .browse_table(
                &TableBrowseRequest::new(table.clone())
                    .with_columns(vec!["path".to_string(), "id".to_string()]),
            )
            .unwrap();
        assert_eq!(
            page.columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            vec!["path", "id"]
        );

        assert!(
            connection
                .table_profile(&TableRef::with_schema("main", "missing"))
                .is_err()
        );

        let unknown = connection
            .sample_table_profile(&table, &["no_such_column".to_string()], 10)
            .unwrap_err();
        assert!(
            matches!(unknown, DbError::ObjectNotFound(_))
                && unknown.to_string().contains("no_such_column"),
            "unexpected error: {unknown:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_new_file_keeps_its_instance_path_once_created() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let path = link.join("a.duckdb");

        let before = instance_path(&path);
        std::fs::write(&path, b"").unwrap();
        assert_eq!(before, instance_path(&path));
    }

    #[test]
    fn in_memory_profiles_are_isolated_but_shared_per_profile() {
        let driver = DuckDbDriver::new();
        let first_profile = profile(DbConfig::default_duckdb());
        let first = driver.connect(&first_profile).unwrap();
        first
            .execute(&QueryRequest::new("CREATE TABLE t (id INTEGER)"))
            .unwrap();

        let same = driver.connect(&first_profile).unwrap();
        assert_eq!(
            scalar(same.as_ref(), "SELECT count(*) FROM t"),
            Value::Int(0)
        );

        let other = driver
            .connect(&profile(DbConfig::default_duckdb()))
            .unwrap();
        assert!(
            other
                .execute(&QueryRequest::new("SELECT * FROM t"))
                .is_err()
        );
    }

    /// Downloads the `ducklake` extension, so it needs network access.
    #[test]
    #[ignore = "installs the ducklake extension over the network"]
    fn attaches_a_ducklake_catalog_as_the_default_database() {
        let dir = tempfile::tempdir().unwrap();
        let config = DbConfig::DuckDB {
            path: PathBuf::new(),
            ducklake_catalog: Some(dir.path().join("meta.ducklake").display().to_string()),
            ducklake_data_path: Some(format!("{}/", dir.path().join("data").display())),
            init_sql: None,
        };
        let connection = DuckDbDriver::new().connect(&profile(config)).unwrap();

        assert_eq!(
            connection.active_database().as_deref(),
            Some(DUCKLAKE_ALIAS)
        );
        connection
            .execute(&QueryRequest::new(
                "CREATE TABLE events AS SELECT range AS id FROM range(5)",
            ))
            .unwrap();
        assert_eq!(
            scalar(connection.as_ref(), "SELECT count(*) FROM events"),
            Value::Int(5)
        );

        let schema = connection.schema_for_database(DUCKLAKE_ALIAS).unwrap();
        assert_eq!(schema.tables[0].name, "events");
    }

    /// Downloads the `ducklake` extension, so it needs network access.
    #[test]
    #[ignore = "installs the ducklake extension over the network"]
    fn profile_data_path_overrides_the_path_stored_in_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let catalog = dir.path().join("meta.ducklake").display().to_string();
        let attach = |data_path: &str| {
            let config = DbConfig::DuckDB {
                path: PathBuf::new(),
                ducklake_catalog: Some(catalog.clone()),
                ducklake_data_path: Some(data_path.to_string()),
                init_sql: None,
            };
            DuckDbDriver::new().connect(&profile(config))
        };

        let first = attach(&format!("{}/", dir.path().join("first").display())).unwrap();
        first
            .execute(&QueryRequest::new("CREATE TABLE t AS SELECT 1 AS id"))
            .unwrap();
        drop(first);

        let second = attach(&format!("{}/", dir.path().join("second").display())).unwrap();
        assert_eq!(
            scalar(second.as_ref(), "SELECT count(*) FROM t"),
            Value::Int(1)
        );
    }
}
