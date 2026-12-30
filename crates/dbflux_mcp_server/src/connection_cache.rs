use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{
    CodeGenCapabilities, CodeGenerator, CodeGeneratorInfo, CollectionBrowseRequest,
    CollectionCountRequest, Connection, CrudResult, CustomTypeInfo, DatabaseInfo, DbError, DbKind,
    DbSchemaInfo, DescribeRequest, DocumentDelete, DocumentInsert, DocumentUpdate, ExplainRequest,
    KeyValueApi, LanguageService, QueryCancelHandle, QueryGenerator, QueryHandle, QueryRequest,
    QueryResult, RowDelete, RowInsert, RowPatch, SchemaColumnInfo, SchemaFeatures,
    SchemaForeignKeyInfo, SchemaIndexInfo, SchemaLoadingStrategy, SchemaSnapshot, SemanticPlan,
    SemanticPlanner, SemanticRequest, SqlDialect, SqlGenerationRequest, TableBrowseRequest,
    TableCountRequest, TableInfo, ViewInfo,
};

pub struct CachedConnection {
    connection: Arc<dyn Connection>,
    _access_handle: Option<Box<dyn Any + Send + Sync>>,
    /// The daemon's hop, which lasts as long as the connection whether or not
    /// its driver keeps it.
    hop: Option<Arc<dyn dbflux_core::StreamDialer>>,
}

impl CachedConnection {
    pub fn new(
        connection: Arc<dyn Connection>,
        access_handle: Option<Box<dyn Any + Send + Sync>>,
    ) -> Self {
        Self {
            connection,
            _access_handle: access_handle,
            hop: None,
        }
    }

    pub fn with_hop(mut self, hop: Option<Arc<dyn dbflux_core::StreamDialer>>) -> Self {
        self.hop = hop;
        self
    }

    /// Why the connection's hop ended on its own, when it did.
    pub fn hop_failure(&self) -> Option<String> {
        self.hop.as_ref().and_then(|hop| hop.failure())
    }

    pub fn connection(&self) -> Arc<dyn Connection> {
        self.connection.clone()
    }
}

impl Connection for CachedConnection {
    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        self.connection.metadata()
    }

    fn ping(&self) -> Result<(), DbError> {
        self.connection.ping()
    }

    fn close(&mut self) -> Result<(), DbError> {
        if let Some(connection) = Arc::get_mut(&mut self.connection) {
            connection.close()
        } else {
            Ok(())
        }
    }

    fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        self.connection.execute(req)
    }

    fn execution_session_factory(&self) -> Option<&dyn dbflux_core::ExecutionSessionFactory> {
        self.connection.execution_session_factory()
    }

    fn execute_with_handle(
        &self,
        req: &QueryRequest,
    ) -> Result<(QueryHandle, QueryResult), DbError> {
        self.connection.execute_with_handle(req)
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        self.connection.cancel(handle)
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        self.connection.cancel_active()
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        self.connection.cancel_handle()
    }

    fn cleanup_after_cancel(&self) -> Result<(), DbError> {
        self.connection.cleanup_after_cancel()
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        self.connection.schema()
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        self.connection.list_databases()
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        self.connection.schema_for_database(database)
    }

    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        self.connection.table_details(database, schema, table)
    }

    fn view_details(
        &self,
        database: &str,
        schema: Option<&str>,
        view: &str,
    ) -> Result<ViewInfo, DbError> {
        self.connection.view_details(database, schema, view)
    }

    fn set_active_database(&self, database: Option<&str>) -> Result<(), DbError> {
        self.connection.set_active_database(database)
    }

    fn active_database(&self) -> Option<String> {
        self.connection.active_database()
    }

    fn kind(&self) -> DbKind {
        self.connection.kind()
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.connection.schema_loading_strategy()
    }

    fn schema_features(&self) -> SchemaFeatures {
        self.connection.schema_features()
    }

    fn schema_types(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<CustomTypeInfo>, DbError> {
        self.connection.schema_types(database, schema)
    }

    fn schema_columns(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaColumnInfo>, DbError> {
        self.connection.schema_columns(database, schema)
    }

    fn schema_indexes(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaIndexInfo>, DbError> {
        self.connection.schema_indexes(database, schema)
    }

    fn schema_foreign_keys(
        &self,
        database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaForeignKeyInfo>, DbError> {
        self.connection.schema_foreign_keys(database, schema)
    }

    fn browse_table(&self, request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
        self.connection.browse_table(request)
    }

    fn count_table(&self, request: &TableCountRequest) -> Result<u64, DbError> {
        self.connection.count_table(request)
    }

    fn browse_collection(&self, request: &CollectionBrowseRequest) -> Result<QueryResult, DbError> {
        self.connection.browse_collection(request)
    }

    fn count_collection(&self, request: &CollectionCountRequest) -> Result<u64, DbError> {
        self.connection.count_collection(request)
    }

    fn explain(&self, request: &ExplainRequest) -> Result<QueryResult, DbError> {
        self.connection.explain(request)
    }

    fn query_plan(
        &self,
        request: &dbflux_core::QueryPlanRequest,
    ) -> Result<dbflux_core::QueryPlan, DbError> {
        self.connection.query_plan(request)
    }

    fn describe_table(&self, request: &DescribeRequest) -> Result<QueryResult, DbError> {
        self.connection.describe_table(request)
    }

    fn code_generators(&self) -> Vec<CodeGeneratorInfo> {
        self.connection.code_generators()
    }

    fn generate_code(&self, generator_id: &str, table: &TableInfo) -> Result<String, DbError> {
        self.connection.generate_code(generator_id, table)
    }

    fn update_row(&self, patch: &RowPatch) -> Result<CrudResult, DbError> {
        self.connection.update_row(patch)
    }

    fn insert_row(&self, insert: &RowInsert) -> Result<CrudResult, DbError> {
        self.connection.insert_row(insert)
    }

    fn delete_row(&self, delete: &RowDelete) -> Result<CrudResult, DbError> {
        self.connection.delete_row(delete)
    }

    fn update_document(&self, update: &DocumentUpdate) -> Result<CrudResult, DbError> {
        self.connection.update_document(update)
    }

    fn insert_document(&self, insert: &DocumentInsert) -> Result<CrudResult, DbError> {
        self.connection.insert_document(insert)
    }

    fn delete_document(&self, delete: &DocumentDelete) -> Result<CrudResult, DbError> {
        self.connection.delete_document(delete)
    }

    fn key_value_api(&self) -> Option<&dyn KeyValueApi> {
        self.connection.key_value_api()
    }

    fn language_service(&self) -> &dyn LanguageService {
        self.connection.language_service()
    }

    fn dialect(&self) -> &dyn SqlDialect {
        self.connection.dialect()
    }

    fn code_gen_capabilities(&self) -> CodeGenCapabilities {
        self.connection.code_gen_capabilities()
    }

    fn code_generator(&self) -> &dyn CodeGenerator {
        self.connection.code_generator()
    }

    fn query_generator(&self) -> Option<&dyn QueryGenerator> {
        self.connection.query_generator()
    }

    fn semantic_planner(&self) -> Option<&dyn SemanticPlanner> {
        self.connection.semantic_planner()
    }

    fn plan_semantic_request(&self, request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
        self.connection.plan_semantic_request(request)
    }

    fn generate_sql(&self, request: &SqlGenerationRequest) -> Result<String, DbError> {
        self.connection.generate_sql(request)
    }

    fn build_truncate_sql(&self, table: &str) -> Result<String, DbError> {
        self.connection.build_truncate_sql(table)
    }

    fn build_drop_index_sql(
        &self,
        index_name: &str,
        table_name: Option<&str>,
        if_exists: bool,
    ) -> Result<String, DbError> {
        self.connection
            .build_drop_index_sql(index_name, table_name, if_exists)
    }

    fn version_query(&self) -> Result<&'static str, DbError> {
        self.connection.version_query()
    }

    fn supports_transactional_ddl(&self) -> bool {
        self.connection.supports_transactional_ddl()
    }
}

/// Caches live driver connections keyed by `connection_id` (profile UUID as string).
///
/// Connections are established lazily on first use and reused for subsequent calls.
/// The cache is single-threaded and lives for the lifetime of the server process.
///
/// # One cache per agent in daemon mode (C2')
///
/// A database session carries state that belongs to one caller: `SET ROLE`,
/// `search_path`, temporary tables, an open transaction. A daemon serves several
/// agent users at once, so a cache shared between them would leak that state from
/// one agent to another, and one agent's `disconnect` would close the other's
/// session underneath it. [`ConnectionCache::for_client`] fixes that by putting the
/// client id into every storage key of the entry, while every key the cache
/// *returns* is the plain one, so the rest of the server keeps keying by profile
/// and database only.
///
/// The stdio server has one client per process and keeps the shared cache.
pub struct ConnectionCache {
    /// The client id these sessions belong to, prefixed to every stored key.
    namespace: Option<String>,
    inner: HashMap<String, Arc<CachedConnection>>,
}

impl Default for ConnectionCache {
    fn default() -> Self {
        Self::new()
    }
}

/// The separator between the client id and the key it namespaces. A control
/// character no profile id, database name or client id can contain.
const NAMESPACE_SEPARATOR: char = '\u{1f}';

impl ConnectionCache {
    pub fn new() -> Self {
        Self {
            namespace: None,
            inner: HashMap::new(),
        }
    }

    /// A cache whose sessions belong to one client id.
    ///
    /// Two agents asking for the same profile get two sessions, and `disconnect`
    /// only reaches the sessions of the cache it runs against.
    pub fn for_client(client_id: impl Into<String>) -> Self {
        Self {
            namespace: Some(format!("{}{NAMESPACE_SEPARATOR}", client_id.into())),
            inner: HashMap::new(),
        }
    }

    /// The key this cache stores `key` under.
    ///
    /// Test-only: it is the one difference between a daemon's per-client cache and
    /// the stdio server's single one, and a test can only observe it from inside.
    #[cfg(test)]
    pub(crate) fn storage_key_for(&self, key: &str) -> String {
        self.storage_key(key)
    }

    /// The key this cache stores `key` under.
    fn storage_key(&self, key: &str) -> String {
        match &self.namespace {
            Some(namespace) => format!("{namespace}{key}"),
            None => key.to_string(),
        }
    }

    /// The key a caller knows, stripped of this cache's namespace.
    fn exposed_key<'a>(&'a self, stored: &'a str) -> &'a str {
        match &self.namespace {
            Some(namespace) => stored.strip_prefix(namespace.as_str()).unwrap_or(stored),
            None => stored,
        }
    }

    /// Returns the cached connection for `connection_id`, or `None` if not yet established.
    pub fn get(&self, connection_id: &str) -> Option<Arc<CachedConnection>> {
        self.inner.get(&self.storage_key(connection_id)).cloned()
    }

    /// Inserts or replaces the connection for `connection_id`.
    ///
    /// The displaced handle is returned so callers can close factory-backed sessions after
    /// releasing the cache lock.
    pub fn insert(
        &mut self,
        connection_id: String,
        connection: Arc<CachedConnection>,
    ) -> Option<Arc<CachedConnection>> {
        self.inner
            .insert(self.storage_key(&connection_id), connection)
    }

    /// Removes the connection for `connection_id` from the cache.
    /// Returns `true` if a connection was removed, `false` if it was not cached.
    pub fn remove(&mut self, connection_id: &str) -> bool {
        self.inner
            .remove(&self.storage_key(connection_id))
            .is_some()
    }

    /// Removes one entry and hands it to the caller, to drop outside the lock.
    pub fn take(&mut self, connection_id: &str) -> Option<Arc<CachedConnection>> {
        self.inner.remove(&self.storage_key(connection_id))
    }

    /// Drains the base connection entry and all per-database variants.
    ///
    /// This transfers ownership to the caller rather than dropping driver handles while a cache
    /// write lock is held; teardown can synchronously acquire that same lock.
    pub fn drain_connection_variants(&mut self, connection_id: &str) -> Vec<Arc<CachedConnection>> {
        self.drain_connection_variants_with_keys(connection_id)
            .into_iter()
            .map(|(_, connection)| connection)
            .collect()
    }

    /// Drains cached connections together with their exact cache keys.
    pub fn drain_connection_variants_with_keys(
        &mut self,
        connection_id: &str,
    ) -> Vec<(String, Arc<CachedConnection>)> {
        let base = self.storage_key(connection_id);
        let prefix = format!("{base}:");
        let mut keys: Vec<String> = self
            .inner
            .keys()
            .filter(|key| **key == base || key.starts_with(&prefix))
            .cloned()
            .collect();
        keys.sort_unstable();
        keys.into_iter()
            .filter_map(|key| {
                let exposed = self.exposed_key(&key).to_string();
                self.inner
                    .remove(&key)
                    .map(|connection| (exposed, connection))
            })
            .collect()
    }

    /// Removes the base connection entry and any per-database variants.
    pub fn remove_connection_variants(&mut self, connection_id: &str) -> usize {
        self.drain_connection_variants(connection_id).len()
    }

    /// Returns the profile IDs represented by the base and per-database keys.
    pub fn connection_ids(&self) -> Vec<String> {
        let mut ids = std::collections::BTreeSet::new();
        for stored in self.inner.keys() {
            let key = self.exposed_key(stored);
            ids.insert(key.split(':').next().unwrap_or(key).to_string());
        }
        ids.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{CachedConnection, ConnectionCache};
    use dbflux_core::{Connection, ConnectionProfile, DbConfig, DbDriver, DbKind};
    use dbflux_test_support::FakeDriver;
    use std::sync::Arc;

    #[test]
    fn cache_keeps_wrapped_connection_available() {
        let driver = FakeDriver::new(DbKind::Postgres);
        let profile = ConnectionProfile::new(
            "test",
            DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "localhost".to_string(),
                port: 5432,
                user: "postgres".to_string(),
                database: "app".to_string(),
                ssl_mode: None,
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );

        let connection = driver.connect(&profile).expect("fake driver connects");
        let cached = Arc::new(CachedConnection::new(Arc::from(connection), None));

        let mut cache = ConnectionCache::new();
        cache.insert(profile.id.to_string(), cached.clone());

        let retrieved = cache
            .get(&profile.id.to_string())
            .expect("connection cached");
        assert_eq!(
            retrieved.connection().active_database(),
            Some("app".to_string())
        );
    }

    /// A key that itself contains the namespace separator must still come back the
    /// way it went in: the strip is a prefix, not "everything before the last
    /// separator", so a database name cannot smuggle a client id into a key.
    #[test]
    fn namespaced_cache_returns_plain_keys_even_with_separator_in_database() {
        let driver = FakeDriver::new(DbKind::Postgres);
        let profile = ConnectionProfile::new("test", DbConfig::default_postgres());
        let profile_id = profile.id.to_string();
        let connection = Arc::new(CachedConnection::new(
            Arc::from(driver.connect(&profile).unwrap()),
            None,
        ));

        // A database named after another client, separator included.
        let database = format!("db\u{1f}agent-b\u{1f}{profile_id}");
        let key = format!("{profile_id}:{database}");

        let mut agent_a = ConnectionCache::for_client("agent-a");
        let agent_b = ConnectionCache::for_client("agent-b");
        agent_a.insert(key.clone(), connection);

        assert!(agent_a.get(&key).is_some(), "A sees the key it stored");
        assert!(
            agent_b.get(&key).is_none(),
            "B's cache never sees A's session, whatever the key says"
        );

        let drained = agent_a.drain_connection_variants_with_keys(&profile_id);
        assert_eq!(drained.len(), 1);
        assert_eq!(
            drained[0].0, key,
            "the cache hands back the plain key it was given"
        );
    }

    #[test]
    fn insert_returns_displaced_handle_and_drain_removes_all_variants() {
        let driver = FakeDriver::new(DbKind::Postgres);
        let profile = ConnectionProfile::new("test", DbConfig::default_postgres());
        let first = Arc::new(CachedConnection::new(
            Arc::from(driver.connect(&profile).unwrap()),
            None,
        ));
        let replacement = Arc::new(CachedConnection::new(
            Arc::from(driver.connect(&profile).unwrap()),
            None,
        ));
        let variant = Arc::new(CachedConnection::new(
            Arc::from(driver.connect(&profile).unwrap()),
            None,
        ));
        let id = profile.id.to_string();
        let mut cache = ConnectionCache::new();
        assert!(cache.insert(id.clone(), first.clone()).is_none());
        cache.insert(format!("{id}:analytics"), variant.clone());
        assert!(Arc::ptr_eq(
            &cache.insert(id.clone(), replacement).unwrap(),
            &first
        ));

        let drained = cache.drain_connection_variants(&id);
        assert_eq!(drained.len(), 2);
        assert!(cache.get(&id).is_none());
        assert!(cache.get(&format!("{id}:analytics")).is_none());
    }
    #[test]
    fn a_cached_connection_exposes_no_secret_stores() {
        let driver = FakeDriver::new(DbKind::AwsSecrets);
        let profile = ConnectionProfile::new(
            "vault",
            DbConfig::AwsSecrets {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: None,
            },
        );

        let connection = driver.connect(&profile).expect("fake driver connects");
        assert!(
            !connection.secret_stores().is_empty(),
            "the inner connection has stores to hide"
        );
        let cached = CachedConnection::new(Arc::from(connection), None);

        assert!(cached.secret_stores().is_empty());
        assert!(!cached.connection().secret_stores().is_empty());
    }
}
