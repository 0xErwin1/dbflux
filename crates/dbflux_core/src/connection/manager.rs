use crate::values::{CompositeValueResolver, ValueRef};
use crate::{
    CollectionChildrenCache, CollectionChildrenPage, CollectionChildrenRequest, CollectionRef,
    Connection, ConnectionHooks, ConnectionProfile, CustomTypeInfo, DataStructure, DatabaseInfo,
    DbDriver, DbError, DbKind, DbSchemaInfo, HookContext, ProxyProfile, RelationRef, RoutineInfo,
    SchemaColumnInfo, SchemaForeignKeyInfo, SchemaIndexInfo, SchemaLoadingStrategy, SchemaSnapshot,
    SchemaSnapshotAuthority, SecretStore, ShutdownCoordinator, ShutdownPhase, SshTunnelProfile,
    TableInfo, TaskTarget, ViewInfo,
};
use log::{error, info};
use secrecy::SecretString;
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Instant;
use uuid::Uuid;

pub type ConnectionTeardownHandle = std::thread::JoinHandle<Result<(), DbError>>;

fn teardown_connection(mut connection: Arc<dyn Connection>) -> Result<(), DbError> {
    if let Some(factory) = connection.execution_session_factory() {
        return factory.shutdown();
    }
    cancel_before_teardown(connection.as_ref());
    if let Some(connection) = Arc::get_mut(&mut connection) {
        connection.close()?;
    }
    Ok(())
}

/// Stops whatever query `connection` is running before it closes.
fn cancel_before_teardown(connection: &dyn Connection) {
    let result = connection.cancel_active();

    if let (Some(level), Err(error)) = (teardown_cancel_log_level(&result), &result) {
        log::log!(
            level,
            "Query cancellation before teardown did not run: {error}"
        );
    }
}

/// Log level for the outcome of the cancel sent before a teardown. A driver
/// that cannot cancel answers `NotSupported` on every teardown, which is
/// expected and only worth a debug line; any other failure is an error.
fn teardown_cancel_log_level(result: &Result<(), DbError>) -> Option<log::Level> {
    match result {
        Ok(()) => None,
        Err(DbError::NotSupported(_)) => Some(log::Level::Debug),
        Err(_) => Some(log::Level::Error),
    }
}

fn teardown_connected(connected: ConnectedProfile) -> Result<(), DbError> {
    // The caller joins this thread and expects the connections closed by then.
    super::off_runtime_drop::with_inline_drops(|| teardown_connected_inline(connected))
}

fn teardown_connected_inline(connected: ConnectedProfile) -> Result<(), DbError> {
    let mut result = teardown_connection(connected.connection);
    for database_connection in connected.database_connections.into_values() {
        if let Err(error) = teardown_connection(database_connection.connection) {
            if result.is_ok() {
                result = Err(error);
            } else {
                log::warn!("Additional database connection teardown failed: {error}");
            }
        }
    }
    result
}

/// Typed cache key for schema-level data (types, indexes, foreign keys).
///
/// Replaces the previous untyped string-based approach. Drivers and UI code
/// construct these to look up cached schema metadata.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CacheKey {
    DatabaseSchema {
        database: String,
    },
    TableDetails {
        database: String,
        schema: Option<String>,
        table: String,
    },
    CollectionChildren {
        database: String,
        collection: String,
    },
    SchemaTypes {
        database: String,
        schema: Option<String>,
    },
    SchemaColumns {
        database: String,
        schema: Option<String>,
    },
    SchemaIndexes {
        database: String,
        schema: Option<String>,
    },
    SchemaForeignKeys {
        database: String,
        schema: Option<String>,
    },
    SchemaRoutines {
        database: String,
        schema: Option<String>,
    },
}

impl CacheKey {
    pub fn database_schema(database: impl Into<String>) -> Self {
        Self::DatabaseSchema {
            database: database.into(),
        }
    }

    pub fn table_details(
        database: impl Into<String>,
        schema: Option<impl Into<String>>,
        table: impl Into<String>,
    ) -> Self {
        Self::TableDetails {
            database: database.into(),
            schema: schema.map(|s| s.into()),
            table: table.into(),
        }
    }

    pub fn collection_children(database: impl Into<String>, collection: impl Into<String>) -> Self {
        Self::CollectionChildren {
            database: database.into(),
            collection: collection.into(),
        }
    }

    pub fn schema_types(database: impl Into<String>, schema: Option<impl Into<String>>) -> Self {
        Self::SchemaTypes {
            database: database.into(),
            schema: schema.map(|s| s.into()),
        }
    }

    pub fn schema_columns(database: impl Into<String>, schema: Option<impl Into<String>>) -> Self {
        Self::SchemaColumns {
            database: database.into(),
            schema: schema.map(|s| s.into()),
        }
    }

    pub fn schema_indexes(database: impl Into<String>, schema: Option<impl Into<String>>) -> Self {
        Self::SchemaIndexes {
            database: database.into(),
            schema: schema.map(|s| s.into()),
        }
    }

    pub fn schema_foreign_keys(
        database: impl Into<String>,
        schema: Option<impl Into<String>>,
    ) -> Self {
        Self::SchemaForeignKeys {
            database: database.into(),
            schema: schema.map(|s| s.into()),
        }
    }

    pub fn schema_routines(database: impl Into<String>, schema: Option<impl Into<String>>) -> Self {
        Self::SchemaRoutines {
            database: database.into(),
            schema: schema.map(|s| s.into()),
        }
    }
}

/// Borrowed reference to a cached value, returned by `ConnectedProfile::cache_get`.
#[derive(Debug)]
pub enum CacheEntry<'a> {
    DatabaseSchema(&'a DbSchemaInfo),
    TableDetails(&'a TableInfo),
    CollectionChildren(&'a CollectionChildrenCache),
    SchemaTypes(&'a Vec<CustomTypeInfo>),
    SchemaColumns(&'a Vec<SchemaColumnInfo>),
    SchemaIndexes(&'a Vec<SchemaIndexInfo>),
    SchemaForeignKeys(&'a Vec<SchemaForeignKeyInfo>),
    SchemaRoutines(&'a Vec<RoutineInfo>),
}

/// Owned cache value for inserting into the cache via `ConnectedProfile::cache_set`.
pub enum OwnedCacheEntry {
    DatabaseSchema {
        database: String,
        schema: DbSchemaInfo,
    },
    TableDetails {
        database: String,
        schema: Option<String>,
        table: String,
        details: TableInfo,
    },
    CollectionChildren {
        database: String,
        collection: String,
        page: CollectionChildrenPage,
    },
    SchemaTypes {
        database: String,
        schema: Option<String>,
        types: Vec<CustomTypeInfo>,
    },
    SchemaColumns {
        database: String,
        schema: Option<String>,
        columns: Vec<SchemaColumnInfo>,
    },
    SchemaIndexes {
        database: String,
        schema: Option<String>,
        indexes: Vec<SchemaIndexInfo>,
    },
    SchemaForeignKeys {
        database: String,
        schema: Option<String>,
        foreign_keys: Vec<SchemaForeignKeyInfo>,
    },
    SchemaRoutines {
        database: String,
        schema: Option<String>,
        routines: Vec<RoutineInfo>,
    },
}

/// Backward-compatible alias for code that still uses `SchemaCacheKey`.
///
/// Wraps a database + optional schema pair, mapping to the appropriate
/// `CacheKey` variant depending on context.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SchemaCacheKey {
    pub database: String,
    pub schema: Option<String>,
}

impl SchemaCacheKey {
    pub fn new(database: impl Into<String>, schema: Option<impl Into<String>>) -> Self {
        Self {
            database: database.into(),
            schema: schema.map(|s| s.into()),
        }
    }
}

pub struct RedisKeyCacheEntry {
    pub keys: Arc<[String]>,
    pub fetched_at: Instant,
}

/// Cached Redis key names per keyspace (e.g. "db0"). Keyed by keyspace
/// so the completion provider can read it without coupling to `KeyValueDocument`.
pub struct RedisKeyCache {
    entries: HashMap<String, RedisKeyCacheEntry>,
    ttl: std::time::Duration,
}

impl Default for RedisKeyCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            ttl: std::time::Duration::from_secs(30),
        }
    }
}

impl RedisKeyCache {
    pub fn get_keys(&self, keyspace: &str) -> Option<Arc<[String]>> {
        self.entries.get(keyspace).map(|e| e.keys.clone())
    }

    pub fn set_keys(&mut self, keyspace: String, keys: Vec<String>) {
        self.entries.insert(
            keyspace,
            RedisKeyCacheEntry {
                keys: keys.into(),
                fetched_at: Instant::now(),
            },
        );
    }

    pub fn is_stale(&self, keyspace: &str) -> bool {
        match self.entries.get(keyspace) {
            None => true,
            Some(entry) => entry.fetched_at.elapsed() > self.ttl,
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// Per-database connection with its own schema snapshot.
/// Used by `ConnectionPerDatabase` drivers (e.g. PostgreSQL).
pub struct DatabaseConnection {
    pub connection: Arc<dyn Connection>,
    pub schema: Option<SchemaSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionResolutionError {
    PendingDatabaseConnection { database: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrepareConnectError {
    ProfileNotFound,
    AlreadyConnected,
    DriverNotRegistered {
        driver_id: String,
    },
    /// A linked machine's profile whose driver the machine did not describe
    /// and this build does not have, so nothing says what it can do.
    RemoteDriverUnknown {
        driver_id: String,
        machine_name: String,
    },
    ExternalDriverUnavailable {
        driver_id: String,
        socket_id: String,
    },
}

impl PrepareConnectError {
    pub fn socket_id(&self) -> Option<&str> {
        match self {
            Self::ExternalDriverUnavailable { socket_id, .. } => Some(socket_id),
            _ => None,
        }
    }
}

impl std::fmt::Display for PrepareConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ProfileNotFound => write!(f, "Profile not found"),
            Self::AlreadyConnected => write!(f, "Already connected"),
            Self::DriverNotRegistered { driver_id } => {
                write!(f, "No driver registered for '{}'", driver_id)
            }
            Self::RemoteDriverUnknown {
                driver_id,
                machine_name,
            } => write!(
                f,
                "{machine_name} did not describe the driver '{driver_id}' and this build does not have it, so the connection cannot be opened. Update {machine_name} or install this driver here."
            ),
            Self::ExternalDriverUnavailable {
                driver_id,
                socket_id,
            } => write!(
                f,
                "External driver '{}' is unavailable because service '{}' was not registered",
                driver_id, socket_id
            ),
        }
    }
}

/// Controls whether mutation operations (UPDATE / DELETE) are permitted for a
/// connected profile and, if so, whether they require additional approval.
///
/// Computed at connect time by `ProfilePolicyResolver::resolve` and cached on
/// `ConnectedProfile`. The default value for a locally-connected profile is
/// `Allowed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MutationPolicy {
    /// No extra gate beyond classification and confirmation flows.
    #[default]
    Allowed,
    /// Mode selector hides UPDATE and DELETE in the query builder panel.
    ReadOnly,
    /// Execution is deferred through `ApprovalService` instead of running immediately.
    ApprovalRequired,
}

/// Tri-state result of `Connection::probe_write_privilege`.
///
/// `Unknown` covers drivers that have not implemented the probe and probes
/// that could not determine an answer; it never changes a resolved
/// `MutationPolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePrivilege {
    /// The connection can perform mutations against the server.
    Writable,
    /// The server rejects mutations for this connection (replica, read-only
    /// role, read-only transaction mode, etc.).
    ReadOnly,
    /// The driver did not implement the probe, or the probe could not
    /// determine an answer.
    Unknown,
}

/// Explains why a `ConnectedProfile`'s effective `MutationPolicy` is
/// `MutationPolicy::ReadOnly`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadOnlyReason {
    /// The connection profile itself was configured as read-only.
    ProfileSetting,
    /// The server rejected mutations, as reported by `probe_write_privilege`.
    ServerEnforced,
}

/// Composes the profile-resolved `MutationPolicy` with a best-effort server
/// write-privilege probe.
///
/// Precedence, most restrictive wins: `ReadOnly` > `ApprovalRequired` >
/// `Allowed`. `WritePrivilege::Unknown` never changes the profile policy —
/// an inconclusive probe must not loosen or tighten anything. A profile
/// already configured as `ReadOnly` stays `ReadOnly` even when the probe
/// reports `Writable`: the profile setting is a user intent, not just an
/// observation, so a writable server does not override it. A probe that
/// reports `ReadOnly` tightens `Allowed` or `ApprovalRequired` into
/// `ReadOnly`, since the server rejecting mutations is more restrictive than
/// either.
pub fn compose_mutation_policy(
    profile_policy: MutationPolicy,
    probe: WritePrivilege,
) -> (MutationPolicy, Option<ReadOnlyReason>) {
    match (profile_policy, probe) {
        (MutationPolicy::ReadOnly, _) => (
            MutationPolicy::ReadOnly,
            Some(ReadOnlyReason::ProfileSetting),
        ),
        (_, WritePrivilege::ReadOnly) => (
            MutationPolicy::ReadOnly,
            Some(ReadOnlyReason::ServerEnforced),
        ),
        (policy, _) => (policy, None),
    }
}

/// Resolves the `MutationPolicy` for a given connection profile and actor context.
///
/// Injected into `AppState` at startup. The default `DefaultMutationPolicyResolver`
/// applies simple rules; future implementations may consult a role service.
pub trait ProfilePolicyResolver: Send + Sync {
    fn resolve(&self, profile: &ConnectionProfile, is_mcp_actor: bool) -> MutationPolicy;
}

/// Default policy resolution rules (v1):
/// 1. MCP-governed actor → `ApprovalRequired`.
/// 2. Profile has `read_only_flag` set → `ReadOnly`.
/// 3. Otherwise → `Allowed`.
pub struct DefaultMutationPolicyResolver;

impl ProfilePolicyResolver for DefaultMutationPolicyResolver {
    fn resolve(&self, profile: &ConnectionProfile, is_mcp_actor: bool) -> MutationPolicy {
        if is_mcp_actor {
            return MutationPolicy::ApprovalRequired;
        }
        if profile.read_only_flag {
            return MutationPolicy::ReadOnly;
        }
        MutationPolicy::Allowed
    }
}

pub struct ConnectedProfile {
    pub profile: ConnectionProfile,
    pub connection: Arc<dyn Connection>,
    pub schema: Option<SchemaSnapshot>,
    /// Mutation policy resolved at connect time, composed from the profile
    /// resolver's decision and the connection's write-privilege probe.
    pub mutation_policy: MutationPolicy,
    /// Set when `mutation_policy` is `MutationPolicy::ReadOnly`, explaining
    /// whether the profile itself or the server enforced it.
    pub read_only_reason: Option<ReadOnlyReason>,
    /// Lazy-loaded schemas per database (MySQL/MariaDB).
    pub database_schemas: HashMap<String, DbSchemaInfo>,
    /// Table details keyed by `(database, schema, table)` — the schema is part
    /// of the key so same-named tables in different schemas cache independently.
    pub table_details: HashMap<(String, Option<String>, String), TableInfo>,
    pub collection_children: HashMap<(String, String), CollectionChildrenCache>,
    pub schema_types: HashMap<SchemaCacheKey, Vec<CustomTypeInfo>>,
    pub schema_columns: HashMap<SchemaCacheKey, Vec<SchemaColumnInfo>>,
    pub schema_indexes: HashMap<SchemaCacheKey, Vec<SchemaIndexInfo>>,
    pub schema_foreign_keys: HashMap<SchemaCacheKey, Vec<SchemaForeignKeyInfo>>,
    pub schema_routines: HashMap<SchemaCacheKey, Vec<RoutineInfo>>,
    /// Dependent objects (views, FK children, triggers) per table, keyed by
    /// `(database, schema, table)` — the schema is part of the key so
    /// same-named tables in different schemas keep independent dependents.
    pub dependents_cache: HashMap<(String, Option<String>, String), Vec<RelationRef>>,
    /// Active database for query context (MySQL/MariaDB USE).
    pub active_database: Option<String>,
    pub redis_key_cache: RedisKeyCache,
    /// Per-database connections keyed by database name (`ConnectionPerDatabase` drivers).
    /// Per-database connections (for `ConnectionPerDatabase` drivers).
    ///
    /// Compatibility contract: this map stays public so existing
    /// `ConnectedProfile` struct literals and read-only lookups keep
    /// compiling, and in-place schema-content edits through it remain
    /// supported. Structural slot mutation for a live session (inserting,
    /// replacing or removing an entry) MUST go through the manager-backed
    /// methods (`add_database_connection`, `remove_database_connection`,
    /// `take_database_connection`, `restore_database_connection`, guarded
    /// installation) so the per-target slot revision ledger stays in sync;
    /// raw external map writes or whole-profile replacement are an escape
    /// hatch that cannot be claimed fenced against ABA.
    pub database_connections: HashMap<String, DatabaseConnection>,
    /// Type-erased proxy tunnel handle kept alive for RAII drop semantics.
    #[allow(dead_code)]
    pub proxy_tunnel: Option<Box<dyn Any + Send + Sync>>,
}

impl ConnectedProfile {
    /// Look up any cached value by typed `CacheKey`.
    ///
    /// Returns a `CacheEntry` reference if the key is present, `None` otherwise.
    pub fn cache_get(&self, key: &CacheKey) -> Option<CacheEntry<'_>> {
        match key {
            CacheKey::DatabaseSchema { database } => self
                .database_schemas
                .get(database.as_str())
                .map(CacheEntry::DatabaseSchema),

            CacheKey::TableDetails {
                database,
                schema,
                table,
            } => self
                .table_details
                .get(&(database.clone(), schema.clone(), table.clone()))
                .map(CacheEntry::TableDetails),

            CacheKey::CollectionChildren {
                database,
                collection,
            } => self
                .collection_children
                .get(&(database.clone(), collection.clone()))
                .map(CacheEntry::CollectionChildren),

            CacheKey::SchemaTypes { database, schema } => {
                let sk = SchemaCacheKey::new(database.as_str(), schema.as_deref());
                self.schema_types.get(&sk).map(CacheEntry::SchemaTypes)
            }

            CacheKey::SchemaColumns { database, schema } => {
                let sk = SchemaCacheKey::new(database.as_str(), schema.as_deref());
                self.schema_columns.get(&sk).map(CacheEntry::SchemaColumns)
            }

            CacheKey::SchemaIndexes { database, schema } => {
                let sk = SchemaCacheKey::new(database.as_str(), schema.as_deref());
                self.schema_indexes.get(&sk).map(CacheEntry::SchemaIndexes)
            }

            CacheKey::SchemaForeignKeys { database, schema } => {
                let sk = SchemaCacheKey::new(database.as_str(), schema.as_deref());
                self.schema_foreign_keys
                    .get(&sk)
                    .map(CacheEntry::SchemaForeignKeys)
            }

            CacheKey::SchemaRoutines { database, schema } => {
                let sk = SchemaCacheKey::new(database.as_str(), schema.as_deref());
                self.schema_routines
                    .get(&sk)
                    .map(CacheEntry::SchemaRoutines)
            }
        }
    }

    /// Check whether a given cache key is populated.
    pub fn cache_contains(&self, key: &CacheKey) -> bool {
        self.cache_get(key).is_some()
    }

    /// Insert a value into the cache using a typed `CacheKey`.
    pub fn cache_set(&mut self, entry: OwnedCacheEntry) {
        match entry {
            OwnedCacheEntry::DatabaseSchema { database, schema } => {
                self.database_schemas.insert(database, schema);
            }

            OwnedCacheEntry::TableDetails {
                database,
                schema,
                table,
                details,
            } => {
                self.table_details
                    .insert((database, schema, table), details);
            }

            OwnedCacheEntry::CollectionChildren {
                database,
                collection,
                page,
            } => {
                let cache = self
                    .collection_children
                    .entry((database, collection))
                    .or_default();

                cache.items.extend(page.items);
                cache.next_page_token = page.next_page_token;
            }

            OwnedCacheEntry::SchemaTypes {
                database,
                schema,
                types,
            } => {
                let sk = SchemaCacheKey::new(database, schema);
                self.schema_types.insert(sk, types);
            }

            OwnedCacheEntry::SchemaColumns {
                database,
                schema,
                columns,
            } => {
                let sk = SchemaCacheKey::new(database, schema);
                self.schema_columns.insert(sk, columns);
            }

            OwnedCacheEntry::SchemaIndexes {
                database,
                schema,
                indexes,
            } => {
                let sk = SchemaCacheKey::new(database, schema);
                self.schema_indexes.insert(sk, indexes);
            }

            OwnedCacheEntry::SchemaForeignKeys {
                database,
                schema,
                foreign_keys,
            } => {
                let sk = SchemaCacheKey::new(database, schema);
                self.schema_foreign_keys.insert(sk, foreign_keys);
            }

            OwnedCacheEntry::SchemaRoutines {
                database,
                schema,
                routines,
            } => {
                let sk = SchemaCacheKey::new(database, schema);
                self.schema_routines.insert(sk, routines);
            }
        }
    }

    /// Remove a database schema from the cache, returning it if present.
    pub fn invalidate_database_schema(&mut self, database: &str) -> Option<DbSchemaInfo> {
        self.database_schemas.remove(database)
    }

    /// Look up a per-database connection (for `ConnectionPerDatabase` drivers).
    pub fn database_connection(&self, database: &str) -> Option<&DatabaseConnection> {
        self.database_connections.get(database)
    }

    /// Store a per-database connection and its schema.
    pub fn add_database_connection(&mut self, database: String, db_conn: DatabaseConnection) {
        self.database_connections.insert(database, db_conn);
    }

    /// Returns the per-database connection if one exists, otherwise the primary.
    pub fn connection_for_database(&self, database: &str) -> Arc<dyn Connection> {
        self.database_connections
            .get(database)
            .map(|dc| dc.connection.clone())
            .unwrap_or_else(|| self.connection.clone())
    }

    /// Return all cached dependents for the given `(database, schema, table)`.
    ///
    /// Returns an empty `Vec` when nothing has been populated yet, which is
    /// correct for drivers that have not called `populate_dependents`.
    pub fn dependents(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Vec<RelationRef> {
        self.dependents_cache
            .get(&(
                database.to_string(),
                schema.map(String::from),
                table.to_string(),
            ))
            .cloned()
            .unwrap_or_default()
    }

    /// Store the dependent objects for a specific `(database, schema, table)`.
    pub fn populate_dependents(
        &mut self,
        database: impl Into<String>,
        schema: Option<String>,
        table: impl Into<String>,
        deps: Vec<RelationRef>,
    ) {
        self.dependents_cache
            .insert((database.into(), schema, table.into()), deps);
    }

    /// Resolve the effective connection for query execution.
    ///
    /// For `ConnectionPerDatabase` strategies, this selects a per-database
    /// connection when the target differs from the primary database.
    pub fn resolve_connection_for_execution(
        &self,
        target_db: Option<&str>,
    ) -> Result<Arc<dyn Connection>, ConnectionResolutionError> {
        let strategy = self.connection.schema_loading_strategy();

        if strategy != SchemaLoadingStrategy::ConnectionPerDatabase {
            return Ok(self.connection.clone());
        }

        let Some(target_db) = target_db else {
            return Ok(self.connection.clone());
        };

        let is_primary = self
            .schema
            .as_ref()
            .and_then(|s| s.current_database())
            .is_some_and(|current| current == target_db);

        if is_primary {
            return Ok(self.connection.clone());
        }

        self.database_connection(target_db)
            .map(|db_conn| db_conn.connection.clone())
            .ok_or_else(|| ConnectionResolutionError::PendingDatabaseConnection {
                database: target_db.to_string(),
            })
    }

    pub fn remove_database_connection(&mut self, database: &str) -> Option<DatabaseConnection> {
        self.database_connections.remove(database)
    }

    /// Returns the per-database schema if available, otherwise the primary.
    pub fn schema_for_target_database(&self, database: &str) -> Option<&SchemaSnapshot> {
        self.database_connections
            .get(database)
            .and_then(|dc| dc.schema.as_ref())
            .or(self.schema.as_ref())
    }
}

pub struct ConnectionManager {
    pub drivers: HashMap<String, Arc<dyn DbDriver>>,
    connections: HashMap<Uuid, ConnectedProfile>,
    /// Bumped on every mutable access to `connections`, so a cache built from
    /// a connection's schema metadata can tell whether it may have changed.
    /// See [`ConnectionManager::catalog_generation`].
    catalog_generation: u64,
    pub active_connection_id: Option<Uuid>,
    /// Cached explicit database lists per profile, used by the shared object
    /// tree. Kept beside `ConnectedProfile` so its public layout stays stable.
    /// Session-owned: cleared whenever that profile's session is replaced.
    database_lists: HashMap<Uuid, Vec<DatabaseInfo>>,
    /// Declared primary-snapshot authority, captured with each installed session.
    /// Kept off ConnectedProfile to preserve external struct-literal compatibility.
    snapshot_authorities: HashMap<Uuid, (u64, SchemaSnapshotAuthority)>,
    /// Monotonic session generation, assigned afresh on every connect or
    /// context replacement. Unlike connection pointer identity it never
    /// repeats for the same profile, so an old result cannot pass fencing by
    /// reusing the same connection object. `u64` at one assignment per
    /// connect does not wrap within any realistic process lifetime.
    next_session_generation: u64,
    /// Session generation currently installed for each connected profile.
    /// Entries exist exactly while the profile is connected; `disconnect`
    /// removes them, so no per-profile tombstones are retained.
    session_generations: HashMap<Uuid, u64>,
    /// Per-profile invalidation revision. Bumped whenever that profile's
    /// cached hierarchy data is invalidated; captured by session-fenced fetch
    /// requests and rechecked when their results are applied.
    invalidation_revisions: HashMap<Uuid, u64>,
    /// Per-`(profile_id, database)` slot revision ledger. Advanced by every
    /// supported per-database slot mutation (insert, replacement, removal,
    /// take, restore and guarded installation) so session-fenced captures for
    /// that target cannot survive an ABA remove/reinstall of the same
    /// connection. Revisions are retained across removal as tombstones and
    /// cleared only at a profile generation boundary (connect, context
    /// switch, disconnect); within one session, revision zero means "no slot
    /// mutation since the boundary".
    slot_revisions: HashMap<(Uuid, String), u64>,
    table_details_revisions: HashMap<(Uuid, String, Option<String>, String), u64>,
    /// Times each profile's table details were cleared whole. Added to every
    /// table's own revision so a clear fences fetches of tables with no entry.
    table_details_clear_epochs: HashMap<Uuid, u64>,
    view_refresh_revisions: HashMap<(Uuid, String, String), u64>,
    /// Message of the most recent failed connect attempt per profile. An
    /// entry exists only while the failure is the latest outcome: a new
    /// attempt, a successful connect, or a profile edit removes it.
    connect_failures: HashMap<Uuid, String>,
    /// Passwords supplied at connect time, kept only while that session lives.
    session_passwords: HashMap<Uuid, SecretString>,
    policy_resolver: Box<dyn ProfilePolicyResolver>,
}

impl ConnectionManager {
    pub fn connections(&self) -> &HashMap<Uuid, ConnectedProfile> {
        &self.connections
    }

    /// Mutable access to the connected profiles. Every call advances
    /// [`Self::catalog_generation`], whether or not the caller changes
    /// anything, so a cache keyed on the generation can only rebuild too
    /// often, never miss a change.
    pub fn connections_mut(&mut self) -> &mut HashMap<Uuid, ConnectedProfile> {
        self.bump_catalog_generation();
        &mut self.connections
    }

    fn bump_catalog_generation(&mut self) {
        self.catalog_generation = self.catalog_generation.wrapping_add(1);
    }

    /// A counter that changes whenever any connected profile's schema
    /// metadata (snapshot, per-database schemas, table details) may have
    /// changed. Equal values mean nothing was handed out for mutation in
    /// between.
    pub fn catalog_generation(&self) -> u64 {
        self.catalog_generation
    }

    pub fn new(drivers: HashMap<String, Arc<dyn DbDriver>>) -> Self {
        Self {
            drivers,
            connections: HashMap::new(),
            catalog_generation: 0,
            active_connection_id: None,
            database_lists: HashMap::new(),
            snapshot_authorities: HashMap::new(),
            next_session_generation: 0,
            session_generations: HashMap::new(),
            invalidation_revisions: HashMap::new(),
            slot_revisions: HashMap::new(),
            table_details_revisions: HashMap::new(),
            table_details_clear_epochs: HashMap::new(),
            view_refresh_revisions: HashMap::new(),
            connect_failures: HashMap::new(),
            session_passwords: HashMap::new(),
            policy_resolver: Box::new(DefaultMutationPolicyResolver),
        }
    }

    /// Sets a custom policy resolver for mutation policy computation.
    ///
    /// Must be called before any connections are established. The resolver is
    /// invoked once per connection at connect time and its result is cached in
    /// `ConnectedProfile.mutation_policy`.
    pub fn set_policy_resolver(&mut self, resolver: Box<dyn ProfilePolicyResolver>) {
        self.policy_resolver = resolver;
    }

    pub fn active_connection(&self) -> Option<&ConnectedProfile> {
        self.active_connection_id
            .and_then(|id| self.connections.get(&id))
    }

    #[allow(dead_code)]
    pub fn is_connected(&self) -> bool {
        self.active_connection_id.is_some()
    }

    #[allow(dead_code)]
    pub fn connection_display_name(&self) -> Option<&str> {
        self.active_connection().map(|c| c.profile.name.as_str())
    }

    #[allow(dead_code)]
    pub fn active_schema(&self) -> Option<&SchemaSnapshot> {
        self.active_connection().and_then(|c| c.schema.as_ref())
    }

    pub fn get_connection(&self, profile_id: Uuid) -> Option<Arc<dyn Connection>> {
        self.connections
            .get(&profile_id)
            .map(|c| c.connection.clone())
    }

    pub fn connection_for_task_target(&self, target: &TaskTarget) -> Option<Arc<dyn Connection>> {
        let connected = self.connections.get(&target.profile_id)?;

        match target.database.as_deref() {
            Some(database)
                if connected.connection.schema_loading_strategy()
                    == SchemaLoadingStrategy::ConnectionPerDatabase =>
            {
                let is_primary = connected
                    .schema
                    .as_ref()
                    .and_then(|schema| schema.current_database())
                    .is_some_and(|current| current == database);

                if is_primary {
                    Some(connected.connection.clone())
                } else {
                    connected
                        .database_connection(database)
                        .map(|db_conn| db_conn.connection.clone())
                }
            }
            _ => Some(connected.connection.clone()),
        }
    }

    pub fn set_active_connection(&mut self, profile_id: Uuid) {
        if self.connections.contains_key(&profile_id) {
            self.active_connection_id = Some(profile_id);
        }
    }

    pub fn add_connection(
        &mut self,
        profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
        proxy_tunnel: Option<Box<dyn Any + Send + Sync>>,
        is_mcp_actor: bool,
        probe: WritePrivilege,
    ) {
        let id = profile.id;
        let resolved_policy = self.policy_resolver.resolve(&profile, is_mcp_actor);
        let (mutation_policy, read_only_reason) = compose_mutation_policy(resolved_policy, probe);

        // A fresh session replaces any previous one for this profile, even
        // when the same connection object is reinstalled: hand out a new
        // generation and drop the old session's cached database list.
        self.next_session_generation += 1;
        self.session_generations
            .insert(id, self.next_session_generation);
        self.snapshot_authorities.insert(
            id,
            (
                self.next_session_generation,
                connection.schema_snapshot_authority(),
            ),
        );
        self.database_lists.remove(&id);
        self.clear_profile_slot_revisions(id);
        self.table_details_revisions
            .retain(|(profile, ..), _| *profile != id);
        self.table_details_clear_epochs.remove(&id);
        self.connect_failures.remove(&id);
        self.session_passwords.remove(&id);

        self.connections_mut().insert(
            id,
            ConnectedProfile {
                profile,
                connection,
                schema,
                mutation_policy,
                read_only_reason,
                database_schemas: HashMap::new(),
                table_details: HashMap::new(),
                collection_children: HashMap::new(),
                schema_types: HashMap::new(),
                schema_columns: HashMap::new(),
                schema_indexes: HashMap::new(),
                schema_foreign_keys: HashMap::new(),
                schema_routines: HashMap::new(),
                dependents_cache: HashMap::new(),
                active_database: None,
                redis_key_cache: RedisKeyCache::default(),
                database_connections: HashMap::new(),
                proxy_tunnel,
            },
        );
        self.active_connection_id = Some(id);
    }

    /// Removes the connection and tears it down on a background thread.
    ///
    /// Teardown includes cancelling active work (which may open a separate
    /// kill connection over the same tunnel) and dropping the connection
    /// handles. Returns the teardown thread's handle so callers that must
    /// order work after the connection is fully closed — post-disconnect
    /// hooks in particular — can wait for it. Dropping the handle detaches
    /// the thread, preserving the old fire-and-forget behavior.
    pub fn disconnect(&mut self, profile_id: Uuid) -> Option<ConnectionTeardownHandle> {
        let teardown = self
            .connections
            .remove(&profile_id)
            .map(|connected| std::thread::spawn(move || teardown_connected(connected)));

        if self.active_connection_id == Some(profile_id) {
            self.active_connection_id = self.connections.keys().next().copied();
        }
        self.database_lists.remove(&profile_id);
        self.snapshot_authorities.remove(&profile_id);
        self.session_generations.remove(&profile_id);
        self.invalidation_revisions.remove(&profile_id);
        self.clear_profile_slot_revisions(profile_id);
        self.table_details_revisions
            .retain(|(profile, ..), _| *profile != profile_id);
        self.table_details_clear_epochs.remove(&profile_id);
        self.session_passwords.remove(&profile_id);
        teardown
    }

    #[allow(dead_code)]
    pub fn disconnect_all(&mut self) {
        let ids: Vec<Uuid> = self.connections.keys().copied().collect();
        for id in ids {
            if let Some(handle) = self.disconnect(id) {
                std::thread::spawn(move || match handle.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => log::warn!("Detached connection teardown failed: {error}"),
                    Err(_) => log::warn!("Detached connection teardown thread panicked"),
                });
            }
        }
    }

    // --- Schema cache ---

    #[allow(dead_code)]
    pub fn get_database_schema(&self, profile_id: Uuid, database: &str) -> Option<&DbSchemaInfo> {
        self.connections
            .get(&profile_id)
            .and_then(|c| c.database_schemas.get(database))
    }

    pub fn set_database_schema(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: DbSchemaInfo,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::DatabaseSchema { database, schema });
        }
    }

    pub fn needs_database_schema(&self, profile_id: Uuid, database: &str) -> bool {
        let key = CacheKey::database_schema(database);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    #[allow(dead_code)]
    pub fn get_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Option<&TableInfo> {
        self.connections.get(&profile_id).and_then(|c| {
            c.table_details.get(&(
                database.to_string(),
                schema.map(String::from),
                table.to_string(),
            ))
        })
    }

    pub fn set_table_details(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        table: String,
        details: TableInfo,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::TableDetails {
                database,
                schema,
                table,
                details,
            });
        }
    }

    pub fn set_dependents(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        table: String,
        deps: Vec<RelationRef>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.populate_dependents(database, schema, table, deps);
        }
    }

    pub fn needs_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> bool {
        let key = CacheKey::table_details(database, schema, table);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    pub fn set_collection_children_page(
        &mut self,
        profile_id: Uuid,
        database: String,
        collection: String,
        page: CollectionChildrenPage,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::CollectionChildren {
                database,
                collection,
                page,
            });
        }
    }

    pub fn collection_children_cache(
        &self,
        profile_id: Uuid,
        database: &str,
        collection: &str,
    ) -> Option<&CollectionChildrenCache> {
        self.connections.get(&profile_id).and_then(|connection| {
            connection
                .collection_children
                .get(&(database.to_string(), collection.to_string()))
        })
    }

    pub fn needs_initial_collection_children(
        &self,
        profile_id: Uuid,
        database: &str,
        collection: &str,
    ) -> bool {
        let key = CacheKey::collection_children(database, collection);

        self.connections
            .get(&profile_id)
            .is_some_and(|connection| !connection.cache_contains(&key))
    }

    pub fn has_more_collection_children(
        &self,
        profile_id: Uuid,
        database: &str,
        collection: &str,
    ) -> bool {
        self.collection_children_cache(profile_id, database, collection)
            .and_then(|cache| cache.next_page_token.as_ref())
            .is_some()
    }

    #[allow(dead_code)]
    pub fn get_schema_types(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Option<&Vec<CustomTypeInfo>> {
        let key = SchemaCacheKey::new(database, schema);
        self.connections
            .get(&profile_id)
            .and_then(|c| c.schema_types.get(&key))
    }

    pub fn set_schema_types(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        types: Vec<CustomTypeInfo>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::SchemaTypes {
                database,
                schema,
                types,
            });
        }
    }

    pub fn needs_schema_types(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        let key = CacheKey::schema_types(database, schema);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    pub fn set_schema_columns(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        columns: Vec<SchemaColumnInfo>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::SchemaColumns {
                database,
                schema,
                columns,
            });
        }
    }

    pub fn needs_schema_columns(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        let key = CacheKey::schema_columns(database, schema);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    pub fn set_schema_indexes(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        indexes: Vec<SchemaIndexInfo>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::SchemaIndexes {
                database,
                schema,
                indexes,
            });
        }
    }

    pub fn needs_schema_indexes(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        let key = CacheKey::schema_indexes(database, schema);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    pub fn set_schema_foreign_keys(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        foreign_keys: Vec<SchemaForeignKeyInfo>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::SchemaForeignKeys {
                database,
                schema,
                foreign_keys,
            });
        }
    }

    pub fn needs_schema_foreign_keys(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        let key = CacheKey::schema_foreign_keys(database, schema);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    pub fn set_schema_routines(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        routines: Vec<RoutineInfo>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.cache_set(OwnedCacheEntry::SchemaRoutines {
                database,
                schema,
                routines,
            });
        }
    }

    pub fn needs_schema_routines(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        let key = CacheKey::schema_routines(database, schema);
        self.connections
            .get(&profile_id)
            .is_some_and(|c| !c.cache_contains(&key))
    }

    pub fn prepare_fetch_schema_routines(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaRoutinesParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let key = CacheKey::schema_routines(database, schema);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchSchemaRoutinesParams {
            profile_id,
            database: database.to_string(),
            schema: schema.map(String::from),
            connection: connected.connection_for_database(database),
        })
    }

    #[allow(dead_code)]
    pub fn get_active_database(&self, profile_id: Uuid) -> Option<String> {
        self.connections
            .get(&profile_id)
            .and_then(|c| c.active_database.clone())
    }

    pub fn set_active_database(&mut self, profile_id: Uuid, database: Option<String>) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.active_database = database;
        }
    }

    /// Store a per-database connection for a `ConnectionPerDatabase` driver.
    /// Insertion or replacement of the slot advances its revision.
    pub fn add_database_connection(
        &mut self,
        profile_id: Uuid,
        database: String,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) {
        if let Some(connected) = self.connections_mut().get_mut(&profile_id) {
            connected.add_database_connection(
                database.clone(),
                DatabaseConnection { connection, schema },
            );
            self.advance_slot_revision(profile_id, &database);
        }
    }

    pub fn remove_database_connection(&mut self, profile_id: Uuid, database: &str) -> bool {
        let Some(connected) = self.connections_mut().get_mut(&profile_id) else {
            return false;
        };

        let removed = connected.remove_database_connection(database).is_some();

        if removed && connected.active_database.as_deref() == Some(database) {
            connected.active_database = connected
                .schema
                .as_ref()
                .and_then(|schema| schema.current_database().map(String::from));
        }
        if removed {
            self.advance_slot_revision(profile_id, database);
        }

        removed
    }

    /// Removes and returns the per-database connection entry for
    /// held-ownership flows (refresh holds, drop releases, close with
    /// cancel), advancing the target's slot revision so in-flight
    /// session-fenced work for that database is rejected. Ownership of the
    /// returned entry transfers to the caller; unlike
    /// [`ConnectionManager::remove_database_connection`] this does not touch
    /// the active database — the caller keeps its site-specific active-state
    /// behavior.
    #[allow(dead_code)]
    pub fn take_database_connection(
        &mut self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<DatabaseConnection> {
        let connected = self.connections_mut().get_mut(&profile_id)?;
        let taken = connected.remove_database_connection(database);
        if taken.is_some() {
            self.advance_slot_revision(profile_id, database);
        }
        taken
    }

    /// Restores a previously taken per-database connection entry, advancing
    /// the target's slot revision so captures made before the take cannot
    /// apply after the restore (same-connection ABA). Returns `false` when
    /// the profile is no longer connected; the entry is then dropped.
    #[allow(dead_code)]
    pub fn restore_database_connection(
        &mut self,
        profile_id: Uuid,
        database: String,
        entry: DatabaseConnection,
    ) -> bool {
        let Some(connected) = self.connections_mut().get_mut(&profile_id) else {
            return false;
        };
        connected.add_database_connection(database.clone(), entry);
        self.advance_slot_revision(profile_id, &database);
        true
    }

    // --- Connect failures ---

    /// Records `message` as the outcome of the latest connect attempt for
    /// `profile_id`, replacing any earlier failure.
    pub fn record_connect_failure(&mut self, profile_id: Uuid, message: impl Into<String>) {
        self.connect_failures.insert(profile_id, message.into());
    }

    pub fn clear_connect_failure(&mut self, profile_id: Uuid) {
        self.connect_failures.remove(&profile_id);
    }

    /// The error of the latest connect attempt, when that attempt failed and
    /// nothing has cleared it since.
    pub fn connect_failure(&self, profile_id: Uuid) -> Option<&str> {
        self.connect_failures.get(&profile_id).map(String::as_str)
    }

    /// Keeps the password supplied at connect time for the live session of
    /// `profile_id`, so per-database connections and database switches reuse
    /// it. Ignored when the profile is not connected.
    pub fn set_session_password(&mut self, profile_id: Uuid, password: SecretString) {
        if self.connections.contains_key(&profile_id) {
            self.session_passwords.insert(profile_id, password);
        }
    }

    pub fn session_password(&self, profile_id: Uuid) -> Option<&SecretString> {
        self.session_passwords.get(&profile_id)
    }

    // --- Prepare methods ---

    #[allow(clippy::too_many_arguments)]
    pub fn prepare_connect_profile(
        &self,
        profile_id: Uuid,
        profiles: &[ConnectionProfile],
        ssh_tunnels: &[SshTunnelProfile],
        proxies: &[ProxyProfile],
        secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
        get_ssh_secret: impl FnOnce(&ConnectionProfile, &[SshTunnelProfile]) -> Option<SecretString>,
        proxy_secret: Option<SecretString>,
    ) -> Result<ConnectProfileParams, PrepareConnectError> {
        let profile = profiles
            .iter()
            .find(|p| p.id == profile_id)
            .cloned()
            .ok_or(PrepareConnectError::ProfileNotFound)?;

        if self.connections.contains_key(&profile_id) {
            return Err(PrepareConnectError::AlreadyConnected);
        }

        let kind = profile.kind();
        let driver_id = profile.driver_id();
        let driver = self.drivers.get(&driver_id).cloned().ok_or_else(|| {
            match driver_id.strip_prefix("rpc:") {
                Some(socket_id) => PrepareConnectError::ExternalDriverUnavailable {
                    driver_id: driver_id.clone(),
                    socket_id: socket_id.to_string(),
                },
                None => PrepareConnectError::DriverNotRegistered {
                    driver_id: driver_id.clone(),
                },
            }
        })?;

        let secret_store_param = if kind == DbKind::SQLite {
            None
        } else {
            Some(secret_store.clone())
        };

        let ssh_secret = get_ssh_secret(&profile, ssh_tunnels);

        let resolved_proxy = Self::resolve_proxy(&profile, proxies, proxy_secret.as_ref());

        Ok(ConnectProfileParams {
            profile,
            driver,
            secret_store: secret_store_param,
            ssh_secret,
            proxy: resolved_proxy,
            password_override: None,
        })
    }

    /// Returns `None` when no proxy is configured, the proxy is disabled,
    /// or the referenced profile no longer exists.
    fn resolve_proxy(
        profile: &ConnectionProfile,
        proxies: &[ProxyProfile],
        proxy_secret: Option<&SecretString>,
    ) -> Option<ResolvedProxy> {
        let proxy_id = profile.proxy_profile_id?;

        let proxy = match proxies.iter().find(|p| p.id == proxy_id) {
            Some(p) => p,
            None => {
                log::warn!(
                    "Proxy profile '{}' referenced by connection '{}' not found, ignoring",
                    proxy_id,
                    profile.name
                );
                return None;
            }
        };

        if !proxy.enabled {
            return None;
        }

        Some(ResolvedProxy {
            profile: proxy.clone(),
            secret: proxy_secret.cloned(),
        })
    }

    pub fn apply_connect_profile(
        &mut self,
        profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
        proxy_tunnel: Option<Box<dyn Any + Send + Sync>>,
        is_mcp_actor: bool,
        probe: WritePrivilege,
    ) {
        self.add_connection(
            profile,
            connection,
            schema,
            proxy_tunnel,
            is_mcp_actor,
            probe,
        );
    }

    pub fn prepare_switch_database(
        &self,
        profile_id: Uuid,
        database: &str,
        secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
    ) -> Result<SwitchDatabaseParams, String> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| "Profile not connected".to_string())?;

        let driver_id = connected.profile.driver_id();
        let driver = self
            .drivers
            .get(&driver_id)
            .cloned()
            .ok_or_else(|| format!("Driver '{}' not available", driver_id))?;

        if let Some(ref schema) = connected.schema
            && schema.current_database() == Some(database)
        {
            return Err("Already connected to this database".to_string());
        }

        let mut new_profile = connected.profile.clone();
        new_profile.config = driver
            .with_database(&new_profile.config, database)
            .ok_or_else(|| {
                format!(
                    "Driver '{}' does not support database switching",
                    driver.display_name()
                )
            })?;

        let original_profile = connected.profile.clone();

        Ok(SwitchDatabaseParams {
            profile_id,
            database: database.to_string(),
            new_profile,
            original_profile,
            driver,
            secret_store: secret_store.clone(),
            session_password: self.session_passwords.get(&profile_id).cloned(),
        })
    }

    /// Prepare switching a live connection to another region.
    ///
    /// The driver rewrites the profile's config, the caller reconnects on the
    /// background executor, and `apply_switch_region` installs the result in
    /// place. A driver without the region hook and the region the connection
    /// already reaches are both refused before anything reconnects.
    pub fn prepare_switch_region(
        &self,
        profile_id: Uuid,
        region: &str,
        secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
    ) -> Result<SwitchRegionParams, String> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| "Profile not connected".to_string())?;

        let driver_id = connected.profile.driver_id();
        let driver = connected
            .connection
            .reopening_driver()
            .or_else(|| self.drivers.get(&driver_id).cloned())
            .ok_or_else(|| format!("Driver '{}' not available", driver_id))?;

        let mut new_profile = connected.profile.clone();
        new_profile.config = driver
            .with_region(&new_profile.config, region)
            .ok_or_else(|| {
                format!(
                    "Driver '{}' does not support region switching",
                    driver.display_name()
                )
            })?;

        if connected.connection.current_region().as_deref() == Some(region) {
            return Err(format!("Already connected to region '{}'", region));
        }

        let original_profile = connected.profile.clone();

        Ok(SwitchRegionParams {
            profile_id,
            region: region.to_string(),
            new_profile,
            original_profile,
            driver,
            secret_store: secret_store.clone(),
            session_password: self.session_passwords.get(&profile_id).cloned(),
            session_generation: self.current_session_generation(profile_id),
        })
    }

    /// Prepare a per-database connection without replacing the primary.
    /// Rejects only if a connection to this database already exists.
    pub fn prepare_database_connection(
        &self,
        profile_id: Uuid,
        database: &str,
        secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
    ) -> Result<SwitchDatabaseParams, String> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| "Profile not connected".to_string())?;

        if connected.connection.schema_loading_strategy()
            != SchemaLoadingStrategy::ConnectionPerDatabase
        {
            return Err(
                "Per-database connections only supported for ConnectionPerDatabase drivers"
                    .to_string(),
            );
        }

        if let Some(ref schema) = connected.schema
            && schema.current_database() == Some(database)
        {
            return Err(format!("Already connected to database '{}'", database));
        }

        if connected.database_connections.contains_key(database) {
            return Err(format!("Already connected to database '{}'", database));
        }

        let driver_id = connected.profile.driver_id();
        let driver = self
            .drivers
            .get(&driver_id)
            .cloned()
            .ok_or_else(|| format!("Driver '{}' not available", driver_id))?;

        let mut new_profile = connected.profile.clone();
        new_profile.config = driver
            .with_database(&new_profile.config, database)
            .ok_or_else(|| {
                format!(
                    "Driver '{}' does not support per-database connections",
                    driver.display_name()
                )
            })?;

        let original_profile = connected.profile.clone();

        Ok(SwitchDatabaseParams {
            profile_id,
            database: database.to_string(),
            new_profile,
            original_profile,
            driver,
            secret_store: secret_store.clone(),
            session_password: self.session_passwords.get(&profile_id).cloned(),
        })
    }

    /// Applies a saved profile's read-only setting to its open session.
    ///
    /// Switching the setting on makes the session read-only at once. Switching
    /// it off leaves the session read-only until it reconnects: the
    /// write-privilege probe runs only at connect time, and while the profile
    /// was read-only its result was not kept, so the session cannot tell
    /// whether the server would still refuse writes.
    pub fn apply_profile_read_only_flag(&mut self, profile_id: Uuid, read_only_flag: bool) {
        if !read_only_flag {
            return;
        }

        let Some(connected) = self.connections_mut().get_mut(&profile_id) else {
            return;
        };

        connected.profile.read_only_flag = true;
        connected.mutation_policy = MutationPolicy::ReadOnly;
        connected.read_only_reason = Some(ReadOnlyReason::ProfileSetting);
    }

    pub fn apply_switch_database(
        &mut self,
        profile_id: Uuid,
        original_profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) {
        self.install_reconnected_connection(profile_id, original_profile, connection, schema);
    }

    /// Applies a prepared region switch: the live connection of the profile is
    /// replaced in place while the profile on record keeps the region it was
    /// saved with.
    ///
    /// Returns `false` without installing anything when the profile's session
    /// moved on while the switch reconnected: the profile disconnected, or a
    /// reconnect or another switch replaced its connection. The prepared switch
    /// belongs to a session that no longer exists, so installing it would
    /// overwrite whatever the newer session reached; the caller must treat
    /// `false` as "nothing happened".
    pub fn apply_switch_region(
        &mut self,
        profile_id: Uuid,
        original_profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
        session_generation: u64,
    ) -> bool {
        if self.current_session_generation(profile_id) != session_generation
            || !self.connections.contains_key(&profile_id)
        {
            return false;
        }

        self.install_reconnected_connection(profile_id, original_profile, connection, schema);
        true
    }

    /// Installs a reconnected connection for a profile in place.
    ///
    /// Shared by the database and region switch paths.
    fn install_reconnected_connection(
        &mut self,
        profile_id: Uuid,
        original_profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) {
        // Keep per-database connections, proxy tunnel and the mutation policy
        // resolved at connect time from the old entry: switching databases or
        // regions does not change who connected or how the profile is configured.
        let (prev_db_connections, prev_proxy_tunnel, prev_mutation_policy, prev_read_only_reason) =
            self.connections
                .get_mut(&profile_id)
                .map(|old| {
                    (
                        std::mem::take(&mut old.database_connections),
                        old.proxy_tunnel.take(),
                        old.mutation_policy,
                        old.read_only_reason,
                    )
                })
                .unwrap_or_default();

        // The whole context is replaced: drop the cached database list, hand
        // out a fresh session generation, and fence any in-flight
        // session-fenced fetch for this profile.
        self.database_lists.remove(&profile_id);
        self.next_session_generation += 1;
        self.session_generations
            .insert(profile_id, self.next_session_generation);
        self.snapshot_authorities.insert(
            profile_id,
            (
                self.next_session_generation,
                connection.schema_snapshot_authority(),
            ),
        );
        self.bump_invalidation_revision(profile_id);
        self.clear_profile_slot_revisions(profile_id);
        self.table_details_revisions
            .retain(|(profile, ..), _| *profile != profile_id);
        self.table_details_clear_epochs.remove(&profile_id);

        self.connections_mut().insert(
            profile_id,
            ConnectedProfile {
                profile: original_profile,
                connection,
                schema,
                mutation_policy: prev_mutation_policy,
                read_only_reason: prev_read_only_reason,
                database_schemas: HashMap::new(),
                table_details: HashMap::new(),
                collection_children: HashMap::new(),
                schema_types: HashMap::new(),
                schema_columns: HashMap::new(),
                schema_indexes: HashMap::new(),
                schema_foreign_keys: HashMap::new(),
                schema_routines: HashMap::new(),
                dependents_cache: HashMap::new(),
                active_database: None,
                redis_key_cache: RedisKeyCache::default(),
                database_connections: prev_db_connections,
                proxy_tunnel: prev_proxy_tunnel,
            },
        );
    }

    pub fn prepare_fetch_database_schema(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<FetchDatabaseSchemaParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let strategy = connected.connection.schema_loading_strategy();
        if strategy != SchemaLoadingStrategy::LazyPerDatabase {
            return Err(PrepareFetchError::Failed(format!(
                "Database schema fetch not supported for {:?} strategy",
                strategy
            )));
        }

        let key = CacheKey::database_schema(database);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchDatabaseSchemaParams {
            profile_id,
            database: database.to_string(),
            connection: connected.connection.clone(),
        })
    }

    #[allow(dead_code)]
    pub fn prepare_fetch_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FetchTableDetailsParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let cache_key = (
            database.to_string(),
            schema.map(String::from),
            table.to_string(),
        );
        if let Some(details) = connected.table_details.get(&cache_key)
            && (details.columns.is_some() || details.sample_fields.is_some())
        {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchTableDetailsParams {
            profile_id,
            database: database.to_string(),
            schema: schema.map(String::from),
            table: table.to_string(),
            connection: connected.connection_for_database(database),
        })
    }

    /// Prepares a fenced fetch of one table's details that ignores the cache.
    ///
    /// [`Self::prepare_fetch_table_details_fenced`] refuses a populated key,
    /// which is right for a first load and wrong for a check against the
    /// database as it is now. This one never reads the cache and never
    /// touches it: the caller applies the result through
    /// [`Self::apply_fetched_table_details`], which rejects it when the
    /// session, the connection or the table's cache was invalidated since.
    /// A target database without a prepared connection fails instead of
    /// falling back to the primary connection.
    pub fn prepare_refetch_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FencedTableDetailsParams, TableDetailsPrepareError> {
        self.fenced_table_details_params(profile_id, database, schema, table)
    }

    pub fn prepare_fetch_collection_children(
        &self,
        profile_id: Uuid,
        database: &str,
        collection: &str,
        limit: u32,
    ) -> Result<FetchCollectionChildrenParams, String> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| "Profile not connected".to_string())?;

        let page_token = connected
            .collection_children
            .get(&(database.to_string(), collection.to_string()))
            .map(|cache| cache.next_page_token.clone())
            .unwrap_or(None);

        if connected
            .collection_children
            .contains_key(&(database.to_string(), collection.to_string()))
            && page_token.is_none()
        {
            return Err("Collection children already fully cached".to_string());
        }

        Ok(FetchCollectionChildrenParams {
            profile_id,
            database: database.to_string(),
            collection: collection.to_string(),
            request: CollectionChildrenRequest {
                collection: CollectionRef::new(database, collection),
                limit,
                page_token,
            },
            connection: connected.connection_for_database(database),
        })
    }

    pub fn prepare_fetch_schema_types(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaTypesParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let key = CacheKey::schema_types(database, schema);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchSchemaTypesParams {
            profile_id,
            database: database.to_string(),
            schema: schema.map(String::from),
            connection: connected.connection_for_database(database),
        })
    }

    pub fn prepare_fetch_schema_columns(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaColumnsParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let key = CacheKey::schema_columns(database, schema);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchSchemaColumnsParams {
            profile_id,
            database: database.to_string(),
            schema: schema.map(String::from),
            connection: connected.connection_for_database(database),
        })
    }

    pub fn prepare_fetch_schema_indexes(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaIndexesParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let key = CacheKey::schema_indexes(database, schema);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchSchemaIndexesParams {
            profile_id,
            database: database.to_string(),
            schema: schema.map(String::from),
            connection: connected.connection_for_database(database),
        })
    }

    pub fn prepare_fetch_schema_foreign_keys(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaForeignKeysParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let key = CacheKey::schema_foreign_keys(database, schema);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchSchemaForeignKeysParams {
            profile_id,
            database: database.to_string(),
            schema: schema.map(String::from),
            connection: connected.connection_for_database(database),
        })
    }

    // --- Session-fenced shared-tree fetches ---

    /// Identifies the currently connected session of this profile.
    /// Unrelated profiles and database-slot revisions do not change it.
    /// Authority captured at the same generation as the installed connection.
    /// Unmanaged public map replacements have no supported fencing contract.
    pub fn schema_snapshot_authority(&self, profile_id: Uuid) -> Option<SchemaSnapshotAuthority> {
        let generation = self.session_generations.get(&profile_id)?;
        self.snapshot_authorities
            .get(&profile_id)
            .and_then(|(captured, authority)| {
                (captured == generation && self.connections.contains_key(&profile_id))
                    .then_some(*authority)
            })
    }

    pub fn profile_session_generation(&self, profile_id: Uuid) -> Option<u64> {
        self.session_generations.get(&profile_id).copied()
    }

    fn current_session_generation(&self, profile_id: Uuid) -> u64 {
        self.session_generations
            .get(&profile_id)
            .copied()
            .unwrap_or(0)
    }

    fn current_invalidation_revision(&self, profile_id: Uuid) -> u64 {
        self.invalidation_revisions
            .get(&profile_id)
            .copied()
            .unwrap_or(0)
    }

    fn bump_invalidation_revision(&mut self, profile_id: Uuid) {
        self.invalidation_revisions
            .entry(profile_id)
            .and_modify(|revision| *revision += 1)
            .or_insert(1);
    }

    /// Current slot revision for `(profile_id, database)`. Zero means no slot
    /// mutation happened since the profile's last generation boundary.
    fn current_slot_revision(&self, profile_id: Uuid, database: &str) -> u64 {
        self.slot_revisions
            .get(&(profile_id, database.to_string()))
            .copied()
            .unwrap_or(0)
    }

    /// Single ledger bump path for every supported per-database slot
    /// mutation. Never recreates a revision-zero entry: the first mutation
    /// after a generation boundary moves the revision to one.
    fn advance_slot_revision(&mut self, profile_id: Uuid, database: &str) {
        self.slot_revisions
            .entry((profile_id, database.to_string()))
            .and_modify(|revision| *revision += 1)
            .or_insert(1);
    }

    /// Drops the ledger entries of one profile. Only called at a profile
    /// generation boundary, where generation fencing already rejects every
    /// capture from the previous session.
    fn clear_profile_slot_revisions(&mut self, profile_id: Uuid) {
        self.slot_revisions.retain(|(id, _), _| id != &profile_id);
        self.view_refresh_revisions
            .retain(|(id, _, _), _| id != &profile_id);
    }

    /// Removes a database's cached schema and bumps the profile's invalidation
    /// revision, so in-flight session-fenced fetches are rejected when their
    /// results are applied.
    pub fn invalidate_database_schema(
        &mut self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<DbSchemaInfo> {
        let connected = self.connections_mut().get_mut(&profile_id)?;
        let removed = connected.invalidate_database_schema(database);
        self.bump_invalidation_revision(profile_id);
        removed
    }

    /// Invalidates one database without rejecting fetches for sibling targets or the list.
    /// The slot revision also fences pending schema and table-details fetches
    /// when no per-database connection is installed.
    pub fn invalidate_database_schema_target(
        &mut self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<DbSchemaInfo> {
        let connected = self.connections_mut().get_mut(&profile_id)?;
        let removed = connected.invalidate_database_schema(database);
        self.advance_slot_revision(profile_id, database);
        removed
    }

    /// Captures refresh authority after the target has been invalidated and
    /// any held per-database slot has been taken. A replacement slot or profile
    /// cannot acquire this authority, even if it reuses the same Arc.
    pub fn capture_database_refresh_guard(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<DatabaseRefreshGuard> {
        let connected = self.connections.get(&profile_id)?;
        if connected.database_connections.contains_key(database) {
            return None;
        }
        Some(DatabaseRefreshGuard {
            profile_id,
            database: database.to_string(),
            generation: self.current_session_generation(profile_id),
            primary_connection: connected.connection.clone(),
            slot_revision: self.current_slot_revision(profile_id, database),
        })
    }

    pub fn database_refresh_guard_is_current(&self, guard: &DatabaseRefreshGuard) -> bool {
        self.connections
            .get(&guard.profile_id)
            .is_some_and(|connected| {
                self.current_session_generation(guard.profile_id) == guard.generation
                    && Arc::ptr_eq(&connected.connection, &guard.primary_connection)
                    && !connected.database_connections.contains_key(&guard.database)
                    && self.current_slot_revision(guard.profile_id, &guard.database)
                        == guard.slot_revision
            })
    }

    /// Returns `true` when the profile is connected and has no cached database
    /// list. An empty cached list still counts as cached.
    pub fn needs_database_list(&self, profile_id: Uuid) -> bool {
        self.connections.contains_key(&profile_id) && !self.database_lists.contains_key(&profile_id)
    }

    /// Returns the cached database list for a profile, if one was applied.
    pub fn get_database_list(&self, profile_id: Uuid) -> Option<&Vec<DatabaseInfo>> {
        self.database_lists.get(&profile_id)
    }

    /// Prepares an explicit database-list fetch for the shared object tree.
    /// Unlike ad-hoc connection reads, the captured request fences its result
    /// by session identity and invalidation revision at apply time.
    pub fn prepare_fetch_database_list(
        &self,
        profile_id: Uuid,
    ) -> Result<FetchDatabaseListParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        if self.database_lists.contains_key(&profile_id) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        Ok(FetchDatabaseListParams {
            session: FetchSession {
                profile_id,
                connection: connected.connection.clone(),
                generation: self.current_session_generation(profile_id),
                invalidation_revision: self.current_invalidation_revision(profile_id),
                slot_revision: 0,
                table_details_revision: None,
            },
        })
    }

    /// Applies a fetched database list, rejecting results whose session was
    /// replaced or invalidated while the fetch was in flight. A rejected
    /// result never touches the current cache.
    pub fn apply_fetch_database_list(&mut self, fetched: FetchedDatabaseList) -> ApplyFetchOutcome {
        let profile_id = fetched.session.profile_id;
        let Some(connected) = self.connections.get(&profile_id) else {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ProfileDisconnected);
        };
        if self.current_session_generation(profile_id) != fetched.session.generation
            || !Arc::ptr_eq(&fetched.session.connection, &connected.connection)
        {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced);
        }
        if self.current_invalidation_revision(profile_id) != fetched.session.invalidation_revision {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated);
        }
        self.database_lists.insert(profile_id, fetched.databases);
        ApplyFetchOutcome::Applied
    }

    /// Prepares an explicit database-schema fetch without a schema-loading
    /// strategy gate, so shared-tree browsing can target non-active databases
    /// on eager-schema drivers. The legacy strategy gate stays on
    /// [`ConnectionManager::prepare_fetch_database_schema`] for existing
    /// sidebar callers.
    ///
    /// Routing follows the generic strategy: per-database drivers serve a
    /// database only through its prepared slot or their bound primary; a
    /// connection is never asked to relabel its own content as another
    /// database. Callers must prepare a missing slot (see
    /// [`ConnectionManager::prepare_database_connection`]) and retry.
    pub fn prepare_fetch_explicit_database_schema(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<FetchExplicitDatabaseSchemaParams, PrepareFetchError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| PrepareFetchError::Failed("Profile not connected".to_string()))?;

        let key = CacheKey::database_schema(database);
        if connected.cache_contains(&key) {
            return Err(PrepareFetchError::AlreadyCached);
        }

        let connection = match connected.resolve_connection_for_execution(Some(database)) {
            Ok(connection) => connection,
            Err(ConnectionResolutionError::PendingDatabaseConnection { database: missing }) => {
                return Err(PrepareFetchError::Failed(format!(
                    "No prepared connection for database '{missing}'; prepare it before fetching its schema"
                )));
            }
        };

        Ok(FetchExplicitDatabaseSchemaParams {
            database: database.to_string(),
            session: FetchSession {
                profile_id,
                connection,
                generation: self.current_session_generation(profile_id),
                invalidation_revision: self.current_invalidation_revision(profile_id),
                slot_revision: self.current_slot_revision(profile_id, database),
                table_details_revision: None,
            },
        })
    }

    /// Applies a fetched explicit database schema, rejecting results whose
    /// session was replaced or invalidated while the fetch was in flight. A
    /// rejected result never touches the current cache.
    pub fn apply_fetch_explicit_database_schema(
        &mut self,
        fetched: FetchedExplicitDatabaseSchema,
    ) -> ApplyFetchOutcome {
        let profile_id = fetched.session.profile_id;
        let Some(connected) = self.connections.get(&profile_id) else {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ProfileDisconnected);
        };
        // Apply must resolve the target exactly like prepare: after a slot
        // removal or replacement the result must not fall back unsafely. The
        // slot revision additionally fences same-connection remove/reinstall
        // cycles for this target (per-database ABA).
        let target_matches =
            match connected.resolve_connection_for_execution(Some(&fetched.database)) {
                Ok(current) => Arc::ptr_eq(&fetched.session.connection, &current),
                Err(ConnectionResolutionError::PendingDatabaseConnection { .. }) => false,
            };
        if self.current_session_generation(profile_id) != fetched.session.generation
            || !target_matches
            || self.current_slot_revision(profile_id, &fetched.database)
                != fetched.session.slot_revision
        {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced);
        }
        if self.current_invalidation_revision(profile_id) != fetched.session.invalidation_revision {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated);
        }
        self.set_database_schema(profile_id, fetched.database, fetched.schema);
        ApplyFetchOutcome::Applied
    }

    /// Invalidates exactly one table's details and dependents, fencing older fetches
    /// without cancelling requests for other tables in the same database.
    pub fn invalidate_table_details(
        &mut self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> bool {
        let Some(connected) = self.connections_mut().get_mut(&profile_id) else {
            return false;
        };
        let key = (
            database.to_string(),
            schema.map(str::to_string),
            table.to_string(),
        );
        connected.table_details.remove(&key);
        connected.dependents_cache.remove(&key);
        let revision = self
            .table_details_revisions
            .entry((profile_id, key.0, key.1, key.2))
            .or_default();
        *revision += 1;
        true
    }

    /// Drops every cached table's details and dependents for one connection,
    /// fencing their older in-flight fetches. For the changes that name no
    /// table: a schema refresh, or DDL whose target tables are unknown.
    /// Returns `false` when the profile is not connected.
    pub fn clear_table_details(&mut self, profile_id: Uuid) -> bool {
        let Some(connected) = self.connections.get(&profile_id) else {
            return false;
        };
        let keys: Vec<(String, Option<String>, String)> = connected
            .table_details
            .keys()
            .chain(connected.dependents_cache.keys())
            .cloned()
            .collect();

        *self
            .table_details_clear_epochs
            .entry(profile_id)
            .or_default() += 1;
        for (database, schema, table) in keys {
            self.invalidate_table_details(profile_id, &database, schema.as_deref(), &table);
        }
        true
    }

    /// Prepares a fenced table-details fetch for the shared object tree.
    /// Unlike the legacy [`ConnectionManager::prepare_fetch_table_details`],
    /// the request is bound to the session and to the connection resolved
    /// through the generic routing rules: it fails with
    /// [`TableDetailsPrepareError::PendingDatabaseConnection`] instead of
    /// falling back to the primary connection for an unprepared per-database
    /// target.
    ///
    /// Once the fetch completes, the UI consumer validates and writes details
    /// and dependents in ONE synchronous update through
    /// [`ConnectionManager::apply_fetched_table_details`]. The legacy
    /// preparation path and its signatures stay untouched for existing
    /// callers.
    pub fn prepare_fetch_table_details_fenced(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FencedTableDetailsParams, TableDetailsPrepareError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or(TableDetailsPrepareError::ProfileDisconnected)?;

        let cache_key = (
            database.to_string(),
            schema.map(String::from),
            table.to_string(),
        );
        if let Some(details) = connected.table_details.get(&cache_key)
            && (details.columns.is_some() || details.sample_fields.is_some())
        {
            return Err(TableDetailsPrepareError::AlreadyCached);
        }

        self.fenced_table_details_params(profile_id, database, schema, table)
    }

    fn fenced_table_details_params(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FencedTableDetailsParams, TableDetailsPrepareError> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or(TableDetailsPrepareError::ProfileDisconnected)?;

        let connection = connected
            .resolve_connection_for_execution(Some(database))
            .map_err(
                |ConnectionResolutionError::PendingDatabaseConnection { database }| {
                    TableDetailsPrepareError::PendingDatabaseConnection { database }
                },
            )?;

        Ok(FencedTableDetailsParams {
            session: FetchSession {
                profile_id,
                connection,
                generation: self.current_session_generation(profile_id),
                invalidation_revision: self.current_invalidation_revision(profile_id),
                slot_revision: self.current_slot_revision(profile_id, database),
                table_details_revision: Some(
                    self.current_table_details_revision(profile_id, database, schema, table),
                ),
            },
            database: database.to_string(),
            schema: schema.map(String::from),
            table: table.to_string(),
        })
    }

    /// The fence a table-details fetch captures: the table's own revision plus
    /// the profile-wide clear count. Both only grow, so any invalidation of the
    /// table or clear of the profile's details changes the sum, including for a
    /// table that had no cache entry and so no revision of its own.
    fn current_table_details_revision(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> u64 {
        table_details_revision_of(
            &self.table_details_revisions,
            &self.table_details_clear_epochs,
            profile_id,
            database,
            schema,
            table,
        )
    }

    /// Why a table-details fetch prepared with `session` can no longer be
    /// trusted, or `None` while it is current. Prepare and apply resolve the
    /// target the same way, so a result and an error answer are fenced alike.
    fn table_details_fetch_staleness(
        &self,
        session: &FetchSession,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Option<StaleFetchReason> {
        let profile_id = session.profile_id;
        let Some(connected) = self.connections.get(&profile_id) else {
            return Some(StaleFetchReason::ProfileDisconnected);
        };
        // After a slot removal or replacement the result must not fall back
        // unsafely; the slot revision also fences same-connection
        // remove/reinstall cycles for this target (per-database ABA).
        let target_matches = match connected.resolve_connection_for_execution(Some(database)) {
            Ok(current) => Arc::ptr_eq(&session.connection, &current),
            Err(ConnectionResolutionError::PendingDatabaseConnection { .. }) => false,
        };
        if self.current_session_generation(profile_id) != session.generation
            || !target_matches
            || self.current_slot_revision(profile_id, database) != session.slot_revision
        {
            return Some(StaleFetchReason::ConnectionReplaced);
        }
        if self.current_invalidation_revision(profile_id) != session.invalidation_revision {
            return Some(StaleFetchReason::RequestInvalidated);
        }
        if self.current_table_details_revision(profile_id, database, schema, table)
            != session.table_details_revision.unwrap_or(0)
        {
            return Some(StaleFetchReason::RequestInvalidated);
        }
        None
    }

    /// Whether a failed fenced fetch answered for the session, connection and
    /// table cache that are current now. A stale failure says nothing about
    /// them and must not release a write.
    pub fn is_table_details_failure_current(&self, failure: &FencedTableDetailsFailure) -> bool {
        self.table_details_fetch_staleness(
            &failure.session,
            &failure.database,
            failure.schema.as_deref(),
            &failure.table,
        )
        .is_none()
    }

    /// Applies fetched table details and their dependents in a single
    /// synchronous update, rejecting results whose session was replaced or
    /// invalidated while the fetch was in flight. A rejected result never
    /// touches the cache.
    pub fn apply_fetched_table_details(
        &mut self,
        fetched: FetchedTableDetails,
    ) -> ApplyFetchOutcome {
        if let Some(reason) = self.table_details_fetch_staleness(
            &fetched.session,
            &fetched.database,
            fetched.schema.as_deref(),
            &fetched.table,
        ) {
            return ApplyFetchOutcome::Rejected(reason);
        }
        let Some(connected) = self.connections_mut().get_mut(&fetched.session.profile_id) else {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ProfileDisconnected);
        };

        let FetchedTableDetails {
            session: _,
            database,
            schema,
            table,
            details,
            dependents,
        } = fetched;
        connected.cache_set(OwnedCacheEntry::TableDetails {
            database: database.clone(),
            schema: schema.clone(),
            table: table.clone(),
            details,
        });
        // A failed dependents read is not an empty list: the cached ones stay.
        if let Some(dependents) = dependents {
            connected.populate_dependents(database, schema, table, dependents);
        }
        ApplyFetchOutcome::Applied
    }

    /// Captures the exact database slot and session for a view refresh.
    pub fn prepare_refresh_views(
        &mut self,
        profile_id: Uuid,
        database: &str,
        schema: &str,
    ) -> Result<RefreshViewsParams, String> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or("Profile not connected")?;
        let connection = connected
            .resolve_connection_for_execution(Some(database))
            .map_err(|error| format!("{error:?}"))?;
        let revision = self
            .view_refresh_revisions
            .entry((profile_id, database.to_string(), schema.to_string()))
            .and_modify(|revision| *revision = revision.wrapping_add(1))
            .or_insert(1);
        Ok(RefreshViewsParams {
            revision: *revision,
            session: FetchSession {
                profile_id,
                connection,
                generation: self.current_session_generation(profile_id),
                invalidation_revision: self.current_invalidation_revision(profile_id),
                slot_revision: self.current_slot_revision(profile_id, database),
                table_details_revision: None,
            },
            database: database.to_string(),
            schema: schema.to_string(),
        })
    }

    fn refresh_views_stale_reason(&self, request: &RefreshViewsParams) -> Option<StaleFetchReason> {
        let profile_id = request.session.profile_id;
        let connected = self.connections.get(&profile_id)?;
        let target_matches = connected
            .resolve_connection_for_execution(Some(&request.database))
            .is_ok_and(|current| Arc::ptr_eq(&current, &request.session.connection));
        if self.session_generations.get(&profile_id).copied() != Some(request.session.generation)
            || !target_matches
            || self.current_slot_revision(profile_id, &request.database)
                != request.session.slot_revision
        {
            return Some(StaleFetchReason::ConnectionReplaced);
        }
        if self.current_invalidation_revision(profile_id) != request.session.invalidation_revision
            || self
                .view_refresh_revisions
                .get(&(profile_id, request.database.clone(), request.schema.clone()))
                .copied()
                != Some(request.revision)
        {
            return Some(StaleFetchReason::RequestInvalidated);
        }
        None
    }

    pub fn refresh_views_request_is_current(&self, request: &RefreshViewsParams) -> bool {
        self.connections.contains_key(&request.session.profile_id)
            && self.refresh_views_stale_reason(request).is_none()
    }

    pub fn apply_refreshed_views(&mut self, fetched: RefreshedViews) -> ApplyFetchOutcome {
        let request = RefreshViewsParams {
            session: fetched.session.clone(),
            revision: fetched.revision,
            database: fetched.database.clone(),
            schema: fetched.schema.clone(),
        };
        if !self.connections.contains_key(&request.session.profile_id) {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ProfileDisconnected);
        }
        if let Some(reason) = self.refresh_views_stale_reason(&request) {
            return ApplyFetchOutcome::Rejected(reason);
        }
        // The `contains_key` guard above already proved the profile is still
        // connected and nothing removes entries in between, so this lookup
        // cannot fail; degrade to the same rejection instead of panicking if
        // that invariant is ever broken.
        let Some(connected) = self.connections_mut().get_mut(&request.session.profile_id) else {
            return ApplyFetchOutcome::Rejected(StaleFetchReason::ProfileDisconnected);
        };
        if let Some(db_schema) = connected.database_schemas.get_mut(&fetched.database) {
            db_schema.views = fetched.views;
        } else {
            let snapshot =
                if let Some(slot) = connected.database_connections.get_mut(&fetched.database) {
                    slot.schema.as_mut()
                } else {
                    connected.schema.as_mut()
                };
            if let Some(snapshot) = snapshot
                && let DataStructure::Relational(relational) = &mut snapshot.structure
            {
                if let Some(schema) = relational
                    .schemas
                    .iter_mut()
                    .find(|schema| schema.name == fetched.schema)
                {
                    schema.views = fetched.views;
                } else {
                    relational.views = fetched.views;
                }
            }
        }
        ApplyFetchOutcome::Applied
    }

    /// Prepares a per-database connection for a missing target database
    /// without any switch semantics, guarded so the asynchronously opened
    /// connection can be installed only into the session it was prepared
    /// for. Reuses the existing
    /// [`ConnectionManager::prepare_database_connection`] rules.
    pub fn prepare_database_connection_guarded(
        &self,
        profile_id: Uuid,
        database: &str,
        secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
    ) -> Result<GuardedDatabaseConnectionInstall, String> {
        let connected = self
            .connections
            .get(&profile_id)
            .ok_or_else(|| "Profile not connected".to_string())?;
        let guard = FetchSession {
            profile_id,
            connection: connected.connection.clone(),
            generation: self.current_session_generation(profile_id),
            invalidation_revision: self.current_invalidation_revision(profile_id),
            slot_revision: self.current_slot_revision(profile_id, database),
            table_details_revision: None,
        };
        let install = self.prepare_database_connection(profile_id, database, secret_store)?;

        Ok(GuardedDatabaseConnectionInstall { install, guard })
    }

    /// Installs an asynchronously prepared per-database connection,
    /// rejecting the result when the session was replaced, the request was
    /// invalidated, or a slot for the target database appeared meanwhile. A
    /// successful install never mutates the active connection, the active
    /// database, or the session generation.
    pub fn apply_guarded_database_connection(
        &mut self,
        installed: GuardedInstalledDatabaseConnection,
    ) -> InstallDatabaseConnectionOutcome {
        let GuardedInstalledDatabaseConnection {
            guard,
            database,
            connection,
            schema,
        } = installed;
        let profile_id = guard.profile_id;
        self.bump_catalog_generation();
        let Some(connected) = self.connections.get_mut(&profile_id) else {
            return InstallDatabaseConnectionOutcome::Rejected(
                StaleInstallReason::ProfileDisconnected,
            );
        };
        // Direct field reads: the shared helpers borrow all of `self`, which
        // would conflict with the `connections` entry borrow above.
        if self.session_generations.get(&profile_id).copied() != Some(guard.generation)
            || !Arc::ptr_eq(&guard.connection, &connected.connection)
        {
            return InstallDatabaseConnectionOutcome::Rejected(
                StaleInstallReason::ConnectionReplaced,
            );
        }
        if self
            .invalidation_revisions
            .get(&profile_id)
            .copied()
            .unwrap_or(0)
            != guard.invalidation_revision
        {
            return InstallDatabaseConnectionOutcome::Rejected(
                StaleInstallReason::RequestInvalidated,
            );
        }
        // A slot revision change since preparation covers the add/remove
        // cycle that a bare presence check cannot see; the presence check
        // remains as the explicit newer-slot guard.
        let slot_revision = self
            .slot_revisions
            .get(&(profile_id, database.clone()))
            .copied()
            .unwrap_or(0);
        if slot_revision != guard.slot_revision
            || connected.database_connections.contains_key(&database)
        {
            return InstallDatabaseConnectionOutcome::Rejected(
                StaleInstallReason::TargetSlotReplaced,
            );
        }

        // Route through the shared insertion path so the installation bumps
        // the target's slot revision like any other slot mutation.
        self.add_database_connection(profile_id, database, connection, schema);
        InstallDatabaseConnectionOutcome::Installed
    }

    // --- Shutdown ---

    pub fn close_all_connections(
        &mut self,
        shutdown: &ShutdownCoordinator,
    ) -> Vec<ConnectionTeardownHandle> {
        if !shutdown.advance_phase(
            ShutdownPhase::CancellingTasks,
            ShutdownPhase::ClosingConnections,
        ) {
            return Vec::new();
        }
        let count = self.connections.len();
        let connections = std::mem::take(&mut self.connections);
        self.active_connection_id = None;
        self.session_passwords.clear();
        self.database_lists.clear();
        self.session_generations.clear();
        self.invalidation_revisions.clear();
        self.slot_revisions.clear();
        self.view_refresh_revisions.clear();
        self.table_details_revisions.clear();
        self.table_details_clear_epochs.clear();
        info!(
            "Scheduling teardown for {} connections during shutdown",
            count
        );
        connections
            .into_values()
            .map(|connected| std::thread::spawn(move || teardown_connected(connected)))
            .collect()
    }
}

// --- Params/Result structs ---

pub struct ResolvedProxy {
    pub profile: ProxyProfile,
    pub secret: Option<SecretString>,
}

pub type CreateTunnelFn =
    fn(&ResolvedProxy, &str, u16) -> Result<(Box<dyn Any + Send + Sync>, u16), String>;

pub struct ConnectProfileParams {
    pub profile: ConnectionProfile,
    pub driver: Arc<dyn DbDriver>,
    pub secret_store: Option<Arc<RwLock<Box<dyn SecretStore>>>>,
    pub ssh_secret: Option<SecretString>,
    pub proxy: Option<ResolvedProxy>,
    /// Password the user supplied for this connect, consulted before the
    /// keyring. Set when the profile does not save its password.
    pub password_override: Option<SecretString>,
}

pub struct HookExecutionContext {
    pub hooks: ConnectionHooks,
    pub context: HookContext,
}

impl ConnectProfileParams {
    pub fn prepare_hooks(&self, hooks: ConnectionHooks) -> HookExecutionContext {
        HookExecutionContext {
            hooks,
            context: HookContext::from_profile(&self.profile),
        }
    }

    /// Execute the connection, optionally through a proxy tunnel.
    pub fn execute(
        self,
        create_tunnel: Option<CreateTunnelFn>,
    ) -> Result<ConnectProfileResult, String> {
        info!("Connecting to {}", self.profile.name);

        if self.proxy.is_some() && self.profile.config.has_ssh_tunnel() {
            return Err(
                "Cannot use proxy and SSH tunnel simultaneously on the same connection".into(),
            );
        }

        let password = self.get_password()?;

        let mut profile = self.profile;
        let mut proxy_tunnel: Option<Box<dyn Any + Send + Sync>> = None;

        if let (Some(resolved), Some(tunnel_fn)) = (&self.proxy, create_tunnel)
            && let Some((host, port)) = profile.config.host_port()
        {
            let should_bypass = resolved
                .profile
                .no_proxy
                .as_deref()
                .is_some_and(|patterns| {
                    crate::connection::proxy::host_matches_no_proxy(host, patterns)
                });

            if should_bypass {
                info!("Bypassing proxy for '{}' (no_proxy match)", profile.name);
            } else {
                info!("Using proxy for connection '{}'", profile.name);

                let (tunnel, local_port) = tunnel_fn(resolved, host, port)?;
                self.driver.redirect_to_tunnel(&mut profile, local_port);
                proxy_tunnel = Some(tunnel);
            }
        }

        let connection = self
            .driver
            .connect_with_secrets(&profile, password.as_ref(), self.ssh_secret.as_ref())
            .map_err(|e| e.to_string())?;

        let schema = match connection.schema() {
            Ok(s) => {
                info!(
                    "Fetched schema: {} databases, {} schemas",
                    s.databases().len(),
                    s.schemas().len()
                );
                Some(s)
            }
            Err(e) => {
                error!("Failed to fetch schema: {:?}", e);
                None
            }
        };

        let probe = connection.probe_write_privilege();

        Ok(ConnectProfileResult {
            profile,
            connection: connection.into(),
            schema,
            proxy_tunnel,
            probe,
        })
    }

    /// A keyring read failure fails the connect: handing the driver no
    /// password would surface as a misleading authentication error, or reach
    /// the database as another identity through a default credential chain.
    fn get_password(&self) -> Result<Option<SecretString>, String> {
        if self.driver.generated_password(&self.profile).is_some() {
            return Ok(None);
        }
        if let Some(password) = &self.password_override {
            return Ok(Some(password.clone()));
        }

        let Some(secret_store) = self.secret_store.as_ref() else {
            return Ok(None);
        };

        if !self.profile.save_password {
            return Ok(None);
        }

        let read = match secret_store.read() {
            Ok(store) => store.get(&self.profile.secret_ref()),
            Err(poison_err) => {
                log::warn!("Secret store RwLock poisoned during password retrieval, recovering...");
                poison_err.into_inner().get(&self.profile.secret_ref())
            }
        };

        crate::keyring_password_for_connect(&self.profile, self.driver.requires_password(), read)
    }
}

pub struct ConnectProfileResult {
    pub profile: ConnectionProfile,
    pub connection: Arc<dyn Connection>,
    pub schema: Option<SchemaSnapshot>,
    /// Type-erased proxy tunnel handle kept alive for RAII drop semantics.
    pub proxy_tunnel: Option<Box<dyn Any + Send + Sync>>,
    /// Result of `Connection::probe_write_privilege`, run right after connect.
    /// Callers pass this through to `apply_connect_profile`/`add_connection`
    /// so it can be composed with the resolved `MutationPolicy`.
    pub probe: WritePrivilege,
}

/// The value-ref field name carrying the connection password, matching the
/// pipeline's field convention in `pipeline::resolve`.
const PASSWORD_VALUE_REF: &str = "password";

/// Resolves the password for a reconnect that replaces a live connection in
/// place (a database or region switch).
///
/// The connect pipeline resolves a `password` value ref (literal, env,
/// dotenv or secret file) before the driver sees the profile, so a profile connected that way may
/// have no stored keyring password. Resolve those refs again here instead
/// of silently connecting without a password. Refs that need a provider or
/// auth context cannot be resolved on this path and fail explicitly rather
/// than falling back to the stored password, and so does a keyring read
/// failure: connecting without the password could reach the database as a
/// different identity through the default credential chain. `destination` names where the
/// reconnect goes (for example `database 'analytics'`), for the error
/// messages.
fn resolve_switch_password(
    driver: &dyn DbDriver,
    profile: &ConnectionProfile,
    destination: &str,
    session_password: Option<&SecretString>,
    secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
) -> Result<Option<SecretString>, String> {
    if driver.generated_password(profile).is_some() {
        return Ok(None);
    }
    match profile.value_refs.get(PASSWORD_VALUE_REF) {
        None => {
            if let Some(password) = session_password {
                return Ok(Some(password.clone()));
            }

            get_stored_password(profile, secret_store)
                .map_err(|error| format!("Failed to resolve password for {destination}: {error}"))
        }
        Some(ValueRef::Literal { value }) => Ok(Some(SecretString::from(value.clone()))),
        Some(ValueRef::Env { key }) => CompositeValueResolver::resolve_env_ref(key)
            .map(|value| Some(SecretString::from(value)))
            .map_err(|error| format!("Failed to resolve password for {destination}: {error}")),
        Some(ValueRef::Dotenv { path, key }) => {
            CompositeValueResolver::resolve_dotenv_ref(path, key)
                .map(|value| Some(SecretString::from(value)))
                .map_err(|error| format!("Failed to resolve password for {destination}: {error}"))
        }
        Some(ValueRef::File { path, json_key }) => {
            CompositeValueResolver::resolve_file_ref(path, json_key.as_deref())
                .map(|value| Some(SecretString::from(value)))
                .map_err(|error| format!("Failed to resolve password for {destination}: {error}"))
        }
        Some(_) => Err(format!(
            "Password for profile '{}' comes from a provider or auth reference, which \
             cannot be resolved while switching to {destination}.",
            profile.name
        )),
    }
}

/// The password stored in the keyring for `profile`, if it saves one. A keyring
/// read failure is an error, not an absence: a switch that cannot prove who it
/// reconnects as must fail instead of handing the driver an empty password and
/// letting the default credential chain answer.
fn get_stored_password(
    profile: &ConnectionProfile,
    secret_store: &Arc<RwLock<Box<dyn SecretStore>>>,
) -> Result<Option<SecretString>, String> {
    if !profile.save_password {
        return Ok(None);
    }

    let store = match secret_store.read() {
        Ok(guard) => guard,
        Err(poison_err) => {
            log::warn!("Secret store RwLock poisoned during password retrieval, recovering...");
            poison_err.into_inner()
        }
    };

    match store.get(&profile.secret_ref()) {
        Ok(pwd) => Ok(pwd),
        Err(e) => {
            error!("Failed to get password: {:?}", e);
            Err(e.to_string())
        }
    }
}

pub struct SwitchDatabaseParams {
    pub profile_id: Uuid,
    pub database: String,
    pub new_profile: ConnectionProfile,
    pub original_profile: ConnectionProfile,
    pub driver: Arc<dyn DbDriver>,
    pub secret_store: Arc<RwLock<Box<dyn SecretStore>>>,
    /// Password supplied when the profile connected, preferred over the keyring.
    pub session_password: Option<SecretString>,
}

impl SwitchDatabaseParams {
    pub fn execute(self) -> Result<SwitchDatabaseResult, String> {
        info!("Switching to database: {}", self.database);

        let password = resolve_switch_password(
            self.driver.as_ref(),
            &self.original_profile,
            &format!("database '{}'", self.database),
            self.session_password.as_ref(),
            &self.secret_store,
        )?;

        let connection = self
            .driver
            .connect_with_password(&self.new_profile, password.as_ref())
            .map_err(|e| format!("Failed to connect to {}: {:?}", self.database, e))?;

        let schema = match connection.schema() {
            Ok(s) => {
                info!(
                    "Switched to {}: {} schemas, {} tables",
                    self.database,
                    s.schemas().len(),
                    s.schemas().iter().map(|s| s.tables.len()).sum::<usize>()
                );
                Some(s)
            }
            Err(e) => {
                error!("Failed to fetch schema for {}: {:?}", self.database, e);
                None
            }
        };

        Ok(SwitchDatabaseResult {
            profile_id: self.profile_id,
            original_profile: self.original_profile,
            connection: connection.into(),
            schema,
        })
    }
}

pub struct SwitchDatabaseResult {
    pub profile_id: Uuid,
    pub original_profile: ConnectionProfile,
    pub connection: Arc<dyn Connection>,
    pub schema: Option<SchemaSnapshot>,
}

/// A prepared region switch: the driver has already rewritten the config, so
/// `execute` only has to reconnect and the caller applies the result with
/// `ConnectionManager::apply_switch_region`.
pub struct SwitchRegionParams {
    pub profile_id: Uuid,
    pub region: String,
    pub new_profile: ConnectionProfile,
    pub original_profile: ConnectionProfile,
    pub driver: Arc<dyn DbDriver>,
    pub secret_store: Arc<RwLock<Box<dyn SecretStore>>>,
    /// Password supplied when the profile connected, preferred over the keyring.
    pub session_password: Option<SecretString>,
    /// The profile's session generation at prepare time. `apply_switch_region`
    /// refuses to install the result when the generation no longer matches.
    pub session_generation: u64,
}

impl SwitchRegionParams {
    pub fn execute(self) -> Result<SwitchRegionResult, String> {
        info!("Switching to region: {}", self.region);

        let password = resolve_switch_password(
            self.driver.as_ref(),
            &self.original_profile,
            &format!("region '{}'", self.region),
            self.session_password.as_ref(),
            &self.secret_store,
        )?;

        let connection = self
            .driver
            .connect_with_password(&self.new_profile, password.as_ref())
            .map_err(|e| format!("Failed to connect to region '{}': {:?}", self.region, e))?;

        let schema = match connection.schema() {
            Ok(s) => {
                info!(
                    "Switched to region {}: {} schemas, {} tables",
                    self.region,
                    s.schemas().len(),
                    s.schemas().iter().map(|s| s.tables.len()).sum::<usize>()
                );
                Some(s)
            }
            Err(e) => {
                error!("Failed to fetch schema for region {}: {:?}", self.region, e);
                None
            }
        };

        Ok(SwitchRegionResult {
            profile_id: self.profile_id,
            original_profile: self.original_profile,
            connection: connection.into(),
            schema,
            session_generation: self.session_generation,
        })
    }
}

pub struct SwitchRegionResult {
    pub profile_id: Uuid,
    pub original_profile: ConnectionProfile,
    pub connection: Arc<dyn Connection>,
    pub schema: Option<SchemaSnapshot>,
    /// The session generation the switch was prepared against, for
    /// `ConnectionManager::apply_switch_region` to fence on.
    pub session_generation: u64,
}

pub struct FetchDatabaseSchemaParams {
    pub profile_id: Uuid,
    pub database: String,
    pub connection: Arc<dyn Connection>,
}

impl FetchDatabaseSchemaParams {
    pub fn execute(self) -> Result<FetchDatabaseSchemaResult, String> {
        let schema = self
            .connection
            .schema_for_database(&self.database)
            .map_err(|e| e.to_string())?;

        Ok(FetchDatabaseSchemaResult {
            profile_id: self.profile_id,
            database: self.database,
            schema,
        })
    }
}

pub struct FetchDatabaseSchemaResult {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: DbSchemaInfo,
}

#[allow(dead_code)]
pub struct FetchTableDetailsParams {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub table: String,
    pub connection: Arc<dyn Connection>,
}

#[allow(dead_code)]
impl FetchTableDetailsParams {
    /// Errors keep the typed [`DbError`] so callers can distinguish a genuine
    /// "object does not exist" (`DbError::ObjectNotFound`) from a real fetch
    /// failure instead of collapsing both into a string.
    pub fn execute(self) -> Result<FetchTableDetailsResult, DbError> {
        let details =
            self.connection
                .table_details(&self.database, self.schema.as_deref(), &self.table)?;

        let dependents = self
            .connection
            .fetch_dependents(&self.database, self.schema.as_deref(), &self.table)
            .unwrap_or_default();

        Ok(FetchTableDetailsResult {
            profile_id: self.profile_id,
            database: self.database,
            schema: self.schema,
            table: self.table,
            details,
            dependents,
        })
    }
}

#[allow(dead_code)]
pub struct FetchTableDetailsResult {
    pub profile_id: Uuid,
    pub database: String,
    /// The schema the details were fetched for — part of the cache key.
    pub schema: Option<String>,
    pub table: String,
    pub details: TableInfo,
    /// Dependent objects fetched alongside the table details (views, FK children, triggers).
    /// Empty when the driver does not support dependent introspection.
    pub dependents: Vec<RelationRef>,
}

pub struct FetchCollectionChildrenParams {
    pub profile_id: Uuid,
    pub database: String,
    pub collection: String,
    pub request: CollectionChildrenRequest,
    pub connection: Arc<dyn Connection>,
}

impl FetchCollectionChildrenParams {
    pub fn execute(self) -> Result<FetchCollectionChildrenResult, String> {
        let page = self
            .connection
            .collection_children(&self.request)
            .map_err(|e| e.to_string())?;

        Ok(FetchCollectionChildrenResult {
            profile_id: self.profile_id,
            database: self.database,
            collection: self.collection,
            page,
        })
    }
}

pub struct FetchCollectionChildrenResult {
    pub profile_id: Uuid,
    pub database: String,
    pub collection: String,
    pub page: CollectionChildrenPage,
}

pub struct FetchSchemaTypesParams {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub connection: Arc<dyn Connection>,
}

impl FetchSchemaTypesParams {
    pub fn execute(self) -> Result<FetchSchemaTypesResult, String> {
        let types = self
            .connection
            .schema_types(&self.database, self.schema.as_deref())
            .map_err(|e| e.to_string())?;

        Ok(FetchSchemaTypesResult {
            profile_id: self.profile_id,
            database: self.database,
            schema: self.schema,
            types,
        })
    }
}

pub struct FetchSchemaTypesResult {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub types: Vec<CustomTypeInfo>,
}

pub struct FetchSchemaColumnsParams {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub connection: Arc<dyn Connection>,
}

impl FetchSchemaColumnsParams {
    pub fn execute(self) -> Result<FetchSchemaColumnsResult, String> {
        let columns = self
            .connection
            .schema_columns(&self.database, self.schema.as_deref())
            .map_err(|e| e.to_string())?;

        Ok(FetchSchemaColumnsResult {
            profile_id: self.profile_id,
            database: self.database,
            schema: self.schema,
            columns,
        })
    }
}

pub struct FetchSchemaColumnsResult {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub columns: Vec<SchemaColumnInfo>,
}

pub struct FetchSchemaIndexesParams {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub connection: Arc<dyn Connection>,
}

impl FetchSchemaIndexesParams {
    pub fn execute(self) -> Result<FetchSchemaIndexesResult, String> {
        let indexes = self
            .connection
            .schema_indexes(&self.database, self.schema.as_deref())
            .map_err(|e| e.to_string())?;

        Ok(FetchSchemaIndexesResult {
            profile_id: self.profile_id,
            database: self.database,
            schema: self.schema,
            indexes,
        })
    }
}

pub struct FetchSchemaIndexesResult {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub indexes: Vec<SchemaIndexInfo>,
}

pub struct FetchSchemaForeignKeysParams {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub connection: Arc<dyn Connection>,
}

impl FetchSchemaForeignKeysParams {
    pub fn execute(self) -> Result<FetchSchemaForeignKeysResult, String> {
        let foreign_keys = self
            .connection
            .schema_foreign_keys(&self.database, self.schema.as_deref())
            .map_err(|e| e.to_string())?;

        Ok(FetchSchemaForeignKeysResult {
            profile_id: self.profile_id,
            database: self.database,
            schema: self.schema,
            foreign_keys,
        })
    }
}

pub struct FetchSchemaForeignKeysResult {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub foreign_keys: Vec<SchemaForeignKeyInfo>,
}

pub struct FetchSchemaRoutinesParams {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub connection: Arc<dyn Connection>,
}

impl FetchSchemaRoutinesParams {
    pub fn execute(self) -> Result<FetchSchemaRoutinesResult, String> {
        let routines = self
            .connection
            .schema_routines(&self.database, self.schema.as_deref())
            .map_err(|e| e.to_string())?;

        Ok(FetchSchemaRoutinesResult {
            profile_id: self.profile_id,
            database: self.database,
            schema: self.schema,
            routines,
        })
    }
}

pub struct FetchSchemaRoutinesResult {
    pub profile_id: Uuid,
    pub database: String,
    pub schema: Option<String>,
    pub routines: Vec<RoutineInfo>,
}

/// Why a session-fenced fetch result was rejected at apply time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleFetchReason {
    /// The profile is no longer connected.
    ProfileDisconnected,
    /// The connection captured when the request was prepared was replaced by
    /// a reconnect or a per-database connection swap.
    ConnectionReplaced,
    /// The profile's cached hierarchy data was invalidated while the fetch
    /// was in flight.
    RequestInvalidated,
}

/// Outcome of applying a session-fenced fetch result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyFetchOutcome {
    /// The result matched the current session and was written to the cache.
    Applied,
    /// The result was stale; the cache was left untouched.
    Rejected(StaleFetchReason),
}

/// Session identity captured when a fenced fetch is prepared and rechecked
/// when its result is applied.
///
/// Connection identity fences results that outlived a reconnect or a
/// per-database connection swap; the invalidation revision fences results
/// that outlived a cache invalidation within one session.
/// Opaque authority for a database refresh while its target slot is held out
/// of the manager. Captured only after invalidation and slot take.
#[derive(Clone)]
pub struct DatabaseRefreshGuard {
    profile_id: Uuid,
    database: String,
    generation: u64,
    primary_connection: Arc<dyn Connection>,
    slot_revision: u64,
}

#[derive(Clone)]
pub struct RefreshViewsParams {
    session: FetchSession,
    revision: u64,
    database: String,
    schema: String,
}

pub struct RefreshedViews {
    session: FetchSession,
    revision: u64,
    database: String,
    schema: String,
    views: Vec<ViewInfo>,
}

impl RefreshViewsParams {
    pub fn execute(self) -> Result<RefreshedViews, DbError> {
        let snapshot = self.session.connection.schema()?;
        let views = snapshot
            .schemas()
            .iter()
            .find(|schema| schema.name == self.schema)
            .map(|schema| schema.views.clone())
            .unwrap_or_else(|| snapshot.views().to_vec());
        Ok(RefreshedViews {
            session: self.session,
            revision: self.revision,
            database: self.database,
            schema: self.schema,
            views,
        })
    }
}

fn table_details_revision_of(
    revisions: &HashMap<(Uuid, String, Option<String>, String), u64>,
    clear_epochs: &HashMap<Uuid, u64>,
    profile_id: Uuid,
    database: &str,
    schema: Option<&str>,
    table: &str,
) -> u64 {
    let own = revisions
        .get(&(
            profile_id,
            database.to_string(),
            schema.map(str::to_string),
            table.to_string(),
        ))
        .copied()
        .unwrap_or(0);
    own + clear_epochs.get(&profile_id).copied().unwrap_or(0)
}

#[derive(Clone)]
pub struct FetchSession {
    profile_id: Uuid,
    connection: Arc<dyn Connection>,
    /// Monotonic generation of the session the request was prepared in.
    /// Unlike pointer identity it never repeats, fencing old results when a
    /// caller reconnects with the same connection object.
    generation: u64,
    invalidation_revision: u64,
    /// Slot revision of the request's target database at prepare time.
    /// Validated at apply time so a remove/reinstall of the same connection
    /// (per-database ABA) rejects the result. Slot-unbound requests (the
    /// primary-connection database list) capture zero and skip this check.
    slot_revision: u64,
    table_details_revision: Option<u64>,
}

/// Parameters for fetching the server's database list through the primary
/// connection, prepared with session identity for fenced application.
pub struct FetchDatabaseListParams {
    session: FetchSession,
}

/// A database list fetched for a captured session, awaiting fenced
/// application through `ConnectionManager::apply_fetch_database_list`.
pub struct FetchedDatabaseList {
    session: FetchSession,
    pub databases: Vec<DatabaseInfo>,
}

impl FetchDatabaseListParams {
    pub fn execute(self) -> Result<FetchedDatabaseList, DbError> {
        let databases = self.session.connection.list_databases()?;
        Ok(FetchedDatabaseList {
            session: self.session,
            databases,
        })
    }
}

/// Parameters for fetching one database's schema without a schema-loading
/// strategy gate, prepared with session identity for fenced application. The
/// captured target is immutable: results are applied to the database they
/// were prepared for.
pub struct FetchExplicitDatabaseSchemaParams {
    session: FetchSession,
    database: String,
}

/// A database schema fetched for a captured session, awaiting fenced
/// application through
/// `ConnectionManager::apply_fetch_explicit_database_schema`.
pub struct FetchedExplicitDatabaseSchema {
    session: FetchSession,
    pub profile_id: Uuid,
    database: String,
    pub schema: DbSchemaInfo,
}

impl FetchedExplicitDatabaseSchema {
    /// The database this result was prepared for; application ignores any
    /// other key.
    pub fn database(&self) -> &str {
        &self.database
    }
}

impl FetchExplicitDatabaseSchemaParams {
    /// The database this request was prepared for.
    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn execute(self) -> Result<FetchedExplicitDatabaseSchema, DbError> {
        let FetchExplicitDatabaseSchemaParams { session, database } = self;
        let schema = session.connection.schema_for_database(&database)?;
        Ok(FetchedExplicitDatabaseSchema {
            profile_id: session.profile_id,
            database,
            schema,
            session,
        })
    }
}

/// Why a `prepare_fetch_*` call produced no fetch parameters.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PrepareFetchError {
    /// The requested data is already cached; there is nothing to fetch.
    #[error("Already cached")]
    AlreadyCached,
    /// The fetch cannot be prepared, for example because the profile is not
    /// connected or the loading strategy does not support it.
    #[error("{0}")]
    Failed(String),
}

/// Why preparing a fenced table-details fetch failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TableDetailsPrepareError {
    /// The profile is no longer connected.
    #[error("Profile not connected")]
    ProfileDisconnected,
    /// Details for the target table are already cached.
    #[error("Table details are already cached")]
    AlreadyCached,
    /// The target database has no prepared connection and the driver's
    /// strategy cannot relabel another connection's content. Prepare the
    /// missing per-database connection (see
    /// [`ConnectionManager::prepare_database_connection`]) and retry.
    #[error("No prepared connection for database '{database}'")]
    PendingDatabaseConnection { database: String },
}

/// Opaque capture of the session state needed to fetch and apply table
/// details safely. Unlike the legacy
/// [`ConnectionManager::prepare_fetch_table_details`], the request is bound
/// to the session and to the connection resolved through the generic routing
/// rules; the captured target is immutable and its provenance stays private,
/// so a caller cannot retarget the result before application.
pub struct FencedTableDetailsParams {
    session: FetchSession,
    database: String,
    schema: Option<String>,
    table: String,
}

impl FencedTableDetailsParams {
    /// The database this request was prepared for.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// The schema this request was prepared for, if any.
    pub fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    /// The table this request was prepared for.
    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn execute(self) -> Result<FetchedTableDetails, DbError> {
        self.execute_fenced().map_err(|failure| failure.error)
    }

    /// Like [`Self::execute`], but a failure keeps the fence it was prepared
    /// with, so the caller can tell a current answer from a stale one through
    /// [`ConnectionManager::is_table_details_failure_current`].
    pub fn execute_fenced(self) -> Result<FetchedTableDetails, FencedTableDetailsFailure> {
        let details = match self.session.connection.table_details(
            &self.database,
            self.schema.as_deref(),
            &self.table,
        ) {
            Ok(details) => details,
            Err(error) => {
                return Err(FencedTableDetailsFailure {
                    session: self.session,
                    database: self.database,
                    schema: self.schema,
                    table: self.table,
                    error,
                });
            }
        };
        let dependents = self
            .session
            .connection
            .fetch_dependents(&self.database, self.schema.as_deref(), &self.table)
            .ok();

        Ok(FetchedTableDetails {
            session: self.session,
            database: self.database,
            schema: self.schema,
            table: self.table,
            details,
            dependents,
        })
    }
}

/// A failed fenced table-details fetch with the fence it was prepared under.
pub struct FencedTableDetailsFailure {
    session: FetchSession,
    database: String,
    schema: Option<String>,
    table: String,
    pub error: DbError,
}

/// Table details and dependents fetched for a captured session, awaiting
/// fenced application through `ConnectionManager::apply_fetched_table_details`.
pub struct FetchedTableDetails {
    session: FetchSession,
    database: String,
    schema: Option<String>,
    table: String,
    pub details: TableInfo,
    /// `None` when the dependents read failed: they are not applied, so the
    /// cached ones are not replaced by an empty list.
    pub dependents: Option<Vec<RelationRef>>,
}

impl FetchedTableDetails {
    /// The profile this result was fetched for.
    pub fn profile_id(&self) -> Uuid {
        self.session.profile_id
    }

    /// The database this result was fetched for; application ignores any
    /// other key.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// The schema this result was fetched for, if any.
    pub fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    /// The table this result was fetched for.
    pub fn table(&self) -> &str {
        &self.table
    }
}

/// Guards an asynchronously prepared per-database connection so that its
/// installation cannot land in a replaced session, overwrite a newer slot,
/// or mutate the active browsing context. The wrapped installation
/// parameters stay private; callers can only execute and apply.
pub struct GuardedDatabaseConnectionInstall {
    install: SwitchDatabaseParams,
    guard: FetchSession,
}

impl GuardedDatabaseConnectionInstall {
    /// The profile this installation was prepared for.
    pub fn profile_id(&self) -> Uuid {
        self.install.profile_id
    }

    /// The target database this installation was prepared for.
    pub fn database(&self) -> &str {
        &self.install.database
    }

    pub fn execute(self) -> Result<GuardedInstalledDatabaseConnection, String> {
        let GuardedDatabaseConnectionInstall { install, guard } = self;
        let database = install.database.clone();
        let SwitchDatabaseResult {
            connection, schema, ..
        } = install.execute()?;

        Ok(GuardedInstalledDatabaseConnection {
            guard,
            database,
            connection,
            schema,
        })
    }
}

/// A per-database connection opened for a captured session, awaiting guarded
/// application through `ConnectionManager::apply_guarded_database_connection`.
pub struct GuardedInstalledDatabaseConnection {
    guard: FetchSession,
    database: String,
    connection: Arc<dyn Connection>,
    schema: Option<SchemaSnapshot>,
}

impl GuardedInstalledDatabaseConnection {
    /// The profile this installation was prepared for.
    pub fn profile_id(&self) -> Uuid {
        self.guard.profile_id
    }

    /// The target database this installation was prepared for.
    pub fn database(&self) -> &str {
        &self.database
    }
}

/// Outcome of applying a guarded per-database connection installation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallDatabaseConnectionOutcome {
    /// The slot was installed; the active connection, the active database and
    /// the session generation were left untouched.
    Installed,
    /// The installation was rejected; no slot or context was touched.
    Rejected(StaleInstallReason),
}

/// Why a guarded connection installation was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleInstallReason {
    /// The profile is no longer connected.
    ProfileDisconnected,
    /// The owning session was replaced by a reconnect after preparation.
    ConnectionReplaced,
    /// The profile's cached hierarchy data was invalidated while the
    /// connection was being opened.
    RequestInvalidated,
    /// A per-database connection for the target database was installed after
    /// this one was prepared; the newer slot was left untouched.
    TargetSlotReplaced,
}

#[cfg(test)]
mod tests {
    #[test]
    fn unsupported_cancel_before_teardown_logs_at_debug_only() {
        assert_eq!(super::teardown_cancel_log_level(&Ok(())), None);
        assert_eq!(
            super::teardown_cancel_log_level(&Err(DbError::NotSupported(
                "Query cancellation not supported".to_string()
            ))),
            Some(log::Level::Debug)
        );
        assert_eq!(
            super::teardown_cancel_log_level(&Err(DbError::query_failed("connection reset"))),
            Some(log::Level::Error)
        );
    }

    use super::*;
    use crate::values::ValueRef;
    use crate::{
        DbConfig, DbError, DbKind, DriverCapabilities, DriverMetadata, NoopSecretStore,
        QueryLanguage, RelationKind, TableStorageHint,
    };
    use secrecy::ExposeSecret;
    use std::sync::Mutex;

    struct TestConnection {
        kind: DbKind,
        strategy: SchemaLoadingStrategy,
        metadata: DriverMetadata,
    }

    impl TestConnection {
        fn new(kind: DbKind, strategy: SchemaLoadingStrategy) -> Self {
            Self {
                kind,
                strategy,
                metadata: DriverMetadata {
                    id: format!("test-{kind:?}").to_lowercase(),
                    display_name: format!("{kind:?}"),
                    description: "test".to_string(),
                    category: crate::DatabaseCategory::Relational,
                    transfer_family: crate::TransferFamily::Sql,
                    deployment_class: None,
                    query_language: QueryLanguage::Sql,
                    capabilities: DriverCapabilities::empty(),
                    default_port: None,
                    uri_scheme: "test".to_string(),
                    icon: crate::Icon::Database,
                    syntax: None,
                    query: None,
                    mutation: None,
                    ddl: None,
                    transactions: None,
                    limits: None,
                    ssl_modes: None,
                    ssl_cert_fields: None,
                    classification_override: None,
                    default_chunk_size: None,
                    supports_lock_timeout: false,
                    editor_profile: None,
                },
            }
        }
    }

    impl Connection for TestConnection {
        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            Err(DbError::NotSupported("test connection".to_string()))
        }

        fn cancel(&self, _handle: &crate::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }

        fn kind(&self) -> DbKind {
            self.kind
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.strategy
        }

        fn dialect(&self) -> &dyn crate::SqlDialect {
            &crate::DefaultSqlDialect
        }
    }

    fn make_connection(kind: DbKind, strategy: SchemaLoadingStrategy) -> Arc<dyn Connection> {
        Arc::new(TestConnection::new(kind, strategy))
    }

    fn relational_schema_with_current_database(database: &str) -> SchemaSnapshot {
        SchemaSnapshot::relational(crate::RelationalSchema {
            current_database: Some(database.to_string()),
            ..Default::default()
        })
    }

    fn connected_profile(
        profile: ConnectionProfile,
        primary: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
        database_connections: HashMap<String, DatabaseConnection>,
    ) -> ConnectedProfile {
        ConnectedProfile {
            profile,
            connection: primary,
            schema,
            mutation_policy: MutationPolicy::default(),
            read_only_reason: None,
            database_schemas: HashMap::new(),
            table_details: HashMap::new(),
            collection_children: HashMap::new(),
            schema_types: HashMap::new(),
            schema_columns: HashMap::new(),
            schema_indexes: HashMap::new(),
            schema_foreign_keys: HashMap::new(),
            schema_routines: HashMap::new(),
            dependents_cache: HashMap::new(),
            active_database: None,
            redis_key_cache: RedisKeyCache::default(),
            database_connections,
            proxy_tunnel: None,
        }
    }

    #[test]
    fn resolve_returns_primary_when_strategy_is_not_connection_per_database() {
        let profile = ConnectionProfile::new(
            "mysql",
            DbConfig::MySQL {
                use_uri: false,
                uri: None,
                host: "localhost".to_string(),
                port: 3306,
                user: "root".to_string(),
                database: Some("app".to_string()),
                ssl_mode: Some("prefer".to_string()),
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );
        let primary = make_connection(DbKind::MySQL, SchemaLoadingStrategy::LazyPerDatabase);
        let connected = connected_profile(profile, primary.clone(), None, HashMap::new());

        let resolved = connected
            .resolve_connection_for_execution(Some("analytics"))
            .expect("mysql strategy should return primary connection");

        assert!(Arc::ptr_eq(&resolved, &primary));
    }

    #[test]
    fn resolve_uses_primary_for_current_database_with_connection_per_database() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let primary = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let schema = relational_schema_with_current_database("main_db");

        let connected = connected_profile(profile, primary.clone(), Some(schema), HashMap::new());

        let resolved = connected
            .resolve_connection_for_execution(Some("main_db"))
            .expect("primary db should resolve to primary connection");

        assert!(Arc::ptr_eq(&resolved, &primary));
    }

    #[test]
    fn resolve_uses_database_connection_for_non_primary_database() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let primary = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let analytics = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );

        let mut db_connections = HashMap::new();
        db_connections.insert(
            "analytics".to_string(),
            DatabaseConnection {
                connection: analytics.clone(),
                schema: Some(relational_schema_with_current_database("analytics")),
            },
        );

        let schema = relational_schema_with_current_database("main_db");
        let connected = connected_profile(profile, primary, Some(schema), db_connections);

        let resolved = connected
            .resolve_connection_for_execution(Some("analytics"))
            .expect("database connection should be used when available");

        assert!(Arc::ptr_eq(&resolved, &analytics));
    }

    #[test]
    fn resolve_returns_error_when_database_connection_is_missing() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let primary = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let schema = relational_schema_with_current_database("main_db");
        let connected = connected_profile(profile, primary, Some(schema), HashMap::new());

        let error = match connected.resolve_connection_for_execution(Some("analytics")) {
            Ok(_) => panic!("expected missing database connection to return an error"),
            Err(error) => error,
        };

        assert_eq!(
            error,
            ConnectionResolutionError::PendingDatabaseConnection {
                database: "analytics".to_string(),
            }
        );
    }

    // --- resolve_proxy tests ---

    use crate::{ProxyAuth, ProxyKind, ProxyProfile};

    fn make_proxy(name: &str, enabled: bool) -> ProxyProfile {
        ProxyProfile {
            id: Uuid::new_v4(),
            name: name.to_string(),
            kind: ProxyKind::Http,
            host: "proxy.local".to_string(),
            port: 8080,
            auth: ProxyAuth::None,
            no_proxy: None,
            enabled,
            save_secret: false,
            ca_certificate_path: None,
        }
    }

    fn make_profile_with_proxy(proxy_id: Option<Uuid>) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("test", DbConfig::default_postgres());
        profile.proxy_profile_id = proxy_id;
        profile
    }

    #[test]
    fn resolve_proxy_none_when_no_proxy_id() {
        let profile = make_profile_with_proxy(None);
        let resolved = ConnectionManager::resolve_proxy(&profile, &[], None);
        assert!(resolved.is_none());
    }

    #[test]
    fn resolve_proxy_none_when_orphan_reference() {
        let profile = make_profile_with_proxy(Some(Uuid::new_v4()));
        let proxies = vec![make_proxy("unrelated", true)];
        let resolved = ConnectionManager::resolve_proxy(&profile, &proxies, None);
        assert!(resolved.is_none());
    }

    #[test]
    fn resolve_proxy_none_when_disabled() {
        let proxy = make_proxy("disabled", false);
        let profile = make_profile_with_proxy(Some(proxy.id));
        let resolved = ConnectionManager::resolve_proxy(&profile, &[proxy], None);
        assert!(resolved.is_none());
    }

    #[test]
    fn resolve_proxy_returns_profile_for_valid_proxy() {
        let proxy = make_proxy("corp", true);
        let proxy_id = proxy.id;
        let profile = make_profile_with_proxy(Some(proxy_id));
        let resolved = ConnectionManager::resolve_proxy(&profile, &[proxy], None);

        let resolved = resolved.expect("should resolve");
        assert_eq!(resolved.profile.id, proxy_id);
        assert_eq!(resolved.profile.host, "proxy.local");
        assert_eq!(resolved.profile.port, 8080);
        assert!(resolved.secret.is_none());
    }

    #[test]
    fn resolve_proxy_with_auth_and_secret() {
        let proxy = ProxyProfile {
            auth: ProxyAuth::Basic {
                username: "admin".to_string(),
            },
            ..make_proxy("auth-proxy", true)
        };
        let proxy_id = proxy.id;
        let profile = make_profile_with_proxy(Some(proxy_id));

        let resolved = ConnectionManager::resolve_proxy(
            &profile,
            &[proxy],
            Some(&SecretString::from("s3cret".to_string())),
        );

        let resolved = resolved.expect("should resolve");
        assert_eq!(resolved.profile.id, proxy_id);
        assert_eq!(
            resolved.secret.as_ref().map(|value| value.expose_secret()),
            Some("s3cret")
        );
    }

    #[test]
    fn resolve_proxy_passes_no_proxy_through() {
        let proxy = ProxyProfile {
            no_proxy: Some("localhost,10.0.0.0/8".to_string()),
            ..make_proxy("with-bypass", true)
        };
        let profile = make_profile_with_proxy(Some(proxy.id));

        let resolved = ConnectionManager::resolve_proxy(&profile, &[proxy], None);

        let resolved = resolved.expect("should resolve");
        assert_eq!(
            resolved.profile.no_proxy.as_deref(),
            Some("localhost,10.0.0.0/8")
        );
    }

    #[test]
    fn prepare_connect_profile_returns_external_driver_unavailable_error_for_missing_rpc_driver() {
        let manager = ConnectionManager::new(HashMap::new());

        let mut profile = ConnectionProfile::new("rpc profile", DbConfig::default_postgres());
        profile.set_driver_id("rpc:missing.sock".to_string());

        let error = match manager.prepare_connect_profile(
            profile.id,
            &[profile],
            &[],
            &[],
            &Arc::new(RwLock::new(
                Box::new(NoopSecretStore) as Box<dyn SecretStore>
            )),
            |_profile, _ssh_tunnels| None,
            None,
        ) {
            Ok(_) => panic!("expected missing rpc driver to return an error"),
            Err(error) => error,
        };

        assert_eq!(
            error,
            PrepareConnectError::ExternalDriverUnavailable {
                driver_id: "rpc:missing.sock".to_string(),
                socket_id: "missing.sock".to_string(),
            }
        );
    }

    #[test]
    fn prepare_connect_profile_keeps_generic_error_for_non_rpc_missing_driver() {
        let manager = ConnectionManager::new(HashMap::new());

        let profile = ConnectionProfile::new("sqlite", DbConfig::default_sqlite());

        let error = match manager.prepare_connect_profile(
            profile.id,
            &[profile],
            &[],
            &[],
            &Arc::new(RwLock::new(
                Box::new(NoopSecretStore) as Box<dyn SecretStore>
            )),
            |_profile, _ssh_tunnels| None,
            None,
        ) {
            Ok(_) => panic!("expected missing builtin driver to return an error"),
            Err(error) => error,
        };

        assert_eq!(
            error,
            PrepareConnectError::DriverNotRegistered {
                driver_id: "sqlite".to_string(),
            }
        );
    }

    // --- ConnectProfileParams::execute tests ---

    use crate::{
        DatabaseCategory, DriverFormDef, FormValues, Icon, SshAuthMethod, SshTunnelConfig,
    };
    use std::sync::LazyLock;

    static TEST_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef { tabs: vec![] });

    struct TestDriver {
        metadata: DriverMetadata,
        form: &'static DriverFormDef,
    }

    impl TestDriver {
        fn postgres() -> Arc<Self> {
            Arc::new(Self {
                metadata: DriverMetadata {
                    id: "test-pg".to_string(),
                    display_name: "TestPG".to_string(),
                    description: "test".to_string(),
                    category: DatabaseCategory::Relational,
                    transfer_family: crate::TransferFamily::Sql,
                    deployment_class: None,
                    query_language: QueryLanguage::Sql,
                    capabilities: DriverCapabilities::empty(),
                    default_port: Some(5432),
                    uri_scheme: "postgres".to_string(),
                    icon: Icon::Database,
                    syntax: None,
                    query: None,
                    mutation: None,
                    ddl: None,
                    transactions: None,
                    limits: None,
                    ssl_modes: None,
                    ssl_cert_fields: None,
                    classification_override: None,
                    default_chunk_size: None,
                    supports_lock_timeout: false,
                    editor_profile: None,
                },
                form: &TEST_FORM,
            })
        }
    }

    impl DbDriver for TestDriver {
        fn kind(&self) -> DbKind {
            DbKind::Postgres
        }

        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn form_definition(&self) -> &DriverFormDef {
            self.form
        }

        fn driver_key(&self) -> crate::DriverKey {
            "builtin:test-pg".to_string()
        }

        fn build_config(&self, _values: &FormValues) -> Result<DbConfig, DbError> {
            Ok(DbConfig::default_postgres())
        }

        fn extract_values(&self, _config: &DbConfig) -> FormValues {
            FormValues::new()
        }

        fn connect_with_secrets(
            &self,
            _profile: &ConnectionProfile,
            _password: Option<&SecretString>,
            _ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn Connection>, DbError> {
            Ok(Box::new(TestConnection::new(
                DbKind::Postgres,
                SchemaLoadingStrategy::LazyPerDatabase,
            )))
        }

        fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
            Ok(())
        }
    }

    #[test]
    fn execute_rejects_proxy_and_ssh_tunnel_together() {
        let profile = ConnectionProfile::new(
            "dual",
            DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "db.prod".to_string(),
                port: 5432,
                user: "root".to_string(),
                database: "app".to_string(),
                ssl_mode: Some("prefer".to_string()),
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: Some(SshTunnelConfig {
                    host: "bastion.local".to_string(),
                    port: 22,
                    user: "jump".to_string(),
                    auth_method: SshAuthMethod::Password,
                    ssh_config_host: None,
                }),
                ssh_tunnel_profile_id: None,
            },
        );

        let proxy = make_proxy("corp", true);
        let resolved = ResolvedProxy {
            profile: proxy,
            secret: None,
        };

        let params = ConnectProfileParams {
            profile,
            driver: TestDriver::postgres(),
            secret_store: None,
            ssh_secret: None,
            proxy: Some(resolved),
            password_override: None,
        };

        let result = params.execute(None);
        match result {
            Err(msg) => assert!(
                msg.contains("Cannot use proxy and SSH tunnel simultaneously"),
                "unexpected error: {msg}"
            ),
            Ok(_) => panic!("expected an error for proxy + SSH tunnel conflict"),
        }
    }

    #[test]
    fn execute_skips_proxy_when_no_proxy_matches_host() {
        let profile = ConnectionProfile::new(
            "pg",
            DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "db.local".to_string(),
                port: 5432,
                user: "root".to_string(),
                database: "app".to_string(),
                ssl_mode: Some("prefer".to_string()),
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );

        let proxy = ProxyProfile {
            no_proxy: Some("db.local".to_string()),
            ..make_proxy("corp", true)
        };
        let resolved = ResolvedProxy {
            profile: proxy,
            secret: None,
        };

        fn noop_tunnel(
            _resolved: &ResolvedProxy,
            _host: &str,
            _port: u16,
        ) -> Result<(Box<dyn std::any::Any + Send + Sync>, u16), String> {
            panic!("tunnel should not be created when no_proxy matches");
        }

        let params = ConnectProfileParams {
            profile,
            driver: TestDriver::postgres(),
            secret_store: None,
            ssh_secret: None,
            proxy: Some(resolved),
            password_override: None,
        };

        let result = params.execute(Some(noop_tunnel));
        assert!(
            result.is_ok(),
            "execute should succeed with no_proxy bypass"
        );
    }

    #[test]
    fn execute_skips_proxy_when_host_port_is_none() {
        let profile = ConnectionProfile::new(
            "lite",
            DbConfig::SQLite {
                path: std::path::PathBuf::from("/tmp/test.db"),
                connection_id: None,
            },
        );

        let proxy = make_proxy("corp", true);
        let resolved = ResolvedProxy {
            profile: proxy,
            secret: None,
        };

        fn noop_tunnel(
            _resolved: &ResolvedProxy,
            _host: &str,
            _port: u16,
        ) -> Result<(Box<dyn std::any::Any + Send + Sync>, u16), String> {
            panic!("tunnel should not be created for SQLite");
        }

        // SQLite driver that accepts the config
        struct SqliteTestDriver;
        impl DbDriver for SqliteTestDriver {
            fn kind(&self) -> DbKind {
                DbKind::SQLite
            }

            fn metadata(&self) -> &DriverMetadata {
                static META: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
                    id: "test-sqlite".to_string(),
                    display_name: "TestSQLite".to_string(),
                    description: "test".to_string(),
                    category: DatabaseCategory::Relational,
                    transfer_family: crate::TransferFamily::Sql,
                    deployment_class: None,
                    query_language: QueryLanguage::Sql,
                    capabilities: DriverCapabilities::empty(),
                    default_port: None,
                    uri_scheme: "sqlite".to_string(),
                    icon: Icon::Database,
                    syntax: None,
                    query: None,
                    mutation: None,
                    ddl: None,
                    transactions: None,
                    limits: None,
                    ssl_modes: None,
                    ssl_cert_fields: None,
                    classification_override: None,
                    default_chunk_size: None,
                    supports_lock_timeout: false,
                    editor_profile: None,
                });
                &META
            }

            fn form_definition(&self) -> &DriverFormDef {
                static FORM: LazyLock<DriverFormDef> =
                    LazyLock::new(|| DriverFormDef { tabs: vec![] });
                &FORM
            }

            fn driver_key(&self) -> crate::DriverKey {
                "builtin:test-sqlite".to_string()
            }

            fn build_config(&self, _values: &FormValues) -> Result<DbConfig, DbError> {
                Ok(DbConfig::SQLite {
                    path: std::path::PathBuf::from("/tmp/test.db"),
                    connection_id: None,
                })
            }

            fn extract_values(&self, _config: &DbConfig) -> FormValues {
                FormValues::new()
            }

            fn connect_with_secrets(
                &self,
                _profile: &ConnectionProfile,
                _password: Option<&SecretString>,
                _ssh_secret: Option<&SecretString>,
            ) -> Result<Box<dyn Connection>, DbError> {
                Ok(Box::new(TestConnection::new(
                    DbKind::SQLite,
                    SchemaLoadingStrategy::LazyPerDatabase,
                )))
            }

            fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
                Ok(())
            }
        }

        let params = ConnectProfileParams {
            profile,
            driver: Arc::new(SqliteTestDriver),
            secret_store: None,
            ssh_secret: None,
            proxy: Some(resolved),
            password_override: None,
        };

        let result = params.execute(Some(noop_tunnel));
        assert!(
            result.is_ok(),
            "execute should succeed for SQLite (no host_port), got: {:?}",
            result.err()
        );
    }

    #[test]
    fn connection_for_database_prefers_the_per_database_connection_over_the_primary() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let primary = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let reports = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );

        let mut db_connections = HashMap::new();
        db_connections.insert(
            "reports".to_string(),
            DatabaseConnection {
                connection: reports.clone(),
                schema: Some(relational_schema_with_current_database("reports")),
            },
        );

        let schema = relational_schema_with_current_database("main_db");
        let connected = connected_profile(profile, primary.clone(), Some(schema), db_connections);

        assert!(Arc::ptr_eq(
            &connected.connection_for_database("reports"),
            &reports
        ));
        assert!(Arc::ptr_eq(
            &connected.connection_for_database("main_db"),
            &primary
        ));
    }

    #[test]
    fn table_details_cache_keeps_same_named_tables_in_different_schemas_distinct() {
        use crate::ColumnInfo;

        fn table_with_column(schema: &str, column: &str) -> TableInfo {
            TableInfo {
                name: "users".to_string(),
                schema: Some(schema.to_string()),
                columns: Some(vec![ColumnInfo {
                    name: column.to_string(),
                    type_name: "text".to_string(),
                    nullable: true,
                    is_primary_key: false,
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

        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let connection = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let mut connected = connected_profile(profile, connection, None, HashMap::new());

        connected.cache_set(OwnedCacheEntry::TableDetails {
            database: "app".to_string(),
            schema: Some("public".to_string()),
            table: "users".to_string(),
            details: table_with_column("public", "email"),
        });
        connected.cache_set(OwnedCacheEntry::TableDetails {
            database: "app".to_string(),
            schema: Some("audit".to_string()),
            table: "users".to_string(),
            details: table_with_column("audit", "changed_at"),
        });

        let column_for = |schema: &str| -> String {
            let key = CacheKey::table_details("app", Some(schema), "users");
            match connected.cache_get(&key) {
                Some(CacheEntry::TableDetails(info)) => {
                    info.columns.as_ref().unwrap()[0].name.clone()
                }
                _ => panic!("expected cached table details for schema {schema}"),
            }
        };

        assert_eq!(column_for("public"), "email");
        assert_eq!(column_for("audit"), "changed_at");

        let unqualified = CacheKey::table_details("app", None::<String>, "users");
        assert!(
            connected.cache_get(&unqualified).is_none(),
            "schema-less key must not alias a schema-qualified entry"
        );
    }

    #[test]
    fn dependents_roundtrip_returns_stored_relations() {
        use crate::{RelationKind, RelationRef};

        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let connection = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let mut connected = connected_profile(profile, connection, None, HashMap::new());

        let deps = vec![
            RelationRef {
                kind: RelationKind::View,
                qualified_name: "public.user_summary".to_string(),
            },
            RelationRef {
                kind: RelationKind::ForeignKeyChild,
                qualified_name: "orders.user_id".to_string(),
            },
        ];

        connected.populate_dependents("mydb", Some("public".to_string()), "users", deps.clone());

        let retrieved = connected.dependents("mydb", Some("public"), "users");
        assert_eq!(retrieved, deps);
    }

    #[test]
    fn dependents_for_unknown_table_returns_empty() {
        use crate::{RelationKind, RelationRef};

        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let connection = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let mut connected = connected_profile(profile, connection, None, HashMap::new());

        connected.populate_dependents(
            "mydb",
            Some("public".to_string()),
            "users",
            vec![RelationRef {
                kind: RelationKind::Trigger,
                qualified_name: "public.audit_users".to_string(),
            }],
        );

        let retrieved = connected.dependents("mydb", Some("public"), "orders");
        assert!(
            retrieved.is_empty(),
            "expected empty for unknown table, got {:?}",
            retrieved
        );
    }

    #[test]
    fn connect_failure_is_kept_per_profile_until_a_successful_connect() {
        let mut manager = ConnectionManager::new(HashMap::new());
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let sibling = ConnectionProfile::new("other", DbConfig::default_postgres());

        manager.record_connect_failure(profile.id, "first failure");
        manager.record_connect_failure(profile.id, "timed out");
        manager.record_connect_failure(sibling.id, "refused");
        assert_eq!(manager.connect_failure(profile.id), Some("timed out"));

        manager.add_connection(
            profile.clone(),
            make_connection(DbKind::Postgres, SchemaLoadingStrategy::SingleDatabase),
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );
        assert_eq!(manager.connect_failure(profile.id), None);
        assert_eq!(manager.connect_failure(sibling.id), Some("refused"));

        manager.clear_connect_failure(sibling.id);
        assert_eq!(manager.connect_failure(sibling.id), None);
    }

    #[test]
    fn catalog_generation_advances_on_every_mutable_access_to_a_connection() {
        let mut manager = ConnectionManager::new(HashMap::new());
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let profile_id = profile.id;

        let mut last = manager.catalog_generation();
        let mut assert_advanced = |manager: &ConnectionManager, step: &str| {
            let current = manager.catalog_generation();
            assert_ne!(
                current, last,
                "{step} did not advance the catalog generation"
            );
            last = current;
        };

        manager.add_connection(
            profile,
            make_connection(DbKind::Postgres, SchemaLoadingStrategy::SingleDatabase),
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );
        assert_advanced(&manager, "add_connection");

        manager.set_active_database(profile_id, Some("other".to_string()));
        assert_advanced(&manager, "set_active_database");

        if let Some(connected) = manager.connections_mut().get_mut(&profile_id) {
            connected.database_schemas.clear();
        }
        assert_advanced(&manager, "connections_mut");

        let before_reads = manager.catalog_generation();
        assert!(manager.connections().contains_key(&profile_id));
        assert_eq!(manager.catalog_generation(), before_reads);
    }

    #[test]
    fn dependents_cache_keeps_same_named_tables_in_different_schemas_distinct() {
        use crate::{RelationKind, RelationRef};

        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let connection = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let mut connected = connected_profile(profile, connection, None, HashMap::new());

        let public_deps = vec![RelationRef {
            kind: RelationKind::View,
            qualified_name: "public.audit".to_string(),
        }];
        let sales_deps = vec![RelationRef {
            kind: RelationKind::ForeignKeyChild,
            qualified_name: "sales.line_items".to_string(),
        }];

        connected.populate_dependents(
            "app",
            Some("public".to_string()),
            "orders",
            public_deps.clone(),
        );
        connected.populate_dependents(
            "app",
            Some("sales".to_string()),
            "orders",
            sales_deps.clone(),
        );

        assert_eq!(
            connected.dependents("app", Some("public"), "orders"),
            public_deps
        );
        assert_eq!(
            connected.dependents("app", Some("sales"), "orders"),
            sales_deps
        );
    }

    #[test]
    fn schema_routines_cache_roundtrip() {
        use crate::RoutineInfo;
        use crate::RoutineKind;

        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let connection = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.add_connection(
            profile.clone(),
            connection,
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );

        let profile_id = profile.id;

        // Before setting: needs_schema_routines should return true (cache miss)
        assert!(
            manager.needs_schema_routines(profile_id, "mydb", Some("public")),
            "needs_schema_routines must be true before caching"
        );

        let routines = vec![RoutineInfo {
            name: "add".to_string(),
            kind: RoutineKind::Function,
            specific_name: "add(integer, integer)".to_string(),
            parameter_types: vec!["integer".to_string(), "integer".to_string()],
            return_type_hint: Some("integer".to_string()),
        }];

        manager.set_schema_routines(
            profile_id,
            "mydb".to_string(),
            Some("public".to_string()),
            routines.clone(),
        );

        // After setting: needs_schema_routines must return false
        assert!(
            !manager.needs_schema_routines(profile_id, "mydb", Some("public")),
            "needs_schema_routines must be false after caching"
        );

        // Retrieve and verify the cached value
        let key = CacheKey::schema_routines("mydb", Some("public"));
        let conn = manager.connections.get(&profile_id).unwrap();
        if let Some(CacheEntry::SchemaRoutines(cached)) = conn.cache_get(&key) {
            assert_eq!(cached.len(), 1);
            assert_eq!(cached[0].specific_name, "add(integer, integer)");
        } else {
            panic!("Expected CacheEntry::SchemaRoutines but got something else");
        }
    }

    #[test]
    fn schema_columns_cache_roundtrip() {
        use crate::{ColumnInfo, SchemaColumnInfo};

        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let connection = make_connection(
            DbKind::Postgres,
            SchemaLoadingStrategy::ConnectionPerDatabase,
        );
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.add_connection(
            profile.clone(),
            connection,
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );

        let profile_id = profile.id;

        // Before setting: needs_schema_columns should return true (cache miss)
        assert!(
            manager.needs_schema_columns(profile_id, "mydb", Some("public")),
            "needs_schema_columns must be true before caching"
        );

        let columns = vec![SchemaColumnInfo {
            table_name: "users".to_string(),
            column: ColumnInfo {
                name: "id".to_string(),
                type_name: "integer".to_string(),
                nullable: false,
                is_primary_key: true,
                default_value: None,
                enum_values: None,
            },
        }];

        manager.set_schema_columns(
            profile_id,
            "mydb".to_string(),
            Some("public".to_string()),
            columns,
        );

        // After setting: needs_schema_columns must return false
        assert!(
            !manager.needs_schema_columns(profile_id, "mydb", Some("public")),
            "needs_schema_columns must be false after caching"
        );

        // Retrieve and verify the cached value
        let key = CacheKey::schema_columns("mydb", Some("public"));
        let conn = manager.connections.get(&profile_id).unwrap();
        if let Some(CacheEntry::SchemaColumns(cached)) = conn.cache_get(&key) {
            assert_eq!(cached.len(), 1);
            assert_eq!(cached[0].table_name, "users");
            assert_eq!(cached[0].column.name, "id");
            assert!(cached[0].column.is_primary_key);
        } else {
            panic!("Expected CacheEntry::SchemaColumns but got something else");
        }

        // A distinct (database, schema) key stays independent: setting one
        // schema's columns must never satisfy another schema's miss.
        assert!(
            manager.needs_schema_columns(profile_id, "mydb", Some("billing")),
            "a distinct schema key must stay independent"
        );
        assert!(
            manager.needs_schema_columns(profile_id, "otherdb", Some("public")),
            "a distinct database key must stay independent"
        );
    }

    // =========================================================================
    // T-07 / T-08 — MutationPolicy and ConnectedProfile (spec scenarios H-4, DR-12.1–12.7)
    // =========================================================================

    #[test]
    fn mutation_policy_variants_accessible() {
        let _allowed = MutationPolicy::Allowed;
        let _read_only = MutationPolicy::ReadOnly;
        let _approval = MutationPolicy::ApprovalRequired;
    }

    #[test]
    fn mutation_policy_default_is_allowed() {
        let policy = MutationPolicy::default();
        assert_eq!(
            policy,
            MutationPolicy::Allowed,
            "default must be Allowed (H-4)"
        );
    }

    fn sqlite_profile(name: &str) -> ConnectionProfile {
        use std::path::PathBuf;
        ConnectionProfile::new(
            name,
            DbConfig::SQLite {
                path: PathBuf::from(":memory:"),
                connection_id: None,
            },
        )
    }

    #[test]
    fn default_resolver_allows_for_normal_actor() {
        let resolver = DefaultMutationPolicyResolver;
        let profile = sqlite_profile("test");
        assert_eq!(
            resolver.resolve(&profile, false),
            MutationPolicy::Allowed,
            "non-MCP actor with default profile must be Allowed"
        );
    }

    #[test]
    fn default_resolver_requires_approval_for_mcp_actor() {
        let resolver = DefaultMutationPolicyResolver;
        let profile = sqlite_profile("test");
        assert_eq!(
            resolver.resolve(&profile, true),
            MutationPolicy::ApprovalRequired,
            "MCP actor must require approval (H-3)"
        );
    }

    #[test]
    fn default_resolver_read_only_for_flagged_profile() {
        let resolver = DefaultMutationPolicyResolver;
        let mut profile = sqlite_profile("test");
        profile.read_only_flag = true;
        assert_eq!(
            resolver.resolve(&profile, false),
            MutationPolicy::ReadOnly,
            "read_only_flag=true must resolve to ReadOnly (H-1)"
        );
    }

    #[test]
    fn connection_profile_read_only_flag_defaults_false() {
        let profile = sqlite_profile("test");
        assert!(
            !profile.read_only_flag,
            "read_only_flag must default to false (H-4, DR-12.7)"
        );
    }

    // =========================================================================
    // compose_mutation_policy — write-privilege probe composition (issue #355)
    // =========================================================================

    #[test]
    fn compose_allowed_with_writable_probe_stays_allowed() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::Allowed, WritePrivilege::Writable);
        assert_eq!(policy, MutationPolicy::Allowed);
        assert_eq!(reason, None);
    }

    #[test]
    fn compose_allowed_with_read_only_probe_tightens_to_read_only() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::Allowed, WritePrivilege::ReadOnly);
        assert_eq!(policy, MutationPolicy::ReadOnly);
        assert_eq!(
            reason,
            Some(ReadOnlyReason::ServerEnforced),
            "server-rejected mutations must be reported as ServerEnforced"
        );
    }

    #[test]
    fn compose_allowed_with_unknown_probe_stays_allowed() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::Allowed, WritePrivilege::Unknown);
        assert_eq!(policy, MutationPolicy::Allowed);
        assert_eq!(reason, None);
    }

    #[test]
    fn compose_read_only_profile_with_writable_probe_stays_read_only() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::ReadOnly, WritePrivilege::Writable);
        assert_eq!(
            policy,
            MutationPolicy::ReadOnly,
            "a profile configured as read-only must stay read-only even when the server allows writes"
        );
        assert_eq!(
            reason,
            Some(ReadOnlyReason::ProfileSetting),
            "profile-driven read-only must report ProfileSetting even if the probe disagrees"
        );
    }

    #[test]
    fn compose_read_only_profile_with_unknown_probe_stays_read_only() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::ReadOnly, WritePrivilege::Unknown);
        assert_eq!(policy, MutationPolicy::ReadOnly);
        assert_eq!(reason, Some(ReadOnlyReason::ProfileSetting));
    }

    #[test]
    fn compose_approval_required_with_read_only_probe_tightens_to_read_only() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::ApprovalRequired, WritePrivilege::ReadOnly);
        assert_eq!(
            policy,
            MutationPolicy::ReadOnly,
            "ReadOnly must win over ApprovalRequired: it is more restrictive"
        );
        assert_eq!(reason, Some(ReadOnlyReason::ServerEnforced));
    }

    #[test]
    fn compose_approval_required_with_unknown_probe_stays_approval_required() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::ApprovalRequired, WritePrivilege::Unknown);
        assert_eq!(
            policy,
            MutationPolicy::ApprovalRequired,
            "an inconclusive probe must never loosen or tighten ApprovalRequired"
        );
        assert_eq!(reason, None);
    }

    #[test]
    fn compose_approval_required_with_writable_probe_stays_approval_required() {
        let (policy, reason) =
            compose_mutation_policy(MutationPolicy::ApprovalRequired, WritePrivilege::Writable);
        assert_eq!(policy, MutationPolicy::ApprovalRequired);
        assert_eq!(reason, None);
    }

    /// Connection whose `cancel_active` blocks until the test releases a gate,
    /// mimicking a driver opening a kill connection over a slow tunnel.
    struct GatedCancelConnection {
        inner: TestConnection,
        gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    }

    impl Connection for GatedCancelConnection {
        fn metadata(&self) -> &DriverMetadata {
            self.inner.metadata()
        }

        fn ping(&self) -> Result<(), DbError> {
            self.inner.ping()
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, req: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            self.inner.execute(req)
        }

        fn cancel(&self, handle: &crate::QueryHandle) -> Result<(), DbError> {
            self.inner.cancel(handle)
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test gate fixture: a poisoned gate lock or failed wait means the suite already wedged; panicking surfaces it instead of hanging"
        )]
        fn cancel_active(&self) -> Result<(), DbError> {
            let (lock, condvar) = &*self.gate;

            let mut released = lock.lock().expect("gate lock");
            while !*released {
                released = condvar.wait(released).expect("gate wait");
            }

            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            self.inner.schema()
        }

        fn kind(&self) -> DbKind {
            self.inner.kind()
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.inner.schema_loading_strategy()
        }

        fn dialect(&self) -> &dyn crate::SqlDialect {
            self.inner.dialect()
        }
    }

    #[test]
    fn read_only_profile_stays_read_only_after_connect_and_database_switch() {
        let mut profile = ConnectionProfile::new("locked", DbConfig::default_postgres());
        profile.read_only_flag = true;
        let profile_id = profile.id;

        let mut manager = ConnectionManager::new(HashMap::new());
        manager.add_connection(
            profile.clone(),
            Arc::new(TestConnection::new(
                DbKind::Postgres,
                SchemaLoadingStrategy::LazyPerDatabase,
            )),
            None,
            None,
            false,
            WritePrivilege::Writable,
        );

        let policy = |manager: &ConnectionManager| {
            let connected = manager
                .connections
                .get(&profile_id)
                .expect("profile is connected");
            (connected.mutation_policy, connected.read_only_reason)
        };
        assert_eq!(
            policy(&manager),
            (
                MutationPolicy::ReadOnly,
                Some(ReadOnlyReason::ProfileSetting)
            ),
            "connecting a read-only profile resolves to ReadOnly"
        );

        manager.apply_switch_database(
            profile_id,
            profile,
            Arc::new(TestConnection::new(
                DbKind::Postgres,
                SchemaLoadingStrategy::LazyPerDatabase,
            )),
            None,
        );
        assert_eq!(
            policy(&manager),
            (
                MutationPolicy::ReadOnly,
                Some(ReadOnlyReason::ProfileSetting)
            ),
            "switching databases keeps the profile read-only"
        );
    }

    #[test]
    fn disconnect_teardown_handle_completes_only_after_cancel_finishes() {
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let connection = Arc::new(GatedCancelConnection {
            inner: TestConnection::new(DbKind::MySQL, SchemaLoadingStrategy::LazyPerDatabase),
            gate: gate.clone(),
        });

        let profile = ConnectionProfile::new("gated", DbConfig::default_postgres());
        let profile_id = profile.id;

        let mut manager = ConnectionManager::new(HashMap::new());
        manager.add_connection(
            profile,
            connection,
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );

        let teardown = manager
            .disconnect(profile_id)
            .expect("connected profile must yield a teardown handle");

        assert!(
            !manager.connections.contains_key(&profile_id),
            "connection must be removed from the manager immediately"
        );

        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !teardown.is_finished(),
            "teardown must not report finished while cancel_active is still running"
        );

        {
            let (lock, condvar) = &*gate;
            *lock.lock().expect("gate lock") = true;
            condvar.notify_all();
        }

        teardown
            .join()
            .expect("teardown thread must finish")
            .expect("legacy teardown must succeed");
    }

    struct FactoryTeardownConnection {
        inner: TestConnection,
        factory: Arc<FactoryTeardownProbe>,
    }

    struct FactoryTeardownProbe {
        shutdowns: std::sync::atomic::AtomicUsize,
        admission_closed: std::sync::atomic::AtomicBool,
        fail_shutdown: bool,
    }

    impl crate::ExecutionSessionFactory for FactoryTeardownProbe {
        fn open(&self) -> Result<Arc<dyn crate::ExecutionSession>, DbError> {
            if self
                .admission_closed
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(DbError::query_failed("admission closed"));
            }
            Err(DbError::NotSupported(
                "probe does not open sessions".to_string(),
            ))
        }

        fn shutdown(&self) -> Result<(), DbError> {
            self.admission_closed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            self.shutdowns
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail_shutdown {
                Err(DbError::query_failed("factory shutdown failed"))
            } else {
                Ok(())
            }
        }
    }

    impl Connection for FactoryTeardownConnection {
        fn metadata(&self) -> &DriverMetadata {
            self.inner.metadata()
        }
        fn ping(&self) -> Result<(), DbError> {
            self.inner.ping()
        }
        fn close(&mut self) -> Result<(), DbError> {
            self.inner.close()
        }
        fn execute(&self, request: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            self.inner.execute(request)
        }
        fn cancel(&self, handle: &crate::QueryHandle) -> Result<(), DbError> {
            self.inner.cancel(handle)
        }
        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            self.inner.schema()
        }
        fn kind(&self) -> DbKind {
            self.inner.kind()
        }
        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.inner.schema_loading_strategy()
        }
        fn dialect(&self) -> &dyn crate::SqlDialect {
            self.inner.dialect()
        }
        fn execution_session_factory(&self) -> Option<&dyn crate::ExecutionSessionFactory> {
            Some(self.factory.as_ref())
        }
    }

    #[test]
    fn disconnect_returns_factory_shutdown_error_and_closes_admission() {
        let factory = Arc::new(FactoryTeardownProbe {
            shutdowns: std::sync::atomic::AtomicUsize::new(0),
            admission_closed: std::sync::atomic::AtomicBool::new(false),
            fail_shutdown: true,
        });
        let connection = Arc::new(FactoryTeardownConnection {
            inner: TestConnection::new(DbKind::Postgres, SchemaLoadingStrategy::SingleDatabase),
            factory: factory.clone(),
        });
        let profile = ConnectionProfile::new("factory", DbConfig::default_postgres());
        let profile_id = profile.id;
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.add_connection(
            profile,
            connection,
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );

        let error = manager
            .disconnect(profile_id)
            .expect("factory-backed profile must schedule teardown")
            .join()
            .expect("teardown thread must not panic")
            .expect_err("factory shutdown failure must reach caller");
        assert!(error.to_string().contains("factory shutdown failed"));
        assert_eq!(
            factory.shutdowns.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        assert!(
            factory
                .admission_closed
                .load(std::sync::atomic::Ordering::SeqCst)
        );
        assert!(
            crate::ExecutionSessionFactory::open(factory.as_ref()).is_err(),
            "shutdown must reject later child admission"
        );
    }

    #[test]
    fn disconnect_returns_no_teardown_for_unknown_profile() {
        let mut manager = ConnectionManager::new(HashMap::new());

        assert!(
            manager.disconnect(Uuid::new_v4()).is_none(),
            "unknown profile must not spawn a teardown thread"
        );
    }

    // --- Session-fenced shared-tree fetch tests ---

    use crate::DatabaseInfo;

    struct IntrospectionTestConnection {
        kind: DbKind,
        strategy: SchemaLoadingStrategy,
        metadata: DriverMetadata,
        databases: Vec<DatabaseInfo>,
        /// Marker embedded in `schema_for_database` results so tests can tell
        /// which connection instance served a fetch.
        schema_marker: String,
    }

    impl IntrospectionTestConnection {
        fn new(
            strategy: SchemaLoadingStrategy,
            databases: Vec<DatabaseInfo>,
            schema_marker: &str,
        ) -> Self {
            Self {
                kind: DbKind::Postgres,
                strategy,
                metadata: DriverMetadata {
                    id: "test-introspection".to_string(),
                    display_name: "IntrospectionTest".to_string(),
                    description: "test".to_string(),
                    category: crate::DatabaseCategory::Relational,
                    transfer_family: crate::TransferFamily::Sql,
                    deployment_class: None,
                    query_language: QueryLanguage::Sql,
                    capabilities: DriverCapabilities::empty(),
                    default_port: None,
                    uri_scheme: "test".to_string(),
                    icon: crate::Icon::Database,
                    syntax: None,
                    query: None,
                    mutation: None,
                    ddl: None,
                    transactions: None,
                    limits: None,
                    ssl_modes: None,
                    ssl_cert_fields: None,
                    classification_override: None,
                    default_chunk_size: None,
                    supports_lock_timeout: false,
                    editor_profile: None,
                },
                databases,
                schema_marker: schema_marker.to_string(),
            }
        }
    }

    impl Connection for IntrospectionTestConnection {
        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            Err(DbError::NotSupported("test connection".to_string()))
        }

        fn cancel(&self, _handle: &crate::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }

        fn kind(&self) -> DbKind {
            self.kind
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.strategy
        }

        fn dialect(&self) -> &dyn crate::SqlDialect {
            &crate::DefaultSqlDialect
        }

        fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
            Ok(self.databases.clone())
        }

        fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
            Ok(schema_with_marker(&self.schema_marker, database))
        }
    }

    fn schema_with_marker(marker: &str, database: &str) -> DbSchemaInfo {
        DbSchemaInfo {
            name: database.to_string(),
            tables: vec![TableInfo {
                name: format!("{marker}-{database}"),
                schema: None,
                columns: None,
                indexes: None,
                foreign_keys: None,
                constraints: None,
                sample_fields: None,
                presentation: Default::default(),
                child_items: None,
                storage_hints: None,
                pseudo_columns: Box::default(),
            }],
            views: Vec::new(),
            custom_types: None,
        }
    }

    fn introspection_connection(
        strategy: SchemaLoadingStrategy,
        databases: Vec<DatabaseInfo>,
        schema_marker: &str,
    ) -> Arc<IntrospectionTestConnection> {
        Arc::new(IntrospectionTestConnection::new(
            strategy,
            databases,
            schema_marker,
        ))
    }

    /// A realistic per-database connection: bound to one database. Mirrors
    /// real drivers such as PostgreSQL, whose `schema_for_database`
    /// introspects the bound client and only labels the result with the
    /// requested name — the content always comes from the bound database.
    struct BoundPerDatabaseConnection {
        kind: DbKind,
        metadata: DriverMetadata,
        bound_database: String,
    }

    impl BoundPerDatabaseConnection {
        fn new(bound_database: &str) -> Arc<Self> {
            Arc::new(Self {
                kind: DbKind::Postgres,
                metadata: postgres_metadata("test-bound-pd"),
                bound_database: bound_database.to_string(),
            })
        }
    }

    impl Connection for BoundPerDatabaseConnection {
        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            Err(DbError::NotSupported("test connection".to_string()))
        }

        fn cancel(&self, _handle: &crate::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }

        fn kind(&self) -> DbKind {
            self.kind
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            SchemaLoadingStrategy::ConnectionPerDatabase
        }

        fn dialect(&self) -> &dyn crate::SqlDialect {
            &crate::DefaultSqlDialect
        }

        fn schema_for_database(&self, requested: &str) -> Result<DbSchemaInfo, DbError> {
            Ok(DbSchemaInfo {
                name: requested.to_string(),
                tables: vec![TableInfo {
                    name: format!("{}-tables", self.bound_database),
                    schema: None,
                    columns: None,
                    indexes: None,
                    foreign_keys: None,
                    constraints: None,
                    sample_fields: None,
                    presentation: Default::default(),
                    child_items: None,
                    storage_hints: None,
                    pseudo_columns: Box::default(),
                }],
                views: Vec::new(),
                custom_types: None,
            })
        }
    }

    fn connect_profile_with_schema(
        manager: &mut ConnectionManager,
        profile: &ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) {
        manager.add_connection(
            profile.clone(),
            connection,
            schema,
            None,
            false,
            WritePrivilege::Unknown,
        );
    }

    fn connect_profile(
        manager: &mut ConnectionManager,
        profile: &ConnectionProfile,
        connection: Arc<dyn Connection>,
    ) {
        connect_profile_with_schema(manager, profile, connection, None);
    }

    fn new_manager_with_connection(
        connection: Arc<dyn Connection>,
    ) -> (ConnectionManager, ConnectionProfile) {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let mut manager = ConnectionManager::new(HashMap::new());
        connect_profile(&mut manager, &profile, connection);
        (manager, profile)
    }

    fn new_manager_with_connection_and_schema(
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) -> (ConnectionManager, ConnectionProfile) {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.add_connection(
            profile.clone(),
            connection,
            schema,
            None,
            false,
            WritePrivilege::Unknown,
        );
        (manager, profile)
    }

    fn expect_prepare_error<T, E>(result: Result<T, E>) -> E {
        match result {
            Ok(_) => panic!("expected prepare to fail"),
            Err(error) => error,
        }
    }

    fn expect_prepare_failure<T>(result: Result<T, PrepareFetchError>) -> String {
        match expect_prepare_error(result) {
            PrepareFetchError::Failed(message) => message,
            PrepareFetchError::AlreadyCached => panic!("expected a failure, not a cache hit"),
        }
    }

    #[test]
    fn profile_session_generation_reinstall_and_slot_are_distinct() {
        let connection = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "app".to_string(),
                is_current: true,
            }],
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(connection.clone());
        let first = manager
            .profile_session_generation(profile.id)
            .expect("connected generation");
        let other_profile = ConnectionProfile::new("other", DbConfig::default_postgres());
        manager.add_connection(
            other_profile.clone(),
            connection.clone(),
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );
        assert_eq!(
            manager.profile_session_generation(profile.id),
            Some(first),
            "other profile cannot advance target session"
        );
        manager.add_database_connection(
            profile.id,
            "other-db".to_string(),
            connection.clone(),
            None,
        );
        assert_eq!(
            manager.profile_session_generation(profile.id),
            Some(first),
            "slot mutation cannot advance profile session"
        );
        manager.add_connection(
            profile.clone(),
            connection.clone(),
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );
        let second = manager
            .profile_session_generation(profile.id)
            .expect("reinstalled generation");
        assert_ne!(
            first, second,
            "same Arc reinstall must have a new generation"
        );
        drop(manager.disconnect(profile.id));
        assert_eq!(
            manager.profile_session_generation(profile.id),
            None,
            "disconnected profile has no token"
        );
        manager.add_connection(
            profile.clone(),
            connection,
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );
        assert_ne!(
            manager.profile_session_generation(profile.id),
            Some(second),
            "reconnect cannot reuse a generation"
        );
    }

    #[test]
    fn session_fetch_database_list_apply_accepts_result_from_current_session() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "app".to_string(),
                is_current: true,
            }],
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        assert!(manager.needs_database_list(profile.id));

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed for a connected profile");
        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(fetched.databases.len(), 1);

        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Applied
        );

        let cached = manager
            .get_database_list(profile.id)
            .expect("applied list should be cached");
        assert_eq!(cached[0].name, "app");
        assert!(!manager.needs_database_list(profile.id));
    }

    #[test]
    fn session_fetch_database_list_apply_rejects_result_after_reconnect() {
        let first = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "old".to_string(),
                is_current: true,
            }],
            "first",
        );
        let (mut manager, profile) = new_manager_with_connection(first);

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        let second = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "new".to_string(),
                is_current: true,
            }],
            "second",
        );
        connect_profile(&mut manager, &profile, second);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );

        assert!(
            manager.get_database_list(profile.id).is_none(),
            "stale result must not touch the new session's cache"
        );
        assert!(manager.needs_database_list(profile.id));
    }

    #[test]
    fn session_fetch_database_list_apply_rejects_result_after_disconnect() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "app".to_string(),
                is_current: true,
            }],
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ProfileDisconnected)
        );
        assert!(manager.get_database_list(profile.id).is_none());
    }

    #[test]
    fn session_fetch_database_list_empty_result_is_cached_success() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed");
        let fetched = params.execute().expect("execute should succeed");
        assert!(fetched.databases.is_empty());

        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Applied
        );

        let cached = manager
            .get_database_list(profile.id)
            .expect("an empty result is a cached success, not a missing entry");
        assert!(cached.is_empty());
        assert!(
            !manager.needs_database_list(profile.id),
            "an empty cached list must not read as unloaded"
        );
    }

    #[test]
    fn session_fetch_database_list_replacement_connection_clears_cached_list() {
        let first = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "old".to_string(),
                is_current: true,
            }],
            "first",
        );
        let (mut manager, profile) = new_manager_with_connection(first);

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed");
        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Applied
        );
        assert!(manager.get_database_list(profile.id).is_some());

        // Replace the session without disconnecting first: the cached list
        // belongs to the replaced session and must not survive.
        let second = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "new".to_string(),
                is_current: true,
            }],
            "second",
        );
        connect_profile(&mut manager, &profile, second);

        assert!(
            manager.get_database_list(profile.id).is_none(),
            "the cached list belongs to the replaced session"
        );
        assert!(
            manager.needs_database_list(profile.id),
            "a replacement session must read as unloaded"
        );
    }

    #[test]
    fn session_fetch_database_list_apply_rejects_old_result_when_session_arc_is_reused() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "old".to_string(),
                is_current: true,
            }],
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary.clone());

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        // A caller reconnects reusing the very same connection object: pointer
        // identity alone must not admit the old request's result.
        connect_profile(&mut manager, &profile, primary);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        assert!(
            manager.get_database_list(profile.id).is_none(),
            "a reused-Arc old result must not touch the new session's cache"
        );
        assert!(manager.needs_database_list(profile.id));
    }

    #[test]
    fn session_fetch_database_list_prepare_reports_cache_hit() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            vec![DatabaseInfo {
                name: "app".to_string(),
                is_current: true,
            }],
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        let params = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare should succeed");
        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetch_database_list(fetched),
            ApplyFetchOutcome::Applied
        );

        let error = expect_prepare_error(manager.prepare_fetch_database_list(profile.id));
        assert_eq!(error, PrepareFetchError::AlreadyCached);
    }

    #[test]
    fn prepare_fetch_error_is_a_std_error_with_its_messages() {
        let errors: Vec<Box<dyn std::error::Error>> = vec![
            Box::new(PrepareFetchError::AlreadyCached),
            Box::new(PrepareFetchError::Failed(
                "Profile not connected".to_string(),
            )),
        ];

        let messages: Vec<String> = errors.iter().map(|error| error.to_string()).collect();

        assert_eq!(messages, vec!["Already cached", "Profile not connected"]);
    }

    #[test]
    fn schema_metadata_prepare_reports_cache_hit_as_typed_outcome() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        assert!(
            manager
                .prepare_fetch_schema_types(profile.id, "app", Some("public"))
                .is_ok()
        );
        assert!(
            manager
                .prepare_fetch_schema_columns(profile.id, "app", Some("public"))
                .is_ok()
        );
        assert!(
            manager
                .prepare_fetch_schema_indexes(profile.id, "app", Some("public"))
                .is_ok()
        );
        assert!(
            manager
                .prepare_fetch_schema_foreign_keys(profile.id, "app", Some("public"))
                .is_ok()
        );
        assert!(
            manager
                .prepare_fetch_schema_routines(profile.id, "app", Some("public"))
                .is_ok()
        );

        let schema = Some("public".to_string());
        manager.set_schema_types(profile.id, "app".to_string(), schema.clone(), Vec::new());
        manager.set_schema_columns(profile.id, "app".to_string(), schema.clone(), Vec::new());
        manager.set_schema_indexes(profile.id, "app".to_string(), schema.clone(), Vec::new());
        manager.set_schema_foreign_keys(profile.id, "app".to_string(), schema.clone(), Vec::new());
        manager.set_schema_routines(profile.id, "app".to_string(), schema, Vec::new());

        assert_eq!(
            expect_prepare_error(manager.prepare_fetch_schema_types(
                profile.id,
                "app",
                Some("public")
            )),
            PrepareFetchError::AlreadyCached
        );
        assert_eq!(
            expect_prepare_error(manager.prepare_fetch_schema_columns(
                profile.id,
                "app",
                Some("public")
            )),
            PrepareFetchError::AlreadyCached
        );
        assert_eq!(
            expect_prepare_error(manager.prepare_fetch_schema_indexes(
                profile.id,
                "app",
                Some("public")
            )),
            PrepareFetchError::AlreadyCached
        );
        assert_eq!(
            expect_prepare_error(manager.prepare_fetch_schema_foreign_keys(
                profile.id,
                "app",
                Some("public")
            )),
            PrepareFetchError::AlreadyCached
        );
        assert_eq!(
            expect_prepare_error(manager.prepare_fetch_schema_routines(
                profile.id,
                "app",
                Some("public")
            )),
            PrepareFetchError::AlreadyCached
        );
    }

    #[test]
    fn table_details_prepare_reports_cache_hit_as_typed_outcome() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        assert!(
            manager
                .prepare_fetch_table_details(profile.id, "app", None, "users")
                .is_ok()
        );

        let details = TableInfo {
            name: "users".to_string(),
            schema: None,
            columns: Some(Vec::new()),
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: Default::default(),
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        };
        manager.set_table_details(
            profile.id,
            "app".to_string(),
            None,
            "users".to_string(),
            details,
        );

        assert_eq!(
            expect_prepare_error(
                manager.prepare_fetch_table_details(profile.id, "app", None, "users")
            ),
            PrepareFetchError::AlreadyCached
        );
    }

    #[test]
    fn table_refetch_prepare_ignores_a_populated_cache() {
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main");
        let (mut manager, profile) = new_manager_with_connection(primary);

        let first = manager
            .prepare_fetch_table_details_fenced(profile.id, "main", None, "users")
            .expect("first load prepares")
            .execute()
            .expect("first fetch");
        assert_eq!(
            manager.apply_fetched_table_details(first),
            ApplyFetchOutcome::Applied
        );

        assert_eq!(
            manager
                .prepare_fetch_table_details_fenced(profile.id, "main", None, "users")
                .err(),
            Some(TableDetailsPrepareError::AlreadyCached),
            "the cached key is refused by the ordinary prepare"
        );

        let params = manager
            .prepare_refetch_table_details(profile.id, "main", None, "users")
            .expect("a refetch prepares for a cached key");
        assert_eq!(params.table(), "users");
        assert!(
            manager
                .get_table_details(profile.id, "main", None, "users")
                .is_some(),
            "preparing a refetch leaves the cache alone"
        );

        let disconnected =
            manager.prepare_refetch_table_details(Uuid::new_v4(), "main", None, "users");
        assert_eq!(
            disconnected.err(),
            Some(TableDetailsPrepareError::ProfileDisconnected)
        );
    }

    #[test]
    fn table_refetch_prepare_fails_for_a_database_without_a_prepared_connection() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        let error = manager
            .prepare_refetch_table_details(profile.id, "analytics", None, "users")
            .err();
        assert_eq!(
            error,
            Some(TableDetailsPrepareError::PendingDatabaseConnection {
                database: "analytics".to_string()
            }),
            "the primary connection must not answer for another database"
        );
    }

    #[test]
    fn a_refetch_whose_dependents_read_failed_keeps_the_cached_dependents() {
        let primary = TableDetailsBoundConnection::new(
            SchemaLoadingStrategy::SingleDatabase,
            "dependents-fail",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);
        let cached = vec![RelationRef {
            kind: RelationKind::View,
            qualified_name: "main.users_view".to_string(),
        }];
        manager.set_dependents(
            profile.id,
            "main".to_string(),
            None,
            "users".to_string(),
            cached,
        );

        let fetched = manager
            .prepare_refetch_table_details(profile.id, "main", None, "users")
            .expect("prepares")
            .execute()
            .expect("the details read succeeds");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Applied
        );

        assert!(
            manager
                .get_table_details(profile.id, "main", None, "users")
                .is_some(),
            "the details were refreshed"
        );
        let dependents = manager
            .connections
            .get(&profile.id)
            .expect("connected")
            .dependents("main", None, "users");
        assert_eq!(dependents.len(), 1, "the cached dependents were kept");
        assert_eq!(dependents[0].qualified_name, "main.users_view");
    }

    #[test]
    fn a_failed_refetch_is_current_only_for_the_session_it_was_prepared_in() {
        let first = TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main");
        let (mut manager, profile) = new_manager_with_connection(first);
        let params = manager
            .prepare_refetch_table_details(profile.id, "main", None, "users")
            .expect("prepares");
        let failure = FencedTableDetailsFailure {
            session: params.session.clone(),
            database: "main".to_string(),
            schema: None,
            table: "users".to_string(),
            error: DbError::NotSupported("x".to_string()),
        };
        assert!(manager.is_table_details_failure_current(&failure));

        connect_profile(
            &mut manager,
            &profile,
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main"),
        );
        assert!(!manager.is_table_details_failure_current(&failure));
    }

    #[test]
    fn a_refetch_in_flight_is_rejected_after_the_profiles_details_are_cleared() {
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main");
        let (mut manager, profile) = new_manager_with_connection(primary);

        // "orders" has no cache entry and so no revision of its own.
        let in_flight = manager
            .prepare_refetch_table_details(profile.id, "main", None, "orders")
            .expect("prepares")
            .execute()
            .expect("fetches");
        assert!(manager.clear_table_details(profile.id));

        assert_eq!(
            manager.apply_fetched_table_details(in_flight),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );
        assert!(
            manager
                .get_table_details(profile.id, "main", None, "orders")
                .is_none(),
            "a rejected result never reaches the cache"
        );

        let after_clear = manager
            .prepare_refetch_table_details(profile.id, "main", None, "orders")
            .expect("prepares")
            .execute()
            .expect("fetches");
        assert_eq!(
            manager.apply_fetched_table_details(after_clear),
            ApplyFetchOutcome::Applied,
            "a fetch prepared after the clear is current"
        );
    }

    #[test]
    fn a_refetch_in_flight_is_rejected_after_its_table_is_invalidated_or_the_connection_replaced() {
        let first = TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main");
        let (mut manager, profile) = new_manager_with_connection(first);

        let before_invalidation = manager
            .prepare_refetch_table_details(profile.id, "main", None, "users")
            .expect("prepares")
            .execute()
            .expect("fetches");
        assert!(manager.invalidate_table_details(profile.id, "main", None, "users"));
        assert_eq!(
            manager.apply_fetched_table_details(before_invalidation),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );

        let before_replacement = manager
            .prepare_refetch_table_details(profile.id, "main", None, "users")
            .expect("prepares")
            .execute()
            .expect("fetches");
        connect_profile(
            &mut manager,
            &profile,
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main"),
        );
        assert!(matches!(
            manager.apply_fetched_table_details(before_replacement),
            ApplyFetchOutcome::Rejected(_)
        ));
    }

    #[test]
    fn clearing_table_details_drops_details_and_dependents_of_that_connection_only() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        let details = |name: &str| TableInfo {
            name: name.to_string(),
            schema: None,
            columns: Some(Vec::new()),
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: Default::default(),
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        };
        for table in ["users", "orders"] {
            manager.set_table_details(
                profile.id,
                "app".to_string(),
                None,
                table.to_string(),
                details(table),
            );
            manager.set_dependents(
                profile.id,
                "app".to_string(),
                None,
                table.to_string(),
                vec![],
            );
        }

        assert!(manager.clear_table_details(profile.id));

        for table in ["users", "orders"] {
            assert!(
                manager
                    .get_table_details(profile.id, "app", None, table)
                    .is_none(),
                "{table} details must be gone"
            );
        }
        assert!(
            manager
                .prepare_fetch_table_details(profile.id, "app", None, "users")
                .is_ok(),
            "a cleared table is fetched again"
        );
        assert!(!manager.clear_table_details(Uuid::new_v4()));
    }

    #[test]
    fn session_fetch_prepare_requires_connected_profile() {
        let manager = ConnectionManager::new(HashMap::new());
        let profile_id = Uuid::new_v4();

        let list_error = expect_prepare_failure(manager.prepare_fetch_database_list(profile_id));
        assert!(list_error.contains("not connected"));

        let schema_error = expect_prepare_failure(
            manager.prepare_fetch_explicit_database_schema(profile_id, "app"),
        );
        assert!(schema_error.contains("not connected"));
    }

    #[test]
    fn session_fetch_explicit_schema_apply_accepts_result_for_current_session() {
        // Eager-schema driver: the true primary target — the database this
        // session is bound to — is served by the primary connection itself.
        let primary = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        assert!(manager.needs_database_schema(profile.id, "app"));

        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("the bound primary database must be preparable");
        // Provenance invariant: the request is bound to the target it was
        // prepared for and cannot be retargeted before execution.
        assert_eq!(params.database(), "app");
        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(fetched.database(), "app");

        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Applied
        );

        let cached = manager
            .get_database_schema(profile.id, "app")
            .expect("applied schema should be cached");
        assert_eq!(cached.tables[0].name, "app-tables");
        assert!(!manager.needs_database_schema(profile.id, "app"));

        let error =
            expect_prepare_error(manager.prepare_fetch_explicit_database_schema(profile.id, "app"));
        assert_eq!(error, PrepareFetchError::AlreadyCached);
    }

    #[test]
    fn session_fetch_explicit_schema_missing_slot_rejected_for_per_database_strategy() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        // No per-database slot exists for "analytics": the primary connection
        // is bound to "app" and would label its own tables as "analytics".
        let error = expect_prepare_failure(
            manager.prepare_fetch_explicit_database_schema(profile.id, "analytics"),
        );
        assert!(
            error.contains("analytics"),
            "error must name the unprepared target: {error}"
        );
        assert!(
            manager.needs_database_schema(profile.id, "analytics"),
            "a rejected preparation must not cache anything"
        );
    }

    #[test]
    fn session_fetch_explicit_schema_single_connection_strategy_serves_requested_database() {
        // LazyPerDatabase drivers introspect any database by name over one
        // connection, so no per-database slot is required.
        let primary = introspection_connection(
            SchemaLoadingStrategy::LazyPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection(primary);

        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("single-connection strategies need no per-database slot");
        let fetched = params.execute().expect("execute should succeed");

        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Applied
        );
        let cached = manager
            .get_database_schema(profile.id, "analytics")
            .expect("applied schema should be cached");
        assert_eq!(cached.tables[0].name, "primary-analytics");
    }

    #[test]
    fn session_fetch_explicit_schema_apply_rejects_after_target_slot_removal() {
        let primary = BoundPerDatabaseConnection::new("app");
        let analytics = BoundPerDatabaseConnection::new("analytics");
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );
        manager.add_database_connection(profile.id, "analytics".to_string(), analytics, None);

        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("a prepared non-primary slot must be usable");

        assert!(manager.remove_database_connection(profile.id, "analytics"));

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced),
            "after the target slot is removed the result must not fall back to another connection"
        );
        assert!(
            manager
                .get_database_schema(profile.id, "analytics")
                .is_none()
        );
    }

    #[test]
    fn session_fetch_explicit_schema_apply_rejects_result_after_reconnect() {
        let first = introspection_connection(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            Vec::new(),
            "first",
        );
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            first,
            Some(relational_schema_with_current_database("app")),
        );

        // Target the bound primary database so prepare succeeds on routing.
        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        let second = introspection_connection(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            Vec::new(),
            "second",
        );
        connect_profile(&mut manager, &profile, second);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );

        assert!(
            manager.get_database_schema(profile.id, "app").is_none(),
            "stale result must not touch the new session's cache"
        );
        assert!(manager.needs_database_schema(profile.id, "app"));
    }

    #[test]
    fn session_fetch_explicit_schema_apply_rejects_old_result_when_session_arc_is_reused() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary.clone(),
            Some(relational_schema_with_current_database("app")),
        );

        // Target the bound primary database: the captured Arc is the primary,
        // so only generation fencing can reject the old completion.
        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        // Reconnect with the same connection object AND the same primary
        // snapshot: routing resolves the target back to the primary Arc, so
        // the rejection below isolates generation fencing rather than a
        // missing-snapshot routing failure.
        connect_profile_with_schema(
            &mut manager,
            &profile,
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );

        assert!(
            manager.get_database_schema(profile.id, "app").is_none(),
            "a reused-Arc old result must not touch the new session's cache"
        );
        assert!(manager.needs_database_schema(profile.id, "app"));
    }

    #[test]
    fn session_fetch_explicit_schema_apply_rejects_result_after_invalidation() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        // Target the bound primary database so prepare succeeds on routing.
        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("prepare should succeed");

        assert!(
            manager
                .invalidate_database_schema(profile.id, "app")
                .is_none(),
            "nothing was cached yet, so nothing is removed"
        );

        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );

        assert!(
            manager.get_database_schema(profile.id, "app").is_none(),
            "invalidated-in-flight result must not touch the cache"
        );
    }

    #[test]
    fn session_fetch_explicit_schema_invalidate_fences_in_flight_request_and_allows_retry() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            Vec::new(),
            "primary",
        );
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        // Target the bound primary database so prepare succeeds on routing.
        let first = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("prepare should succeed");
        let first_fetched = first.execute().expect("execute should succeed");

        // A second request for the same key completes first and populates the
        // cache, then an invalidation drops it and bumps the revision.
        let second = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("cache is still empty, so a second prepare succeeds");
        let second_fetched = second.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(second_fetched),
            ApplyFetchOutcome::Applied
        );
        assert!(manager.get_database_schema(profile.id, "app").is_some());

        let removed = manager
            .invalidate_database_schema(profile.id, "app")
            .expect("cached schema should be removed");
        assert_eq!(removed.name, "app");

        // The request prepared before the invalidation must be rejected...
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(first_fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );

        // ...and the retry prepared after it must apply.
        let retry = manager
            .prepare_fetch_explicit_database_schema(profile.id, "app")
            .expect("cache is empty again, so a retry prepares");
        let retry_fetched = retry.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(retry_fetched),
            ApplyFetchOutcome::Applied
        );
        assert!(manager.get_database_schema(profile.id, "app").is_some());
    }

    #[test]
    fn session_fetch_explicit_schema_prepare_prefers_per_database_connection() {
        let primary = BoundPerDatabaseConnection::new("app");
        let analytics = BoundPerDatabaseConnection::new("analytics");
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        manager.add_database_connection(profile.id, "analytics".to_string(), analytics, None);

        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("a prepared non-primary slot must be usable");
        let fetched = params.execute().expect("execute should succeed");

        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Applied
        );

        let cached = manager
            .get_database_schema(profile.id, "analytics")
            .expect("applied schema should be cached");
        assert_eq!(
            cached.tables[0].name, "analytics-tables",
            "the prepared per-database connection must serve the fetch, not the primary"
        );
    }

    #[test]
    fn session_fetch_legacy_schema_prepare_keeps_strategy_gate() {
        let primary = introspection_connection(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            Vec::new(),
            "primary",
        );
        let (manager, profile) = new_manager_with_connection(primary);

        let error =
            expect_prepare_failure(manager.prepare_fetch_database_schema(profile.id, "analytics"));
        assert!(error.contains("not supported"), "unexpected error: {error}");
    }

    /// Shared `DriverMetadata` for the per-database test fakes below.
    fn postgres_metadata(id: &str) -> DriverMetadata {
        DriverMetadata {
            id: id.to_string(),
            display_name: "TestPG".to_string(),
            description: "test".to_string(),
            category: DatabaseCategory::Relational,
            transfer_family: crate::TransferFamily::Sql,
            deployment_class: None,
            query_language: QueryLanguage::Sql,
            capabilities: DriverCapabilities::empty(),
            default_port: Some(5432),
            uri_scheme: "postgres".to_string(),
            icon: crate::Icon::Database,
            syntax: None,
            query: None,
            mutation: None,
            ddl: None,
            transactions: None,
            limits: None,
            ssl_modes: None,
            ssl_cert_fields: None,
            classification_override: None,
            default_chunk_size: None,
            supports_lock_timeout: false,
            editor_profile: None,
        }
    }

    /// A connection that reports which bound database served a request, so
    /// table-details fence tests can assert routing instead of name echoing.
    struct TableDetailsBoundConnection {
        kind: DbKind,
        strategy: SchemaLoadingStrategy,
        metadata: DriverMetadata,
        bound_database: String,
        schema_barriers: Option<(Arc<std::sync::Barrier>, Arc<std::sync::Barrier>)>,
        details_barriers: Option<(Arc<std::sync::Barrier>, Arc<std::sync::Barrier>)>,
    }

    impl TableDetailsBoundConnection {
        fn new(strategy: SchemaLoadingStrategy, bound_database: &str) -> Arc<Self> {
            Arc::new(Self {
                kind: DbKind::Postgres,
                strategy,
                metadata: postgres_metadata("test-details-bound"),
                bound_database: bound_database.to_string(),
                schema_barriers: None,
                details_barriers: None,
            })
        }

        fn boxed(strategy: SchemaLoadingStrategy, bound_database: &str) -> Box<Self> {
            Box::new(Self {
                kind: DbKind::Postgres,
                strategy,
                metadata: postgres_metadata("test-details-bound"),
                bound_database: bound_database.to_string(),
                schema_barriers: None,
                details_barriers: None,
            })
        }
    }

    impl Connection for TableDetailsBoundConnection {
        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            Err(DbError::NotSupported("test connection".to_string()))
        }

        fn cancel(&self, _handle: &crate::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }

        fn kind(&self) -> DbKind {
            self.kind
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            self.strategy
        }

        fn dialect(&self) -> &dyn crate::SqlDialect {
            &crate::DefaultSqlDialect
        }

        fn schema_for_database(&self, requested: &str) -> Result<DbSchemaInfo, DbError> {
            if let Some((started, release)) = &self.schema_barriers {
                started.wait();
                release.wait();
            }
            Ok(schema_with_marker(&self.bound_database, requested))
        }

        fn table_details(
            &self,
            _database: &str,
            _schema: Option<&str>,
            table: &str,
        ) -> Result<TableInfo, DbError> {
            if let Some((started, release)) = &self.details_barriers {
                started.wait();
                release.wait();
            }
            Ok(TableInfo {
                name: table.to_string(),
                schema: None,
                columns: Some(Vec::new()),
                indexes: None,
                foreign_keys: None,
                constraints: None,
                sample_fields: None,
                presentation: Default::default(),
                child_items: None,
                storage_hints: Some(vec![TableStorageHint {
                    label: format!("bound-{}", self.bound_database),
                    columns: Vec::new(),
                    detail: None,
                }]),
                pseudo_columns: Box::default(),
            })
        }

        fn fetch_dependents(
            &self,
            _database: &str,
            _schema: Option<&str>,
            table: &str,
        ) -> Result<Vec<RelationRef>, DbError> {
            if self.bound_database == "dependents-fail" {
                return Err(DbError::connection_failed("dependents read failed"));
            }
            Ok(vec![RelationRef {
                kind: RelationKind::View,
                qualified_name: format!("{}.{}", self.bound_database, table),
            }])
        }
    }

    /// A driver that supports per-database connection preparation, so
    /// guarded-install tests exercise the real
    /// `prepare_database_connection` rules end to end.
    struct PerDatabaseSwitchDriver {
        metadata: DriverMetadata,
        form: &'static DriverFormDef,
        /// `(bound database, password)` pairs received by
        /// `connect_with_secrets`, so switch-path regressions can assert what
        /// the driver actually received.
        passwords: RecordedConnects,
    }

    impl PerDatabaseSwitchDriver {
        fn postgres() -> Arc<Self> {
            Arc::new(Self {
                metadata: postgres_metadata("test-pg-switch"),
                form: &TEST_FORM,
                passwords: Arc::new(Mutex::new(Vec::new())),
            })
        }

        fn recording() -> (Arc<Self>, RecordedConnects) {
            let passwords = Arc::new(Mutex::new(Vec::new()));
            (
                Arc::new(Self {
                    metadata: postgres_metadata("test-pg-switch"),
                    form: &TEST_FORM,
                    passwords: passwords.clone(),
                }),
                passwords,
            )
        }

        /// A recording driver that authenticates with a password.
        fn recording_with_password() -> (Arc<Self>, RecordedConnects) {
            let passwords = Arc::new(Mutex::new(Vec::new()));
            let mut metadata = postgres_metadata("test-pg-switch");
            metadata.capabilities |= DriverCapabilities::AUTHENTICATION;
            (
                Arc::new(Self {
                    metadata,
                    form: &TEST_FORM,
                    passwords: passwords.clone(),
                }),
                passwords,
            )
        }
    }

    impl DbDriver for PerDatabaseSwitchDriver {
        fn kind(&self) -> DbKind {
            DbKind::Postgres
        }

        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn form_definition(&self) -> &DriverFormDef {
            self.form
        }

        fn driver_key(&self) -> crate::DriverKey {
            "builtin:test-pg-switch".to_string()
        }

        fn build_config(&self, _values: &FormValues) -> Result<DbConfig, DbError> {
            Ok(DbConfig::default_postgres())
        }

        fn extract_values(&self, _config: &DbConfig) -> FormValues {
            FormValues::new()
        }

        fn connect_with_secrets(
            &self,
            profile: &ConnectionProfile,
            password: Option<&SecretString>,
            _ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn Connection>, DbError> {
            let bound = match &profile.config {
                DbConfig::Postgres { database, .. } => database.clone(),
                _ => "unknown".to_string(),
            };
            self.passwords
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((
                    bound.clone(),
                    password.map(|secret| secret.expose_secret().to_string()),
                ));
            Ok(TableDetailsBoundConnection::boxed(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                &bound,
            ))
        }

        fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
            Ok(())
        }

        fn with_database(&self, config: &DbConfig, database: &str) -> Option<DbConfig> {
            match config {
                DbConfig::Postgres {
                    use_uri,
                    uri,
                    host,
                    port,
                    user,
                    database: _,
                    ssl_mode,
                    ssl_root_cert_path,
                    ssl_client_cert_path,
                    ssl_client_key_path,
                    ssh_tunnel,
                    ssh_tunnel_profile_id,
                } => Some(DbConfig::Postgres {
                    use_uri: *use_uri,
                    uri: uri.clone(),
                    host: host.clone(),
                    port: *port,
                    user: user.clone(),
                    database: database.to_string(),
                    ssl_mode: ssl_mode.clone(),
                    ssl_root_cert_path: ssl_root_cert_path.clone(),
                    ssl_client_cert_path: ssl_client_cert_path.clone(),
                    ssl_client_key_path: ssl_client_key_path.clone(),
                    ssh_tunnel: ssh_tunnel.clone(),
                    ssh_tunnel_profile_id: *ssh_tunnel_profile_id,
                }),
                _ => None,
            }
        }
    }

    fn new_per_database_manager_with_driver(
        primary: Arc<dyn Connection>,
    ) -> (ConnectionManager, ConnectionProfile) {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let mut manager = ConnectionManager::new(HashMap::new());
        manager
            .drivers
            .insert("postgres".to_string(), PerDatabaseSwitchDriver::postgres());
        connect_profile_with_schema(
            &mut manager,
            &profile,
            primary,
            Some(relational_schema_with_current_database("app")),
        );
        (manager, profile)
    }

    fn noop_secret_store() -> Arc<RwLock<Box<dyn SecretStore>>> {
        Arc::new(RwLock::new(Box::new(NoopSecretStore)))
    }

    // --- Password resolution when switching databases (#832) ---

    const SWITCH_ENV_PASSWORD_VAR: &str = "DBFLUX_TEST_832_ENV_PASSWORD";
    const SWITCH_ENV_SUBPROCESS_FLAG: &str = "DBFLUX_TEST_832_SUBPROCESS";
    const SWITCH_ENV_PASSWORD_VALUE: &str = "env-resolved-password";
    const KEYRING_PASSWORD_VALUE: &str = "keyring-stored-password";

    /// `(bound database, password)` pair the recording driver received.
    type ConnectCall = (String, Option<String>);
    type RecordedConnects = Arc<Mutex<Vec<ConnectCall>>>;

    struct FixedSecretStore(&'static str);

    impl SecretStore for FixedSecretStore {
        fn is_available(&self) -> bool {
            true
        }

        fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
            Ok(Some(SecretString::from(self.0.to_string())))
        }

        fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
            Ok(())
        }

        fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
            Ok(())
        }
    }

    fn fixed_secret_store() -> Arc<RwLock<Box<dyn SecretStore>>> {
        Arc::new(RwLock::new(Box::new(FixedSecretStore(
            KEYRING_PASSWORD_VALUE,
        ))))
    }

    /// A keyring that fails every read, for proving a switch refuses to
    /// reconnect when it cannot prove who it connects as.
    struct FailingSecretStore;

    impl SecretStore for FailingSecretStore {
        fn is_available(&self) -> bool {
            true
        }

        fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
            Err(DbError::ValueResolutionFailed(
                "keyring is locked".to_string(),
            ))
        }

        fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
            Ok(())
        }

        fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
            Ok(())
        }
    }

    fn failing_secret_store() -> Arc<RwLock<Box<dyn SecretStore>>> {
        Arc::new(RwLock::new(Box::new(FailingSecretStore)))
    }

    /// Connects a profile (with an optional `password` value ref) against the
    /// recording per-database driver and returns the connection record.
    fn switch_manager_with(
        password_ref: Option<ValueRef>,
        save_password: bool,
    ) -> (ConnectionManager, ConnectionProfile, RecordedConnects) {
        let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        profile.save_password = save_password;
        if let Some(value_ref) = password_ref {
            profile.value_refs.insert("password".to_string(), value_ref);
        }

        let (driver, recorded) = PerDatabaseSwitchDriver::recording();
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.drivers.insert("postgres".to_string(), driver);

        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::ConnectionPerDatabase, "app");
        connect_profile_with_schema(
            &mut manager,
            &profile,
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        (manager, profile, recorded)
    }

    fn switch_manager_with_password_ref(
        password_ref: Option<ValueRef>,
    ) -> (ConnectionManager, ConnectionProfile, RecordedConnects) {
        switch_manager_with(password_ref, true)
    }

    fn recorded_connect_calls(recorded: &RecordedConnects) -> Vec<ConnectCall> {
        recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Runs `test_name` in a fresh test-binary subprocess so per-test
    /// environment changes never touch this process (no unsafe set_var).
    fn run_isolated_switch_test(
        test_name: &str,
        configure: &dyn Fn(&mut std::process::Command),
    ) -> std::process::Output {
        let mut command =
            std::process::Command::new(std::env::current_exe().expect("current test binary path"));
        command
            .args([test_name, "--exact", "--nocapture"])
            .env(SWITCH_ENV_SUBPROCESS_FLAG, "1");
        configure(&mut command);

        command.output().expect("spawn subprocess test binary")
    }

    /// Requires evidence that exactly one child test ran and passed: libtest
    /// exits 0 when `--exact` matches no test, so exit status alone would let
    /// a renamed test pass silently.
    fn assert_isolated_switch_test_passes(
        test_name: &str,
        configure: &dyn Fn(&mut std::process::Command),
    ) {
        let output = run_isolated_switch_test(test_name, configure);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed; 0 failed"),
            "expected exactly one child test to run and passed:\n--- stdout ---\n{stdout}\n--- stderr ---\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn switch_database_literal_password_overrides_stored_keyring() {
        let (manager, profile, recorded) =
            switch_manager_with_password_ref(Some(ValueRef::literal("literal-password")));

        let params = manager
            .prepare_switch_database(profile.id, "analytics", &fixed_secret_store())
            .expect("prepare switch should succeed");
        assert_eq!(params.database, "analytics");

        params
            .execute()
            .expect("execute should use the literal password ref over the keyring");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "analytics".to_string(),
                Some("literal-password".to_string())
            )]
        );
    }

    #[test]
    fn isolated_switch_helper_rejects_exact_name_drift() {
        let outcome = std::panic::catch_unwind(|| {
            assert_isolated_switch_test_passes(
                "connection::manager::tests::no_such_exact_test_name",
                &|_| {},
            );
        });

        assert!(
            outcome.is_err(),
            "helper must fail when the exact name matches zero child tests"
        );
    }

    #[test]
    fn switch_database_env_password_uses_environment_value() {
        if std::env::var(SWITCH_ENV_SUBPROCESS_FLAG).is_ok() {
            assert_env_password_switch_resolves_from_environment();
            return;
        }

        assert_isolated_switch_test_passes(
            "connection::manager::tests::switch_database_env_password_uses_environment_value",
            &|command| {
                command.env(SWITCH_ENV_PASSWORD_VAR, SWITCH_ENV_PASSWORD_VALUE);
            },
        );
    }

    /// Exercises the shared per-database path (`prepare_database_connection`)
    /// with no stored password at all, so only the environment can supply it.
    fn assert_env_password_switch_resolves_from_environment() {
        let (manager, profile, recorded) =
            switch_manager_with(Some(ValueRef::env(SWITCH_ENV_PASSWORD_VAR)), false);

        let params = manager
            .prepare_database_connection(profile.id, "analytics", &noop_secret_store())
            .expect("prepare database connection should succeed");

        params
            .execute()
            .expect("switch should resolve the password from the environment");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "analytics".to_string(),
                Some(SWITCH_ENV_PASSWORD_VALUE.to_string())
            )]
        );
    }

    #[test]
    fn switch_database_missing_env_password_fails_without_keyring_fallback() {
        if std::env::var(SWITCH_ENV_SUBPROCESS_FLAG).is_ok() {
            assert_missing_env_password_switch_fails();
            return;
        }

        assert_isolated_switch_test_passes(
            "connection::manager::tests::switch_database_missing_env_password_fails_without_keyring_fallback",
            &|command| {
                command.env_remove(SWITCH_ENV_PASSWORD_VAR);
            },
        );
    }

    fn assert_missing_env_password_switch_fails() {
        let (manager, profile, recorded) =
            switch_manager_with_password_ref(Some(ValueRef::env(SWITCH_ENV_PASSWORD_VAR)));

        let params = manager
            .prepare_switch_database(profile.id, "analytics", &fixed_secret_store())
            .expect("prepare switch should succeed");

        let Err(error) = params.execute() else {
            panic!(
                "missing env password must fail instead of falling back to the stored keyring password"
            );
        };

        assert!(
            error.contains(SWITCH_ENV_PASSWORD_VAR),
            "unexpected error: {error}"
        );
        assert!(error.contains("not set"), "unexpected error: {error}");
        assert!(
            recorded_connect_calls(&recorded).is_empty(),
            "driver must not be called when the password cannot be resolved"
        );
    }

    #[test]
    fn switch_database_dotenv_password_reads_the_file() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("db.env");
        std::fs::write(&path, "DB_PASSWORD=from-dotenv\n").expect("write dotenv");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .expect("restrict dotenv");
        }

        let (manager, profile, recorded) = switch_manager_with(
            Some(ValueRef::dotenv(path.to_string_lossy(), "DB_PASSWORD")),
            false,
        );

        let params = manager
            .prepare_database_connection(profile.id, "analytics", &noop_secret_store())
            .expect("prepare database connection should succeed");

        params
            .execute()
            .expect("switch should resolve the password from the dotenv file");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![("analytics".to_string(), Some("from-dotenv".to_string()))]
        );
    }

    #[test]
    fn switch_database_missing_dotenv_key_fails_without_keyring_fallback() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("absent.env");

        let (manager, profile, recorded) = switch_manager_with_password_ref(Some(
            ValueRef::dotenv(path.to_string_lossy(), "DB_PASSWORD"),
        ));

        let params = manager
            .prepare_switch_database(profile.id, "analytics", &fixed_secret_store())
            .expect("prepare switch should succeed");

        let Err(error) = params.execute() else {
            panic!("a missing dotenv file must fail instead of using the keyring password");
        };

        assert!(
            error.contains("does not exist"),
            "unexpected error: {error}"
        );
        assert!(
            recorded_connect_calls(&recorded).is_empty(),
            "driver must not be called when the password cannot be resolved"
        );
    }

    #[test]
    fn switch_database_file_password_reads_the_file() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("db-password");
        std::fs::write(&path, "from-secret-file\n").expect("write secret file");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                .expect("restrict secret file");
        }

        let (manager, profile, recorded) =
            switch_manager_with(Some(ValueRef::file(path.to_string_lossy(), None)), false);

        let params = manager
            .prepare_database_connection(profile.id, "analytics", &noop_secret_store())
            .expect("prepare database connection should succeed");

        params
            .execute()
            .expect("switch should resolve the password from the secret file");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "analytics".to_string(),
                Some("from-secret-file".to_string())
            )]
        );
    }

    #[test]
    fn switch_database_missing_secret_file_fails_without_keyring_fallback() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("absent");
        let path_text = path.to_string_lossy().into_owned();

        let (manager, profile, recorded) =
            switch_manager_with_password_ref(Some(ValueRef::file(path_text.clone(), None)));

        let params = manager
            .prepare_switch_database(profile.id, "analytics", &fixed_secret_store())
            .expect("prepare switch should succeed");

        let Err(error) = params.execute() else {
            panic!("a missing secret file must fail instead of using the keyring password");
        };

        assert!(
            error.contains(&format!("Secret file '{path_text}' does not exist")),
            "unexpected error: {error}"
        );
        assert!(
            recorded_connect_calls(&recorded).is_empty(),
            "driver must not be called when the password cannot be resolved"
        );
    }

    #[test]
    fn switch_database_provider_password_ref_fails_without_keyring_fallback() {
        let (manager, profile, recorded) =
            switch_manager_with_password_ref(Some(ValueRef::secret("stub", "db-pass", None)));

        let params = manager
            .prepare_switch_database(profile.id, "analytics", &fixed_secret_store())
            .expect("prepare switch should succeed");

        let Err(error) = params.execute() else {
            panic!(
                "provider-backed password ref must fail instead of falling back to the stored keyring password"
            );
        };

        assert!(
            error.contains("provider") && error.contains("analytics"),
            "unexpected error: {error}"
        );
        assert!(
            recorded_connect_calls(&recorded).is_empty(),
            "driver must not be called when the password cannot be resolved"
        );
    }

    #[test]
    fn switch_database_without_password_ref_uses_stored_keyring_password() {
        let (manager, profile, recorded) = switch_manager_with_password_ref(None);

        let params = manager
            .prepare_switch_database(profile.id, "analytics", &fixed_secret_store())
            .expect("prepare switch should succeed");

        params
            .execute()
            .expect("execute should use the stored keyring password");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "analytics".to_string(),
                Some(KEYRING_PASSWORD_VALUE.to_string())
            )]
        );
    }

    #[test]
    fn a_failed_keyring_read_fails_the_database_switch_instead_of_connecting_without_a_password() {
        let (manager, profile, recorded) = switch_manager_with(None, true);

        let params = manager
            .prepare_database_connection(profile.id, "analytics", &failing_secret_store())
            .expect("prepare database connection should succeed");

        let Err(error) = params.execute() else {
            panic!("a keyring read failure must fail the switch, not connect without a password");
        };

        assert!(
            error.contains("Failed to resolve password for database 'analytics'"),
            "unexpected error: {error}"
        );
        assert!(error.contains("keyring is locked"), "{error}");
        assert!(
            recorded_connect_calls(&recorded).is_empty(),
            "the driver must not be asked to connect without the password"
        );
    }

    // --- Region switch ---

    /// A connection bound to one cloud region, so region-switch tests can
    /// assert which region the driver actually connected to.
    struct RegionBoundConnection {
        metadata: DriverMetadata,
        region: String,
        reopening: Option<Arc<dyn DbDriver>>,
    }

    impl RegionBoundConnection {
        fn new(region: &str) -> Self {
            Self {
                metadata: postgres_metadata("test-region-switch"),
                region: region.to_string(),
                reopening: None,
            }
        }

        fn boxed(region: &str) -> Box<Self> {
            Box::new(Self::new(region))
        }

        fn arc(region: &str) -> Arc<Self> {
            Arc::new(Self::new(region))
        }
    }

    impl Connection for RegionBoundConnection {
        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        fn execute(&self, _req: &crate::QueryRequest) -> Result<crate::QueryResult, DbError> {
            Err(DbError::NotSupported("test connection".to_string()))
        }

        fn cancel(&self, _handle: &crate::QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }

        fn kind(&self) -> DbKind {
            DbKind::DynamoDB
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            SchemaLoadingStrategy::LazyPerDatabase
        }

        fn dialect(&self) -> &dyn crate::SqlDialect {
            &crate::DefaultSqlDialect
        }

        fn reopening_driver(&self) -> Option<Arc<dyn DbDriver>> {
            self.reopening.clone()
        }

        fn current_region(&self) -> Option<String> {
            Some(self.region.clone())
        }
    }

    /// A driver whose configs carry a region (`DbConfig::DynamoDB`) and that
    /// implements `with_region`, so region-switch tests exercise the real
    /// manager rules end to end.
    struct RegionSwitchDriver {
        metadata: DriverMetadata,
        form: &'static DriverFormDef,
        /// `(bound region, password)` pairs received by
        /// `connect_with_secrets`, so the region path can assert what the
        /// driver actually received.
        passwords: RecordedConnects,
    }

    impl RegionSwitchDriver {
        fn recording() -> (Arc<Self>, RecordedConnects) {
            let passwords = Arc::new(Mutex::new(Vec::new()));
            (
                Arc::new(Self {
                    metadata: postgres_metadata("test-region-switch"),
                    form: &TEST_FORM,
                    passwords: passwords.clone(),
                }),
                passwords,
            )
        }
    }

    impl DbDriver for RegionSwitchDriver {
        fn kind(&self) -> DbKind {
            DbKind::DynamoDB
        }

        fn metadata(&self) -> &DriverMetadata {
            &self.metadata
        }

        fn form_definition(&self) -> &DriverFormDef {
            self.form
        }

        fn driver_key(&self) -> crate::DriverKey {
            "builtin:test-region-switch".to_string()
        }

        fn build_config(&self, _values: &FormValues) -> Result<DbConfig, DbError> {
            Ok(DbConfig::default_dynamodb())
        }

        fn extract_values(&self, _config: &DbConfig) -> FormValues {
            FormValues::new()
        }

        fn connect_with_secrets(
            &self,
            profile: &ConnectionProfile,
            password: Option<&SecretString>,
            _ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn Connection>, DbError> {
            let region = match &profile.config {
                DbConfig::DynamoDB { region, .. } => region.clone(),
                _ => "unknown".to_string(),
            };
            self.passwords
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((
                    region.clone(),
                    password.map(|secret| secret.expose_secret().to_string()),
                ));
            Ok(RegionBoundConnection::boxed(&region))
        }

        fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
            Ok(())
        }

        fn with_region(&self, config: &DbConfig, region: &str) -> Option<DbConfig> {
            match config {
                DbConfig::DynamoDB {
                    profile,
                    endpoint,
                    table,
                    ..
                } => Some(DbConfig::DynamoDB {
                    region: region.to_string(),
                    profile: profile.clone(),
                    endpoint: endpoint.clone(),
                    table: table.clone(),
                }),
                _ => None,
            }
        }
    }

    /// Connects a region-carrying profile against the region-switch driver
    /// and returns the connection record, mirroring
    /// `switch_manager_with` for the database path.
    fn region_switch_manager(
        save_password: bool,
    ) -> (ConnectionManager, ConnectionProfile, RecordedConnects) {
        let mut profile = ConnectionProfile::new("aws", DbConfig::default_dynamodb());
        profile.save_password = save_password;

        let (driver, recorded) = RegionSwitchDriver::recording();
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.drivers.insert("dynamodb".to_string(), driver);

        connect_profile_with_schema(
            &mut manager,
            &profile,
            RegionBoundConnection::arc("us-east-1"),
            None,
        );

        (manager, profile, recorded)
    }

    #[test]
    fn prepare_switch_region_refuses_a_driver_without_the_region_hook() {
        let (manager, profile, _recorded) = switch_manager_with_password_ref(None);

        let Err(error) =
            manager.prepare_switch_region(profile.id, "eu-west-1", &noop_secret_store())
        else {
            panic!("a driver without with_region must refuse a region switch");
        };

        assert!(error.contains("TestPG"), "unexpected error: {error}");
        assert!(error.contains("does not support region switching"));
    }

    #[test]
    fn prepare_switch_region_prefers_the_driver_the_connection_reopens_with() {
        let (mut manager, profile, _recorded) = region_switch_manager(false);
        let (driver, _recorded) = RegionSwitchDriver::recording();
        manager.drivers.clear();
        let mut connection = RegionBoundConnection::new("us-east-1");
        connection.reopening = Some(driver);
        manager
            .connections_mut()
            .get_mut(&profile.id)
            .expect("connected")
            .connection = Arc::new(connection);

        let params = manager
            .prepare_switch_region(profile.id, "eu-west-1", &noop_secret_store())
            .expect("the connection brings its own driver");

        assert_eq!(params.region, "eu-west-1");
    }

    #[test]
    fn prepare_switch_region_refuses_the_region_already_in_use() {
        let (manager, profile, _recorded) = region_switch_manager(true);

        let Err(error) =
            manager.prepare_switch_region(profile.id, "us-east-1", &noop_secret_store())
        else {
            panic!("the region the connection already reaches must be refused");
        };

        assert!(error.contains("us-east-1"), "unexpected error: {error}");
    }

    #[test]
    fn a_failed_keyring_read_fails_the_region_switch_instead_of_connecting_without_a_password() {
        let (manager, profile, recorded) = region_switch_manager(true);

        let params = manager
            .prepare_switch_region(profile.id, "eu-west-1", &failing_secret_store())
            .expect("prepare switch should succeed");

        let Err(error) = params.execute() else {
            panic!("a keyring read failure must fail the switch, not connect without a password");
        };

        assert!(
            error.contains("Failed to resolve password for region 'eu-west-1'"),
            "unexpected error: {error}"
        );
        assert!(error.contains("keyring is locked"), "{error}");
        assert!(
            recorded_connect_calls(&recorded).is_empty(),
            "the driver must not be asked to connect without the password"
        );
    }

    #[test]
    fn switch_region_params_carry_the_rewritten_config_and_keep_the_credential_source() {
        let (manager, profile, recorded) = region_switch_manager(true);

        let params = manager
            .prepare_switch_region(profile.id, "eu-west-1", &fixed_secret_store())
            .expect("prepare switch should succeed");

        let DbConfig::DynamoDB {
            region,
            profile: aws_profile,
            endpoint,
            table,
        } = &params.new_profile.config
        else {
            panic!("region switch must keep the config shape");
        };
        assert_eq!(region, "eu-west-1");
        assert!(aws_profile.is_none() && endpoint.is_none() && table.is_none());
        assert_eq!(params.region, "eu-west-1");

        let result = params
            .execute()
            .expect("execute should use the stored keyring password");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "eu-west-1".to_string(),
                Some(KEYRING_PASSWORD_VALUE.to_string())
            )]
        );
        assert_eq!(result.profile_id, profile.id);
        let DbConfig::DynamoDB { region, .. } = &result.original_profile.config else {
            panic!("the original profile must keep its config shape");
        };
        assert_eq!(region, "us-east-1");
    }

    #[test]
    fn apply_switch_region_refuses_a_switch_prepared_before_the_connection_was_replaced() {
        let (mut manager, profile, _recorded) = region_switch_manager(true);
        let profile_id = profile.id;

        // The switch is prepared against the connection as it is now ...
        let stale = manager
            .prepare_switch_region(profile_id, "eu-west-1", &noop_secret_store())
            .expect("prepare the stale switch should succeed");

        // ... and the connection is replaced while it reconnects.
        let replacement = manager
            .prepare_switch_region(profile_id, "ap-south-1", &noop_secret_store())
            .expect("prepare the replacement switch")
            .execute()
            .expect("execute the replacement");
        assert!(manager.apply_switch_region(
            profile_id,
            replacement.original_profile,
            replacement.connection,
            replacement.schema,
            replacement.session_generation,
        ));

        let stale_result = stale.execute().expect("the stale reconnect still succeeds");
        assert!(
            !manager.apply_switch_region(
                profile_id,
                stale_result.original_profile,
                stale_result.connection,
                stale_result.schema,
                stale_result.session_generation,
            ),
            "a switch prepared before the connection was replaced must be refused"
        );

        let connected = manager
            .connections
            .get(&profile_id)
            .expect("the profile stays connected");
        assert_eq!(
            connected.connection.current_region().as_deref(),
            Some("ap-south-1"),
            "the refused switch must not replace the newer connection"
        );
    }

    #[test]
    fn apply_switch_region_refuses_a_switch_for_a_disconnected_profile() {
        let (mut manager, profile, _recorded) = region_switch_manager(true);
        let profile_id = profile.id;

        let params = manager
            .prepare_switch_region(profile_id, "eu-west-1", &noop_secret_store())
            .expect("prepare switch should succeed");

        let _teardown = manager.disconnect(profile_id);

        let result = params.execute().expect("the reconnect still succeeds");
        assert!(
            !manager.apply_switch_region(
                profile_id,
                result.original_profile,
                result.connection,
                result.schema,
                result.session_generation,
            ),
            "a switch for a disconnected profile must be refused"
        );
        assert!(
            !manager.connections.contains_key(&profile_id),
            "a refused switch must not reconnect the profile"
        );
    }

    #[test]
    fn apply_switch_region_replaces_the_connection_and_fences_the_previous_session() {
        let mut profile = ConnectionProfile::new("aws", DbConfig::default_dynamodb());
        profile.read_only_flag = true;
        profile.save_password = true;
        let profile_id = profile.id;

        let (driver, _recorded) = RegionSwitchDriver::recording();
        let mut manager = ConnectionManager::new(HashMap::new());
        manager.drivers.insert("dynamodb".to_string(), driver);
        manager.add_connection(
            profile.clone(),
            RegionBoundConnection::arc("us-east-1"),
            None,
            None,
            false,
            WritePrivilege::Writable,
        );

        let policy = |manager: &ConnectionManager| {
            let connected = manager
                .connections
                .get(&profile_id)
                .expect("profile is connected");
            (connected.mutation_policy, connected.read_only_reason)
        };
        assert_eq!(
            policy(&manager),
            (
                MutationPolicy::ReadOnly,
                Some(ReadOnlyReason::ProfileSetting)
            ),
            "connecting a read-only profile resolves to ReadOnly"
        );
        let generation_before = manager
            .session_generations
            .get(&profile_id)
            .copied()
            .expect("connecting assigns a session generation");

        let params = manager
            .prepare_switch_region(profile_id, "eu-west-1", &noop_secret_store())
            .expect("prepare switch should succeed");
        let result = params.execute().expect("execute should succeed");

        assert!(manager.apply_switch_region(
            profile_id,
            result.original_profile,
            result.connection,
            result.schema,
            result.session_generation,
        ));

        assert_eq!(
            policy(&manager),
            (
                MutationPolicy::ReadOnly,
                Some(ReadOnlyReason::ProfileSetting)
            ),
            "switching regions keeps the profile read-only"
        );
        let connected = manager
            .connections
            .get(&profile_id)
            .expect("profile stays connected");
        assert_eq!(
            connected.profile.id, profile_id,
            "the stored profile is the original one"
        );
        let DbConfig::DynamoDB { region, .. } = &connected.profile.config else {
            panic!("the stored profile must keep its config shape");
        };
        assert_eq!(
            region, "us-east-1",
            "the profile on record keeps its saved region"
        );
        assert_eq!(
            connected.connection.current_region().as_deref(),
            Some("eu-west-1"),
            "the live connection now reaches the requested region"
        );
        let generation_after = manager
            .session_generations
            .get(&profile_id)
            .copied()
            .expect("switching regions assigns a session generation");
        assert!(
            generation_after > generation_before,
            "switching regions must hand out a fresh session generation"
        );
    }

    // --- Passwords supplied at connect time for an unsaved password ---

    const PROMPTED_PASSWORD_VALUE: &str = "prompted-password";

    #[test]
    fn per_database_connection_reuses_the_session_password() {
        let (mut manager, profile, recorded) = switch_manager_with(None, false);
        manager.set_session_password(profile.id, SecretString::from(PROMPTED_PASSWORD_VALUE));

        manager
            .prepare_database_connection(profile.id, "analytics", &noop_secret_store())
            .expect("prepare database connection should succeed")
            .execute()
            .expect("per-database connection should succeed");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "analytics".to_string(),
                Some(PROMPTED_PASSWORD_VALUE.to_string())
            )]
        );
    }

    #[test]
    fn switch_database_reuses_the_session_password() {
        let (mut manager, profile, recorded) = switch_manager_with(None, false);
        manager.set_session_password(profile.id, SecretString::from(PROMPTED_PASSWORD_VALUE));

        manager
            .prepare_switch_database(profile.id, "analytics", &noop_secret_store())
            .expect("prepare switch should succeed")
            .execute()
            .expect("switch should succeed");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![(
                "analytics".to_string(),
                Some(PROMPTED_PASSWORD_VALUE.to_string())
            )]
        );
    }

    #[test]
    fn session_password_is_dropped_when_the_profile_disconnects() {
        let (mut manager, profile, recorded) = switch_manager_with(None, false);
        manager.set_session_password(profile.id, SecretString::from(PROMPTED_PASSWORD_VALUE));

        if let Some(teardown) = manager.disconnect(profile.id) {
            teardown.join().expect("teardown thread").expect("teardown");
        }
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::ConnectionPerDatabase, "app");
        connect_profile_with_schema(
            &mut manager,
            &profile,
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        manager
            .prepare_database_connection(profile.id, "analytics", &noop_secret_store())
            .expect("prepare database connection should succeed")
            .execute()
            .expect("per-database connection should succeed");

        assert_eq!(
            recorded_connect_calls(&recorded),
            vec![("analytics".to_string(), None)]
        );
    }

    #[test]
    fn session_password_is_dropped_when_every_connection_closes_at_shutdown() {
        let (mut manager, profile, _recorded) = switch_manager_with(None, false);
        manager.set_session_password(profile.id, SecretString::from(PROMPTED_PASSWORD_VALUE));
        assert!(manager.session_password(profile.id).is_some());

        let shutdown = crate::ShutdownCoordinator::new();
        shutdown.set_phase(crate::ShutdownPhase::CancellingTasks);
        for teardown in manager.close_all_connections(&shutdown) {
            teardown.join().expect("teardown thread").expect("teardown");
        }

        assert!(manager.session_password(profile.id).is_none());
    }

    #[test]
    fn session_password_requires_a_live_connection() {
        let mut manager = ConnectionManager::new(HashMap::new());
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());

        manager.set_session_password(profile.id, SecretString::from(PROMPTED_PASSWORD_VALUE));

        assert!(manager.session_password(profile.id).is_none());
    }

    #[test]
    fn connect_uses_the_provided_password_instead_of_the_keyring() {
        let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        profile.save_password = false;
        let (driver, recorded) = PerDatabaseSwitchDriver::recording();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(fixed_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: Some(SecretString::from(PROMPTED_PASSWORD_VALUE)),
        };
        params.execute(None).expect("connect should succeed");

        let calls = recorded_connect_calls(&recorded);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.as_deref(), Some(PROMPTED_PASSWORD_VALUE));
    }

    #[test]
    fn connect_accepts_an_empty_provided_password() {
        let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        profile.save_password = false;
        let (driver, recorded) = PerDatabaseSwitchDriver::recording();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(fixed_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: Some(SecretString::from(String::new())),
        };
        params.execute(None).expect("connect should succeed");

        let calls = recorded_connect_calls(&recorded);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.as_deref(), Some(""));
    }

    #[test]
    fn connect_without_a_provided_password_keeps_the_saved_password() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let (driver, recorded) = PerDatabaseSwitchDriver::recording();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(fixed_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: None,
        };
        params.execute(None).expect("connect should succeed");

        let calls = recorded_connect_calls(&recorded);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.as_deref(), Some(KEYRING_PASSWORD_VALUE));
    }

    #[test]
    fn connect_fails_with_the_keyring_error_when_the_saved_password_cannot_be_read() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let (driver, recorded) = PerDatabaseSwitchDriver::recording_with_password();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(failing_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: None,
        };
        let error = match params.execute(None) {
            Ok(_) => panic!("a locked keyring must fail the connect"),
            Err(error) => error,
        };

        assert!(
            error.starts_with(
                "Could not read the password from the system keyring (it may be locked): "
            ),
            "unexpected error: {error}"
        );
        assert!(
            error.contains("keyring is locked"),
            "unexpected error: {error}"
        );
        assert!(recorded_connect_calls(&recorded).is_empty());
    }

    #[test]
    fn connect_for_a_driver_without_a_password_ignores_a_failing_keyring() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let (driver, recorded) = PerDatabaseSwitchDriver::recording();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(failing_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: None,
        };
        params.execute(None).expect("connect should succeed");

        let calls = recorded_connect_calls(&recorded);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1, None);
    }

    #[test]
    fn connect_with_a_provided_password_does_not_read_a_failing_keyring() {
        let profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        let (driver, recorded) = PerDatabaseSwitchDriver::recording();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(failing_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: Some(SecretString::from(PROMPTED_PASSWORD_VALUE)),
        };
        params.execute(None).expect("connect should succeed");

        let calls = recorded_connect_calls(&recorded);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.as_deref(), Some(PROMPTED_PASSWORD_VALUE));
    }

    #[test]
    fn connect_without_a_saved_password_does_not_read_a_failing_keyring() {
        let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        profile.save_password = false;
        let (driver, recorded) = PerDatabaseSwitchDriver::recording();

        let params = ConnectProfileParams {
            profile,
            driver,
            secret_store: Some(failing_secret_store()),
            ssh_secret: None,
            proxy: None,
            password_override: None,
        };
        params.execute(None).expect("connect should succeed");

        let calls = recorded_connect_calls(&recorded);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1, None);
    }

    #[test]
    fn table_details_fence_applies_details_and_dependents_for_current_session() {
        // SingleDatabase strategy: the primary connection serves every table.
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main");
        let (mut manager, profile) = new_manager_with_connection(primary);

        let params = manager
            .prepare_fetch_table_details_fenced(profile.id, "main", None, "users")
            .expect("prepare should succeed for a connected profile");
        assert_eq!(params.database(), "main");
        assert_eq!(params.schema(), None);
        assert_eq!(params.table(), "users");

        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(fetched.profile_id(), profile.id);
        assert_eq!(fetched.database(), "main");
        assert_eq!(fetched.table(), "users");

        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Applied
        );

        let cached = manager
            .get_table_details(profile.id, "main", None, "users")
            .expect("applied details should be cached");
        let hints = cached
            .storage_hints
            .as_ref()
            .expect("the fake marks the serving connection");
        assert_eq!(hints[0].label, "bound-main");

        let dependents = manager
            .connections
            .get(&profile.id)
            .expect("still connected")
            .dependents("main", None, "users");
        assert_eq!(dependents.len(), 1);
        assert_eq!(dependents[0].qualified_name, "main.users");

        let error =
            match manager.prepare_fetch_table_details_fenced(profile.id, "main", None, "users") {
                Ok(_) => panic!("expected prepare to fail for cached details"),
                Err(error) => error,
            };
        assert_eq!(error, TableDetailsPrepareError::AlreadyCached);
    }

    #[test]
    fn table_details_invalidation_fences_only_the_exact_key() {
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::SingleDatabase, "main");
        let (mut manager, profile) = new_manager_with_connection(primary);
        let old = manager
            .prepare_fetch_table_details_fenced(profile.id, "main", Some("public"), "users")
            .expect("old request");
        let sibling = manager
            .prepare_fetch_table_details_fenced(profile.id, "main", Some("sales"), "users")
            .expect("sibling request");
        let other_database = manager
            .prepare_fetch_table_details_fenced(profile.id, "other", Some("public"), "users")
            .expect("other database request");
        let late = manager
            .prepare_fetch_table_details_fenced(profile.id, "main", Some("public"), "users")
            .expect("late request")
            .execute()
            .expect("late fetch");
        let initial = old.execute().expect("fetch initial");
        assert_eq!(
            manager.apply_fetched_table_details(initial),
            ApplyFetchOutcome::Applied
        );
        assert!(manager.invalidate_table_details(profile.id, "main", Some("public"), "users"));
        assert!(
            manager
                .get_table_details(profile.id, "main", Some("public"), "users")
                .is_none()
        );
        assert!(
            manager
                .connections
                .get(&profile.id)
                .expect("connected")
                .dependents("main", Some("public"), "users")
                .is_empty()
        );
        let fresh = manager
            .prepare_fetch_table_details_fenced(profile.id, "main", Some("public"), "users")
            .expect("refresh should bypass old cache");
        assert_eq!(
            manager.apply_fetched_table_details(sibling.execute().expect("sibling fetch")),
            ApplyFetchOutcome::Applied
        );
        assert_eq!(
            manager.apply_fetched_table_details(other_database.execute().expect("other fetch")),
            ApplyFetchOutcome::Applied
        );
        assert_eq!(
            manager.apply_fetched_table_details(fresh.execute().expect("fresh fetch")),
            ApplyFetchOutcome::Applied
        );
        assert_eq!(
            manager.apply_fetched_table_details(late),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );
        assert!(
            manager
                .get_table_details(profile.id, "main", Some("sales"), "users")
                .is_some()
        );
        assert!(
            manager
                .get_table_details(profile.id, "other", Some("public"), "users")
                .is_some()
        );
    }

    #[test]
    fn table_details_fence_prepare_reports_typed_missing_target() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );

        let error = match manager.prepare_fetch_table_details_fenced(
            profile.id,
            "analytics",
            None,
            "users",
        ) {
            Ok(_) => panic!("expected prepare to fail for an unprepared per-database target"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            TableDetailsPrepareError::PendingDatabaseConnection {
                database: "analytics".to_string()
            }
        );
        assert!(
            manager
                .get_table_details(profile.id, "analytics", None, "users")
                .is_none()
        );
    }

    #[test]
    fn table_details_fence_apply_rejects_result_after_reconnect() {
        let first =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::LazyPerDatabase, "first");
        let (mut manager, profile) = new_manager_with_connection(first);

        let params = manager
            .prepare_fetch_table_details_fenced(profile.id, "app", None, "users")
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        let second =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::LazyPerDatabase, "second");
        connect_profile(&mut manager, &profile, second);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        assert!(
            manager
                .get_table_details(profile.id, "app", None, "users")
                .is_none()
        );
        assert!(
            manager
                .connections
                .get(&profile.id)
                .expect("reconnected")
                .dependents("app", None, "users")
                .is_empty()
        );
    }

    #[test]
    fn table_details_fence_apply_rejects_old_result_when_session_arc_is_reused() {
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::LazyPerDatabase, "primary");
        let (mut manager, profile) = new_manager_with_connection(primary.clone());

        let params = manager
            .prepare_fetch_table_details_fenced(profile.id, "app", None, "users")
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        // Same connection object reconnected: only generation fencing can
        // reject the old completion.
        connect_profile(&mut manager, &profile, primary);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        assert!(
            manager
                .get_table_details(profile.id, "app", None, "users")
                .is_none()
        );
    }

    #[test]
    fn table_details_fence_apply_rejects_result_after_invalidation() {
        let primary =
            TableDetailsBoundConnection::new(SchemaLoadingStrategy::LazyPerDatabase, "primary");
        let (mut manager, profile) = new_manager_with_connection(primary);

        let params = manager
            .prepare_fetch_table_details_fenced(profile.id, "app", None, "users")
            .expect("prepare should succeed");

        // Bumping the revision without any cached schema is enough.
        assert!(
            manager
                .invalidate_database_schema(profile.id, "app")
                .is_none()
        );

        let fetched = params.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );
        assert!(
            manager
                .get_table_details(profile.id, "app", None, "users")
                .is_none()
        );
    }

    #[test]
    fn table_details_fence_apply_rejects_after_target_slot_replacement() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "analytics",
            ),
            None,
        );

        let params = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("a prepared non-primary slot must be usable");

        // Replace the slot with a different connection before the fetch applies.
        assert!(manager.remove_database_connection(profile.id, "analytics"));
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "replacement",
            ),
            None,
        );

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        assert!(
            manager
                .get_table_details(profile.id, "analytics", None, "users")
                .is_none()
        );
    }

    #[test]
    fn guarded_connection_install_reaches_slot_without_touching_active_context() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        manager.set_active_database(profile.id, Some("app".to_string()));
        let primary = manager
            .connections
            .get(&profile.id)
            .expect("connected")
            .connection
            .clone();

        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed for a missing target");
        assert_eq!(install.profile_id(), profile.id);
        assert_eq!(install.database(), "analytics");

        let installed = install.execute().expect("execute should succeed");
        assert_eq!(installed.profile_id(), profile.id);
        assert_eq!(installed.database(), "analytics");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Installed
        );

        let connected = manager
            .connections
            .get(&profile.id)
            .expect("still connected");
        let slot = connected
            .database_connection("analytics")
            .expect("target slot installed");
        assert!(
            slot.schema.is_some(),
            "the opened connection's schema lands in the slot"
        );
        assert!(
            Arc::ptr_eq(&connected.connection, &primary),
            "the primary connection is untouched"
        );
        assert_eq!(
            manager.get_active_database(profile.id),
            Some("app".to_string()),
            "active browsing context unchanged"
        );
    }

    #[test]
    fn guarded_connection_install_rejects_result_after_reconnect() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_per_database_manager_with_driver(primary.clone());

        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        // Same connection object reconnected: only generation fencing can
        // reject the old completion.
        connect_profile(&mut manager, &profile, primary);

        let installed = install.execute().expect("old install still executes");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Rejected(StaleInstallReason::ConnectionReplaced)
        );
        assert!(
            manager
                .connections
                .get(&profile.id)
                .expect("reconnected")
                .database_connection("analytics")
                .is_none()
        );
    }

    #[test]
    fn guarded_connection_install_rejects_result_after_disconnect() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));

        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed before disconnect");

        manager.disconnect(profile.id);

        let installed = install.execute().expect("old install still executes");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Rejected(StaleInstallReason::ProfileDisconnected)
        );
    }

    #[test]
    fn guarded_connection_install_rejects_result_after_invalidation() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));

        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed");

        // Bumping the revision without any cached schema is enough.
        assert!(
            manager
                .invalidate_database_schema(profile.id, "app")
                .is_none()
        );

        let installed = install.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Rejected(StaleInstallReason::RequestInvalidated)
        );
        assert!(
            manager
                .connections
                .get(&profile.id)
                .expect("connected")
                .database_connection("analytics")
                .is_none()
        );
    }

    #[test]
    fn guarded_connection_install_does_not_overwrite_intervening_slot() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));

        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed");

        // Another task installs a slot for the same target first.
        let newer: Arc<dyn Connection> = BoundPerDatabaseConnection::new("analytics");
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            newer.clone(),
            Some(relational_schema_with_current_database("analytics")),
        );

        let installed = install.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Rejected(StaleInstallReason::TargetSlotReplaced)
        );

        let connected = manager.connections.get(&profile.id).expect("connected");
        let slot = connected
            .database_connection("analytics")
            .expect("the newer slot survives");
        assert!(
            Arc::ptr_eq(&slot.connection, &newer),
            "the newer slot was not overwritten"
        );
        assert_eq!(
            slot.schema
                .as_ref()
                .and_then(|schema| schema.current_database()),
            Some("analytics")
        );
    }

    #[test]
    fn guarded_connection_prepare_rejects_existing_slot_and_missing_profile() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            BoundPerDatabaseConnection::new("analytics"),
            None,
        );

        let slot_error = expect_prepare_error(manager.prepare_database_connection_guarded(
            profile.id,
            "analytics",
            &noop_secret_store(),
        ));
        assert!(
            slot_error.contains("Already connected"),
            "unexpected error: {slot_error}"
        );

        let missing_error = expect_prepare_error(manager.prepare_database_connection_guarded(
            Uuid::new_v4(),
            "analytics",
            &noop_secret_store(),
        ));
        assert!(
            missing_error.contains("not connected"),
            "unexpected error: {missing_error}"
        );
    }

    // --- Slot revision ledger: per-database ABA correction ---

    #[test]
    fn slot_revision_guarded_install_rejects_after_remove_reinstall_aba() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));

        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed for a missing target");

        // Another task installs the target and it is removed again before
        // the old completion applies: a bare slot-presence check cannot see
        // this cycle.
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            BoundPerDatabaseConnection::new("analytics"),
            None,
        );
        assert!(manager.remove_database_connection(profile.id, "analytics"));

        let installed = install.execute().expect("old install still executes");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Rejected(StaleInstallReason::TargetSlotReplaced),
            "an add/remove cycle for the same target must reject the old install"
        );
        assert!(
            manager
                .connections
                .get(&profile.id)
                .expect("connected")
                .database_connection("analytics")
                .is_none()
        );
    }

    #[test]
    fn slot_revision_fenced_details_reject_same_arc_remove_reinstall() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );
        let analytics = TableDetailsBoundConnection::new(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            "analytics",
        );
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            analytics.clone(),
            None,
        );

        let params = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("a prepared slot must be usable");

        // Remove and reinstall the very same connection Arc: pointer identity
        // alone cannot fence this ABA cycle.
        assert!(manager.remove_database_connection(profile.id, "analytics"));
        manager.add_database_connection(profile.id, "analytics".to_string(), analytics, None);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced),
            "same-Arc slot remove/reinstall must reject the old details"
        );
        assert!(
            manager
                .get_table_details(profile.id, "analytics", None, "users")
                .is_none()
        );
    }

    #[test]
    fn slot_revision_explicit_schema_rejects_same_arc_remove_reinstall() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_manager_with_connection_and_schema(
            primary,
            Some(relational_schema_with_current_database("app")),
        );
        let analytics = BoundPerDatabaseConnection::new("analytics");
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            analytics.clone(),
            None,
        );

        let params = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("a prepared slot must be usable");

        // Same connection Arc reinstalled: only the slot revision can fence
        // this cycle.
        assert!(manager.remove_database_connection(profile.id, "analytics"));
        manager.add_database_connection(profile.id, "analytics".to_string(), analytics, None);

        let fetched = params.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced),
            "same-Arc slot remove/reinstall must reject the old schema"
        );
        assert!(
            manager
                .get_database_schema(profile.id, "analytics")
                .is_none()
        );
    }

    #[test]
    fn target_refresh_invalidation_preserves_other_database_fetch() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        for database in ["analytics", "reporting"] {
            manager.add_database_connection(
                profile.id,
                database.to_string(),
                TableDetailsBoundConnection::new(
                    SchemaLoadingStrategy::ConnectionPerDatabase,
                    database,
                ),
                None,
            );
        }
        let list = manager
            .prepare_fetch_database_list(profile.id)
            .expect("list prepared");
        let analytics_details = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("analytics details prepared");
        let reporting_details = manager
            .prepare_fetch_table_details_fenced(profile.id, "reporting", None, "users")
            .expect("reporting details prepared");
        let analytics = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("analytics prepared");
        let reporting = manager
            .prepare_fetch_explicit_database_schema(profile.id, "reporting")
            .expect("reporting prepared");
        manager.invalidate_database_schema_target(profile.id, "analytics");
        assert!(matches!(
            manager.apply_fetch_explicit_database_schema(
                analytics.execute().expect("analytics fetch")
            ),
            ApplyFetchOutcome::Rejected(_)
        ));
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(
                reporting.execute().expect("reporting fetch")
            ),
            ApplyFetchOutcome::Applied,
            "refresh of analytics must not invalidate reporting"
        );
        assert!(matches!(
            manager.apply_fetched_table_details(
                analytics_details.execute().expect("analytics details")
            ),
            ApplyFetchOutcome::Rejected(_)
        ));
        assert_eq!(
            manager.apply_fetched_table_details(
                reporting_details.execute().expect("reporting details")
            ),
            ApplyFetchOutcome::Applied
        );
        assert_eq!(
            manager.apply_fetch_database_list(list.execute().expect("list fetch")),
            ApplyFetchOutcome::Applied
        );
    }

    #[test]
    fn refreshed_views_reject_replaced_target_without_invalidating_sibling() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        let target = TableDetailsBoundConnection::new(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            "analytics",
        );
        manager.add_database_connection(profile.id, "analytics".into(), target.clone(), None);
        manager.add_database_connection(
            profile.id,
            "reporting".into(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "reporting",
            ),
            None,
        );
        let old = manager
            .prepare_refresh_views(profile.id, "analytics", "public")
            .expect("target refresh");
        let sibling = manager
            .prepare_refresh_views(profile.id, "reporting", "public")
            .expect("sibling refresh");
        let newer = manager
            .prepare_refresh_views(profile.id, "analytics", "public")
            .expect("newer refresh");
        assert_eq!(
            manager.apply_refreshed_views(newer.execute().expect("newer result")),
            ApplyFetchOutcome::Applied
        );
        assert_eq!(
            manager.apply_refreshed_views(old.execute().expect("older result")),
            ApplyFetchOutcome::Rejected(StaleFetchReason::RequestInvalidated)
        );
        let old = manager
            .prepare_refresh_views(profile.id, "analytics", "public")
            .expect("refresh before slot replacement");
        manager.remove_database_connection(profile.id, "analytics");
        manager.add_database_connection(profile.id, "analytics".into(), target, None);
        assert_eq!(
            manager.apply_refreshed_views(old.execute().expect("old result")),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        assert_eq!(
            manager.apply_refreshed_views(sibling.execute().expect("sibling result")),
            ApplyFetchOutcome::Applied
        );
    }

    #[test]
    fn executed_schema_and_details_cannot_install_after_target_refresh_invalidation() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        let started = Arc::new(std::sync::Barrier::new(3));
        let release = Arc::new(std::sync::Barrier::new(3));
        let mut target = TableDetailsBoundConnection::new(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            "analytics",
        );
        let target_mut = Arc::get_mut(&mut target).expect("unique target");
        target_mut.schema_barriers = Some((started.clone(), release.clone()));
        target_mut.details_barriers = Some((started.clone(), release.clone()));
        manager.add_database_connection(profile.id, "analytics".into(), target, None);
        manager.add_database_connection(
            profile.id,
            "reporting".into(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "reporting",
            ),
            None,
        );
        let schema = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("prepare target schema");
        let details = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("prepare target details");
        let sibling = manager
            .prepare_fetch_explicit_database_schema(profile.id, "reporting")
            .expect("prepare sibling schema");
        let list = manager
            .prepare_fetch_database_list(profile.id)
            .expect("prepare list");
        let schema_thread =
            std::thread::spawn(move || schema.execute().expect("old schema fetched"));
        let details_thread =
            std::thread::spawn(move || details.execute().expect("old details fetched"));
        started.wait(); // Both driver methods entered before invalidation.
        manager.invalidate_database_schema_target(profile.id, "analytics");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(sibling.execute().expect("sibling fetch")),
            ApplyFetchOutcome::Applied
        );
        assert_eq!(
            manager.apply_fetch_database_list(list.execute().expect("list fetch")),
            ApplyFetchOutcome::Applied
        );
        release.wait();
        let old_schema = schema_thread.join().expect("old schema thread");
        let old_details = details_thread.join().expect("old details thread");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(old_schema),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        assert_eq!(
            manager.apply_fetched_table_details(old_details),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );
        let connected = manager.connections.get(&profile.id).expect("connected");
        assert!(!connected.database_schemas.contains_key("analytics"));
        assert!(
            !connected
                .table_details
                .contains_key(&("analytics".into(), None, "users".into()))
        );
    }

    #[test]
    fn database_refresh_guard_rejects_same_arc_session_and_target_slot_aba() {
        let connection = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_per_database_manager_with_driver(connection.clone());
        manager.invalidate_database_schema_target(profile.id, "analytics");
        let guard = manager
            .capture_database_refresh_guard(profile.id, "analytics")
            .expect("capture after invalidation");
        assert!(manager.database_refresh_guard_is_current(&guard));
        manager.add_database_connection(profile.id, "analytics".into(), connection.clone(), None);
        assert!(manager.remove_database_connection(profile.id, "analytics"));
        assert!(!manager.database_refresh_guard_is_current(&guard));

        let next_guard = manager
            .capture_database_refresh_guard(profile.id, "analytics")
            .expect("capture after slot removal");
        assert!(manager.database_refresh_guard_is_current(&next_guard));
        manager.apply_connect_profile(
            profile.clone(),
            connection.clone(),
            None,
            None,
            false,
            WritePrivilege::Unknown,
        );
        assert!(!manager.database_refresh_guard_is_current(&next_guard));
    }

    #[test]
    fn slot_revision_other_target_churn_keeps_requests_valid() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "analytics",
            ),
            None,
        );

        let install = manager
            .prepare_database_connection_guarded(profile.id, "reporting", &noop_secret_store())
            .expect("prepare should succeed for a missing target");
        let details = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("prepare should succeed");
        let schema = manager
            .prepare_fetch_explicit_database_schema(profile.id, "analytics")
            .expect("prepare should succeed");

        // Churn on an unrelated target must not invalidate these requests.
        manager.add_database_connection(
            profile.id,
            "other".to_string(),
            BoundPerDatabaseConnection::new("other"),
            None,
        );
        assert!(manager.remove_database_connection(profile.id, "other"));

        let installed = install.execute().expect("install should execute");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Installed
        );

        let fetched_details = details.execute().expect("details should execute");
        assert_eq!(
            manager.apply_fetched_table_details(fetched_details),
            ApplyFetchOutcome::Applied
        );

        let fetched_schema = schema.execute().expect("schema should execute");
        assert_eq!(
            manager.apply_fetch_explicit_database_schema(fetched_schema),
            ApplyFetchOutcome::Applied
        );
    }

    #[test]
    fn slot_revision_take_restore_and_tombstone_fence_details_requests() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));

        // The guarded install itself advances the target's revision through
        // the shared insertion path.
        let install = manager
            .prepare_database_connection_guarded(profile.id, "analytics", &noop_secret_store())
            .expect("prepare should succeed");
        let installed = install.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_guarded_database_connection(installed),
            InstallDatabaseConnectionOutcome::Installed
        );

        let before_take = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("prepare should succeed");

        // Held-ownership take transfers the entry out; a second take finds
        // nothing left.
        let held = manager
            .take_database_connection(profile.id, "analytics")
            .expect("take should return the held entry");
        assert!(
            manager
                .take_database_connection(profile.id, "analytics")
                .is_none()
        );

        let held_error = match manager.prepare_fetch_table_details_fenced(
            profile.id,
            "analytics",
            None,
            "users",
        ) {
            Ok(_) => panic!("expected prepare to fail while the slot is held"),
            Err(error) => error,
        };
        assert_eq!(
            held_error,
            TableDetailsPrepareError::PendingDatabaseConnection {
                database: "analytics".to_string()
            }
        );

        // Restoring the same entry advances the revision again: the request
        // prepared before the take must not apply (same-connection ABA).
        assert!(manager.restore_database_connection(profile.id, "analytics".to_string(), held));
        let fetched = before_take.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetched_table_details(fetched),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );

        // Removal leaves a tombstone that still fences requests.
        let after_restore = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("prepare should succeed after restore");
        assert!(manager.remove_database_connection(profile.id, "analytics"));
        let fetched_after = after_restore.execute().expect("old request still executes");
        assert_eq!(
            manager.apply_fetched_table_details(fetched_after),
            ApplyFetchOutcome::Rejected(StaleFetchReason::ConnectionReplaced)
        );

        // A request prepared after a fresh insertion is valid again.
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "analytics",
            ),
            None,
        );
        let fresh = manager
            .prepare_fetch_table_details_fenced(profile.id, "analytics", None, "users")
            .expect("prepare should succeed after reinstall");
        let fetched_fresh = fresh.execute().expect("execute should succeed");
        assert_eq!(
            manager.apply_fetched_table_details(fetched_fresh),
            ApplyFetchOutcome::Applied
        );
    }

    #[test]
    fn slot_revision_take_transfers_entry_and_restore_reports_missing_profile() {
        let (mut manager, profile) =
            new_per_database_manager_with_driver(BoundPerDatabaseConnection::new("app"));
        let slot_connection: Arc<dyn Connection> = TableDetailsBoundConnection::new(
            SchemaLoadingStrategy::ConnectionPerDatabase,
            "analytics",
        );
        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            slot_connection.clone(),
            Some(relational_schema_with_current_database("analytics")),
        );

        let held = manager
            .take_database_connection(profile.id, "analytics")
            .expect("take should return the slot entry");
        assert!(
            Arc::ptr_eq(&held.connection, &slot_connection),
            "take must transfer the slot entry itself, not a copy"
        );
        assert!(held.schema.is_some(), "take preserves the slot schema");

        assert!(
            !manager.restore_database_connection(Uuid::new_v4(), "analytics".to_string(), held),
            "restoring into a missing profile must report failure"
        );
    }

    #[test]
    fn remove_database_connection_keeps_bool_and_active_fallback_contract() {
        let primary = BoundPerDatabaseConnection::new("app");
        let (mut manager, profile) = new_per_database_manager_with_driver(primary);

        manager.add_database_connection(
            profile.id,
            "analytics".to_string(),
            TableDetailsBoundConnection::new(
                SchemaLoadingStrategy::ConnectionPerDatabase,
                "analytics",
            ),
            None,
        );
        manager.set_active_database(profile.id, Some("analytics".to_string()));

        assert!(manager.remove_database_connection(profile.id, "analytics"));
        assert_eq!(
            manager.get_active_database(profile.id),
            Some("app".to_string()),
            "removal falls back to the primary schema's current database"
        );
        assert!(!manager.remove_database_connection(profile.id, "analytics"));
    }
}
