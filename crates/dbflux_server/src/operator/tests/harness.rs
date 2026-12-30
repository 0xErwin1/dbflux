//! An in-process operator server behind a socket pair, speaking the real wire
//! protocol: JSON lines in, JSON lines out.
//!
//! The daemon's own connection task serves the other end, so what a test
//! observes is what the desktop's bridge would: the handshake, the replay
//! rules, the rate limit, the rules a statement meets and the audit rows it
//! leaves. The database is a fake driver registered under the PostgreSQL id,
//! which keeps the egress gate and the read-only enforcement the real driver
//! declares while every statement and schema call lands in a closure the test
//! owns.

#![cfg(feature = "postgres")]

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::{
    ColumnInfo, Connection, ConnectionProfile, CrudResult, DatabaseInfo, DbConfig, DbDriver,
    DbError, DbKind, DbSchemaInfo, DocumentDelete, DocumentInsert, DocumentUpdate, DriverFormDef,
    DriverKey, DriverMetadata, EnvironmentRule, ExecutionClassification, ExecutionSession,
    ExecutionSessionFactory, FormValues, QueryHandle, QueryRequest, QueryResult,
    ReadOnlyEnforcement, RootSectionAction, RootSectionDef, RootSectionPage, RowDelete, RowInsert,
    RowPatch, SchemaLoadingStrategy, SchemaSnapshot, TableBrowseRequest, TableInfo,
};
use dbflux_mcp::McpRuntime;
use dbflux_mcp_server::connection_cache::ConnectionCache;
use dbflux_mcp_server::daemon::DaemonLimits;
use dbflux_mcp_server::state::{DetachedProcessRegistry, ServerState};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::RwLock;

use crate::operator::{OperatorServer, fresh_connection_id};
use crate::store::SecretStoreHandle;

/// What the fake database does for a statement.
pub(super) type Executor = dyn Fn(&QueryRequest) -> Result<QueryResult, Box<DbError>> + Send + Sync;

/// The fake database behind every session: its catalog, its statement
/// handler, and a record of what reached it.
pub(super) struct FakeDatabase {
    pub(super) databases: Vec<DatabaseInfo>,
    pub(super) schemas: HashMap<String, DbSchemaInfo>,
    pub(super) tables: Vec<(String, Option<String>, TableInfo)>,
    pub(super) executor: Box<Executor>,
    /// Statements that reached the driver, as `(sql, limit)`.
    pub(super) executed: Mutex<Vec<(String, Option<u32>)>>,
    /// How many catalog calls reached the driver.
    pub(super) catalog_calls: AtomicUsize,
    /// Set to make every catalog call answer `NotSupported`.
    pub(super) catalog_unsupported: bool,
    /// Set to make the driver declare that it cannot enforce read-only
    /// execution.
    pub(super) cannot_enforce_read_only: bool,
    /// The language of the driver and of its service, when not PostgreSQL's.
    pub(super) dialect: Option<FakeDialect>,
    /// Driver calls that reached the connection beyond statements and catalog
    /// calls, by the name of the call.
    pub(super) calls: Mutex<Vec<String>>,
    pub(super) bucket: super::objects::Bucket,
    #[cfg(feature = "aws_secrets")]
    pub(super) vault: super::vault::Vault,
    /// The read-only enforcement each raw-SQL read call carried, by the name
    /// of the call, in order.
    pub(super) enforcements: Mutex<Vec<(String, ReadOnlyEnforcement)>>,
    /// The connections the driver was given a provided stream for, with what
    /// it was handed.
    pub(super) transported: Mutex<Vec<TransportedConnect>>,
    /// What each direct connect was handed: the config and the password.
    pub(super) own_logins: Mutex<Vec<(DbConfig, Option<String>)>>,
    /// How many connections the driver opened on its own, without a stream.
    pub(super) own_connects: AtomicUsize,
    /// Set to make a connection the driver opens on its own fail.
    pub(super) refuse_own_connects: bool,
    /// Set to make that failure repeat the login it was given.
    pub(super) refusals_echo_the_login: bool,
    /// An auth profile whose connections the driver refuses to be served with.
    pub(super) refused_auth_profile: Option<uuid::Uuid>,
    /// Set to make a connection the driver opens on its own wait until this is
    /// sent to or closed, for at most 30 seconds.
    pub(super) own_connect_gate: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    /// Set to make a connect over a stream wait for the far end to speak.
    pub(super) stall_connect: bool,
    /// The port of each profile the driver was asked to connect on its own.
    pub(super) own_ports: Mutex<Vec<u16>>,
    /// Set to make the driver's cancel block until this is sent to or closed,
    /// for at most 30 seconds.
    pub(super) cancel_gate: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    /// How many driver connections were dropped.
    pub(super) dropped: AtomicUsize,
    /// Sent once when a driver connection is dropped, for teardown tests.
    pub(super) dropped_notify: Option<tokio::sync::mpsc::UnboundedSender<()>>,
    /// Sent once when the driver's cancel_active is called.
    pub(super) cancel_notify: Option<tokio::sync::mpsc::UnboundedSender<()>>,
    /// Whether connections offer an isolated execution session.
    pub(super) execution_sessions: bool,
    /// Sent once when describe_table is entered.
    pub(super) describe_started: Option<tokio::sync::mpsc::UnboundedSender<()>>,
    /// Holds describe_table until the receiver is released.
    pub(super) describe_gate: Option<Mutex<std::sync::mpsc::Receiver<()>>>,
    /// Sent once when a direct connect begins, before its gate.
    pub(super) own_connect_started: Option<tokio::sync::mpsc::UnboundedSender<()>>,
}

/// Keeps the parent's AWS endpoint overrides out of an isolated test.
pub(super) fn drop_endpoint_variables(command: &mut std::process::Command) {
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("AWS_ENDPOINT_URL") {
            command.env_remove(name);
        }
    }
}

/// One connection made over a provided stream.
pub(super) struct TransportedConnect {
    /// The profile the driver was handed: the hop is already out of it.
    pub(super) profile: ConnectionProfile,
    pub(super) password: Option<String>,
    pub(super) route: String,
    /// What dialling the profile's target through the stream answered.
    pub(super) dialled: Result<(), String>,
}

impl FakeDatabase {
    pub(super) fn new() -> Self {
        Self {
            databases: Vec::new(),
            schemas: HashMap::new(),
            tables: Vec::new(),
            executor: Box::new(|_| Ok(QueryResult::empty())),
            executed: Mutex::new(Vec::new()),
            catalog_calls: AtomicUsize::new(0),
            catalog_unsupported: false,
            cannot_enforce_read_only: false,
            dialect: None,
            calls: Mutex::new(Vec::new()),
            bucket: Default::default(),
            #[cfg(feature = "aws_secrets")]
            vault: Default::default(),
            enforcements: Mutex::new(Vec::new()),
            transported: Mutex::new(Vec::new()),
            own_logins: Mutex::new(Vec::new()),
            own_connects: AtomicUsize::new(0),
            refuse_own_connects: false,
            refusals_echo_the_login: false,
            refused_auth_profile: None,
            own_connect_gate: None,
            stall_connect: false,
            own_ports: Mutex::new(Vec::new()),
            cancel_gate: None,
            dropped: AtomicUsize::new(0),
            dropped_notify: None,
            cancel_notify: None,
            execution_sessions: false,
            describe_started: None,
            describe_gate: None,
            own_connect_started: None,
        }
    }

    pub(super) fn dropped_connections(&self) -> usize {
        self.dropped.load(Ordering::SeqCst)
    }

    pub(super) fn with_executor(
        mut self,
        executor: impl Fn(&QueryRequest) -> Result<QueryResult, Box<DbError>> + Send + Sync + 'static,
    ) -> Self {
        self.executor = Box::new(executor);
        self
    }

    /// Statements that reached the driver, as `(sql, limit)`.
    pub(super) fn executed(&self) -> Vec<(String, Option<u32>)> {
        self.executed
            .lock()
            .map(|executed| executed.clone())
            .unwrap_or_default()
    }

    pub(super) fn catalog_calls(&self) -> usize {
        self.catalog_calls.load(Ordering::SeqCst)
    }

    /// The names of the driver calls that reached the connection, in order.
    pub(super) fn calls(&self) -> Vec<String> {
        self.calls
            .lock()
            .map(|calls| calls.clone())
            .unwrap_or_default()
    }

    /// The enforcement each `call` reached the connection with, in order.
    pub(super) fn enforcements_of(&self, call: &str) -> Vec<ReadOnlyEnforcement> {
        self.enforcements
            .lock()
            .map(|seen| {
                seen.iter()
                    .filter(|(name, _)| name == call)
                    .map(|(_, enforcement)| *enforcement)
                    .collect()
            })
            .unwrap_or_default()
    }

    fn record_enforcement(&self, call: &str, enforcement: ReadOnlyEnforcement) {
        if let Ok(mut seen) = self.enforcements.lock() {
            seen.push((call.to_string(), enforcement));
        }
    }

    pub(super) fn record(&self, call: &str) {
        if let Ok(mut calls) = self.calls.lock() {
            calls.push(call.to_string());
        }
    }
}

/// The root section the fake connection declares: one action per
/// classification the tests need.
pub(super) const FAKE_SECTION: &str = "buckets";

fn fake_section() -> RootSectionDef {
    use dbflux_core::{LocalizedText, RootItemPresentation};

    let action = |id: &str, classification: ExecutionClassification| RootSectionAction {
        id: id.to_string(),
        label: LocalizedText::plain(id),
        description: None,
        classification,
    };
    RootSectionDef {
        id: FAKE_SECTION.to_string(),
        label: LocalizedText::plain("Buckets"),
        counted_label_key: None,
        empty_label: LocalizedText::plain("No buckets"),
        presentation: None,
        item_presentation: RootItemPresentation::ObjectBrowser,
        opens_on_profile_activation: false,
        item_actions: vec![
            action("refresh", ExecutionClassification::Metadata),
            action("peek", ExecutionClassification::Read),
            action("rename", ExecutionClassification::Admin),
            action("delete", ExecutionClassification::AdminDestructive),
        ],
    }
}
pub(super) fn table(name: &str, schema: Option<&str>) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: schema.map(str::to_string),
        columns: None,
        pseudo_columns: Box::default(),
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
    }
}

pub(super) fn column(name: &str, type_name: &str, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        type_name: type_name.to_string(),
        nullable: !is_primary_key,
        is_primary_key,
        default_value: None,
        enum_values: None,
    }
}

struct FakeDriver {
    real: Box<dyn DbDriver>,
    database: Arc<FakeDatabase>,
    metadata: DriverMetadata,
}

impl DbDriver for FakeDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        if self.database.refused_auth_profile.is_some()
            && profile.auth_profile_id == self.database.refused_auth_profile
        {
            return Some("this auth profile is not served".to_string());
        }
        self.real.daemon_egress_refusal(profile, mode)
    }

    fn kind(&self) -> DbKind {
        self.real.kind()
    }

    fn metadata(&self) -> &DriverMetadata {
        &self.metadata
    }

    fn offline_language_service(&self) -> Option<&dyn dbflux_core::LanguageService> {
        match self.database.dialect? {
            FakeDialect::ConnectedOnly => None,
            dialect => Some(dialect.service()),
        }
    }

    fn form_definition(&self) -> &DriverFormDef {
        self.real.form_definition()
    }

    fn driver_key(&self) -> DriverKey {
        self.real.driver_key()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        self.real.build_config(values)
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        self.real.extract_values(config)
    }

    fn uri_only_options(&self, values: &FormValues) -> Vec<&'static str> {
        self.real.uri_only_options(values)
    }

    fn with_region(&self, config: &DbConfig, region: &str) -> Option<DbConfig> {
        self.real.with_region(config, region)
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&secrecy::SecretString>,
        _ssh_secret: Option<&secrecy::SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        self.database.own_connects.fetch_add(1, Ordering::SeqCst);
        if let Ok(mut logins) = self.database.own_logins.lock() {
            let password =
                password.map(|value| secrecy::ExposeSecret::expose_secret(value).to_string());
            logins.push((profile.config.clone(), password));
        }
        if let (Some((_, port)), Ok(mut ports)) =
            (profile.config.host_port(), self.database.own_ports.lock())
        {
            ports.push(port);
        }
        if let Some(started) = &self.database.own_connect_started
            && started.send(()).is_err()
        {
            // The test already stopped listening.
        }
        if let Some(gate) = &self.database.own_connect_gate
            && let Ok(gate) = gate.lock()
        {
            // A timeout ends the wait as a release would.
            gate.recv_timeout(Duration::from_secs(30)).ok();
        }
        if self.database.refuse_own_connects {
            let mut reason = "the database said no".to_string();
            if self.database.refusals_echo_the_login {
                let password = password.map(secrecy::ExposeSecret::expose_secret);
                reason.push_str(&format!(" to {password:?}"));
            }
            return Err(DbError::connection_failed(reason));
        }
        Ok(Box::new(FakeConnection::new(Arc::clone(&self.database))))
    }

    #[expect(
        clippy::unwrap_in_result,
        reason = "test driver: mutex poisoning makes the fixture's recorded state untrustworthy, \
            so aborting the test is intentional"
    )]
    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&secrecy::SecretString>,
        _ssh_secret: Option<&secrecy::SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        // Dials the target the way a real driver would, so the hop is really
        // exercised: the bytes of the handshake travel the stream.
        let host = profile.config.single_dial_host().unwrap_or("db.internal");
        let stream = transport.dial(host, 5432);
        let dialled = stream.as_ref().map(drop).map_err(|error| error.to_string());
        let failed = dialled.clone().err();
        self.database
            .transported
            .lock()
            .expect("transported")
            .push(TransportedConnect {
                profile: profile.clone(),
                password: password
                    .map(|value| secrecy::ExposeSecret::expose_secret(value).to_string()),
                route: transport.route().via,
                dialled,
            });
        if let Some(reason) = failed {
            return Err(DbError::connection_failed(reason));
        }
        if self.database.stall_connect
            && let Ok(mut stream) = stream
        {
            // Bounded, so a hop that is never ended fails the test instead of
            // leaking the thread.
            stream
                .set_read_timeout(Some(Duration::from_secs(15)))
                .expect("a read timeout");
            let _ended = std::io::Read::read(&mut stream, &mut [0_u8; 1]);
            return Err(DbError::connection_failed("the stream ended".to_string()));
        }
        Ok(Box::new(FakeConnection::new(Arc::clone(&self.database))))
    }

    fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
        Ok(())
    }
}

/// The marker a statement carries to be judged dangerous by the driver's own
/// language service alone, which the shared heuristic before the connection
/// cannot see.
pub(super) const DRIVER_ONLY_DANGER: &str = "/*driver-dangerous*/";

/// The shared SQL heuristic plus one dialect-only judgement.
struct DriverLanguage;

impl dbflux_core::LanguageService for DriverLanguage {
    fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
        dbflux_core::ValidationResult::Valid
    }

    fn detect_dangerous(&self, query: &str) -> Option<dbflux_core::DangerousQueryKind> {
        if query.contains(DRIVER_ONLY_DANGER) {
            return Some(dbflux_core::DangerousQueryKind::Alter);
        }
        dbflux_core::detect_dangerous_query(query)
    }
}

/// A driver whose text the shared SQL heuristic does not rate alone, with the
/// language service shaped like the real driver's.
#[derive(Debug, Clone, Copy)]
pub(super) enum FakeDialect {
    /// InfluxDB's: the language is InfluxQL and the service reads Flux too.
    Influx,
    /// CloudWatch's: a SQL driver whose editor also takes log pipelines.
    LogPipeline,
    /// DynamoDB's: a language of its own, rated only by the open connection.
    ConnectedOnly,
}

impl FakeDialect {
    fn query_language(self) -> dbflux_core::QueryLanguage {
        match self {
            Self::Influx => dbflux_core::QueryLanguage::InfluxQuery,
            Self::LogPipeline => dbflux_core::QueryLanguage::Sql,
            Self::ConnectedOnly => dbflux_core::QueryLanguage::Custom("Fake".to_string()),
        }
    }

    fn service(self) -> &'static dyn dbflux_core::LanguageService {
        match self {
            Self::Influx => &InfluxLanguage,
            Self::LogPipeline => &LogLanguage,
            Self::ConnectedOnly => &OwnLanguage,
        }
    }
}

struct InfluxLanguage;
struct LogLanguage;
struct OwnLanguage;

impl dbflux_core::LanguageService for InfluxLanguage {
    fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
        dbflux_core::ValidationResult::Valid
    }

    fn detect_dangerous(&self, query: &str) -> Option<dbflux_core::DangerousQueryKind> {
        #[cfg(feature = "influxdb")]
        {
            static DRIVER: std::sync::LazyLock<dbflux_driver_influxdb::InfluxDriver> =
                std::sync::LazyLock::new(dbflux_driver_influxdb::InfluxDriver::new);
            DRIVER
                .offline_language_service()
                .and_then(|service| service.detect_dangerous(query))
        }
        #[cfg(not(feature = "influxdb"))]
        {
            let _unused = query;
            None
        }
    }

    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        Some(dbflux_core::classify_influx_query(query))
    }

    fn classify_in_mode(&self, query: &str, mode: &str) -> Option<ExecutionClassification> {
        dbflux_core::classify_influx_query_in_mode(query, mode)
    }
}

impl dbflux_core::LanguageService for LogLanguage {
    fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
        dbflux_core::ValidationResult::Valid
    }

    fn detect_dangerous(&self, _query: &str) -> Option<dbflux_core::DangerousQueryKind> {
        None
    }

    fn classify_execution(&self, _query: &str) -> Option<ExecutionClassification> {
        Some(ExecutionClassification::Read)
    }

    fn classify_non_sql_text(&self, query: &str) -> Option<ExecutionClassification> {
        dbflux_core::classify_log_pipeline(query)
    }
}

impl dbflux_core::LanguageService for OwnLanguage {
    fn validate(&self, _query: &str) -> dbflux_core::ValidationResult {
        dbflux_core::ValidationResult::Valid
    }

    fn detect_dangerous(&self, _query: &str) -> Option<dbflux_core::DangerousQueryKind> {
        None
    }

    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        Some(if query.starts_with("SELECT ") {
            ExecutionClassification::Read
        } else {
            ExecutionClassification::Destructive
        })
    }
}

pub(super) struct FakeConnection {
    pub(super) database: Arc<FakeDatabase>,
    factory: Option<FakeSessionFactory>,
}

impl FakeConnection {
    fn new(database: Arc<FakeDatabase>) -> Self {
        let factory = database.execution_sessions.then(|| FakeSessionFactory {
            database: Arc::clone(&database),
        });
        Self { database, factory }
    }

    /// Counts the call and reports why it must fail, if it must.
    fn catalog_refusal(&self) -> Option<DbError> {
        self.database.catalog_calls.fetch_add(1, Ordering::SeqCst);
        self.database
            .catalog_unsupported
            .then(|| DbError::NotSupported("the fake has no catalog".to_string()))
    }
}

struct FakeSessionFactory {
    database: Arc<FakeDatabase>,
}

impl ExecutionSessionFactory for FakeSessionFactory {
    fn open(&self) -> Result<Arc<dyn ExecutionSession>, DbError> {
        let connection: Arc<dyn Connection> = Arc::new(FakeConnection {
            database: Arc::clone(&self.database),
            factory: None,
        });
        Ok(Arc::new(FakeSession {
            connection,
            closed: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    fn shutdown(&self) -> Result<(), DbError> {
        Ok(())
    }
}

struct FakeSession {
    connection: Arc<dyn Connection>,
    closed: std::sync::atomic::AtomicBool,
}

impl ExecutionSession for FakeSession {
    fn connection(&self) -> Arc<dyn Connection> {
        Arc::clone(&self.connection)
    }

    fn close(&self) -> Result<(), DbError> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn finish_operation(&self) -> Result<(), DbError> {
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

impl Drop for FakeConnection {
    fn drop(&mut self) {
        self.database.dropped.fetch_add(1, Ordering::SeqCst);
        if let Some(notify) = &self.database.dropped_notify
            && notify.send(()).is_err()
        {
            // The test already stopped listening; the count remains.
        }
    }
}

impl Connection for FakeConnection {
    fn metadata(&self) -> &DriverMetadata {
        &dbflux_driver_postgres::METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        if let Ok(mut executed) = self.database.executed.lock() {
            executed.push((request.sql.clone(), request.limit));
        }
        (self.database.executor)(request).map_err(|error| *error)
    }

    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        Ok(())
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        if let Some(notify) = &self.database.cancel_notify
            && notify.send(()).is_err()
        {
            // The test is gone; the cancel still ran.
        }
        if let Some(gate) = &self.database.cancel_gate
            && let Ok(gate) = gate.lock()
            && gate.recv_timeout(Duration::from_secs(30)) == Err(RecvTimeoutError::Timeout)
        {
            return Err(DbError::query_failed("the cancel was never released"));
        }
        Ok(())
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        Ok(SchemaSnapshot::default())
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        if let Some(refusal) = self.catalog_refusal() {
            return Err(refusal);
        }
        Ok(self.database.databases.clone())
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        if let Some(refusal) = self.catalog_refusal() {
            return Err(refusal);
        }
        self.database
            .schemas
            .get(database)
            .cloned()
            .ok_or_else(|| DbError::object_not_found(format!("no database {database}")))
    }

    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        if let Some(refusal) = self.catalog_refusal() {
            return Err(refusal);
        }
        self.database
            .tables
            .iter()
            .find(|(db, table_schema, info)| {
                db == database && table_schema.as_deref() == schema && info.name == table
            })
            .map(|(_, _, info)| info.clone())
            .ok_or_else(|| DbError::object_not_found(format!("no table {table}")))
    }

    fn browse_table(&self, request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
        self.database.record("browse_table");
        self.database
            .record_enforcement("browse_table", request.read_only);
        (self.database.executor)(&QueryRequest::new("-- browse")).map_err(|error| *error)
    }

    fn count_table(&self, request: &dbflux_core::TableCountRequest) -> Result<u64, DbError> {
        self.database.record("count_table");
        self.database
            .record_enforcement("count_table", request.read_only);
        Ok(42)
    }

    fn plan_semantic_request(
        &self,
        request: &dbflux_core::SemanticRequest,
    ) -> Result<dbflux_core::SemanticPlan, DbError> {
        use dbflux_core::{MutationRequest, SemanticPlan, SemanticPlanKind, SemanticRequest};

        self.database.record("plan_semantic_request");
        let dialect = self.dialect();
        let table = |schema: Option<&str>, name: &str| dialect.qualified_table(schema, name);
        let text = match request {
            SemanticRequest::Mutation(MutationRequest::SqlDeleteMany(delete)) => format!(
                "DELETE FROM {} WHERE {}",
                table(delete.schema.as_deref(), &delete.table),
                dbflux_core::render_semantic_filter_sql(&delete.filter, dialect)?
            ),
            SemanticRequest::Mutation(MutationRequest::SqlUpdateMany(update)) => format!(
                "UPDATE {} SET {} WHERE {}",
                table(update.schema.as_deref(), &update.table),
                update
                    .changes
                    .iter()
                    .map(|change| format!(
                        "{} = {}",
                        dialect.quote_identifier(&change.name),
                        dialect.value_to_literal(&change.value)
                    ))
                    .collect::<Vec<_>>()
                    .join(", "),
                dbflux_core::render_semantic_filter_sql(&update.filter, dialect)?
            ),
            _ => {
                return Err(DbError::NotSupported(
                    "the fake connection plans only deletes and updates".to_string(),
                ));
            }
        };
        Ok(SemanticPlan::single_query(
            SemanticPlanKind::MutationPreview,
            dbflux_core::PlannedQuery::new(dbflux_core::QueryLanguage::Sql, text),
        ))
    }

    fn build_truncate_sql(&self, table: &str) -> Result<String, DbError> {
        self.database.record("build_truncate_sql");
        Ok(format!(
            "TRUNCATE TABLE {}",
            self.dialect().qualified_table(None, table)
        ))
    }

    fn explain(&self, request: &dbflux_core::ExplainRequest) -> Result<QueryResult, DbError> {
        self.database.record(&format!(
            "explain:{}",
            request.query.as_deref().unwrap_or("")
        ));
        self.database
            .record_enforcement("explain", request.read_only);
        Ok(QueryResult::empty())
    }

    fn describe_table(
        &self,
        _request: &dbflux_core::DescribeRequest,
    ) -> Result<QueryResult, DbError> {
        self.database.record("describe_table");
        if let Some(started) = &self.database.describe_started
            && started.send(()).is_err()
        {
            // The test already stopped listening.
        }
        if let Some(gate) = &self.database.describe_gate
            && let Ok(gate) = gate.lock()
        {
            gate.recv_timeout(Duration::from_secs(30)).ok();
        }
        Ok(QueryResult::empty())
    }

    fn execution_session_factory(&self) -> Option<&dyn ExecutionSessionFactory> {
        self.factory
            .as_ref()
            .map(|factory| factory as &dyn ExecutionSessionFactory)
    }

    fn schema_types(
        &self,
        _database: &str,
        _schema: Option<&str>,
    ) -> Result<Vec<dbflux_core::CustomTypeInfo>, DbError> {
        self.database.record("schema_types");
        Ok(Vec::new())
    }

    fn active_database(&self) -> Option<String> {
        self.database.record("active_database");
        Some("orders".to_string())
    }

    fn set_active_database(&self, database: Option<&str>) -> Result<(), DbError> {
        self.database
            .record(&format!("set_active_database:{}", database.unwrap_or("")));
        Ok(())
    }

    fn update_row(&self, _patch: &RowPatch) -> Result<CrudResult, DbError> {
        self.database.record("update_row");
        Ok(CrudResult::new(1, None))
    }

    fn insert_row(&self, _insert: &RowInsert) -> Result<CrudResult, DbError> {
        self.database.record("insert_row");
        Ok(CrudResult::new(1, None))
    }

    fn delete_row(&self, _delete: &RowDelete) -> Result<CrudResult, DbError> {
        self.database.record("delete_row");
        Ok(CrudResult::new(1, None))
    }

    fn update_document(&self, _update: &DocumentUpdate) -> Result<CrudResult, DbError> {
        self.database.record("update_document");
        Ok(CrudResult::new(1, None))
    }

    fn insert_document(&self, _insert: &DocumentInsert) -> Result<CrudResult, DbError> {
        self.database.record("insert_document");
        Ok(CrudResult::new(1, None))
    }

    fn delete_document(&self, _delete: &DocumentDelete) -> Result<CrudResult, DbError> {
        self.database.record("delete_document");
        Ok(CrudResult::new(1, None))
    }

    fn key_value_api(&self) -> Option<&dyn dbflux_core::KeyValueApi> {
        Some(self)
    }

    fn root_section_source(&self) -> Option<&dyn dbflux_core::RootSectionSource> {
        Some(self)
    }

    fn object_store_api(&self) -> Option<&dyn dbflux_core::ObjectStoreConnection> {
        Some(self)
    }

    #[cfg(feature = "aws_secrets")]
    fn secret_stores(&self) -> Vec<&dyn dbflux_core::SecretStoreSource> {
        self.database.vault.stores()
    }

    #[cfg(feature = "aws_secrets")]
    fn current_region(&self) -> Option<String> {
        self.database.vault.region()
    }

    #[cfg(feature = "aws_secrets")]
    fn available_regions(&self) -> Result<Vec<String>, DbError> {
        Ok(self.database.vault.regions())
    }

    fn language_service(&self) -> &dyn dbflux_core::LanguageService {
        match self.database.dialect {
            Some(dialect) => dialect.service(),
            None => &DriverLanguage,
        }
    }

    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::LazyPerDatabase
    }

    fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }
}

impl dbflux_core::RootSectionSource for FakeConnection {
    fn sections(&self) -> Result<Vec<RootSectionDef>, DbError> {
        self.database.record("root_sections");
        Ok(vec![fake_section()])
    }

    fn list_items(
        &self,
        _section_id: &str,
        _page_token: Option<&str>,
    ) -> Result<RootSectionPage, DbError> {
        self.database.record("root_section_items");
        Ok(RootSectionPage::default())
    }

    fn execute_action(
        &self,
        section_id: &str,
        item_id: &str,
        action_id: &str,
    ) -> Result<(), DbError> {
        self.database
            .record(&format!("root_action:{section_id}/{item_id}/{action_id}"));
        Ok(())
    }
}

impl dbflux_core::KeyValueApi for FakeConnection {
    fn scan_keys(
        &self,
        _request: &dbflux_core::KeyScanRequest,
    ) -> Result<dbflux_core::KeyScanPage, DbError> {
        self.database.record("kv_scan_keys");
        Ok(dbflux_core::KeyScanPage {
            entries: Vec::new(),
            next_cursor: None,
            scanned_keys: None,
        })
    }

    fn get_key(
        &self,
        _request: &dbflux_core::KeyGetRequest,
    ) -> Result<dbflux_core::KeyGetResult, DbError> {
        self.database.record("kv_get_key");
        Err(DbError::NotSupported("the fake holds no keys".to_string()))
    }

    fn set_key(&self, _request: &dbflux_core::KeySetRequest) -> Result<(), DbError> {
        self.database.record("kv_set_key");
        Ok(())
    }

    fn delete_key(&self, _request: &dbflux_core::KeyDeleteRequest) -> Result<bool, DbError> {
        self.database.record("kv_delete_key");
        Ok(true)
    }

    fn exists_key(&self, _request: &dbflux_core::KeyExistsRequest) -> Result<bool, DbError> {
        self.database.record("kv_exists_key");
        Ok(true)
    }

    fn key_count(&self, _keyspace: Option<u32>) -> Result<u64, DbError> {
        self.database.record("kv_key_count");
        Ok(7)
    }

    fn expire_key(&self, _request: &dbflux_core::KeyExpireRequest) -> Result<bool, DbError> {
        self.database.record("kv_expire_key");
        Ok(true)
    }

    fn hash_set(&self, _request: &dbflux_core::HashSetRequest) -> Result<(), DbError> {
        self.database.record("kv_hash_set");
        Ok(())
    }
}

/// The settings of the one profile a test serves.
#[derive(Default)]
pub(super) struct ProfileSetup {
    /// The limits of the daemon's object transfers; its defaults when `None`.
    pub(super) transfer_limits: Option<dbflux_ipc::TransferLimits>,
    pub(super) name: Option<&'static str>,
    pub(super) read_only: bool,
    pub(super) environment_rule: Option<EnvironmentRule>,
    /// Literal value references the profile carries.
    pub(super) value_refs: Vec<(&'static str, &'static str)>,
    /// The built-in environment the profile belongs to, if any.
    pub(super) environment: Option<dbflux_core::ConnectionEnvironment>,
    /// How long a result cursor lives; the server's default when `None`.
    pub(super) cursor_ttl: Option<Duration>,
    /// The bytes all sessions may keep of paged results; the server's default
    /// when `None`.
    pub(super) retained_budget: Option<usize>,
    /// How long a confirmation challenge lives; the server's default when
    /// `None`.
    pub(super) confirmation_ttl: Option<Duration>,
    /// Whether the profile reaches its database through a saved proxy the
    /// daemon does not have a row for.
    pub(super) via_proxy: bool,
    /// A saved proxy the daemon has a row for, and what it keeps in its store.
    pub(super) proxy_row: Option<ProxyRow>,
    /// Whether the profile also names an inline SSH tunnel.
    pub(super) with_tunnel: bool,
    /// Whether the fake driver declares it cannot run over a provided stream.
    pub(super) driver_without_streams: bool,
    /// Whether the encrypted store exists and is unlocked.
    pub(super) unlocked_store: bool,
    /// Whether the profile's password resolves through the encrypted store.
    pub(super) via_store: bool,
    /// How often the daemon looks for events to push; the server's default
    /// when `None`.
    pub(super) event_poll: Option<Duration>,
    /// Whether the server has a profile database a copy can be saved into.
    pub(super) with_profile_store: bool,
    /// Whether the daemon never installs its egress transport, as a wiring
    /// mistake would leave it.
    pub(super) without_egress_transport: bool,
    /// Whether the harness registers the store as the MCP layer's secret
    /// provider, the way the daemon does at startup: a profile that keeps its
    /// password in the store then resolves on the agent engine too.
    pub(super) store_provider: bool,
    /// The daemon's egress mode.
    pub(super) egress_mode: dbflux_core::DaemonEgressMode,
    /// Whether the profile is a MongoDB one, served by the fake with the
    /// MongoDB driver's own declarations.
    pub(super) mongodb: bool,
    /// Whether the daemon has its AWS auth providers, which read the config of
    /// the process's `HOME`, and the DynamoDB driver.
    pub(super) aws: bool,
    /// Whether the profile is an AWS Secrets Manager one, served by the fake
    /// with that driver's own declarations; needs `aws`.
    pub(super) aws_stores: bool,
    /// Whether the real PostgreSQL and MongoDB drivers replace the fake.
    pub(super) real_drivers: bool,
    /// How long an AWS SSO login waits for its code, when not the daemon's own.
    pub(super) sso_login_lifetime: Option<Duration>,
    /// How long a driver has to connect over a hop, when not the daemon's own.
    pub(super) driver_connect_limit: Option<Duration>,
    /// The kernel's socket table the SSM hop reads, when not the real one.
    pub(super) ssm_socket_table: Option<&'static str>,
    /// How long an SSM tunnel has to come up, when not the daemon's own.
    pub(super) ssm_ready_limit: Option<Duration>,
    /// An auth provider that replaces the daemon's one with the same id.
    pub(super) auth_provider: Option<Arc<dyn dbflux_core::auth::DynAuthProvider>>,
    /// Whether the server has the agent engine behind `agent_session`.
    pub(super) agent_engine: bool,
    /// An agent engine replacing the built-in one: for the tests of the seam
    /// itself, which must behave the same whichever side of it panics.
    pub(super) agent_sessions: Option<Arc<dyn crate::operator::AgentSessions>>,
    /// The cap of agent streams per uid, when not the daemon's default.
    pub(super) agent_stream_cap: Option<usize>,
    /// The cap of operator connections per uid, when not the harness default.
    pub(super) operator_connection_cap: Option<usize>,
    /// The idle timeout of the server, when not the harness default.
    pub(super) idle_timeout: Option<Duration>,
    /// The request rate of the agent engine (`burst`, `refill_per_second`).
    pub(super) agent_request_rate: Option<(u32, u32)>,
}

/// A saved proxy the harness writes into the daemon's database, with its
/// password in the encrypted store.
pub(super) struct ProxyRow {
    pub(super) kind: dbflux_core::ProxyKind,
    pub(super) port: u16,
    pub(super) username: Option<&'static str>,
    pub(super) password: Option<&'static str>,
    pub(super) no_proxy: Option<&'static str>,
    pub(super) enabled: bool,
    /// Leaves the store locked, so the proxy's password cannot be read.
    pub(super) store_locked: bool,
    /// The CA the daemon trusts for an HTTPS proxy, as its configuration's
    /// `proxy_ca_file` would.
    pub(super) ca_pem: Option<String>,
    /// The CA a copy carried into the store for this profile's proxy.
    pub(super) stored_ca: Option<String>,
    /// The CA file on the server the proxy row names.
    pub(super) ca_path: Option<String>,
}

impl Default for ProxyRow {
    fn default() -> Self {
        Self {
            kind: dbflux_core::ProxyKind::Http,
            port: 3128,
            username: None,
            password: None,
            no_proxy: None,
            enabled: true,
            store_locked: false,
            ca_pem: None,
            stored_ca: None,
            ca_path: None,
        }
    }
}

/// The passphrase of the store [`Harness::initialize_store`] creates.
pub(super) const STORE_PASSPHRASE: &[u8] = b"a passphrase for the harness store";

/// The operator uid every peer connects as.
pub(super) const PEER_UID: u32 = 4242;

const FULL_CAPABILITIES: &[&str] = &[
    "sessions",
    "copy_profile",
    "approvals",
    "audit",
    "unlock",
    "schema_granular",
    "result_paging",
    "typed_confirmation",
    "driver_tunnel",
    "copy_inline_access",
    "store_status",
    "push_events",
    "approval_detail",
    "profile_admin",
    "copy_auth_profile",
    "sso_login",
    "login_required",
    "copy_managed_access",
    "profile_edit",
    "connection_form",
    "agent_session",
];

/// An operator server with one profile and the fake database behind it.
pub(super) struct Harness {
    pub(super) server: Arc<OperatorServer>,
    pub(super) agent_engine: Option<Arc<dbflux_mcp_server::daemon::DaemonServer>>,
    pub(super) database: Arc<FakeDatabase>,
    pub(super) profile_id: String,
    /// What the daemon's shutdown ends its SSM tunnels with.
    #[cfg(all(target_os = "linux", feature = "aws"))]
    pub(super) ssm_tunnels: Arc<crate::daemon::transport::ssm::SsmTunnels>,
    _scratch: tempfile::TempDir,
}

impl Harness {
    /// The directory removed with the harness.
    pub(super) fn scratch(&self) -> &std::path::Path {
        self._scratch.path()
    }

    pub(super) async fn start(database: FakeDatabase) -> Self {
        Self::start_with(database, ProfileSetup::default()).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) async fn start_with(database: FakeDatabase, setup: ProfileSetup) -> Self {
        let scratch = tempfile::tempdir().expect("scratch directory");
        let database = Arc::new(database);

        #[cfg(feature = "aws_secrets")]
        if setup.aws_stores {
            database.vault.enable("us-east-1");
        }
        let config = if setup.aws_stores {
            DbConfig::AwsSecrets {
                region: "us-east-1".to_string(),
                profile: None,
                access_key_id: None,
                endpoint: Some("https://127.0.0.1:9".to_string()),
            }
        } else if setup.mongodb {
            DbConfig::default_mongodb()
        } else {
            DbConfig::default_postgres()
        };
        let mut profile = ConnectionProfile::new(setup.name.unwrap_or("prod-orders"), config);
        profile.read_only_flag = setup.read_only;
        profile.environment_rule_override = setup.environment_rule;
        profile.environment = setup.environment;
        for (field, value) in &setup.value_refs {
            profile.value_refs.insert(
                (*field).to_string(),
                dbflux_core::ValueRef::Literal {
                    value: (*value).to_string(),
                },
            );
        }
        if setup.via_store {
            profile.value_refs.insert(
                "password".to_string(),
                dbflux_core::ValueRef::Secret {
                    provider: crate::store::STORE_PROVIDER_ID.to_string(),
                    locator: format!("{}/password", profile.id),
                    json_key: None,
                },
            );
        }
        if setup.via_proxy {
            let proxy_id = uuid::Uuid::new_v4();
            profile.proxy_profile_id = Some(proxy_id);
            profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
                proxy_profile_id: proxy_id,
            });
        }
        if setup.with_tunnel {
            profile.config.assign_ssh_tunnel(
                Some(dbflux_core::SshTunnelConfig {
                    // A closed loopback port: the dial is refused at once.
                    host: "127.0.0.1".to_string(),
                    port: 1,
                    user: "ops".to_string(),
                    auth_method: dbflux_core::SshAuthMethod::Password,
                    ssh_config_host: None,
                }),
                None,
            );
        }
        let profile_database = (setup.with_profile_store || setup.proxy_row.is_some()).then(|| {
            let path = scratch.path().join("dbflux.db");
            dbflux_storage::StorageRuntime::for_path(path.clone())
                .expect("open the profile database");
            path
        });
        let store_path = scratch.path().join("store.bin");
        if let (Some(row), Some(database)) = (&setup.proxy_row, &profile_database) {
            let mut proxy = dbflux_core::ProxyProfile::new("corp-proxy", row.kind);
            proxy.host = "127.0.0.1".to_string();
            proxy.port = row.port;
            proxy.auth = match row.username {
                Some(username) => dbflux_core::ProxyAuth::Basic {
                    username: username.to_string(),
                },
                None => dbflux_core::ProxyAuth::None,
            };
            proxy.no_proxy = row.no_proxy.map(str::to_string);
            proxy.enabled = row.enabled;
            proxy.ca_certificate_path = row.ca_path.clone();
            dbflux_app::config_loader::save_proxy_profile_at(database, &proxy)
                .expect("save the proxy row");
            profile.proxy_profile_id = Some(proxy.id);
            profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
                proxy_profile_id: proxy.id,
            });
            let entries = [
                (
                    crate::operator::PROXY_SECRET_ENTRY,
                    row.password.map(str::to_string),
                ),
                ("proxy_ca", row.stored_ca.clone()),
            ];
            if entries.iter().any(|(_, value)| value.is_some()) {
                let passphrase = crate::store::Passphrase::new(STORE_PASSPHRASE.to_vec());
                crate::store::Store::init(
                    &store_path,
                    &passphrase,
                    &crate::store::Argon2Params::new(8, 1, 1),
                )
                .expect("initialize the store");
                let writer = SecretStoreHandle::open(&store_path);
                writer.unlock(&passphrase).expect("unlock the store");
                for (entry, value) in entries {
                    let Some(value) = value else { continue };
                    writer
                        .set(
                            &profile.id.to_string(),
                            entry,
                            &secrecy::SecretString::from(value),
                        )
                        .expect("keep the proxy's entry");
                }
            }
            if row.stored_ca.is_some() {
                profile.value_refs.insert(
                    "proxy_ca".to_string(),
                    dbflux_core::ValueRef::Secret {
                        provider: crate::store::STORE_PROVIDER_ID.to_string(),
                        locator: format!("{}/proxy_ca", profile.id),
                        json_key: None,
                    },
                );
            }
        }
        let profile_id = profile.id.to_string();

        let audit_service =
            dbflux_audit::AuditService::new_sqlite(scratch.path().join("audit.sqlite"))
                .expect("audit service");
        let runtime = McpRuntime::new(
            audit_service,
            Arc::new(dbflux_approval::InMemoryPendingExecutionStore::default()),
        );

        let mut drivers: HashMap<String, Arc<dyn DbDriver>> = HashMap::new();
        #[cfg(feature = "aws_secrets")]
        let secret_driver: Option<Box<dyn DbDriver>> = setup.aws_stores.then(|| {
            Box::new(dbflux_driver_aws_secrets::AwsSecretsDriver::new()) as Box<dyn DbDriver>
        });
        #[cfg(not(feature = "aws_secrets"))]
        let secret_driver: Option<Box<dyn DbDriver>> = None;
        let real: Box<dyn DbDriver> = if let Some(driver) = secret_driver {
            driver
        } else if setup.mongodb {
            Box::new(dbflux_driver_mongodb::MongoDriver::new())
        } else {
            Box::new(dbflux_driver_postgres::PostgresDriver::new())
        };
        let base_metadata = real.metadata().clone();
        drivers.insert(
            profile.driver_id(),
            Arc::new(FakeDriver {
                real,
                database: Arc::clone(&database),
                metadata: {
                    let mut metadata = base_metadata;
                    if setup.driver_without_streams {
                        metadata
                            .capabilities
                            .remove(dbflux_core::DriverCapabilities::PROVIDED_STREAM);
                    }
                    if let Some(dialect) = database.dialect {
                        metadata.query_language = dialect.query_language();
                    }
                    if database.cannot_enforce_read_only
                        && let Some(transactions) = metadata.transactions.as_mut()
                    {
                        transactions.supports_read_only = false;
                    }
                    metadata
                },
            }),
        );

        if setup.real_drivers {
            let real: [(DbConfig, Arc<dyn DbDriver>); 2] = [
                (
                    DbConfig::default_postgres(),
                    Arc::new(dbflux_driver_postgres::PostgresDriver::new()),
                ),
                (
                    DbConfig::default_mongodb(),
                    Arc::new(dbflux_driver_mongodb::MongoDriver::new()),
                ),
            ];
            for (config, driver) in real {
                drivers.insert(ConnectionProfile::new("", config).driver_id(), driver);
            }
        }

        #[cfg_attr(not(all(feature = "aws", feature = "dynamodb")), allow(unused_mut))]
        let mut auth_providers: HashMap<
            String,
            Arc<dyn dbflux_core::auth::DynAuthProvider>,
        > = HashMap::new();
        #[cfg(all(
            feature = "aws",
            feature = "dynamodb",
            feature = "cloudwatch",
            feature = "s3",
            feature = "aws_secrets"
        ))]
        if setup.aws {
            let services: [(DbConfig, Arc<dyn DbDriver>); 4] = [
                (
                    DbConfig::default_dynamodb(),
                    Arc::new(dbflux_driver_dynamodb::DynamoDriver::new()),
                ),
                (
                    DbConfig::default_cloudwatch_logs(),
                    Arc::new(dbflux_driver_cloudwatch::CloudWatchDriver::new()),
                ),
                (
                    DbConfig::default_s3(),
                    Arc::new(dbflux_driver_s3::S3Driver::new()),
                ),
                (
                    DbConfig::default_aws_secrets(),
                    Arc::new(dbflux_driver_aws_secrets::AwsSecretsDriver::new()),
                ),
            ];
            for (config, driver) in services {
                drivers.insert(ConnectionProfile::new("", config).driver_id(), driver);
            }
            for provider in [
                Arc::new(dbflux_aws::AwsSsoAuthProvider::new())
                    as Arc<dyn dbflux_core::auth::DynAuthProvider>,
                Arc::new(dbflux_aws::AwsSsoSessionAuthProvider::new()),
                Arc::new(dbflux_aws::AwsSharedCredentialsAuthProvider::new()),
            ] {
                auth_providers.insert(provider.provider_id().to_string(), provider);
            }
        }

        if let Some(provider) = setup.auth_provider {
            auth_providers.insert(provider.provider_id().to_string(), provider);
        }

        let mut state = ServerState {
            client_id: "operator-test".to_string(),
            runtime: Arc::new(RwLock::new(runtime)),
            profile_manager: Arc::new(RwLock::new(
                dbflux_core::ProfileManager::with_profiles_and_errors(
                    vec![profile],
                    HashMap::new(),
                ),
            )),
            auth_profile_manager: Arc::new(RwLock::new(dbflux_core::AuthProfileManager::default())),
            driver_registry: Arc::new(drivers),
            auth_provider_registry: Arc::new(auth_providers),
            secret_provider_registry: Arc::new(HashMap::new()),
            driver_settings: Arc::new(HashMap::new()),
            connection_cache: Arc::new(RwLock::new(ConnectionCache::new())),
            connection_setup_lock: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            detached_processes: Arc::new(DetachedProcessRegistry::new()),
            secret_manager: Arc::new(dbflux_core::SecretManager::new(Box::new(
                dbflux_core::NoopSecretStore,
            ))),
            mcp_enabled_by_default: true,
            profile_store_path: profile_database.clone(),
            closing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            hooks_enabled: false,
            egress: dbflux_core::EgressMode::Daemon(None),
        };

        // The daemon wires its egress transport once at startup; the harness
        // does it the same way, so every connect path meets the real planner.
        let store = SecretStoreHandle::open(&store_path);
        let proxy_password_kept = setup
            .proxy_row
            .as_ref()
            .is_some_and(|row| row.password.is_some() || row.stored_ca.is_some());
        if setup.unlocked_store && !proxy_password_kept {
            crate::store::Store::init(
                &store_path,
                &crate::store::Passphrase::new(STORE_PASSPHRASE.to_vec()),
                &crate::store::Argon2Params::new(8, 1, 1),
            )
            .expect("initialize the store");
        }
        let proxy_store_locked = setup.proxy_row.as_ref().is_some_and(|row| row.store_locked);
        if setup.unlocked_store || (proxy_password_kept && !proxy_store_locked) {
            store
                .unlock(&crate::store::Passphrase::new(STORE_PASSPHRASE.to_vec()))
                .expect("unlock the store");
        }
        if setup.store_provider {
            crate::store::register_store_provider(&mut state, store.clone())
                .expect("register the store provider");
        }
        let carried_directory = scratch.path().join("carried");
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::create_dir(&carried_directory).expect("carried directory");
            std::fs::set_permissions(&carried_directory, std::fs::Permissions::from_mode(0o700))
                .expect("make it private");
        }
        let transports = crate::daemon::transport::DaemonTransports::new(
            &state,
            store.clone(),
            carried_directory,
        )
        .with_proxy_ca_pem(
            setup
                .proxy_row
                .as_ref()
                .and_then(|row| row.ca_pem.clone())
                .map(String::into_bytes),
        );
        #[cfg(feature = "aws")]
        let transports = match setup.ssm_ready_limit {
            Some(limit) => transports.with_ssm_ready_limit(limit),
            None => transports,
        };
        #[cfg(feature = "aws")]
        let transports = match setup.ssm_socket_table {
            Some(table) => transports.with_ssm_socket_table(table),
            None => transports,
        };
        #[cfg(all(target_os = "linux", feature = "aws"))]
        let ssm_tunnels = transports.ssm_tunnels();
        let transports: Arc<dyn dbflux_core::EgressTransport> = match setup.egress_mode {
            dbflux_core::DaemonEgressMode::Strict => Arc::new(transports),
            dbflux_core::DaemonEgressMode::Relaxed => {
                Arc::new(crate::daemon::transport::RelaxedTransports::new(transports))
            }
        };
        if !setup.without_egress_transport {
            state.egress = dbflux_core::EgressMode::Daemon(Some(transports));
        }
        let mut limits = DaemonLimits::new(
            setup.operator_connection_cap.unwrap_or(8),
            setup
                .idle_timeout
                .unwrap_or_else(|| Duration::from_secs(120)),
        );
        if let Some(cap) = setup.agent_stream_cap {
            limits = limits.with_agent_streams_per_uid(cap);
        }
        let engine = setup.agent_engine.then(|| {
            let mut engine_limits = limits.clone();
            if let Some((burst, refill_per_second)) = setup.agent_request_rate {
                engine_limits = engine_limits.with_request_rate(burst, refill_per_second);
            }
            Arc::new(dbflux_mcp_server::daemon::DaemonServer::new(
                state.clone(),
                engine_limits,
            ))
        });
        let mut server =
            OperatorServer::new(state, store, limits).with_egress_mode(setup.egress_mode);
        let sessions: Option<Arc<dyn crate::operator::AgentSessions>> =
            setup.agent_sessions.or_else(|| {
                engine
                    .clone()
                    .map(|engine| engine as Arc<dyn crate::operator::AgentSessions>)
            });
        if let Some(sessions) = sessions {
            server = server.with_agent_sessions(sessions);
        }
        if let Some(limit) = setup.driver_connect_limit {
            server = server.with_driver_connect_limit(limit);
        }
        if let Some(ttl) = setup.cursor_ttl {
            server = server.with_cursor_ttl(ttl);
        }
        if let Some(lifetime) = setup.sso_login_lifetime {
            server = server.with_sso_login_lifetime(lifetime);
        }
        if let Some(ttl) = setup.confirmation_ttl {
            server = server.with_confirmation_ttl(ttl);
        }
        if let Some(interval) = setup.event_poll {
            server = server.with_event_poll_interval(interval);
        }
        if let Some(bytes) = setup.retained_budget {
            server = server.with_retained_budget(bytes);
        }
        server = server.with_transfers(
            scratch.path().join("object-transfers"),
            setup.transfer_limits.unwrap_or_default(),
        );
        let server = Arc::new(server);
        Self {
            server,
            agent_engine: engine,
            database,
            profile_id,
            #[cfg(all(target_os = "linux", feature = "aws"))]
            ssm_tunnels,
            _scratch: scratch,
        }
    }

    /// A new connection to the server, handshaken with `capabilities`.
    pub(super) async fn peer(&self, capabilities: &[&str]) -> Peer {
        Peer::connect(&self.server, PEER_UID, capabilities).await
    }

    /// A peer that declares every capability this build knows.
    pub(super) async fn full_peer(&self) -> Peer {
        self.peer(FULL_CAPABILITIES).await
    }

    /// Puts a valid challenge for `sql` into a session's store without going
    /// through the protocol, and returns its token: for a connection that
    /// cannot be offered one because it never declared the capability.
    pub(super) async fn plant_challenge(&self, session_id: &str, sql: &str) -> String {
        let session = self
            .server
            .sessions
            .lock()
            .expect("sessions")
            .get(session_id)
            .cloned()
            .expect("the session exists");
        let profile = self
            .server
            .profile_of_session(&session)
            .await
            .unwrap_or_else(|failure| panic!("the session's profile: {}", failure.message));
        let request: dbflux_ipc::driver_protocol::QueryRequestDto =
            serde_json::from_value(execute_op(session_id, sql)["request"].clone())
                .expect("a request");
        let digest = crate::operator::confirmation::statement_digest(&profile, &request);
        let token = "ab".repeat(16);
        crate::operator::confirmation::plant_challenge(
            &session,
            &token,
            digest,
            vec!["environment_confirm_typed".to_string()],
        );
        token
    }

    /// Creates the encrypted store under the server's handle and leaves it
    /// locked; the passphrase is [`STORE_PASSPHRASE`].
    pub(super) fn initialize_store(&self) {
        crate::store::Store::init(
            self.server.store.path(),
            &crate::store::Passphrase::new(STORE_PASSPHRASE.to_vec()),
            &crate::store::Argon2Params::new(8, 1, 1),
        )
        .expect("initialize the store");
    }

    /// Where the daemon's audit rows live, for the tests that make writing one
    /// fail.
    /// Every file the daemon of this harness wrote under.
    pub(super) fn scratch_path(&self) -> &std::path::Path {
        self._scratch.path()
    }

    pub(super) fn audit_path(&self) -> std::path::PathBuf {
        self._scratch.path().join("audit.sqlite")
    }

    /// The audit rows the daemon has written, newest first.
    pub(super) async fn audit_rows(&self) -> Vec<dbflux_audit::AuditEventDto> {
        let runtime = self.server.state.runtime.read().await;
        runtime
            .audit_service()
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("query the audit rows")
    }
}

/// One protocol connection: the client end of the socket pair.
pub(super) struct Peer {
    reader: BufReader<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    next_id: u64,
    next_sequence: u64,
    nonce: String,
    pub(super) hello: Value,
    /// Frames read while waiting for another answer, kept for their own.
    unclaimed: Vec<Value>,
    /// The daemon's task for this connection, for a test that hands it to the
    /// server as the accept loop does, so a shutdown stops it.
    pub(super) serving: Option<tokio::task::JoinHandle<()>>,
}

impl Peer {
    async fn connect(server: &Arc<OperatorServer>, uid: u32, capabilities: &[&str]) -> Self {
        let (client, daemon) = UnixStream::pair().expect("socket pair");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let slot = loop {
            if let Some(slot) = server.budget.acquire(uid) {
                break slot;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no free operator connection slot within 5s"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let serving = Arc::clone(server);
        let serving = tokio::spawn(async move {
            serving
                .serve_connection(daemon, uid, fresh_connection_id(), slot)
                .await;
        });
        let (read, write) = client.into_split();
        let mut peer = Self {
            reader: BufReader::new(read),
            writer: write,
            next_id: 1,
            next_sequence: 1,
            nonce: String::new(),
            hello: Value::Null,
            unclaimed: Vec::new(),
            serving: Some(serving),
        };
        let hello = json!({
            "id": 1,
            "op": "hello",
            "protocol_version": 2,
            "client_name": "operator-test",
            "capabilities": capabilities,
        });
        peer.write_line(&hello).await;
        peer.next_id = 2;
        let answer = peer.read_line().await.expect("the hello is answered");
        assert_eq!(answer["type"], "hello", "{answer}");
        peer.nonce = answer["session_nonce"]
            .as_str()
            .expect("a session nonce")
            .to_string();
        peer.hello = answer;
        peer
    }

    async fn write_line(&mut self, value: &Value) {
        let mut line = serde_json::to_vec(value).expect("serialize a frame");
        line.push(b'\n');
        self.writer.write_all(&line).await.expect("write a frame");
        self.writer.flush().await.expect("flush a frame");
    }

    /// Writes bytes as they are: for a frame sent together with another in one
    /// write, or an MCP line after the switch.
    pub(super) async fn write_raw(&mut self, line: &str) {
        self.writer
            .write_all(line.as_bytes())
            .await
            .expect("write raw bytes");
        self.writer.flush().await.expect("flush raw bytes");
    }

    /// The two halves of this connection, after its last operator reply, for
    /// an MCP client.
    pub(super) fn into_halves(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        (self.reader.into_inner(), self.writer)
    }

    /// Reads one line with a short bound, `None` on close or timeout: for a
    /// frame that must not be answered.
    pub(super) async fn read_line_within(&mut self, bound: Duration) -> Option<Value> {
        let mut line = String::new();
        let read = tokio::time::timeout(bound, self.reader.read_line(&mut line))
            .await
            .ok()?
            .ok()?;
        if read == 0 {
            return None;
        }
        Some(serde_json::from_str(&line).expect("the daemon sends valid JSON"))
    }

    /// The next frame, or `None` once the daemon closed the connection.
    pub(super) async fn read_line(&mut self) -> Option<Value> {
        let mut line = String::new();
        let read = tokio::time::timeout(Duration::from_secs(20), self.reader.read_line(&mut line))
            .await
            .expect("the daemon answers within 20 seconds")
            .expect("read a frame");
        if read == 0 {
            return None;
        }
        Some(serde_json::from_str(&line).expect("the daemon sends valid JSON"))
    }

    /// The next event frame, whether it was read while waiting for an answer
    /// or arrives now.
    pub(super) async fn next_event(&mut self) -> Value {
        if let Some(position) = self
            .unclaimed
            .iter()
            .position(|frame| frame["type"] == "event")
        {
            return self.unclaimed.remove(position);
        }
        loop {
            let frame = self
                .read_line()
                .await
                .expect("the connection stays open until the event");
            if frame["type"] == "event" {
                return frame;
            }
            self.unclaimed.push(frame);
        }
    }

    /// How many frames were read while waiting for an answer and not yet
    /// claimed by anything.
    pub(super) fn unclaimed_frames(&self) -> usize {
        self.unclaimed.len()
    }

    /// Sends one operation without waiting for its answer; returns its id.
    pub(super) async fn send(&mut self, mut op: Value) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let sequence = self.next_sequence;
        self.next_sequence += 1;
        op["id"] = json!(id);
        op["sequence"] = json!(sequence);
        op["session_nonce"] = json!(self.nonce);
        self.write_line(&op).await;
        id
    }

    /// The sequence number the next [`Self::send`] would carry.
    pub(super) fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    /// Sends one operation exactly as given, with the sequence and nonce the
    /// caller chose, and no bookkeeping: for the frames that break the
    /// protocol. `None` leaves the key out.
    pub(super) async fn send_forged(
        &mut self,
        mut op: Value,
        sequence: Option<u64>,
        nonce: Option<&str>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        op["id"] = json!(id);
        if let Some(sequence) = sequence {
            op["sequence"] = json!(sequence);
        }
        if let Some(nonce) = nonce {
            op["session_nonce"] = json!(nonce);
        }
        self.write_line(&op).await;
        id
    }

    /// This connection's own session nonce.
    pub(super) fn nonce(&self) -> String {
        self.nonce.clone()
    }

    /// The next frame, which must answer `id`, for a reply the daemon may take
    /// longer than one read's bound to send.
    pub(super) async fn answer_within(&mut self, id: u64, bound: Duration) -> Value {
        let mut line = String::new();
        tokio::time::timeout(bound, self.reader.read_line(&mut line))
            .await
            .expect("the daemon answers within the bound")
            .expect("read a frame");
        let frame: Value = serde_json::from_str(&line).expect("the daemon sends valid JSON");
        assert_eq!(frame["id"], json!(id), "{frame}");
        frame
    }

    /// Reads frames until the answer to `id` arrives.
    pub(super) async fn answer(&mut self, id: u64) -> Value {
        if let Some(position) = self
            .unclaimed
            .iter()
            .position(|frame| frame["id"] == json!(id))
        {
            return self.unclaimed.remove(position);
        }
        loop {
            let line = self.read_line().await;
            let frame = line.expect("the connection stays open until the answer");
            if frame["id"] == json!(id) {
                return frame;
            }
            self.unclaimed.push(frame);
        }
    }

    /// One request and its answer.
    pub(super) async fn call(&mut self, op: Value) -> Value {
        let id = self.send(op).await;
        self.answer(id).await
    }

    /// Executes a statement with the default request shape.
    pub(super) async fn execute(&mut self, session_id: &str, sql: &str) -> Value {
        self.call(execute_op(session_id, sql)).await
    }

    pub(super) async fn open_session(&mut self, profile_id: &str) -> String {
        let answer = self
            .call(json!({"op": "open_session", "profile_id": profile_id}))
            .await;
        assert_eq!(answer["type"], "session_opened", "{answer}");
        answer["session_id"]
            .as_str()
            .expect("a session id")
            .to_string()
    }
}

/// A `driver_request` for `body`, a driver protocol request as the desktop
/// would build it.
pub(super) fn tunnel_op(
    session_id: &str,
    body: &dbflux_ipc::driver_protocol::DriverRequestBody,
) -> Value {
    json!({
        "op": "driver_request",
        "session_id": session_id,
        "body": serde_json::to_value(body).expect("a driver request serializes"),
    })
}

pub(super) fn execute_op(session_id: &str, sql: &str) -> Value {
    json!({
        "op": "execute_statement",
        "session_id": session_id,
        "request": {
            "sql": sql,
            "params": [],
            "limit": null,
            "offset": null,
            "statement_timeout_ms": null,
            "database": null,
            "execution_context": null,
        },
    })
}
