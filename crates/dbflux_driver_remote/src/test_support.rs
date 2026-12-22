//! A scripted machine for tests: it answers the operator operations a
//! connection needs itself and hands every tunnelled request to the test's
//! closure, keeping what it saw.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_core::{
    CodeGenCapabilities, ConnectionEnvironment, ConnectionOrigin, ConnectionProfile,
    DatabaseCategory, DbConfig, DbKind, DriverCapabilities, DriverFormDef, DriverMetadata, Icon,
    QueryLanguage, SchemaFeatures, SchemaLoadingStrategy, SyntaxInfo, TransferFamily,
};
use dbflux_ipc::DRIVER_RPC_VERSION;
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, StatementConfirmation};
use dbflux_ipc::driver_protocol::{DriverHelloResponse, DriverRequestBody, DriverResponseBody};

use crate::RemoteDriver;
use crate::confirm::{
    AuditNoticeSink, AuditUnavailable, ConfirmationPrompter, ConfirmationRequest,
};
use crate::transport::{RemoteTransport, TransportError};

type Script = dyn FnMut(&DriverRequestBody, Option<&StatementConfirmation>) -> OperatorReply + Send;

/// A tunnelled request and the confirmation that came with it.
pub(crate) type Seen = (DriverRequestBody, Option<StatementConfirmation>);

pub(crate) struct FakeMachine {
    metadata: DriverMetadata,
    strategy: SchemaLoadingStrategy,
    script: Mutex<Box<Script>>,
    tunnelled: Mutex<Vec<Seen>>,
    operations: Mutex<Vec<OperatorOp>>,
    pages: Mutex<std::collections::VecDeque<OperatorReply>>,
    /// What the machine says next to every answer from now on: its audit row
    /// could not be written.
    unaudited: Mutex<Option<String>>,
}

impl FakeMachine {
    pub(crate) fn new(
        script: impl FnMut(&DriverRequestBody, Option<&StatementConfirmation>) -> OperatorReply
        + Send
        + 'static,
    ) -> Arc<Self> {
        Self::describing(metadata(), SchemaLoadingStrategy::LazyPerDatabase, script)
    }

    pub(crate) fn describing(
        metadata: DriverMetadata,
        strategy: SchemaLoadingStrategy,
        script: impl FnMut(&DriverRequestBody, Option<&StatementConfirmation>) -> OperatorReply
        + Send
        + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            metadata,
            strategy,
            script: Mutex::new(Box::new(script)),
            tunnelled: Mutex::new(Vec::new()),
            operations: Mutex::new(Vec::new()),
            pages: Mutex::new(std::collections::VecDeque::new()),
            unaudited: Mutex::new(None),
        })
    }

    /// From now on the machine answers every request with its
    /// `audit_unavailable` notice.
    pub(crate) fn stop_auditing(&self, notice: &str) {
        *lock(&self.unaudited) = Some(notice.to_string());
    }

    /// The answers `fetch_page` gives, in order.
    pub(crate) fn queue_pages(&self, pages: Vec<OperatorReply>) {
        lock(&self.pages).extend(pages);
    }

    /// The tunnelled requests the script saw, handshake excluded.
    pub(crate) fn tunnelled(&self) -> Vec<Seen> {
        lock(&self.tunnelled).clone()
    }

    pub(crate) fn operations(&self) -> Vec<OperatorOp> {
        lock(&self.operations).clone()
    }

    fn answer_tunnelled(
        &self,
        body: &DriverRequestBody,
        confirmation: Option<&StatementConfirmation>,
    ) -> OperatorReply {
        let answered = match body {
            DriverRequestBody::Hello(_) => DriverResponseBody::Hello(DriverHelloResponse {
                server_name: "dbflux-server".to_string(),
                server_version: "0.13.0".to_string(),
                selected_version: DRIVER_RPC_VERSION,
                capabilities: Vec::new(),
                driver_kind: DbKind::Postgres,
                driver_metadata: self.metadata.clone(),
                form_definition: DriverFormDef { tabs: Vec::new() },
                settings_schema: None,
            }),
            DriverRequestBody::OpenSession { .. } => DriverResponseBody::SessionOpened {
                session_id: uuid_of_session(),
                kind: DbKind::Postgres,
                metadata: self.metadata.clone(),
                schema_loading_strategy: self.strategy,
                schema_features: SchemaFeatures::empty(),
                code_gen_capabilities: CodeGenCapabilities::empty(),
            },
            other => {
                lock(&self.tunnelled).push((other.clone(), confirmation.cloned()));
                let mut script: MutexGuard<'_, Box<Script>> = lock(&self.script);
                return (script)(other, confirmation);
            }
        };

        OperatorReply::DriverResponse {
            body: Box::new(answered),
            classification: "Metadata".to_string(),
            environment: "allow".to_string(),
            page: None,
        }
    }
}

fn uuid_of_session() -> uuid::Uuid {
    uuid::Uuid::from_u128(7)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RemoteTransport for FakeMachine {
    fn request_noticed(
        &self,
        op: OperatorOp,
    ) -> Result<(OperatorReply, Option<String>), TransportError> {
        let notice = lock(&self.unaudited).clone();
        self.request(op).map(|reply| (reply, notice))
    }

    fn request(&self, op: OperatorOp) -> Result<OperatorReply, TransportError> {
        lock(&self.operations).push(op.clone());

        Ok(match op {
            OperatorOp::OpenSession { .. } => OperatorReply::SessionOpened {
                session_id: "s-1".to_string(),
            },
            OperatorOp::CloseSession { session_id } => OperatorReply::SessionClosed { session_id },
            OperatorOp::DriverRequest {
                body, confirmation, ..
            } => self.answer_tunnelled(&body, confirmation.as_ref()),
            OperatorOp::FetchPage { .. } => lock(&self.pages).pop_front().unwrap_or_else(|| {
                replies::error(
                    dbflux_ipc::daemon_socket::error_code::CURSOR_NOT_FOUND,
                    "no such cursor",
                )
            }),
            other => panic!("the connection sent {other:?}, which no test expects"),
        })
    }
}

pub(crate) fn metadata() -> DriverMetadata {
    DriverMetadata {
        id: "postgres".to_string(),
        display_name: "PostgreSQL".to_string(),
        description: "test".to_string(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::REQUEST_ROW_LIMIT
            | DriverCapabilities::KV_SCAN
            | DriverCapabilities::ROOT_SECTIONS
            | DriverCapabilities::QUERY_TIMEOUT
            | DriverCapabilities::DASHBOARD_SYNC
            | DriverCapabilities::SCHEMAS,
        default_port: Some(5432),
        uri_scheme: "postgres".to_string(),
        icon: Icon::Database,
        syntax: Some(SyntaxInfo {
            identifier_quote: '`',
            supports_schemas: true,
            ..SyntaxInfo::default()
        }),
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

pub(crate) fn remote_profile() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "shop-eu",
        DbConfig::External {
            kind: DbKind::Postgres,
            values: Default::default(),
        },
    );
    profile.environment = Some(ConnectionEnvironment::Production);
    profile.runtime.origin = Some(ConnectionOrigin {
        machine_id: "m1".to_string(),
        machine_name: "vps-agents".to_string(),
        profile_id: "remote-1".to_string(),
    });
    profile
}

pub(crate) fn driver(
    machine: &Arc<FakeMachine>,
    prompter: Option<Arc<dyn ConfirmationPrompter>>,
) -> RemoteDriver {
    RemoteDriver::new(
        machine.clone(),
        "vps-agents".to_string(),
        DbKind::Postgres,
        &machine.metadata,
        prompter,
        None,
    )
}

/// A driver that reports what its machine could not audit to `sink`.
pub(crate) fn driver_noticing(machine: &Arc<FakeMachine>, sink: &Arc<FakeSink>) -> RemoteDriver {
    RemoteDriver::new(
        machine.clone(),
        "vps-agents".to_string(),
        DbKind::Postgres,
        &machine.metadata,
        None,
        Some(sink.clone() as Arc<dyn AuditNoticeSink>),
    )
}

/// Keeps what the driver told the operator about actions without an audit row.
#[derive(Default)]
pub(crate) struct FakeSink {
    unaudited: Mutex<Vec<AuditUnavailable>>,
}

impl FakeSink {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The actions that ran without an audit row, as the operator was told.
    pub(crate) fn unaudited(&self) -> Vec<AuditUnavailable> {
        lock(&self.unaudited).clone()
    }
}

impl AuditNoticeSink for FakeSink {
    fn audit_unavailable(&self, notice: AuditUnavailable) {
        lock(&self.unaudited).push(notice);
    }
}

/// Answers every question with the same text, or declines, and keeps what it
/// was asked.
pub(crate) struct FakePrompter {
    answer: Option<String>,
    asked: Mutex<Vec<ConfirmationRequest>>,
}

impl FakePrompter {
    pub(crate) fn typing(text: &str) -> Arc<Self> {
        Arc::new(Self {
            answer: Some(text.to_string()),
            asked: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn declining() -> Arc<Self> {
        Arc::new(Self {
            answer: None,
            asked: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn asked(&self) -> Vec<ConfirmationRequest> {
        lock(&self.asked).clone()
    }
}

impl ConfirmationPrompter for FakePrompter {
    fn confirm(&self, request: ConfirmationRequest) -> Option<String> {
        lock(&self.asked).push(request);
        self.answer.clone()
    }
}

pub(crate) mod replies {
    use dbflux_core::{ColumnKind, ColumnMeta, Value};
    use dbflux_ipc::daemon_socket::{ConfirmationChallenge, OperatorReply, PageInfo};
    use dbflux_ipc::driver_protocol::{
        DriverResponseBody, QueryResultDto, QueryResultSetsDto, QueryResultShapeDto, ResultSetDto,
    };

    pub(crate) fn rows(first: i64, count: i64) -> Vec<Vec<Value>> {
        (first..first + count)
            .map(|n| vec![Value::Int(n)])
            .collect()
    }

    pub(crate) fn page(rows_in_page: u32, rows_before: u64, next_cursor: Option<&str>) -> PageInfo {
        PageInfo {
            page_size: 500,
            rows_in_page,
            rows_before,
            rows_retained: rows_before + u64::from(rows_in_page),
            truncated_at_hard_cap: false,
            truncated_by: None,
            next_cursor: next_cursor.map(str::to_string),
            cursor_unavailable: None,
        }
    }

    pub(crate) fn sets(rows: Vec<Vec<Value>>) -> QueryResultSetsDto {
        QueryResultSetsDto {
            primary: ResultSetDto {
                result: QueryResultDto {
                    shape: QueryResultShapeDto::Table,
                    columns: vec![ColumnMeta {
                        name: "n".to_string(),
                        type_name: "int8".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    }],
                    rows,
                    affected_rows: None,
                    execution_time_ms: 3,
                    text_body: None,
                    raw_bytes: None,
                    next_page_token: None,
                },
                rows_truncated: false,
            },
            additional: Vec::new(),
        }
    }

    pub(crate) fn driver_response(
        body: DriverResponseBody,
        page: Option<PageInfo>,
    ) -> OperatorReply {
        OperatorReply::DriverResponse {
            body: Box::new(body),
            classification: "Read".to_string(),
            environment: "allow".to_string(),
            page,
        }
    }

    pub(crate) fn executed(rows: Vec<Vec<Value>>, page: Option<PageInfo>) -> OperatorReply {
        driver_response(
            DriverResponseBody::ExecuteResultSets {
                results: sets(rows),
            },
            page,
        )
    }

    pub(crate) fn error(code: &str, message: &str) -> OperatorReply {
        OperatorReply::Error {
            code: code.to_string(),
            message: message.to_string(),
            confirmation: None,
            file_kind: None,
        }
    }

    pub(crate) fn challenge(code: &str, token: &str, expires_in_ms: u64) -> OperatorReply {
        OperatorReply::Error {
            code: code.to_string(),
            message: "needs confirmation".to_string(),
            confirmation: Some(ConfirmationChallenge {
                token: token.to_string(),
                phrase: "shop-eu".to_string(),
                reasons: vec!["dangerous:delete_no_where".to_string()],
                expires_in_ms,
            }),
            file_kind: None,
        }
    }
}
