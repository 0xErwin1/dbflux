//! A scripted machine for tests: it answers each request with what the test's
//! closure returns and keeps every request it saw.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_core::{
    DatabaseCategory, DbKind, DriverCapabilities, DriverMetadata, Icon, QueryLanguage, SyntaxInfo,
    TransferFamily,
};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};

use crate::session::SessionState;
use crate::transport::RemoteTransport;
use crate::{RemoteConnection, RemoteDriver, Sessions, TransportError};

type Script = dyn FnMut(&OperatorOp) -> Result<OperatorReply, TransportError> + Send;

pub(crate) struct FakeMachine {
    script: Mutex<Box<Script>>,
    seen: Mutex<Vec<OperatorOp>>,
}

impl FakeMachine {
    pub(crate) fn new(
        script: impl FnMut(&OperatorOp) -> Result<OperatorReply, TransportError> + Send + 'static,
    ) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(Box::new(script)),
            seen: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn seen(&self) -> Vec<OperatorOp> {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl RemoteTransport for FakeMachine {
    fn request(&self, op: OperatorOp) -> Result<OperatorReply, TransportError> {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(op.clone());
        let mut script: MutexGuard<'_, Box<Script>> =
            self.script.lock().unwrap_or_else(PoisonError::into_inner);
        (script)(&op)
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

pub(crate) fn connection(machine: &Arc<FakeMachine>) -> (RemoteConnection, Arc<SessionState>) {
    let state = Arc::new(SessionState::default());
    let connection = RemoteConnection::new(
        machine.clone(),
        "vps-agents".to_string(),
        "session-1".to_string(),
        DbKind::Postgres,
        metadata(),
        state.clone(),
    );
    (connection, state)
}

pub(crate) fn driver(machine: &Arc<FakeMachine>) -> (RemoteDriver, Arc<Sessions>) {
    let sessions = Sessions::new();
    let driver = RemoteDriver::new(
        machine.clone(),
        "vps-agents".to_string(),
        DbKind::Postgres,
        &metadata(),
        sessions.clone(),
    );
    (driver, sessions)
}

pub(crate) mod replies {
    use dbflux_core::{ColumnKind, ColumnMeta, Value};
    use dbflux_ipc::daemon_socket::{ConfirmationChallenge, OperatorReply, PageInfo};
    use dbflux_ipc::driver_protocol::{
        QueryResultDto, QueryResultSetsDto, QueryResultShapeDto, ResultSetDto,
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
            next_cursor: next_cursor.map(str::to_string),
            cursor_unavailable: None,
        }
    }

    pub(crate) fn executed(rows: Vec<Vec<Value>>, page: Option<PageInfo>) -> OperatorReply {
        OperatorReply::StatementExecuted {
            results: QueryResultSetsDto {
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
            },
            classification: "Read".to_string(),
            environment: "allow".to_string(),
            page,
        }
    }

    pub(crate) fn fetched(rows: Vec<Vec<Value>>, page: PageInfo) -> OperatorReply {
        OperatorReply::PageFetched { rows, page }
    }

    pub(crate) fn error(code: &str, message: &str) -> OperatorReply {
        OperatorReply::Error {
            code: code.to_string(),
            message: message.to_string(),
            confirmation: None,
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
        }
    }
}
