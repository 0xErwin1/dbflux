//! The connection: every call becomes one request on the machine's session.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::{
    Connection, DatabaseInfo, DbError, DbKind, DbSchemaInfo, DriverMetadata, QueryCancelHandle,
    QueryHandle, QueryRequest, QueryResult, RelationalSchema, SchemaFeatures,
    SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, TableInfo,
};
use dbflux_ipc::daemon_socket::{MAX_PAGE_ROWS, OperatorOp, OperatorReply, PageInfo};
use dbflux_ipc::driver_protocol::QueryRequestDto;

use crate::dialect::MetadataSqlDialect;
use crate::errors::{sanitize, server_error, transport_error};
use crate::language::RemoteLanguageService;
use crate::session::SessionState;
use crate::transport::RemoteTransport;

/// `metadata_extra` key set on a result the machine cut at its hard cap, with
/// the number of rows it kept.
pub const HARD_CAP_ROWS_KEY: &str = "remote_hard_cap_rows";

/// `metadata_extra` key set on a result whose rows past the first page are
/// gone, with the machine's reason (`too_many_cursors`, `memory_budget`).
pub const CURSOR_UNAVAILABLE_KEY: &str = "remote_cursor_unavailable";

pub struct RemoteConnection {
    transport: Arc<dyn RemoteTransport>,
    machine: String,
    session_id: String,
    kind: DbKind,
    metadata: DriverMetadata,
    dialect: MetadataSqlDialect,
    state: Arc<SessionState>,
    /// A statement and the pages that follow it are one exchange: the machine
    /// drops a result's cursors when the session runs its next statement, so
    /// two statements of one connection never interleave.
    statements: Mutex<()>,
}

impl RemoteConnection {
    pub(crate) fn new(
        transport: Arc<dyn RemoteTransport>,
        machine: String,
        session_id: String,
        kind: DbKind,
        metadata: DriverMetadata,
        state: Arc<SessionState>,
    ) -> Self {
        let dialect = MetadataSqlDialect::from_metadata(&metadata);
        Self {
            transport,
            machine,
            session_id,
            kind,
            metadata,
            dialect,
            state,
            statements: Mutex::new(()),
        }
    }

    /// The session's challenge and armed answer.
    pub fn state(&self) -> &Arc<SessionState> {
        &self.state
    }

    #[allow(clippy::result_large_err)]
    fn ask(&self, op: OperatorOp) -> Result<OperatorReply, DbError> {
        self.transport
            .request(op)
            .map_err(|error| transport_error(&self.machine, error))
    }

    fn unexpected(&self, operation: &str) -> DbError {
        DbError::QueryFailed(
            format!(
                "{} answered {operation} with a reply that does not belong to it",
                self.machine
            )
            .into(),
        )
    }

    fn fail(&self, code: &str, message: &str) -> DbError {
        server_error(&self.machine, code, message)
    }

    fn page_size(request: &QueryRequest) -> u32 {
        request
            .limit
            .map_or(MAX_PAGE_ROWS, |limit| limit.clamp(1, MAX_PAGE_ROWS))
    }

    #[allow(clippy::result_large_err)]
    fn run_statement(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        let _exchange = self
            .statements
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut dto = QueryRequestDto::from(request);
        dto.limit = Some(Self::page_size(request));
        let confirmation = self.state.take_armed(&request.sql);

        let reply = self.ask(OperatorOp::ExecuteStatement {
            session_id: self.session_id.clone(),
            request: Box::new(dto),
            confirmation,
        })?;

        match reply {
            OperatorReply::StatementExecuted { results, page, .. } => {
                self.state.clear();
                self.collect(QueryResult::from(results), page, request.limit)
            }
            OperatorReply::Error {
                code,
                message,
                confirmation,
            } => {
                match confirmation {
                    Some(challenge) => self.state.record_challenge(&request.sql, challenge),
                    None => self.state.clear(),
                }
                Err(self.fail(&code, &message))
            }
            _ => Err(self.unexpected("a statement")),
        }
    }

    /// Fetches the pages after the first until the caller's row limit, the end
    /// of the result or the machine's hard cap.
    #[allow(clippy::result_large_err)]
    fn collect(
        &self,
        mut result: QueryResult,
        first_page: Option<PageInfo>,
        limit: Option<u32>,
    ) -> Result<QueryResult, DbError> {
        let Some(mut page) = first_page else {
            return Ok(result);
        };
        let wanted = limit.map(|limit| limit as usize);
        let mut dropped = false;

        loop {
            if let Some(wanted) = wanted
                && result.rows.len() >= wanted
            {
                dropped |= result.rows.len() > wanted;
                result.rows.truncate(wanted);
                break;
            }
            let Some(cursor) = page.next_cursor.take() else {
                break;
            };

            match self.ask(OperatorOp::FetchPage {
                session_id: self.session_id.clone(),
                cursor,
            })? {
                OperatorReply::PageFetched { rows, page: next } => {
                    result.rows.extend(rows);
                    page = next;
                }
                OperatorReply::Error { code, message, .. } => {
                    return Err(self.fail(&code, &message));
                }
                _ => return Err(self.unexpected("a page")),
            }
        }

        let more_after_limit = page.next_cursor.is_some() || dropped;
        let mut metadata = result.metadata_extra.take().unwrap_or_default();
        if page.truncated_at_hard_cap {
            metadata.insert(HARD_CAP_ROWS_KEY.to_string(), page.rows_retained.into());
        }
        if let Some(reason) = page.cursor_unavailable.as_deref() {
            metadata.insert(CURSOR_UNAVAILABLE_KEY.to_string(), sanitize(reason).into());
        }
        result.metadata_extra = (!metadata.is_empty()).then_some(metadata);
        result.set_rows_truncated(
            more_after_limit || page.truncated_at_hard_cap || page.cursor_unavailable.is_some(),
        );
        Ok(result)
    }
}

struct RemoteCancel {
    transport: Arc<dyn RemoteTransport>,
    machine: String,
    session_id: String,
    cancelled: AtomicBool,
}

impl QueryCancelHandle for RemoteCancel {
    fn cancel(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);
        match self
            .transport
            .request(OperatorOp::CancelStatement {
                session_id: self.session_id.clone(),
            })
            .map_err(|error| transport_error(&self.machine, error))?
        {
            OperatorReply::StatementCancelled { .. } => Ok(()),
            OperatorReply::Error { code, message, .. } => {
                Err(server_error(&self.machine, &code, &message))
            }
            _ => Err(DbError::QueryFailed(
                "the machine answered a cancel with a reply that does not belong to it".into(),
            )),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

impl Connection for RemoteConnection {
    fn metadata(&self) -> &DriverMetadata {
        &self.metadata
    }

    fn kind(&self) -> DbKind {
        self.kind
    }

    /// The protocol has no ping: the cheapest call that reaches the database
    /// is the database listing.
    fn ping(&self) -> Result<(), DbError> {
        self.list_databases().map(|_| ())
    }

    fn close(&mut self) -> Result<(), DbError> {
        self.state.clear();
        match self.ask(OperatorOp::CloseSession {
            session_id: self.session_id.clone(),
        })? {
            OperatorReply::SessionClosed { .. } => Ok(()),
            OperatorReply::Error { code, message, .. } => Err(self.fail(&code, &message)),
            _ => Err(self.unexpected("a close")),
        }
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        if request.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "a statement timeout cannot be enforced over a link; the machine applies the profile's own rules".to_string(),
            ));
        }
        request.refuse_read_only_enforcement("A remote connection")?;
        self.run_statement(request)
    }

    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        self.cancel_handle().cancel()
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        self.cancel_handle().cancel()
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(RemoteCancel {
            transport: self.transport.clone(),
            machine: self.machine.clone(),
            session_id: self.session_id.clone(),
            cancelled: AtomicBool::new(false),
        })
    }

    /// The databases only: each one's contents arrive when the tree opens it.
    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let databases = self.list_databases()?;
        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database: None,
            schemas: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
        }))
    }

    fn schema_snapshot_authority(&self) -> dbflux_core::SchemaSnapshotAuthority {
        dbflux_core::SchemaSnapshotAuthority::EnumerationOnly
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        match self.ask(OperatorOp::ListDatabases {
            session_id: self.session_id.clone(),
        })? {
            OperatorReply::Databases { databases } => Ok(databases),
            OperatorReply::Error { code, message, .. } => Err(self.fail(&code, &message)),
            _ => Err(self.unexpected("a database listing")),
        }
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        match self.ask(OperatorOp::SchemaForDatabase {
            session_id: self.session_id.clone(),
            database: database.to_string(),
        })? {
            OperatorReply::DatabaseSchema { schema } => Ok(schema),
            OperatorReply::Error { code, message, .. } => Err(self.fail(&code, &message)),
            _ => Err(self.unexpected("a database schema")),
        }
    }

    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        match self.ask(OperatorOp::TableDetails {
            session_id: self.session_id.clone(),
            database: database.to_string(),
            schema: schema.map(str::to_string),
            table: table.to_string(),
        })? {
            OperatorReply::TableDetails { table } => Ok(table),
            OperatorReply::Error { code, message, .. } => Err(self.fail(&code, &message)),
            _ => Err(self.unexpected("table details")),
        }
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::LazyPerDatabase
    }

    fn schema_features(&self) -> SchemaFeatures {
        SchemaFeatures::empty()
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &self.dialect
    }

    fn language_service(&self) -> &dyn dbflux_core::LanguageService {
        &RemoteLanguageService
    }
}

#[cfg(test)]
mod tests;
