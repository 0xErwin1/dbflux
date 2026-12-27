//! The granular schema calls: the lazy lookups a sidebar makes one node at a
//! time, instead of the whole-server snapshot `BrowseSchema` returns.
//!
//! They mirror `Connection::list_databases`, `schema_for_database` and
//! `table_details`. Each is a read on the session's connection that touches no
//! row of data, so like `BrowseSchema` it writes no audit row; the channel's
//! request rate limit applies to it as to every other operation, and a reply
//! that would not fit in a frame is replaced by `response_too_large` by the
//! transport.

use std::sync::Arc;

use dbflux_core::{Connection, DatabaseInfo, DbError, DbSchemaInfo, TableInfo};
use dbflux_ipc::daemon_socket::error_code;

use super::sessions::end_failed_hop;
use super::{ChannelError, OperatorServer};

/// The longest database, schema or table name the daemon looks up. Real
/// identifiers are far shorter; the cap keeps a peer from sending a name that
/// is a payload.
const MAX_NAME_BYTES: usize = 512;

impl OperatorServer {
    pub(super) async fn list_databases(
        &self,
        connection_id: u64,
        session_id: &str,
    ) -> Result<Vec<DatabaseInfo>, ChannelError> {
        self.run_schema_call(connection_id, session_id, |connection| {
            connection.list_databases().map_err(Box::new)
        })
        .await
    }

    pub(super) async fn schema_for_database(
        &self,
        connection_id: u64,
        session_id: &str,
        database: String,
    ) -> Result<DbSchemaInfo, ChannelError> {
        check_name("database", &database)?;
        self.run_schema_call(connection_id, session_id, move |connection| {
            connection.schema_for_database(&database).map_err(Box::new)
        })
        .await
    }

    pub(super) async fn table_details(
        &self,
        connection_id: u64,
        session_id: &str,
        database: String,
        schema: Option<String>,
        table: String,
    ) -> Result<TableInfo, ChannelError> {
        check_name("database", &database)?;
        if let Some(schema) = &schema {
            check_name("schema", schema)?;
        }
        check_name("table", &table)?;
        self.run_schema_call(connection_id, session_id, move |connection| {
            connection
                .table_details(&database, schema.as_deref(), &table)
                .map_err(Box::new)
        })
        .await
    }

    /// Runs one blocking driver call on the session's connection, opening it
    /// on first use like every other call of the session.
    async fn run_schema_call<T, F>(
        &self,
        connection_id: u64,
        session_id: &str,
        call: F,
    ) -> Result<T, ChannelError>
    where
        T: Send + 'static,
        F: FnOnce(&dyn Connection) -> Result<T, Box<DbError>> + Send + 'static,
    {
        let session = self.session_of(connection_id, session_id)?;
        let profile = self.profile_of_session(&session).await?;
        let connection: Arc<dyn Connection> = self.ensure_connection(&session, &profile).await?;
        tokio::task::spawn_blocking(move || call(connection.as_ref()))
            .await
            .map_err(|error| ChannelError::new(error_code::INTERNAL, error.to_string()))?
            .map_err(|error| end_failed_hop(&session).unwrap_or_else(|| schema_error(error)))
    }
}

fn check_name(what: &str, value: &str) -> Result<(), ChannelError> {
    if value.is_empty() || value.len() > MAX_NAME_BYTES || value.contains('\0') {
        return Err(ChannelError::new(
            error_code::INVALID_REQUEST,
            format!("the {what} name must be 1 to {MAX_NAME_BYTES} bytes and contain no NUL"),
        ));
    }
    Ok(())
}

/// A driver's failure as the code the desktop branches on: a missing object
/// and an unsupported call are answers, not execution failures.
fn schema_error(error: Box<DbError>) -> ChannelError {
    let code = match *error {
        DbError::ObjectNotFound(_) => error_code::OBJECT_NOT_FOUND,
        DbError::NotSupported(_) => error_code::NOT_SUPPORTED,
        _ => error_code::EXECUTION_FAILED,
    };
    ChannelError::new(code, error.to_string())
}
