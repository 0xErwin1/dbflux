//! Applies the schema picked in the editor's context bar to one request.
//!
//! The selection reaches the driver as `ExecutionContext::schema`. PostgreSQL
//! resolves unqualified names through the session `search_path`, so before a
//! request that carries a schema the driver sends one `SET search_path` with
//! that schema first, ahead of the session's original path. This mirrors
//! `USE <database>` on MySQL: the change stays on the shared session and is not
//! undone, so it follows normal transaction semantics and a later request
//! that selects no schema sees the last selected one.

use std::sync::Mutex;

use dbflux_core::{DbError, QueryLanguage, QueryRequest};
use postgres::{Client, error::SqlState};

const READ_SEARCH_PATH: &str = "SHOW search_path";

/// The session's own `search_path`, captured before the driver first sets it
/// so repeated applies replace the selected schema instead of accumulating.
/// Only touched under the client lock.
pub(super) struct SelectedSchemaSession {
    base_search_path: Mutex<Option<String>>,
}

impl SelectedSchemaSession {
    /// Reads the session's `search_path` right after connecting, before any
    /// user SQL can change it, even transaction-locally. When the read fails
    /// the path is read on the first request that selects a schema instead.
    pub(super) fn capture(client: &mut Client) -> Self {
        let base_search_path = match read_search_path(client) {
            Ok(path) => Some(path),
            Err(error) => {
                log::warn!(
                    "[CONNECT] Could not read the session search_path: {}",
                    error
                );
                None
            }
        };

        Self {
            base_search_path: Mutex::new(base_search_path),
        }
    }

    /// Puts the request's selected schema first on the session `search_path`.
    ///
    /// Does nothing when the request selects no schema. A cancelled setup
    /// statement fails the request so the user's SQL does not run. Any other
    /// failure, such as an aborted transaction, is logged and the user's SQL
    /// still runs, so a `ROLLBACK` sent to recover reaches the server.
    pub(super) fn apply(&self, client: &mut Client, request: &QueryRequest) -> Result<(), DbError> {
        let Some(schema) = request
            .execution_context
            .as_ref()
            .and_then(|context| context.schema.as_deref())
            .filter(|schema| !schema.is_empty())
        else {
            return Ok(());
        };

        match self.try_apply(client, schema) {
            Ok(()) => Ok(()),
            Err(error) if error.code() == Some(&SqlState::QUERY_CANCELED) => {
                log::info!("[QUERY] Query was cancelled while selecting the schema");
                Err(DbError::Cancelled)
            }
            // A batch would recover with its own `ROLLBACK` and run the rest
            // of its statements without the selected schema, so only a single
            // statement, such as that recovering `ROLLBACK`, runs without it.
            Err(error) if QueryLanguage::Sql.statement_count(&request.sql) > 1 => {
                Err(DbError::QueryFailed(
                    format!("Could not select schema \"{schema}\" for this script: {error}").into(),
                ))
            }
            Err(error) => {
                log::warn!(
                    "[QUERY] Could not put the selected schema on the search_path: {}",
                    error
                );
                Ok(())
            }
        }
    }

    fn try_apply(&self, client: &mut Client, schema: &str) -> Result<(), postgres::Error> {
        let mut base = match self.base_search_path.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        if base.is_none() {
            *base = Some(read_search_path(client)?);
        }

        let base_path = base.as_deref().unwrap_or_default();
        let statement = format!(
            "SET search_path TO {}",
            search_path_with_schema_first(schema, base_path)
        );
        client.execute(statement.as_str(), &[])?;
        Ok(())
    }
}

fn read_search_path(client: &mut Client) -> Result<String, postgres::Error> {
    client.query_one(READ_SEARCH_PATH, &[])?.try_get(0)
}

/// The `search_path` value that resolves names in `schema` first and then
/// falls back to the session's `original` path.
pub(super) fn search_path_with_schema_first(schema: &str, original: &str) -> String {
    let quoted = format!("\"{}\"", schema.replace('"', "\"\""));
    if original.trim().is_empty() {
        quoted
    } else {
        format!("{quoted}, {original}")
    }
}

#[cfg(test)]
mod tests {
    use super::search_path_with_schema_first;

    #[test]
    fn selected_schema_goes_first_and_keeps_the_original_path() {
        assert_eq!(
            search_path_with_schema_first("app", "\"$user\", public"),
            "\"app\", \"$user\", public"
        );
    }

    #[test]
    fn selected_schema_is_quoted_as_one_identifier() {
        assert_eq!(
            search_path_with_schema_first("Odd\"Schema, public", "public"),
            "\"Odd\"\"Schema, public\", public"
        );
    }

    #[test]
    fn an_empty_original_path_yields_only_the_selected_schema() {
        assert_eq!(search_path_with_schema_first("app", ""), "\"app\"");
    }
}
