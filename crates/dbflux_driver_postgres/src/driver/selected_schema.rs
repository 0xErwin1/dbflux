//! Applies the schema picked in the editor's context bar to one request.
//!
//! The selection reaches the driver as `ExecutionContext::schema`. PostgreSQL
//! resolves unqualified names through the session `search_path`, and every
//! tab on a connection shares one session, so the schema is put first on the
//! path for the request only and the previous path is put back afterwards.

use std::sync::Mutex;

use dbflux_core::QueryRequest;
use postgres::Client;

const READ_SEARCH_PATH: &str = "SELECT current_setting('search_path')";
const SET_SEARCH_PATH: &str = "SELECT set_config('search_path', $1, false)";
/// Puts `$2` back only while the path is still the one the driver set (`$1`),
/// so a `SET search_path` the user ran in the request, or a `ROLLBACK` that
/// already undid the change, is left alone.
///
/// The second column reports whether the restore ran inside a transaction
/// block. The first statement of an implicit transaction starts it, so its
/// statement and transaction timestamps are equal; inside a block opened by
/// an earlier `BEGIN` the transaction started before this statement.
const RESTORE_SEARCH_PATH: &str = "SELECT CASE WHEN current_setting('search_path') = $1 \
     THEN set_config('search_path', $2, false) END, \
     transaction_timestamp() <> statement_timestamp()";

/// A session `search_path` the driver changed for one request.
pub(super) struct SelectedSchemaScope {
    original: String,
    applied: String,
}

impl SelectedSchemaScope {
    /// Puts the request's selected schema first on the session `search_path`.
    ///
    /// Returns `None` when the request selected no schema, or when the session
    /// refuses the change, as it does inside an aborted transaction. The
    /// statement then runs against the path the session already has, so a
    /// `ROLLBACK` sent to recover from that state still reaches the server.
    pub(super) fn apply(client: &mut Client, request: &QueryRequest) -> Option<Self> {
        let schema = request
            .execution_context
            .as_ref()?
            .schema
            .as_deref()
            .filter(|schema| !schema.is_empty())?;

        match Self::try_apply(client, schema) {
            Ok(scope) => Some(scope),
            Err(error) => {
                log::warn!(
                    "[QUERY] Could not put the selected schema on the search_path: {}",
                    error
                );
                None
            }
        }
    }

    fn try_apply(client: &mut Client, schema: &str) -> Result<Self, postgres::Error> {
        let original: String = client.query_one(READ_SEARCH_PATH, &[])?.try_get(0)?;
        let requested = search_path_with_schema_first(schema, &original);
        let applied: String = client
            .query_one(SET_SEARCH_PATH, &[&requested])?
            .try_get(0)?;

        Ok(Self { original, applied })
    }

    /// Returns whether the restore is final. A restore made inside a
    /// transaction block is undone if that block rolls back, while the change
    /// it reverts was made outside the block and survives, so it is not final
    /// until it runs again outside any block.
    fn try_restore(&self, client: &mut Client) -> Result<bool, postgres::Error> {
        let row = client.query_one(RESTORE_SEARCH_PATH, &[&self.applied, &self.original])?;
        let in_transaction_block: bool = row.try_get(1)?;
        Ok(!in_transaction_block)
    }
}

/// Restores that are not final yet.
///
/// A restore fails when the request's own statements left the session in an
/// aborted transaction, and it does not hold when it ran inside a transaction
/// block the request opened: the change was made before that block began, so
/// it survives the user's `ROLLBACK` while the restore does not. Either way it
/// stays owed and runs again on later requests until it runs outside any
/// block. Only touched under the client lock.
#[derive(Default)]
pub(super) struct OwedSearchPathRestores(Mutex<Vec<SelectedSchemaScope>>);

impl OwedSearchPathRestores {
    /// Puts back the path changed for this request, then every path still
    /// owed, newest first, so the session ends on the oldest original.
    pub(super) fn restore(&self, client: &mut Client, scope: Option<SelectedSchemaScope>) {
        let mut owed = match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        owed.extend(scope);

        let mut still_owed = Vec::new();
        while let Some(scope) = owed.pop() {
            match scope.try_restore(client) {
                Ok(true) => {}
                Ok(false) => still_owed.push(scope),
                Err(error) => {
                    log::warn!(
                        "[QUERY] Could not restore the search_path; retrying on the next request: {}",
                        error
                    );
                    still_owed.push(scope);
                }
            }
        }
        still_owed.reverse();
        *owed = still_owed;
    }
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
