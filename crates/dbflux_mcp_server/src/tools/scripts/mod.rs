//! Script management tools for MCP server.
//!
//! Provides CRUD operations and execution for database scripts stored in
//! the platform-specific scripts directory (~/.local/share/dbflux/scripts/).
//!
//! All tools use `ScriptsDirectory` from `dbflux_core` to manage file operations.

use crate::{
    DbFluxServer,
    governance::{AuditDetails, CallBinding},
    helper::{IntoErrorData, to_json_content},
    state::ServerState,
};
use dbflux_core::{
    Connection, DbError, LanguageService, QueryLanguage, QueryRequest, ReadOnlyEnforcement,
};
use dbflux_policy::ExecutionClassification;
use rmcp::{
    ErrorData,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock},
    schemars::JsonSchema,
    tool, tool_router,
};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ListScriptsParams {
    #[schemars(description = "Optional subfolder path to list (relative to scripts root)")]
    pub path: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetScriptParams {
    #[schemars(description = "Path to the script file (relative to scripts root)")]
    pub path: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateScriptParams {
    #[schemars(description = "Script name (without extension)")]
    pub name: String,

    #[schemars(description = "Script content")]
    pub content: String,

    #[schemars(
        description = "File extension of a query language: sql, js (MongoDB shell), mongodb, redis, red, cypher, cyp, influxql, flux, cql, cwli or ppl. Lua, Python and shell scripts cannot be created"
    )]
    pub extension: String,

    #[schemars(description = "Optional subfolder path (relative to scripts root)")]
    pub folder: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct UpdateScriptParams {
    #[schemars(description = "Path to the script file (relative to scripts root)")]
    pub path: String,

    #[schemars(description = "New script content")]
    pub content: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteScriptParams {
    #[schemars(description = "Path to the script file (relative to scripts root)")]
    pub path: String,

    #[schemars(description = "Confirmation string - must match filename (not full path)")]
    pub confirm: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ExecuteScriptParams {
    #[schemars(description = "Path to the script file (relative to scripts root)")]
    pub path: String,

    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,
}

#[derive(Debug, Serialize)]
#[allow(dead_code)] // Used by list_scripts tool via serde serialization
struct ScriptEntryDto {
    path: String,
    name: String,
    #[serde(rename = "type")]
    entry_type: String,
    extension: Option<String>,
}

#[derive(Debug, Serialize)]
#[allow(dead_code)] // Used by get_script tool via serde serialization
struct ScriptContentDto {
    path: String,
    name: String,
    content: String,
    language: String,
    size: usize,
}

#[derive(Debug, Serialize)]
#[allow(dead_code)] // Used by create_script tool via serde serialization
struct ScriptCreatedDto {
    path: String,
    name: String,
}

#[derive(Debug, Serialize)]
#[allow(dead_code)] // Used by update_script tool via serde serialization
struct ScriptUpdatedDto {
    path: String,
    size: usize,
}

pub const DELETE_CONFIRMATION_ERROR: &str =
    "Confirmation string must match filename (not full path)";

pub fn validate_delete_params(params: &DeleteScriptParams) -> Result<(), String> {
    let path = Path::new(&params.path);
    let filename = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or("Invalid path")?;

    if params.confirm != filename {
        return Err(DELETE_CONFIRMATION_ERROR.to_string());
    }
    Ok(())
}

#[tool_router(router = scripts_router, vis = "pub")]
impl DbFluxServer {
    #[tool(description = "List scripts in the scripts directory")]
    async fn list_scripts(
        &self,
        Parameters(params): Parameters<ListScriptsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let path = params.path.clone();

        self.governance
            .authorize_and_execute(
                "list_scripts",
                None, // Global operation
                ExecutionClassification::Metadata,
                move || async move {
                    let result = Self::list_scripts_impl(state, path.as_deref())
                        .await
                        .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![to_json_content(&result)?]))
                },
            )
            .await
    }

    #[tool(description = "Get script content and metadata")]
    async fn get_script(
        &self,
        Parameters(params): Parameters<GetScriptParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let path = params.path.clone();

        self.governance
            .authorize_and_execute(
                "get_script",
                None, // Global operation
                ExecutionClassification::Read,
                move || async move {
                    let result = Self::get_script_impl(state, &path)
                        .await
                        .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![to_json_content(&result)?]))
                },
            )
            .await
    }

    #[tool(description = "Create a new script file")]
    async fn create_script(
        &self,
        Parameters(params): Parameters<CreateScriptParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let name = params.name.clone();
        let content = params.content.clone();
        let extension = params.extension.clone();
        let folder = params.folder.clone();

        self.governance
            .authorize_and_execute(
                "create_script",
                None, // Global operation
                ExecutionClassification::Write,
                move || async move {
                    let result = Self::create_script_impl(
                        state,
                        &name,
                        &content,
                        &extension,
                        folder.as_deref(),
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![to_json_content(&result)?]))
                },
            )
            .await
    }

    #[tool(
        description = "Update the content of an existing query-language script (sql, js, redis, ...); other script types cannot be edited"
    )]
    async fn update_script(
        &self,
        Parameters(params): Parameters<UpdateScriptParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let path = params.path.clone();
        let content = params.content.clone();

        self.governance
            .authorize_and_execute(
                "update_script",
                None, // Global operation
                ExecutionClassification::Write,
                move || async move {
                    let result = Self::update_script_impl(state, &path, &content)
                        .await
                        .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![to_json_content(&result)?]))
                },
            )
            .await
    }

    #[tool(description = "Delete a script file (requires confirmation)")]
    async fn delete_script(
        &self,
        Parameters(params): Parameters<DeleteScriptParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        // Validate confirmation matches filename
        validate_delete_params(&params).map_err(|e| ErrorData::invalid_params(e, None))?;

        let state = self.state.clone();
        let path = params.path.clone();

        self.governance
            .authorize_and_execute(
                "delete_script",
                None, // Global operation
                ExecutionClassification::Admin,
                move || async move {
                    Self::delete_script_impl(state, &path)
                        .await
                        .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![ContentBlock::text(
                        r#"{"status": "Script deleted successfully"}"#,
                    )]))
                },
            )
            .await
    }

    #[tool(description = "Execute a script against a database connection")]
    async fn execute_script(
        &self,
        Parameters(params): Parameters<ExecuteScriptParams>,
    ) -> Result<CallToolResult, ErrorData> {
        // Read script content to detect language and determine classification
        let state = self.state.clone();
        let script_path = params.path.clone();

        let (content, language) = Self::read_script_for_execution(&state, &script_path)
            .await
            .map_err(|e| e.into_error_data())?;

        // The hash covers the exact buffer that is classified, approved and run:
        // the file is read once, so a rewrite after this point changes nothing
        // about this call and a rewrite before the next one changes the hash an
        // approval was given for.
        let content_sha256 = crate::governance::content_sha256(content.as_bytes());

        // Lua, Python and Bash never run on the connection. Every other script
        // is text the connection runs, so the connection's language rates it,
        // whatever the file extension says.
        let runs_on_connection = !matches!(
            language,
            QueryLanguage::Lua | QueryLanguage::Python | QueryLanguage::Bash
        );

        // Refuse a client that cannot run this before a connection is opened,
        // which runs PreConnect hooks and reads the keyring.
        let profile_driver = Self::profile_driver_rating(&state, &params.connection_id).await;
        let gate_classes = if runs_on_connection {
            preliminary_classifications(
                profile_driver.as_ref().map(|(language, _)| language),
                &content,
            )
        } else {
            vec![ExecutionClassification::Admin]
        };
        self.governance
            .refuse_before_connect("execute_script", &params.connection_id, &gate_classes)
            .await?;

        let connection_for_classification = if runs_on_connection {
            match Self::get_or_connect(state.clone(), &params.connection_id).await {
                Ok(connection) => Some(connection),
                Err(error) => {
                    let enforces_read_only = profile_driver.is_some_and(|(_, enforces)| enforces);
                    let preliminary = gate_classes
                        .first()
                        .copied()
                        .unwrap_or(ExecutionClassification::AdminDestructive);
                    let (classification, _) = govern_read_only(preliminary, enforces_read_only);

                    return self
                        .fail_unconnected_script(
                            &params.connection_id,
                            script_binding(&params.path, &content_sha256, classification),
                            classification,
                            error,
                        )
                        .await;
                }
            }
        } else {
            None
        };

        let classification = match connection_for_classification.as_deref() {
            Some(connection) => Self::detect_execution_classification(
                &content,
                &connection.metadata().query_language,
                Some(connection.language_service()),
            ),
            None => ExecutionClassification::Admin,
        };

        let enforces_read_only = connection_for_classification
            .as_deref()
            .is_some_and(|connection| connection.metadata().enforces_read_only());
        let (classification, read_only) = govern_read_only(classification, enforces_read_only);

        let governance = &self.governance;
        let connection_id = params.connection_id.as_str();
        let script_path = params.path.as_str();

        govern_script_attempts(classification, read_only, |classification, read_only| {
            Self::attempt_bound_script(
                governance,
                BoundScript {
                    state: state.clone(),
                    connection: connection_for_classification.clone(),
                    content: content.clone(),
                    language: language.clone(),
                    connection_id: connection_id.to_string(),
                    binding: script_binding(script_path, &content_sha256, classification),
                },
                classification,
                read_only,
            )
        })
        .await
    }
}

/// What one governed attempt at a script runs: the buffer that was classified
/// and hashed, and the binding its approval and audit record carry.
struct BoundScript {
    state: ServerState,
    /// The connection that rated the script, and the only one it may run on.
    connection: Option<Arc<dyn Connection>>,
    content: String,
    language: QueryLanguage,
    connection_id: String,
    binding: CallBinding,
}

impl DbFluxServer {
    /// Answers for a script whose connection could not be opened: it is
    /// authorized with the class the profile's language gives it and recorded
    /// as a failed execution, so `error` reaches only a client allowed to run
    /// it, and nothing runs.
    ///
    /// A call queued for approval binds that class, so the approval never
    /// covers a run that the connection later rates differently.
    async fn fail_unconnected_script(
        &self,
        connection_id: &str,
        binding: CallBinding,
        classification: ExecutionClassification,
        error: String,
    ) -> Result<CallToolResult, ErrorData> {
        self.governance
            .authorize_and_execute_bound(
                "execute_script",
                Some(connection_id),
                classification,
                binding,
                move || async move { Err(error.into_error_data()) },
            )
            .await
    }

    /// Authorizes one attempt at a script with its binding and, when allowed,
    /// runs it. A read-only refusal from the driver is returned as
    /// [`ScriptAttempt::ReadOnlyRefused`] instead of an error, so the caller
    /// can govern the script again as a write.
    async fn attempt_bound_script(
        governance: &crate::governance::GovernanceMiddleware,
        script: BoundScript,
        classification: ExecutionClassification,
        read_only: ReadOnlyEnforcement,
    ) -> ScriptAttempt {
        let BoundScript {
            state,
            connection,
            content,
            language,
            connection_id,
            binding,
        } = script;
        let refusal: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let handler_refusal = refusal.clone();

        let result = governance
            .authorize_and_execute_bound(
                "execute_script",
                Some(&connection_id),
                classification,
                binding,
                move || async move {
                    let outcome = Self::execute_script_impl(
                        state,
                        connection,
                        &content,
                        &language,
                        classification,
                        read_only,
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    match outcome {
                        ScriptOutcome::Completed(value) => Ok((
                            CallToolResult::success(vec![to_json_content(&value)?]),
                            AuditDetails::default(),
                        )),
                        ScriptOutcome::ReadOnlyRefused(reason) => {
                            if let Ok(mut slot) = handler_refusal.lock() {
                                *slot = Some(reason.clone());
                            }
                            Err(ErrorData::internal_error(reason, None))
                        }
                    }
                },
            )
            .await;

        let refused = refusal.lock().ok().and_then(|mut slot| slot.take());
        match refused {
            Some(reason) => ScriptAttempt::ReadOnlyRefused(reason),
            None => ScriptAttempt::Completed(result),
        }
    }
}

/// The classes the gate checks before connecting for a script the connection
/// runs. `language` is the query language of the profile's driver; without one
/// the script cannot be rated, so only the most restrictive class is checked.
fn preliminary_classifications(
    language: Option<&QueryLanguage>,
    content: &str,
) -> Vec<ExecutionClassification> {
    match language {
        Some(language) => gate_classifications(
            language,
            DbFluxServer::detect_execution_classification(content, language, None),
        ),
        None => vec![ExecutionClassification::AdminDestructive],
    }
}

/// The classes a script may be authorized as, given the classification the
/// language alone produced.
///
/// A query script's final class comes from the connection's driver-owned
/// language service, which the gate cannot consult without connecting, and it
/// may differ from the language-only one in either direction (MongoDB's
/// service rates `db.getCollectionNames()` a read where the fallback says
/// write). A read is also governed as a write on a driver that cannot enforce
/// read-only execution (see [`govern_read_only`]). The gate therefore covers
/// every class, with the language-only one first, and the exact authorization
/// runs after the connection. A script that is never run as a query has the
/// one class it was given.
fn gate_classifications(
    language: &QueryLanguage,
    classification: ExecutionClassification,
) -> Vec<ExecutionClassification> {
    if matches!(
        language,
        QueryLanguage::Lua | QueryLanguage::Python | QueryLanguage::Bash
    ) {
        return vec![classification];
    }

    let mut classes = vec![classification];
    classes.extend(
        [
            ExecutionClassification::Metadata,
            ExecutionClassification::Read,
            ExecutionClassification::Write,
            ExecutionClassification::Destructive,
            ExecutionClassification::AdminSafe,
            ExecutionClassification::Admin,
            ExecutionClassification::AdminDestructive,
        ]
        .into_iter()
        .filter(|class| *class != classification),
    );
    classes
}

/// What an `execute_script` approval and audit record bind to: the script's
/// path and the hash of the exact content that runs, and the classification it
/// is governed as. An approval given for one hash does not cover another.
fn script_binding(
    path: &str,
    content_sha256: &str,
    classification: ExecutionClassification,
) -> CallBinding {
    let mut binding = CallBinding::default();

    binding.payload.insert(
        "content_sha256".to_string(),
        serde_json::json!(content_sha256),
    );
    binding.payload.insert(
        "classification".to_string(),
        serde_json::json!(format!("{classification:?}")),
    );
    binding
        .target
        .insert("path".to_string(), serde_json::json!(path));
    binding.target.insert(
        "content_sha256".to_string(),
        serde_json::json!(content_sha256),
    );

    binding
}

/// What running a script's query produced.
#[derive(Debug)]
enum ScriptOutcome {
    /// The query ran; the value is its serialized result.
    Completed(serde_json::Value),

    /// The driver refused to enforce read-only execution and ran nothing.
    ReadOnlyRefused(String),
}

/// What one governed attempt at a script produced.
enum ScriptAttempt {
    /// The attempt was authorized or denied and, when authorized, ran.
    Completed(Result<CallToolResult, ErrorData>),

    /// The attempt was authorized as a read, but the driver refused to
    /// enforce read-only execution and ran nothing.
    ReadOnlyRefused(String),
}

/// Decides how a script is governed and run from its classification and
/// whether the connection's driver enforces read-only execution.
///
/// A `Read` or `Metadata` script runs with
/// [`ReadOnlyEnforcement::Required`] when the driver enforces it. Otherwise
/// it is governed as `Write`, so the policy decides whether it may run
/// without the database refusing writes. A script is never run as a read
/// without that enforcement. Other classifications are unchanged.
fn govern_read_only(
    classification: ExecutionClassification,
    enforces_read_only: bool,
) -> (ExecutionClassification, ReadOnlyEnforcement) {
    match classification {
        ExecutionClassification::Read | ExecutionClassification::Metadata if enforces_read_only => {
            (classification, ReadOnlyEnforcement::Required)
        }
        ExecutionClassification::Read | ExecutionClassification::Metadata => {
            (ExecutionClassification::Write, ReadOnlyEnforcement::None)
        }
        _ => (classification, ReadOnlyEnforcement::None),
    }
}

/// Runs a governed script attempt and, when the driver refused read-only
/// enforcement at execution time (for example because the session is inside
/// a transaction), runs it once more governed as `Write` without it.
///
/// The refused attempt ran nothing, and the second attempt goes through the
/// policy again, so a refusal can only lead to a run the policy allows for a
/// write: approval, denial, or execution.
async fn govern_script_attempts<F, Fut>(
    classification: ExecutionClassification,
    read_only: ReadOnlyEnforcement,
    mut attempt: F,
) -> Result<CallToolResult, ErrorData>
where
    F: FnMut(ExecutionClassification, ReadOnlyEnforcement) -> Fut,
    Fut: Future<Output = ScriptAttempt>,
{
    let reason = match attempt(classification, read_only).await {
        ScriptAttempt::Completed(result) => return result,
        ScriptAttempt::ReadOnlyRefused(reason) => reason,
    };

    log::info!(
        "execute_script: read-only enforcement was refused ({reason}); governing the script as a write"
    );

    // The refused attempt ran nothing and its usage capability is spent, so the
    // retry takes a fresh telemetry attempt after its own authorization.
    #[cfg(feature = "telemetry")]
    crate::telemetry_usage::reopen_call_claim();

    match attempt(ExecutionClassification::Write, ReadOnlyEnforcement::None).await {
        ScriptAttempt::Completed(result) => result,
        ScriptAttempt::ReadOnlyRefused(reason) => Err(ErrorData::internal_error(reason, None)),
    }
}

/// Runs a script's query on `connection`, reporting a read-only refusal
/// apart from other failures.
///
/// `confirmed_ceiling` and `read_only` come from the policy decision this
/// call follows, never from the MCP client. See
/// `QueryRequest::confirmed_ceiling` and `QueryRequest::read_only`. With
/// `Required`, any `NotSupported` means the driver ran nothing, so the caller
/// may govern the script again.
async fn run_script_query(
    connection: Arc<dyn Connection>,
    query: &str,
    classification: ExecutionClassification,
    read_only: ReadOnlyEnforcement,
) -> Result<ScriptOutcome, String> {
    use crate::helper::script_failure_message;

    let request = QueryRequest {
        sql: query.to_string(),
        params: Vec::new(),
        // No driver row limit: a limit moves a multi-statement script off the
        // driver's batch path (PostgreSQL would run it statement by statement
        // instead of as one implicit transaction). The rows returned to the
        // client are capped after execution instead.
        limit: None,
        offset: None,
        statement_timeout: None,
        database: None,
        execution_context: None,
        confirmed_ceiling: Some(classification),
        read_only,
    };

    let outcome = DbFluxServer::execute_connection_blocking(
        connection,
        crate::execution::DriverWork::for_classification(classification),
        move |connection| match connection.execute(&request) {
            Ok(result) => Ok(Ok(result)),
            Err(DbError::NotSupported(reason)) if request.read_only.is_required() => {
                Ok(Err(reason))
            }
            Err(error) => Err(format!("Query execution failed: {}", error)),
        },
    )
    .await?;

    let result = match outcome {
        Ok(result) => result,
        Err(reason) => return Ok(ScriptOutcome::ReadOnlyRefused(reason)),
    };

    if let Some(failure) = script_failure_message(&result) {
        return Err(failure);
    }

    Ok(ScriptOutcome::Completed(capped_script_json(result)))
}

/// Caps the rows a script returns to the client, per result set, at the
/// limit every read tool uses.
pub(crate) fn cap_script_rows(mut result: dbflux_core::QueryResult) -> dbflux_core::QueryResult {
    let cap = crate::tools::read::SelectDataParams::MAX_LIMIT as usize;

    result.rows.truncate(cap);
    for additional in &mut result.additional_results {
        additional.rows.truncate(cap);
    }

    result
}

/// Serializes a script result capped by [`cap_script_rows`], saying where rows
/// were dropped: `truncated` on the response is true when any result set lost
/// rows, and each entry of `result_sets` carries its own flag, so a client
/// never reads a capped result as complete.
pub(crate) fn capped_script_json(result: dbflux_core::QueryResult) -> serde_json::Value {
    let cap = crate::tools::read::SelectDataParams::MAX_LIMIT as usize;
    let truncated: Vec<bool> = result
        .iter_result_sets()
        .map(|set| set.rows.len() > cap)
        .collect();

    let mut json = crate::helper::serialize_query_result(&cap_script_rows(result));

    if let Some(sets) = json
        .get_mut("result_sets")
        .and_then(serde_json::Value::as_array_mut)
    {
        for (set, was_truncated) in sets.iter_mut().zip(&truncated) {
            if let Some(object) = set.as_object_mut() {
                object.insert("truncated".to_string(), serde_json::json!(was_truncated));
            }
        }
    }
    if let Some(object) = json.as_object_mut() {
        object.insert(
            "truncated".to_string(),
            serde_json::json!(truncated.iter().any(|was_truncated| *was_truncated)),
        );
    }

    json
}

#[cfg(test)]
thread_local! {
    /// Scripts root a test uses instead of the user's data directory. Tests run
    /// on a current-thread runtime, so the thread that sets it serves the call.
    static TEST_SCRIPTS_ROOT: std::cell::RefCell<Option<PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

/// Opens the managed scripts directory every script tool works in.
fn open_scripts_directory() -> Result<dbflux_core::ScriptsDirectory, String> {
    #[cfg(test)]
    if let Some(root) = TEST_SCRIPTS_ROOT.with(|slot| slot.borrow().clone()) {
        return dbflux_core::ScriptsDirectory::new_at(root)
            .map_err(|e| format!("Failed to initialize scripts directory: {}", e));
    }

    dbflux_core::ScriptsDirectory::new()
        .map_err(|e| format!("Failed to initialize scripts directory: {}", e))
}

/// Resolves a client-supplied path against the scripts root.
///
/// `Path::starts_with` compares components without resolving `..`, so a lexical
/// prefix check alone lets `../outside` through. Only plain components are
/// accepted, and the path must then pass [`ensure_resolves_inside_root`].
fn resolve_in_scripts_root(root: &Path, relative: &str) -> Result<PathBuf, String> {
    let has_only_plain_components = Path::new(relative)
        .components()
        .all(|component| matches!(component, Component::Normal(_) | Component::CurDir));

    if !has_only_plain_components {
        return Err(OUTSIDE_SCRIPTS_ROOT.to_string());
    }

    let full_path = root.join(relative);
    ensure_resolves_inside_root(root, &full_path)?;

    Ok(full_path)
}

const OUTSIDE_SCRIPTS_ROOT: &str = "Path is outside scripts root";

/// Checks that the deepest part of `path` that exists on disk lies inside
/// `root` once symlinks are followed, so a path that does not exist yet is
/// judged by the folder it would be created in.
///
/// An entry that exists but cannot be resolved is a dangling symlink, and is
/// refused because writing through it creates its target, wherever that is.
fn ensure_resolves_inside_root(root: &Path, path: &Path) -> Result<(), String> {
    let resolve_error = |error: std::io::Error| format!("Failed to resolve script path: {}", error);

    for candidate in path.ancestors() {
        match std::fs::symlink_metadata(candidate) {
            Ok(_) => {
                return match std::fs::canonicalize(candidate) {
                    Ok(resolved) if resolved.starts_with(root) => Ok(()),
                    Ok(_) => Err(OUTSIDE_SCRIPTS_ROOT.to_string()),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        Err(OUTSIDE_SCRIPTS_ROOT.to_string())
                    }
                    Err(error) => Err(resolve_error(error)),
                };
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(resolve_error(error)),
        }
    }

    Err(OUTSIDE_SCRIPTS_ROOT.to_string())
}

/// The extensions of the query languages a script may have, the ones
/// `QueryLanguage::from_path` maps to a language that runs against a database.
/// The script tools never create or edit anything else (Lua, Python, shell...):
/// those run with the user's full capabilities when the user opens them.
const QUERY_SCRIPT_EXTENSIONS: [&str; 12] = [
    "sql", "js", "mongodb", "redis", "red", "cypher", "cyp", "influxql", "flux", "cql", "cwli",
    "ppl",
];

/// Whether `file_name` ends in the extension of a query language, in any case.
fn has_query_script_extension(file_name: &str) -> bool {
    !matches!(
        QueryLanguage::from_path(Path::new(file_name)),
        None | Some(QueryLanguage::Lua | QueryLanguage::Python | QueryLanguage::Bash)
    )
}

/// Rejects a script file whose extension is not a query language's.
fn validate_script_extension(file_name: &str) -> Result<(), String> {
    if has_query_script_extension(file_name) {
        return Ok(());
    }

    Err(format!(
        "Scripts must be query-language files; allowed extensions: {}",
        QUERY_SCRIPT_EXTENSIONS.join(", ")
    ))
}

/// Rejects a script name or extension that is not a single plain path segment,
/// since both are joined into the file name of the created script, and a file
/// that would not be a query-language script.
fn validate_script_file_name(name: &str, extension: &str) -> Result<(), String> {
    let is_single_segment = |value: &str| {
        let mut components = Path::new(value).components();

        matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(_)), None)
        )
    };

    if !is_single_segment(name) || !is_single_segment(extension) {
        return Err("Script name and extension must not contain path separators".to_string());
    }

    // The file name `ScriptsDirectory::create_file` builds: a name with a dot is
    // kept whole, so it, not the extension argument, decides the file type.
    if name.contains('.') {
        validate_script_extension(name)
    } else {
        validate_script_extension(&format!("{name}.{extension}"))
    }
}

// Implementation methods
// Note: These implementation methods are called by the #[tool] macro-generated code.
// Clippy cannot detect this usage, so we suppress dead_code warnings.
impl DbFluxServer {
    #[allow(dead_code)]
    async fn list_scripts_impl(
        _state: ServerState,
        subfolder: Option<&str>,
    ) -> Result<Vec<ScriptEntryDto>, String> {
        let scripts_dir = open_scripts_directory()?;
        let root = scripts_dir.root_path();

        // Determine the directory to list
        let target_dir = if let Some(path) = subfolder {
            resolve_in_scripts_root(root, path)?
        } else {
            root.to_path_buf()
        };

        // Convert entries to DTOs
        let entries: Vec<ScriptEntryDto> = scripts_dir
            .entries()
            .iter()
            .filter_map(|entry| {
                // Filter entries that match the target directory
                if subfolder.is_some() && !entry.path().starts_with(&target_dir) {
                    return None;
                }

                let relative_path = entry.path().strip_prefix(root).ok()?.to_str()?.to_string();

                match entry {
                    dbflux_core::ScriptEntry::File {
                        name, extension, ..
                    } => Some(ScriptEntryDto {
                        path: relative_path,
                        name: name.clone(),
                        entry_type: "file".to_string(),
                        extension: Some(extension.clone()),
                    }),
                    dbflux_core::ScriptEntry::Folder { name, .. } => Some(ScriptEntryDto {
                        path: relative_path,
                        name: name.clone(),
                        entry_type: "folder".to_string(),
                        extension: None,
                    }),
                }
            })
            .collect();

        Ok(entries)
    }

    #[allow(dead_code)]
    async fn get_script_impl(
        _state: ServerState,
        script_path: &str,
    ) -> Result<ScriptContentDto, String> {
        let scripts_dir = open_scripts_directory()?;
        let root = scripts_dir.root_path();
        let full_path = resolve_in_scripts_root(root, script_path)?;

        if !full_path.exists() {
            return Err("Script not found".to_string());
        }

        if !full_path.is_file() {
            return Err("Path is not a file".to_string());
        }

        let content = std::fs::read_to_string(&full_path)
            .map_err(|e| format!("Failed to read script: {}", e))?;

        let filename = full_path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| "Invalid filename".to_string())?
            .to_string();

        let language = QueryLanguage::from_path(&full_path)
            .map(|l| l.display_name().to_string())
            .unwrap_or_else(|| "Unknown".to_string());

        let size = content.len();

        Ok(ScriptContentDto {
            path: script_path.to_string(),
            name: filename,
            content,
            language,
            size,
        })
    }

    #[allow(dead_code)]
    async fn create_script_impl(
        _state: ServerState,
        name: &str,
        content: &str,
        extension: &str,
        folder: Option<&str>,
    ) -> Result<ScriptCreatedDto, String> {
        let mut scripts_dir = open_scripts_directory()?;
        let root = scripts_dir.root_path().to_path_buf();

        // Determine parent directory
        validate_script_file_name(name, extension)?;

        let parent = folder
            .map(|folder_path| resolve_in_scripts_root(&root, folder_path))
            .transpose()?;

        // Mirrors the file name `ScriptsDirectory::create_file` builds, so a
        // dangling symlink with that name is refused before it is written through.
        let file_name = if name.contains('.') {
            name.to_string()
        } else {
            format!("{}.{}", name, extension)
        };
        let target_dir = parent.as_deref().unwrap_or(&root);
        ensure_resolves_inside_root(&root, &target_dir.join(file_name))?;

        // Create the file
        let created_path = scripts_dir
            .create_file(parent.as_deref(), name, extension)
            .map_err(|e| format!("Failed to create script file: {}", e))?;

        // Write content
        std::fs::write(&created_path, content)
            .map_err(|e| format!("Failed to write script content: {}", e))?;

        let relative_path = created_path
            .strip_prefix(&root)
            .map_err(|_| "Failed to compute relative path".to_string())?
            .to_str()
            .ok_or_else(|| "Invalid path encoding".to_string())?
            .to_string();

        let filename = created_path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| "Invalid filename".to_string())?
            .to_string();

        Ok(ScriptCreatedDto {
            path: relative_path,
            name: filename,
        })
    }

    #[allow(dead_code)]
    async fn update_script_impl(
        _state: ServerState,
        script_path: &str,
        content: &str,
    ) -> Result<ScriptUpdatedDto, String> {
        let scripts_dir = open_scripts_directory()?;
        let root = scripts_dir.root_path();
        let full_path = resolve_in_scripts_root(root, script_path)?;

        // The extension check reads the path, but a write follows a link to its
        // target, so a `.sql` link could rewrite a script of another language.
        if std::fs::symlink_metadata(&full_path).is_ok_and(|metadata| metadata.is_symlink()) {
            return Err("Script is a symbolic link and cannot be updated".to_string());
        }

        if !full_path.exists() {
            return Err("Script not found".to_string());
        }

        if !full_path.is_file() {
            return Err("Path is not a file".to_string());
        }

        validate_script_extension(&full_path.to_string_lossy())?;

        std::fs::write(&full_path, content)
            .map_err(|e| format!("Failed to write script: {}", e))?;

        Ok(ScriptUpdatedDto {
            path: script_path.to_string(),
            size: content.len(),
        })
    }

    #[allow(dead_code)]
    async fn delete_script_impl(_state: ServerState, script_path: &str) -> Result<(), String> {
        let mut scripts_dir = open_scripts_directory()?;
        let root = scripts_dir.root_path();
        let full_path = resolve_in_scripts_root(root, script_path)?;

        if !full_path.exists() {
            return Err("Script not found".to_string());
        }

        scripts_dir
            .delete(&full_path)
            .map_err(|e| format!("Failed to delete script: {}", e))?;

        Ok(())
    }

    #[allow(dead_code)]
    async fn read_script_for_execution(
        _state: &ServerState,
        script_path: &str,
    ) -> Result<(String, QueryLanguage), String> {
        let scripts_dir = open_scripts_directory()?;
        let root = scripts_dir.root_path();
        let full_path = resolve_in_scripts_root(root, script_path)?;

        if !full_path.exists() {
            return Err("Script not found".to_string());
        }

        let content = std::fs::read_to_string(&full_path)
            .map_err(|e| format!("Failed to read script: {}", e))?;

        let language = QueryLanguage::from_path(&full_path)
            .ok_or_else(|| "Cannot detect query language from file extension".to_string())?;

        Ok((content, language))
    }

    fn detect_execution_classification(
        content: &str,
        language: &QueryLanguage,
        service: Option<&dyn LanguageService>,
    ) -> dbflux_policy::ExecutionClassification {
        use dbflux_core::classify_query_for_governance;
        use dbflux_policy::ExecutionClassification;

        // Non-query scripts are always classified as Admin
        match language {
            QueryLanguage::Lua | QueryLanguage::Python | QueryLanguage::Bash => {
                return ExecutionClassification::Admin;
            }
            _ => {}
        }

        // For query languages, use the safety module to classify, consulting
        // the driver's language service when one is available.
        classify_query_for_governance(language, content, service)
    }

    /// The query language of the profile's driver and whether it enforces
    /// read-only execution, known without connecting.
    async fn profile_driver_rating(
        state: &ServerState,
        connection_id: &str,
    ) -> Option<(QueryLanguage, bool)> {
        let profile_id = uuid::Uuid::parse_str(connection_id).ok()?;
        let driver_id = state
            .profile_manager
            .read()
            .await
            .find_by_id(profile_id)?
            .driver_id();

        state.driver_registry.get(&driver_id).map(|driver| {
            let metadata = driver.metadata();
            (
                metadata.query_language.clone(),
                metadata.enforces_read_only(),
            )
        })
    }

    #[allow(dead_code)]
    async fn execute_script_impl(
        state: ServerState,
        connection: Option<Arc<dyn Connection>>,
        content: &str,
        language: &QueryLanguage,
        classification: dbflux_policy::ExecutionClassification,
        read_only: ReadOnlyEnforcement,
    ) -> Result<ScriptOutcome, String> {
        // Only SQL/MongoDB/Redis queries are supported for execution
        match language {
            QueryLanguage::Sql
            | QueryLanguage::CloudWatchLogsInsightsQl
            | QueryLanguage::OpenSearchPpl
            | QueryLanguage::OpenSearchSql
            | QueryLanguage::MongoQuery
            | QueryLanguage::RedisCommands
            | QueryLanguage::Cql
            | QueryLanguage::Cypher
            | QueryLanguage::InfluxQuery
            | QueryLanguage::Flux => {
                state.refuse_if_closing()?;
                let connection = connection.ok_or("The script has no rated connection")?;

                run_script_query(connection, content, classification, read_only).await
            }
            QueryLanguage::Lua | QueryLanguage::Python | QueryLanguage::Bash => Err(
                "Script language not supported for execution (only database queries)".to_string(),
            ),
            QueryLanguage::Custom(_) => {
                Err("Custom language not supported for execution".to_string())
            }
        }
    }
}

#[cfg(test)]
mod governed_tests;

#[cfg(test)]
mod tests {
    use super::{resolve_in_scripts_root, validate_script_file_name};
    use std::fs;

    fn scripts_root() -> (tempfile::TempDir, std::path::PathBuf) {
        let parent = tempfile::tempdir().expect("create temp dir");
        let root = parent.path().join("scripts");
        fs::create_dir(&root).expect("create scripts root");
        let root = fs::canonicalize(&root).expect("canonicalize scripts root");

        (parent, root)
    }

    #[test]
    fn resolves_a_nested_script_inside_the_root() {
        let (_parent, root) = scripts_root();

        let resolved = resolve_in_scripts_root(&root, "reports/daily.sql").expect("inside root");

        assert_eq!(resolved, root.join("reports/daily.sql"));
    }

    #[test]
    fn rejects_parent_directory_traversal() {
        let (parent, root) = scripts_root();
        fs::write(parent.path().join("secret.txt"), "secret").expect("write outside file");

        for path in [
            "../secret.txt",
            "reports/../../secret.txt",
            "./../secret.txt",
        ] {
            assert!(
                resolve_in_scripts_root(&root, path).is_err(),
                "{path} must be rejected"
            );
        }
    }

    #[test]
    fn rejects_absolute_paths() {
        let (parent, root) = scripts_root();
        let absolute = parent.path().join("secret.txt");

        let result = resolve_in_scripts_root(&root, absolute.to_str().expect("utf-8 path"));

        assert!(result.is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_symlink_that_leads_out_of_the_root() {
        let (parent, root) = scripts_root();
        let outside = parent.path().join("secret.sql");
        fs::write(&outside, "SELECT 1;").expect("write outside file");
        std::os::unix::fs::symlink(&outside, root.join("escape.sql")).expect("create symlink");

        assert!(resolve_in_scripts_root(&root, "escape.sql").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_missing_path_below_a_symlink_that_leads_out_of_the_root() {
        let (parent, root) = scripts_root();
        let outside = parent.path().join("outside");
        fs::create_dir(&outside).expect("create outside dir");
        std::os::unix::fs::symlink(&outside, root.join("escape")).expect("create symlink");

        assert!(resolve_in_scripts_root(&root, "escape/new-folder").is_err());
        assert!(resolve_in_scripts_root(&root, "escape/new-folder/new.sql").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_a_dangling_symlink() {
        let (parent, root) = scripts_root();
        let missing_target = parent.path().join("created-outside.sql");
        std::os::unix::fs::symlink(&missing_target, root.join("dangling.sql"))
            .expect("create symlink");

        assert!(resolve_in_scripts_root(&root, "dangling.sql").is_err());
    }

    #[test]
    fn accepts_a_missing_path_below_an_existing_folder() {
        let (_parent, root) = scripts_root();
        fs::create_dir(root.join("reports")).expect("create folder");

        let resolved =
            resolve_in_scripts_root(&root, "reports/new/weekly.sql").expect("inside root");

        assert_eq!(resolved, root.join("reports/new/weekly.sql"));
    }

    #[test]
    fn accepts_a_plain_file_name_and_extension() {
        assert!(validate_script_file_name("weekly", "sql").is_ok());
        assert!(validate_script_file_name("weekly.sql", "sql").is_ok());
    }

    #[test]
    fn accepts_every_query_language_extension_in_any_case() {
        for extension in super::QUERY_SCRIPT_EXTENSIONS {
            assert!(
                validate_script_file_name("job", extension).is_ok(),
                "{extension} must be accepted"
            );
            assert!(
                validate_script_file_name("job", &extension.to_uppercase()).is_ok(),
                "{extension} must be accepted in upper case"
            );
        }
        assert!(validate_script_file_name("job", "Sql").is_ok());
    }

    #[test]
    fn rejects_extensions_that_are_not_a_query_language() {
        for extension in [
            "lua", "py", "sh", "bash", "zsh", "ps1", "rb", "pl", "LUA", "Sh", "exe", "txt",
        ] {
            let error = validate_script_file_name("job", extension)
                .expect_err(&format!("{extension:?} must be rejected"));

            assert!(
                error.contains("sql") && error.contains("redis") && error.contains("js"),
                "the error must name the allowed extensions: {error}"
            );
        }
    }

    #[test]
    fn rejects_a_name_that_carries_its_own_non_query_extension() {
        // `ScriptsDirectory::create_file` keeps a name that contains a dot as the
        // whole file name, so the extension argument does not decide the file type.
        for name in ["job.lua", "job.sql.sh", "job.v2", ".lua"] {
            assert!(
                validate_script_file_name(name, "sql").is_err(),
                "{name:?} must be rejected"
            );
        }
        assert!(validate_script_file_name("job.sql", "lua").is_ok());
    }

    #[test]
    fn the_listed_extensions_are_the_query_languages_the_script_mapping_knows() {
        for extension in super::QUERY_SCRIPT_EXTENSIONS {
            let language = dbflux_core::QueryLanguage::from_path(std::path::Path::new(&format!(
                "x.{extension}"
            )));
            assert!(
                matches!(
                    language,
                    Some(ref language) if !matches!(
                        language,
                        dbflux_core::QueryLanguage::Lua
                            | dbflux_core::QueryLanguage::Python
                            | dbflux_core::QueryLanguage::Bash
                    )
                ),
                "{extension} is not a query language: {language:?}"
            );
        }
    }

    #[test]
    fn rejects_file_names_and_extensions_with_path_segments() {
        let cases = [
            ("../escape", "sql"),
            ("../../escape.sql", "sql"),
            ("nested/escape", "sql"),
            ("weekly", "sql/../../escape"),
            ("..", "sql"),
            ("", "sql"),
        ];

        for (name, extension) in cases {
            assert!(
                validate_script_file_name(name, extension).is_err(),
                "{name:?} with {extension:?} must be rejected"
            );
        }
    }

    mod read_only {
        use super::super::{
            ScriptAttempt, ScriptOutcome, govern_read_only, govern_script_attempts,
            run_script_query,
        };
        use dbflux_core::{
            Connection, ConnectionProfile, DbConfig, DbKind, ExecutionClassification,
            ReadOnlyEnforcement,
        };
        use dbflux_test_support::FakeDriver;
        use rmcp::model::CallToolResult;
        use std::sync::{Arc, Mutex};

        type Attempts = Arc<Mutex<Vec<(ExecutionClassification, ReadOnlyEnforcement)>>>;

        fn connect(driver: &FakeDriver) -> Arc<dyn Connection> {
            let profile = ConnectionProfile::new("fake", DbConfig::default_postgres());
            driver.connect_arc(&profile).expect("fake connection")
        }

        fn received_flags(driver: &FakeDriver) -> Vec<ReadOnlyEnforcement> {
            driver
                .stats()
                .executed_requests
                .iter()
                .map(|request| request.read_only)
                .collect()
        }

        /// Governs and runs `SELECT 1` the way `execute_script` does, with
        /// the authorization step replaced by a recorder of the
        /// classification and read-only flag each attempt was governed with.
        async fn govern_and_run(
            driver: &FakeDriver,
            classification: ExecutionClassification,
        ) -> Vec<(ExecutionClassification, ReadOnlyEnforcement)> {
            let connection = connect(driver);
            let (classification, read_only) =
                govern_read_only(classification, connection.metadata().enforces_read_only());

            let attempts: Attempts = Arc::new(Mutex::new(Vec::new()));
            let result =
                govern_script_attempts(classification, read_only, |classification, read_only| {
                    attempts
                        .lock()
                        .expect("attempts mutex")
                        .push((classification, read_only));
                    let connection = connection.clone();
                    async move {
                        match run_script_query(connection, "SELECT 1", classification, read_only)
                            .await
                        {
                            Ok(ScriptOutcome::Completed(_)) => {
                                ScriptAttempt::Completed(Ok(CallToolResult::success(Vec::new())))
                            }
                            Ok(ScriptOutcome::ReadOnlyRefused(reason)) => {
                                ScriptAttempt::ReadOnlyRefused(reason)
                            }
                            Err(error) => ScriptAttempt::Completed(Err(
                                rmcp::ErrorData::internal_error(error, None),
                            )),
                        }
                    }
                })
                .await;

            assert!(result.is_ok(), "the script should run: {result:?}");
            attempts.lock().expect("attempts mutex").clone()
        }

        #[test]
        fn read_scripts_require_enforcement_only_where_the_driver_provides_it() {
            for classification in [
                ExecutionClassification::Read,
                ExecutionClassification::Metadata,
            ] {
                assert_eq!(
                    govern_read_only(classification, true),
                    (classification, ReadOnlyEnforcement::Required)
                );
                assert_eq!(
                    govern_read_only(classification, false),
                    (ExecutionClassification::Write, ReadOnlyEnforcement::None)
                );
            }

            for classification in [
                ExecutionClassification::Write,
                ExecutionClassification::Destructive,
                ExecutionClassification::AdminSafe,
                ExecutionClassification::Admin,
                ExecutionClassification::AdminDestructive,
            ] {
                for enforces in [true, false] {
                    assert_eq!(
                        govern_read_only(classification, enforces),
                        (classification, ReadOnlyEnforcement::None)
                    );
                }
            }
        }

        #[tokio::test]
        async fn a_read_script_on_an_enforcing_driver_carries_required() {
            let driver = FakeDriver::new(DbKind::Postgres).with_read_only_enforcement();

            let attempts = govern_and_run(&driver, ExecutionClassification::Read).await;

            assert_eq!(
                attempts,
                vec![(ExecutionClassification::Read, ReadOnlyEnforcement::Required)]
            );
            assert_eq!(received_flags(&driver), vec![ReadOnlyEnforcement::Required]);
        }

        #[tokio::test]
        async fn a_read_script_on_a_mongodb_connection_runs_as_a_read_with_required() {
            let driver = FakeDriver::new(DbKind::MongoDB);

            let attempts = govern_and_run(&driver, ExecutionClassification::Read).await;

            assert_eq!(
                attempts,
                vec![(ExecutionClassification::Read, ReadOnlyEnforcement::Required)]
            );
            assert_eq!(received_flags(&driver), vec![ReadOnlyEnforcement::Required]);
            assert_eq!(
                driver.stats().executed_requests[0].confirmed_ceiling,
                Some(ExecutionClassification::Read)
            );
        }

        #[tokio::test]
        async fn a_read_script_on_a_redis_connection_runs_as_a_read_with_required() {
            let driver = FakeDriver::new(DbKind::Redis);

            let attempts = govern_and_run(&driver, ExecutionClassification::Read).await;

            assert_eq!(
                attempts,
                vec![(ExecutionClassification::Read, ReadOnlyEnforcement::Required)]
            );
            assert_eq!(received_flags(&driver), vec![ReadOnlyEnforcement::Required]);
        }

        #[tokio::test]
        async fn a_read_script_on_a_non_enforcing_driver_is_governed_as_a_write() {
            let driver = FakeDriver::new(DbKind::Postgres);

            let attempts = govern_and_run(&driver, ExecutionClassification::Read).await;

            assert_eq!(
                attempts,
                vec![(ExecutionClassification::Write, ReadOnlyEnforcement::None)]
            );
            assert_eq!(received_flags(&driver), vec![ReadOnlyEnforcement::None]);
        }

        #[tokio::test]
        async fn a_read_script_refused_at_execution_is_governed_again_as_a_write() {
            let driver = FakeDriver::new(DbKind::Postgres).with_read_only_refusal();

            let attempts = govern_and_run(&driver, ExecutionClassification::Metadata).await;

            assert_eq!(
                attempts,
                vec![
                    (
                        ExecutionClassification::Metadata,
                        ReadOnlyEnforcement::Required
                    ),
                    (ExecutionClassification::Write, ReadOnlyEnforcement::None),
                ]
            );
            assert_eq!(
                received_flags(&driver),
                vec![ReadOnlyEnforcement::Required, ReadOnlyEnforcement::None]
            );
        }

        #[tokio::test]
        async fn a_script_stopped_mid_run_is_reported_as_an_error() {
            let mut stopped = dbflux_core::QueryResult::empty();
            stopped.metadata_extra = Some(std::collections::HashMap::from([(
                "script_failure".to_string(),
                serde_json::json!({
                    "index": 1,
                    "message": ".aggregate() is classified Write, which exceeds the confirmed Read ceiling for this run",
                }),
            )]));
            let driver = FakeDriver::new(DbKind::MongoDB).with_default_result(stopped);
            let connection = connect(&driver);

            let outcome = run_script_query(
                connection,
                "db.a.find({}); db.a.aggregate([{$merge: 'x'}]);",
                ExecutionClassification::Read,
                ReadOnlyEnforcement::Required,
            )
            .await;

            assert!(
                matches!(outcome, Err(ref message) if message.contains("exceeds the confirmed Read ceiling")),
                "{outcome:?}"
            );
        }

        #[tokio::test]
        async fn other_failures_are_reported_without_a_second_attempt() {
            let driver = FakeDriver::new(DbKind::Postgres)
                .with_read_only_enforcement()
                .with_default_error("boom");
            let connection = connect(&driver);

            let outcome = run_script_query(
                connection,
                "SELECT 1",
                ExecutionClassification::Read,
                ReadOnlyEnforcement::Required,
            )
            .await;

            assert!(
                matches!(outcome, Err(ref message) if message.contains("boom")),
                "{outcome:?}"
            );
        }
    }
}
