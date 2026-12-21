use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use dbflux_core::DbError;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_egress_http::EgressPolicy;
use dbflux_egress_http::client::{Client, Url, header};

use super::wire::{
    Batch, BatchCondition, BatchResult, BatchStep, PipelineRequest, PipelineResponse,
    StreamRequest, StreamResponse, StreamResult, WireStatement,
};
use super::{Error, Value, value};

const PIPELINE_PATH: &str = "/v3/pipeline";

/// Bounds the dial and the TLS handshake of each connection. A request has no
/// total timeout: a script can run as long as the server lets it.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// How much of an error answer is read to find its message.
const ERROR_BODY_LIMIT: u64 = 64 * 1024;

/// One statement of a batch with its positional parameters.
#[derive(Debug, Clone, PartialEq)]
pub struct Statement {
    pub sql: String,
    pub params: Vec<Value>,
}

impl Statement {
    pub fn new(sql: impl Into<String>, params: Vec<Value>) -> Self {
        Self {
            sql: sql.into(),
            params,
        }
    }
}

/// A result column. `decl_type` is the type the table declares, absent for an
/// expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub decl_type: Option<String>,
}

/// What one statement of a batch returned.
#[derive(Debug, Clone, PartialEq)]
pub struct StatementResult {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    /// The rows the statement changed. A statement that returns columns
    /// reports 0, because the server answers 0 for it and that would read as
    /// "nothing happened".
    pub rows_affected: u64,
    /// The rowid an `INSERT` into a table with one assigned.
    pub last_insert_rowid: Option<i64>,
}

struct Shared {
    client: Client,
    egress: EgressPolicy,
    token: Option<SecretString>,
    base_url: String,
}

/// The endpoint of one database and the client that reaches it. Every
/// [`Stream`] it opens shares the client's connection pool.
#[derive(Clone)]
pub struct Database {
    shared: Arc<Shared>,
}

impl Database {
    /// Checks `url` against `egress` and builds the client; nothing is sent.
    ///
    /// `libsql://` and `turso://` name an `https://` endpoint. Strict egress
    /// refuses `http://` here, before anything is dialled.
    pub fn new(
        url: &str,
        token: Option<SecretString>,
        egress: &EgressPolicy,
    ) -> Result<Self, DbError> {
        let endpoint = parse_endpoint(url).map_err(DbError::InvalidProfile)?;
        egress.check_endpoint(&endpoint)?;
        let client = egress
            .client_builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .map_err(|error| {
                DbError::connection_failed(format!(
                    "Failed to build the Turso HTTP client: {error}"
                ))
            })?;
        Ok(Self {
            shared: Arc::new(Shared {
                client,
                egress: egress.clone(),
                token,
                base_url: base_of(&endpoint),
            }),
        })
    }

    /// A new stream. The server opens it with the first request.
    pub fn connect(&self) -> Stream {
        Stream {
            shared: Arc::clone(&self.shared),
            state: Mutex::new(StreamState {
                baton: None,
                base_url: self.shared.base_url.clone(),
            }),
            autocommit: AtomicBool::new(true),
        }
    }
}

struct StreamState {
    baton: Option<String>,
    base_url: String,
}

/// One server-side stream: a SQLite connection with its own transaction.
/// Requests on a stream are serialized.
pub struct Stream {
    shared: Arc<Shared>,
    state: Mutex<StreamState>,
    autocommit: AtomicBool,
}

impl Stream {
    /// Whether the stream is in autocommit mode, as the server said after the
    /// last request. A stream that was never used, or that failed, is.
    pub fn is_autocommit(&self) -> bool {
        self.autocommit.load(Ordering::Relaxed)
    }

    /// Runs `statements` in order in one round trip, each only if the one
    /// before it succeeded, and returns every result. The first failure is a
    /// [`Error::BatchStatementFailed`]: what ran before it stays done.
    pub fn batch(&self, statements: Vec<Statement>) -> Result<Vec<StatementResult>, Error> {
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let count = statements.len();
        let batch = build_batch(statements)?;
        let mut state = self.lock();
        let results = self.pipeline(&mut state, vec![StreamRequest::Batch { batch }], true)?;
        match results.into_iter().next() {
            Some(StreamResult::Ok {
                response: StreamResponse::Batch { result },
            }) => decode_batch(result, count),
            Some(StreamResult::Error { error }) => Err(error.into()),
            _ => Err(Error::Http(
                "missing batch result in pipeline response".to_string(),
            )),
        }
    }

    /// Ends the stream on the server, which rolls back what is open on it.
    /// A stream that never reached the server, or that already expired, has
    /// nothing to end, so a failure is not reported.
    pub fn close(&self) {
        let mut state = self.lock();
        if state.baton.is_some()
            && let Err(error) = self.pipeline(&mut state, vec![StreamRequest::Close], false)
        {
            log::debug!("Turso stream close failed: {error}");
        }
        self.reset(&mut state);
    }

    fn lock(&self) -> MutexGuard<'_, StreamState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Forgets the stream. Whatever transaction it held was, or will be,
    /// rolled back by the server, so the stream is back in autocommit mode.
    fn reset(&self, state: &mut StreamState) {
        state.baton = None;
        self.autocommit.store(true, Ordering::Relaxed);
    }

    /// Sends one pipeline and returns the results of `requests`. Any failure
    /// to get a well-formed answer is fatal for the stream (section 9.3): it
    /// is forgotten, the error is returned and the next request opens a new
    /// one. A request is never sent twice: whether running a statement again
    /// is safe is the caller's call.
    fn pipeline(
        &self,
        state: &mut StreamState,
        mut requests: Vec<StreamRequest>,
        track_autocommit: bool,
    ) -> Result<Vec<StreamResult>, Error> {
        if track_autocommit {
            requests.push(StreamRequest::GetAutocommit);
        }
        let expected = requests.len();
        let outcome = self.exchange(state, requests, expected);
        let mut results = match outcome {
            Ok(results) => results,
            Err(error) => {
                self.reset(state);
                return Err(error);
            }
        };
        if track_autocommit {
            match results.pop() {
                Some(StreamResult::Ok {
                    response: StreamResponse::GetAutocommit { is_autocommit },
                }) => self.autocommit.store(is_autocommit, Ordering::Relaxed),
                Some(StreamResult::Ok { response }) => {
                    return Err(Error::Http(format!(
                        "expected the get_autocommit result in the pipeline response, got {response:?}"
                    )));
                }
                Some(StreamResult::Error { error }) => return Err(error.into()),
                None => {
                    return Err(Error::Http(
                        "the pipeline response has no get_autocommit result".to_string(),
                    ));
                }
            }
        }
        Ok(results)
    }

    fn exchange(
        &self,
        state: &mut StreamState,
        requests: Vec<StreamRequest>,
        expected: usize,
    ) -> Result<Vec<StreamResult>, Error> {
        let body = serde_json::to_vec(&PipelineRequest {
            baton: state.baton.clone(),
            requests,
        })
        .map_err(|error| Error::Sql(format!("failed to encode request: {error}")))?;

        let mut request = self
            .shared
            .client
            .post(format!("{}{PIPELINE_PATH}", state.base_url))
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(token) = &self.shared.token {
            request = request.bearer_auth(token.expose_secret());
        }
        let response = request
            .body(body)
            .send()
            .map_err(|error| Error::Http(error.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            return Err(Error::Status {
                status: status.as_u16(),
                message: error_message(response),
            });
        }
        let bytes = response.bytes().map_err(|error| {
            Error::Http(format!("failed to read the pipeline response: {error}"))
        })?;
        let answer: PipelineResponse = serde_json::from_slice(&bytes)
            .map_err(|error| Error::Http(format!("invalid pipeline response: {error}")))?;

        if let Some(base_url) = answer.base_url {
            state.base_url = self.follow(&base_url)?;
        }
        state.baton = answer.baton;
        if answer.results.len() != expected {
            return Err(Error::Http(format!(
                "pipeline response has {} results for {expected} requests",
                answer.results.len()
            )));
        }
        Ok(answer.results)
    }

    /// The `base_url` an answer names for the requests that follow. It must
    /// pass the egress policy the first endpoint passed: a strict daemon is
    /// not sent to an `http://` address by the server it talks to.
    fn follow(&self, base_url: &str) -> Result<String, Error> {
        let endpoint = parse_endpoint(base_url)
            .map_err(|reason| Error::Http(format!("the server named a base_url that {reason}")))?;
        self.shared
            .egress
            .check_endpoint(&endpoint)
            .map_err(|refusal| Error::Http(refusal.to_string()))?;
        Ok(base_of(&endpoint))
    }
}

fn base_of(endpoint: &Url) -> String {
    endpoint.as_str().trim_end_matches('/').to_string()
}

/// Reads the endpoint a URL names. Why it is not one is the error, written to
/// follow "that": `libsql://` and `turso://` are `https://`, `http://` is
/// `http://`, and a URL with credentials, a query or a fragment is refused
/// because the token has its own field.
fn parse_endpoint(url: &str) -> Result<Url, String> {
    let url = url.trim();
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| "has no scheme".to_string())?;
    let scheme = match scheme.to_ascii_lowercase().as_str() {
        "libsql" | "turso" | "https" => "https",
        "http" => "http",
        other => return Err(format!("uses the unsupported scheme '{other}'")),
    };
    let endpoint = Url::parse(&format!("{scheme}://{rest}"))
        .map_err(|error| format!("is not a valid URL ({error})"))?;
    if endpoint.host_str().is_none_or(str::is_empty) {
        return Err("has no host".to_string());
    }
    if !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err("carries credentials, a query or a fragment".to_string());
    }
    Ok(endpoint)
}

/// The `error` or `message` of a JSON error body, empty when it has none.
fn error_message(response: dbflux_egress_http::client::Response) -> String {
    let mut body = Vec::new();
    if response
        .take(ERROR_BODY_LIMIT)
        .read_to_end(&mut body)
        .is_err()
    {
        return String::new();
    }
    let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&body) else {
        return String::new();
    };
    ["error", "message"]
        .iter()
        .find_map(|key| parsed.get(key).and_then(serde_json::Value::as_str))
        .unwrap_or_default()
        .to_string()
}

fn build_batch(statements: Vec<Statement>) -> Result<Batch, Error> {
    let mut steps = Vec::with_capacity(statements.len());
    for (index, statement) in statements.into_iter().enumerate() {
        let args = statement
            .params
            .iter()
            .map(value::encode)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| Error::BatchStatementFailed {
                index,
                error: Box::new(error),
            })?;
        steps.push(BatchStep {
            // A statement runs only if the one before it succeeded.
            condition: index
                .checked_sub(1)
                .and_then(|previous| u32::try_from(previous).ok())
                .map(|step| BatchCondition::Ok { step }),
            stmt: WireStatement {
                sql: statement.sql,
                args,
                named_args: [],
                want_rows: true,
            },
        });
    }
    Ok(Batch { steps })
}

/// Turns the server's per-step answer into one result for each statement, or
/// the error of the first statement that failed.
fn decode_batch(result: BatchResult, count: usize) -> Result<Vec<StatementResult>, Error> {
    let BatchResult {
        step_results,
        step_errors,
    } = result;
    if step_results.len() != count || step_errors.len() != count {
        return Err(Error::Http(format!(
            "batch response has {} results and {} errors for {count} steps",
            step_results.len(),
            step_errors.len()
        )));
    }
    if let Some(step) = step_results
        .iter()
        .zip(&step_errors)
        .position(|(result, error)| result.is_some() && error.is_some())
    {
        return Err(Error::Http(format!(
            "batch response step {step} has both a result and an error"
        )));
    }
    // The results of the statements that ran are decoded before the failure
    // is looked at, so an undecodable value is not hidden behind it.
    let decoded = step_results
        .into_iter()
        .map(|result| result.map(decode_statement).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    if let Some((index, error)) = step_errors
        .into_iter()
        .enumerate()
        .find_map(|(index, error)| error.map(|error| (index, error)))
    {
        return Err(Error::BatchStatementFailed {
            index,
            error: Box::new(error.into()),
        });
    }
    decoded
        .into_iter()
        .enumerate()
        .map(|(index, result)| {
            result.ok_or_else(|| {
                Error::Http(format!(
                    "batch response is missing the result for statement {index}"
                ))
            })
        })
        .collect()
}

fn decode_statement(result: super::wire::StatementResult) -> Result<StatementResult, Error> {
    let columns: Vec<Column> = result
        .cols
        .into_iter()
        .map(|column| Column {
            name: column.name.unwrap_or_default(),
            decl_type: column.decltype,
        })
        .collect();
    let rows = result
        .rows
        .into_iter()
        .map(|row| row.into_iter().map(value::decode).collect())
        .collect::<Result<Vec<Vec<Value>>, _>>()?;
    let last_insert_rowid = result
        .last_insert_rowid
        .map(|rowid| {
            rowid
                .parse::<i64>()
                .map_err(|error| Error::Sql(format!("invalid rowid in server response: {error}")))
        })
        .transpose()?;
    let rows_affected = if columns.is_empty() {
        result.affected_row_count
    } else {
        0
    };
    Ok(StatementResult {
        columns,
        rows,
        rows_affected,
        last_insert_rowid,
    })
}
