use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dbflux_core::QueryHandle;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_egress_http::EgressPolicy;
use dbflux_egress_http::client::header::RETRY_AFTER;
use dbflux_egress_http::client::{Client, RequestBuilder, Response, Url};

use super::retry::{MAX_ATTEMPTS, RequestKind, retry_delay};
use super::session::SessionState;
use super::wire::QueryResults;
use super::{ProtocolError, ProtocolFlavor};

const MAX_PAGE_BYTES: u64 = 128 * 1024 * 1024;
const MAX_ERROR_BYTES: u64 = 64 * 1024;
const ERROR_BODY_CHARS: usize = 512;

pub struct ProtocolSettings {
    pub flavor: ProtocolFlavor,
    pub endpoint: String,
    pub user: String,
    pub password: Option<SecretString>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub timeout: Duration,
    /// How the client reaches the coordinator: the desktop's, or the strict
    /// egress of a daemon, through the hop the profile names.
    pub egress: EgressPolicy,
}

/// Per-statement inputs that do not belong to the session.
#[derive(Debug, Clone, Default)]
pub struct StatementOptions {
    /// Catalog for this statement only; replaces the session catalog and drops
    /// the session schema, which belongs to the session catalog.
    pub catalog: Option<String>,
    /// Schema for this statement only; wins over the session schema.
    pub schema: Option<String>,
    /// Rows to keep. Rows past it are dropped without being retained and the
    /// result is marked truncated; the statement still runs to completion
    /// unless `stop_at_row_limit` is set.
    pub row_limit: Option<usize>,
    /// Cancel the rest of the statement once a row past `row_limit` arrived.
    /// Only for statements known to be reads: a write that is cut short
    /// leaves its effects half applied, and later pages could carry its error.
    pub stop_at_row_limit: bool,
    /// Session properties sent with this statement only, as raw name and
    /// already-encoded value.
    pub session_properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultColumn {
    pub name: String,
    pub type_name: String,
}

#[derive(Debug, Default)]
pub struct StatementResult {
    pub columns: Vec<ResultColumn>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub update_count: Option<u64>,
    /// Rows past the row limit existed and were dropped.
    pub truncated: bool,
}

struct Transport {
    http: Client,
    statement_url: Url,
    flavor: ProtocolFlavor,
    user: String,
    password: Option<SecretString>,
}

#[derive(Default)]
struct FlightState {
    cancelled: bool,
    /// Set when the statement ended. A cancel that arrives afterwards finds
    /// nothing to cancel, so cancellation and completion never both win.
    finished: bool,
    next_uri: Option<Url>,
}

/// State shared between the thread running one statement and any thread that
/// cancels it. Every statement gets its own, so cancelling or starting one
/// never touches another.
#[derive(Default)]
struct Flight {
    state: Mutex<FlightState>,
    changed: Condvar,
}

impl Flight {
    fn is_cancelled(&self) -> bool {
        lock(&self.state).cancelled
    }

    /// Records the `nextUri` the statement is about to poll. When the
    /// statement was cancelled meanwhile, hands the uri back so the caller can
    /// release it on the server.
    fn advance(&self, uri: Url) -> Result<(), Url> {
        let mut state = lock(&self.state);
        if state.cancelled {
            return Err(uri);
        }
        state.next_uri = Some(uri);
        Ok(())
    }

    /// Ends the statement and reports whether a cancel won. Every cancel that
    /// comes later reports the statement as no longer running.
    fn finish(&self) -> bool {
        let mut state = lock(&self.state);
        state.finished = true;
        state.next_uri = None;
        state.cancelled
    }

    /// Waits out a retry delay, waking early when the statement is cancelled.
    /// Returns whether it was cancelled.
    fn wait_unless_cancelled(&self, delay: Duration) -> bool {
        let state = lock(&self.state);
        let (state, _timed_out) = self
            .changed
            .wait_timeout_while(state, delay, |state| !state.cancelled)
            .unwrap_or_else(PoisonError::into_inner);
        state.cancelled
    }

    /// Marks the statement cancelled and sends `DELETE` on its latest
    /// `nextUri`. A statement that has no `nextUri` yet notices the flag as
    /// soon as it receives one. Returns whether the statement was still
    /// running.
    ///
    /// A `DELETE` that fails keeps its uri, unless polling already supplied a
    /// newer one, so asking again retries it.
    fn cancel(&self, transport: &Transport) -> Result<bool, ProtocolError> {
        let uri = {
            let mut state = lock(&self.state);
            if state.finished {
                return Ok(false);
            }
            state.cancelled = true;
            self.changed.notify_all();
            state.next_uri.take()
        };
        if let Some(uri) = uri
            && let Err(error) = transport.delete(&uri)
        {
            let mut state = lock(&self.state);
            if !state.finished && state.next_uri.is_none() {
                state.next_uri = Some(uri);
            }
            return Err(error);
        }
        Ok(true)
    }
}

/// The user statements running on one connection, oldest first. Internal
/// statements (introspection, ping) are never listed, so a cancel cannot reach
/// them and they cannot disturb a listed statement.
#[derive(Default)]
struct Registry {
    running: Mutex<Vec<(QueryHandle, Arc<Flight>)>>,
}

impl Registry {
    fn enter(self: &Arc<Self>, statement: &QueryHandle) -> (Arc<Flight>, Registration) {
        let flight = Arc::new(Flight::default());
        lock(&self.running).push((statement.clone(), Arc::clone(&flight)));
        let registration = Registration {
            registry: Arc::clone(self),
            statement: statement.clone(),
        };
        (flight, registration)
    }

    fn all(&self) -> Vec<Arc<Flight>> {
        lock(&self.running)
            .iter()
            .map(|(_, flight)| Arc::clone(flight))
            .collect()
    }

    fn find(&self, statement: &QueryHandle) -> Option<Arc<Flight>> {
        lock(&self.running)
            .iter()
            .find(|(handle, _)| handle.id == statement.id)
            .map(|(_, flight)| Arc::clone(flight))
    }
}

/// Removes a statement from the registry when it ends, however it ends.
struct Registration {
    registry: Arc<Registry>,
    statement: QueryHandle,
}

impl Drop for Registration {
    fn drop(&mut self) {
        lock(&self.registry.running).retain(|(handle, _)| handle.id != self.statement.id);
    }
}

pub struct ProtocolClient {
    transport: Arc<Transport>,
    session: Mutex<SessionState>,
    registry: Arc<Registry>,
}

/// Cancels the user statements a [`ProtocolClient`] is running. Cheap to clone
/// and usable from any thread. Clones share the cancelled marker.
#[derive(Clone)]
pub struct CancelHandle {
    transport: Arc<Transport>,
    registry: Arc<Registry>,
    requested: Arc<AtomicBool>,
}

impl CancelHandle {
    /// Cancels every user statement running at the moment of the call: each is
    /// marked cancelled and gets `DELETE` on its own latest `nextUri`, and its
    /// polling loop then returns [`ProtocolError::Cancelled`]. Statements that
    /// start afterwards are not affected, and with nothing running this does
    /// nothing. Every statement is attempted; the first failure is returned.
    pub fn cancel(&self) -> Result<(), ProtocolError> {
        self.requested.store(true, Ordering::SeqCst);
        let mut outcome = Ok(());
        for flight in self.registry.all() {
            let result = flight.cancel(&self.transport).map(|_running| ());
            if outcome.is_ok() {
                outcome = result;
            }
        }
        outcome
    }

    /// Whether [`cancel`](Self::cancel) was called on this handle.
    pub fn is_cancelled(&self) -> bool {
        self.requested.load(Ordering::SeqCst)
    }
}

/// Checks the shape of a coordinator URL: http or https, a host, no
/// credentials, no query or fragment.
pub fn validate_endpoint(endpoint: &str) -> Result<Url, ProtocolError> {
    let url = Url::parse(endpoint)
        .map_err(|_| ProtocolError::InvalidEndpoint("URL is not valid".to_string()))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(ProtocolError::InvalidEndpoint(
            "URL scheme must be http or https".to_string(),
        ));
    }
    if url.host_str().is_none() {
        return Err(ProtocolError::InvalidEndpoint(
            "URL must include a host".to_string(),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ProtocolError::InvalidEndpoint(
            "credentials must be supplied through the user and password fields".to_string(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(ProtocolError::InvalidEndpoint(
            "URL query parameters and fragments are not supported".to_string(),
        ));
    }
    Ok(url)
}

impl ProtocolClient {
    pub fn new(settings: ProtocolSettings) -> Result<Self, ProtocolError> {
        let mut statement_url = validate_endpoint(&settings.endpoint)?;
        let has_password = settings
            .password
            .as_ref()
            .is_some_and(|password| !password.expose_secret().is_empty());
        if has_password && statement_url.scheme() != "https" {
            return Err(ProtocolError::InvalidEndpoint(
                "password authentication requires an https:// URL".to_string(),
            ));
        }
        statement_url
            .path_segments_mut()
            .map_err(|()| ProtocolError::InvalidEndpoint("URL cannot be a base".to_string()))?
            .pop_if_empty()
            .extend(["v1", "statement"]);

        // Redirects are never followed: the client is the facade's, which
        // returns a 3xx as the response, so credentials cannot leave the
        // coordinator the profile names.
        let http = settings
            .egress
            .client_builder()
            .timeout(settings.timeout)
            .gzip(true)
            .user_agent(dbflux_core::client_identity())
            .build()
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;

        Ok(Self {
            transport: Arc::new(Transport {
                http,
                statement_url,
                flavor: settings.flavor,
                user: settings.user,
                password: settings.password.filter(|_| has_password),
            }),
            session: Mutex::new(SessionState::new(settings.catalog, settings.schema)),
            registry: Arc::new(Registry::default()),
        })
    }

    pub fn cancel_handle(&self) -> CancelHandle {
        CancelHandle {
            transport: Arc::clone(&self.transport),
            registry: Arc::clone(&self.registry),
            requested: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Runs a user statement that [`cancel_handle`](Self::cancel_handle) and
    /// [`cancel_statement`](Self::cancel_statement) can reach while it runs.
    pub fn execute_tracked(
        &self,
        sql: &str,
        options: &StatementOptions,
        statement: &QueryHandle,
    ) -> Result<StatementResult, ProtocolError> {
        let (flight, _registration) = self.registry.enter(statement);
        self.run_flight(&flight, sql, options)
    }

    /// Cancels `statement` alone. Returns whether it was still running when the
    /// cancel took effect.
    pub fn cancel_statement(&self, statement: &QueryHandle) -> Result<bool, ProtocolError> {
        match self.registry.find(statement) {
            Some(flight) => flight.cancel(&self.transport),
            None => Ok(false),
        }
    }

    /// The user statement started most recently and still running.
    pub fn latest_statement(&self) -> Option<QueryHandle> {
        lock(&self.registry.running)
            .last()
            .map(|(handle, _)| handle.clone())
    }

    pub fn session(&self) -> SessionState {
        lock(&self.session).clone()
    }

    pub fn catalog(&self) -> Option<String> {
        lock(&self.session).catalog.clone()
    }

    /// Switches the session catalog. The schema belongs to the old catalog, so
    /// it is cleared when the catalog changes and kept when it does not.
    pub fn set_catalog(&self, catalog: Option<String>) {
        let mut session = lock(&self.session);
        if session.catalog != catalog {
            session.catalog = catalog;
            session.schema = None;
        }
    }

    /// Runs an internal statement (introspection, ping). It is not
    /// registered, so no cancel reaches it.
    pub fn execute(
        &self,
        sql: &str,
        options: &StatementOptions,
    ) -> Result<StatementResult, ProtocolError> {
        self.run_flight(&Flight::default(), sql, options)
    }

    fn run_flight(
        &self,
        flight: &Flight,
        sql: &str,
        options: &StatementOptions,
    ) -> Result<StatementResult, ProtocolError> {
        let outcome = self.run(flight, sql, options);
        if flight.finish() {
            return Err(ProtocolError::Cancelled);
        }
        outcome
    }

    fn run(
        &self,
        flight: &Flight,
        sql: &str,
        options: &StatementOptions,
    ) -> Result<StatementResult, ProtocolError> {
        let mut collector = Collector::new(options.row_limit);
        let mut response =
            self.transport
                .send_with_retry(flight, RequestKind::Submission, || {
                    self.statement_request(sql, options)
                })?;

        loop {
            let headers = response.headers().clone();
            let page = read_page(response)?;
            lock(&self.session).apply_response_headers(&self.transport.flavor, &headers);
            if let Some(error) = page.error {
                return Err(ProtocolError::Query(error.into()));
            }
            let next_uri = page
                .next_uri
                .as_deref()
                .map(|uri| parse_next_uri(uri, &self.transport.statement_url))
                .transpose()?;
            let rows_dropped = collector.absorb(page.columns, page.data, page.update_count);

            let Some(next_uri) = next_uri else {
                return Ok(collector.finish());
            };
            if rows_dropped && options.stop_at_row_limit {
                self.transport.delete_best_effort(&next_uri);
                return Ok(collector.finish());
            }

            if let Err(uri) = flight.advance(next_uri.clone()) {
                self.transport.delete_best_effort(&uri);
                return Err(ProtocolError::Cancelled);
            }
            response = self
                .transport
                .send_with_retry(flight, RequestKind::Poll, || {
                    self.transport.poll_request(&next_uri)
                })?;
        }
    }

    fn statement_request(&self, sql: &str, options: &StatementOptions) -> RequestBuilder {
        let session = lock(&self.session).clone();
        let flavor = &self.transport.flavor;
        let mut request = self
            .transport
            .authorize(
                self.transport
                    .http
                    .post(self.transport.statement_url.clone()),
                &self.transport.statement_url,
            )
            .header(flavor.header_name("User"), &self.transport.user)
            .header(flavor.header_name("Source"), flavor.source)
            .body(sql.to_string());
        // Without it a Trino server rounds `time` and `timestamp` values to
        // milliseconds and reports the types without their precision.
        if let Some(capabilities) = flavor.client_capabilities {
            request = request.header(flavor.header_name("Client-Capabilities"), capabilities);
        }

        let catalog_overridden = options
            .catalog
            .as_ref()
            .is_some_and(|catalog| session.catalog.as_ref() != Some(catalog));
        let catalog = options.catalog.as_ref().or(session.catalog.as_ref());
        if let Some(catalog) = catalog {
            request = request.header(flavor.header_name("Catalog"), catalog);
        }
        let session_schema = session.schema.as_ref().filter(|_| !catalog_overridden);
        if let Some(schema) = options.schema.as_ref().or(session_schema) {
            request = request.header(flavor.header_name("Schema"), schema);
        }
        for (name, value) in &session.properties {
            request = request.header(flavor.header_name("Session"), format!("{name}={value}"));
        }
        for (name, value) in &options.session_properties {
            request = request.header(flavor.header_name("Session"), format!("{name}={value}"));
        }
        // The header's presence marks a client that understands transactions;
        // without it the server refuses `START TRANSACTION` before it can
        // issue an id. `NONE` stands for no transaction yet.
        let transaction_id = session.transaction_id.as_deref().unwrap_or("NONE");
        request.header(flavor.header_name("Transaction-Id"), transaction_id)
    }
}

impl Transport {
    /// Credentials only travel to the coordinator the client was configured
    /// with, never to another host a `nextUri` might name.
    fn authorize(&self, request: RequestBuilder, target: &Url) -> RequestBuilder {
        match &self.password {
            Some(password) if same_origin(target, &self.statement_url) => {
                request.basic_auth(&self.user, Some(password.expose_secret()))
            }
            _ => request,
        }
    }

    fn poll_request(&self, uri: &Url) -> RequestBuilder {
        self.authorize(self.http.get(uri.clone()), uri)
    }

    /// Sends the request `build` makes, retrying the statuses `kind` allows.
    /// A cancelled flight stops before each attempt and during every wait.
    fn send_with_retry(
        &self,
        flight: &Flight,
        kind: RequestKind,
        build: impl Fn() -> RequestBuilder,
    ) -> Result<Response, ProtocolError> {
        let mut attempt = 1;
        loop {
            if flight.is_cancelled() {
                return Err(ProtocolError::Cancelled);
            }
            let response = build()
                .send()
                .map_err(|error| ProtocolError::Transport(error.to_string()))?;
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok());
            let delay = retry_delay(
                kind,
                response.status().as_u16(),
                retry_after,
                clock_jitter(),
            );
            match delay {
                Some(delay) if attempt < MAX_ATTEMPTS => {
                    if flight.wait_unless_cancelled(delay) {
                        return Err(ProtocolError::Cancelled);
                    }
                    attempt += 1;
                }
                _ => return Ok(response),
            }
        }
    }

    fn delete(&self, uri: &Url) -> Result<(), ProtocolError> {
        let response = self
            .authorize(self.http.delete(uri.clone()), uri)
            .send()
            .map_err(|error| ProtocolError::Transport(error.to_string()))?;
        let status = response.status();
        // 404 and 410 mean the query is already gone, which is what cancelling wants.
        if status.is_success() || matches!(status.as_u16(), 404 | 410) {
            return Ok(());
        }
        Err(ProtocolError::Http {
            status: status.as_u16(),
            body: read_error_body(response),
        })
    }

    fn delete_best_effort(&self, uri: &Url) {
        if let Err(error) = self.delete(uri) {
            log::debug!("Failed to cancel the remaining query results: {error}");
        }
    }
}

struct Collector {
    columns: Vec<ResultColumn>,
    rows: Vec<Vec<serde_json::Value>>,
    update_count: Option<u64>,
    row_limit: Option<usize>,
    truncated: bool,
}

impl Collector {
    fn new(row_limit: Option<usize>) -> Self {
        Self {
            columns: Vec::new(),
            rows: Vec::new(),
            update_count: None,
            row_limit,
            truncated: false,
        }
    }

    /// Folds one page in. `columns` may first appear on a later page. Rows
    /// past the limit are dropped as they arrive, never retained. Returns
    /// whether any row so far was dropped.
    fn absorb(
        &mut self,
        columns: Option<Vec<super::wire::WireColumn>>,
        data: Option<Vec<Vec<serde_json::Value>>>,
        update_count: Option<u64>,
    ) -> bool {
        if self.columns.is_empty()
            && let Some(columns) = columns
        {
            self.columns = columns
                .into_iter()
                .map(|column| ResultColumn {
                    name: column.name,
                    type_name: column.type_name,
                })
                .collect();
        }
        if update_count.is_some() {
            self.update_count = update_count;
        }
        for row in data.into_iter().flatten() {
            match self.row_limit {
                Some(limit) if self.rows.len() >= limit => self.truncated = true,
                _ => self.rows.push(row),
            }
        }
        self.truncated
    }

    fn finish(self) -> StatementResult {
        StatementResult {
            columns: self.columns,
            rows: self.rows,
            update_count: self.update_count,
            truncated: self.truncated,
        }
    }
}

fn read_page(response: Response) -> Result<QueryResults, ProtocolError> {
    let status = response.status();
    if !status.is_success() {
        return Err(ProtocolError::Http {
            status: status.as_u16(),
            body: read_error_body(response),
        });
    }
    let mut body = Vec::new();
    response
        .take(MAX_PAGE_BYTES + 1)
        .read_to_end(&mut body)
        .map_err(|error| ProtocolError::Body(error.to_string()))?;
    if body.len() as u64 > MAX_PAGE_BYTES {
        return Err(ProtocolError::ResponseTooLarge {
            limit: MAX_PAGE_BYTES,
        });
    }
    serde_json::from_slice(&body)
        .map_err(|error| ProtocolError::Protocol(format!("invalid QueryResults JSON: {error}")))
}

fn read_error_body(response: Response) -> String {
    let mut body = Vec::new();
    if let Err(error) = response.take(MAX_ERROR_BYTES).read_to_end(&mut body) {
        return format!("<unreadable body: {error}>");
    }
    String::from_utf8_lossy(&body)
        .trim()
        .chars()
        .take(ERROR_BODY_CHARS)
        .collect()
}

/// Reads a `nextUri`. A coordinator behind a TLS-terminating front that does
/// not forward the original scheme builds its `nextUri` from the request it
/// saw, so it says `http://` for the host and port the client reached over
/// `https://`. That one case is read as the `https://` URI: it is the same
/// origin the client already talks to, and upgrading a scheme can only protect
/// the exchange. A different host or port is left alone, and so stays
/// `http://`, which strict egress refuses and which carries no credentials.
fn parse_next_uri(uri: &str, statement_url: &Url) -> Result<Url, ProtocolError> {
    let mut next = Url::parse(uri)
        .map_err(|_| ProtocolError::Protocol("the server sent an invalid nextUri".to_string()))?;
    let names_the_same_server = next.scheme() == "http"
        && statement_url.scheme() == "https"
        && next.host_str() == statement_url.host_str()
        && next.port().is_some()
        && next.port() == statement_url.port_or_known_default();
    if names_the_same_server && next.set_scheme("https").is_err() {
        return Err(ProtocolError::Protocol(
            "the server sent an invalid nextUri".to_string(),
        ));
    }
    Ok(next)
}

fn same_origin(left: &Url, right: &Url) -> bool {
    left.scheme() == right.scheme()
        && left.host_str() == right.host_str()
        && left.port_or_known_default() == right.port_or_known_default()
}

fn clock_jitter() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::from(elapsed.subsec_nanos()))
        .unwrap_or_default()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
