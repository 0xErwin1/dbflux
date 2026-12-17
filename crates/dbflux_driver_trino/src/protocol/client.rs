use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dbflux_core::QueryHandle;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use reqwest::blocking::{Client, RequestBuilder, Response};
use reqwest::{Url, redirect::Policy};

use super::retry::{MAX_ATTEMPTS, retry_delay};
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
}

/// Per-statement inputs that do not belong to the session.
#[derive(Debug, Clone, Default)]
pub struct StatementOptions {
    /// Catalog for this statement only; replaces the session catalog and drops
    /// the session schema, which belongs to the session catalog.
    pub catalog: Option<String>,
    /// Rows to keep. The statement is cancelled once more than this arrived.
    pub row_limit: Option<usize>,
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

/// State shared between the thread running one statement and any thread that
/// cancels it. Every statement gets its own, so cancelling or starting one
/// never touches another.
#[derive(Default)]
struct Flight {
    cancelled: AtomicBool,
    next_uri: Mutex<Option<Url>>,
}

impl Flight {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn set_next_uri(&self, uri: Option<Url>) {
        *lock(&self.next_uri) = uri;
    }

    fn take_next_uri(&self) -> Option<Url> {
        lock(&self.next_uri).take()
    }

    /// Marks the statement cancelled and sends `DELETE` on its latest
    /// `nextUri`. A statement that has no `nextUri` yet notices the flag as
    /// soon as it receives one.
    fn cancel(&self, transport: &Transport) -> Result<(), ProtocolError> {
        self.cancelled.store(true, Ordering::SeqCst);
        match self.take_next_uri() {
            Some(uri) => transport.delete(&uri),
            None => Ok(()),
        }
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
            let result = flight.cancel(&self.transport);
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

        let http = Client::builder()
            .timeout(settings.timeout)
            .gzip(true)
            .tcp_nodelay(true)
            .use_rustls_tls()
            .redirect(Policy::none())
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

    /// Cancels `statement` alone. Returns whether it was still running.
    pub fn cancel_statement(&self, statement: &QueryHandle) -> Result<bool, ProtocolError> {
        match self.registry.find(statement) {
            Some(flight) => flight.cancel(&self.transport).map(|()| true),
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
    /// it is cleared.
    pub fn set_catalog(&self, catalog: Option<String>) {
        let mut session = lock(&self.session);
        session.catalog = catalog;
        session.schema = None;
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
        flight.set_next_uri(None);
        outcome.map_err(|error| {
            if flight.is_cancelled() {
                ProtocolError::Cancelled
            } else {
                error
            }
        })
    }

    fn run(
        &self,
        flight: &Flight,
        sql: &str,
        options: &StatementOptions,
    ) -> Result<StatementResult, ProtocolError> {
        let mut collector = Collector::new(options.row_limit);
        let mut response = self
            .transport
            .send_with_retry(|| self.statement_request(sql, options))?;

        loop {
            let headers = response.headers().clone();
            let page = read_page(response)?;
            lock(&self.session).apply_response_headers(&self.transport.flavor, &headers);
            if let Some(error) = page.error {
                return Err(ProtocolError::Query(error.into()));
            }
            let next_uri = page.next_uri.as_deref().map(parse_next_uri).transpose()?;
            let limit_reached = collector.absorb(page.columns, page.data, page.update_count);

            let Some(next_uri) = next_uri else {
                return Ok(collector.finish());
            };
            if limit_reached {
                self.transport.delete_best_effort(&next_uri);
                return Ok(collector.finish());
            }

            flight.set_next_uri(Some(next_uri.clone()));
            if flight.is_cancelled() {
                if let Some(uri) = flight.take_next_uri() {
                    self.transport.delete_best_effort(&uri);
                }
                return Err(ProtocolError::Cancelled);
            }
            response = self
                .transport
                .send_with_retry(|| self.transport.poll_request(&next_uri))?;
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

        let catalog_overridden = options
            .catalog
            .as_ref()
            .is_some_and(|catalog| session.catalog.as_ref() != Some(catalog));
        let catalog = options.catalog.as_ref().or(session.catalog.as_ref());
        if let Some(catalog) = catalog {
            request = request.header(flavor.header_name("Catalog"), catalog);
        }
        if let Some(schema) = session.schema.as_ref().filter(|_| !catalog_overridden) {
            request = request.header(flavor.header_name("Schema"), schema);
        }
        for (name, value) in &session.properties {
            request = request.header(flavor.header_name("Session"), format!("{name}={value}"));
        }
        for (name, value) in &options.session_properties {
            request = request.header(flavor.header_name("Session"), format!("{name}={value}"));
        }
        if let Some(id) = &session.transaction_id {
            request = request.header(flavor.header_name("Transaction-Id"), id);
        }
        request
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

    fn send_with_retry(
        &self,
        build: impl Fn() -> RequestBuilder,
    ) -> Result<Response, ProtocolError> {
        let mut attempt = 1;
        loop {
            let response = build()
                .send()
                .map_err(|error| ProtocolError::Transport(error.to_string()))?;
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok());
            let delay = retry_delay(response.status().as_u16(), retry_after, clock_jitter());
            match delay {
                Some(delay) if attempt < MAX_ATTEMPTS => {
                    std::thread::sleep(delay);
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

    /// Folds one page in. `columns` may first appear on a later page. Returns
    /// whether rows past the limit arrived, so the caller stops polling.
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
        if let Some(data) = data {
            self.rows.extend(data);
        }
        match self.row_limit {
            Some(limit) if self.rows.len() > limit => {
                self.rows.truncate(limit);
                self.truncated = true;
                true
            }
            _ => false,
        }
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

fn parse_next_uri(uri: &str) -> Result<Url, ProtocolError> {
    Url::parse(uri)
        .map_err(|_| ProtocolError::Protocol("the server sent an invalid nextUri".to_string()))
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
