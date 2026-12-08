use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use dbflux_core::auth::UrlCallback;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::values::ValueRef;
use dbflux_core::{
    AuthFormDef, AuthProfile, AuthSession, AuthSessionState, CompositeValueResolver,
    ConnectionProfile, DbConfig, DbError, DynAuthProvider, ResolvedCredentials, SecretStore,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::repositories::audit::AuditQueryFilter;
use uuid::Uuid;

use super::{
    HeadlessConnectOptions, HeadlessError, PromptKind, SecretRegistry, connect,
    open_app_state_with_runtime, resolve_profile,
};
use crate::AppState;

fn new_state() -> AppState {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
    let state = open_app_state_with_runtime(runtime).expect("headless app state");
    state.audit_service().set_enabled(true);
    state
}

fn add_profile(state: &mut AppState, profile: ConnectionProfile) -> Uuid {
    let id = profile.id;
    state.add_profile_in_folder(profile, None);
    id
}

fn sqlite_profile(name: &str, path: std::path::PathBuf) -> ConnectionProfile {
    ConnectionProfile::new(
        name,
        DbConfig::SQLite {
            path,
            connection_id: None,
        },
    )
}

fn audit_actions(state: &AppState) -> Vec<String> {
    state
        .storage_runtime()
        .audit()
        .expect("audit repository")
        .query(&AuditQueryFilter::default())
        .expect("query audit")
        .into_iter()
        .filter(|event| event.category.as_deref() == Some("connection"))
        .filter_map(|event| event.action)
        .collect()
}

fn scratch_dir(state: &AppState) -> std::path::PathBuf {
    state
        .storage_runtime()
        .temp_root()
        .expect("in-memory runtime owns a temp root")
        .to_path_buf()
}

#[test]
fn open_app_state_with_in_memory_runtime_starts_without_profiles() {
    let state = new_state();

    assert!(state.profiles().is_empty());
    assert!(state.connections().is_empty());
}

#[test]
fn resolve_profile_matches_by_id() {
    let mut state = new_state();
    let id = add_profile(
        &mut state,
        sqlite_profile("by-id", std::path::PathBuf::new()),
    );

    let resolved = resolve_profile(&state, &id.to_string()).expect("resolved by id");

    assert_eq!(resolved, id);
}

#[test]
fn resolve_profile_matches_by_exact_name() {
    let mut state = new_state();
    let id = add_profile(
        &mut state,
        sqlite_profile("reporting", std::path::PathBuf::new()),
    );
    add_profile(
        &mut state,
        sqlite_profile("reporting-2", std::path::PathBuf::new()),
    );

    let resolved = resolve_profile(&state, "reporting").expect("resolved by name");

    assert_eq!(resolved, id);
}

#[test]
fn resolve_profile_without_match_is_not_found() {
    let state = new_state();

    let error = resolve_profile(&state, "missing").expect_err("no such profile");

    assert!(matches!(
        &error,
        HeadlessError::ProfileNotFound { query } if query == "missing"
    ));
    assert!(error.is_configuration_error());
}

#[test]
fn resolve_profile_with_duplicate_names_lists_every_id() {
    let mut state = new_state();
    let first = add_profile(
        &mut state,
        sqlite_profile("twin", std::path::PathBuf::new()),
    );
    let second = add_profile(
        &mut state,
        sqlite_profile("twin", std::path::PathBuf::new()),
    );

    let error = resolve_profile(&state, "twin").expect_err("ambiguous name");

    match &error {
        HeadlessError::AmbiguousProfile { ids, .. } => {
            assert_eq!(ids.len(), 2);
            assert!(ids.contains(&first) && ids.contains(&second));
        }
        other => panic!("expected AmbiguousProfile, got {other:?}"),
    }
    let message = error.to_string();
    assert!(message.contains(&first.to_string()) && message.contains(&second.to_string()));
    assert!(error.is_configuration_error());
}

#[test]
fn connect_needing_a_password_without_one_prompts_and_changes_nothing() {
    let mut state = new_state();
    let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
    profile.save_password = false;
    let id = add_profile(&mut state, profile);

    let error = connect(&mut state, id, &HeadlessConnectOptions::default())
        .expect_err("password is required");

    assert!(matches!(
        error,
        HeadlessError::PromptRequired(PromptKind::Password)
    ));
    assert!(error.is_configuration_error());
    assert!(state.connections().is_empty());
    assert!(audit_actions(&state).is_empty());
}

#[test]
fn connect_sqlite_registers_the_connection_and_audits_it() {
    let mut state = new_state();
    let path = scratch_dir(&state).join("headless.sqlite");
    let id = add_profile(&mut state, sqlite_profile("local", path));

    connect(&mut state, id, &HeadlessConnectOptions::default()).expect("sqlite connects");

    assert!(state.connections().contains_key(&id));
    assert_eq!(
        audit_actions(&state),
        vec!["connection_connect".to_string()]
    );
}

#[test]
fn connect_failure_is_a_connect_error_audited_as_failed() {
    let mut state = new_state();
    let path = scratch_dir(&state)
        .join("missing")
        .join("dir")
        .join("x.sqlite");
    let id = add_profile(&mut state, sqlite_profile("broken", path));

    let error = connect(&mut state, id, &HeadlessConnectOptions::default())
        .expect_err("the database file cannot be created");

    assert!(matches!(error, HeadlessError::Connect(_)), "{error:?}");
    assert!(!error.is_configuration_error());
    assert!(state.connections().is_empty());
    assert_eq!(
        audit_actions(&state),
        vec!["connection_connect_failed".to_string()]
    );
}

#[test]
fn connect_unknown_profile_is_not_found() {
    let mut state = new_state();

    let error = connect(
        &mut state,
        Uuid::new_v4(),
        &HeadlessConnectOptions::default(),
    )
    .expect_err("no such profile");

    assert!(matches!(error, HeadlessError::ProfileNotFound { .. }));
}

#[test]
fn supplied_password_is_scrubbed_from_connect_errors() {
    let mut state = new_state();
    let secret = "s3cr3t-value";
    let path = scratch_dir(&state).join(secret).join("x.sqlite");
    let id = add_profile(&mut state, sqlite_profile("leaky", path));
    let options = HeadlessConnectOptions {
        password: Some(SecretString::from(secret.to_string())),
        ..HeadlessConnectOptions::default()
    };

    let error = connect(&mut state, id, &options).expect_err("the directory is missing");

    assert!(!error.to_string().contains(secret), "{error}");
    assert!(
        audit_actions(&state).contains(&"connection_connect_failed".to_string()),
        "failure is audited"
    );
}

#[test]
fn only_connect_and_hook_failures_are_not_configuration_errors() {
    assert!(HeadlessError::Prepare("x".into()).is_configuration_error());
    assert!(HeadlessError::PromptRequired(PromptKind::Login).is_configuration_error());
    assert!(HeadlessError::KeyringUnavailable.is_configuration_error());
    assert!(!HeadlessError::Connect("x".into()).is_configuration_error());
    assert!(!HeadlessError::HookAborted("x".into()).is_configuration_error());
}

const FAKE_PROVIDER_ID: &str = "fake-auth";

struct FakeAuthProvider {
    form: AuthFormDef,
    login_required: bool,
    login_blocks_for: Duration,
    nested_runtime_on_register: bool,
    register_parameter_provider: bool,
    login_calls: Arc<AtomicUsize>,
}

/// Answers `param-<name>` for every parameter.
struct EchoParameters;

#[async_trait::async_trait]
impl dbflux_core::DynParameterProvider for EchoParameters {
    fn provider_id(&self) -> &'static str {
        "echo-param"
    }

    fn display_name(&self) -> &'static str {
        "Echo"
    }

    async fn get_parameter(&self, name: &str, _json_key: Option<&str>) -> Result<String, DbError> {
        Ok(format!("param-{name}"))
    }
}

impl FakeAuthProvider {
    fn new(login_calls: Arc<AtomicUsize>) -> Self {
        Self {
            form: AuthFormDef { tabs: vec![] },
            login_required: false,
            login_blocks_for: Duration::ZERO,
            nested_runtime_on_register: false,
            register_parameter_provider: false,
            login_calls,
        }
    }
}

#[async_trait::async_trait]
impl DynAuthProvider for FakeAuthProvider {
    fn provider_id(&self) -> &str {
        FAKE_PROVIDER_ID
    }

    fn display_name(&self) -> &str {
        "Fake"
    }

    fn form_def(&self) -> &AuthFormDef {
        &self.form
    }

    async fn validate_session(&self, _profile: &AuthProfile) -> Result<AuthSessionState, DbError> {
        Ok(if self.login_required {
            AuthSessionState::LoginRequired
        } else {
            AuthSessionState::Valid { expires_at: None }
        })
    }

    async fn login(
        &self,
        profile: &AuthProfile,
        _url_callback: UrlCallback,
    ) -> Result<AuthSession, DbError> {
        self.login_calls.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(self.login_blocks_for);
        Ok(AuthSession {
            provider_id: FAKE_PROVIDER_ID.to_string(),
            profile_id: profile.id,
            expires_at: None,
            data: None,
        })
    }

    async fn resolve_credentials(
        &self,
        _profile: &AuthProfile,
    ) -> Result<ResolvedCredentials, DbError> {
        Ok(ResolvedCredentials::default())
    }

    fn register_value_providers(
        &self,
        _profile: &AuthProfile,
        _session: Option<&AuthSession>,
        resolver: &mut CompositeValueResolver,
    ) -> Result<(), DbError> {
        if self.register_parameter_provider {
            resolver.register_parameter_provider(Arc::new(EchoParameters));
        }
        if self.nested_runtime_on_register {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .map_err(|error| DbError::connection_failed(error.to_string()))?;
            runtime.block_on(async {});
        }
        Ok(())
    }
}

/// A SQLite profile that goes through the pipeline with the fake provider.
fn pipeline_state(provider: FakeAuthProvider) -> (AppState, Uuid) {
    let mut state = new_state();
    state.register_auth_provider(Arc::new(provider));
    let auth = AuthProfile::new("fake profile", FAKE_PROVIDER_ID, Default::default());
    let auth_id = auth.id;
    state.add_auth_profile(auth);

    let path = scratch_dir(&state).join("pipeline.sqlite");
    let mut profile = sqlite_profile("piped", path);
    profile.auth_profile_id = Some(auth_id);
    profile
        .value_refs
        .insert("password".to_string(), ValueRef::literal("unused"));
    let id = add_profile(&mut state, profile);
    (state, id)
}

#[test]
fn pipeline_provider_that_builds_its_own_runtime_does_not_panic() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut provider = FakeAuthProvider::new(calls);
    provider.nested_runtime_on_register = true;
    let (mut state, id) = pipeline_state(provider);

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        connect(&mut state, id, &HeadlessConnectOptions::default())
    }));

    let result = outcome.expect("connect must not panic inside a nested runtime");
    result.expect("the pipeline connects");
    assert!(state.connections().contains_key(&id));
}

#[test]
fn pipeline_with_a_valid_session_connects_without_logging_in() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (mut state, id) = pipeline_state(FakeAuthProvider::new(calls.clone()));

    connect(&mut state, id, &HeadlessConnectOptions::default()).expect("valid session connects");

    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(state.connections().contains_key(&id));
}

#[test]
fn pipeline_login_that_blocks_is_refused_without_calling_the_provider() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut provider = FakeAuthProvider::new(calls.clone());
    provider.login_required = true;
    provider.login_blocks_for = Duration::from_secs(3);
    let (mut state, id) = pipeline_state(provider);

    let started = Instant::now();
    let error = connect(&mut state, id, &HeadlessConnectOptions::default())
        .expect_err("login is an interactive prompt");

    assert!(
        matches!(error, HeadlessError::PromptRequired(PromptKind::Login)),
        "{error:?}"
    );
    assert!(error.is_configuration_error());
    assert!(started.elapsed() < Duration::from_secs(2), "login ran");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "login must not be called");
    assert!(state.connections().is_empty());
}

#[test]
fn pipeline_missing_env_value_is_a_configuration_error() {
    let mut state = new_state();
    let path = scratch_dir(&state).join("env.sqlite");
    let mut profile = sqlite_profile("env", path);
    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::env("DBFLUX_HEADLESS_TEST_KEY_THAT_IS_NOT_SET"),
    );
    let id = add_profile(&mut state, profile);

    let error = connect(&mut state, id, &HeadlessConnectOptions::default())
        .expect_err("the variable is not set");

    assert!(matches!(error, HeadlessError::Prepare(_)), "{error:?}");
    assert!(error.is_configuration_error());
    assert!(state.connections().is_empty());
}

#[test]
fn pipeline_passphrase_error_from_access_prompts_for_the_passphrase() {
    let error = super::connect::classify_pipeline_error(dbflux_core::PipelineError::access(
        DbError::connection_failed("Unable to extract public key: passphrase needed"),
    ));

    assert!(matches!(
        error,
        HeadlessError::PromptRequired(PromptKind::SshPassphrase)
    ));
    assert!(error.is_configuration_error());
}

#[test]
fn pipeline_access_failure_without_a_passphrase_is_a_connect_error() {
    let error = super::connect::classify_pipeline_error(dbflux_core::PipelineError::access(
        DbError::connection_failed("connection refused"),
    ));

    assert!(matches!(error, HeadlessError::Connect(_)));
}

#[test]
fn registry_scrubs_every_recorded_value_but_never_an_empty_one() {
    let registry = SecretRegistry::default();
    registry.record(&SecretString::from("hunter2".to_string()));
    registry.record(&SecretString::from(String::new()));
    registry.record_str("p@ss word");

    assert_eq!(
        registry.scrub("bad hunter2 here, p@ss word"),
        "bad [redacted] here, [redacted]"
    );
    assert_eq!(
        registry.scrub("a \\\"hunter2\\\" b"),
        "a \\\"[redacted]\\\" b"
    );
    assert_eq!(SecretRegistry::default().scrub("a b"), "a b");
    assert_eq!(registry.values().len(), 2);
}

/// A keyring whose reads take `read_takes`, then answer `answer`.
struct SlowKeyring {
    read_takes: Duration,
    answer: Result<Option<&'static str>, ()>,
}

impl SecretStore for SlowKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        std::thread::sleep(self.read_takes);
        match self.answer {
            Ok(value) => Ok(value.map(|value| SecretString::from(value.to_string()))),
            Err(()) => Err(DbError::Timeout),
        }
    }

    fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        Ok(())
    }

    fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
        Ok(())
    }
}

fn state_with_keyring(keyring: SlowKeyring) -> AppState {
    let state = new_state();
    *state.secret_store().write().expect("secret store lock") = Box::new(keyring);
    state
}

fn saved_password_postgres(state: &mut AppState) -> Uuid {
    let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
    profile.save_password = true;
    add_profile(state, profile)
}

fn short_deadline() -> HeadlessConnectOptions {
    HeadlessConnectOptions {
        keyring_deadline: Some(Duration::from_millis(200)),
        ..HeadlessConnectOptions::default()
    }
}

#[test]
fn a_keyring_read_that_never_answers_is_a_configuration_error() {
    let mut state = state_with_keyring(SlowKeyring {
        read_takes: Duration::from_secs(5),
        answer: Ok(Some("late")),
    });
    let id = saved_password_postgres(&mut state);

    let started = Instant::now();
    let error = connect(&mut state, id, &short_deadline()).expect_err("the keyring is silent");

    assert!(
        started.elapsed() < Duration::from_secs(3),
        "waited for the keyring"
    );
    assert!(
        matches!(error, HeadlessError::KeyringUnavailable),
        "{error:?}"
    );
    assert!(error.is_configuration_error());
    let message = error.to_string();
    assert!(
        message.contains("keyring") && message.contains("locked"),
        "{message}"
    );
    assert!(message.contains("non-interactive"), "{message}");
    assert!(state.connections().is_empty());
    assert!(audit_actions(&state).is_empty());
}

#[test]
fn a_keyring_that_reports_its_own_timeout_is_the_same_configuration_error() {
    let mut state = state_with_keyring(SlowKeyring {
        read_takes: Duration::ZERO,
        answer: Err(()),
    });
    let id = saved_password_postgres(&mut state);

    let error = connect(&mut state, id, &short_deadline()).expect_err("the keyring timed out");

    assert!(
        matches!(error, HeadlessError::KeyringUnavailable),
        "{error:?}"
    );
    assert!(state.connections().is_empty());
    assert!(audit_actions(&state).is_empty());
}

#[test]
fn a_keyring_that_answers_in_time_is_left_as_it_was() {
    let mut state = state_with_keyring(SlowKeyring {
        read_takes: Duration::ZERO,
        answer: Ok(Some("stored")),
    });
    let path = scratch_dir(&state).join("keyring.sqlite");
    let id = add_profile(&mut state, sqlite_profile("local", path));

    connect(&mut state, id, &short_deadline()).expect("sqlite connects");

    let read = state
        .secret_store()
        .read()
        .expect("secret store lock")
        .get("anything")
        .expect("the original keyring is back")
        .expect("it holds a value");
    assert_eq!(read.expose_secret(), "stored");
}

fn options_with(registry: &SecretRegistry) -> HeadlessConnectOptions {
    HeadlessConnectOptions {
        secrets: registry.clone(),
        ..HeadlessConnectOptions::default()
    }
}

fn recorded(registry: &SecretRegistry) -> Vec<String> {
    registry
        .values()
        .iter()
        .map(|value| value.expose_secret().to_string())
        .collect()
}

fn unreachable_saved_password_postgres(state: &mut AppState) -> Uuid {
    let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
    profile.save_password = true;
    if let DbConfig::Postgres { port, .. } = &mut profile.config {
        *port = 1;
    }
    add_profile(state, profile)
}

#[test]
fn the_keyring_password_is_recorded_when_the_connect_fails() {
    let mut state = state_with_keyring(SlowKeyring {
        read_takes: Duration::ZERO,
        answer: Ok(Some("kr-pass-9")),
    });
    let id = unreachable_saved_password_postgres(&mut state);
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect_err("port 1 refuses");

    assert!(recorded(&registry).contains(&"kr-pass-9".to_string()));
}

/// Counts reads; a rotating keyring answers a new value on every read.
struct CountingKeyring {
    reads: Arc<AtomicUsize>,
    answer: Result<Option<&'static str>, ()>,
}

impl SecretStore for CountingKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        match self.answer {
            Ok(Some(value)) => Ok(Some(SecretString::from(format!("{value}-{read}")))),
            Ok(None) => Ok(None),
            Err(()) => Err(DbError::Timeout),
        }
    }

    fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        Ok(())
    }

    fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
        Ok(())
    }
}

fn state_with_counting_keyring(
    answer: Result<Option<&'static str>, ()>,
) -> (AppState, Arc<AtomicUsize>) {
    let reads = Arc::new(AtomicUsize::new(0));
    let state = new_state();
    *state.secret_store().write().expect("secret store lock") = Box::new(CountingKeyring {
        reads: reads.clone(),
        answer,
    });
    (state, reads)
}

#[test]
fn a_password_free_sqlite_profile_connects_with_a_locked_keyring() {
    let (mut state, reads) = state_with_counting_keyring(Err(()));
    let path = scratch_dir(&state).join("free.sqlite");
    let id = add_profile(&mut state, sqlite_profile("free", path));
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect("sqlite needs no password");

    assert_eq!(reads.load(Ordering::SeqCst), 0, "the keyring was read");
    assert!(state.connections().contains_key(&id));
    assert!(recorded(&registry).is_empty());
}

#[test]
fn a_sqlite_profile_that_saves_a_password_never_reads_the_keyring() {
    let (mut state, reads) = state_with_counting_keyring(Err(()));
    let path = scratch_dir(&state).join("saved.sqlite");
    let mut profile = sqlite_profile("saved", path);
    profile.save_password = true;
    let id = add_profile(&mut state, profile);

    connect(&mut state, id, &options_with(&SecretRegistry::default())).expect("sqlite connects");

    assert_eq!(reads.load(Ordering::SeqCst), 0, "the keyring was read");
}

#[test]
fn the_keyring_password_is_read_once_and_recorded_as_read() {
    let (mut state, reads) = state_with_counting_keyring(Ok(Some("rotating")));
    let id = unreachable_saved_password_postgres(&mut state);
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect_err("port 1 refuses");

    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "recording and execution must share one read"
    );
    assert_eq!(recorded(&registry), vec!["rotating-0".to_string()]);
}

#[test]
fn a_supplied_password_is_recorded_even_when_the_connect_fails() {
    let mut state = new_state();
    let path = scratch_dir(&state).join("missing").join("x.sqlite");
    let id = add_profile(&mut state, sqlite_profile("supplied", path));
    let registry = SecretRegistry::default();
    let options = HeadlessConnectOptions {
        password: Some(SecretString::from("typed-pass".to_string())),
        secrets: registry.clone(),
        ..HeadlessConnectOptions::default()
    };

    connect(&mut state, id, &options).expect_err("directory missing");

    assert_eq!(recorded(&registry), vec!["typed-pass".to_string()]);
}

#[test]
fn a_remembered_password_is_recorded() {
    let mut state = new_state();
    let mut profile = ConnectionProfile::new("remembered", DbConfig::default_postgres());
    profile.save_password = false;
    if let DbConfig::Postgres { port, .. } = &mut profile.config {
        *port = 1;
    }
    let id = add_profile(&mut state, profile);
    state.remember_connection_password(id, SecretString::from("remembered-pass".to_string()));
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect_err("port 1 refuses");

    assert!(recorded(&registry).contains(&"remembered-pass".to_string()));
}

#[cfg(unix)]
fn write_secret_file(path: &std::path::Path, content: &str) {
    use std::os::unix::fs::PermissionsExt;

    std::fs::write(path, content).expect("write secret file");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .expect("restrict secret file");
}

#[cfg(unix)]
fn value_ref_profile(state: &mut AppState, value_ref: ValueRef, dir: &str) -> Uuid {
    let path = scratch_dir(state).join(dir).join("x.sqlite");
    let mut profile = sqlite_profile("valued", path);
    profile.value_refs.insert("password".to_string(), value_ref);
    add_profile(state, profile)
}

#[cfg(unix)]
#[test]
fn a_value_ref_password_is_recorded_when_the_connect_fails_after_resolution() {
    let mut state = new_state();
    let secret_file = scratch_dir(&state).join("secret.txt");
    write_secret_file(&secret_file, "file-pass-77\n");
    let id = value_ref_profile(
        &mut state,
        ValueRef::file(secret_file.to_string_lossy(), None),
        "file-pass-77",
    );
    let registry = SecretRegistry::default();

    let error = connect(&mut state, id, &options_with(&registry)).expect_err("directory missing");

    assert!(recorded(&registry).contains(&"file-pass-77".to_string()));
    assert!(!error.to_string().contains("file-pass-77"), "{error}");
}

#[cfg(unix)]
#[test]
fn a_value_ref_password_is_recorded_when_the_connect_succeeds() {
    let mut state = new_state();
    let secret_file = scratch_dir(&state).join("secret.txt");
    write_secret_file(&secret_file, "file-pass-78");
    let id = value_ref_profile(
        &mut state,
        ValueRef::file(secret_file.to_string_lossy(), None),
        "ok",
    );
    std::fs::create_dir_all(scratch_dir(&state).join("ok")).expect("create directory");
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect("connects");

    assert!(recorded(&registry).contains(&"file-pass-78".to_string()));
}

/// A pipeline profile whose access stage fails after every value resolved:
/// the SSH tunnel it names does not exist.
fn failing_access_state(value_refs: &[(&str, ValueRef)]) -> (AppState, Uuid) {
    let mut provider = FakeAuthProvider::new(Arc::new(AtomicUsize::new(0)));
    provider.register_parameter_provider = true;
    let (mut state, id) = pipeline_state(provider);
    let mut profile = state
        .profiles()
        .iter()
        .find(|profile| profile.id == id)
        .cloned()
        .expect("profile");
    profile.value_refs.clear();
    for (field, value_ref) in value_refs {
        profile
            .value_refs
            .insert((*field).to_string(), value_ref.clone());
    }
    profile.access_kind = Some(dbflux_core::access::AccessKind::Ssh {
        ssh_tunnel_profile_id: Uuid::new_v4(),
    });
    state.update_profile(profile);
    (state, id)
}

fn parameter(name: &str) -> ValueRef {
    ValueRef::Parameter {
        provider: "echo-param".to_string(),
        name: name.to_string(),
        json_key: None,
    }
}

#[test]
fn a_provider_resolved_password_is_recorded_when_a_later_stage_fails() {
    let (mut state, id) = failing_access_state(&[("password", parameter("pw"))]);
    let registry = SecretRegistry::default();

    let error = connect(&mut state, id, &options_with(&registry)).expect_err("access fails");

    assert!(matches!(error, HeadlessError::Connect(_)), "{error:?}");
    assert!(recorded(&registry).contains(&"param-pw".to_string()));
}

#[test]
fn every_secret_backed_field_is_recorded_but_literal_config_is_not() {
    let (mut state, id) = failing_access_state(&[
        ("user", parameter("who")),
        ("host", ValueRef::literal("plain-host")),
    ]);
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect_err("access fails");

    let values = recorded(&registry);
    assert!(values.contains(&"param-who".to_string()), "{values:?}");
    assert!(!values.contains(&"plain-host".to_string()), "{values:?}");
}

#[test]
fn a_literal_password_is_recorded_when_a_later_stage_fails() {
    let (mut state, id) =
        failing_access_state(&[("password", ValueRef::literal("literal-pass-3"))]);
    let registry = SecretRegistry::default();

    connect(&mut state, id, &options_with(&registry)).expect_err("access fails");

    assert!(recorded(&registry).contains(&"literal-pass-3".to_string()));
}
