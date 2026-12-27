mod resolve;

use std::sync::Arc;

use secrecy::SecretString;
use tokio::sync::watch;

use crate::access::{AccessHandle, AccessKind, AccessManager};
use crate::auth::{
    AuthProfile, AuthSession, AuthSessionState, DynAuthProvider, ResolvedCredentials,
};
use crate::connection::profile::ConnectionProfile;
use crate::values::{CompositeValueResolver, ResolveContext};
use crate::{CancelToken, DbError};

use std::fmt;

pub use resolve::{ResolvedValueObserver, resolve_profile_values, resolve_profile_values_observed};

pub type StateSender = watch::Sender<PipelineState>;
pub type StateWatcher = watch::Receiver<PipelineState>;

/// Create a `(StateSender, StateWatcher)` pair for observing pipeline progress.
pub fn pipeline_state_channel() -> (StateSender, StateWatcher) {
    watch::channel(PipelineState::Idle)
}

// ---------------------------------------------------------------------------
// PipelineState
// ---------------------------------------------------------------------------

/// Observable state of the connect pipeline.
#[derive(Debug, Clone)]
pub enum PipelineState {
    Idle,
    Authenticating {
        provider_name: String,
    },
    WaitingForLogin {
        provider_name: String,
        verification_url: Option<String>,
    },
    ResolvingValues {
        total: usize,
        resolved: usize,
    },
    OpeningAccess {
        method_label: String,
    },
    Connecting {
        driver_name: String,
    },
    FetchingSchema,
    Connected,
    Failed {
        stage: String,
        error: String,
    },
    Cancelled,
}

impl fmt::Display for PipelineState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Idle => write!(f, "Idle"),
            Self::Authenticating { provider_name } => {
                write!(f, "Authenticating ({provider_name})")
            }
            Self::WaitingForLogin { provider_name, .. } => {
                write!(f, "Waiting for login ({provider_name})")
            }
            Self::ResolvingValues { total, resolved } => {
                write!(f, "Resolving values ({resolved}/{total})")
            }
            Self::OpeningAccess { method_label } => {
                write!(f, "Opening access ({method_label})")
            }
            Self::Connecting { driver_name } => {
                write!(f, "Connecting ({driver_name})")
            }
            Self::FetchingSchema => write!(f, "Fetching schema"),
            Self::Connected => write!(f, "Connected"),
            Self::Failed { stage, error } => {
                write!(f, "Failed at {stage}: {error}")
            }
            Self::Cancelled => write!(f, "Cancelled"),
        }
    }
}

// ---------------------------------------------------------------------------
// PipelineError
// ---------------------------------------------------------------------------

/// Error with pipeline stage context.
#[derive(Debug)]
pub struct PipelineError {
    pub stage: String,
    pub source: DbError,
}

impl PipelineError {
    pub fn auth(source: DbError) -> Self {
        Self {
            stage: "authentication".to_string(),
            source,
        }
    }

    pub fn resolve(source: DbError) -> Self {
        Self {
            stage: "value_resolution".to_string(),
            source,
        }
    }

    pub fn access(source: DbError) -> Self {
        Self {
            stage: "access".to_string(),
            source,
        }
    }

    pub fn connect(source: DbError) -> Self {
        Self {
            stage: "driver_connect".to_string(),
            source,
        }
    }

    pub fn schema(source: DbError) -> Self {
        Self {
            stage: "schema_fetch".to_string(),
            source,
        }
    }

    pub fn cancelled() -> Self {
        Self {
            stage: "cancelled".to_string(),
            source: DbError::Cancelled,
        }
    }
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Pipeline failed at {}: {}", self.stage, self.source)
    }
}

impl std::error::Error for PipelineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

// ---------------------------------------------------------------------------
// PipelineInput / PipelineOutput
// ---------------------------------------------------------------------------

/// A provider paired with the profile it authenticates, with profile references expanded.
pub struct PipelineAuth {
    pub profile: AuthProfile,
    pub provider: Box<dyn DynAuthProvider>,
}

impl PipelineAuth {
    pub fn resolve(
        profile: AuthProfile,
        profiles: &[AuthProfile],
        provider: Option<Arc<dyn DynAuthProvider>>,
    ) -> Result<Self, String> {
        let provider = provider
            .ok_or_else(|| format!("Auth provider '{}' is not available", profile.provider_id))?;
        let profile = crate::auth::expand_auth_profile_refs(&profile, provider.form_def(), &|id| {
            profiles.iter().find(|p| p.id == *id).cloned()
        });
        Ok(Self {
            profile,
            provider: crate::auth::SharedDynAuthProvider::boxed(provider),
        })
    }
}

/// Everything the pipeline needs to run the pre-connect stages.
///
/// The actual driver connect and schema fetch happen in the caller
/// (workspace), since they need driver-specific types that `dbflux_core`
/// doesn't own.
pub struct PipelineInput {
    pub profile: ConnectionProfile,
    pub auth_provider: Option<Box<dyn DynAuthProvider>>,
    pub auth_profile: Option<AuthProfile>,
    /// Present only when database signing requires a different identity from access.
    pub database_auth: Option<PipelineAuth>,
    pub generated_password: Option<&'static dyn crate::GeneratedPassword>,
    pub resolver: CompositeValueResolver,
    pub access_manager: Arc<dyn AccessManager>,
    pub cancel: CancelToken,
}

/// Successful result of the pre-connect pipeline stages.
pub struct PipelineOutput {
    /// Profile with all ValueRefs resolved and config fields patched.
    pub resolved_profile: ConnectionProfile,

    /// Resolved password extracted from ValueRefs (if any).
    pub resolved_password: Option<SecretString>,

    /// Auth session if SSO/cloud authentication was performed.
    pub auth_session: Option<AuthSession>,

    /// RAII handle for tunnel lifetime (SSH, proxy, SSM).
    /// Drop this to tear down the tunnel.
    pub access_handle: AccessHandle,
}

// ---------------------------------------------------------------------------
// run_pipeline
// ---------------------------------------------------------------------------

/// Run the connect pipeline pre-connect stages to completion.
///
/// Returns `PipelineOutput` on success. The `state_tx` channel emits
/// state changes that the UI observes via `StateWatcher`.
///
/// This function runs on a background executor. The caller spawns it via
/// `cx.background_executor().spawn(...)` and polls the watcher.
///
/// Stages:
/// 1. **Authenticating** — validate session, login if needed, resolve credentials
/// 2. **ResolvingValues** — resolve all `ValueRef` entries in the profile
/// 3. **OpeningAccess** — set up tunnel via `AccessManager`
///
/// Driver connect and schema fetch are handled by the caller.
pub async fn run_pipeline(
    input: PipelineInput,
    state_tx: &StateSender,
) -> Result<PipelineOutput, PipelineError> {
    run_pipeline_observed(input, state_tx, None).await
}

/// [`run_pipeline`] that reports every value ref the moment it resolves.
///
/// A later stage can still fail, and the resolved values are dropped with the
/// failed pipeline, so a caller that must know every value the run read
/// (a headless command scrubbing its output) collects them here.
pub async fn run_pipeline_observed(
    mut input: PipelineInput,
    state_tx: &StateSender,
    observer: Option<&ResolvedValueObserver>,
) -> Result<PipelineOutput, PipelineError> {
    let (auth_session, resolved_profile, resolved_password) =
        run_value_stages(&mut input, state_tx, observer).await?;
    let cancel = &input.cancel;

    // --- Stage 3: Open access ---
    let access_kind = resolved_profile
        .access_kind
        .clone()
        .unwrap_or(AccessKind::Direct);

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = state_tx.send(PipelineState::OpeningAccess {
        method_label: access_kind_label(&access_kind),
    });

    let (remote_host, remote_port) = if let Some(auth) = input.generated_password {
        auth.remote_endpoint(&resolved_profile)
            .map_err(PipelineError::access)?
    } else {
        resolved_profile
            .config
            .host_port()
            .map(|(h, p)| (h.to_string(), p))
            .unwrap_or_else(|| ("localhost".to_string(), 0))
    };

    let access_handle = input
        .access_manager
        .open(&access_kind, &remote_host, remote_port)
        .await
        .map_err(PipelineError::access)?;

    cancel.check_pipeline()?;

    Ok(PipelineOutput {
        resolved_profile,
        resolved_password,
        auth_session,
        access_handle,
    })
}

/// Runs authentication and value resolution, the stages before access.
async fn run_value_stages(
    input: &mut PipelineInput,
    state_tx: &StateSender,
    observer: Option<&ResolvedValueObserver>,
) -> Result<(Option<AuthSession>, ConnectionProfile, Option<SecretString>), PipelineError> {
    let cancel = &input.cancel;
    if input.generated_password.is_some() {
        input.profile.value_refs.remove("password");
    }
    let needs_auth_credentials = !input.profile.value_refs.is_empty();

    // --- Stage 1: Authentication ---

    let (auth_session, resolved_credentials) = run_auth_stage(
        input.auth_provider.as_deref(),
        input.auth_profile.as_ref(),
        needs_auth_credentials,
        cancel,
        state_tx,
    )
    .await?;

    cancel.check_pipeline()?;
    if let Some(auth) = &input.database_auth {
        run_auth_stage(
            Some(&*auth.provider),
            Some(&auth.profile),
            false,
            cancel,
            state_tx,
        )
        .await?;
        cancel.check_pipeline()?;
    }

    if let Some(provider) = input.auth_provider.as_deref()
        && let Some(profile) = input.auth_profile.as_ref()
        && needs_auth_credentials
    {
        provider
            .register_value_providers(profile, auth_session.as_ref(), &mut input.resolver)
            .map_err(PipelineError::resolve)?;
    }

    // --- Stage 2: Resolve values ---

    let total_refs = input.profile.value_refs.len();
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = state_tx.send(PipelineState::ResolvingValues {
        total: total_refs,
        resolved: 0,
    });

    let resolve_ctx = ResolveContext {
        credentials: resolved_credentials.as_ref(),
        auth_session: auth_session.as_ref(),
        profile_name: &input.profile.name,
    };

    let (resolved_profile, resolved_password) =
        resolve_profile_values_observed(&input.profile, &input.resolver, &resolve_ctx, observer)
            .await?;

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = state_tx.send(PipelineState::ResolvingValues {
        total: total_refs,
        resolved: total_refs,
    });

    cancel.check_pipeline()?;

    Ok((auth_session, resolved_profile, resolved_password))
}

/// The profile with its value refs applied, for a caller that must know the
/// resolved address before it decides how to reach it. The password ref is
/// neither read nor removed: the pipeline run that follows resolves it.
pub async fn resolve_pipeline_values(
    mut input: PipelineInput,
    state_tx: &StateSender,
) -> Result<ConnectionProfile, PipelineError> {
    let password_ref = input.profile.value_refs.remove("password");
    let (_, mut resolved, _) = run_value_stages(&mut input, state_tx, None).await?;
    resolved.value_refs.clear();
    if let Some(value_ref) = password_ref {
        resolved
            .value_refs
            .insert("password".to_string(), value_ref);
    }
    Ok(resolved)
}

/// Authenticates and resolves every value ref, without opening access: for a
/// caller that plans the hop to the resolved address itself.
pub async fn resolve_pipeline_secrets(
    mut input: PipelineInput,
    state_tx: &StateSender,
) -> Result<(ConnectionProfile, Option<SecretString>), PipelineError> {
    let (_, resolved, password) = run_value_stages(&mut input, state_tx, None).await?;
    Ok((resolved, password))
}

// ---------------------------------------------------------------------------
// Auth stage
// ---------------------------------------------------------------------------

async fn run_auth_stage(
    provider: Option<&dyn DynAuthProvider>,
    auth_profile: Option<&AuthProfile>,
    require_resolved_credentials: bool,
    cancel: &CancelToken,
    state_tx: &StateSender,
) -> Result<(Option<AuthSession>, Option<ResolvedCredentials>), PipelineError> {
    let (Some(provider), Some(profile)) = (provider, auth_profile) else {
        return Ok((None, None));
    };

    let provider_name = provider.display_name().to_string();

    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = state_tx.send(PipelineState::Authenticating {
        provider_name: provider_name.clone(),
    });

    let session_state = provider
        .validate_session(profile)
        .await
        .map_err(PipelineError::auth)?;

    log::debug!(
        "[pipeline] auth session state for provider '{}': {:?}",
        provider_name,
        session_state
    );

    cancel.check_pipeline()?;

    let session = match session_state {
        AuthSessionState::Valid { expires_at } => {
            log::debug!("[pipeline] session valid, skipping login flow");
            // Session is still valid — skip the browser login flow entirely.
            // Credentials are resolved in the next step and will populate
            // session.data via resolved_credentials.provider_data.
            AuthSession {
                provider_id: provider.provider_id().to_string(),
                profile_id: profile.id,
                expires_at,
                data: None,
            }
        }

        AuthSessionState::Expired | AuthSessionState::LoginRequired => {
            log::debug!("[pipeline] session expired or missing, starting login flow");

            // Send an initial WaitingForLogin with no URL — the real device URL
            // arrives asynchronously once the AWS CLI starts and prints to stdout.
            #[expect(
                clippy::let_underscore_must_use,
                reason = "legacy discard; handle the Result with ?, log_err or report_error"
            )]
            let _ = state_tx.send(PipelineState::WaitingForLogin {
                provider_name: provider_name.clone(),
                verification_url: None,
            });

            cancel.check_pipeline()?;

            // Build a callback that updates the state channel with the real URL
            // as soon as the provider discovers it (e.g. from `aws sso login` stdout).
            let state_tx_for_url = state_tx.clone();
            let provider_name_for_url = provider_name.clone();
            let cancel_for_url = cancel.clone();
            let url_callback = Box::new(move |url: Option<String>| {
                log::debug!("[pipeline] url_callback fired with url: {:?}", url);
                // A provider may report the URL from its own thread after the
                // pipeline was cancelled; publishing it would reopen the
                // sign-in dialog the user dismissed.
                if cancel_for_url.is_cancelled() {
                    return;
                }
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "legacy discard; handle the Result with ?, log_err or report_error"
                )]
                let _ = state_tx_for_url.send(PipelineState::WaitingForLogin {
                    provider_name: provider_name_for_url,
                    verification_url: url,
                });
            });

            // The login waits on the user, possibly for minutes, so it is
            // raced against cancellation. Dropping the login future is how a
            // provider learns to abandon the attempt.
            let login = provider.login(profile, url_callback);
            let cancelled = cancel.cancelled();
            futures::pin_mut!(login, cancelled);

            match futures::future::select(login, cancelled).await {
                futures::future::Either::Left((result, _)) => {
                    result.map_err(PipelineError::auth)?
                }
                futures::future::Either::Right(((), _)) => {
                    log::debug!("[pipeline] login cancelled while waiting for the user");
                    return Err(PipelineError::cancelled());
                }
            }
        }
    };

    cancel.check_pipeline()?;

    let mut session = session;
    if !require_resolved_credentials {
        log::debug!(
            "[pipeline] skipping credential resolution for provider '{}' because the profile has no value refs",
            provider_name
        );

        return Ok((Some(session), None));
    }

    let resolved_credentials = provider
        .resolve_credentials(profile)
        .await
        .map_err(PipelineError::auth)?;

    if session.data.is_none() {
        session.data = resolved_credentials.provider_data.clone();
    }

    Ok((Some(session), Some(resolved_credentials)))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn access_kind_label(kind: &AccessKind) -> String {
    match kind {
        AccessKind::Direct => "Direct".to_string(),
        AccessKind::Ssh { .. } => "SSH tunnel".to_string(),
        AccessKind::Proxy { .. } => "Proxy".to_string(),
        AccessKind::Managed { provider, params } => {
            let region = params.get("region").map(String::as_str).unwrap_or("?");
            format!("{} ({})", provider, region)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{AuthProfile, AuthSession, AuthSessionState, ResolvedCredentials};
    use crate::connection::profile::{ConnectionProfile, DbConfig};
    use crate::values::{SecretProvider, ValueCache, ValueRef};
    use secrecy::{ExposeSecret, SecretString};
    use std::collections::HashMap;
    use std::time::Duration;

    // -- Mock auth provider --------------------------------------------------

    struct MockAuthProvider {
        should_require_login: bool,
        login_delay_ms: u64,
        resolve_should_fail: bool,
    }

    impl crate::auth::AuthProvider for MockAuthProvider {
        fn provider_id(&self) -> &'static str {
            "mock_auth"
        }

        fn display_name(&self) -> &'static str {
            "Mock Auth"
        }

        async fn validate_session(
            &self,
            _profile: &AuthProfile,
        ) -> Result<AuthSessionState, DbError> {
            if self.should_require_login {
                Ok(AuthSessionState::LoginRequired)
            } else {
                Ok(AuthSessionState::Valid { expires_at: None })
            }
        }

        async fn login(&self, profile: &AuthProfile) -> Result<AuthSession, DbError> {
            if self.login_delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.login_delay_ms)).await;
            }

            Ok(AuthSession {
                provider_id: "mock_auth".to_string(),
                profile_id: profile.id,
                expires_at: None,
                data: None,
            })
        }

        async fn resolve_credentials(
            &self,
            _profile: &AuthProfile,
        ) -> Result<ResolvedCredentials, DbError> {
            if self.resolve_should_fail {
                return Err(DbError::ValueResolutionFailed(
                    "mock credential resolution failed".to_string(),
                ));
            }

            Ok(ResolvedCredentials::default())
        }
    }

    // -- Mock access manager -------------------------------------------------

    struct MockAccessManager;

    struct FailingAccessManager;

    #[async_trait::async_trait]
    impl AccessManager for MockAccessManager {
        async fn open(
            &self,
            _kind: &AccessKind,
            _remote_host: &str,
            _remote_port: u16,
        ) -> Result<AccessHandle, DbError> {
            Ok(AccessHandle::direct())
        }
    }

    #[async_trait::async_trait]
    impl AccessManager for FailingAccessManager {
        async fn open(
            &self,
            _kind: &AccessKind,
            _remote_host: &str,
            _remote_port: u16,
        ) -> Result<AccessHandle, DbError> {
            Err(DbError::connection_failed("access open failed"))
        }
    }

    // -- Mock secret provider ------------------------------------------------

    struct StubSecretProvider;

    impl SecretProvider for StubSecretProvider {
        fn provider_id(&self) -> &'static str {
            "stub"
        }

        fn display_name(&self) -> &'static str {
            "Stub"
        }

        async fn get_secret(
            &self,
            locator: &str,
            _json_key: Option<&str>,
        ) -> Result<SecretString, DbError> {
            Ok(SecretString::from(format!("resolved-{}", locator)))
        }
    }

    // -- Helpers -------------------------------------------------------------

    fn test_resolver() -> CompositeValueResolver {
        let cache = Arc::new(ValueCache::new(Duration::from_secs(60)));
        let mut resolver = CompositeValueResolver::new(cache);
        resolver.register_secret_provider(Arc::new(StubSecretProvider));
        resolver
    }

    fn test_auth_profile() -> AuthProfile {
        AuthProfile::new(
            "test-sso",
            "mock_auth",
            [
                ("profile_name".to_string(), "test".to_string()),
                ("region".to_string(), "us-east-1".to_string()),
                (
                    "sso_start_url".to_string(),
                    "https://example.awsapps.com/start".to_string(),
                ),
                ("sso_account_id".to_string(), "123456789012".to_string()),
                ("sso_role_name".to_string(), "TestRole".to_string()),
            ]
            .into_iter()
            .collect(),
        )
    }

    // -- Tests ---------------------------------------------------------------

    #[test]
    fn a_login_required_error_is_scrubbed_like_the_other_messages() {
        let error = DbError::LoginRequired {
            profile_name: "dev-s3cret".to_string(),
        };

        let scrubbed = crate::scrub_echoed_values(error, &["s3cret"]);

        assert!(
            matches!(
                &scrubbed,
                DbError::LoginRequired { profile_name } if profile_name == "dev-[redacted]"
            ),
            "{scrubbed:?}"
        );
    }

    #[tokio::test]
    async fn pipeline_opens_access_for_the_driver_endpoint() {
        struct TestAuth;
        impl crate::GeneratedPassword for TestAuth {
            fn bind_auth_profile(
                &self,
                _: &mut ConnectionProfile,
                _: Option<&AuthProfile>,
                _: &[AuthProfile],
            ) -> Result<Option<AuthProfile>, DbError> {
                Ok(None)
            }
            fn remote_endpoint(&self, _: &ConnectionProfile) -> Result<(String, u16), DbError> {
                Ok(("private.example".into(), 5444))
            }
        }
        struct Ssm;
        #[async_trait::async_trait]
        impl AccessManager for Ssm {
            async fn open(
                &self,
                kind: &AccessKind,
                host: &str,
                port: u16,
            ) -> Result<AccessHandle, DbError> {
                assert!(matches!(kind, AccessKind::Managed {provider,..} if provider == "aws-ssm"));
                assert_eq!((host, port), ("private.example", 5444));
                Ok(AccessHandle::tunnel(49152, Box::new(())))
            }
        }

        let mut profile = ConnectionProfile::new("private", DbConfig::default_postgres());
        profile.access_kind = Some(AccessKind::Managed {
            provider: "aws-ssm".into(),
            params: HashMap::from([
                ("instance_id".into(), "i-example".into()),
                ("region".into(), "us-east-2".into()),
                ("remote_port".into(), "5444".into()),
            ]),
        });
        let input = PipelineInput {
            profile,
            auth_provider: None,
            generated_password: Some(&TestAuth),
            database_auth: None,
            auth_profile: None,
            resolver: test_resolver(),
            access_manager: Arc::new(Ssm),
            cancel: CancelToken::new(),
        };
        let (tx, _rx) = pipeline_state_channel();
        let output = run_pipeline(input, &tx).await.unwrap();
        assert_eq!(output.access_handle.local_port(), 49152);
    }

    #[tokio::test]
    async fn pipeline_direct_no_auth_no_refs() {
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let (state_tx, mut state_rx) = pipeline_state_channel();

        let input = PipelineInput {
            profile,
            auth_provider: None,
            generated_password: None,
            database_auth: None,
            auth_profile: None,
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: CancelToken::new(),
        };

        let output = run_pipeline(input, &state_tx).await.unwrap();

        assert!(!output.access_handle.is_tunneled());
        assert!(output.auth_session.is_none());
        assert!(output.resolved_password.is_none());

        // The watcher should have received at least the ResolvingValues and
        // OpeningAccess states before the final value.
        let final_state = state_rx.borrow_and_update().clone();
        assert!(
            matches!(final_state, PipelineState::OpeningAccess { .. }),
            "expected OpeningAccess as final broadcasted state, got: {final_state}"
        );
    }

    #[tokio::test]
    async fn pipeline_with_auth_and_value_refs() {
        let mut refs = HashMap::new();
        refs.insert("host".to_string(), ValueRef::literal("db.example.com"));
        refs.insert(
            "password".to_string(),
            ValueRef::secret("stub", "db-pass", None),
        );

        let mut profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        profile.value_refs = refs;

        let auth_profile = test_auth_profile();
        let (state_tx, _state_rx) = pipeline_state_channel();

        let input = PipelineInput {
            profile,
            auth_provider: Some(Box::new(MockAuthProvider {
                should_require_login: false,
                login_delay_ms: 0,
                resolve_should_fail: false,
            })),
            generated_password: None,
            database_auth: None,
            auth_profile: Some(auth_profile),
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: CancelToken::new(),
        };

        let output = run_pipeline(input, &state_tx).await.unwrap();

        assert!(output.auth_session.is_some());
        assert_eq!(
            output.auth_session.as_ref().unwrap().provider_id,
            "mock_auth"
        );

        let pw = output.resolved_password.unwrap();
        assert_eq!(pw.expose_secret(), "resolved-db-pass");

        match &output.resolved_profile.config {
            DbConfig::Postgres { host, .. } => assert_eq!(host, "db.example.com"),
            other => panic!("expected Postgres config, got {:?}", other),
        }
    }

    #[tokio::test]
    async fn pipeline_cancellation_aborts_early() {
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let (state_tx, _state_rx) = pipeline_state_channel();

        let cancel = CancelToken::new();
        cancel.cancel();

        let input = PipelineInput {
            profile,
            auth_provider: None,
            generated_password: None,
            database_auth: None,
            auth_profile: None,
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel,
        };

        let result = run_pipeline(input, &state_tx).await;
        match result {
            Err(err) => assert_eq!(err.stage, "cancelled"),
            Ok(_) => panic!("expected pipeline to fail with cancellation"),
        }
    }

    /// Cancelling the token while the provider's login is still waiting for
    /// the browser stops the pipeline at once, instead of letting the login
    /// finish later (for example when another connection signs in to the
    /// same SSO session) and connecting a cancelled connection.
    #[tokio::test]
    async fn cancelling_during_login_stops_the_pipeline() {
        assert_cancellation_during_login(false).await;
    }

    #[tokio::test]
    async fn pipeline_authenticates_the_second_profile_and_honors_cancellation() {
        assert_cancellation_during_login(true).await;
    }

    async fn assert_cancellation_during_login(separate_database_login: bool) {
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let (state_tx, mut state_rx) = pipeline_state_channel();
        let cancel = CancelToken::new();

        let input = PipelineInput {
            profile,
            auth_provider: Some(Box::new(MockAuthProvider {
                should_require_login: !separate_database_login,
                login_delay_ms: 60_000,
                resolve_should_fail: false,
            })),
            generated_password: None,
            database_auth: separate_database_login.then(|| PipelineAuth {
                profile: test_auth_profile(),
                provider: Box::new(MockAuthProvider {
                    should_require_login: true,
                    login_delay_ms: 60_000,
                    resolve_should_fail: false,
                }),
            }),
            auth_profile: Some(test_auth_profile()),
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: cancel.clone(),
        };

        let task = tokio::spawn(async move { run_pipeline(input, &state_tx).await });

        tokio::time::timeout(Duration::from_secs(2), async {
            while !matches!(&*state_rx.borrow(), PipelineState::WaitingForLogin { .. }) {
                state_rx
                    .changed()
                    .await
                    .expect("pipeline state channel open");
            }
        })
        .await
        .expect("pipeline reaches WaitingForLogin");

        cancel.cancel();

        let result = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("pipeline stops promptly after cancellation")
            .expect("pipeline task join should succeed");

        match result {
            Err(error) => assert_eq!(error.stage, "cancelled"),
            Ok(_) => panic!("a pipeline cancelled during login must not complete"),
        }
    }

    /// A provider that reports the verification URL from its own thread after
    /// a delay and never finishes the login, like the AWS CLI flow.
    struct LateUrlAuthProvider {
        inner: Box<dyn DynAuthProvider>,
        url_delay: Duration,
    }

    #[async_trait::async_trait]
    impl DynAuthProvider for LateUrlAuthProvider {
        fn provider_id(&self) -> &str {
            self.inner.provider_id()
        }

        fn display_name(&self) -> &str {
            self.inner.display_name()
        }

        fn form_def(&self) -> &crate::auth::AuthFormDef {
            self.inner.form_def()
        }

        async fn validate_session(
            &self,
            _profile: &AuthProfile,
        ) -> Result<AuthSessionState, DbError> {
            Ok(AuthSessionState::LoginRequired)
        }

        async fn login(
            &self,
            _profile: &AuthProfile,
            url_callback: crate::auth::UrlCallback,
        ) -> Result<AuthSession, DbError> {
            let url_delay = self.url_delay;
            std::thread::spawn(move || {
                std::thread::sleep(url_delay);
                url_callback(Some(
                    "https://device.example.com/?user_code=LATE".to_string(),
                ));
            });

            std::future::pending().await
        }

        async fn resolve_credentials(
            &self,
            _profile: &AuthProfile,
        ) -> Result<ResolvedCredentials, DbError> {
            Ok(ResolvedCredentials::default())
        }
    }

    /// A verification URL that arrives after the pipeline was cancelled is
    /// not published, so the sign-in dialog the user dismissed stays closed.
    #[tokio::test]
    async fn verification_url_after_cancellation_is_not_published() {
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let (state_tx, mut state_rx) = pipeline_state_channel();
        let cancel = CancelToken::new();
        let url_delay = Duration::from_millis(300);

        let input = PipelineInput {
            profile,
            auth_provider: Some(Box::new(LateUrlAuthProvider {
                inner: Box::new(MockAuthProvider {
                    should_require_login: true,
                    login_delay_ms: 0,
                    resolve_should_fail: false,
                }),
                url_delay,
            })),
            generated_password: None,
            database_auth: None,
            auth_profile: Some(test_auth_profile()),
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: cancel.clone(),
        };

        let task = tokio::spawn(async move {
            let result = run_pipeline(input, &state_tx).await;
            // Keep the sender alive past the late callback, as the UI does.
            tokio::time::sleep(Duration::from_millis(600)).await;
            drop(state_tx);
            result
        });

        tokio::time::timeout(Duration::from_secs(2), async {
            while !matches!(&*state_rx.borrow(), PipelineState::WaitingForLogin { .. }) {
                state_rx
                    .changed()
                    .await
                    .expect("pipeline state channel open");
            }
        })
        .await
        .expect("pipeline reaches WaitingForLogin");

        cancel.cancel();

        let result = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("pipeline task finishes")
            .expect("pipeline task join should succeed");
        assert!(matches!(result, Err(ref error) if error.stage == "cancelled"));

        let last = state_rx.borrow().clone();
        assert!(
            !matches!(
                last,
                PipelineState::WaitingForLogin {
                    verification_url: Some(_),
                    ..
                }
            ),
            "a cancelled pipeline published a late verification URL: {last}"
        );
    }

    #[tokio::test]
    async fn pipeline_state_transitions_are_observable() {
        let mut refs = HashMap::new();
        refs.insert("host".to_string(), ValueRef::literal("db.example.com"));

        let mut profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        profile.value_refs = refs;

        let auth_profile = test_auth_profile();
        let (state_tx, mut state_rx) = pipeline_state_channel();

        let input = PipelineInput {
            profile,
            auth_provider: Some(Box::new(MockAuthProvider {
                should_require_login: true,
                login_delay_ms: 0,
                resolve_should_fail: false,
            })),
            generated_password: None,
            database_auth: None,
            auth_profile: Some(auth_profile),
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: CancelToken::new(),
        };

        let output = run_pipeline(input, &state_tx).await.unwrap();
        assert!(output.auth_session.is_some());

        // After pipeline completes, the last broadcasted state should be
        // OpeningAccess (the pipeline doesn't send Connected — that's done
        // by the caller after driver connect + schema fetch).
        let last = state_rx.borrow_and_update().clone();
        assert!(
            matches!(last, PipelineState::OpeningAccess { .. }),
            "expected OpeningAccess, got: {last}"
        );
    }

    #[tokio::test]
    async fn pipeline_login_required_emits_waiting_state() {
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let auth_profile = test_auth_profile();
        let (state_tx, mut state_rx) = pipeline_state_channel();

        let input = PipelineInput {
            profile,
            auth_provider: Some(Box::new(MockAuthProvider {
                should_require_login: true,
                login_delay_ms: 100,
                resolve_should_fail: false,
            })),
            generated_password: None,
            database_auth: None,
            auth_profile: Some(auth_profile),
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: CancelToken::new(),
        };

        let task = tokio::spawn(async move { run_pipeline(input, &state_tx).await });

        let wait_result = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if state_rx.changed().await.is_err() {
                    break false;
                }

                if matches!(&*state_rx.borrow(), PipelineState::WaitingForLogin { .. }) {
                    break true;
                }
            }
        })
        .await;

        let saw_waiting = wait_result.unwrap_or(false);

        let output = task.await.expect("pipeline task join should succeed");
        assert!(output.is_ok(), "pipeline should complete after login");
        assert!(saw_waiting, "expected to observe WaitingForLogin state");
    }

    #[tokio::test]
    async fn pipeline_access_errors_are_tagged_with_access_stage() {
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let (state_tx, _state_rx) = pipeline_state_channel();

        let input = PipelineInput {
            profile,
            auth_provider: None,
            generated_password: None,
            database_auth: None,
            auth_profile: None,
            resolver: test_resolver(),
            access_manager: Arc::new(FailingAccessManager),
            cancel: CancelToken::new(),
        };

        let result = run_pipeline(input, &state_tx).await;
        let error = match result {
            Ok(_) => panic!("pipeline should fail when access opening fails"),
            Err(error) => error,
        };

        assert_eq!(error.stage, "access");
        assert!(error.source.to_string().contains("access open failed"));
    }

    #[tokio::test]
    async fn pipeline_with_auth_and_no_value_refs_skips_credential_resolution() {
        let profile =
            ConnectionProfile::new("test-cloudwatch", DbConfig::default_cloudwatch_logs());
        let auth_profile = test_auth_profile();
        let (state_tx, _state_rx) = pipeline_state_channel();

        let input = PipelineInput {
            profile,
            auth_provider: Some(Box::new(MockAuthProvider {
                should_require_login: false,
                login_delay_ms: 0,
                resolve_should_fail: true,
            })),
            generated_password: None,
            database_auth: None,
            auth_profile: Some(auth_profile),
            resolver: test_resolver(),
            access_manager: Arc::new(MockAccessManager),
            cancel: CancelToken::new(),
        };

        let output = run_pipeline(input, &state_tx)
            .await
            .expect("pipeline should succeed without credential resolution");

        assert!(output.auth_session.is_some());
        assert!(output.resolved_password.is_none());
        assert!(matches!(
            output.resolved_profile.config,
            DbConfig::CloudWatchLogs { .. }
        ));
    }
}
