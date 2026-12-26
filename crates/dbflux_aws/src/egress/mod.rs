//! Strict egress for the AWS SDK drivers (C1', C6): in daemon mode a driver
//! reaches its AWS service over TLS verified against the service's real host
//! name, through the hop its profile names and without a local listener.
//!
//! The four SDK drivers (DynamoDB, CloudWatch Logs, S3, Secrets Manager) build
//! their clients through [`AwsEgress::load_sdk_config`] instead of calling
//! `aws_config::defaults` themselves, so the HTTP client, the endpoint rules
//! and the refused credential sources are decided in one place. The loader's
//! `http_client` is set, so the credential, SSO and STS calls the SDK makes
//! while resolving credentials take the same route as the service calls.
//!
//! Outside strict egress (the desktop) nothing changes: the SDK's own client
//! and default chain run as before.

// `DbError` is the core's error type; its size is not this module's to change.
#![allow(clippy::result_large_err)]

mod failure;
mod guard;
mod http_client;
mod refresh_watch;

#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use aws_config::profile::ProfileSet;
use aws_config::provider_config::ProviderConfig;
use aws_config::{AppName, BehaviorVersion, ConfigLoader, Region, SdkConfig};
use aws_runtime::env_config::file::EnvConfigFiles;
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use aws_types::os_shim_internal::{Env, Fs};
use dbflux_core::{ConnectionProfile, DbError, StreamDialer};
use dbflux_egress_http::{ProvidedStreamConnector, Route, TlsSettings};

pub use failure::egress_failure;
pub use guard::{EgressRefusal, check_endpoint, check_environment, check_shared_config};
pub use http_client::EgressHttpClient;
pub(crate) use refresh_watch::RefreshWatch;

/// `connection_settings` key that opts a profile into verified-TLS-only
/// egress. The headless/daemon path sets it to `"true"`.
///
/// Must stay identical to the PostgreSQL and MySQL drivers' key: the daemon
/// sets one key on a profile regardless of its driver.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// Where the credentials of a connection come from, which decides whether the
/// shared-config credential sources are inspected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CredentialSource {
    /// The SDK resolves them: its default chain, or the named profile's. Under
    /// strict egress the chain it would use is checked for a `credential_process`.
    #[default]
    Chain,
    /// The caller sets the credentials provider on the client itself (static
    /// access keys), so no shared-config profile is ever read for credentials
    /// and its credential sources are not checked. The endpoint checks still
    /// apply: they guard where the traffic goes, not who signs it.
    Supplied,
}

/// The shared config and credentials files, as the SDK reads them.
pub(crate) async fn load_shared_config(
    env: &Env,
    fs: &Fs,
    profile: Option<&str>,
) -> Result<ProfileSet, DbError> {
    aws_config::profile::load(
        fs,
        env,
        &EnvConfigFiles::default(),
        profile.map(|name| Cow::Owned(name.to_string())),
    )
    .await
    .map_err(|error| {
        refusal(EgressRefusal::SharedConfigUnreadable {
            reason: error.to_string(),
        })
    })
}

/// Replaces the strict client in a unit test's own child process, so that a
/// daemon-mode test answers for AWS without a network.
#[cfg(test)]
pub(crate) static TEST_HTTP_CLIENT: std::sync::OnceLock<SharedHttpClient> =
    std::sync::OnceLock::new();

/// How an AWS driver reaches its service.
#[derive(Clone, Default)]
pub struct AwsEgress {
    strict: bool,
    /// A relaxed daemon's strict egress: `http://`, IP and local endpoints
    /// are accepted, while the credential sources stay checked.
    relaxed_endpoints: bool,
    dialer: Option<Arc<dyn StreamDialer>>,
    authorities: Vec<Vec<u8>>,
    #[cfg(feature = "test-support")]
    shared_config: Option<SharedConfigHome>,
}

/// A shared AWS config the loader reads instead of the process's own
/// environment and `~/.aws`, so a test can give a driver a risky or an
/// endpoint-carrying profile without touching process-wide state.
#[cfg(feature = "test-support")]
#[derive(Clone)]
pub struct SharedConfigHome {
    env: Env,
}

#[cfg(feature = "test-support")]
impl SharedConfigHome {
    /// Reads `config_file` as the shared config file, with no credentials
    /// file, no instance metadata and no environment variables of its own.
    pub fn new(config_file: &std::path::Path) -> Self {
        let directory = config_file.parent().unwrap_or(config_file);
        let credentials = directory.join("no-credentials");
        let text = |path: &std::path::Path| path.to_string_lossy().into_owned();
        let env = Env::from_slice(&[
            ("HOME", text(directory).as_str()),
            ("AWS_CONFIG_FILE", text(config_file).as_str()),
            ("AWS_SHARED_CREDENTIALS_FILE", text(&credentials).as_str()),
            ("AWS_EC2_METADATA_DISABLED", "true"),
        ]);
        Self { env }
    }
}

impl AwsEgress {
    /// The desktop: the SDK's own client and default behavior.
    pub fn desktop() -> Self {
        Self::default()
    }

    /// Strict egress straight from this process: verified TLS, no hop.
    pub fn strict() -> Self {
        Self {
            strict: true,
            ..Self::default()
        }
    }

    /// Strict egress through `dialer`, the hop the daemon opened for the
    /// profile. A connection that has a hop is always strict: it exists only
    /// in daemon mode. A relaxed daemon's hop also accepts any endpoint.
    pub fn through(dialer: Arc<dyn StreamDialer>) -> Self {
        Self {
            strict: true,
            relaxed_endpoints: !dialer.requires_verified_tls(),
            dialer: Some(dialer),
            ..Self::default()
        }
    }

    /// Strict egress with the endpoint rule of this process's daemon mode.
    fn process_strict() -> Self {
        Self {
            relaxed_endpoints: RELAXED_ENDPOINTS.load(Ordering::SeqCst),
            ..Self::strict()
        }
    }

    /// Reads the policy from the profile's connection settings. An absent key
    /// keeps the desktop behavior; a value that is neither `true` nor `false`
    /// refuses the connection instead of silently staying non-strict.
    pub fn from_profile(profile: &ConnectionProfile) -> Result<Self, DbError> {
        let value = profile
            .connection_settings
            .as_ref()
            .and_then(|settings| settings.get(STRICT_EGRESS_TLS_SETTING));
        let requested = match value {
            None => false,
            Some(value) if value.eq_ignore_ascii_case("true") => true,
            Some(value) if value.eq_ignore_ascii_case("false") => false,
            Some(value) => {
                return Err(DbError::InvalidProfile(format!(
                    "the connection setting '{STRICT_EGRESS_TLS_SETTING}' must be 'true' or \
                     'false' (in any case), but it is '{value}'"
                )));
            }
        };
        // A daemon never serves a connection outside strict egress, whatever
        // the profile says: the setting is data a copy or an older store can
        // carry, the daemon's own mode is not.
        if requested || is_daemon_mode() {
            Ok(Self::process_strict())
        } else {
            Ok(Self::desktop())
        }
    }

    /// Trusts the PEM certificate(s) in `pem` in addition to the bundled web
    /// PKI roots, for a service whose certificate a private authority signs.
    pub fn with_authority_pem(mut self, pem: &[u8]) -> Self {
        self.authorities.push(pem.to_vec());
        self
    }

    /// Makes the loader read `home` instead of the process environment.
    #[cfg(feature = "test-support")]
    pub fn with_shared_config(mut self, home: SharedConfigHome) -> Self {
        self.shared_config = Some(home);
        self
    }

    pub fn is_strict(&self) -> bool {
        self.strict
    }

    /// Refuses an endpoint override that strict egress does not allow. Under
    /// the desktop behavior every endpoint is accepted, as it always was.
    pub fn check_endpoint(&self, endpoint: Option<&str>) -> Result<(), DbError> {
        match endpoint {
            Some(endpoint) if self.relaxed_endpoints => {
                guard::check_relaxed_endpoint(endpoint).map_err(refusal)
            }
            Some(endpoint) if self.strict => check_endpoint(endpoint).map_err(refusal),
            _ => Ok(()),
        }
    }

    /// The HTTP client the SDK must use, or `None` when the SDK keeps its own.
    pub fn http_client(&self) -> Result<Option<SharedHttpClient>, DbError> {
        if !self.strict {
            return Ok(None);
        }
        #[cfg(test)]
        if let Some(client) = TEST_HTTP_CLIENT.get() {
            return Ok(Some(client.clone()));
        }
        let mut tls = TlsSettings::new();
        for pem in &self.authorities {
            tls = tls
                .with_ca_pem(pem)
                .map_err(|error| DbError::InvalidProfile(error.to_string()))?;
        }
        let route = match &self.dialer {
            Some(dialer) => Route::Through(Arc::clone(dialer)),
            None => Route::Direct,
        };
        let mut connector = ProvidedStreamConnector::new(route, tls)
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
        if self.relaxed_endpoints {
            connector = connector.allow_plain_http();
        }
        Ok(Some(SharedHttpClient::new(EgressHttpClient::new(
            connector,
        ))))
    }

    /// Loads the shared AWS config for `region` and the named shared-config
    /// `profile`, the one place the four drivers do it.
    ///
    /// Under strict egress this first refuses what could send the traffic
    /// elsewhere or run a command (see [`EgressRefusal`]), then installs the
    /// verified-TLS client on the loader.
    pub async fn load_sdk_config(
        &self,
        region: &str,
        profile: Option<&str>,
    ) -> Result<SdkConfig, DbError> {
        self.load_sdk_config_with(region, profile, CredentialSource::Chain)
            .await
    }

    /// [`Self::load_sdk_config`] for a caller that says where its credentials
    /// come from: with [`CredentialSource::Supplied`] the shared config's
    /// credential sources are not checked, because none of them is used.
    pub async fn load_sdk_config_with(
        &self,
        region: &str,
        profile: Option<&str>,
        credentials: CredentialSource,
    ) -> Result<SdkConfig, DbError> {
        #[cfg(feature = "test-support")]
        if let Some(home) = &self.shared_config {
            let env = home.env.clone();
            return self
                .load_with(
                    &[],
                    (&home.env, &Fs::real()),
                    region,
                    profile,
                    credentials,
                    move |loader| loader.env(env).fs(Fs::real()),
                )
                .await;
        }
        let names: Vec<String> = std::env::vars_os()
            .filter_map(|(name, _)| name.into_string().ok())
            .collect();
        self.load_with(
            &names,
            (&Env::real(), &Fs::real()),
            region,
            profile,
            credentials,
            |loader| loader,
        )
        .await
    }

    /// [`Self::load_sdk_config`] with the process's environment and file
    /// system passed in: `names` are the variables the process has, `(env, fs)`
    /// what the shared-config check reads, and `adjust` lets a test point
    /// the SDK's own loader at the same place.
    pub(crate) async fn load_with(
        &self,
        names: &[String],
        (env, fs): (&Env, &Fs),
        region: &str,
        profile: Option<&str>,
        credentials: CredentialSource,
        adjust: impl FnOnce(ConfigLoader) -> ConfigLoader,
    ) -> Result<SdkConfig, DbError> {
        let mut loader =
            aws_config::defaults(BehaviorVersion::latest()).region(Region::new(region.to_string()));

        match AppName::new(dbflux_core::client_identity_token()) {
            Ok(app_name) => loader = loader.app_name(app_name),
            Err(error) => log::warn!("failed to set AWS SDK app name: {error}"),
        }

        if let Some(profile) = profile {
            loader = loader.profile_name(profile);
        }

        self.load_checked(names, (env, fs), adjust(loader), profile, credentials, None)
            .await
    }

    /// Finishes a loader the caller configured (region, profile, credentials):
    /// under strict egress it refuses what [`EgressRefusal`] lists, installs the
    /// verified-TLS client and checks the loaded config for an endpoint
    /// override; outside strict egress it just loads.
    ///
    /// This is how every AWS call of the process that is not one of the four
    /// drivers' (auth providers, value sources, RDS IAM, SSO account listing)
    /// builds its config, so that in daemon mode none of them keeps the SDK's
    /// own client.
    pub async fn load_configured(
        &self,
        loader: ConfigLoader,
        profile: Option<&str>,
    ) -> Result<SdkConfig, DbError> {
        let names: Vec<String> = std::env::vars_os()
            .filter_map(|(name, _)| name.into_string().ok())
            .collect();
        self.load_checked(
            &names,
            (&Env::real(), &Fs::real()),
            loader,
            profile,
            CredentialSource::Chain,
            None,
        )
        .await
    }

    /// [`Self::load_configured`], with the SSO token refresh of the loaded
    /// config reported to `watch`. Only strict egress has a client to watch.
    pub(crate) async fn load_watched(
        &self,
        loader: ConfigLoader,
        profile: Option<&str>,
        watch: &RefreshWatch,
    ) -> Result<SdkConfig, DbError> {
        let names: Vec<String> = std::env::vars_os()
            .filter_map(|(name, _)| name.into_string().ok())
            .collect();
        self.load_checked(
            &names,
            (&Env::real(), &Fs::real()),
            loader,
            profile,
            CredentialSource::Chain,
            Some(watch),
        )
        .await
    }

    async fn load_checked(
        &self,
        names: &[String],
        (env, fs): (&Env, &Fs),
        mut loader: ConfigLoader,
        profile: Option<&str>,
        credentials: CredentialSource,
        watch: Option<&RefreshWatch>,
    ) -> Result<SdkConfig, DbError> {
        if let Some(client) = self.http_client()? {
            check_environment(names.iter().map(String::as_str)).map_err(refusal)?;
            self.check_shared_config_files(env, fs, profile, credentials)
                .await?;
            loader = loader.http_client(match watch {
                Some(watch) => watch.around(client),
                None => client,
            });
        }

        let sdk_config = loader.load().await;

        if self.strict && sdk_config.endpoint_url().is_some() {
            return Err(refusal(EgressRefusal::EndpointFromEnvironment {
                variable: "AWS_ENDPOINT_URL".to_string(),
            }));
        }
        Ok(sdk_config)
    }

    /// The provider settings for the SDK's credential and region providers
    /// that are built outside a loader: the verified-TLS client under strict
    /// egress, the SDK's defaults otherwise.
    pub fn provider_config(&self) -> Result<ProviderConfig, DbError> {
        Ok(match self.http_client()? {
            Some(client) => ProviderConfig::default().with_http_client(client),
            None => ProviderConfig::default(),
        })
    }

    pub(crate) async fn check_shared_config_files(
        &self,
        env: &Env,
        fs: &Fs,
        profile: Option<&str>,
        credentials: CredentialSource,
    ) -> Result<(), DbError> {
        let sections = load_shared_config(env, fs, profile).await?;
        let environment_keys = profile.is_none()
            && env
                .get("AWS_ACCESS_KEY_ID")
                .is_ok_and(|value| !value.is_empty())
            && env
                .get("AWS_SECRET_ACCESS_KEY")
                .is_ok_and(|value| !value.is_empty());
        let credentials_not_read = environment_keys || credentials == CredentialSource::Supplied;
        check_shared_config(&sections, credentials_not_read).map_err(refusal)
    }
}

fn refusal(refusal: EgressRefusal) -> DbError {
    DbError::InvalidProfile(refusal.to_string())
}

/// Whether this process is a daemon whose AWS calls must all take the strict
/// egress route.
static DAEMON_MODE: AtomicBool = AtomicBool::new(false);

/// Whether the daemon's operator chose relaxed egress.
static RELAXED_ENDPOINTS: AtomicBool = AtomicBool::new(false);

/// Declares that this daemon runs in relaxed egress mode: `http://`, IP and
/// local endpoints are accepted. The bans on commands and interactive login
/// stay. It cannot be undone.
pub fn allow_relaxed_endpoints() {
    RELAXED_ENDPOINTS.store(true, Ordering::SeqCst);
}

/// Declares this process a daemon: from now on every AWS call `dbflux_aws`
/// makes (auth providers, value sources, SSO account listing, RDS IAM tokens)
/// is strict egress, and what cannot work in a daemon (interactive SSO login)
/// is refused. It cannot be undone, and the desktop never calls it.
pub fn enter_daemon_mode() {
    DAEMON_MODE.store(true, Ordering::SeqCst);
}

/// Whether [`enter_daemon_mode`] was called.
pub fn is_daemon_mode() -> bool {
    DAEMON_MODE.load(Ordering::SeqCst)
}

/// The egress of the AWS calls that no profile's hop applies to: strict and
/// direct (verified TLS, no proxy variables, no `http://`) in a daemon, the
/// SDK's own behavior on the desktop.
pub fn process_egress() -> AwsEgress {
    if is_daemon_mode() {
        AwsEgress::process_strict()
    } else {
        AwsEgress::desktop()
    }
}

/// Refuses `what` in a daemon, with the reason; a no-op on the desktop.
pub fn refuse_in_daemon_mode(what: &str, reason: &str) -> Result<(), DbError> {
    if is_daemon_mode() {
        return Err(DbError::InvalidProfile(format!(
            "{what} is not available in daemon mode: {reason}"
        )));
    }
    Ok(())
}
