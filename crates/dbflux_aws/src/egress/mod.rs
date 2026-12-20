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

#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::sync::Arc;

use aws_config::{AppName, BehaviorVersion, ConfigLoader, Region, SdkConfig};
use aws_runtime::env_config::file::EnvConfigFiles;
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use aws_types::os_shim_internal::{Env, Fs};
use dbflux_core::{ConnectionProfile, DbError, StreamDialer};
use dbflux_egress_http::{ProvidedStreamConnector, Route, TlsSettings};

pub use failure::egress_failure;
pub use guard::{EgressRefusal, check_endpoint, check_environment, check_shared_config};
pub use http_client::EgressHttpClient;

/// `connection_settings` key that opts a profile into verified-TLS-only
/// egress. The headless/daemon path sets it to `"true"`.
///
/// Must stay identical to the PostgreSQL and MySQL drivers' key: the daemon
/// sets one key on a profile regardless of its driver.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// How an AWS driver reaches its service.
#[derive(Clone, Default)]
pub struct AwsEgress {
    strict: bool,
    dialer: Option<Arc<dyn StreamDialer>>,
    authorities: Vec<Vec<u8>>,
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
    /// in daemon mode.
    pub fn through(dialer: Arc<dyn StreamDialer>) -> Self {
        Self {
            strict: true,
            dialer: Some(dialer),
            authorities: Vec::new(),
        }
    }

    /// Reads the policy from the profile's connection settings. An absent key
    /// keeps the desktop behavior; a value that is neither `true` nor `false`
    /// refuses the connection instead of silently staying non-strict.
    pub fn from_profile(profile: &ConnectionProfile) -> Result<Self, DbError> {
        let Some(value) = profile
            .connection_settings
            .as_ref()
            .and_then(|settings| settings.get(STRICT_EGRESS_TLS_SETTING))
        else {
            return Ok(Self::desktop());
        };
        if value.eq_ignore_ascii_case("true") {
            Ok(Self::strict())
        } else if value.eq_ignore_ascii_case("false") {
            Ok(Self::desktop())
        } else {
            Err(DbError::InvalidProfile(format!(
                "the connection setting '{STRICT_EGRESS_TLS_SETTING}' must be 'true' or 'false' \
                 (in any case), but it is '{value}'"
            )))
        }
    }

    /// Trusts the PEM certificate(s) in `pem` in addition to the bundled web
    /// PKI roots, for a service whose certificate a private authority signs.
    pub fn with_authority_pem(mut self, pem: &[u8]) -> Self {
        self.authorities.push(pem.to_vec());
        self
    }

    pub fn is_strict(&self) -> bool {
        self.strict
    }

    /// Refuses an endpoint override that strict egress does not allow. Under
    /// the desktop behavior every endpoint is accepted, as it always was.
    pub fn check_endpoint(&self, endpoint: Option<&str>) -> Result<(), DbError> {
        match endpoint {
            Some(endpoint) if self.strict => check_endpoint(endpoint).map_err(refusal),
            _ => Ok(()),
        }
    }

    /// The HTTP client the SDK must use, or `None` when the SDK keeps its own.
    pub fn http_client(&self) -> Result<Option<SharedHttpClient>, DbError> {
        if !self.strict {
            return Ok(None);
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
        let connector = ProvidedStreamConnector::new(route, tls)
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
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
        let names: Vec<String> = std::env::vars_os()
            .filter_map(|(name, _)| name.into_string().ok())
            .collect();
        self.load_with(
            &names,
            &Env::real(),
            &Fs::real(),
            region,
            profile,
            |loader| loader,
        )
        .await
    }

    /// [`Self::load_sdk_config`] with the process's environment and file
    /// system passed in: `names` are the variables the process has, `env` and
    /// `fs` what the shared-config check reads, and `adjust` lets a test point
    /// the SDK's own loader at the same place.
    pub(crate) async fn load_with(
        &self,
        names: &[String],
        env: &Env,
        fs: &Fs,
        region: &str,
        profile: Option<&str>,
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

        if let Some(client) = self.http_client()? {
            check_environment(names.iter().map(String::as_str)).map_err(refusal)?;
            self.check_shared_config_files(env, fs, profile).await?;
            loader = loader.http_client(client);
        }

        let sdk_config = adjust(loader).load().await;

        if self.strict && sdk_config.endpoint_url().is_some() {
            return Err(refusal(EgressRefusal::EndpointFromEnvironment {
                variable: "AWS_ENDPOINT_URL".to_string(),
            }));
        }
        Ok(sdk_config)
    }

    pub(crate) async fn check_shared_config_files(
        &self,
        env: &Env,
        fs: &Fs,
        profile: Option<&str>,
    ) -> Result<(), DbError> {
        let sections = aws_config::profile::load(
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
        })?;
        check_shared_config(&sections).map_err(refusal)
    }
}

fn refusal(refusal: EgressRefusal) -> DbError {
    DbError::InvalidProfile(refusal.to_string())
}
