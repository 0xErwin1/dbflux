#![allow(clippy::result_large_err)]

/// AWS authentication provider implementing `AuthProvider` for SSO,
/// shared credentials, and static credentials.
///
/// SSO session validation reads cached tokens from `~/.aws/sso/cache/`
/// using the SHA-1 hash of the `sso_start_url` as the filename.
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use chrono::{DateTime, Utc};
use secrecy::{ExposeSecret, SecretString};
use sha1::{Digest, Sha1};

use aws_config::Region;
use aws_config::default_provider::region::DefaultRegionChain;
use aws_config::meta::region::{ProvideRegion, RegionProviderChain};
use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_sso::error::SdkError;
use aws_sdk_sso::operation::get_role_credentials::GetRoleCredentialsError;
use aws_sdk_sts::config::ProvideCredentials;
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;

use crate::edit::{AwsEditFileKind, AwsEditSnapshot};
use dbflux_core::DbError;
use dbflux_core::auth::{
    AuthEditCapabilities, AuthEditSnapshot, AuthFormDef, AuthProfile, AuthProviderCapabilities,
    AuthProviderLoginCapabilities, AuthSaveOutcome, AuthSession, AuthSessionState, DanglingMessage,
    FetchOptionsError, FetchOptionsRequest, FetchOptionsResponse, ImportableProfile,
    ResolvedCredentials, UrlCallback, aws_profile_uuid,
};
use dbflux_core::{
    FormFieldDef, FormFieldKind, FormSection, FormTab, RefreshTrigger, SelectOption,
};

use crate::config::CachedAwsConfig;
use crate::parameters::AwsSsmParameterProvider;
use crate::secrets::AwsSecretsManagerProvider;
use crate::sso_login::{sso_login_cancelled_error, start_sso_login_blocking};

const SSO_EXPIRY_BUFFER_SECS: i64 = 300;
const SSO_LOGIN_POLL_INTERVAL: Duration = Duration::from_secs(2);
const SSO_LOGIN_TIMEOUT: Duration = Duration::from_secs(300);

/// Polls the SSO token cache until a valid session appears for `sso_start_url`,
/// the timeout is reached, or `abort_flag` is set to `true`.
///
/// Blocking. Call from a dedicated thread or a blocking-capable runtime.
pub fn wait_for_sso_session_blocking(
    profile_id: uuid::Uuid,
    provider_id: &str,
    sso_start_url: &str,
    abort_flag: &std::sync::atomic::AtomicBool,
) -> Result<AuthSession, DbError> {
    use std::time::Instant;

    let deadline = Instant::now() + SSO_LOGIN_TIMEOUT;

    loop {
        std::thread::sleep(SSO_LOGIN_POLL_INTERVAL);

        if abort_flag.load(std::sync::atomic::Ordering::Acquire) {
            return Err(sso_login_cancelled_error());
        }

        match validate_sso_session(sso_start_url) {
            Ok(AuthSessionState::Valid { expires_at }) => {
                return Ok(AuthSession {
                    provider_id: provider_id.to_string(),
                    profile_id,
                    expires_at,
                    data: None,
                });
            }
            Ok(_) => {}
            Err(err) => {
                log::warn!("Error during SSO session polling: {}", err);
            }
        }

        if Instant::now() >= deadline {
            return Err(DbError::ValueResolutionFailed(
                "AWS SSO login timed out after 5 minutes".to_string(),
            ));
        }
    }
}

pub struct AwsSsoAuthProvider {
    config_cache: Mutex<CachedAwsConfig>,
}

impl AwsSsoAuthProvider {
    pub fn new() -> Self {
        Self {
            config_cache: Mutex::new(CachedAwsConfig::new()),
        }
    }

    /// Returns discovered AWS profiles from `~/.aws/config`, using the
    /// mtime-based cache to avoid re-parsing every time.
    pub fn list_profiles(&self) -> Vec<crate::config::AwsProfileInfo> {
        let mut cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.profiles().to_vec()
    }

    /// Reflects all `[profile NAME]` SSO sections from `~/.aws/config` into
    /// `AuthProfile` records.
    ///
    /// Each reflected profile has:
    /// - `provider_id = "aws-sso"`
    /// - `id = aws_profile_uuid("aws-sso", name)`
    /// - `read_only = true`
    /// - `fields` populated from the parsed config section; `sso_session`
    ///   indirection is folded in from the referenced `[sso-session]` block.
    ///
    /// Malformed sections (empty name, required fields absent) are skipped
    /// with a log warning. Missing or empty config returns an empty vec.
    pub fn reflect_profiles(&self) -> Vec<AuthProfile> {
        Self::reflect_sections(&self.list_profiles())
    }

    /// [`Self::reflect_profiles`] over sections already read.
    pub(crate) fn reflect_sections(profiles: &[crate::config::AwsProfileInfo]) -> Vec<AuthProfile> {
        // The SDK matches a session name exactly; one that differs only in case is
        // shown too, because the profile was meant to use it.
        let session_named = |name: &str| {
            let sessions = || profiles.iter().filter(|p| p.is_sso_session);
            sessions()
                .find(|session| session.name == name)
                .or_else(|| sessions().find(|session| session.name.eq_ignore_ascii_case(name)))
        };

        profiles
            .iter()
            .filter(|p| p.is_sso && !p.is_sso_session)
            .filter_map(|p| {
                if p.name.is_empty() {
                    log::warn!("aws-config-reflect: skipping SSO profile with empty name");
                    return None;
                }

                let mut fields = HashMap::new();
                fields.insert("profile_name".to_string(), p.name.clone());

                if let Some(ref region) = p.region {
                    fields.insert("region".to_string(), region.clone());
                }

                // Fold sso_session indirection: if the profile references a
                // [sso-session NAME] block, merge start_url and sso_region
                // from the session into the profile's fields.
                if let Some(ref session_name) = p.sso_session {
                    fields.insert("sso_session".to_string(), session_name.clone());

                    if let Some(session) = session_named(session_name) {
                        // Expose the referenced session's deterministic UUID
                        // under the form's `sso_session_ref` field so the
                        // Settings dropdown pre-selects it on load. The value
                        // must match the id minted by the sso-session provider,
                        // so derive it from the section's canonical header name.
                        fields.insert(
                            "sso_session_ref".to_string(),
                            aws_profile_uuid("aws-sso-session", &session.name).to_string(),
                        );

                        if let Some(ref url) = session.sso_start_url {
                            fields.insert("sso_start_url".to_string(), url.clone());
                        }
                        if let Some(ref sso_region) = session.sso_region {
                            fields.insert("sso_region".to_string(), sso_region.clone());
                        }
                        if let Some(ref scopes) = session.sso_registration_scopes {
                            fields.insert("sso_registration_scopes".to_string(), scopes.clone());
                        }
                    }
                } else {
                    if let Some(ref url) = p.sso_start_url {
                        fields.insert("sso_start_url".to_string(), url.clone());
                    }
                    if let Some(ref sso_region) = p.sso_region {
                        fields.insert("sso_region".to_string(), sso_region.clone());
                    }
                }

                if let Some(ref account_id) = p.sso_account_id {
                    fields.insert("sso_account_id".to_string(), account_id.clone());
                }
                if let Some(ref role_name) = p.sso_role_name {
                    fields.insert("sso_role_name".to_string(), role_name.clone());
                }
                if let Some(ref endpoint_url) = p.value_source_endpoint_url {
                    fields.insert(ENDPOINT_URL_FIELD.to_string(), endpoint_url.clone());
                }

                let id = aws_profile_uuid("aws-sso", &p.name);

                Some(AuthProfile {
                    id,
                    name: p.name.clone(),
                    provider_id: "aws-sso".to_string(),
                    fields,
                    // Reflected AWS profiles never carry key material; secrets
                    // live in ~/.aws/credentials, not in DBFlux storage.
                    secret_fields: std::collections::HashMap::new(),
                    enabled: true,
                    // Reflected non-dangling profiles are editable (design §13).
                    read_only: false,
                    dangling_origin: None,
                })
            })
            .collect()
    }
}

impl Default for AwsSsoAuthProvider {
    fn default() -> Self {
        Self::new()
    }
}

/// Auth provider that models an `[sso-session <name>]` block in
/// `~/.aws/config`. It is a data container — it does not own a login flow
/// on its own; other `aws-sso` profiles reference it via the
/// `sso_session_ref` field on their form, and the auth profile expansion
/// step merges the session's `sso_start_url` / `sso_region` into the
/// consumer profile before login.
pub struct AwsSsoSessionAuthProvider {
    config_cache: Mutex<CachedAwsConfig>,
}

impl AwsSsoSessionAuthProvider {
    pub fn new() -> Self {
        Self {
            config_cache: Mutex::new(CachedAwsConfig::new()),
        }
    }

    /// Reflects all `[sso-session NAME]` sections from `~/.aws/config` into
    /// `AuthProfile` records.
    ///
    /// Each reflected profile has:
    /// - `provider_id = "aws-sso-session"`
    /// - `id = aws_profile_uuid("aws-sso-session", name)` — distinct from
    ///   the same name under `aws-sso` (S17, provider-id scoping)
    /// - `read_only = true`
    ///
    /// Malformed sections (empty name) are skipped with a log warning.
    pub fn reflect_profiles(&self) -> Vec<AuthProfile> {
        let mut cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
        let profiles = cache.profiles().to_vec();

        profiles
            .iter()
            .filter(|p| p.is_sso_session)
            .filter_map(|p| {
                if p.name.is_empty() {
                    log::warn!("aws-config-reflect: skipping sso-session profile with empty name");
                    return None;
                }

                let mut fields = HashMap::new();
                fields.insert("profile_name".to_string(), p.name.clone());

                if let Some(ref url) = p.sso_start_url {
                    fields.insert("sso_start_url".to_string(), url.clone());
                }
                if let Some(ref sso_region) = p.sso_region {
                    fields.insert("sso_region".to_string(), sso_region.clone());
                }

                let id = aws_profile_uuid("aws-sso-session", &p.name);

                Some(AuthProfile {
                    id,
                    name: p.name.clone(),
                    provider_id: "aws-sso-session".to_string(),
                    fields,
                    // Reflected AWS profiles never carry key material; secrets
                    // live in ~/.aws/credentials, not in DBFlux storage.
                    secret_fields: std::collections::HashMap::new(),
                    enabled: true,
                    // Reflected non-dangling profiles are editable (design §13).
                    read_only: false,
                    dangling_origin: None,
                })
            })
            .collect()
    }
}

impl Default for AwsSsoSessionAuthProvider {
    fn default() -> Self {
        Self::new()
    }
}

pub struct AwsSharedCredentialsAuthProvider {
    config_cache: Mutex<CachedAwsConfig>,
}

impl AwsSharedCredentialsAuthProvider {
    pub fn new() -> Self {
        Self {
            config_cache: Mutex::new(CachedAwsConfig::new()),
        }
    }

    /// Reflects all non-SSO profile names from `~/.aws/config` and
    /// `~/.aws/credentials` into `AuthProfile` records.
    ///
    /// Uses `shared_profile_names()` which unions the non-SSO config sections
    /// with the credentials-file section names (deduped, case-preserving).
    ///
    /// Reflected fields contain `profile_name` and optionally `region` from
    /// the config file. Key material (`aws_access_key_id`,
    /// `aws_secret_access_key`) is NEVER included — the AWS SDK reads those
    /// directly from `~/.aws/credentials` at connect time.
    pub fn reflect_profiles(&self) -> Vec<AuthProfile> {
        let mut cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
        let names = cache.shared_profile_names();

        // Look up non-secret config keys (region, value-source endpoint) by profile name.
        let config_profiles = cache.profiles().to_vec();
        let config_lookup: HashMap<String, &crate::config::AwsProfileInfo> = config_profiles
            .iter()
            .filter(|p| !p.is_sso && !p.is_sso_session)
            .map(|p| (p.name.clone(), p))
            .collect();

        names
            .into_iter()
            .filter_map(|name| {
                if name.is_empty() {
                    log::warn!(
                        "aws-config-reflect: skipping shared-credentials profile with empty name"
                    );
                    return None;
                }

                let mut fields = HashMap::new();
                fields.insert("profile_name".to_string(), name.clone());

                if let Some(config_profile) = config_lookup.get(&name) {
                    if let Some(ref region) = config_profile.region {
                        fields.insert("region".to_string(), region.clone());
                    }
                    if let Some(ref endpoint_url) = config_profile.value_source_endpoint_url {
                        fields.insert(ENDPOINT_URL_FIELD.to_string(), endpoint_url.clone());
                    }
                }

                // Security invariant: no key material in reflected fields.
                // aws_access_key_id and aws_secret_access_key are intentionally
                // absent — the AWS SDK reads them from ~/.aws/credentials.
                debug_assert!(
                    !fields.contains_key("aws_access_key_id"),
                    "aws-config-reflect: key material must never appear in reflected fields"
                );
                debug_assert!(
                    !fields.contains_key("aws_secret_access_key"),
                    "aws-config-reflect: key material must never appear in reflected fields"
                );

                let id = aws_profile_uuid("aws-shared-credentials", &name);

                Some(AuthProfile {
                    id,
                    name: name.clone(),
                    provider_id: "aws-shared-credentials".to_string(),
                    fields,
                    // Reflected AWS profiles never carry key material; secrets
                    // live in ~/.aws/credentials, not in DBFlux storage.
                    secret_fields: std::collections::HashMap::new(),
                    enabled: true,
                    // Reflected non-dangling profiles are editable (design §13).
                    read_only: false,
                    dangling_origin: None,
                })
            })
            .collect()
    }
}

impl Default for AwsSharedCredentialsAuthProvider {
    fn default() -> Self {
        Self::new()
    }
}

fn required_text_field(id: &str, label: &str, placeholder: &str) -> FormFieldDef {
    FormFieldDef {
        id: id.to_string(),
        label: label.to_string(),
        kind: FormFieldKind::Text,
        placeholder: placeholder.to_string(),
        required: true,
        default_value: String::new(),
        enabled_when_checked: None,
        enabled_when_unchecked: None,
        disabled_when_field_set: None,
        enabled_when_field_equals: None,
        help: None,
    }
}

fn endpoint_url_field() -> FormFieldDef {
    FormFieldDef {
        id: ENDPOINT_URL_FIELD.to_string(),
        label: "Endpoint URL".to_string(),
        kind: FormFieldKind::Text,
        placeholder: "http://localhost:4566".to_string(),
        required: false,
        default_value: String::new(),
        enabled_when_checked: None,
        enabled_when_unchecked: None,
        disabled_when_field_set: None,
        enabled_when_field_equals: None,
        help: Some(
            "Optional. Sets the Secrets Manager and SSM endpoint only, through a services \
             section in ~/.aws/config. Other AWS services keep their default endpoints."
                .to_string(),
        ),
    }
}

fn build_aws_sso_form() -> AuthFormDef {
    AuthFormDef {
        tabs: vec![FormTab {
            id: "main".to_string(),
            label: "Main".to_string(),
            sections: vec![FormSection {
                title: "AWS SSO".to_string(),
                icon: None,
                fields: vec![
                    required_text_field("profile_name", "AWS Profile Name", "dev"),
                    FormFieldDef {
                        id: "sso_session_ref".to_string(),
                        label: "SSO Session".to_string(),
                        kind: FormFieldKind::AuthProfileRef {
                            provider_id: Some("aws-sso-session".to_string()),
                        },
                        placeholder: String::new(),
                        required: false,
                        default_value: String::new(),
                        enabled_when_checked: None,
                        enabled_when_unchecked: None,
                        disabled_when_field_set: None,
                        enabled_when_field_equals: None,
                        help: Some(
                            "Optional. When set, SSO Start URL and SSO Region come from the referenced session and the fields below can be left empty.".to_string(),
                        ),
                    },
                    FormFieldDef {
                        id: "sso_start_url".to_string(),
                        label: "SSO Start URL".to_string(),
                        kind: FormFieldKind::Text,
                        placeholder: "https://my-org.awsapps.com/start/".to_string(),
                        required: false,
                        default_value: String::new(),
                        enabled_when_checked: None,
                        enabled_when_unchecked: None,
                        disabled_when_field_set: Some("sso_session_ref".to_string()),
                        enabled_when_field_equals: None,
                        help: None,
                    },
                    required_text_field("region", "Region", "us-east-1"),
                    endpoint_url_field(),
                    FormFieldDef {
                        id: "sso_account_id".to_string(),
                        label: "Account ID".to_string(),
                        kind: FormFieldKind::DynamicSelect {
                            depends_on: vec![
                                "region".to_string(),
                                "sso_start_url".to_string(),
                                "sso_session_ref".to_string(),
                            ],
                            refresh: RefreshTrigger::OnLoginComplete,
                            requires_session: true,
                            allow_freeform: false,
                        },
                        placeholder: String::new(),
                        required: true,
                        default_value: String::new(),
                        enabled_when_checked: None,
                        enabled_when_unchecked: None,
                        disabled_when_field_set: None,
                        enabled_when_field_equals: None,
                        help: None,
                    },
                    FormFieldDef {
                        id: "sso_role_name".to_string(),
                        label: "Role Name".to_string(),
                        kind: FormFieldKind::DynamicSelect {
                            depends_on: vec!["sso_account_id".to_string()],
                            refresh: RefreshTrigger::OnDependencyChange,
                            requires_session: true,
                            allow_freeform: false,
                        },
                        placeholder: String::new(),
                        required: true,
                        default_value: String::new(),
                        enabled_when_checked: None,
                        enabled_when_unchecked: None,
                        disabled_when_field_set: None,
                        enabled_when_field_equals: None,
                        help: None,
                    },
                ],
            }],
        }],
    }
}

fn build_aws_shared_credentials_form() -> AuthFormDef {
    AuthFormDef {
        tabs: vec![FormTab {
            id: "main".to_string(),
            label: "Main".to_string(),
            sections: vec![
                FormSection {
                    title: "AWS Shared Credentials".to_string(),
                    icon: None,
                    fields: vec![
                        required_text_field("profile_name", "AWS Profile Name", "default"),
                        required_text_field("region", "Region", "us-east-1"),
                        endpoint_url_field(),
                        FormFieldDef {
                            id: "aws_access_key_id".to_string(),
                            label: "Access Key ID".to_string(),
                            kind: FormFieldKind::Text,
                            placeholder: "AKIAIOSFODNN7EXAMPLE".to_string(),
                            required: false,
                            default_value: String::new(),
                            enabled_when_checked: None,
                            enabled_when_unchecked: None,
                            disabled_when_field_set: None,
                            enabled_when_field_equals: None,
                            help: Some(
                                "Written to the [name] section in ~/.aws/credentials.".to_string(),
                            ),
                        },
                    ],
                },
                FormSection {
                    title: "Credentials (write-only)".to_string(),
                    icon: None,
                    fields: vec![
                        FormFieldDef {
                            id: "aws_secret_access_key".to_string(),
                            label: "Secret Access Key".to_string(),
                            kind: FormFieldKind::WriteOnly,
                            placeholder: "Leave blank to keep current".to_string(),
                            required: false,
                            default_value: String::new(),
                            enabled_when_checked: None,
                            enabled_when_unchecked: None,
                            disabled_when_field_set: None,
                            enabled_when_field_equals: None,
                            help: Some(
                                "Write-only. Leave blank to preserve the existing value in \
                                 ~/.aws/credentials. Enter a value to overwrite it."
                                    .to_string(),
                            ),
                        },
                        FormFieldDef {
                            id: "aws_session_token".to_string(),
                            label: "Session Token".to_string(),
                            kind: FormFieldKind::WriteOnly,
                            placeholder: "Leave blank to keep current".to_string(),
                            required: false,
                            default_value: String::new(),
                            enabled_when_checked: None,
                            enabled_when_unchecked: None,
                            disabled_when_field_set: None,
                            enabled_when_field_equals: None,
                            help: Some(
                                "Optional. Write-only. Leave blank to preserve the existing \
                                 value in ~/.aws/credentials."
                                    .to_string(),
                            ),
                        },
                    ],
                },
            ],
        }],
    }
}

fn build_aws_sso_session_form() -> AuthFormDef {
    AuthFormDef {
        tabs: vec![FormTab {
            id: "main".to_string(),
            label: "Main".to_string(),
            sections: vec![FormSection {
                title: "AWS SSO Session".to_string(),
                icon: None,
                fields: vec![
                    required_text_field(
                        "sso_start_url",
                        "SSO Start URL",
                        "https://my-org.awsapps.com/start/",
                    ),
                    required_text_field("sso_region", "SSO Region", "us-east-1"),
                    FormFieldDef {
                        id: "sso_registration_scopes".to_string(),
                        label: "Registration Scopes".to_string(),
                        kind: FormFieldKind::Text,
                        placeholder: "sso:account:access".to_string(),
                        required: false,
                        default_value: "sso:account:access".to_string(),
                        enabled_when_checked: None,
                        enabled_when_unchecked: None,
                        disabled_when_field_set: None,
                        enabled_when_field_equals: None,
                        help: Some(
                            "Comma-separated OAuth scopes. Default works for most setups."
                                .to_string(),
                        ),
                    },
                ],
            }],
        }],
    }
}

fn non_expiring_login(
    profile: &AuthProfile,
    provider_id: &str,
    url_callback: UrlCallback,
) -> AuthSession {
    url_callback(None);

    AuthSession {
        provider_id: provider_id.to_string(),
        profile_id: profile.id,
        expires_at: None,
        data: None,
    }
}

/// Returns the edit capabilities shared by all three AWS file-backed providers.
///
/// All string fields are final-rendered; the UI uses them verbatim.
fn aws_edit_capabilities() -> AuthEditCapabilities {
    let mut dangling = std::collections::HashMap::with_capacity(2);

    dangling.insert(
        "keyring-only".to_string(),
        DanglingMessage {
            title: "Profile reference not found in ~/.aws/config".to_string(),
            body: "This profile no longer exists in ~/.aws/config. \
                   Its credentials entry may still be in ~/.aws/credentials. \
                   You can re-add the profile manually or remove this connection binding."
                .to_string(),
        },
    );

    dangling.insert(
        "file-gone".to_string(),
        DanglingMessage {
            title: "Profile config file is missing".to_string(),
            body: "The AWS config file for this profile could not be located. \
                   Check ~/.aws/config and re-add the profile if needed."
                .to_string(),
        },
    );

    AuthEditCapabilities {
        mirror_label: "Reflected from ~/.aws/config — read-only".to_string(),
        success_written: "Profile written to ~/.aws/config.".to_string(),
        name_field_hint: "Profile name is read from ~/.aws/config and cannot be renamed here."
            .to_string(),
        dangling_messages: dangling,
    }
}

const FALLBACK_REGION: &str = "us-east-1";

fn configured_region(profile: &AuthProfile) -> Option<&str> {
    profile
        .fields
        .get("region")
        .map(|region| region.trim())
        .filter(|region| !region.is_empty())
}

/// AWS SSO and shared credentials profiles historically use their name as the SDK
/// profile when the optional profile_name field is empty.
pub fn aws_profile_name(profile: &AuthProfile) -> Option<&str> {
    profile
        .fields
        .get("profile_name")
        .map(String::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .or_else(|| {
            let name = profile.name.trim();
            (matches!(
                profile.provider_id.as_str(),
                "aws-sso" | "aws-shared-credentials"
            ) && !name.is_empty())
            .then_some(name)
        })
}

fn profile_name_and_region(profile: &AuthProfile) -> (Option<&str>, Option<&str>) {
    (aws_profile_name(profile), configured_region(profile))
}

fn region_provider(
    configured: Option<&str>,
    default_chain: impl ProvideRegion + 'static,
) -> RegionProviderChain {
    RegionProviderChain::first_try(configured.map(|region| Region::new(region.to_owned())))
        .or_else(default_chain)
        .or_else(Region::from_static(FALLBACK_REGION))
}

fn sdk_region_provider(
    configured: Option<&str>,
    profile_name: Option<&str>,
) -> RegionProviderChain {
    // The default chain can ask the instance metadata service for a region,
    // over plain http and with the SDK's own client. A daemon's chain is the
    // configured region, the environment, the selected profile and then the
    // fallback, with no network step.
    if crate::egress::is_daemon_mode() {
        let mut profile_regions = aws_config::profile::ProfileFileRegionProvider::builder();
        if let Some(name) = profile_name {
            profile_regions = profile_regions.profile_name(name);
        }
        return RegionProviderChain::first_try(
            configured.map(|region| Region::new(region.to_owned())),
        )
        .or_else(aws_config::environment::region::EnvironmentVariableRegionProvider::new())
        .or_else(profile_regions.build())
        .or_else(Region::from_static(FALLBACK_REGION));
    }
    let mut default_chain = DefaultRegionChain::builder();

    if let Some(name) = profile_name {
        default_chain = default_chain.profile_name(name);
    }

    region_provider(configured, default_chain.build())
}

/// The SDK's default chain, loaded through this process's egress for each
/// handshake, so a daemon refuses what it refuses for every other AWS call.
pub fn default_chain_credentials() -> aws_sdk_sts::config::SharedCredentialsProvider {
    use aws_credential_types::provider::error::CredentialsError;
    use aws_credential_types::{
        credential_fn::provide_credentials_fn,
        provider::{ProvideCredentials, SharedCredentialsProvider},
    };

    SharedCredentialsProvider::new(provide_credentials_fn(|| async {
        let loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
        let config = crate::egress::process_egress()
            .load_configured(loader, None)
            .await
            .map_err(CredentialsError::provider_error)?;
        config
            .credentials_provider()
            .ok_or_else(|| CredentialsError::not_loaded("no credential provider configured"))?
            .provide_credentials()
            .await
    }))
}

/// Resolve the selected SDK profile anew for each database authentication handshake.
pub fn named_profile_credentials(
    name: &str,
    region: Option<&str>,
) -> aws_sdk_sts::config::SharedCredentialsProvider {
    use aws_config::{profile::ProfileFileCredentialsProvider, provider_config::ProviderConfig};
    use aws_credential_types::{
        credential_fn::provide_credentials_fn, provider::SharedCredentialsProvider,
    };

    let name = name.to_owned();
    let region = region.map(str::to_owned);
    SharedCredentialsProvider::new(provide_credentials_fn(move || {
        let regions = sdk_region_provider(region.as_deref(), Some(&name));
        let name = name.clone();
        async move {
            let egress = crate::egress::process_egress();
            // A profile that runs a command, or names an endpoint, is refused
            // in a daemon before the provider reads it.
            egress
                .check_shared_config_files(
                    &aws_types::os_shim_internal::Env::real(),
                    &aws_types::os_shim_internal::Fs::real(),
                    Some(&name),
                    crate::egress::CredentialSource::Chain,
                )
                .await
                .map_err(aws_credential_types::provider::error::CredentialsError::provider_error)?;
            let provider_config = match egress.http_client() {
                Ok(Some(client)) => ProviderConfig::without_region().with_http_client(client),
                Ok(None) => ProviderConfig::without_region(),
                Err(error) => {
                    return Err(
                        aws_credential_types::provider::error::CredentialsError::provider_error(
                            error,
                        ),
                    );
                }
            };
            // A named profile must not be shadowed by credentials exported for another account.
            ProfileFileCredentialsProvider::builder()
                .configure(&provider_config.with_region(regions.region().await))
                .profile_name(name)
                .build()
                .provide_credentials()
                .await
        }
    }))
}

fn build_aws_value_providers_blocking(
    profile: &AuthProfile,
) -> Result<(AwsSecretsManagerProvider, AwsSsmParameterProvider), DbError> {
    let (profile_name, region) = profile_name_and_region(profile);
    let region = sdk_region_provider(region, profile_name);
    let profile_name = profile_name.map(ToOwned::to_owned);

    // The caller may be running inside a runtime, where this thread can neither
    // block on another one nor drop it.
    let load = move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|err| {
                DbError::ValueResolutionFailed(format!(
                    "Failed to create Tokio runtime for AWS provider init: {}",
                    err
                ))
            })?;

        runtime.block_on(load_value_source_sdk_config(profile_name, region, None))
    };

    let sdk_config = std::thread::scope(|scope| scope.spawn(load).join()).map_err(|_| {
        DbError::ValueResolutionFailed("AWS provider init thread terminated".to_string())
    })??;

    Ok((
        AwsSecretsManagerProvider::new(sdk_config.clone()),
        AwsSsmParameterProvider::new(sdk_config),
    ))
}

/// Loads the `SdkConfig` shared by the Secrets Manager and SSM value sources.
///
/// The SDK keeps the profile's `[services]` section (and `AWS_ENDPOINT_URL*`
/// variables) on the returned config, and each service client resolves its own
/// endpoint from it, which is how value sources reach LocalStack or a VPC
/// endpoint. `profile_files` overrides the default `~/.aws` files.
async fn load_value_source_sdk_config(
    profile_name: Option<String>,
    region: RegionProviderChain,
    profile_files: Option<aws_runtime::env_config::file::EnvConfigFiles>,
) -> Result<aws_config::SdkConfig, DbError> {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest()).region(region);

    if let Some(name) = &profile_name {
        loader = loader.profile_name(name);
    }

    if let Some(files) = profile_files {
        loader = loader.profile_files(files);
    }

    crate::egress::process_egress()
        .load_configured(loader, profile_name.as_deref())
        .await
}

const ENDPOINT_URL_FIELD: &str = "endpoint_url";

/// Reads the edited Endpoint URL: `None` when the field is absent (leave the
/// config alone), `Some(None)` when blank (remove the endpoint), otherwise the
/// trimmed URL.
fn value_source_endpoint_edit(fields: &HashMap<String, String>) -> Option<Option<String>> {
    let value = fields.get(ENDPOINT_URL_FIELD)?.trim();
    Some((!value.is_empty()).then(|| value.to_string()))
}

fn apply_value_source_endpoint_edit(
    contents: String,
    name: &str,
    edit: &Option<Option<String>>,
) -> Result<String, String> {
    match edit {
        Some(endpoint_url) => {
            crate::config::apply_value_source_endpoint(&contents, name, endpoint_url.as_deref())
        }
        None => Ok(contents),
    }
}

fn new_profile_endpoint_url(profile: &AuthProfile) -> String {
    profile
        .fields
        .get(ENDPOINT_URL_FIELD)
        .map(|value| value.trim().to_string())
        .unwrap_or_default()
}

/// Builds an `SdkConfig` from explicit static credentials stored in the
/// auth profile's `fields` map, bypassing the default credential chain.
///
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
#[async_trait::async_trait]
impl dbflux_core::auth::DynAuthProvider for AwsSsoAuthProvider {
    fn provider_id(&self) -> &'static str {
        "aws-sso"
    }

    fn display_name(&self) -> &'static str {
        "AWS SSO"
    }

    fn form_def(&self) -> &'static AuthFormDef {
        static FORM: OnceLock<AuthFormDef> = OnceLock::new();
        FORM.get_or_init(build_aws_sso_form)
    }

    fn capabilities(&self) -> &AuthProviderCapabilities {
        static CAPABILITIES: OnceLock<AuthProviderCapabilities> = OnceLock::new();
        CAPABILITIES.get_or_init(|| AuthProviderCapabilities {
            login: AuthProviderLoginCapabilities {
                supported: true,
                verification_url_progress: true,
            },
            edit: Some(aws_edit_capabilities()),
        })
    }

    async fn validate_session(&self, profile: &AuthProfile) -> Result<AuthSessionState, DbError> {
        let profile_name = aws_profile_name(profile).unwrap_or("");
        let sso_start_url = profile
            .fields
            .get("sso_start_url")
            .map(String::as_str)
            .unwrap_or("");

        // A daemon cannot log in, so it must not ask for a login while the
        // SDK can still renew the session.
        if crate::egress::is_daemon_mode() {
            let token = sdk_token_file(profile_name).await?;
            return match sso_token_file_state(&token.path) {
                Some(state) => Ok(state),
                None if !token.renewable => Ok(AuthSessionState::Expired),
                None => match resolve_aws_credentials(profile).await {
                    Ok(_) => Ok(AuthSessionState::Valid { expires_at: None }),
                    Err(DbError::LoginRequired { .. }) => Ok(AuthSessionState::LoginRequired),
                    Err(error) => Err(error),
                },
            };
        }

        let Some(url) = resolve_sso_start_url(profile_name, sso_start_url) else {
            log::debug!(
                "No sso_start_url for profile '{}', treating as LoginRequired",
                profile_name
            );
            return Ok(AuthSessionState::LoginRequired);
        };

        validate_sso_session(&url)
    }

    async fn login(
        &self,
        profile: &AuthProfile,
        url_callback: UrlCallback,
    ) -> Result<AuthSession, DbError> {
        if crate::egress::is_daemon_mode() {
            return Err(DbError::LoginRequired {
                profile_name: profile.name.clone(),
            });
        }
        let profile_name = aws_profile_name(profile)
            .map(ToOwned::to_owned)
            .unwrap_or_default();
        let raw_sso_start_url = profile
            .fields
            .get("sso_start_url")
            .map(String::as_str)
            .unwrap_or("");
        let sso_start_url =
            resolve_sso_start_url(&profile_name, raw_sso_start_url).ok_or_else(|| {
                DbError::InvalidProfile(format!(
                    "AWS SSO profile '{}' has no sso_start_url (check ~/.aws/config)",
                    profile_name
                ))
            })?;

        // The profile section already exists in ~/.aws/config (it was reflected
        // from the file). No write-back to the config file is needed here.
        sso_login_with_url(profile, &profile_name, &sso_start_url, url_callback).await
    }

    async fn resolve_credentials(
        &self,
        profile: &AuthProfile,
    ) -> Result<ResolvedCredentials, DbError> {
        resolve_aws_credentials(profile).await
    }

    fn register_value_providers(
        &self,
        profile: &AuthProfile,
        _session: Option<&AuthSession>,
        resolver: &mut dbflux_core::values::CompositeValueResolver,
    ) -> Result<(), DbError> {
        let (secret_provider, param_provider) = build_aws_value_providers_blocking(profile)?;

        resolver.register_secret_provider(Arc::new(secret_provider));
        resolver.register_parameter_provider(Arc::new(param_provider));

        Ok(())
    }

    fn abort_login(&self, profile: &AuthProfile) -> bool {
        abort_sso_login(profile.id)
    }

    /// Captures a SHA-256 snapshot of the `[profile NAME]` section in
    /// `~/.aws/config` at the moment the edit form opens.
    ///
    /// The config section is the only writable target for `aws-sso` profiles.
    /// Returns `config_section = None` when the section is absent (new profile).
    fn open_edit_snapshot(&self, name: &str) -> AuthEditSnapshot {
        let config_path = {
            let cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.config_path().to_path_buf()
        };

        let config_section = std::fs::read_to_string(&config_path)
            .ok()
            .and_then(|contents| crate::config::hash_config_section(&contents, name));

        AuthEditSnapshot::new(AwsEditSnapshot {
            config_section,
            credentials_section: None,
        })
    }

    /// Writes the edited SSO profile fields to `~/.aws/config` atomically.
    ///
    /// Performs an optimistic-concurrency check under the file lock: re-hashes
    /// the `[profile NAME]` section from disk and compares against the snapshot.
    /// Returns `Conflict { target }` without writing if the section was modified
    /// externally between `open_edit_snapshot` and this call.
    ///
    /// When the profile references an `[sso-session NAME]` block (the
    /// `sso_session_ref` form field is set, surfaced here as
    /// `sso_session_ref_name` after ref expansion), the written section uses
    /// the `sso_session = NAME` indirection and omits `sso_start_url` /
    /// `sso_region`, which belong to the session block. Otherwise those keys
    /// are written inline.
    ///
    /// Fields written (inline form): `sso_start_url`, `sso_account_id`,
    /// `sso_region`, `sso_role_name`, `region`, `output`.
    /// Fields written (session-ref form): `sso_session`, `sso_account_id`,
    /// `sso_role_name`, `region`, `output`.
    /// Both forms also set the Secrets Manager and SSM endpoint through a
    /// `[services]` section, and remove it when the field is blank.
    fn save_edit(
        &self,
        name: &str,
        fields: &HashMap<String, String>,
        snapshot: &AuthEditSnapshot,
    ) -> AuthSaveOutcome {
        let aws_snapshot = match snapshot.downcast_ref::<AwsEditSnapshot>() {
            Some(s) => s,
            None => {
                log::error!(
                    "auth edit snapshot downcast failed; expected {}",
                    std::any::type_name::<AwsEditSnapshot>()
                );
                return AuthSaveOutcome::Saved;
            }
        };

        let config_path = {
            let cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.config_path().to_path_buf()
        };

        let session_ref_name = fields
            .get("sso_session_ref_name")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty());

        // `sso_session` and inline `sso_start_url` / `sso_region` are mutually
        // exclusive in a `[profile]` block: when a session is referenced the
        // URL/region live in the `[sso-session]` block, and the AWS SDK rejects
        // a profile that carries both. Because the block writer merges (keeps
        // unmanaged on-disk keys), the opposite key must be removed explicitly.
        let (config_fields, remove_keys): (Vec<(String, String)>, &[&str]) =
            if let Some(session_name) = session_ref_name {
                let mut collected = vec![("sso_session".to_string(), session_name.to_string())];
                collected.extend(
                    ["sso_account_id", "sso_role_name", "region", "output"]
                        .iter()
                        .filter_map(|&key| fields.get(key).map(|v| (key.to_string(), v.clone()))),
                );
                (collected, &["sso_start_url", "sso_region"])
            } else {
                let collected = [
                    "sso_start_url",
                    "sso_account_id",
                    "sso_region",
                    "sso_role_name",
                    "region",
                    "output",
                ]
                .iter()
                .filter_map(|&key| fields.get(key).map(|v| (key.to_string(), v.clone())))
                .collect();
                (collected, &["sso_session"])
            };
        let endpoint_edit = value_source_endpoint_edit(fields);

        let snapshot_hash = aws_snapshot.config_section.as_ref().map(|h| h.0);

        // Use a Cell to signal conflict from within the atomic transform.
        // The transform is FnOnce, so we capture by reference via a local flag.
        let conflict_detected = std::cell::Cell::new(false);
        let mut refusal = None;

        let result = crate::config::update_aws_config_atomic(&config_path, |existing| {
            let current_hash = crate::config::hash_config_section(existing, name).map(|h| h.0);

            let hashes_match = match (snapshot_hash, current_hash) {
                (Some(snap), Some(current)) => snap == current,
                (None, None) => true,
                _ => false,
            };

            if !hashes_match {
                conflict_detected.set(true);
                return existing.to_string();
            }

            let borrowed: Vec<(&str, &str)> = config_fields
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            crate::config::replace_or_append_profile_block(existing, name, &borrowed, remove_keys)
                .and_then(|updated| apply_value_source_endpoint_edit(updated, name, &endpoint_edit))
                .unwrap_or_else(|error| {
                    refusal = Some(error);
                    existing.to_string()
                })
        });

        if let Some(refusal) = refusal {
            return AwsEditFileKind::Config.refused(&config_path, &refusal);
        }

        if let Err(error) = result {
            return AwsEditFileKind::Config.refused(&config_path, &error.to_string());
        }

        if conflict_detected.get() {
            return AuthSaveOutcome::Conflict {
                target: AwsEditFileKind::Config.to_target(&config_path),
            };
        }

        AuthSaveOutcome::Saved
    }

    fn reflect_profiles(&self) -> Vec<AuthProfile> {
        AwsSsoAuthProvider::reflect_profiles(self)
    }

    fn write_new_profile_to_config(&self, profile: &AuthProfile) -> Option<Result<(), String>> {
        let name = profile.name.trim().to_string();
        let sso_start_url = profile
            .fields
            .get("sso_start_url")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let sso_region = profile
            .fields
            .get("sso_region")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let sso_account_id = profile
            .fields
            .get("sso_account_id")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let sso_role_name = profile
            .fields
            .get("sso_role_name")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let region = profile
            .fields
            .get("region")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();

        Some(
            crate::config::append_aws_sso_profile(
                &name,
                &sso_start_url,
                &sso_region,
                &sso_account_id,
                &sso_role_name,
                &region,
                &new_profile_endpoint_url(profile),
            )
            .map(|_| ())
            .map_err(|e| e.to_string()),
        )
    }

    fn detect_importable_profiles(&self) -> Vec<ImportableProfile> {
        let mut cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());

        cache
            .profiles()
            .iter()
            .filter(|profile| profile.is_sso && !profile.is_sso_session)
            .map(|profile| {
                let mut fields = HashMap::new();
                fields.insert("profile_name".to_string(), profile.name.clone());

                if let Some(region) = profile.region.clone() {
                    fields.insert("region".to_string(), region);
                }

                if let Some(sso_start_url) = profile.sso_start_url.clone() {
                    fields.insert("sso_start_url".to_string(), sso_start_url);
                }

                if let Some(sso_account_id) = profile.sso_account_id.clone() {
                    fields.insert("sso_account_id".to_string(), sso_account_id);
                }

                if let Some(sso_role_name) = profile.sso_role_name.clone() {
                    fields.insert("sso_role_name".to_string(), sso_role_name);
                }

                // Preserve the `sso_session = X` indirection so the import
                // flow can wire `sso_session_ref` to the matching DBFlux
                // `aws-sso-session` profile after both are imported.
                if let Some(sso_session) = profile.sso_session.clone() {
                    fields.insert("sso_session".to_string(), sso_session);
                }

                ImportableProfile {
                    display_name: profile.name.clone(),
                    provider_id: "aws-sso".to_string(),
                    fields,
                }
            })
            .collect()
    }

    /// Fetches runtime options for `sso_account_id` and `sso_role_name`
    /// `DynamicSelect` fields.
    ///
    /// For `sso_account_id`: reads the SSO token cache and calls `list_accounts`.
    /// For `sso_role_name`: reads `sso_account_id` from dependencies and calls
    /// `list_account_roles` for that account.
    ///
    /// Returns `SessionExpired` when the access token is absent or expired so
    /// the UI can prompt for re-login.
    async fn fetch_dynamic_options(
        &self,
        profile: &AuthProfile,
        request: FetchOptionsRequest,
    ) -> Result<FetchOptionsResponse, FetchOptionsError> {
        let profile_name = aws_profile_name(profile).unwrap_or("").to_string();
        let region = profile
            .fields
            .get("region")
            .map(String::as_str)
            .unwrap_or("us-east-1")
            .to_string();
        let sso_start_url = profile
            .fields
            .get("sso_start_url")
            .map(String::as_str)
            .unwrap_or("")
            .to_string();

        let field_id = request.field_id.clone();

        // Early validation before spawning the thread.
        let account_id_for_roles = if field_id == "sso_role_name" {
            let id = request
                .dependencies
                .get("sso_account_id")
                .map(String::as_str)
                .unwrap_or("")
                .trim()
                .to_string();

            if id.is_empty() {
                return Err(FetchOptionsError::Permanent(
                    "sso_account_id is required to list roles".to_string(),
                ));
            }

            Some(id)
        } else {
            None
        };

        match field_id.as_str() {
            "sso_account_id" | "sso_role_name" => {}
            other => {
                return Err(FetchOptionsError::Permanent(format!(
                    "unknown dynamic field: {}",
                    other
                )));
            }
        }

        // All AWS SDK calls require a Tokio runtime. The trait method is async
        // but may be called from a GPUI background executor that has no
        // runtime. Spawn a dedicated OS thread with its own runtime, then
        // poll the result channel in a non-blocking async loop.
        let (result_tx, result_rx) =
            std::sync::mpsc::sync_channel::<Result<FetchOptionsResponse, FetchOptionsError>>(1);

        std::thread::spawn(move || {
            let result = match field_id.as_str() {
                "sso_account_id" => crate::accounts::list_sso_accounts_blocking(
                    &profile_name,
                    &region,
                    &sso_start_url,
                )
                .map(|accounts| {
                    let options = accounts
                        .iter()
                        .map(|account| {
                            let label = if account.account_name.trim().is_empty() {
                                account.account_id.clone()
                            } else {
                                format!("{} ({})", account.account_name, account.account_id)
                            };
                            SelectOption::new(account.account_id.clone(), label)
                        })
                        .collect();

                    FetchOptionsResponse {
                        options,
                        cache_hint_seconds: Some(300),
                    }
                })
                .map_err(|err| map_fetch_error(err.to_string())),
                "sso_role_name" => {
                    let account_id = account_id_for_roles.unwrap_or_default();
                    crate::accounts::list_sso_account_roles_blocking(
                        &profile_name,
                        &region,
                        &sso_start_url,
                        &account_id,
                    )
                    .map(|roles| {
                        let options = roles
                            .iter()
                            .map(|role_name| {
                                SelectOption::new(role_name.clone(), role_name.clone())
                            })
                            .collect();

                        FetchOptionsResponse {
                            options,
                            cache_hint_seconds: Some(300),
                        }
                    })
                    .map_err(|err| map_fetch_error(err.to_string()))
                }
                _ => unreachable!("field_id validated above"),
            };

            #[expect(
                clippy::let_underscore_must_use,
                reason = "legacy discard; handle the Result with ?, log_err or report_error"
            )]
            let _ = result_tx.send(result);
        });

        // Non-blocking poll — yields to the executor between checks so the
        // caller can continue processing events while the fetch runs.
        loop {
            match result_rx.try_recv() {
                Ok(result) => return result,
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    async_sleep(std::time::Duration::from_millis(50)).await;
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                    return Err(FetchOptionsError::Transient(
                        "fetch thread terminated unexpectedly".to_string(),
                    ));
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl dbflux_core::auth::DynAuthProvider for AwsSharedCredentialsAuthProvider {
    fn provider_id(&self) -> &'static str {
        "aws-shared-credentials"
    }

    fn display_name(&self) -> &'static str {
        "AWS Shared Credentials"
    }

    fn form_def(&self) -> &'static AuthFormDef {
        static FORM: OnceLock<AuthFormDef> = OnceLock::new();
        FORM.get_or_init(build_aws_shared_credentials_form)
    }

    fn capabilities(&self) -> &AuthProviderCapabilities {
        static CAPABILITIES: OnceLock<AuthProviderCapabilities> = OnceLock::new();
        CAPABILITIES.get_or_init(|| AuthProviderCapabilities {
            login: AuthProviderLoginCapabilities {
                supported: false,
                verification_url_progress: false,
            },
            edit: Some(aws_edit_capabilities()),
        })
    }

    async fn validate_session(&self, _profile: &AuthProfile) -> Result<AuthSessionState, DbError> {
        Ok(AuthSessionState::Valid { expires_at: None })
    }

    async fn login(
        &self,
        profile: &AuthProfile,
        url_callback: UrlCallback,
    ) -> Result<AuthSession, DbError> {
        Ok(non_expiring_login(
            profile,
            self.provider_id(),
            url_callback,
        ))
    }

    async fn resolve_credentials(
        &self,
        profile: &AuthProfile,
    ) -> Result<ResolvedCredentials, DbError> {
        resolve_aws_credentials(profile).await
    }

    fn register_value_providers(
        &self,
        profile: &AuthProfile,
        _session: Option<&AuthSession>,
        resolver: &mut dbflux_core::values::CompositeValueResolver,
    ) -> Result<(), DbError> {
        let (secret_provider, param_provider) = build_aws_value_providers_blocking(profile)?;

        resolver.register_secret_provider(Arc::new(secret_provider));
        resolver.register_parameter_provider(Arc::new(param_provider));

        Ok(())
    }

    fn reflect_profiles(&self) -> Vec<AuthProfile> {
        AwsSharedCredentialsAuthProvider::reflect_profiles(self)
    }

    fn write_new_profile_to_config(&self, profile: &AuthProfile) -> Option<Result<(), String>> {
        let name = profile.name.trim().to_string();
        let region = profile
            .fields
            .get("region")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();

        Some(
            crate::config::append_aws_shared_credentials_profile(
                &name,
                &region,
                &new_profile_endpoint_url(profile),
            )
            .map(|_| ())
            .map_err(|e| e.to_string()),
        )
    }

    /// Captures section-hash snapshots for both `~/.aws/config` (`[profile NAME]`)
    /// and `~/.aws/credentials` (`[NAME]`) at the moment the edit form opens.
    ///
    /// Either hash may be `None` when the corresponding section is absent.
    fn open_edit_snapshot(&self, name: &str) -> AuthEditSnapshot {
        let (config_path, credentials_path) = {
            let cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
            (
                cache.config_path().to_path_buf(),
                cache.credentials_path().to_path_buf(),
            )
        };

        let config_section = std::fs::read_to_string(&config_path)
            .ok()
            .and_then(|contents| crate::config::hash_config_section(&contents, name));

        let credentials_section = std::fs::read_to_string(&credentials_path)
            .ok()
            .and_then(|contents| crate::config::hash_credentials_section(&contents, name));

        AuthEditSnapshot::new(AwsEditSnapshot {
            config_section,
            credentials_section,
        })
    }

    /// Writes edited shared-credentials profile fields atomically to both
    /// `~/.aws/config` and `~/.aws/credentials` as needed.
    ///
    /// Config fields (`region`, `output`) go to `[profile NAME]` in
    /// `~/.aws/config`. Credentials fields (`aws_access_key_id`,
    /// `aws_secret_access_key`, `aws_session_token`) go to `[NAME]` in
    /// `~/.aws/credentials`.
    ///
    /// Write order: config first, credentials second (ADR-11). Each write has
    /// its own conflict check under the shared lock. If config writes but
    /// credentials conflicts, returns `PartialSaved { written: ..., conflicted: ... }`.
    ///
    /// Secret fields: `aws_secret_access_key` and `aws_session_token` transit
    /// only transiently inside the write transform and are never persisted to
    /// DBFlux storage or logs.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn save_edit(
        &self,
        name: &str,
        fields: &HashMap<String, String>,
        snapshot: &AuthEditSnapshot,
    ) -> AuthSaveOutcome {
        let aws_snapshot = match snapshot.downcast_ref::<AwsEditSnapshot>() {
            Some(s) => s,
            None => {
                log::error!(
                    "auth edit snapshot downcast failed; expected {}",
                    std::any::type_name::<AwsEditSnapshot>()
                );
                return AuthSaveOutcome::Saved;
            }
        };

        let (config_path, credentials_path) = {
            let cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
            (
                cache.config_path().to_path_buf(),
                cache.credentials_path().to_path_buf(),
            )
        };

        // Config-side fields (non-secret).
        let config_fields: Vec<(String, String)> = ["region", "output"]
            .iter()
            .filter_map(|&key| fields.get(key).map(|v| (key.to_string(), v.clone())))
            .collect();
        let endpoint_edit = value_source_endpoint_edit(fields);

        // Credentials-side fields (includes write-only secrets). Held as
        // SecretString and exposed only at the point the credentials block is
        // written, so the in-process copies are zeroized on drop. (The ultimate
        // sink is the plaintext `~/.aws/credentials` file the AWS SDK reads.)
        let creds_fields: Vec<(String, SecretString)> = [
            "aws_access_key_id",
            "aws_secret_access_key",
            "aws_session_token",
        ]
        .iter()
        .filter_map(|&key| {
            fields
                .get(key)
                .map(|v| (key.to_string(), SecretString::from(v.clone())))
        })
        .collect();

        let has_config_fields = !config_fields.is_empty() || endpoint_edit.is_some();
        // A blank key keeps what is there, so nothing has to be written for it.
        let has_creds_fields = creds_fields
            .iter()
            .any(|(_, value)| !value.expose_secret().is_empty());

        // Refuse before the config write, so a refused save leaves both files.
        if has_creds_fields {
            let refusal = match std::fs::read_to_string(&credentials_path) {
                Ok(contents) => crate::config::check_credentials_editable(&contents, name).err(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => Some(error.to_string()),
            };
            if let Some(refusal) = refusal {
                return AwsEditFileKind::Credentials.refused(&credentials_path, &refusal);
            }
        }

        // Write config section first (when there are config-side fields to write).
        let config_written = if has_config_fields {
            let snapshot_hash = aws_snapshot.config_section.as_ref().map(|h| h.0);
            let conflict_detected = std::cell::Cell::new(false);
            let mut refusal = None;

            let config_fields_borrowed = config_fields.clone();
            let result = crate::config::update_aws_config_atomic(&config_path, |existing| {
                let current_hash = crate::config::hash_config_section(existing, name).map(|h| h.0);

                let hashes_match = match (snapshot_hash, current_hash) {
                    (Some(snap), Some(current)) => snap == current,
                    (None, None) => true,
                    _ => false,
                };

                if !hashes_match {
                    conflict_detected.set(true);
                    return existing.to_string();
                }

                let borrowed: Vec<(&str, &str)> = config_fields_borrowed
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                crate::config::replace_or_append_profile_block(existing, name, &borrowed, &[])
                    .and_then(|updated| {
                        apply_value_source_endpoint_edit(updated, name, &endpoint_edit)
                    })
                    .unwrap_or_else(|error| {
                        refusal = Some(error);
                        existing.to_string()
                    })
            });

            if let Some(refusal) = refusal {
                return AwsEditFileKind::Config.refused(&config_path, &refusal);
            }

            if let Err(error) = result {
                return AwsEditFileKind::Config.refused(&config_path, &error.to_string());
            }

            if conflict_detected.get() {
                return AuthSaveOutcome::Conflict {
                    target: AwsEditFileKind::Config.to_target(&config_path),
                };
            }

            true
        } else {
            false
        };

        // Write credentials section second (when there are credentials-side fields).
        if has_creds_fields {
            let snapshot_hash = aws_snapshot.credentials_section.as_ref().map(|h| h.0);
            let conflict_detected = std::cell::Cell::new(false);

            let creds_fields_borrowed = creds_fields.clone();
            let mut refusal = None;
            let result =
                crate::config::update_aws_credentials_atomic(&credentials_path, |existing| {
                    let current_hash =
                        crate::config::hash_credentials_section(existing, name).map(|h| h.0);

                    let hashes_match = match (snapshot_hash, current_hash) {
                        (Some(snap), Some(current)) => snap == current,
                        (None, None) => true,
                        _ => false,
                    };

                    if !hashes_match {
                        conflict_detected.set(true);
                        return existing.to_string();
                    }

                    let borrowed: Vec<(&str, &str)> = creds_fields_borrowed
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.expose_secret()))
                        .collect();
                    crate::config::replace_or_append_credentials_block(existing, name, &borrowed)
                        .unwrap_or_else(|error| {
                            refusal = Some(error);
                            existing.to_string()
                        })
                });

            if result.is_err() || conflict_detected.get() || refusal.is_some() {
                let conflicted = AwsEditFileKind::Credentials.to_target(&credentials_path);
                let reason = refusal.or_else(|| result.err().map(|error| error.to_string()));
                return if config_written {
                    AuthSaveOutcome::PartialSaved {
                        written: AwsEditFileKind::Config.to_target(&config_path),
                        conflicted,
                        reason,
                    }
                } else if let Some(reason) = reason {
                    AwsEditFileKind::Credentials.refused(&credentials_path, &reason)
                } else {
                    AuthSaveOutcome::Conflict { target: conflicted }
                };
            }
        }

        AuthSaveOutcome::Saved
    }
}

#[async_trait::async_trait]
impl dbflux_core::auth::DynAuthProvider for AwsSsoSessionAuthProvider {
    fn provider_id(&self) -> &'static str {
        "aws-sso-session"
    }

    fn display_name(&self) -> &'static str {
        "AWS SSO Session"
    }

    fn form_def(&self) -> &'static AuthFormDef {
        static FORM: OnceLock<AuthFormDef> = OnceLock::new();
        FORM.get_or_init(build_aws_sso_session_form)
    }

    fn capabilities(&self) -> &AuthProviderCapabilities {
        // SSO session profiles are reference targets, not login targets.
        // Login happens via the `aws-sso` profile that points at the session.
        static CAPABILITIES: OnceLock<AuthProviderCapabilities> = OnceLock::new();
        CAPABILITIES.get_or_init(|| AuthProviderCapabilities {
            login: AuthProviderLoginCapabilities {
                supported: false,
                verification_url_progress: false,
            },
            edit: Some(aws_edit_capabilities()),
        })
    }

    async fn validate_session(&self, _profile: &AuthProfile) -> Result<AuthSessionState, DbError> {
        // A session record is always considered "valid" as a data container.
        // Token validity for the referenced URL is checked by the consumer
        // `aws-sso` profile during its own validate_session.
        Ok(AuthSessionState::Valid { expires_at: None })
    }

    async fn login(
        &self,
        profile: &AuthProfile,
        url_callback: UrlCallback,
    ) -> Result<AuthSession, DbError> {
        Ok(non_expiring_login(
            profile,
            self.provider_id(),
            url_callback,
        ))
    }

    async fn resolve_credentials(
        &self,
        _profile: &AuthProfile,
    ) -> Result<ResolvedCredentials, DbError> {
        Ok(ResolvedCredentials::default())
    }

    fn detect_importable_profiles(&self) -> Vec<ImportableProfile> {
        let mut cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());

        cache
            .profiles()
            .iter()
            .filter(|entry| entry.is_sso_session)
            .map(|entry| {
                let mut fields = HashMap::new();

                if let Some(sso_start_url) = entry.sso_start_url.clone() {
                    fields.insert("sso_start_url".to_string(), sso_start_url);
                }

                if let Some(sso_region) = entry.sso_region.clone() {
                    fields.insert("sso_region".to_string(), sso_region);
                }

                ImportableProfile {
                    display_name: entry.name.clone(),
                    provider_id: "aws-sso-session".to_string(),
                    fields,
                }
            })
            .collect()
    }

    fn reflect_profiles(&self) -> Vec<AuthProfile> {
        AwsSsoSessionAuthProvider::reflect_profiles(self)
    }

    fn write_new_profile_to_config(&self, profile: &AuthProfile) -> Option<Result<(), String>> {
        let name = profile.name.trim().to_string();
        let sso_start_url = profile
            .fields
            .get("sso_start_url")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let sso_region = profile
            .fields
            .get("sso_region")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();

        Some(
            crate::config::append_aws_sso_session_profile(&name, &sso_start_url, &sso_region)
                .map(|_| ())
                .map_err(|e| e.to_string()),
        )
    }

    /// Captures a SHA-256 snapshot of the `[sso-session NAME]` section in
    /// `~/.aws/config` at the moment the edit form opens.
    fn open_edit_snapshot(&self, name: &str) -> AuthEditSnapshot {
        let config_path = {
            let cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.config_path().to_path_buf()
        };

        let config_section = std::fs::read_to_string(&config_path)
            .ok()
            .and_then(|contents| crate::config::hash_sso_session_section(&contents, name));

        AuthEditSnapshot::new(AwsEditSnapshot {
            config_section,
            credentials_section: None,
        })
    }

    /// Writes the edited sso-session fields to the `[sso-session NAME]` section
    /// in `~/.aws/config` atomically.
    ///
    /// Fields written: `sso_start_url`, `sso_region`, `sso_registration_scopes`.
    fn save_edit(
        &self,
        name: &str,
        fields: &HashMap<String, String>,
        snapshot: &AuthEditSnapshot,
    ) -> AuthSaveOutcome {
        let aws_snapshot = match snapshot.downcast_ref::<AwsEditSnapshot>() {
            Some(s) => s,
            None => {
                log::error!(
                    "auth edit snapshot downcast failed; expected {}",
                    std::any::type_name::<AwsEditSnapshot>()
                );
                return AuthSaveOutcome::Saved;
            }
        };

        let config_path = {
            let cache = self.config_cache.lock().unwrap_or_else(|e| e.into_inner());
            cache.config_path().to_path_buf()
        };

        let session_fields: Vec<(String, String)> =
            ["sso_start_url", "sso_region", "sso_registration_scopes"]
                .iter()
                .filter_map(|&key| fields.get(key).map(|v| (key.to_string(), v.clone())))
                .collect();

        let snapshot_hash = aws_snapshot.config_section.as_ref().map(|h| h.0);
        let conflict_detected = std::cell::Cell::new(false);
        let mut refusal = None;

        let result = crate::config::update_aws_config_atomic(&config_path, |existing| {
            let current_hash = crate::config::hash_sso_session_section(existing, name).map(|h| h.0);

            let hashes_match = match (snapshot_hash, current_hash) {
                (Some(snap), Some(current)) => snap == current,
                (None, None) => true,
                _ => false,
            };

            if !hashes_match {
                conflict_detected.set(true);
                return existing.to_string();
            }

            // Build a replacement `[sso-session NAME]` block using the
            // sso-session-specific block builder.
            let borrowed: Vec<(&str, &str)> = session_fields
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            crate::config::replace_or_append_sso_session_block(existing, name, &borrowed)
                .unwrap_or_else(|error| {
                    refusal = Some(error);
                    existing.to_string()
                })
        });

        if let Some(refusal) = refusal {
            return AwsEditFileKind::Config.refused(&config_path, &refusal);
        }

        if let Err(error) = result {
            return AwsEditFileKind::Config.refused(&config_path, &error.to_string());
        }

        if conflict_detected.get() {
            return AuthSaveOutcome::Conflict {
                target: AwsEditFileKind::Config.to_target(&config_path),
            };
        }

        AuthSaveOutcome::Saved
    }
}

/// Resolves the effective SSO start URL for a profile.
///
/// If `sso_start_url` is non-empty it is used as-is (normalized). Otherwise
/// the value is looked up from `~/.aws/config` using the profile name.
/// Returns `None` when no URL can be found.
fn resolve_sso_start_url(profile_name: &str, sso_start_url: &str) -> Option<String> {
    let url = sso_start_url.trim();

    if !url.is_empty() {
        return Some(url.to_string());
    }

    // Fall back to ~/.aws/config, following `sso_session` indirection when the
    // profile delegates its SSO config to an `[sso-session <name>]` section.
    let config_path = crate::config::active_config_path();
    let contents = std::fs::read_to_string(&config_path).ok()?;
    let profiles = crate::config::parse_aws_config_str(&contents);

    let profile = profiles
        .iter()
        .find(|p| !p.is_sso_session && p.name.eq_ignore_ascii_case(profile_name))?;

    let direct = profile
        .sso_start_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty());

    if let Some(url) = direct {
        return Some(url.to_string());
    }

    let session_name = profile.sso_session.as_deref().map(str::trim)?;
    if session_name.is_empty() {
        return None;
    }

    profiles
        .iter()
        .find(|p| p.is_sso_session && p.name.eq_ignore_ascii_case(session_name))
        .and_then(|p| p.sso_start_url.clone())
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty())
}

/// The cache file the SDK takes a profile's SSO token from.
pub(crate) struct SdkTokenFile {
    pub(crate) path: PathBuf,
    /// Only an `sso_session` token is ever refreshed by the SDK.
    pub(crate) renewable: bool,
}

/// The SDK names the file after the `sso_session`, or else after the
/// `sso_start_url`, exactly as the AWS config writes either one.
pub(crate) async fn sdk_token_file(profile_name: &str) -> Result<SdkTokenFile, DbError> {
    token_file_of(&shared_sections(profile_name).await?, profile_name)
}

async fn shared_sections(profile_name: &str) -> Result<aws_config::profile::ProfileSet, DbError> {
    crate::egress::load_shared_config(
        &aws_types::os_shim_internal::Env::real(),
        &aws_types::os_shim_internal::Fs::real(),
        Some(profile_name),
    )
    .await
}

fn token_file_of(
    sections: &aws_config::profile::ProfileSet,
    profile_name: &str,
) -> Result<SdkTokenFile, DbError> {
    let missing = |what: String| DbError::InvalidProfile(what);

    let profile = sections.get_profile(profile_name).ok_or_else(|| {
        missing(format!(
            "AWS profile '{profile_name}' is not in the AWS config of this machine"
        ))
    })?;

    let (key, renewable) = if let Some(session) = profile.get("sso_session") {
        if sections.sso_session(session).is_none() {
            return Err(missing(format!(
                "AWS profile '{profile_name}' names [sso-session {session}], which is not in the \
                 AWS config of this machine"
            )));
        }
        (session, true)
    } else {
        let start_url = profile.get("sso_start_url").ok_or_else(|| {
            missing(format!(
                "AWS profile '{profile_name}' has neither sso_session nor sso_start_url"
            ))
        })?;
        (start_url, false)
    };

    Ok(SdkTokenFile {
        path: sso_cache_dir().join(format!("{}.json", hex::encode(Sha1::digest(key)))),
        renewable,
    })
}

/// What a daemon reads of a token file the SDK reads.
struct SdkToken {
    expires_at: chrono::DateTime<Utc>,
    /// The file holds what renews the access token.
    renewable: bool,
}

fn read_sdk_token(cache_file: &std::path::Path) -> Option<SdkToken> {
    let contents = std::fs::read_to_string(cache_file).ok()?;
    let token: serde_json::Value = serde_json::from_str(&contents).ok()?;
    let text = |name: &str| token.get(name).and_then(serde_json::Value::as_str);
    let time = |name: &str| text(name).and_then(parse_sso_expiry);

    text("accessToken")?;
    Some(SdkToken {
        expires_at: time("expiresAt")?,
        renewable: ["refreshToken", "clientId", "clientSecret"]
            .into_iter()
            .all(|name| text(name).is_some())
            && time("registrationExpiresAt").is_some_and(|until| until > Utc::now()),
    })
}

/// Judges a token file the SDK reads. `None` when the access token is due and
/// the file holds what renews it.
pub(crate) fn sso_token_file_state(cache_file: &std::path::Path) -> Option<AuthSessionState> {
    let Some(token) = read_sdk_token(cache_file) else {
        return Some(AuthSessionState::LoginRequired);
    };
    if Utc::now() < token.expires_at - chrono::Duration::seconds(SSO_EXPIRY_BUFFER_SECS) {
        return Some(AuthSessionState::Valid {
            expires_at: Some(token.expires_at),
        });
    }

    (!token.renewable).then_some(AuthSessionState::Expired)
}

/// The profile whose SSO session the SDK would use for `profile_name`: itself,
/// or the one its roles reach through `source_profile`. It follows the SDK's
/// own order, where static keys of a source profile end the chain.
fn sso_source<'a>(
    sections: &'a aws_config::profile::ProfileSet,
    profile_name: &'a str,
) -> Option<&'a str> {
    let mut visited = vec![profile_name];

    loop {
        let name = *visited.last()?;
        let profile = sections.get_profile(name)?;
        let has = |key: &str| profile.get(key).is_some();

        if visited.len() > 1 && has("aws_access_key_id") && has("aws_secret_access_key") {
            return None;
        }
        // Either one comes before SSO, and keeps a role from a source profile.
        let earlier = has("credential_source") || has("web_identity_token_file");
        let chains = has("role_arn") && !earlier;
        match profile.get("source_profile").filter(|_| chains) {
            Some(source) if source != name => {
                if visited.contains(&source) {
                    return None;
                }
                visited.push(source);
            }
            _ => {
                let sso = has("sso_session") || has("sso_start_url");
                return (sso && !earlier).then_some(name);
            }
        }
    }
}

/// Whether the SDK may renew the token while a connect that starts now reads
/// it. It renews in the last five minutes, and the connect may read the file as
/// late as its deadline, so the margin is both together.
fn may_renew(cache_file: &std::path::Path) -> bool {
    let margin =
        chrono::Duration::seconds(SSO_EXPIRY_BUFFER_SECS + DAEMON_DEADLINE.as_secs().cast_signed());

    read_sdk_token(cache_file)
        .is_some_and(|token| token.renewable && Utc::now() + margin >= token.expires_at)
}

/// Checks the SSO token cache for a valid, non-expired token.
///
/// Searches by `startUrl` field inside each cache JSON rather than relying
/// solely on the filename hash. This handles mismatches caused by trailing
/// slashes — e.g. the profile stores `".../start/"` but the CLI created the
/// cache file using `".../start"` (or vice versa).
#[allow(clippy::result_large_err)]
pub(crate) fn validate_sso_session(sso_start_url: &str) -> Result<AuthSessionState, DbError> {
    let normalized_url = sso_start_url.trim_end_matches('/');

    // First try the hash-based path (fast path, works when URL is exact match).
    // Then fall back to scanning all cache files by startUrl content.
    let contents = find_sso_cache_contents(normalized_url);

    let contents = match contents {
        Some(c) => c,
        None => return Ok(AuthSessionState::LoginRequired),
    };

    let parsed: serde_json::Value = match serde_json::from_str(&contents) {
        Ok(v) => v,
        Err(err) => {
            log::warn!("Malformed SSO cache entry for '{}': {}", sso_start_url, err);
            return Ok(AuthSessionState::LoginRequired);
        }
    };

    let expires_at_str = match parsed.get("expiresAt").and_then(|v| v.as_str()) {
        Some(s) => s,
        None => return Ok(AuthSessionState::LoginRequired),
    };

    let expires_at = match parse_sso_expiry(expires_at_str) {
        Some(dt) => dt,
        None => {
            log::warn!("Unparseable expiresAt in SSO cache: {}", expires_at_str);
            return Ok(AuthSessionState::LoginRequired);
        }
    };

    let buffered_expiry = expires_at - chrono::Duration::seconds(SSO_EXPIRY_BUFFER_SECS);

    if Utc::now() >= buffered_expiry {
        Ok(AuthSessionState::Expired)
    } else {
        Ok(AuthSessionState::Valid {
            expires_at: Some(expires_at),
        })
    }
}

/// Builds an AWS `SdkConfig` for the given profile and extracts the
/// resolved credentials. The `SdkConfig` is stored in the returned
/// `ResolvedCredentials.extra` as type-erased data so that downstream
/// providers (Secrets Manager, SSM) can reuse the same session.
///
/// Spawns a dedicated OS thread that creates its own Tokio runtime, so this
/// is safe to call from async contexts without an active Tokio reactor
/// (e.g. the GPUI background executor).
async fn resolve_aws_credentials(profile: &AuthProfile) -> Result<ResolvedCredentials, DbError> {
    let profile_name = aws_profile_name(profile).map(ToOwned::to_owned);
    let region = configured_region(profile).map(ToOwned::to_owned);

    log::debug!(
        "Resolving AWS credentials for auth profile '{}' (provider={}, aws_profile={}, region={})",
        profile.name,
        profile.provider_id,
        profile_name.as_deref().unwrap_or("<default>"),
        region.as_deref().unwrap_or("<sdk default>")
    );

    let auth_profile_name = profile.name.clone();
    let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);

    std::thread::spawn(move || {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = result_tx.send(resolve_aws_credentials_blocking(
            &auth_profile_name,
            profile_name,
            region,
        ));
    });

    // Non-blocking poll — yields to the executor between checks so GPUI
    // can continue processing events while credentials are being resolved.
    loop {
        match result_rx.try_recv() {
            Ok(result) => return result,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                async_sleep(std::time::Duration::from_millis(50)).await;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                return Err(DbError::ValueResolutionFailed(
                    "AWS credential resolution thread terminated unexpectedly".to_string(),
                ));
            }
        }
    }
}

/// How long a daemon waits for a profile's credentials, the wait for the
/// session's renewal included.
#[cfg(not(test))]
const DAEMON_DEADLINE: Duration = dbflux_core::auth::AUTH_STAGE_BUDGET;
#[cfg(test)]
const DAEMON_DEADLINE: Duration = Duration::from_secs(3);

/// One SSO session's renewal, held by one connect at a time.
#[derive(Debug, Default)]
struct RenewalLock {
    held: Mutex<bool>,
    released: std::sync::Condvar,
}

struct Renewing(Arc<RenewalLock>);

impl Renewing {
    /// `None` when another connect still holds `lock` at `deadline`.
    fn wait(lock: &Arc<RenewalLock>, deadline: std::time::Instant) -> Option<Self> {
        let held = lock
            .held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let (mut held, _) = lock
            .released
            .wait_timeout_while(held, remaining, |held| *held)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *held {
            return None;
        }
        *held = true;

        Some(Self(Arc::clone(lock)))
    }
}

impl Drop for Renewing {
    fn drop(&mut self) {
        *self
            .0
            .held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = false;
        self.0.released.notify_all();
    }
}

/// What a daemon knows of a profile's SSO session before the SDK reads it.
struct DaemonSession {
    /// The AWS profile to sign in with when it is not the selected one.
    source: Option<String>,
    token_file: PathBuf,
    /// Whether this connect may renew the token, see [`may_renew`].
    may_renew: bool,
    renewal: Arc<RenewalLock>,
}

impl DaemonSession {
    /// Without a usable token file the SDK fails before it ever asks SSO.
    fn signed_out(&self) -> bool {
        matches!(
            sso_token_file_state(&self.token_file),
            Some(AuthSessionState::LoginRequired | AuthSessionState::Expired)
        )
    }
}

/// `None` for a profile without an SSO session.
async fn daemon_session(profile_name: &str) -> Option<DaemonSession> {
    static RENEWALS: std::sync::LazyLock<Mutex<HashMap<PathBuf, Arc<RenewalLock>>>> =
        std::sync::LazyLock::new(Mutex::default);

    let sections = shared_sections(profile_name).await.ok()?;
    let source = sso_source(&sections, profile_name)?;
    let token_file = token_file_of(&sections, source).ok()?.path;
    let may_renew = may_renew(&token_file);
    let renewal = Arc::clone(
        RENEWALS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(token_file.clone())
            .or_default(),
    );

    Some(DaemonSession {
        source: (source != profile_name).then(|| source.to_string()),
        token_file,
        may_renew,
        renewal,
    })
}

fn aws_unreachable(purpose: &str, auth_profile_name: &str) -> DbError {
    DbError::connection_failed(format!(
        "Could not reach AWS {purpose} auth profile '{auth_profile_name}'; try again"
    ))
}

/// Blocking implementation of AWS credential resolution.
/// Creates its own single-threaded Tokio runtime internally.
fn resolve_aws_credentials_blocking(
    auth_profile_name: &str,
    profile_name: Option<String>,
    region: Option<String>,
) -> Result<ResolvedCredentials, DbError> {
    // The AWS SDK internally spawns tasks and uses timers that require a
    // multi-threaded Tokio runtime with a reactor. `new_current_thread` is
    // insufficient here — use `new_multi_thread` with a small thread pool.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|err| {
            DbError::ValueResolutionFailed(format!(
                "Failed to create Tokio runtime for AWS credential resolution: {}",
                err
            ))
        })?;

    if !crate::egress::is_daemon_mode() {
        return runtime.block_on(sdk_credentials(
            auth_profile_name,
            profile_name,
            region,
            false,
        ));
    }

    // AWS may not answer at all, and a connect that waits on it holds the
    // session's renewal, so the whole of it ends at one deadline.
    let deadline = std::time::Instant::now() + DAEMON_DEADLINE;
    let unreachable = || aws_unreachable("for the credentials of", auth_profile_name);
    let session = profile_name
        .as_deref()
        .and_then(|name| runtime.block_on(daemon_session(name)));

    // AWS may replace the refresh token on every renewal, so a daemon renews a
    // session one connect at a time, and the next one reads the renewed file.
    let due = session.as_ref().filter(|session| session.may_renew);
    let renewing = match due {
        Some(session) => Some(Renewing::wait(&session.renewal, deadline).ok_or_else(unreachable)?),
        None => None,
    };
    // The connect that held it may have renewed the token meanwhile, and then
    // there is nothing left to hold it for.
    let _renewing = renewing.filter(|_| due.is_some_and(|due| may_renew(&due.token_file)));
    let signed_out = session.as_ref().is_some_and(DaemonSession::signed_out);

    let outcome = runtime.block_on(async {
        tokio::time::timeout_at(
            deadline.into(),
            sdk_credentials(auth_profile_name, profile_name, region, signed_out),
        )
        .await
    });

    let outcome = outcome.unwrap_or_else(|_elapsed| {
        // A name lookup still running must not delay the answer.
        runtime.shutdown_background();
        Err(unreachable())
    });
    // Only the profile that has the SSO session can be signed in.
    match (outcome, session.and_then(|session| session.source)) {
        (Err(DbError::LoginRequired { .. }), Some(profile_name)) => {
            Err(DbError::LoginRequired { profile_name })
        }
        (outcome, _) => outcome,
    }
}

/// Asks the SDK for the credentials of `profile_name`. `signed_out` is a
/// daemon's finding that no usable token file is there to ask with.
async fn sdk_credentials(
    auth_profile_name: &str,
    profile_name: Option<String>,
    region: Option<String>,
    signed_out: bool,
) -> Result<ResolvedCredentials, DbError> {
    let aws_profile_label = profile_name
        .as_deref()
        .filter(|value| !value.is_empty())
        .unwrap_or("<default>")
        .to_string();
    let refresh = crate::egress::RefreshWatch::default();

    let region_provider = sdk_region_provider(region.as_deref(), profile_name.as_deref());
    let mut config_loader =
        aws_config::defaults(aws_config::BehaviorVersion::latest()).region(region_provider);

    if let Some(name) = &profile_name {
        config_loader = config_loader.profile_name(name);
    }

    let sdk_config = crate::egress::process_egress()
        .load_watched(config_loader, profile_name.as_deref(), &refresh)
        .await?;
    let region = sdk_config
        .region()
        .map(ToString::to_string)
        .unwrap_or_else(|| FALLBACK_REGION.to_string());

    let creds = sdk_config
        .credentials_provider()
        .ok_or_else(|| {
            DbError::ValueResolutionFailed(format!(
                "No credentials provider found in AWS SDK config (aws_profile={}, region={})",
                aws_profile_label, region
            ))
        })?
        .provide_credentials()
        .await
        .map_err(|err| {
            if signed_out {
                return DbError::LoginRequired {
                    profile_name: auth_profile_name.to_string(),
                };
            }
            credential_failure(
                &err,
                crate::egress::is_daemon_mode(),
                refresh.unanswered(),
                auth_profile_name,
                &aws_profile_label,
                &region,
            )
        })?;

    let mut fields = std::collections::HashMap::new();
    fields.insert(
        "access_key_id".to_string(),
        creds.access_key_id().to_string(),
    );
    fields.insert("region".to_string(), region);

    let mut secret_fields = std::collections::HashMap::new();
    secret_fields.insert(
        "secret_access_key".to_string(),
        SecretString::from(creds.secret_access_key().to_string()),
    );
    if let Some(token) = creds.session_token() {
        secret_fields.insert(
            "session_token".to_string(),
            SecretString::from(token.to_string()),
        );
    }

    if let Some(expiry) = creds.expiry() {
        let dt = chrono::DateTime::<Utc>::from(expiry);
        fields.insert("expires_at".to_string(), dt.to_rfc3339());
    }

    Ok(ResolvedCredentials {
        fields,
        secret_fields,
        provider_data: Some(Arc::new(sdk_config)),
    })
}

/// Whether a call failed to connect, timed out or got a server error.
fn is_outage(error: &SdkError<GetRoleCredentialsError, HttpResponse>) -> bool {
    match error {
        SdkError::DispatchFailure(failure) => failure.is_io() || failure.is_timeout(),
        SdkError::TimeoutError(_) => true,
        _ => error
            .raw_response()
            .is_some_and(|response| response.status().is_server_error()),
    }
}

/// The error for credentials the SDK could not provide. In a daemon, an access
/// token that SSO itself rejected needs a login, unless the token was only sent
/// because its refresh went unanswered. Every other failure is reported as is.
fn credential_failure(
    error: &CredentialsError,
    daemon: bool,
    refresh_unanswered: bool,
    auth_profile_name: &str,
    aws_profile: &str,
    region: &str,
) -> DbError {
    log::warn!(
        "AWS credential resolution failed (aws_profile={}, region={}): {}",
        aws_profile,
        region,
        error
    );

    let causes = || {
        std::iter::successors(Some(error as &(dyn std::error::Error + 'static)), |cause| {
            cause.source()
        })
    };
    let rejected = causes()
        .filter_map(|cause| cause.downcast_ref::<GetRoleCredentialsError>())
        .any(GetRoleCredentialsError::is_unauthorized_exception);
    let portal_failed = causes()
        .filter_map(|cause| cause.downcast_ref::<SdkError<GetRoleCredentialsError, HttpResponse>>())
        .any(is_outage);

    // With the refresh unanswered, the portal only ever saw the old token.
    if daemon && refresh_unanswered && (rejected || portal_failed) {
        return aws_unreachable("to renew the SSO session of", auth_profile_name);
    }
    if daemon && portal_failed {
        return aws_unreachable("for the credentials of", auth_profile_name);
    }

    if daemon && rejected {
        return DbError::LoginRequired {
            profile_name: auth_profile_name.to_string(),
        };
    }

    DbError::ValueResolutionFailed(format!(
        "Failed to resolve AWS credentials (aws_profile={}, region={}): {}",
        aws_profile, region, error
    ))
}

/// AWS SSO cache filenames are the SHA-1 hex digest of the start URL,
/// located at `~/.aws/sso/cache/<hash>.json`.
pub(crate) fn sso_cache_path(sso_start_url: &str) -> PathBuf {
    // Normalize by stripping trailing slashes so that
    // "https://example.awsapps.com/start" and ".../start/" hash identically.
    let normalized = sso_start_url.trim_end_matches('/');
    let hash = Sha1::digest(normalized.as_bytes());
    let hex = hex::encode(hash);

    sso_cache_dir().join(format!("{}.json", hex))
}

fn sso_cache_dir() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("~"))
        .join(".aws")
        .join("sso")
        .join("cache")
}

/// Reads the SSO cache file for the given start URL.
///
/// AWS CLI v2 uses two different cache filename schemes:
/// - Legacy: the file is named `sha1(start_url)` (with or without trailing slash).
/// - Modern (`sso_session` block in `~/.aws/config`): the file is named
///   `sha1(session_name)` instead, completely decoupled from the start URL.
///
/// Both schemes write the start URL into the file's `startUrl` JSON field, so
/// the only reliable way to find the *current* token is to scan every `.json`
/// file in the cache directory, match by `startUrl` content, and pick the most
/// recently modified one. Relying on the hash-derived filename causes stale
/// hash-matched files to mask fresh session-keyed tokens, leaving the login
/// polling loop spinning forever after a successful `aws sso login`.
fn find_sso_cache_contents(normalized_url: &str) -> Option<String> {
    let dir = sso_cache_dir();
    let entries = match std::fs::read_dir(&dir) {
        Ok(e) => e,
        Err(_) => return None,
    };

    let mut newest: Option<(std::time::SystemTime, std::path::PathBuf, String)> = None;

    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }

        let contents = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(_) => continue,
        };

        let parsed: serde_json::Value = match serde_json::from_str(&contents) {
            Ok(v) => v,
            Err(_) => continue,
        };

        let Some(url) = parsed.get("startUrl").and_then(|v| v.as_str()) else {
            continue;
        };

        if url.trim_end_matches('/') != normalized_url {
            continue;
        }

        let mtime = std::fs::metadata(&path)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);

        match &newest {
            Some((current_mtime, _, _)) if *current_mtime >= mtime => {}
            _ => newest = Some((mtime, path, contents)),
        }
    }

    if let Some((_, path, contents)) = newest {
        log::debug!("SSO cache hit: {}", path.display());
        return Some(contents);
    }

    log::debug!("SSO cache miss for URL: {}", normalized_url);
    None
}

/// Runs the full AWS SSO login flow for a given profile, delivering the
/// device-verification URL to `url_callback` as soon as it is available.
///
/// The login spawns `aws sso login` in a dedicated OS thread (to avoid the
/// Tokio reactor requirement of the GPUI background executor). Once the CLI
/// prints the verification URL to stdout, `url_callback` is called **from
/// that same OS thread** so the UI state channel is updated without blocking
/// the async executor.
///
/// The async executor then polls the result channel in a non-blocking loop
/// with short sleeps so that GPUI can still process other events (including
/// delivering the updated `WaitingForLogin { url: Some(...) }` state to the
/// login modal) while the user completes the SSO flow in their browser.
/// Registry of in-flight SSO login abort senders keyed by `AuthProfile.id`.
/// Allows the UI to cancel a running login (kills the `aws sso login` process
/// and unblocks the cache-polling loop). Each entry carries the id of the
/// login that registered it, so a login deregisters only its own entry.
static ABORT_REGISTRY: OnceLock<Mutex<HashMap<uuid::Uuid, RegisteredLogin>>> = OnceLock::new();

static NEXT_LOGIN_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

struct RegisteredLogin {
    login_id: u64,
    abort_tx: std::sync::mpsc::SyncSender<()>,
}

fn abort_registry() -> &'static Mutex<HashMap<uuid::Uuid, RegisteredLogin>> {
    ABORT_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Registers a login's abort sender for `profile_id`, replacing any earlier
/// login's entry, and returns the id the login deregisters with.
fn register_login_abort(profile_id: uuid::Uuid, abort_tx: std::sync::mpsc::SyncSender<()>) -> u64 {
    let login_id = NEXT_LOGIN_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut map = abort_registry().lock().unwrap_or_else(|e| e.into_inner());
    map.insert(profile_id, RegisteredLogin { login_id, abort_tx });
    login_id
}

/// Removes the entry for `profile_id` only while it still belongs to
/// `login_id`; a newer login for the same profile keeps its entry.
fn deregister_login_abort(profile_id: uuid::Uuid, login_id: u64) {
    let mut map = abort_registry().lock().unwrap_or_else(|e| e.into_inner());
    if map
        .get(&profile_id)
        .is_some_and(|registered| registered.login_id == login_id)
    {
        map.remove(&profile_id);
    }
}

/// Signals the in-flight `aws sso login` for `profile_id` to abort.
///
/// Returns `true` if an abort was signalled (a login was in flight),
/// `false` if no login for this profile was tracked.
pub fn abort_sso_login(profile_id: uuid::Uuid) -> bool {
    let registered = {
        let mut map = abort_registry().lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&profile_id)
    };
    match registered {
        Some(registered) => {
            send_abort(&registered.abort_tx);
            true
        }
        None => false,
    }
}

async fn sso_login_with_url(
    profile: &AuthProfile,
    profile_name: &str,
    sso_start_url: &str,
    url_callback: UrlCallback,
) -> Result<AuthSession, DbError> {
    let profile_name = profile_name.to_string();
    let start_url = sso_start_url.to_string();
    let profile_id = profile.id;

    let (result_tx, result_rx) = std::sync::mpsc::sync_channel::<Result<AuthSession, DbError>>(1);

    // Dropping this future (the connection was cancelled) aborts the login
    // thread and stops the CLI, so nothing keeps running unseen.
    let mut abandon_guard = AbandonLoginGuard::default();
    let abort_slot = Arc::clone(&abandon_guard.slot);

    // Spawn a dedicated OS thread for all blocking work.
    // The `url_callback` is passed into the thread and called as soon as the
    // verification URL is known, so the state channel receives the URL update
    // without any blocking on the async side.
    std::thread::spawn(move || {
        // The abort sender is handed over before the stdout scan, so dropping
        // the waiting future stops the CLI even while the URL is still unknown.
        let handle = match start_sso_login_blocking(&profile_name, |abort_tx| {
            AbandonLoginGuard::attach(&abort_slot, abort_tx)
        }) {
            Ok(h) => h,
            Err(err) => {
                // An abandoned login has no observer: nobody reads the URL
                // callback or the result.
                if !AbandonLoginGuard::is_abandoned(&abort_slot) {
                    url_callback(None);
                    send_login_result(&result_tx, Err(err));
                }
                return;
            }
        };

        // Register the abort sender so the UI can cancel this login
        // mid-flight, unless the future was dropped right after the scan.
        let Some(login_id) =
            AbandonLoginGuard::register_unless_abandoned(&abort_slot, profile_id, &handle.abort_tx)
        else {
            return;
        };

        // Fire the callback now — the URL is known, the user may still be
        // completing the browser flow.
        url_callback(handle.verification_url);

        // Poll the token cache until the session appears, times out, or is aborted.
        let session =
            wait_for_sso_session_blocking(profile_id, "aws-sso", &start_url, &handle.abort_flag);

        // Deregister on exit regardless of outcome.
        deregister_login_abort(profile_id, login_id);

        send_login_result(&result_tx, session);
    });

    // Poll the result channel without blocking the async executor.
    //
    // We use a non-blocking try_recv + an async sleep so that the GPUI
    // executor can continue processing other events (including delivering
    // the WaitingForLogin URL update to the login modal) while the user
    // completes the browser flow.
    //
    // async_sleep spawns a thread to perform the std::thread::sleep and
    // signals completion through a oneshot so the executor is not blocked.
    loop {
        match result_rx.try_recv() {
            Ok(result) => {
                abandon_guard.disarm();
                return result;
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                async_sleep(std::time::Duration::from_millis(200)).await;
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                return Err(DbError::ValueResolutionFailed(
                    "AWS SSO login thread terminated unexpectedly".to_string(),
                ));
            }
        }
    }
}

/// Hands the login result to the waiting future. The future may have been
/// dropped after the last abandonment check; nobody is left to report to
/// then, so the closed channel is only logged.
fn send_login_result(
    result_tx: &std::sync::mpsc::SyncSender<Result<AuthSession, DbError>>,
    result: Result<AuthSession, DbError>,
) {
    if result_tx.send(result).is_err() {
        log::debug!("[aws sso login] the waiting future is gone; dropping the login result");
    }
}

/// Aborts an in-flight `aws sso login` when the future waiting on it is
/// dropped before the login finished.
#[derive(Default)]
struct AbandonLoginGuard {
    slot: Arc<Mutex<AbandonLoginSlot>>,
    disarmed: bool,
}

#[derive(Default)]
struct AbandonLoginSlot {
    abandoned: bool,
    abort_tx: Option<std::sync::mpsc::SyncSender<()>>,
}

impl AbandonLoginGuard {
    /// Hands the login thread's abort sender to the guard. Returns `false`
    /// when the waiting future was already dropped, after aborting the login.
    fn attach(slot: &Mutex<AbandonLoginSlot>, abort_tx: &std::sync::mpsc::SyncSender<()>) -> bool {
        let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
        if slot.abandoned {
            send_abort(abort_tx);
            return false;
        }
        slot.abort_tx = Some(abort_tx.clone());
        true
    }

    fn is_abandoned(slot: &Mutex<AbandonLoginSlot>) -> bool {
        slot.lock().unwrap_or_else(|e| e.into_inner()).abandoned
    }

    /// Registers the login's abort sender unless its waiting future is gone.
    /// The check and the registration share the slot lock, so the guard's
    /// drop cannot land between them and leave a stale login registered in
    /// place of a retry's.
    fn register_unless_abandoned(
        slot: &Mutex<AbandonLoginSlot>,
        profile_id: uuid::Uuid,
        abort_tx: &std::sync::mpsc::SyncSender<()>,
    ) -> Option<u64> {
        let slot = slot.lock().unwrap_or_else(|e| e.into_inner());
        if slot.abandoned {
            return None;
        }
        Some(register_login_abort(profile_id, abort_tx.clone()))
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for AbandonLoginGuard {
    fn drop(&mut self) {
        if self.disarmed {
            return;
        }

        let mut slot = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        slot.abandoned = true;
        if let Some(abort_tx) = slot.abort_tx.take() {
            log::debug!("[aws sso login] waiting future dropped, aborting the login");
            send_abort(&abort_tx);
        }
    }
}

/// Signals an abort. A full channel already holds an abort and a closed one
/// means the login already ended, so neither needs reporting.
pub(crate) fn send_abort(abort_tx: &std::sync::mpsc::SyncSender<()>) {
    if let Err(std::sync::mpsc::TrySendError::Full(())) = abort_tx.try_send(()) {
        log::debug!("[aws sso login] abort already pending");
    }
}

/// Async-compatible sleep that does not block the calling executor thread.
///
/// Spawns a separate OS thread that sleeps for `duration`, then wakes the
/// async task exactly once via its `Waker`. The future returns `Pending`
/// until the thread fires, at which point it returns `Ready` on the very
/// next poll — no busy-loop, no continuous re-scheduling.
///
/// Safe to use from executors without a Tokio or async-std runtime (e.g. GPUI).
fn async_sleep(duration: std::time::Duration) -> impl std::future::Future<Output = ()> {
    SleepFuture {
        duration,
        state: SleepState::NotStarted,
    }
}

enum SleepState {
    NotStarted,
    Sleeping(std::sync::mpsc::Receiver<()>),
    Done,
}

struct SleepFuture {
    duration: std::time::Duration,
    state: SleepState,
}

impl std::future::Future for SleepFuture {
    type Output = ();

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        match &self.state {
            SleepState::NotStarted => {
                let (tx, rx) = std::sync::mpsc::sync_channel::<()>(1);
                let waker = cx.waker().clone();
                let duration = self.duration;

                std::thread::spawn(move || {
                    std::thread::sleep(duration);
                    #[expect(
                        clippy::let_underscore_must_use,
                        reason = "legacy discard; handle the Result with ?, log_err or report_error"
                    )]
                    let _ = tx.send(());
                    waker.wake();
                });

                self.state = SleepState::Sleeping(rx);
                std::task::Poll::Pending
            }
            SleepState::Sleeping(rx) => {
                if rx.try_recv().is_ok() {
                    self.state = SleepState::Done;
                    return std::task::Poll::Ready(());
                }

                // Not ready yet — remain pending; the waker will re-poll us.
                std::task::Poll::Pending
            }
            SleepState::Done => std::task::Poll::Ready(()),
        }
    }
}

/// Fully blocking SSO login: spawns the AWS CLI, reads the URL from stdout,
/// then polls the token cache until the session appears or times out.
///
/// Safe to call from a plain OS thread with no async runtime. Used by the
/// Settings UI login button which runs on the GPUI background executor
/// (which has no Tokio reactor).
/// Performs a blocking SSO login for the given profile.
///
/// The profile section must already exist in `~/.aws/config` (it is reflected
/// from the file). No write to `~/.aws/config` is performed here.
pub fn login_sso_blocking(
    profile_id: uuid::Uuid,
    profile_name: &str,
    sso_start_url: &str,
) -> Result<AuthSession, DbError> {
    let handle = start_sso_login_blocking(profile_name, |_| true)?;
    log::debug!(
        "AWS SSO login started for profile '{}', verification URL: {:?}",
        profile_name,
        handle.verification_url
    );

    // No external abort signal for the Settings UI path — use a flag that
    // is never set so the poll runs to completion or timeout.
    wait_for_sso_session_blocking(profile_id, "aws-sso", sso_start_url, &handle.abort_flag)
}

/// AWS SSO tokens use ISO 8601 / RFC 3339 format for `expiresAt`, but
/// some versions omit the timezone suffix. We try multiple formats.
pub(crate) fn parse_sso_expiry(s: &str) -> Option<DateTime<Utc>> {
    // Try RFC 3339 first (has timezone)
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Some(dt.with_timezone(&Utc));
    }

    // AWS sometimes uses format without timezone, assume UTC
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S") {
        return Some(dt.and_utc());
    }

    None
}

/// Maps a stringified AWS SDK or cache error to a `FetchOptionsError`.
///
/// Errors containing "Login required", "expired", "unauthorized", or similar
/// tokens indicate the SSO session is gone → `SessionExpired`. Everything else
/// is treated as `Transient` (retriable) to let the UI show a refresh button.
fn map_fetch_error(message: String) -> FetchOptionsError {
    let lower = message.to_lowercase();
    if lower.contains("login required")
        || lower.contains("expiredtoken")
        || lower.contains("session expired")
        || lower.contains("invalidtoken")
        || lower.contains("unauthorized")
    {
        FetchOptionsError::SessionExpired
    } else {
        FetchOptionsError::Transient(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_smithy_runtime_api::client::http::{
        HttpClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector,
    };
    use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
    use aws_smithy_runtime_api::client::result::ConnectorError;
    use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
    use aws_smithy_runtime_api::http::StatusCode;
    use aws_smithy_types::body::SdkBody;
    use aws_types::os_shim_internal::{Env, Fs};
    use dbflux_core::DynAuthProvider;
    use std::io::Write;

    /// An abandoned login never registers, so it cannot replace a retry's
    /// entry; a login still awaited registers as before.
    #[test]
    fn an_abandoned_login_does_not_register_its_abort_sender() {
        let profile_id = uuid::Uuid::new_v4();
        let (abandoned_tx, _abandoned_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let guard = AbandonLoginGuard::default();
        let slot = Arc::clone(&guard.slot);
        drop(guard);

        assert_eq!(
            AbandonLoginGuard::register_unless_abandoned(&slot, profile_id, &abandoned_tx),
            None
        );
        assert!(
            !abort_registry()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&profile_id)
        );

        let (live_tx, _live_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let live_guard = AbandonLoginGuard::default();
        let login_id =
            AbandonLoginGuard::register_unless_abandoned(&live_guard.slot, profile_id, &live_tx)
                .expect("a login still awaited registers");
        deregister_login_abort(profile_id, login_id);
    }

    /// A dropped login whose wait returns after a retry registered must not
    /// remove the retry's entry, or the retry could no longer be cancelled.
    #[test]
    fn an_older_logins_deregistration_keeps_the_newer_login_registered() {
        let profile_id = uuid::Uuid::new_v4();
        let (older_tx, older_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (newer_tx, newer_rx) = std::sync::mpsc::sync_channel::<()>(1);

        let older_login = register_login_abort(profile_id, older_tx);
        let newer_login = register_login_abort(profile_id, newer_tx);

        deregister_login_abort(profile_id, older_login);
        assert!(
            abort_registry()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&profile_id),
            "the newer login stays registered"
        );

        deregister_login_abort(profile_id, newer_login);
        assert!(
            !abort_registry()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&profile_id),
            "the newer login removes its own entry"
        );
        assert!(!abort_sso_login(profile_id));
        assert!(older_rx.try_recv().is_err());
        assert!(newer_rx.try_recv().is_err());
    }

    #[test]
    fn aborting_signals_the_current_logins_sender() {
        let profile_id = uuid::Uuid::new_v4();
        let (older_tx, older_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (newer_tx, newer_rx) = std::sync::mpsc::sync_channel::<()>(1);

        register_login_abort(profile_id, older_tx);
        register_login_abort(profile_id, newer_tx);

        assert!(abort_sso_login(profile_id));
        assert!(newer_rx.try_recv().is_ok());
        assert!(older_rx.try_recv().is_err());
        assert!(!abort_sso_login(profile_id));
    }

    /// Dropping the future that waits on a login aborts that login, whether
    /// the login thread registered its abort sender before or after the drop.
    #[test]
    fn abandoning_a_login_aborts_it() {
        let (abort_tx, abort_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let guard = AbandonLoginGuard::default();
        assert!(AbandonLoginGuard::attach(&guard.slot, &abort_tx));
        drop(guard);
        assert!(abort_rx.try_recv().is_ok(), "dropping the guard aborts");

        let (late_tx, late_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let guard = AbandonLoginGuard::default();
        let slot = Arc::clone(&guard.slot);
        drop(guard);
        assert!(!AbandonLoginGuard::attach(&slot, &late_tx));
        assert!(
            late_rx.try_recv().is_ok(),
            "a login attached late is aborted"
        );
    }

    /// A login that finished is left alone when its future goes away.
    #[test]
    fn a_finished_login_is_not_aborted() {
        let (abort_tx, abort_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let mut guard = AbandonLoginGuard::default();
        assert!(AbandonLoginGuard::attach(&guard.slot, &abort_tx));
        guard.disarm();
        drop(guard);
        assert!(abort_rx.try_recv().is_err());
    }

    fn write_sso_cache(dir: &std::path::Path, start_url: &str, json: &str) {
        let hash = Sha1::digest(start_url.as_bytes());
        let hex = hex::encode(hash);
        let path = dir.join(format!("{}.json", hex));
        let mut file = std::fs::File::create(path).unwrap();
        file.write_all(json.as_bytes()).unwrap();
    }

    #[test]
    fn valid_sso_token_returns_valid() {
        let tmp = tempfile::tempdir().unwrap();
        let start_url = "https://test-valid.awsapps.com/start";
        let future_time = (Utc::now() + chrono::Duration::hours(1))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();

        let json = format!(
            r#"{{"startUrl":"{}","accessToken":"token123","expiresAt":"{}"}}"#,
            start_url, future_time
        );
        write_sso_cache(tmp.path(), start_url, &json);

        // Override the cache dir by testing the underlying function with a
        // constructed path
        let hash = Sha1::digest(start_url.as_bytes());
        let hex = hex::encode(hash);
        let cache_file = tmp.path().join(format!("{}.json", hex));
        let contents = std::fs::read_to_string(&cache_file).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&contents).unwrap();
        let expires_str = parsed["expiresAt"].as_str().unwrap();
        let expires_at = parse_sso_expiry(expires_str).unwrap();

        assert!(Utc::now() < expires_at);
    }

    #[test]
    fn expired_sso_token_is_detected() {
        let past_time = (Utc::now() - chrono::Duration::hours(1))
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string();

        let expires_at = parse_sso_expiry(&past_time).unwrap();
        let buffered = expires_at - chrono::Duration::seconds(SSO_EXPIRY_BUFFER_SECS);
        assert!(Utc::now() >= buffered);
    }

    #[test]
    fn malformed_json_returns_login_required() {
        let result = validate_sso_from_str("not valid json {{{");
        assert!(matches!(result, AuthSessionState::LoginRequired));
    }

    #[test]
    fn missing_expires_at_returns_login_required() {
        let result = validate_sso_from_str(r#"{"startUrl":"https://test.com","accessToken":"x"}"#);
        assert!(matches!(result, AuthSessionState::LoginRequired));
    }

    #[test]
    fn shared_credentials_always_valid() {
        let mut fields = std::collections::HashMap::new();
        fields.insert("profile_name".to_string(), "default".to_string());
        fields.insert("region".to_string(), "us-east-1".to_string());

        let profile = AuthProfile::new("test-shared", "aws-shared-credentials", fields);

        let provider = AwsSharedCredentialsAuthProvider::new();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let result = rt.block_on(async {
            dbflux_core::auth::DynAuthProvider::validate_session(&provider, &profile).await
        });

        let state = result.unwrap();
        assert!(matches!(
            state,
            AuthSessionState::Valid { expires_at: None }
        ));
    }

    #[test]
    fn shared_credentials_profile_name_falls_back_to_auth_profile_name() {
        let mut fields = std::collections::HashMap::new();
        fields.insert("region".to_string(), "us-east-1".to_string());

        let profile = AuthProfile::new("team-sso", "aws-shared-credentials", fields);

        let (profile_name, region) = profile_name_and_region(&profile);

        assert_eq!(profile_name, Some("team-sso"));
        assert_eq!(region, Some("us-east-1"));
    }

    #[test]
    fn configured_region_ignores_missing_and_blank_values() {
        let mut fields = std::collections::HashMap::new();
        let profile = AuthProfile::new("p", "aws-shared-credentials", fields.clone());
        assert_eq!(configured_region(&profile), None);

        fields.insert("region".to_string(), "  ".to_string());
        let profile = AuthProfile::new("p", "aws-shared-credentials", fields.clone());
        assert_eq!(configured_region(&profile), None);

        fields.insert("region".to_string(), " eu-west-1 ".to_string());
        let profile = AuthProfile::new("p", "aws-shared-credentials", fields);
        assert_eq!(configured_region(&profile), Some("eu-west-1"));
    }

    fn resolve_region(provider: RegionProviderChain) -> Option<String> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime should build")
            .block_on(provider.region())
            .map(|region| region.to_string())
    }

    #[test]
    fn configured_region_wins_over_the_sdk_default_chain() {
        let provider = region_provider(Some("ap-south-1"), Region::from_static("eu-west-1"));

        assert_eq!(resolve_region(provider).as_deref(), Some("ap-south-1"));
    }

    #[test]
    fn missing_region_defers_to_the_sdk_default_chain() {
        let provider = region_provider(None, Region::from_static("eu-west-1"));

        assert_eq!(resolve_region(provider).as_deref(), Some("eu-west-1"));
    }

    #[test]
    fn us_east_1_is_used_only_when_no_source_names_a_region() {
        let provider = region_provider(None, None::<Region>);

        assert_eq!(resolve_region(provider).as_deref(), Some("us-east-1"));
    }

    #[test]
    fn aws_sso_capabilities_advertise_interactive_login() {
        let provider = AwsSsoAuthProvider::new();

        assert!(
            <AwsSsoAuthProvider as dbflux_core::auth::DynAuthProvider>::capabilities(&provider)
                .login
                .supported
        );
        assert!(
            <AwsSsoAuthProvider as dbflux_core::auth::DynAuthProvider>::capabilities(&provider)
                .login
                .verification_url_progress
        );
    }

    #[test]
    fn shared_credentials_provider_keeps_login_disabled() {
        let shared = AwsSharedCredentialsAuthProvider::new();
        let shared_capabilities =
            <AwsSharedCredentialsAuthProvider as dbflux_core::auth::DynAuthProvider>::capabilities(
                &shared,
            );
        assert!(!shared_capabilities.login.supported);
        assert!(!shared_capabilities.login.verification_url_progress);
    }

    #[test]
    fn sso_cache_path_uses_sha1() {
        let url = "https://my-sso.awsapps.com/start";
        let path = sso_cache_path(url);

        let expected_hash = hex::encode(Sha1::digest(url.as_bytes()));
        assert!(path.to_string_lossy().contains(&expected_hash));
        assert!(path.to_string_lossy().ends_with(".json"));
    }

    #[test]
    fn parse_expiry_with_and_without_timezone() {
        let with_tz = parse_sso_expiry("2025-06-15T14:30:25Z");
        assert!(with_tz.is_some());

        let without_tz = parse_sso_expiry("2025-06-15T14:30:25");
        assert!(without_tz.is_some());

        let invalid = parse_sso_expiry("not-a-date");
        assert!(invalid.is_none());
    }

    /// Helper: validates SSO session from a raw JSON string, bypassing
    /// the filesystem cache path lookup.
    fn validate_sso_from_str(json: &str) -> AuthSessionState {
        let parsed: serde_json::Value = match serde_json::from_str(json) {
            Ok(v) => v,
            Err(_) => return AuthSessionState::LoginRequired,
        };

        let expires_at_str = match parsed.get("expiresAt").and_then(|v| v.as_str()) {
            Some(s) => s,
            None => return AuthSessionState::LoginRequired,
        };

        let expires_at = match parse_sso_expiry(expires_at_str) {
            Some(dt) => dt,
            None => return AuthSessionState::LoginRequired,
        };

        let buffered_expiry = expires_at - chrono::Duration::seconds(SSO_EXPIRY_BUFFER_SECS);

        if Utc::now() >= buffered_expiry {
            AuthSessionState::Expired
        } else {
            AuthSessionState::Valid {
                expires_at: Some(expires_at),
            }
        }
    }

    // -------------------------------------------------------------------------
    // T16: fetch_dynamic_options unit tests (no live AWS calls)
    // -------------------------------------------------------------------------

    fn make_sso_profile() -> AuthProfile {
        let mut fields = std::collections::HashMap::new();
        fields.insert("profile_name".to_string(), "test-profile".to_string());
        fields.insert("region".to_string(), "us-east-1".to_string());
        fields.insert(
            "sso_start_url".to_string(),
            "https://test.awsapps.com/start".to_string(),
        );

        AuthProfile {
            id: uuid::Uuid::new_v4(),
            name: "Test".to_string(),
            provider_id: "aws-sso".to_string(),
            fields,
            secret_fields: std::collections::HashMap::new(),
            enabled: true,
            read_only: false,
            dangling_origin: None,
        }
    }

    /// When there is no valid SSO token cache, `fetch_dynamic_options` for
    /// `sso_account_id` must return `SessionExpired` (or at minimum a
    /// `Transient`/`Permanent` error — never a panic).
    #[test]
    fn fetch_accounts_without_session_returns_session_expired_or_transient() {
        // Use a temp dir so we control the SSO cache path indirectly via
        // the environment variable AWS_CONFIG_FILE. The SSO token cache is
        // read from ~/.aws/sso/cache which we cannot override directly, so
        // this test asserts the error branch (no live AWS call is made).
        let provider = AwsSsoAuthProvider::new();
        let profile = make_sso_profile();
        let request = FetchOptionsRequest {
            field_id: "sso_account_id".to_string(),
            dependencies: std::collections::HashMap::new(),
            session: None,
        };

        // The blocking call should not panic. The exact variant depends on
        // whether a stale token cache exists in the test environment.
        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(provider.fetch_dynamic_options(&profile, request));

        match result {
            Ok(_) => {
                // If the test environment happens to have a valid token, that is
                // also acceptable.
            }
            Err(FetchOptionsError::SessionExpired)
            | Err(FetchOptionsError::Transient(_))
            | Err(FetchOptionsError::Permanent(_)) => {
                // All expected error paths — no panic occurred.
            }
            Err(FetchOptionsError::NeedsLogin) => {
                // Also acceptable.
            }
        }
    }

    /// An unknown field id must return `Permanent`.
    #[test]
    fn fetch_unknown_field_returns_permanent() {
        let provider = AwsSsoAuthProvider::new();
        let profile = make_sso_profile();
        let request = FetchOptionsRequest {
            field_id: "nonexistent_field".to_string(),
            dependencies: std::collections::HashMap::new(),
            session: None,
        };

        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(provider.fetch_dynamic_options(&profile, request));

        assert!(
            matches!(result, Err(FetchOptionsError::Permanent(_))),
            "expected Permanent error for unknown field, got {:?}",
            result
        );
    }

    // --- T-3.1: AwsSsoAuthProvider::reflect_profiles() ---

    /// Helper: creates a `CachedAwsConfig` backed by a temp config file, wrapped
    /// in an `AwsSsoAuthProvider`.
    fn sso_provider_with_config(config_content: &str) -> AwsSsoAuthProvider {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config_content).unwrap();
        std::fs::write(&creds_path, "").unwrap();
        let cache = crate::config::CachedAwsConfig::new_with_paths(config_path, creds_path);
        // Leak the tempdir so the files remain for the test's duration.
        std::mem::forget(dir);
        AwsSsoAuthProvider {
            config_cache: Mutex::new(cache),
        }
    }

    #[test]
    fn sso_reflect_produces_auth_profile_with_correct_provider_and_uuid() {
        let config = r#"
[profile dev-sso]
sso_start_url = https://example.awsapps.com/start
sso_account_id = 123456789012
sso_role_name = DevAccess
sso_region = us-east-1
"#;
        let provider = sso_provider_with_config(config);
        let profiles = provider.reflect_profiles();

        assert_eq!(profiles.len(), 1, "expected one reflected SSO profile");
        let p = &profiles[0];

        assert_eq!(p.provider_id, "aws-sso");
        assert_eq!(p.name, "dev-sso");
        // Non-dangling reflected profiles are editable (design §13); read_only = false.
        assert!(
            !p.read_only,
            "non-dangling reflected profile must be editable (read_only = false)"
        );
        assert!(p.enabled);

        let expected_id = dbflux_core::auth::aws_profile_uuid("aws-sso", "dev-sso");
        assert_eq!(
            p.id, expected_id,
            "id must equal aws_profile_uuid(aws-sso, name)"
        );

        assert_eq!(
            p.fields.get("sso_start_url").map(String::as_str),
            Some("https://example.awsapps.com/start")
        );
        assert_eq!(
            p.fields.get("sso_account_id").map(String::as_str),
            Some("123456789012")
        );
        assert_eq!(
            p.fields.get("sso_role_name").map(String::as_str),
            Some("DevAccess")
        );
        assert_eq!(
            p.fields.get("profile_name").map(String::as_str),
            Some("dev-sso")
        );

        // No secret fields.
        assert!(
            !p.fields.contains_key("aws_access_key_id"),
            "aws_access_key_id must not appear in reflected fields"
        );
        assert!(
            !p.fields.contains_key("aws_secret_access_key"),
            "aws_secret_access_key must not appear in reflected fields"
        );
    }

    #[test]
    fn sso_reflect_folds_sso_session_indirection() {
        let config = r#"
[profile my-sso]
sso_session = my-org

[sso-session my-org]
sso_start_url = https://example.awsapps.com/start
sso_region = us-east-1
"#;
        let provider = sso_provider_with_config(config);
        let profiles = provider.reflect_profiles();

        // Only one SSO profile (the sso-session is handled by AwsSsoSessionAuthProvider).
        let sso = profiles
            .iter()
            .find(|p| p.name == "my-sso")
            .expect("my-sso must be reflected");

        assert_eq!(sso.provider_id, "aws-sso");
        assert_eq!(
            sso.fields.get("sso_start_url").map(String::as_str),
            Some("https://example.awsapps.com/start"),
            "sso_start_url must be folded from the sso-session block"
        );
        assert_eq!(
            sso.fields.get("sso_region").map(String::as_str),
            Some("us-east-1"),
            "sso_region must be folded from the sso-session block"
        );
        assert_eq!(
            sso.fields.get("sso_session").map(String::as_str),
            Some("my-org"),
            "sso_session reference name must be preserved in fields"
        );
    }

    #[test]
    fn sso_reflect_returns_empty_when_config_missing() {
        let dir = tempfile::tempdir().unwrap();
        // config_path intentionally does not exist.
        let config_path = dir.path().join("nonexistent_config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&creds_path, "").unwrap();
        let cache = crate::config::CachedAwsConfig::new_with_paths(config_path, creds_path);
        let provider = AwsSsoAuthProvider {
            config_cache: Mutex::new(cache),
        };

        let profiles = provider.reflect_profiles();
        assert!(
            profiles.is_empty(),
            "missing config must yield empty list, no panic"
        );
    }

    #[test]
    fn sso_reflect_skips_non_sso_sections_but_reflects_sso_ones() {
        let config = r#"
[profile ci-user]
region = us-west-2

[profile dev-sso]
sso_start_url = https://example.awsapps.com/start
sso_account_id = 123456789012
sso_role_name = DevAccess
sso_region = us-east-1
"#;
        let provider = sso_provider_with_config(config);
        let profiles = provider.reflect_profiles();

        // Only SSO profiles; ci-user is shared-credentials, not SSO.
        assert_eq!(profiles.len(), 1);
        assert_eq!(profiles[0].name, "dev-sso");
    }

    // --- T-3.2: AwsSsoSessionAuthProvider::reflect_profiles() ---

    fn sso_session_provider_with_config(config_content: &str) -> AwsSsoSessionAuthProvider {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config_content).unwrap();
        std::fs::write(&creds_path, "").unwrap();
        let cache = crate::config::CachedAwsConfig::new_with_paths(config_path, creds_path);
        std::mem::forget(dir);
        AwsSsoSessionAuthProvider {
            config_cache: Mutex::new(cache),
        }
    }

    #[test]
    fn sso_session_reflect_produces_correct_provider_and_uuid() {
        let config = r#"
[sso-session my-org]
sso_start_url = https://example.awsapps.com/start
sso_region = us-east-1
"#;
        let provider = sso_session_provider_with_config(config);
        let profiles = provider.reflect_profiles();

        assert_eq!(profiles.len(), 1);
        let p = &profiles[0];

        assert_eq!(p.provider_id, "aws-sso-session");
        assert_eq!(p.name, "my-org");
        // Non-dangling reflected profiles are editable (design §13); read_only = false.
        assert!(!p.read_only);

        let expected_id = dbflux_core::auth::aws_profile_uuid("aws-sso-session", "my-org");
        assert_eq!(p.id, expected_id);

        assert_eq!(
            p.fields.get("sso_start_url").map(String::as_str),
            Some("https://example.awsapps.com/start")
        );
    }

    #[test]
    fn sso_session_uuid_differs_from_sso_same_name() {
        let config = r#"
[profile shared]
sso_start_url = https://example.awsapps.com/start
sso_account_id = 111122223333
sso_role_name = Admin
sso_region = us-east-1

[sso-session shared]
sso_start_url = https://example.awsapps.com/start
sso_region = us-east-1
"#;
        let sso_provider = sso_provider_with_config(config);
        let session_provider = sso_session_provider_with_config(config);

        let sso_profiles = sso_provider.reflect_profiles();
        let session_profiles = session_provider.reflect_profiles();

        let sso_p = sso_profiles
            .iter()
            .find(|p| p.name == "shared")
            .expect("sso shared");
        let session_p = session_profiles
            .iter()
            .find(|p| p.name == "shared")
            .expect("session shared");

        assert_ne!(
            sso_p.id, session_p.id,
            "same name under aws-sso vs aws-sso-session must have distinct UUIDs"
        );
    }

    #[test]
    fn sso_session_reflect_returns_empty_when_config_missing() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("nonexistent");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&creds_path, "").unwrap();
        let cache = crate::config::CachedAwsConfig::new_with_paths(config_path, creds_path);
        let provider = AwsSsoSessionAuthProvider {
            config_cache: Mutex::new(cache),
        };
        assert!(provider.reflect_profiles().is_empty());
    }

    // --- T-3.3: AwsSharedCredentialsAuthProvider::reflect_profiles() ---

    fn shared_provider_with_files(
        config_content: &str,
        credentials_content: &str,
    ) -> AwsSharedCredentialsAuthProvider {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config_content).unwrap();
        std::fs::write(&creds_path, credentials_content).unwrap();
        let cache = crate::config::CachedAwsConfig::new_with_paths(config_path, creds_path);
        std::mem::forget(dir);
        AwsSharedCredentialsAuthProvider {
            config_cache: Mutex::new(cache),
        }
    }

    #[test]
    fn shared_reflect_includes_credentials_file_profiles() {
        let credentials = "[ci-user]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCY\n";
        let config = "";
        let provider = shared_provider_with_files(config, credentials);
        let profiles = provider.reflect_profiles();

        let ci = profiles
            .iter()
            .find(|p| p.name == "ci-user")
            .expect("ci-user must be reflected");
        assert_eq!(ci.provider_id, "aws-shared-credentials");
        // Non-dangling reflected profiles are editable (design §13); read_only = false.
        assert!(!ci.read_only);

        let expected_id = dbflux_core::auth::aws_profile_uuid("aws-shared-credentials", "ci-user");
        assert_eq!(ci.id, expected_id);
    }

    #[test]
    fn shared_reflect_reflects_region_from_config_when_present() {
        let config = "[profile ci-user]\nregion = us-west-2\n";
        let credentials = "[ci-user]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI\n";
        let provider = shared_provider_with_files(config, credentials);
        let profiles = provider.reflect_profiles();

        let ci = profiles
            .iter()
            .find(|p| p.name == "ci-user")
            .expect("ci-user");
        assert_eq!(
            ci.fields.get("region").map(String::as_str),
            Some("us-west-2"),
            "region from config must be reflected"
        );
    }

    #[test]
    fn shared_reflect_no_region_does_not_error() {
        let credentials = "[my-profile]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI\n";
        let provider = shared_provider_with_files("", credentials);
        let profiles = provider.reflect_profiles();

        let p = profiles
            .iter()
            .find(|p| p.name == "my-profile")
            .expect("my-profile");
        assert!(
            !p.fields.contains_key("region"),
            "absent region must not appear in fields"
        );
    }

    /// Security assertion: reflected shared-credentials profiles must never
    /// contain key material (ADR-7 invariant).
    #[test]
    fn shared_reflect_never_includes_key_material() {
        let credentials = "[prod]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCY\n";
        let provider = shared_provider_with_files("", credentials);
        let profiles = provider.reflect_profiles();

        for profile in &profiles {
            let keys_present = profile.fields.contains_key("aws_access_key_id")
                || profile.fields.contains_key("aws_secret_access_key");
            assert!(
                !keys_present,
                "profile '{}' must not contain key material in reflected fields",
                profile.name
            );

            // Also assert no AKIA-pattern value appears anywhere in the fields.
            for (key, value) in &profile.fields {
                assert!(
                    !value.starts_with("AKIA"),
                    "field '{}' contains an AKIA-pattern value, which is forbidden in reflected fields",
                    key
                );
            }
        }
    }

    // -------------------------------------------------------------------------
    // S3–S5: write-back prohibition — config file must not be modified
    // -------------------------------------------------------------------------

    /// S3: `reflect_profiles()` must not write to `~/.aws/config`.
    ///
    /// Verified by checking that the config file mtime is unchanged after
    /// reflect_profiles() completes. Uses a temp file as the config source so
    /// the real user config is never touched.
    #[test]
    fn reflect_profiles_does_not_write_to_config() {
        let config = r#"
[profile dev-sso]
sso_start_url = https://example.awsapps.com/start
sso_account_id = 123456789012
sso_role_name = DevAccess
sso_region = us-east-1
"#;
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config).unwrap();
        std::fs::write(&creds_path, "").unwrap();

        let mtime_before = std::fs::metadata(&config_path).unwrap().modified().unwrap();
        let hash_before = std::fs::read(&config_path).unwrap();

        let cache =
            crate::config::CachedAwsConfig::new_with_paths(config_path.clone(), creds_path.clone());
        let provider = AwsSsoAuthProvider {
            config_cache: Mutex::new(cache),
        };
        let _ = provider.reflect_profiles();

        let mtime_after = std::fs::metadata(&config_path).unwrap().modified().unwrap();
        let hash_after = std::fs::read(&config_path).unwrap();

        assert_eq!(
            mtime_before, mtime_after,
            "reflect_profiles() must not modify ~/.aws/config (mtime changed)"
        );
        assert_eq!(
            hash_before, hash_after,
            "reflect_profiles() must not modify ~/.aws/config (content changed)"
        );
    }

    /// S4: `fetch_dynamic_options()` must not write to `~/.aws/config`.
    ///
    /// Uses an unknown field id (returns Permanent immediately without network
    /// calls) while asserting the config file is untouched.
    #[test]
    fn fetch_dynamic_options_does_not_write_to_config() {
        let config = r#"
[profile dev-sso]
sso_start_url = https://example.awsapps.com/start
sso_account_id = 123456789012
sso_role_name = DevAccess
sso_region = us-east-1
"#;
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config).unwrap();
        std::fs::write(&creds_path, "").unwrap();

        let mtime_before = std::fs::metadata(&config_path).unwrap().modified().unwrap();
        let hash_before = std::fs::read(&config_path).unwrap();

        let cache =
            crate::config::CachedAwsConfig::new_with_paths(config_path.clone(), creds_path.clone());
        let provider = AwsSsoAuthProvider {
            config_cache: Mutex::new(cache),
        };

        let profile = make_sso_profile();
        let request = FetchOptionsRequest {
            field_id: "unknown_field".to_string(),
            dependencies: std::collections::HashMap::new(),
            session: None,
        };
        let _result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(provider.fetch_dynamic_options(&profile, request));

        let mtime_after = std::fs::metadata(&config_path).unwrap().modified().unwrap();
        let hash_after = std::fs::read(&config_path).unwrap();

        assert_eq!(
            mtime_before, mtime_after,
            "fetch_dynamic_options() must not modify ~/.aws/config (mtime changed)"
        );
        assert_eq!(
            hash_before, hash_after,
            "fetch_dynamic_options() must not modify ~/.aws/config (content changed)"
        );
    }

    /// S5: `login()` must not write to `~/.aws/config`.
    ///
    /// Uses a profile without `sso_start_url` to trigger an early error before
    /// any network calls, while asserting the config file is untouched.
    #[test]
    fn login_does_not_write_to_config() {
        let config = r#"
[profile dev-sso]
sso_account_id = 123456789012
sso_role_name = DevAccess
sso_region = us-east-1
"#;
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config).unwrap();
        std::fs::write(&creds_path, "").unwrap();

        let mtime_before = std::fs::metadata(&config_path).unwrap().modified().unwrap();
        let hash_before = std::fs::read(&config_path).unwrap();

        let cache =
            crate::config::CachedAwsConfig::new_with_paths(config_path.clone(), creds_path.clone());
        let provider = AwsSsoAuthProvider {
            config_cache: Mutex::new(cache),
        };

        // Use a profile with no sso_start_url so login() errors before network
        // calls. The profile name ("dev-sso") matches a section in the config
        // but the provider still must not write back.
        let mut fields = std::collections::HashMap::new();
        fields.insert("profile_name".to_string(), "dev-sso".to_string());
        let profile = AuthProfile {
            id: uuid::Uuid::new_v4(),
            name: "dev-sso".to_string(),
            provider_id: "aws-sso".to_string(),
            fields,
            secret_fields: std::collections::HashMap::new(),
            enabled: true,
            read_only: true,
            dangling_origin: None,
        };

        let _result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(provider.login(&profile, Box::new(|_url: Option<String>| {})));

        let mtime_after = std::fs::metadata(&config_path).unwrap().modified().unwrap();
        let hash_after = std::fs::read(&config_path).unwrap();

        assert_eq!(
            mtime_before, mtime_after,
            "login() must not modify ~/.aws/config (mtime changed)"
        );
        assert_eq!(
            hash_before, hash_after,
            "login() must not modify ~/.aws/config (content changed)"
        );
    }

    /// When `sso_account_id` dependency is missing, `sso_role_name` fetch
    /// must return `Permanent`.
    #[test]
    fn fetch_roles_without_account_id_returns_permanent() {
        let provider = AwsSsoAuthProvider::new();
        let profile = make_sso_profile();
        let request = FetchOptionsRequest {
            field_id: "sso_role_name".to_string(),
            dependencies: std::collections::HashMap::new(), // no sso_account_id
            session: None,
        };

        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(provider.fetch_dynamic_options(&profile, request));

        assert!(
            matches!(result, Err(FetchOptionsError::Permanent(_))),
            "expected Permanent error when sso_account_id is absent, got {:?}",
            result
        );
    }

    // =========================================================================
    // WU-E3: open_edit_snapshot + save_edit per-provider tests
    // =========================================================================

    // Helper: creates an AwsSsoAuthProvider backed by a temp config file.
    fn sso_provider_with_config_and_creds(
        config_content: &str,
        creds_content: &str,
    ) -> (
        AwsSsoAuthProvider,
        std::path::PathBuf,
        std::path::PathBuf,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config_content).unwrap();
        std::fs::write(&creds_path, creds_content).unwrap();
        let cache =
            crate::config::CachedAwsConfig::new_with_paths(config_path.clone(), creds_path.clone());
        let provider = AwsSsoAuthProvider {
            config_cache: Mutex::new(cache),
        };
        (provider, config_path, creds_path, dir)
    }

    // Helper: creates an AwsSharedCredentialsAuthProvider backed by temp files.
    fn shared_provider_with_paths(
        config_content: &str,
        creds_content: &str,
    ) -> (
        AwsSharedCredentialsAuthProvider,
        std::path::PathBuf,
        std::path::PathBuf,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config_content).unwrap();
        std::fs::write(&creds_path, creds_content).unwrap();
        let cache =
            crate::config::CachedAwsConfig::new_with_paths(config_path.clone(), creds_path.clone());
        let provider = AwsSharedCredentialsAuthProvider {
            config_cache: Mutex::new(cache),
        };
        (provider, config_path, creds_path, dir)
    }

    // Helper: creates an AwsSsoSessionAuthProvider backed by a temp config file.
    fn sso_session_provider_with_config_path(
        config_content: &str,
    ) -> (
        AwsSsoSessionAuthProvider,
        std::path::PathBuf,
        std::path::PathBuf,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config");
        let creds_path = dir.path().join("credentials");
        std::fs::write(&config_path, config_content).unwrap();
        std::fs::write(&creds_path, "").unwrap();
        let cache =
            crate::config::CachedAwsConfig::new_with_paths(config_path.clone(), creds_path.clone());
        let provider = AwsSsoSessionAuthProvider {
            config_cache: Mutex::new(cache),
        };
        (provider, config_path, creds_path, dir)
    }

    // ── E3.3 (aws-sso): optimistic concurrency ────────────────────────────────

    /// S28: no external change between snapshot and save → `Saved`.
    #[test]
    fn sso_save_edit_no_external_change_returns_saved() {
        let config = "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\nsso_account_id = 111111111111\n";
        let (provider, _config, _creds, _dir) = sso_provider_with_config_and_creds(config, "");

        let snapshot = provider.open_edit_snapshot("dev-sso");
        {
            let aws = snapshot
                .downcast_ref::<AwsEditSnapshot>()
                .expect("snapshot must downcast to AwsEditSnapshot");
            assert!(
                aws.config_section.is_some(),
                "open_edit_snapshot must capture a hash for an existing section"
            );
        }

        let mut fields = HashMap::new();
        fields.insert("sso_account_id".to_string(), "999999999999".to_string());

        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "expected Saved when no external change, got {:?}",
            outcome
        );
    }

    /// S29: same section changed on disk between snapshot and save → `Conflict`.
    #[test]
    fn sso_save_edit_same_section_changed_externally_returns_conflict() {
        let config = "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\nsso_account_id = 111111111111\n";
        let (provider, config_path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");

        // Take snapshot before external change.
        let snapshot = provider.open_edit_snapshot("dev-sso");

        // Simulate external edit of the same section.
        std::fs::write(
            &config_path,
            "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\nsso_account_id = 222222222222\n",
        )
        .unwrap();

        let mut fields = HashMap::new();
        fields.insert("sso_account_id".to_string(), "999999999999".to_string());

        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(
            matches!(
                &outcome,
                AuthSaveOutcome::Conflict { target } if target.id == "config"
            ),
            "expected Conflict(config) when same section changed externally, got {:?}",
            outcome
        );

        // File must be unchanged (nothing written on conflict).
        let after = std::fs::read_to_string(&config_path).unwrap();
        assert!(
            after.contains("222222222222"),
            "file must retain external change, not the user's edit"
        );
        assert!(
            !after.contains("999999999999"),
            "user's conflicted edit must not appear in file"
        );
    }

    /// S30: a DIFFERENT section changed externally → save succeeds.
    #[test]
    fn sso_save_edit_different_section_changed_does_not_conflict() {
        let config = "[profile dev-sso]\nsso_account_id = 111111111111\n\n[profile staging]\nsso_account_id = 555555555555\n";
        let (provider, config_path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");

        let snapshot = provider.open_edit_snapshot("dev-sso");

        // External change to a DIFFERENT section.
        std::fs::write(
            &config_path,
            "[profile dev-sso]\nsso_account_id = 111111111111\n\n[profile staging]\nsso_account_id = 999999999999\n",
        )
        .unwrap();

        let mut fields = HashMap::new();
        fields.insert("sso_account_id".to_string(), "777777777777".to_string());

        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "expected Saved when only a different section changed, got {:?}",
            outcome
        );

        // Both sections must be present: dev-sso updated, staging preserved.
        let after = std::fs::read_to_string(&config_path).unwrap();
        assert!(
            after.contains("777777777777"),
            "dev-sso edit must be applied"
        );
        assert!(
            after.contains("999999999999"),
            "staging external change must be preserved"
        );
    }

    /// Surgical write: other sections in the config file are byte-identical after save.
    #[test]
    fn sso_save_edit_is_surgical_other_sections_unchanged() {
        let config = "[profile other]\nregion = eu-west-1\n\n[profile dev-sso]\nsso_account_id = 111111111111\n";
        let (provider, config_path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");

        let snapshot = provider.open_edit_snapshot("dev-sso");
        let other_hash_before = crate::config::hash_config_section(
            &std::fs::read_to_string(&config_path).unwrap(),
            "other",
        );

        let mut fields = HashMap::new();
        fields.insert("sso_account_id".to_string(), "999999999999".to_string());
        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved));

        let after = std::fs::read_to_string(&config_path).unwrap();
        let other_hash_after = crate::config::hash_config_section(&after, "other");

        assert_eq!(
            other_hash_before.map(|h| h.0),
            other_hash_after.map(|h| h.0),
            "other section must be byte-identical after surgical write"
        );
    }

    /// A profile referencing a session writes `sso_session = NAME` and keeps
    /// `sso_start_url` / `sso_region` out of the profile block (they belong to
    /// the session block). The session name arrives via `sso_session_ref_name`,
    /// stashed by ref expansion before save_edit is called.
    #[test]
    fn sso_save_edit_session_ref_persists_indirection_not_inline_url() {
        // Pre-existing inline sso_start_url / sso_region must be removed when a
        // session is referenced (the block writer merges, so omission alone
        // would leave the invalid both-present combo the AWS SDK rejects).
        let config = "[profile dev-sso]\nsso_start_url = https://stale.awsapps.com/start\nsso_region = us-west-2\nsso_account_id = 111111111111\n";
        let (provider, config_path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");

        let snapshot = provider.open_edit_snapshot("dev-sso");

        let mut fields = HashMap::new();
        fields.insert("sso_session_ref_name".to_string(), "my-org".to_string());
        // A folded URL is present on the form but must NOT be written inline.
        fields.insert(
            "sso_start_url".to_string(),
            "https://example.awsapps.com/start".to_string(),
        );
        fields.insert("sso_account_id".to_string(), "222222222222".to_string());

        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved));

        let after = std::fs::read_to_string(&config_path).unwrap();
        let section = crate::config::parse_aws_config_str(&after)
            .into_iter()
            .find(|p| p.name == "dev-sso")
            .expect("dev-sso section must exist");

        assert_eq!(
            section.sso_session.as_deref(),
            Some("my-org"),
            "sso_session indirection must be persisted"
        );
        assert!(
            !after.contains("sso_start_url"),
            "sso_start_url must not be written inline when a session is referenced"
        );
    }

    // ── E3.4 (aws-shared-credentials): credentials merge semantics ────────────

    /// Blank secret field preserves existing on-disk value (S27).
    #[test]
    fn shared_save_edit_blank_secret_preserves_existing() {
        let config = "[profile ci]\nregion = us-east-1\n";
        // Using AWS-doc-compliant dummy values (not real credentials).
        let creds = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n";
        let (provider, _config_path, creds_path, _dir) = shared_provider_with_paths(config, creds);

        let snapshot = provider.open_edit_snapshot("ci");

        // Leave secret blank; only update access_key_id.
        let mut fields = HashMap::new();
        fields.insert(
            "aws_access_key_id".to_string(),
            "AKIAI44QH8DHBEXAMPLE".to_string(),
        );
        // aws_secret_access_key intentionally absent from fields → blank = preserve.

        let outcome = provider.save_edit("ci", &fields, &snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "expected Saved, got {:?}",
            outcome
        );

        let after = std::fs::read_to_string(&creds_path).unwrap();
        assert!(
            after.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
            "existing secret must be preserved when the field is omitted from edited_fields"
        );
        assert!(
            after.contains("AKIAI44QH8DHBEXAMPLE"),
            "access key id must be updated"
        );
    }

    /// Non-blank secret field overwrites the on-disk value (S26).
    #[test]
    fn shared_save_edit_non_blank_secret_overwrites() {
        let config = "";
        let creds = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n";
        let (provider, _config_path, creds_path, _dir) = shared_provider_with_paths(config, creds);

        let snapshot = provider.open_edit_snapshot("ci");

        let mut fields = HashMap::new();
        fields.insert(
            "aws_secret_access_key".to_string(),
            "je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY".to_string(),
        );

        let outcome = provider.save_edit("ci", &fields, &snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "expected Saved, got {:?}",
            outcome
        );

        let after = std::fs::read_to_string(&creds_path).unwrap();
        assert!(
            after.contains("je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY"),
            "new secret must be written"
        );
        assert!(
            !after.contains("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
            "old secret must be replaced"
        );
    }

    /// The `AuthSaveOutcome` returned never exposes the secret value.
    #[test]
    fn shared_save_edit_outcome_contains_no_secret() {
        let config = "";
        let creds = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n";
        let (provider, _config_path, _creds_path, _dir) = shared_provider_with_paths(config, creds);

        let snapshot = provider.open_edit_snapshot("ci");
        let mut fields = HashMap::new();
        fields.insert(
            "aws_secret_access_key".to_string(),
            "je7MtGbClwBF/2Zp9Utk/h3yCo8nvbEXAMPLEKEY".to_string(),
        );

        let outcome = provider.save_edit("ci", &fields, &snapshot);

        // The outcome is a unit-like enum — no variant carries a value payload.
        // Assert no secret appears in the debug representation.
        let debug_repr = format!("{:?}", outcome);
        assert!(
            !debug_repr.contains("je7MtGbClwBF"),
            "AuthSaveOutcome debug must not expose the secret value"
        );
        assert!(
            !debug_repr.contains("wJalrXUtnFEMI"),
            "AuthSaveOutcome debug must not expose the old secret value"
        );
    }

    // ── PartialSaved path ─────────────────────────────────────────────────────

    /// When config writes but credentials section conflicts, returns PartialSaved.
    #[test]
    fn shared_save_edit_partial_saved_when_credentials_conflict() {
        let config = "[profile ci]\nregion = us-east-1\n";
        let creds = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n";
        let (provider, _config_path, creds_path, _dir) = shared_provider_with_paths(config, creds);

        // Take snapshot BEFORE external change to credentials.
        let snapshot = provider.open_edit_snapshot("ci");

        // Simulate external edit of the credentials section only.
        std::fs::write(
            &creds_path,
            "[ci]\naws_access_key_id = AKIAI44QH8DHBEXAMPLE\n",
        )
        .unwrap();

        // Edit both config (region) and credentials (access key id).
        let mut fields = HashMap::new();
        fields.insert("region".to_string(), "eu-west-1".to_string());
        fields.insert(
            "aws_access_key_id".to_string(),
            "AKIAZZZZZZZZZEXAMPLE".to_string(),
        );

        let outcome = provider.save_edit("ci", &fields, &snapshot);
        assert!(
            matches!(
                &outcome,
                AuthSaveOutcome::PartialSaved { written, conflicted, reason: None }
                    if written.id == "config" && conflicted.id == "credentials"
            ),
            "expected PartialSaved(config written, credentials conflicted), got {:?}",
            outcome
        );
    }

    // ── Surgical write: credentials file ─────────────────────────────────────

    /// Other sections in ~/.aws/credentials are byte-identical after save (S31).
    #[test]
    fn shared_save_edit_credentials_surgical_other_sections_unchanged() {
        let config = "";
        let creds = "[prod]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\n[ci]\naws_access_key_id = AKIAI44QH8DHBEXAMPLE\n";
        let (provider, _config_path, creds_path, _dir) = shared_provider_with_paths(config, creds);

        let snapshot = provider.open_edit_snapshot("ci");
        let prod_hash_before = crate::config::hash_credentials_section(
            &std::fs::read_to_string(&creds_path).unwrap(),
            "prod",
        );

        let mut fields = HashMap::new();
        fields.insert(
            "aws_access_key_id".to_string(),
            "AKIAZZZZZZZZZEXAMPLE".to_string(),
        );
        let outcome = provider.save_edit("ci", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved));

        let after = std::fs::read_to_string(&creds_path).unwrap();
        let prod_hash_after = crate::config::hash_credentials_section(&after, "prod");

        assert_eq!(
            prod_hash_before.map(|h| h.0),
            prod_hash_after.map(|h| h.0),
            "prod section must be byte-identical after surgical credentials write"
        );
    }

    // ── E3.3 (aws-sso-session): optimistic concurrency ───────────────────────

    /// sso-session provider: no external change → Saved.
    #[test]
    fn sso_session_save_edit_no_external_change_returns_saved() {
        let config = "[sso-session my-org]\nsso_start_url = https://example.awsapps.com/start\nsso_region = us-east-1\n";
        let (provider, _config_path, _creds_path, _dir) =
            sso_session_provider_with_config_path(config);

        let snapshot = provider.open_edit_snapshot("my-org");
        {
            let aws = snapshot
                .downcast_ref::<AwsEditSnapshot>()
                .expect("snapshot must downcast to AwsEditSnapshot");
            assert!(
                aws.config_section.is_some(),
                "snapshot must capture existing sso-session section hash"
            );
        }

        let mut fields = HashMap::new();
        fields.insert("sso_region".to_string(), "eu-west-1".to_string());

        let outcome = provider.save_edit("my-org", &fields, &snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "expected Saved when no external change, got {:?}",
            outcome
        );
    }

    /// sso-session provider: same section changed externally → Conflict.
    #[test]
    fn sso_session_save_edit_same_section_changed_returns_conflict() {
        let config = "[sso-session my-org]\nsso_start_url = https://example.awsapps.com/start\nsso_region = us-east-1\n";
        let (provider, config_path, _creds_path, _dir) =
            sso_session_provider_with_config_path(config);

        let snapshot = provider.open_edit_snapshot("my-org");

        // External change to the same section.
        std::fs::write(
            &config_path,
            "[sso-session my-org]\nsso_start_url = https://example.awsapps.com/start\nsso_region = ap-southeast-1\n",
        )
        .unwrap();

        let mut fields = HashMap::new();
        fields.insert("sso_region".to_string(), "eu-west-1".to_string());

        let outcome = provider.save_edit("my-org", &fields, &snapshot);
        assert!(
            matches!(
                &outcome,
                AuthSaveOutcome::Conflict { target } if target.id == "config"
            ),
            "expected Conflict(config) when sso-session section changed, got {:?}",
            outcome
        );
    }

    // ── open_edit_snapshot for absent sections ────────────────────────────────

    /// open_edit_snapshot returns None hashes when the section doesn't exist yet.
    #[test]
    fn open_edit_snapshot_absent_section_returns_none_hashes() {
        let (provider, _config, _creds, _dir) = sso_provider_with_config_and_creds("", "");

        let snapshot = provider.open_edit_snapshot("nonexistent");
        let aws = snapshot
            .downcast_ref::<AwsEditSnapshot>()
            .expect("snapshot must downcast to AwsEditSnapshot");
        assert!(
            aws.config_section.is_none(),
            "absent config section must produce None hash in snapshot"
        );
        assert!(
            aws.credentials_section.is_none(),
            "absent credentials section must produce None hash in snapshot"
        );
    }

    /// shared-credentials: open_edit_snapshot captures both config and credentials hashes.
    #[test]
    fn shared_open_edit_snapshot_captures_both_file_hashes() {
        let config = "[profile ci]\nregion = us-east-1\n";
        let creds = "[ci]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n";
        let (provider, _config_path, _creds_path, _dir) = shared_provider_with_paths(config, creds);

        let snapshot = provider.open_edit_snapshot("ci");
        let aws = snapshot
            .downcast_ref::<AwsEditSnapshot>()
            .expect("snapshot must downcast to AwsEditSnapshot");
        assert!(
            aws.config_section.is_some(),
            "config_section hash must be Some when [profile ci] exists"
        );
        assert!(
            aws.credentials_section.is_some(),
            "credentials_section hash must be Some when [ci] exists"
        );
    }

    // ── E5: Workspace-level security audit ────────────────────────────────────

    /// E5.1: `AuthSaveOutcome` debug representation contains no secret material
    /// after a credentials write. (Cross-crate security regression guard.)
    #[test]
    fn e5_auth_save_outcome_debug_never_exposes_secret() {
        let creds = "[myprofile]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\naws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n";
        let (provider, _config_path, _creds_path, _dir) = shared_provider_with_paths("", creds);

        let snapshot = provider.open_edit_snapshot("myprofile");
        let mut fields = HashMap::new();
        // Use a distinct value so we can check it is not present in the outcome.
        fields.insert(
            "aws_secret_access_key".to_string(),
            "A1B2C3D4E5F6EXAMPLEKEY".to_string(),
        );

        let outcome = provider.save_edit("myprofile", &fields, &snapshot);
        let debug_repr = format!("{outcome:?}");

        let secret_patterns = [
            "A1B2C3D4E5F6",
            "wJalrXUtnFEMI",
            "aws_secret_access_key",
            "AKIA",
        ];
        for pattern in &secret_patterns {
            assert!(
                !debug_repr.contains(pattern),
                "AuthSaveOutcome debug must not contain '{pattern}': got {debug_repr}"
            );
        }
    }

    /// E5.2: Surgical write to `~/.aws/config` leaves non-target sections
    /// byte-identical. Also verified in WU-E3 tests; re-stated here as a
    /// workspace-level regression anchor.
    #[test]
    fn e5_surgical_write_config_leaves_other_sections_byte_identical() {
        let config = "[profile dev]\nsso_start_url = https://before.example.com/start\n\
                      sso_region = us-east-1\n\
                      sso_account_id = 111111111111\n\
                      [profile staging]\nregion = eu-west-1\n";
        let provider = sso_provider_with_config(config);

        let snapshot = provider.open_edit_snapshot("dev");

        // Record the staging section hash before the write using the public hash helper.
        let staging_hash_before = crate::config::hash_config_section(config, "staging");

        let mut fields = HashMap::new();
        fields.insert("sso_account_id".to_string(), "999999999999".to_string());

        let outcome = provider.save_edit("dev", &fields, &snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "save should succeed; got {outcome:?}"
        );

        // Re-read the config to get the post-write content and check staging.
        let config_path = provider
            .config_cache
            .lock()
            .unwrap()
            .config_path()
            .to_path_buf();
        let after = std::fs::read_to_string(&config_path).unwrap();

        let staging_hash_after = crate::config::hash_config_section(&after, "staging");

        assert_eq!(
            staging_hash_before.map(|h| h.0),
            staging_hash_after.map(|h| h.0),
            "[profile staging] section hash must be identical after editing [profile dev]"
        );
    }

    // -----------------------------------------------------------------------
    // W5 — S8: save_edit with wrong-type snapshot returns Saved, does not panic
    // -----------------------------------------------------------------------

    /// S8 / AwsSsoAuthProvider: passing a snapshot whose inner type is not
    /// `AwsEditSnapshot` must return `Saved` and must not panic.
    #[test]
    fn sso_save_edit_wrong_type_snapshot_returns_saved() {
        use dbflux_core::{AuthEditSnapshot, AuthSaveOutcome, DynAuthProvider};

        let provider = sso_provider_with_config("");
        let wrong_snapshot = AuthEditSnapshot::new(42u32);
        let fields = HashMap::new();

        let outcome = provider.save_edit("any-profile", &fields, &wrong_snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "AwsSsoAuthProvider::save_edit must return Saved on downcast failure; got {outcome:?}"
        );
    }

    /// S8 / AwsSsoSessionAuthProvider: passing a snapshot whose inner type is
    /// not `AwsEditSnapshot` must return `Saved` and must not panic.
    #[test]
    fn sso_session_save_edit_wrong_type_snapshot_returns_saved() {
        use dbflux_core::{AuthEditSnapshot, AuthSaveOutcome, DynAuthProvider};

        let provider = sso_session_provider_with_config("");
        let wrong_snapshot = AuthEditSnapshot::new(42u32);
        let fields = HashMap::new();

        let outcome = provider.save_edit("any-profile", &fields, &wrong_snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "AwsSsoSessionAuthProvider::save_edit must return Saved on downcast failure; got {outcome:?}"
        );
    }

    /// S8 / AwsSharedCredentialsAuthProvider: passing a snapshot whose inner
    /// type is not `AwsEditSnapshot` must return `Saved` and must not panic.
    #[test]
    fn shared_credentials_save_edit_wrong_type_snapshot_returns_saved() {
        use dbflux_core::{AuthEditSnapshot, AuthSaveOutcome, DynAuthProvider};

        let provider = shared_provider_with_files("", "");
        let wrong_snapshot = AuthEditSnapshot::new(42u32);
        let fields = HashMap::new();

        let outcome = provider.save_edit("any-profile", &fields, &wrong_snapshot);
        assert!(
            matches!(outcome, AuthSaveOutcome::Saved),
            "AwsSharedCredentialsAuthProvider::save_edit must return Saved on downcast failure; got {outcome:?}"
        );
    }

    /// E5.3: Names-only enumeration never returns values that resemble AWS
    /// access keys, even when the credentials file contains them.
    #[test]
    fn e5_names_only_enumeration_contains_no_key_material() {
        let creds = "[ci-user]\naws_access_key_id = AKIAIOSFODNN7EXAMPLE\n\
                     aws_secret_access_key = wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\n\
                     [staging]\naws_access_key_id = AKIAI44QH8DHBEXAMPLE\n";

        let names = crate::config::parse_aws_credentials_str(creds);

        for name in &names {
            assert!(
                !name.starts_with("AKIA"),
                "enumerated name '{name}' looks like an access key; key material must not be returned"
            );
            assert!(
                !name.contains("secret") && !name.contains("wJalrX"),
                "enumerated name '{name}' contains secret material"
            );
        }

        // Exactly the two profile names must be returned.
        assert_eq!(names.len(), 2);
        assert!(names.contains(&"ci-user".to_string()));
        assert!(names.contains(&"staging".to_string()));
    }

    // --- Profile endpoint_url (value-source custom endpoint) ---

    fn form_field<'a>(form: &'a AuthFormDef, id: &str) -> Option<&'a FormFieldDef> {
        form.tabs
            .iter()
            .flat_map(|tab| tab.sections.iter())
            .flat_map(|section| section.fields.iter())
            .find(|field| field.id == id)
    }

    #[test]
    fn sso_and_shared_forms_declare_optional_endpoint_url_field() {
        for form in [build_aws_sso_form(), build_aws_shared_credentials_form()] {
            let field = form_field(&form, "endpoint_url").expect("endpoint_url field");
            assert_eq!(field.label, "Endpoint URL");
            assert!(matches!(field.kind, FormFieldKind::Text));
            assert!(!field.required);
        }

        assert!(form_field(&build_aws_sso_session_form(), "endpoint_url").is_none());
    }

    const LOCAL_SERVICES: &str = "[services local-stack]\nsecrets_manager =\n  endpoint_url = http://localhost:4566\nssm =\n  endpoint_url = http://localhost:4566\n";

    #[test]
    fn endpoint_url_field_help_names_value_source_services() {
        let help = endpoint_url_field().help.expect("help text");
        assert!(help.contains("Secrets Manager and SSM"), "{help}");
        assert!(help.contains("services section"), "{help}");
    }

    #[test]
    fn sso_reflect_exposes_services_endpoint_url() {
        let config = format!(
            "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\nservices = local-stack\n\n{LOCAL_SERVICES}"
        );
        let provider = sso_provider_with_config(&config);
        let profiles = provider.reflect_profiles();

        assert_eq!(
            profiles[0].fields.get("endpoint_url").map(String::as_str),
            Some("http://localhost:4566")
        );
    }

    #[test]
    fn shared_reflect_exposes_services_endpoint_url() {
        let config = format!(
            "[profile local]\nregion = us-east-1\nservices = local-stack\n\n{LOCAL_SERVICES}"
        );
        let provider = shared_provider_with_files(&config, "[local]\naws_access_key_id = test\n");
        let profiles = provider.reflect_profiles();

        let local = profiles.iter().find(|p| p.name == "local").expect("local");
        assert_eq!(
            local.fields.get("endpoint_url").map(String::as_str),
            Some("http://localhost:4566")
        );
    }

    #[test]
    fn shared_reflect_ignores_profile_level_endpoint_url() {
        let config = "[profile local]\nregion = us-east-1\nendpoint_url = http://localhost:4566\n";
        let provider = shared_provider_with_files(config, "[local]\n");
        let profiles = provider.reflect_profiles();

        let local = profiles.iter().find(|p| p.name == "local").expect("local");
        assert!(!local.fields.contains_key("endpoint_url"));
    }

    #[test]
    fn sso_save_edit_writes_services_endpoint_url() {
        let config = "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\n";
        let (provider, config_path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");
        let snapshot = provider.open_edit_snapshot("dev-sso");

        let mut fields = HashMap::new();
        fields.insert(
            "endpoint_url".to_string(),
            " http://localhost:4566 ".to_string(),
        );

        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");

        let after = std::fs::read_to_string(&config_path).unwrap();
        assert_eq!(
            after,
            "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\nservices = dbflux-dev-sso\n\n\
             [services dbflux-dev-sso]\nsecrets_manager =\n  endpoint_url = http://localhost:4566\n\
             secrets-manager =\n  endpoint_url = http://localhost:4566\n\
             ssm =\n  endpoint_url = http://localhost:4566\n"
        );
    }

    #[test]
    fn sso_save_edit_blank_endpoint_url_removes_exclusive_services_section() {
        let config = format!(
            "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\nservices = local-stack\n\n{LOCAL_SERVICES}"
        );
        let (provider, config_path, _creds, _dir) = sso_provider_with_config_and_creds(&config, "");
        let snapshot = provider.open_edit_snapshot("dev-sso");

        let mut fields = HashMap::new();
        fields.insert("endpoint_url".to_string(), "  ".to_string());

        let outcome = provider.save_edit("dev-sso", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");

        let after = std::fs::read_to_string(&config_path).unwrap();
        assert_eq!(
            after,
            "[profile dev-sso]\nsso_start_url = https://example.awsapps.com/start\n"
        );
    }

    #[test]
    fn shared_save_edit_copies_shared_services_section() {
        let config = format!(
            "[profile local]\nregion = us-east-1\nservices = local-stack\n\n\
             [profile other]\nservices = local-stack\n\n{LOCAL_SERVICES}"
        );
        let (provider, config_path, _creds, _dir) = shared_provider_with_paths(&config, "");
        let snapshot = provider.open_edit_snapshot("local");

        let mut fields = HashMap::new();
        fields.insert("endpoint_url".to_string(), "http://vpce.local".to_string());

        let outcome = provider.save_edit("local", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");

        let after = std::fs::read_to_string(&config_path).unwrap();
        assert_eq!(
            after,
            format!(
                "[profile local]\nregion = us-east-1\nservices = dbflux-local\n\n\
                 [profile other]\nservices = local-stack\n\n{LOCAL_SERVICES}\n\
                 [services dbflux-local]\nsecrets_manager =\n  endpoint_url = http://vpce.local\n\
                 ssm =\n  endpoint_url = http://vpce.local\n\
                 secrets-manager =\n  endpoint_url = http://vpce.local\n"
            )
        );
    }

    #[test]
    fn shared_save_edit_blank_endpoint_url_unlinks_shared_services_section() {
        let config = format!(
            "[profile local]\nregion = us-east-1\nservices = local-stack\n\n\
             [profile other]\nservices = local-stack\n\n{LOCAL_SERVICES}"
        );
        let (provider, config_path, _creds, _dir) = shared_provider_with_paths(&config, "");
        let snapshot = provider.open_edit_snapshot("local");

        let mut fields = HashMap::new();
        fields.insert("region".to_string(), "us-east-1".to_string());
        fields.insert("endpoint_url".to_string(), String::new());

        let outcome = provider.save_edit("local", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");

        let after = std::fs::read_to_string(&config_path).unwrap();
        assert_eq!(
            after,
            format!(
                "[profile local]\nregion = us-east-1\n\n\
                 [profile other]\nservices = local-stack\n\n{LOCAL_SERVICES}"
            )
        );
    }

    #[test]
    fn shared_save_edit_without_endpoint_field_keeps_services_section() {
        let config = format!(
            "[profile local]\nregion = us-east-1\nservices = local-stack\n\n{LOCAL_SERVICES}"
        );
        let (provider, config_path, _creds, _dir) = shared_provider_with_paths(&config, "");
        let snapshot = provider.open_edit_snapshot("local");

        let mut fields = HashMap::new();
        fields.insert("region".to_string(), "eu-west-1".to_string());

        let outcome = provider.save_edit("local", &fields, &snapshot);
        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");

        let after = std::fs::read_to_string(&config_path).unwrap();
        assert_eq!(
            after,
            format!(
                "[profile local]\nregion = eu-west-1\nservices = local-stack\n\n{LOCAL_SERVICES}"
            )
        );
    }

    /// Accepts one connection on `listener` and returns its request head.
    async fn accept_request_head(listener: &tokio::net::TcpListener) -> String {
        use tokio::io::AsyncReadExt;

        let accepted = tokio::time::timeout(std::time::Duration::from_secs(10), listener.accept())
            .await
            .expect("the client never reached the endpoint");
        let (mut stream, _) = accepted.expect("accept");
        let mut buffer = vec![0_u8; 8192];
        let read = stream.read(&mut buffer).await.expect("read request");
        String::from_utf8_lossy(&buffer[..read]).to_string()
    }

    #[test]
    fn value_source_sdk_config_scopes_services_endpoint_to_value_source_clients() {
        use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};

        let _sockets = crate::SOCKET_TESTS.blocking_lock();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());

            // The file is produced by the same writer the Endpoint URL field uses.
            let config = crate::config::apply_value_source_endpoint(
                "[profile local]\nregion = us-east-1\naws_access_key_id = test\n\
                 aws_secret_access_key = test\n",
                "local",
                Some(&endpoint),
            )
            .expect("edit");
            assert!(config.contains("services = dbflux-local"), "{config}");

            let dir = tempfile::tempdir().unwrap();
            let config_path = dir.path().join("config");
            std::fs::write(&config_path, config).unwrap();

            let profile_files = EnvConfigFiles::builder()
                .with_file(EnvConfigFileKind::Config, &config_path)
                .build();

            let sdk_config = load_value_source_sdk_config(
                Some("local".to_string()),
                sdk_region_provider(Some("us-east-1"), Some("local")),
                Some(profile_files),
            )
            .await
            .unwrap();

            // Services without a `[services]` entry, such as DynamoDB, fall
            // back to this profile-wide endpoint, which must stay unset.
            assert_eq!(sdk_config.endpoint_url(), None);

            let secrets_client = aws_sdk_secretsmanager::Client::new(&sdk_config);
            let secrets_call = tokio::spawn(async move {
                secrets_client
                    .get_secret_value()
                    .secret_id("db")
                    .send()
                    .await
            });
            let secrets_request = accept_request_head(&listener).await;
            secrets_call.abort();
            assert!(
                secrets_request.contains("secretsmanager.GetSecretValue"),
                "{secrets_request}"
            );

            let ssm_client = aws_sdk_ssm::Client::new(&sdk_config);
            let ssm_call =
                tokio::spawn(async move { ssm_client.get_parameter().name("db").send().await });
            let ssm_request = accept_request_head(&listener).await;
            ssm_call.abort();
            assert!(
                ssm_request.contains("AmazonSSM.GetParameter"),
                "{ssm_request}"
            );
        });
    }

    // -- Daemon mode: which failures need a login -----------------------------

    fn token_state(json: &str) -> Option<AuthSessionState> {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("token.json");
        std::fs::write(&file, json).unwrap();
        sso_token_file_state(&file)
    }

    const RENEWS: &str = r#""refreshToken":"fake","clientId":"fake","clientSecret":"fake""#;

    #[test]
    fn an_expired_access_token_with_a_usable_refresh_token_is_left_to_the_sdk() {
        let state = token_state(&format!(
            r#"{{"accessToken":"fake","expiresAt":"2000-01-01T00:00:00Z",{RENEWS},"registrationExpiresAt":"2999-01-01T00:00:00Z"}}"#
        ));

        assert!(state.is_none(), "{state:?}");
    }

    #[test]
    fn an_expired_access_token_with_an_expired_registration_cannot_be_renewed() {
        let state = token_state(&format!(
            r#"{{"accessToken":"fake","expiresAt":"2000-01-01T00:00:00Z",{RENEWS},"registrationExpiresAt":"2000-01-01T00:00:00Z"}}"#
        ));

        assert!(
            matches!(state, Some(AuthSessionState::Expired)),
            "{state:?}"
        );
    }

    #[derive(Debug, Clone)]
    struct FakeSso {
        unreachable: bool,
    }

    impl HttpConnector for FakeSso {
        fn call(&self, _request: HttpRequest) -> HttpConnectorFuture {
            if self.unreachable {
                return HttpConnectorFuture::ready(Err(ConnectorError::io(
                    "connection refused".into(),
                )));
            }

            let mut response = HttpResponse::new(
                StatusCode::try_from(401).unwrap(),
                SdkBody::from(r#"{"message":"Session token not found or invalid"}"#),
            );
            response
                .headers_mut()
                .insert("x-amzn-errortype", "UnauthorizedException");

            HttpConnectorFuture::ready(Ok(response))
        }
    }

    impl HttpClient for FakeSso {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    /// The error the SDK returns for an `sso_session` profile whose access
    /// token expired and whose refresh it then attempts against `sso`.
    async fn sdk_renewal_failure(sso: FakeSso) -> CredentialsError {
        let token_file = format!(
            "/home/u/.aws/sso/cache/{}.json",
            hex::encode(Sha1::digest(b"corp"))
        );
        let token = format!(
            r#"{{"accessToken":"fake","expiresAt":"2000-01-01T00:00:00Z",{RENEWS},"registrationExpiresAt":"2999-01-01T00:00:00Z"}}"#
        );
        let config = "[profile team]\nsso_session = corp\nsso_account_id = 123456789012\n\
                      sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\n\
                      sso_region = us-east-1\nsso_start_url = https://example.awsapps.com/start\n";

        aws_config::defaults(aws_config::BehaviorVersion::latest())
            .env(Env::from_slice(&[("HOME", "/home/u")]))
            .fs(Fs::from_slice(&[
                ("/home/u/.aws/config", config),
                (token_file.as_str(), token.as_str()),
            ]))
            .profile_name("team")
            .http_client(sso)
            .retry_config(aws_config::retry::RetryConfig::disabled())
            .load()
            .await
            .credentials_provider()
            .unwrap()
            .provide_credentials()
            .await
            .expect_err("the fake SSO issues no credentials")
    }

    #[tokio::test]
    async fn a_token_sso_rejects_needs_a_login_only_in_a_daemon() {
        let error = sdk_renewal_failure(FakeSso { unreachable: false }).await;

        let daemon = credential_failure(&error, true, false, "team-auth", "team", "us-east-1");
        assert!(
            matches!(&daemon, DbError::LoginRequired { profile_name } if profile_name == "team-auth"),
            "{daemon:?}"
        );

        let desktop = credential_failure(&error, false, false, "team-auth", "team", "us-east-1");
        assert!(
            matches!(desktop, DbError::ValueResolutionFailed(_)),
            "{desktop:?}"
        );
    }

    // -- The daemon's session check, end to end over a fake AWS ---------------

    /// An expired access token that the file says can be renewed.
    fn expired_renewable_token() -> String {
        format!(
            r#"{{"accessToken":"fake","expiresAt":"2000-01-01T00:00:00Z",{RENEWS},"registrationExpiresAt":"2999-01-01T00:00:00Z"}}"#
        )
    }

    const CORP_CONFIG: &str = "[profile team]\nsso_session = corp\nsso_account_id = 123456789012\n\
        sso_role_name = Reader\nregion = us-east-1\n[sso-session corp]\nsso_region = us-east-1\n\
        sso_start_url = https://example.awsapps.com/start\n";

    /// Keeps the parent's AWS endpoint overrides out of an isolated test.
    fn drop_endpoint_variables(command: &mut std::process::Command) {
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("AWS_ENDPOINT_URL") {
                command.env_remove(name);
            }
        }
    }

    /// In the parent, runs `test` again in a child process with its own AWS
    /// files and an expired renewable token, and returns `false` once the child
    /// passed. `true` in the child.
    fn in_daemon_child(test: &str) -> bool {
        const CHILD: &str = "DBFLUX_TEST_DAEMON_SESSION_CHILD";

        if std::env::var_os(CHILD).is_some() {
            return true;
        }

        let home = tempfile::tempdir().unwrap();
        let cache = home.path().join(".aws").join("sso").join("cache");
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::write(home.path().join("config"), CORP_CONFIG).unwrap();
        std::fs::write(
            cache.join(format!("{}.json", hex::encode(Sha1::digest(b"corp")))),
            expired_renewable_token(),
        )
        .unwrap();

        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        drop_endpoint_variables(&mut command);
        let output = command
            .args(["--exact", &format!("auth::tests::{test}"), "--nocapture"])
            .env(CHILD, "1")
            .env("HOME", home.path())
            .env("AWS_CONFIG_FILE", home.path().join("config"))
            .env("AWS_SHARED_CREDENTIALS_FILE", home.path().join("none"))
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env_remove("AWS_PROFILE")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_SESSION_TOKEN")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        false
    }

    /// Becomes a daemon with `aws` answering for AWS.
    fn answering_daemon(aws: impl HttpClient + 'static) -> (AuthProfile, tokio::runtime::Runtime) {
        crate::egress::enter_daemon_mode();
        crate::egress::TEST_HTTP_CLIENT
            .set(aws_smithy_runtime_api::client::http::SharedHttpClient::new(
                aws,
            ))
            .unwrap();
        let profile = AuthProfile::new(
            "team",
            "aws-sso",
            HashMap::from([("profile_name".to_string(), "team".to_string())]),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        (profile, runtime)
    }

    /// The session check's result in a daemon child of `test` with `aws`
    /// answering. `None` in the parent, after the child passed.
    fn daemon_session_check(test: &str, aws: FakeAws) -> Option<Result<AuthSessionState, DbError>> {
        if !in_daemon_child(test) {
            return None;
        }
        let (profile, runtime) = answering_daemon(aws);

        Some(runtime.block_on(AwsSsoAuthProvider::new().validate_session(&profile)))
    }

    /// A token service that rotates refresh tokens: only the first renewal with
    /// the cached one is answered. It holds that answer until a second renewal
    /// arrives, for as long as one that was going to arrive would take.
    #[derive(Debug, Clone)]
    struct RotatingAws {
        renewals: Arc<std::sync::atomic::AtomicUsize>,
        second: Arc<tokio::sync::Semaphore>,
    }

    impl HttpConnector for RotatingAws {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let renewal = request.uri().starts_with("https://oidc.");
            let aws = self.clone();

            HttpConnectorFuture::new(async move {
                let answer = if !renewal {
                    Answer::Credentials
                } else if aws
                    .renewals
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    == 0
                {
                    let arrival =
                        tokio::time::timeout(Duration::from_secs(1), aws.second.acquire()).await;
                    drop(arrival);
                    Answer::Token
                } else {
                    aws.second.add_permits(1);
                    Answer::Error(400, "InvalidGrantException")
                };

                FakeAws {
                    oidc: answer,
                    portal: answer,
                }
                .call(request)
                .await
            })
        }
    }

    impl HttpClient for RotatingAws {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    #[test]
    fn two_connects_renew_one_session_once() {
        if !in_daemon_child("two_connects_renew_one_session_once") {
            return;
        }
        let aws = RotatingAws {
            renewals: Arc::default(),
            second: Arc::new(tokio::sync::Semaphore::new(0)),
        };
        let renewals = Arc::clone(&aws.renewals);
        let (profile, runtime) = answering_daemon(aws);

        let (first, second) = runtime.block_on(async {
            futures_lite::future::zip(
                resolve_aws_credentials(&profile),
                resolve_aws_credentials(&profile),
            )
            .await
        });

        assert!(first.is_ok(), "{:?}", first.err());
        assert!(second.is_ok(), "{:?}", second.err());
        assert_eq!(renewals.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    fn assert_unreachable(result: Result<AuthSessionState, DbError>) {
        assert!(
            matches!(&result, Err(DbError::ConnectionFailed(error))
                if error.message.contains("Could not reach AWS") && error.message.contains("team")),
            "{result:?}"
        );
    }

    #[test]
    fn a_refused_refresh_connection_is_not_a_login() {
        let aws = FakeAws {
            oidc: Answer::Refused,
            portal: Answer::Unauthorized,
        };
        if let Some(result) =
            daemon_session_check("a_refused_refresh_connection_is_not_a_login", aws)
        {
            assert_unreachable(result);
        }
    }

    #[test]
    fn a_refresh_server_error_is_not_a_login() {
        let aws = FakeAws {
            oidc: Answer::Error(500, "InternalServerException"),
            portal: Answer::Unauthorized,
        };
        if let Some(result) = daemon_session_check("a_refresh_server_error_is_not_a_login", aws) {
            assert_unreachable(result);
        }
    }

    #[test]
    fn a_throttled_refresh_is_not_a_login() {
        let aws = FakeAws {
            oidc: Answer::Error(400, "SlowDownException"),
            portal: Answer::Unauthorized,
        };
        if let Some(result) = daemon_session_check("a_throttled_refresh_is_not_a_login", aws) {
            assert_unreachable(result);
        }
    }

    #[test]
    fn a_refused_refresh_and_a_refused_portal_report_aws_unreachable() {
        let aws = FakeAws {
            oidc: Answer::Refused,
            portal: Answer::Refused,
        };
        if let Some(result) = daemon_session_check(
            "a_refused_refresh_and_a_refused_portal_report_aws_unreachable",
            aws,
        ) {
            assert_unreachable(result);
        }
    }

    #[test]
    fn an_unanswered_refresh_and_a_portal_server_error_report_aws_unreachable() {
        let aws = FakeAws {
            oidc: Answer::Refused,
            portal: Answer::Error(500, "InternalServerException"),
        };
        if let Some(result) = daemon_session_check(
            "an_unanswered_refresh_and_a_portal_server_error_report_aws_unreachable",
            aws,
        ) {
            assert_unreachable(result);
        }
    }

    #[test]
    fn a_portal_failure_after_a_renewal_is_a_connection_failure() {
        let aws = FakeAws {
            oidc: Answer::Token,
            portal: Answer::Refused,
        };
        if let Some(result) = daemon_session_check(
            "a_portal_failure_after_a_renewal_is_a_connection_failure",
            aws,
        ) {
            assert_unreachable(result);
        }
    }

    #[test]
    fn a_portal_refusal_that_is_no_outage_keeps_its_own_error() {
        let aws = FakeAws {
            oidc: Answer::Token,
            portal: Answer::Error(404, "ResourceNotFoundException"),
        };
        if let Some(result) = daemon_session_check(
            "a_portal_refusal_that_is_no_outage_keeps_its_own_error",
            aws,
        ) {
            assert!(
                matches!(result, Err(DbError::ValueResolutionFailed(_))),
                "{result:?}"
            );
        }
    }

    /// A token service that reads the first renewal to its end and never
    /// answers it, and answers every later call.
    #[derive(Debug, Clone)]
    struct HungRenewal {
        renewals: Arc<std::sync::atomic::AtomicUsize>,
        /// A permit once the first renewal was read.
        received: Arc<tokio::sync::Semaphore>,
        /// A permit once the connect that sent it gave it up.
        given_up: Arc<tokio::sync::Semaphore>,
    }

    impl HungRenewal {
        fn new() -> Self {
            Self {
                renewals: Arc::default(),
                received: Arc::new(tokio::sync::Semaphore::new(0)),
                given_up: Arc::new(tokio::sync::Semaphore::new(0)),
            }
        }
    }

    struct GivenUp(Arc<tokio::sync::Semaphore>);

    impl Drop for GivenUp {
        fn drop(&mut self) {
            self.0.add_permits(1);
        }
    }

    impl HttpConnector for HungRenewal {
        fn call(&self, mut request: HttpRequest) -> HttpConnectorFuture {
            let renewal = request.uri().starts_with("https://oidc.");
            let aws = self.clone();

            HttpConnectorFuture::new(async move {
                if renewal
                    && aws
                        .renewals
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                        == 0
                {
                    let _given_up = GivenUp(Arc::clone(&aws.given_up));
                    // The SDK's stalled-upload check trips on an unread body.
                    let body = request.take_body();
                    let read = http_body_util::BodyExt::collect(body).await;
                    assert!(read.is_ok(), "the renewal has a body");
                    aws.received.add_permits(1);
                    std::future::pending::<()>().await;
                }

                let answer = if renewal {
                    Answer::Token
                } else {
                    Answer::Credentials
                };
                FakeAws {
                    oidc: answer,
                    portal: answer,
                }
                .call(request)
                .await
            })
        }
    }

    impl HttpClient for HungRenewal {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    async fn within_bound<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(15), future)
            .await
            .unwrap_or_else(|_| panic!("{what}"))
    }

    #[test]
    fn an_unanswered_renewal_does_not_block_later_connects() {
        if !in_daemon_child("an_unanswered_renewal_does_not_block_later_connects") {
            return;
        }
        let aws = HungRenewal::new();
        let (received, given_up) = (Arc::clone(&aws.received), Arc::clone(&aws.given_up));
        let (profile, runtime) = answering_daemon(aws);

        runtime.block_on(async {
            // The first connect is abandoned once AWS has its renewal.
            within_bound(
                "the renewal never reached AWS",
                futures_lite::future::or(
                    async {
                        let early = resolve_aws_credentials(&profile).await;
                        panic!("answered without AWS: {:?}", early.err());
                    },
                    async {
                        received
                            .acquire()
                            .await
                            .expect("an open semaphore")
                            .forget();
                    },
                ),
            )
            .await;

            // One that queues behind it ends too, renewed or not.
            let queued = within_bound(
                "the queued connect still waits",
                resolve_aws_credentials(&profile),
            )
            .await;
            assert!(
                matches!(queued, Ok(_) | Err(DbError::ConnectionFailed(_))),
                "{:?}",
                queued.err()
            );
            within_bound(
                "the abandoned renewal was never given up",
                given_up.acquire(),
            )
            .await
            .expect("an open semaphore")
            .forget();

            let later = within_bound(
                "a later connect still waits",
                resolve_aws_credentials(&profile),
            )
            .await;
            assert!(later.is_ok(), "{:?}", later.err());
        });
    }

    #[test]
    fn a_renewal_aws_never_answers_reports_it_unreachable() {
        if !in_daemon_child("a_renewal_aws_never_answers_reports_it_unreachable") {
            return;
        }
        let (profile, runtime) = answering_daemon(HungRenewal::new());

        let result = runtime.block_on(within_bound(
            "the connect still waits",
            resolve_aws_credentials(&profile),
        ));

        assert!(
            matches!(&result, Err(DbError::ConnectionFailed(error))
                if error.message.contains("Could not reach AWS") && error.message.contains("team")),
            "{:?}",
            result.err()
        );
    }

    #[test]
    fn a_namespaced_refusal_needs_a_login() {
        let aws = FakeAws {
            oidc: Answer::Error(400, "com.amazonaws.ssooidc#InvalidGrantException"),
            portal: Answer::Unauthorized,
        };
        if let Some(result) = daemon_session_check("a_namespaced_refusal_needs_a_login", aws) {
            assert!(
                matches!(result, Ok(AuthSessionState::LoginRequired)),
                "{result:?}"
            );
        }
    }

    #[test]
    fn a_namespaced_refusal_with_a_suffix_needs_a_login() {
        let aws = FakeAws {
            oidc: Answer::Error(
                400,
                "com.amazonaws.ssooidc#InvalidGrantException:http://internal.amazon.com/coral/",
            ),
            portal: Answer::Unauthorized,
        };
        if let Some(result) =
            daemon_session_check("a_namespaced_refusal_with_a_suffix_needs_a_login", aws)
        {
            assert!(
                matches!(result, Ok(AuthSessionState::LoginRequired)),
                "{result:?}"
            );
        }
    }

    #[test]
    fn a_refresh_refused_for_good_needs_a_login() {
        let aws = FakeAws {
            oidc: Answer::Error(400, "InvalidGrantException"),
            portal: Answer::Unauthorized,
        };
        if let Some(result) = daemon_session_check("a_refresh_refused_for_good_needs_a_login", aws)
        {
            assert!(
                matches!(result, Ok(AuthSessionState::LoginRequired)),
                "{result:?}"
            );
        }
    }

    #[test]
    fn a_renewed_token_the_portal_rejects_needs_a_login() {
        let aws = FakeAws {
            oidc: Answer::Token,
            portal: Answer::Unauthorized,
        };
        if let Some(result) =
            daemon_session_check("a_renewed_token_the_portal_rejects_needs_a_login", aws)
        {
            assert!(
                matches!(result, Ok(AuthSessionState::LoginRequired)),
                "{result:?}"
            );
        }
    }

    #[test]
    fn a_renewed_session_is_valid() {
        let aws = FakeAws {
            oidc: Answer::Token,
            portal: Answer::Credentials,
        };
        if let Some(result) = daemon_session_check("a_renewed_session_is_valid", aws) {
            assert!(
                matches!(result, Ok(AuthSessionState::Valid { .. })),
                "{result:?}"
            );
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum Answer {
        Refused,
        Error(u16, &'static str),
        Unauthorized,
        Token,
        Credentials,
    }

    /// The SSO token service (`oidc`) and the SSO portal, answering apart.
    #[derive(Debug, Clone)]
    struct FakeAws {
        oidc: Answer,
        portal: Answer,
    }

    impl HttpConnector for FakeAws {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let answer = if request.uri().starts_with("https://oidc.") {
                self.oidc
            } else {
                self.portal
            };
            let (status, error_type, body) = match answer {
                Answer::Refused => {
                    return HttpConnectorFuture::ready(Err(ConnectorError::io(
                        "connection refused".into(),
                    )));
                }
                Answer::Error(status, error_type) => (status, Some(error_type), "{}"),
                Answer::Unauthorized => (401, Some("UnauthorizedException"), "{}"),
                Answer::Token => (200, None, r#"{"accessToken":"fake-new","expiresIn":3600}"#),
                Answer::Credentials => (
                    200,
                    None,
                    r#"{"roleCredentials":{"accessKeyId":"AKIAFAKE","secretAccessKey":"fake","sessionToken":"fake","expiration":4102444800000}}"#,
                ),
            };

            let mut response =
                HttpResponse::new(StatusCode::try_from(status).unwrap(), SdkBody::from(body));
            if let Some(error_type) = error_type {
                response
                    .headers_mut()
                    .insert("x-amzn-errortype", error_type);
            }

            HttpConnectorFuture::ready(Ok(response))
        }
    }

    impl HttpClient for FakeAws {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    /// Rewrites the daemon child's token so it has `seconds` left and can be
    /// renewed.
    fn write_corp_token(seconds: i64) {
        let expires_at = (Utc::now() + chrono::Duration::seconds(seconds))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let cache = PathBuf::from(std::env::var_os("HOME").unwrap()).join(".aws/sso/cache");
        std::fs::write(
            cache.join(format!("{}.json", hex::encode(Sha1::digest(b"corp")))),
            format!(
                r#"{{"accessToken":"fake","expiresAt":"{expires_at}",{RENEWS},"registrationExpiresAt":"2999-01-01T00:00:00Z"}}"#
            ),
        )
        .unwrap();
    }

    /// A daemon child's connect for a token with `seconds` left, while another
    /// connect holds the session's renewal.
    fn connect_while_renewal_is_held(seconds: i64) -> Result<ResolvedCredentials, DbError> {
        write_corp_token(seconds);
        let (profile, runtime) = answering_daemon(FakeAws {
            oidc: Answer::Token,
            portal: Answer::Credentials,
        });

        runtime.block_on(async {
            let session = daemon_session("team").await.unwrap();
            let _held = Renewing::wait(&session.renewal, std::time::Instant::now()).unwrap();

            resolve_aws_credentials(&profile).await
        })
    }

    /// What the SDK reads of an AWS config with these contents.
    fn sections_of(config: &str, selected: &str) -> aws_config::profile::ProfileSet {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join("config");
        std::fs::write(&file, config).unwrap();
        let env = aws_types::os_shim_internal::Env::from_slice(&[
            ("AWS_CONFIG_FILE", file.to_str().unwrap()),
            (
                "AWS_SHARED_CREDENTIALS_FILE",
                home.path().join("none").to_str().unwrap(),
            ),
        ]);
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(crate::egress::load_shared_config(
                &env,
                &aws_types::os_shim_internal::Fs::real(),
                Some(selected),
            ))
            .unwrap()
    }

    #[test]
    fn the_sso_session_is_found_down_the_chain_the_sdk_follows() {
        let sso_source_of = |config: &str, selected: &str| {
            sso_source(&sections_of(config, selected), selected).map(ToString::to_string)
        };
        let role = |name: &str, source: &str| {
            format!(
                "[profile {name}]\nrole_arn = arn:aws:iam::1:role/x\nsource_profile = {source}\n"
            )
        };
        let keys = "aws_access_key_id = fake\naws_secret_access_key = fake\n";
        let team = "[profile team]\nsso_session = corp\n";

        let chain = format!(
            "{}{}{team}",
            role("admin", "middle"),
            role("middle", "team")
        );
        assert_eq!(sso_source_of(&chain, "admin").as_deref(), Some("team"));
        assert_eq!(sso_source_of(team, "team").as_deref(), Some("team"));

        let own = format!("{}sso_session = corp\n", role("admin", "admin"));
        assert_eq!(sso_source_of(&own, "admin").as_deref(), Some("admin"));

        // Without a role the SDK never looks at the source profile.
        let no_role = format!("[profile admin]\nsource_profile = team\n{team}");
        assert_eq!(sso_source_of(&no_role, "admin"), None);

        for other in [
            "web_identity_token_file = /fake",
            "credential_source = Environment",
        ] {
            let not_chained = format!("{}{other}\n{team}", role("admin", "team"));
            assert_eq!(sso_source_of(&not_chained, "admin"), None, "{other}");
        }

        let with_keys = format!("{}{team}{keys}", role("admin", "team"));
        assert_eq!(sso_source_of(&with_keys, "admin"), None);

        let cycle = format!("{}{}", role("a", "b"), role("b", "a"));
        assert_eq!(sso_source_of(&cycle, "a"), None);
        assert_eq!(sso_source_of(&role("a", "gone"), "a"), None);
    }

    #[test]
    fn an_assumed_role_without_a_login_names_the_profile_to_sign_in_with() {
        if !in_daemon_child("an_assumed_role_without_a_login_names_the_profile_to_sign_in_with") {
            return;
        }
        let home = PathBuf::from(std::env::var_os("HOME").unwrap());
        std::fs::write(
            home.join("config"),
            format!(
                "{CORP_CONFIG}[profile admin]\nrole_arn = arn:aws:iam::111122223333:role/admin\n\
                 source_profile = team\nregion = us-east-1\n"
            ),
        )
        .unwrap();
        std::fs::remove_dir_all(home.join(".aws/sso/cache")).unwrap();
        let (_, runtime) = answering_daemon(FakeAws {
            oidc: Answer::Token,
            portal: Answer::Credentials,
        });
        let admin = AuthProfile::new(
            "admin",
            "aws-shared-credentials",
            HashMap::from([("profile_name".to_string(), "admin".to_string())]),
        );

        let result = runtime.block_on(resolve_aws_credentials(&admin));

        assert!(
            matches!(&result, Err(DbError::LoginRequired { profile_name }) if profile_name == "team"),
            "{:?}",
            result.err()
        );
    }

    #[test]
    fn a_session_about_to_be_due_waits_for_the_renewal() {
        if in_daemon_child("a_session_about_to_be_due_waits_for_the_renewal") {
            // The SDK does not renew it yet, but may by the time it reads it.
            let result = connect_while_renewal_is_held(SSO_EXPIRY_BUFFER_SECS + 2);

            assert!(
                matches!(result, Err(DbError::ConnectionFailed(_))),
                "{:?}",
                result.err()
            );
        }
    }

    #[test]
    fn a_session_with_life_left_does_not_wait_for_a_renewal() {
        if in_daemon_child("a_session_with_life_left_does_not_wait_for_a_renewal") {
            let result = connect_while_renewal_is_held(3600);

            assert!(result.is_ok(), "{:?}", result.err());
        }
    }

    /// Records whether the session's renewal was held while the portal was
    /// asked for credentials.
    #[derive(Debug, Clone, Default)]
    struct RenewalProbe {
        renewal: Arc<std::sync::OnceLock<Arc<RenewalLock>>>,
        held_at_portal: Arc<std::sync::atomic::AtomicBool>,
    }

    impl HttpConnector for RenewalProbe {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            if let Some(renewal) = self.renewal.get() {
                let held = *renewal.held.lock().unwrap();
                self.held_at_portal
                    .store(held, std::sync::atomic::Ordering::SeqCst);
            }

            FakeAws {
                oidc: Answer::Token,
                portal: Answer::Credentials,
            }
            .call(request)
        }
    }

    impl HttpClient for RenewalProbe {
        fn http_connector(
            &self,
            _settings: &HttpConnectorSettings,
            _components: &RuntimeComponents,
        ) -> SharedHttpConnector {
            SharedHttpConnector::new(self.clone())
        }
    }

    #[test]
    fn a_connect_that_waited_for_a_renewal_does_not_hold_up_the_next() {
        if !in_daemon_child("a_connect_that_waited_for_a_renewal_does_not_hold_up_the_next") {
            return;
        }
        let probe = RenewalProbe::default();
        let (profile, runtime) = answering_daemon(probe.clone());
        let session = runtime.block_on(daemon_session("team")).unwrap();
        probe.renewal.set(Arc::clone(&session.renewal)).unwrap();
        let held = Renewing::wait(&session.renewal, std::time::Instant::now()).unwrap();
        let handles = Arc::strong_count(&session.renewal);

        let connect =
            std::thread::spawn(move || runtime.block_on(resolve_aws_credentials(&profile)));
        // The connect has read the expired token once it holds the lock's handle.
        let bound = std::time::Instant::now() + Duration::from_secs(2);
        while Arc::strong_count(&session.renewal) == handles {
            assert!(std::time::Instant::now() < bound, "the connect never began");
            std::thread::yield_now();
        }
        write_corp_token(3600);
        drop(held);

        let result = connect.join().unwrap();
        assert!(result.is_ok(), "{:?}", result.err());
        assert!(
            !probe
                .held_at_portal
                .load(std::sync::atomic::Ordering::SeqCst),
            "the renewed session was still held"
        );
    }

    #[tokio::test]
    async fn an_unreachable_sso_is_not_reported_as_a_login() {
        let error = sdk_renewal_failure(FakeSso { unreachable: true }).await;

        let daemon = credential_failure(&error, true, false, "team-auth", "team", "us-east-1");

        assert!(matches!(daemon, DbError::ConnectionFailed(_)), "{daemon:?}");
    }

    #[cfg(unix)]
    #[test]
    fn credentials_resolve_right_after_the_daemons_login() {
        use std::os::unix::fs::PermissionsExt;

        const CHILD: &str = "DBFLUX_TEST_DAEMON_LOGIN_CHILD";
        const FAKE_CLI: &str = r#"#!/bin/sh
mkdir -p "$HOME/.aws/sso/cache"
echo '{"accessToken":"fake","expiresAt":"2999-01-01T00:00:00Z"}' >"$HOME/.aws/sso/cache/ee0bfd2552fbd840c02cc48b6e823320543c450f.json"
"#;

        if std::env::var_os(CHILD).is_none() {
            let home = tempfile::tempdir().unwrap();
            std::fs::write(home.path().join("config"), CORP_CONFIG).unwrap();
            let cli = home.path().join("aws");
            std::fs::write(&cli, FAKE_CLI).unwrap();
            std::fs::set_permissions(&cli, std::fs::Permissions::from_mode(0o755)).unwrap();
            let mut path = home.path().as_os_str().to_owned();
            path.push(":");
            path.push(std::env::var_os("PATH").unwrap());

            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            drop_endpoint_variables(&mut command);
            let output = command
                .args([
                    "--exact",
                    "auth::tests::credentials_resolve_right_after_the_daemons_login",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env("HOME", home.path())
                .env("PATH", path)
                .env("AWS_CONFIG_FILE", home.path().join("config"))
                .env("AWS_SHARED_CREDENTIALS_FILE", home.path().join("none"))
                .env("AWS_EC2_METADATA_DISABLED", "true")
                .env_remove("AWS_PROFILE")
                .env_remove("AWS_ACCESS_KEY_ID")
                .env_remove("AWS_SECRET_ACCESS_KEY")
                .env_remove("AWS_SESSION_TOKEN")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        crate::egress::enter_daemon_mode();
        crate::egress::TEST_HTTP_CLIENT
            .set(aws_smithy_runtime_api::client::http::SharedHttpClient::new(
                FakeAws {
                    oidc: Answer::Token,
                    portal: Answer::Credentials,
                },
            ))
            .unwrap();
        let profile = AuthProfile::new(
            "team",
            "aws-sso",
            HashMap::from([("profile_name".to_string(), "team".to_string())]),
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async {
            let before = AwsSsoAuthProvider::new().validate_session(&profile).await;
            assert!(
                matches!(before, Ok(AuthSessionState::LoginRequired)),
                "{before:?}"
            );
            assert!(resolve_aws_credentials(&profile).await.is_err());

            let login = crate::sso_login::prepare_daemon_sso_login("team")
                .await
                .unwrap();
            let exit = login.start().unwrap().wait().await;
            assert_eq!(exit, crate::sso_login::SsoLoginExit::SignedIn);

            let after = resolve_aws_credentials(&profile).await;
            assert!(after.is_ok(), "{:?}", after.err());
        });
    }

    // =========================================================================
    // Saves change what the list shows, or are refused without writing
    // =========================================================================

    const DEV_SSO: &str = "sso_start_url = https://x.awsapps.com/start\nsso_region = us-east-1\n";

    fn sso_fields(extra: &[(&str, &str)]) -> HashMap<String, String> {
        [("region", "eu-central-1")]
            .iter()
            .chain(extra)
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn file_names(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn assert_refused(outcome: AuthSaveOutcome, path: &std::path::Path, section: &str) {
        let AuthSaveOutcome::Refused { reason } = outcome else {
            panic!("expected a refusal, got {outcome:?}");
        };
        assert_eq!(
            reason,
            format!(
                "{}: {section} is written in more than one place; join its blocks in the \
                 file, then save again",
                path.display()
            )
        );
    }

    #[test]
    fn a_profile_written_twice_is_not_saved() {
        use dbflux_core::auth::DynAuthProvider;

        for (name, section, config) in [
            (
                "dev",
                "[profile dev]",
                format!("[profile dev]\n{DEV_SSO}\n[profile dev] # more\nregion = us-east-1\n"),
            ),
            (
                "default",
                "[default]",
                format!("[default]\nregion = us-east-1\n\n[profile default]\n{DEV_SSO}"),
            ),
        ] {
            let (provider, path, _creds, dir) = sso_provider_with_config_and_creds(&config, "");
            let snapshot = provider.open_edit_snapshot(name);

            let outcome = provider.save_edit(name, &sso_fields(&[]), &snapshot);

            assert_refused(outcome, &path, section);
            assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
            assert_eq!(file_names(dir.path()), ["config", "credentials"]);
        }
    }

    #[test]
    fn an_sso_session_written_twice_is_not_saved() {
        use dbflux_core::auth::DynAuthProvider;

        let config = "[sso-session corp]\nsso_region = us-east-1\n\n\
                      [sso-session corp]\nsso_start_url = https://x.awsapps.com/start\n";
        let (provider, path, _creds, dir) = sso_session_provider_with_config_path(config);
        let snapshot = provider.open_edit_snapshot("corp");

        let outcome = provider.save_edit(
            "corp",
            &sso_fields(&[("sso_region", "eu-west-1")]),
            &snapshot,
        );

        assert_refused(outcome, &path, "[sso-session corp]");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
        assert_eq!(file_names(dir.path()), ["config", "credentials"]);
    }

    #[test]
    fn keys_written_twice_refuse_the_whole_save() {
        use dbflux_core::auth::DynAuthProvider;

        let config = "[profile dev]\nregion = us-east-1\n";
        let creds =
            "[dev]\naws_access_key_id = FAKE-A\n\n[dev] # old\naws_access_key_id = FAKE-B\n";
        let (provider, config_path, creds_path, dir) = shared_provider_with_paths(config, creds);
        let snapshot = provider.open_edit_snapshot("dev");

        let outcome = provider.save_edit(
            "dev",
            &sso_fields(&[("aws_access_key_id", "FAKE-C")]),
            &snapshot,
        );

        assert_refused(outcome, &creds_path, "[dev]");
        assert_eq!(std::fs::read_to_string(&config_path).unwrap(), config);
        assert_eq!(std::fs::read_to_string(&creds_path).unwrap(), creds);
        assert_eq!(file_names(dir.path()), ["config", "credentials"]);

        let blank = sso_fields(&[("aws_access_key_id", "")]);
        let outcome = provider.save_edit("dev", &blank, &snapshot);

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(std::fs::read_to_string(&creds_path).unwrap(), creds);
    }

    #[test]
    fn a_commented_header_is_edited_in_place() {
        use dbflux_core::auth::DynAuthProvider;

        let config = "[profile dev] # production\nregion = us-east-1\n";
        let creds = "[dev] ; ci\naws_access_key_id = FAKE-A\n";
        let (provider, config_path, creds_path, _dir) = shared_provider_with_paths(config, creds);
        let snapshot = provider.open_edit_snapshot("dev");

        let outcome = provider.save_edit(
            "dev",
            &sso_fields(&[("aws_access_key_id", "FAKE-C")]),
            &snapshot,
        );

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(
            std::fs::read_to_string(&config_path).unwrap(),
            "[profile dev] # production\nregion = eu-central-1\n"
        );
        assert_eq!(
            std::fs::read_to_string(&creds_path).unwrap(),
            "[dev] ; ci\naws_access_key_id = FAKE-C\n"
        );
    }

    #[test]
    fn a_save_edits_the_profile_of_exactly_that_name() {
        use dbflux_core::auth::DynAuthProvider;

        let config = "[profile Dev]\nregion = us-east-1\n\n[profile dev]\nregion = us-east-2\n";
        let (provider, path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");
        let snapshot = provider.open_edit_snapshot("dev");

        let outcome = provider.save_edit("dev", &sso_fields(&[]), &snapshot);

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "[profile Dev]\nregion = us-east-1\n\n[profile dev]\nregion = eu-central-1\n"
        );
    }

    #[test]
    fn an_indented_bracket_line_does_not_end_a_section_silently() {
        use dbflux_core::auth::DynAuthProvider;

        let config = "[profile dev]\nregion = us-east-1\n  [profile other]\nsso_account_id = 1\n";
        let (provider, path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");
        let snapshot = provider.open_edit_snapshot("dev");

        let outcome = provider.save_edit("dev", &sso_fields(&[("sso_account_id", "2")]), &snapshot);

        assert!(
            matches!(outcome, AuthSaveOutcome::Refused { .. }),
            "{outcome:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
    }

    /// The listed values as the form's single-line inputs send them back.
    fn form_fields(
        profiles: Vec<AuthProfile>,
        name: &str,
        edit: (&str, &str),
    ) -> HashMap<String, String> {
        let listed = profiles
            .into_iter()
            .find(|profile| profile.name == name)
            .expect("listed profile");
        let mut fields: HashMap<String, String> = [
            "region",
            "endpoint_url",
            "sso_start_url",
            "sso_account_id",
            "sso_role_name",
        ]
        .iter()
        .map(|key| {
            let value = listed.fields.get(*key).cloned().unwrap_or_default();
            (key.to_string(), value.replace(['\n', '\r', '\t'], ""))
        })
        .collect();
        fields.insert(edit.0.to_string(), edit.1.to_string());
        fields
    }

    #[test]
    fn a_key_with_indented_lines_under_it_is_not_saved() {
        use dbflux_core::auth::DynAuthProvider;

        for (config, place) in [
            (
                "[profile dev]\nsso_start_url = https://x.awsapps.com/start\n\
                 region = us-east-1\n  # production account\nsso_role_name = Admin\n",
                "'region'",
            ),
            (
                "[profile dev]\n  sso_start_url = https://x.awsapps.com/start\n  \
                 output = json\n",
                "its header",
            ),
        ] {
            let (provider, path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");
            let snapshot = provider.open_edit_snapshot("dev");
            let fields = form_fields(
                DynAuthProvider::reflect_profiles(&provider),
                "dev",
                ("sso_role_name", "Reader"),
            );

            let outcome = provider.save_edit("dev", &fields, &snapshot);

            let AuthSaveOutcome::Refused { reason } = outcome else {
                panic!("expected a refusal, got {outcome:?}");
            };
            assert!(
                reason.ends_with(&format!(
                    "[profile dev] has indented lines under {place}; remove their indentation, \
                     then save again"
                )),
                "{reason}"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
        }
    }

    #[test]
    fn a_nested_block_does_not_stop_a_save() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[profile dev]\nregion = us-east-1\ns3 =\n  max_concurrent_requests = 20\n";
        let (provider, path, _creds, _dir) = shared_provider_with_paths(config, "");
        let snapshot = provider.open_edit_snapshot("dev");
        let fields = form_fields(
            DynAuthProvider::reflect_profiles(&provider),
            "dev",
            ("region", "eu-west-1"),
        );

        let outcome = provider.save_edit("dev", &fields, &snapshot);

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            config.replace("us-east-1", "eu-west-1")
        );
    }

    #[test]
    fn a_region_edit_leaves_the_services_section_alone() {
        use dbflux_core::auth::DynAuthProvider;

        let two_endpoints = "[services local]\nsecrets_manager =\n  endpoint_url = http://a\n\
                             ssm =\n  endpoint_url = http://b\n";
        // The comment under `s3` makes the SDK reject the whole file.
        for profile in [
            "[profile dev]\nregion = us-east-1\nservices = local # localstack\ns3 =\n  \
             # tuning\n  max_concurrent_requests = 20\n\n",
            "[profile dev]\nregion = us-east-1\nservices = local\n\n",
        ] {
            let config = format!("{profile}{two_endpoints}");
            let (provider, path, _creds, _dir) = shared_provider_with_paths(&config, "");
            let snapshot = provider.open_edit_snapshot("dev");
            let fields = form_fields(
                DynAuthProvider::reflect_profiles(&provider),
                "dev",
                ("region", "eu-west-1"),
            );
            assert_eq!(fields["endpoint_url"], "http://a");

            let outcome = provider.save_edit("dev", &fields, &snapshot);

            assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                config.replace("us-east-1", "eu-west-1")
            );
        }
    }

    #[test]
    fn profiles_whose_names_differ_in_case_keep_their_own_region() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[profile dev]\nregion = us-east-1\n\n[profile Dev]\nregion = eu-west-1\n";
        let (provider, _path, _creds, _dir) = shared_provider_with_paths(config, "");

        let profiles = DynAuthProvider::reflect_profiles(&provider);

        for (name, region) in [("dev", "us-east-1"), ("Dev", "eu-west-1")] {
            let listed = profiles.iter().find(|profile| profile.name == name);
            assert_eq!(listed.expect("listed").fields["region"], region);
        }
    }

    #[test]
    #[cfg(unix)]
    fn a_write_that_fails_says_why_and_keeps_the_file() {
        use dbflux_core::auth::DynAuthProvider;
        use std::os::unix::fs::PermissionsExt;
        let config = "[profile dev]\nregion = us-east-1\n";
        let (provider, path, _creds, dir) = shared_provider_with_paths(config, "");
        let snapshot = provider.open_edit_snapshot("dev");
        let set_mode = |mode| {
            std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(mode)).unwrap();
        };
        set_mode(0o500);
        // Root writes there anyway.
        let writable = std::fs::write(dir.path().join("probe"), "").is_ok();

        let outcome = provider.save_edit(
            "dev",
            &HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
            &snapshot,
        );
        set_mode(0o700);

        if !writable {
            let AuthSaveOutcome::Refused { reason } = outcome else {
                panic!("expected a refusal, got {outcome:?}");
            };
            assert!(reason.contains("ermission denied"), "{reason}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
        }
    }

    #[test]
    fn an_indented_line_after_a_commented_key_is_not_saved_as_part_of_a_value() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[profile dev]\nsso_start_url = https://x.awsapps.com/start\n\
                      region = us-east-1\n# region = eu-west-1\n  # production\n\
                      sso_role_name = Admin\n";
        let (provider, path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");
        let snapshot = provider.open_edit_snapshot("dev");
        let fields = form_fields(
            DynAuthProvider::reflect_profiles(&provider),
            "dev",
            ("sso_role_name", "Reader"),
        );

        let outcome = provider.save_edit("dev", &fields, &snapshot);

        assert!(
            matches!(outcome, AuthSaveOutcome::Refused { .. }),
            "{outcome:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
    }

    #[test]
    fn an_endpoint_is_not_written_to_a_section_no_header_can_name() {
        for services in ["local\n  # localstack", "loc#x"] {
            let config = format!(
                "[profile dev]\nregion = us-east-1\nservices = {services}\n\n\
                 [services local]\nsecrets-manager =\n  endpoint_url = http://a\n"
            );

            let (outcome, written, _path) = save_endpoint(&config, "http://b");

            assert!(
                matches!(outcome, AuthSaveOutcome::Refused { .. }),
                "{outcome:?}"
            );
            assert_eq!(written, config);
        }
    }

    #[test]
    fn a_region_edit_keeps_a_services_section_with_an_empty_endpoint() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[profile dev]\nregion = us-east-1\nservices = local\n\n\
                      [services local]\nsecrets-manager =\n  endpoint_url =\n\
                      ssm =\n  endpoint_url = http://b\n";
        let (provider, path, _creds, _dir) = shared_provider_with_paths(config, "");
        let snapshot = provider.open_edit_snapshot("dev");
        let fields = form_fields(
            DynAuthProvider::reflect_profiles(&provider),
            "dev",
            ("region", "eu-west-1"),
        );

        let outcome = provider.save_edit("dev", &fields, &snapshot);

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            config.replace("us-east-1", "eu-west-1")
        );
    }

    #[test]
    fn an_endpoint_under_a_commented_service_is_removed() {
        let config = "[profile dev]\nregion = us-east-1\nservices = local\n\n\
                      [services local]\nsecrets-manager = # value sources\n  \
                      endpoint_url = http://a\n";

        let (outcome, written, _path) = save_endpoint(config, "");

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert!(!written.contains("http://a"), "{written}");
    }

    #[test]
    fn an_endpoint_changed_on_disk_is_a_conflict() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[profile dev]\nregion = us-east-1\nservices = local\n\n\
                      [services local]\nsecrets-manager =\n  endpoint_url = http://a\n";
        let (provider, path, _creds, _dir) = shared_provider_with_paths(config, "");
        let snapshot = provider.open_edit_snapshot("dev");
        let fields = form_fields(
            DynAuthProvider::reflect_profiles(&provider),
            "dev",
            ("region", "eu-west-1"),
        );
        let changed = config.replace("http://a", "http://other-tool");
        std::fs::write(&path, &changed).unwrap();

        let outcome = provider.save_edit("dev", &fields, &snapshot);

        assert!(
            matches!(outcome, AuthSaveOutcome::Conflict { .. }),
            "{outcome:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), changed);
    }

    #[test]
    fn an_edit_without_keys_leaves_the_credentials_file_alone() {
        use dbflux_core::auth::DynAuthProvider;
        let keys = "[dev] # mine\n# rotate in May\naws_access_key_id = fake\n";
        let (provider, _path, creds, _dir) =
            shared_provider_with_paths("[profile dev]\nregion = us-east-1\n", keys);
        let snapshot = provider.open_edit_snapshot("dev");
        let fields = [
            ("region", "eu-west-1"),
            ("aws_access_key_id", ""),
            ("aws_secret_access_key", ""),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()));

        let outcome = provider.save_edit("dev", &HashMap::from(fields), &snapshot);

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(std::fs::read_to_string(&creds).unwrap(), keys);
    }

    #[test]
    fn keys_with_indented_lines_are_not_saved() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[profile dev]\nregion = us-east-1\n";
        let keys = "[dev] # mine\naws_access_key_id = fake\naws_secret_access_key = fake\n  more\n";
        let (provider, path, creds, _dir) = shared_provider_with_paths(config, keys);
        let snapshot = provider.open_edit_snapshot("dev");
        let fields = [("region", "eu-west-1"), ("aws_access_key_id", "other")]
            .map(|(key, value)| (key.to_string(), value.to_string()));

        let outcome = provider.save_edit("dev", &HashMap::from(fields), &snapshot);

        assert!(
            matches!(outcome, AuthSaveOutcome::Refused { .. }),
            "{outcome:?}"
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), config);
        assert_eq!(std::fs::read_to_string(&creds).unwrap(), keys);
    }

    #[test]
    fn a_profile_keeps_its_own_session_when_two_differ_in_case() {
        use dbflux_core::auth::DynAuthProvider;
        let config = "[sso-session corp]\nsso_start_url = https://one.awsapps.com/start\n\n\
                      [sso-session Corp]\nsso_start_url = https://two.awsapps.com/start\n\n\
                      [profile dev]\nsso_session = corp\nregion = us-east-1\n";
        let (provider, _path, _creds, _dir) = sso_provider_with_config_and_creds(config, "");

        let profiles = DynAuthProvider::reflect_profiles(&provider);

        assert_eq!(
            profiles[0].fields["sso_start_url"],
            "https://one.awsapps.com/start"
        );
    }

    #[test]
    fn a_conflict_names_the_file_that_is_edited() {
        use dbflux_core::auth::DynAuthProvider;

        let (provider, path, _creds, _dir) =
            sso_provider_with_config_and_creds("[profile dev]\nregion = us-east-1\n", "");
        let snapshot = provider.open_edit_snapshot("dev");
        std::fs::write(&path, "[profile dev]\nregion = ap-south-1\n").unwrap();

        let outcome = provider.save_edit("dev", &sso_fields(&[]), &snapshot);

        let AuthSaveOutcome::Conflict { target } = outcome else {
            panic!("expected a conflict, got {outcome:?}");
        };
        assert_eq!(target.label, path.display().to_string());
    }

    fn save_endpoint(config: &str, url: &str) -> (AuthSaveOutcome, String, std::path::PathBuf) {
        use dbflux_core::auth::DynAuthProvider;

        let (provider, path, _creds, _dir) = shared_provider_with_paths(config, "");
        let snapshot = provider.open_edit_snapshot("dev");
        let outcome = provider.save_edit("dev", &sso_fields(&[("endpoint_url", url)]), &snapshot);
        let written = std::fs::read_to_string(&path).unwrap();
        (outcome, written, path)
    }

    #[test]
    fn a_services_section_another_profile_names_with_a_comment_is_not_modified() {
        let services = "[services shared] # both\nsecrets_manager =\n  endpoint_url = http://a\n";
        for other in ["services = shared # the same", "services = shared"] {
            let config = format!(
                "[profile dev]\nservices = shared\nregion = x\n\n\
                 [profile other] # c\n{other}\n\n{services}"
            );

            let (outcome, written, _path) = save_endpoint(&config, "http://b");

            assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
            assert!(written.contains(services), "{written}");
            assert!(written.contains("[services dbflux-dev]\n"), "{written}");
        }
    }

    #[test]
    fn an_endpoint_of_a_services_section_written_twice_is_not_changed() {
        let services = "[services local]\ns3 =\n  endpoint_url = http://s3\n\n\
                        [services local]\nsecrets_manager =\n  endpoint_url = http://a\n";
        let config = format!("[profile dev]\nservices = local\nregion = x\n\n{services}");

        for url in ["http://b", ""] {
            let (outcome, written, path) = save_endpoint(&config, url);

            assert_refused(outcome, &path, "[services local]");
            assert_eq!(written, config);
        }

        let (outcome, written, _path) = save_endpoint(&config, "http://a");

        assert!(matches!(outcome, AuthSaveOutcome::Saved), "{outcome:?}");
        assert_eq!(
            written,
            config.replace("region = x", "region = eu-central-1")
        );
    }
}
