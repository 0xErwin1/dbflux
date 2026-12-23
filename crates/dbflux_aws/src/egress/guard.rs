//! What strict egress refuses before any AWS call is made.
//!
//! An AWS driver in daemon mode reaches the service over verified TLS, through
//! the hop its profile names. Three inputs could still send the traffic
//! somewhere else, or run something that is not the HTTP client:
//!
//! - an endpoint override that is not a public https host name: plain http,
//!   an IP literal, `localhost`. They are how a request reaches the metadata
//!   service, a local socket or another host's loopback;
//! - an endpoint that arrives through the environment (`AWS_ENDPOINT_URL*`) or
//!   the shared config (`endpoint_url`, a `services` section), which no
//!   profile in the daemon's store wrote and no operator reviewed;
//! - a credential source that bypasses the HTTP client: `credential_process`
//!   runs a command from the config file.

use std::collections::HashSet;
use std::fmt;

use aws_config::profile::ProfileSet;
use dbflux_egress_http::client::Url;
use dbflux_egress_http::is_metadata_endpoint;

/// A setting the daemon refuses to serve under strict egress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EgressRefusal {
    /// The endpoint is not a URI with an https scheme and a host.
    EndpointNotHttps { endpoint: String },
    /// Relaxed egress: the endpoint is not an http or https URL with a host.
    EndpointNotUrl,
    /// Relaxed egress: the host is a link-local or instance-metadata address.
    EndpointIsMetadata { host: String },
    /// The endpoint carries credentials in its authority.
    EndpointHasUserInfo,
    /// The host is an IP literal, in any notation, or names the local machine.
    EndpointHostIsLocal { host: String },
    /// An endpoint override the environment supplies.
    EndpointFromEnvironment { variable: String },
    /// An endpoint override the shared config supplies.
    EndpointFromSharedConfig { profile: String, key: &'static str },
    /// A credential source that runs a command.
    CredentialProcess { profile: String },
    /// The shared config could not be read to check it.
    SharedConfigUnreadable { reason: String },
}

impl fmt::Display for EgressRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndpointNotHttps { endpoint } => write!(
                formatter,
                "the endpoint '{endpoint}' is refused in daemon mode: it must be an https URL, \
                 because the daemon only talks to a service over verified TLS"
            ),
            Self::EndpointNotUrl => formatter.write_str(
                "the endpoint is refused in daemon mode: it must be an http or https URL with a \
                 host",
            ),
            Self::EndpointIsMetadata { host } => write!(
                formatter,
                "the endpoint host '{host}' is refused in daemon mode: it is a link-local or \
                 instance-metadata address"
            ),
            Self::EndpointHasUserInfo => formatter.write_str(
                "the endpoint is refused in daemon mode: it must not carry a user name or \
                 password",
            ),
            Self::EndpointHostIsLocal { host } => write!(
                formatter,
                "the endpoint host '{host}' is refused in daemon mode: an IP address, \
                 `localhost` or a host of this machine cannot be verified as an AWS service, so \
                 use the service's DNS name"
            ),
            Self::EndpointFromEnvironment { variable } => write!(
                formatter,
                "the environment variable {variable} is refused in daemon mode: an endpoint \
                 must come from the profile, where it is reviewed, never from the daemon's \
                 environment"
            ),
            Self::EndpointFromSharedConfig { profile, key } => write!(
                formatter,
                "the AWS shared config profile '{profile}' sets '{key}', which is refused in \
                 daemon mode: an endpoint must come from the DBFlux profile, never from \
                 ~/.aws"
            ),
            Self::CredentialProcess { profile } => write!(
                formatter,
                "the AWS shared config profile '{profile}' gets its credentials from \
                 `credential_process`, which is refused in daemon mode: it runs a command \
                 outside the verified HTTP client; use SSO, a role, a web identity or static \
                 keys"
            ),
            Self::SharedConfigUnreadable { reason } => write!(
                formatter,
                "the AWS shared config could not be checked for daemon mode: {reason}"
            ),
        }
    }
}

impl std::error::Error for EgressRefusal {}

/// Checks an endpoint override a profile carries.
pub fn check_endpoint(endpoint: &str) -> Result<(), EgressRefusal> {
    let not_https = || EgressRefusal::EndpointNotHttps {
        endpoint: endpoint.to_string(),
    };
    let uri: http::Uri = endpoint.trim().parse().map_err(|_| not_https())?;
    if uri.scheme_str() != Some("https") {
        return Err(not_https());
    }
    let authority = uri.authority().ok_or_else(not_https)?;
    if authority.as_str().contains('@') {
        return Err(EgressRefusal::EndpointHasUserInfo);
    }
    let host = uri.host().ok_or_else(not_https)?;
    if host_is_local(host) {
        return Err(EgressRefusal::EndpointHostIsLocal {
            host: host.to_string(),
        });
    }
    Ok(())
}

/// Checks an endpoint override under relaxed egress: `http://`, addresses and
/// this machine are accepted, credentials and metadata addresses are not.
pub(super) fn check_relaxed_endpoint(endpoint: &str) -> Result<(), EgressRefusal> {
    let uri: http::Uri = endpoint
        .trim()
        .parse()
        .map_err(|_| EgressRefusal::EndpointNotUrl)?;
    if uri
        .authority()
        .is_some_and(|authority| authority.as_str().contains('@'))
    {
        return Err(EgressRefusal::EndpointHasUserInfo);
    }
    // The URL parser normalizes the spellings of an IPv4 address a resolver
    // accepts, which `http::Uri` keeps as written.
    let url = Url::parse(endpoint.trim()).map_err(|_| EgressRefusal::EndpointNotUrl)?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(EgressRefusal::EndpointNotUrl);
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(EgressRefusal::EndpointHasUserInfo);
    }
    let host = url.host_str().ok_or(EgressRefusal::EndpointNotUrl)?;
    if is_metadata_endpoint(&url) {
        return Err(EgressRefusal::EndpointIsMetadata {
            host: host.to_string(),
        });
    }
    Ok(())
}

/// Whether `host` is an address or names this machine.
///
/// A resolver accepts spellings `IpAddr` does not (`2130706433`, `0x7f.1`), so
/// the test is on the shape of a name, not on a parse: a DNS name always ends
/// in a label that is not a number.
fn host_is_local(host: &str) -> bool {
    let host = host.trim_end_matches('.');
    if host.starts_with('[') || host.parse::<std::net::IpAddr>().is_ok() {
        return true;
    }
    let lowered = host.to_ascii_lowercase();
    if lowered == "localhost" || lowered.ends_with(".localhost") {
        return true;
    }
    let last_label = lowered.rsplit('.').next().unwrap_or_default();
    let numeric = !last_label.is_empty() && last_label.bytes().all(|byte| byte.is_ascii_digit());
    let hexadecimal = last_label
        .strip_prefix("0x")
        .is_some_and(|digits| digits.bytes().all(|byte| byte.is_ascii_hexdigit()));
    numeric || hexadecimal || lowered.is_empty()
}

/// Refuses an endpoint override in the environment. `names` are the names of
/// the variables the process has.
pub fn check_environment<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Result<(), EgressRefusal> {
    for name in names {
        if name.to_ascii_uppercase().starts_with("AWS_ENDPOINT_URL") {
            return Err(EgressRefusal::EndpointFromEnvironment {
                variable: name.to_string(),
            });
        }
    }
    Ok(())
}

/// The shared-config keys that move traffic or run a command.
const ENDPOINT_KEYS: [&str; 2] = ["endpoint_url", "services"];

/// Refuses an endpoint override in the profile the SDK will use and in every
/// profile it chains to through `source_profile`, and a `credential_process`
/// in any profile the credential chain would actually reach.
///
/// The chain follows the SDK's own resolution: a profile with `role_arn` hands
/// over to its `source_profile`, a source profile that has static keys ends the
/// chain, and a profile that is a web identity, SSO, login or `credential_source`
/// never runs a command. `credentials_in_environment` says that the default
/// chain stops at `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`, which it reads
/// before any profile, so the profile's commands are never reached.
pub fn check_shared_config(
    sections: &ProfileSet,
    credentials_in_environment: bool,
) -> Result<(), EgressRefusal> {
    let mut pending = vec![(sections.selected_profile().to_string(), true)];
    let mut seen = HashSet::new();
    while let Some((name, mut live)) = pending.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let Some(profile) = sections.get_profile(&name) else {
            continue;
        };
        let first = seen.len() == 1;
        if first && credentials_in_environment {
            live = false;
        }
        if live && !first && has_static_keys(profile) {
            live = false;
        }
        let hands_over = profile.get("role_arn").is_some();
        if live && !hands_over {
            if profile.get("credential_process").is_some() && !names_another_source(profile) {
                return Err(EgressRefusal::CredentialProcess { profile: name });
            }
            live = false;
        }
        for key in ENDPOINT_KEYS {
            if profile.get(key).is_some() {
                return Err(EgressRefusal::EndpointFromSharedConfig { profile: name, key });
            }
        }
        if let Some(source) = profile.get("source_profile") {
            pending.push((source.to_string(), live));
        }
    }
    Ok(())
}

fn has_static_keys(profile: &aws_config::profile::Profile) -> bool {
    profile.get("aws_access_key_id").is_some() && profile.get("aws_secret_access_key").is_some()
}

/// Whether the SDK resolves this profile from a source that is tried before
/// `credential_process`: a named `credential_source`, a web identity token,
/// SSO or a login session.
fn names_another_source(profile: &aws_config::profile::Profile) -> bool {
    [
        "credential_source",
        "web_identity_token_file",
        "sso_session",
        "sso_start_url",
        "login_session",
    ]
    .into_iter()
    .any(|key| profile.get(key).is_some())
}
