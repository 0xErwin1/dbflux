//! MONGODB-AWS authenticates each socket against Atlas using the SDK credential chain.
use dbflux_core::{
    AccessKind, AuthProfile, ConnectionProfile, DbConfig, DbError, GeneratedPassword,
};
use mongodb::options::{ConnectionString, Credential, HostInfo, ServerAddress, Tls};

pub(super) struct MongoIam;

pub(super) fn requested(uri: &str) -> bool {
    uri.split_once('?').is_some_and(|(_, query)| {
        query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .any(|(key, value)| {
                key.eq_ignore_ascii_case("authMechanism")
                    && urlencoding::decode(value).is_ok_and(|v| v == "MONGODB-AWS")
            })
    })
}

/// Whether connecting with `uri` signs in with an identity this machine holds.
/// It reads the URI as the client does; one the client refuses counts when it
/// names such a mechanism.
pub(super) fn uses_machine_credentials(uri: &str) -> bool {
    const MECHANISMS: [&str; 3] = ["MONGODB-AWS", "MONGODB-OIDC", "GSSAPI"];

    if requested(uri) {
        return true;
    }
    match ConnectionString::parse(uri) {
        Ok(parsed) => parsed
            .credential
            .and_then(|credential| credential.mechanism)
            .is_some_and(|mechanism| MECHANISMS.contains(&mechanism.as_str())),
        Err(_) => {
            let decoded = urlencoding::decode(uri)
                .map(|decoded| decoded.to_ascii_uppercase())
                .unwrap_or_else(|_| uri.to_ascii_uppercase());
            MECHANISMS
                .iter()
                .any(|mechanism| decoded.contains(mechanism))
        }
    }
}

pub(super) fn profile_uri(profile: &ConnectionProfile) -> Option<&str> {
    match &profile.config {
        DbConfig::MongoDB {
            use_uri: true,
            uri: Some(uri),
            ..
        } if requested(uri) => Some(uri),
        _ => None,
    }
}

fn invalid(message: &str) -> DbError {
    DbError::InvalidProfile(message.into())
}

fn require_direct(profile: &ConnectionProfile) -> Result<(), DbError> {
    if !matches!(profile.access_kind, None | Some(AccessKind::Direct))
        || profile.proxy_profile_id.is_some()
        || profile.config.has_ssh_tunnel()
        || profile.runtime.tunnel_port.is_some()
    {
        return Err(invalid(
            "MongoDB IAM requires Direct access to the cluster.",
        ));
    }
    Ok(())
}

/// Without a provider and without keys of its own, the MongoDB driver loads the
/// SDK's default chain itself, which can run `credential_process` and ignores
/// the daemon's egress rules. A daemon gives it the checked chain instead; the
/// desktop keeps the driver's behavior.
pub(super) fn bind_daemon_credentials(credential: &mut Credential) {
    #[cfg(feature = "aws")]
    if dbflux_aws::egress::is_daemon_mode()
        && credential
            .mechanism
            .as_ref()
            .is_some_and(|mechanism| mechanism.as_str() == "MONGODB-AWS")
        && credential.aws_credential_provider.is_none()
        && credential.username.is_none()
    {
        credential.aws_credential_provider = Some(dbflux_aws::default_chain_credentials());
    }
    #[cfg(not(feature = "aws"))]
    let _unused = credential;
}

/// Validate before saving; at connect time also enforce the access method and attach the
/// selected SDK provider before the MongoDB driver resolves DNS and opens its pool.
pub(super) fn parse(
    uri: &str,
    profile: Option<&ConnectionProfile>,
) -> Result<ConnectionString, DbError> {
    if let Some(profile) = profile {
        require_direct(profile)?;
    }
    if !cfg!(feature = "aws") {
        return Err(invalid(
            "MongoDB IAM requires a DBFlux build with AWS support.",
        ));
    }
    // The sync form runs this before saving, including for SRV URIs. DNS is resolved at connect.
    let mut parsed =
        ConnectionString::parse(uri).map_err(|_| invalid("Invalid MongoDB IAM URI."))?;
    if let HostInfo::HostIdentifiers(hosts) = &parsed.host_info
        && hosts
            .iter()
            .any(|host| !matches!(host, ServerAddress::Tcp { .. }))
    {
        return Err(invalid(
            "MongoDB IAM requires TCP endpoints for verified TLS.",
        ));
    }
    let credential = parsed
        .credential
        .as_mut()
        .filter(|c| {
            c.mechanism
                .as_ref()
                .is_some_and(|m| m.as_str() == "MONGODB-AWS")
        })
        .ok_or_else(|| invalid("Expected MONGODB-AWS."))?;
    // The driver discards userinfo with an empty username. Reject that form before persistence too.
    if uri
        .split_once('?')
        .is_some_and(|(authority, _)| authority.contains('@'))
        || credential.mechanism_properties.is_some()
        || credential
            .source
            .as_deref()
            .is_some_and(|source| source != "$external")
    {
        return Err(invalid(
            "Use MONGODB-AWS with $external and remove embedded credentials and authMechanismProperties.",
        ));
    }
    #[cfg(feature = "aws")]
    if let Some(profile) = profile.filter(|p| p.auth_profile_id.is_some()) {
        let params = &profile.runtime.auth_parameters;
        let name = params
            .get("profile_name")
            .ok_or_else(|| invalid("Resolve the selected AWS auth profile before connecting."))?;
        credential.aws_credential_provider = Some(dbflux_aws::named_profile_credentials(
            name,
            params.get("region").map(String::as_str),
        ));
    }
    bind_daemon_credentials(credential);
    // Set this before SRV discovery so a DNS TXT authSource cannot override it.
    credential.source = Some("$external".into());
    match &parsed.tls {
        Some(Tls::Enabled(options)) if options.allow_invalid_certificates != Some(true) => {}
        None if matches!(parsed.host_info, HostInfo::DnsRecord(_)) => {}
        _ => {
            return Err(invalid(
                "MongoDB IAM requires TLS with certificate and hostname verification.",
            ));
        }
    }
    Ok(parsed)
}

impl GeneratedPassword for MongoIam {
    fn bind_auth_profile(
        &self,
        profile: &mut ConnectionProfile,
        access_auth: Option<&AuthProfile>,
        _profiles: &[AuthProfile],
    ) -> Result<Option<AuthProfile>, DbError> {
        require_direct(profile)?;
        profile.runtime.auth_parameters.clear();
        let Some(id) = profile.auth_profile_id else {
            return Ok(None);
        };
        let auth = access_auth
            .filter(|p| p.id == id)
            .ok_or_else(|| invalid("The selected MongoDB IAM auth profile is unavailable."))?;
        if !auth.enabled
            || auth.dangling_origin.is_some()
            || !matches!(
                auth.provider_id.as_str(),
                "aws-sso" | "aws-shared-credentials"
            )
        {
            return Err(invalid(
                "Select an enabled AWS SSO or shared credentials profile for MongoDB IAM.",
            ));
        }
        #[cfg(feature = "aws")]
        {
            let name = dbflux_aws::aws_profile_name(auth)
                .ok_or_else(|| invalid("The selected AWS auth profile has no SDK profile name."))?;
            profile
                .runtime
                .auth_parameters
                .insert("profile_name".into(), name.into());
            if let Some(region) = auth.fields.get("region").filter(|r| !r.trim().is_empty()) {
                profile
                    .runtime
                    .auth_parameters
                    .insert("region".into(), region.clone());
            }
            Ok(None)
        }
        #[cfg(not(feature = "aws"))]
        Err(invalid(
            "MongoDB IAM requires a DBFlux build with AWS support.",
        ))
    }

    fn remote_endpoint(&self, profile: &ConnectionProfile) -> Result<(String, u16), DbError> {
        let uri = profile_uri(profile).ok_or_else(|| invalid("Expected a MongoDB IAM URI."))?;
        // Direct access does not forward this address; MongoDB resolves the full seed list itself.
        match parse(uri, Some(profile))?.host_info {
            HostInfo::DnsRecord(host) => Ok((host, 27017)),
            HostInfo::HostIdentifiers(hosts) => match hosts.first() {
                Some(ServerAddress::Tcp { host, port }) => {
                    Ok((host.clone(), port.unwrap_or(27017)))
                }
                _ => Err(invalid("MongoDB IAM requires a TCP hostname.")),
            },
            _ => Err(invalid("Unsupported MongoDB IAM host.")),
        }
    }
}

#[cfg(test)]
mod tests;
