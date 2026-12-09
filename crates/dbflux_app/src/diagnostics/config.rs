use dbflux_core::access::AccessKind;
use dbflux_core::{ConnectionProfile, SuggestedFix};

pub(super) const PROXY_AND_SSH_CONFLICT: &str =
    "Cannot use proxy and SSH tunnel simultaneously on the same connection";

/// Consistency rules of the profile, the same ones the connect path enforces.
pub(super) fn validate_profile(profile: &ConnectionProfile) -> Result<(), (String, SuggestedFix)> {
    let uses_proxy = profile.proxy_profile_id.is_some()
        || matches!(profile.access_kind, Some(AccessKind::Proxy { .. }));
    let uses_ssh = profile.config.has_ssh_tunnel()
        || matches!(profile.access_kind, Some(AccessKind::Ssh { .. }));

    if uses_proxy && uses_ssh {
        return Err((
            PROXY_AND_SSH_CONFLICT.to_string(),
            SuggestedFix::CheckConfiguration,
        ));
    }

    Ok(())
}

pub(super) fn access_kind_of(profile: &ConnectionProfile) -> AccessKind {
    profile.access_kind.clone().unwrap_or(AccessKind::Direct)
}
