use std::path::Path;

use dbflux_core::access::AccessKind;
use dbflux_core::{ConnectionProfile, DbConfig, SuggestedFix};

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

/// The database file of a file-based config. `None` for networked configs and
/// for an in-memory database (an empty path or `:memory:`).
fn local_database_file(config: &DbConfig) -> Option<&Path> {
    let path = match config {
        DbConfig::SQLite { path, .. } | DbConfig::DuckDB { path, .. } => path.as_path(),
        _ => return None,
    };

    let in_memory = path.as_os_str().is_empty() || path == Path::new(":memory:");
    (!in_memory).then_some(path)
}

/// A file-based database that does not exist yet. Connecting would create an
/// empty one, and diagnostics never write.
pub(super) fn missing_database_file(profile: &ConnectionProfile) -> Option<(String, SuggestedFix)> {
    let path = local_database_file(&profile.config)?;
    if path.exists() {
        return None;
    }

    Some((
        format!(
            "The database file {} does not exist. Diagnostics never create it; check the path in the connection settings.",
            path.display()
        ),
        SuggestedFix::CheckConfiguration,
    ))
}
