//! The files a copy carries as content (C5): the profile's SSH private key and
//! TLS files travel as secrets named after their kind, go into the store like
//! every other secret, and leave the stored profile with a store reference and
//! no path of the desktop.
//!
//! A path with no content beside it is the operator pointing at a file on the
//! server itself. It is kept only when the server can trust the file
//! ([`crate::daemon::carried::local_path`]); otherwise the copy is refused,
//! naming the field.

use dbflux_core::{CarriedFileKind, ConnectionProfile, MAX_CARRIED_FILE_BYTES};

use super::copy::StoreEntry;
use super::inline_access::CopyRefusal;
use crate::daemon::carried::local_path::{DaemonDirectories, validate_server_local};

fn field_label(kind: CarriedFileKind) -> &'static str {
    match kind {
        CarriedFileKind::SshPrivateKey => "the SSH tunnel's key_path",
        CarriedFileKind::TlsClientKey => "ssl_client_key_path",
        CarriedFileKind::TlsClientCert => "ssl_client_cert_path",
        CarriedFileKind::TlsRootCa => "ssl_root_cert_path",
    }
}

/// Moves the content the copy carries out of the profile's paths and refuses
/// every path the daemon cannot trust. The profile's refs are written by the
/// caller from the store entries, like every other secret.
pub(super) fn carry_files(
    profile: &mut ConnectionProfile,
    entries: &[StoreEntry],
    directories: &DaemonDirectories,
) -> Result<(), CopyRefusal> {
    if let Some(parameter) = profile.config.uri_file_parameter() {
        return Err(format!(
            "the connection URI names the file parameter '{parameter}', a path the daemon cannot \
             read; copy the connection in host and port mode, where its TLS files travel with it"
        )
        .into());
    }

    for kind in CarriedFileKind::ALL {
        let name = kind.secret_name();
        let label = field_label(kind);
        match entries.iter().find(|entry| entry.name == name) {
            Some(entry) => {
                let content = entry.value.expose();
                check_content(name, label, content)?;
                if !profile.config.supports_carried_file(kind) {
                    return Err(format!(
                        "a '{name}' secret arrived, but the profile has nothing that reads it \
                         ({label} is not part of this connection)"
                    )
                    .into());
                }
                profile.config.set_carried_file_path(kind, None);
            }
            None => {
                if let Some(path) = profile.config.carried_file_path(kind) {
                    validate_server_local(directories, kind, &path).map_err(|reason| {
                        CopyRefusal {
                            file_kind: Some(kind),
                            ..CopyRefusal::from(format!(
                                "the field '{name}' ({label}) names a file the daemon cannot \
                                 use: {reason}"
                            ))
                        }
                    })?;
                }
            }
        }
    }
    Ok(())
}

/// What the store may hold for a carried file. The reasons name the secret and
/// never quote its content.
fn check_content(name: &str, label: &str, content: &str) -> Result<(), String> {
    if content.trim().is_empty() {
        return Err(format!("the '{name}' secret for {label} is empty"));
    }
    if content.len() > MAX_CARRIED_FILE_BYTES {
        return Err(format!(
            "the '{name}' secret for {label} is {} bytes long, more than the {MAX_CARRIED_FILE_BYTES} \
             bytes a carried file may hold",
            content.len()
        ));
    }
    let trimmed = content.trim_start();
    if !trimmed.starts_with("-----BEGIN ") || !content.contains("-----END ") {
        return Err(format!(
            "the '{name}' secret for {label} is not PEM text (a file that starts with a \
             '-----BEGIN' line and ends with an '-----END' line)"
        ));
    }
    Ok(())
}
