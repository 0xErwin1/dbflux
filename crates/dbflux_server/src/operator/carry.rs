//! The files a copy carries as content (C5): the profile's SSH private key and
//! TLS files travel as secrets named after their kind, go into the store like
//! every other secret, and leave the stored profile with a store reference and
//! no path of the desktop.
//!
//! A path with no content beside it is the operator pointing at a file on the
//! server itself. It is kept only when the server can trust the file
//! ([`crate::daemon::carried::local_path`]); otherwise the copy is refused,
//! naming the field.

use dbflux_core::{
    CarriedFileKind, ConnectionProfile, MAX_CARRIED_FILE_BYTES, ProxyKind, ProxyProfile,
};

use super::copy::StoreEntry;
use super::inline_access::CopyRefusal;
use crate::daemon::carried::local_path::{
    DaemonDirectories, read_server_proxy_ca, validate_server_local,
};
use crate::daemon::transport::{NO_USABLE_CERTIFICATE, check_proxy_ca_pem};

fn field_label(kind: CarriedFileKind) -> &'static str {
    match kind {
        CarriedFileKind::SshPrivateKey => "the SSH tunnel's key_path",
        CarriedFileKind::TlsClientKey => "ssl_client_key_path",
        CarriedFileKind::TlsClientCert => "ssl_client_cert_path",
        CarriedFileKind::TlsRootCa => "ssl_root_cert_path",
        CarriedFileKind::ProxyCa => "the proxy's ca_certificate_path",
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

    // The proxy names its CA, not the connection: see `carry_proxy_ca`.
    let config_kinds = CarriedFileKind::ALL
        .into_iter()
        .filter(|kind| *kind != CarriedFileKind::ProxyCa);
    for kind in config_kinds {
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
                    check_server_file(directories, kind, &path)?;
                }
            }
        }
    }
    Ok(())
}

/// The CA of the copied HTTPS proxy: its content goes to the store like the
/// other files, or the proxy keeps the path of a server file the daemon can
/// trust. A path on a proxy with no TLS hop is dropped.
pub(super) fn carry_proxy_ca(
    proxy: Option<&mut ProxyProfile>,
    entries: &[StoreEntry],
    directories: &DaemonDirectories,
) -> Result<(), CopyRefusal> {
    let kind = CarriedFileKind::ProxyCa;
    let name = kind.secret_name();
    let label = field_label(kind);
    let refused = |reason: String| CopyRefusal {
        file_kind: Some(kind),
        ..CopyRefusal::from(reason)
    };

    if let Some(entry) = entries.iter().find(|entry| entry.name == name) {
        let Some(proxy) = proxy.filter(|proxy| proxy.kind == ProxyKind::Https) else {
            return Err(refused(format!(
                "a '{name}' secret arrived, but the copy carries no HTTPS proxy that reads it"
            )));
        };
        let content = entry.value.expose();
        check_content(name, label, content).map_err(refused)?;
        // The parser's error quotes the content, so it is not passed on.
        check_proxy_ca_pem(content.as_bytes()).map_err(|_| {
            refused(format!(
                "the '{name}' secret for {label} {NO_USABLE_CERTIFICATE}"
            ))
        })?;
        proxy.ca_certificate_path = None;
        return Ok(());
    }

    let Some(proxy) = proxy else {
        return Ok(());
    };
    proxy.ca_certificate_path = proxy.ca_certificate_file().map(str::to_string);
    if let Some(path) = &proxy.ca_certificate_path {
        read_server_proxy_ca(directories, path)
            .and_then(|content| {
                check_proxy_ca_pem(&content)
                    .map_err(|_| format!("'{path}' {NO_USABLE_CERTIFICATE}"))
            })
            .map_err(|reason| unusable_server_file(kind, &reason))?;
    }
    Ok(())
}

/// Refuses a server path the daemon cannot trust, naming the file.
fn check_server_file(
    directories: &DaemonDirectories,
    kind: CarriedFileKind,
    path: &str,
) -> Result<(), CopyRefusal> {
    validate_server_local(directories, kind, path)
        .map(drop)
        .map_err(|reason| unusable_server_file(kind, &reason))
}

fn unusable_server_file(kind: CarriedFileKind, reason: &str) -> CopyRefusal {
    let name = kind.secret_name();
    let label = field_label(kind);
    CopyRefusal {
        file_kind: Some(kind),
        ..CopyRefusal::from(format!(
            "the field '{name}' ({label}) names a file the daemon cannot use: {reason}"
        ))
    }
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
