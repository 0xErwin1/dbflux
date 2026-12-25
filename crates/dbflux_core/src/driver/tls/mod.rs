//! What a driver's TLS modes check about the server, and when to say so.

use std::net::IpAddr;

use crate::driver::capabilities::SslModeOption;

#[cfg(test)]
mod tests;

/// How much of the server's identity a TLS mode checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerVerification {
    /// The mode asks for no encryption at all.
    Unencrypted,
    /// Any server is accepted, and encryption may or may not be used.
    Unverified,
    /// The certificate chain, but not that it was issued for the host.
    Certificate,
    /// The certificate chain and the host name.
    CertificateAndHost,
}

/// A selected mode that leaves a remote server unverified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsNotice {
    /// What the selected mode checks.
    pub selected: ServerVerification,
    /// The driver's label of the mode that checks the server.
    pub verifying_mode: &'static str,
}

/// The notice for connecting to `host` with the mode `selected_id`.
///
/// `None` for a host on this machine, a mode that verifies the server, a mode
/// that is not in `modes`, or when no mode in `modes` could be recommended.
pub fn tls_notice(modes: &[SslModeOption], selected_id: &str, host: &str) -> Option<TlsNotice> {
    let selected = modes.iter().find(|mode| mode.id == selected_id)?.verifies;
    if selected == ServerVerification::CertificateAndHost || is_local_host(host) {
        return None;
    }

    let verifying_mode = modes
        .iter()
        .find(|mode| mode.verifies == ServerVerification::CertificateAndHost)?
        .label;

    Some(TlsNotice {
        selected,
        verifying_mode,
    })
}

fn is_local_host(host: &str) -> bool {
    let host = host.trim();

    // A path is a Unix socket directory; "." is SQL Server shorthand for localhost.
    if host.is_empty() || host == "." || host.starts_with('/') {
        return true;
    }

    let name = host.trim_end_matches('.').to_ascii_lowercase();
    if name == "localhost" || name.ends_with(".localhost") {
        return true;
    }

    host.trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
        .is_ok_and(|address| address.to_canonical().is_loopback())
}
