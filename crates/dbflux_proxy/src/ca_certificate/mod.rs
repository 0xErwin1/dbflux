//! The per-proxy CA file of an HTTPS proxy.

use std::fmt;

use dbflux_core::{DbError, ProxyProfile};
use rustls::RootCertStore;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

/// Why a proxy CA file cannot be used.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProxyCaError {
    /// The file cannot be read, or what it holds is not a usable certificate.
    Unreadable(String),
    /// The file was read and holds no certificate.
    NoCertificate,
}

impl fmt::Display for ProxyCaError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable(reason) => write!(formatter, "it cannot be read: {reason}"),
            Self::NoCertificate => formatter.write_str("it holds no certificate"),
        }
    }
}

/// Every CA certificate in the PEM file at `path`, which may start with `~/`.
pub fn load_proxy_ca_certificates(
    path: &str,
) -> Result<Vec<CertificateDer<'static>>, ProxyCaError> {
    let content = std::fs::read(dbflux_core::expand_home_path(path))
        .map_err(|error| ProxyCaError::Unreadable(error.to_string()))?;

    let mut store = RootCertStore::empty();
    let mut certificates = Vec::new();
    for certificate in CertificateDer::pem_slice_iter(&content) {
        let certificate =
            certificate.map_err(|error| ProxyCaError::Unreadable(error.to_string()))?;
        store
            .add(certificate.clone())
            .map_err(|error| ProxyCaError::Unreadable(error.to_string()))?;
        certificates.push(certificate);
    }

    if certificates.is_empty() {
        return Err(ProxyCaError::NoCertificate);
    }
    Ok(certificates)
}

/// The CA file a proxy profile names, with the proxy's name for errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyCaFile {
    proxy_name: String,
    path: String,
}

impl ProxyCaFile {
    /// `None` unless the profile is an HTTPS proxy with a CA file.
    pub fn from_profile(profile: &ProxyProfile) -> Option<Self> {
        profile.ca_certificate_file().map(|path| Self {
            proxy_name: profile.name.clone(),
            path: path.to_string(),
        })
    }

    pub(crate) fn load(&self) -> Result<Vec<CertificateDer<'static>>, DbError> {
        load_proxy_ca_certificates(&self.path).map_err(|error| self.unusable(&error))
    }

    pub(crate) fn unusable(&self, reason: &dyn fmt::Display) -> DbError {
        DbError::connection_failed(format!(
            "the CA certificate of the proxy '{}' ({}) cannot be used: {reason}. Choose the file \
             again in Settings > Proxies",
            self.proxy_name, self.path
        ))
    }
}

#[cfg(test)]
mod tests;
