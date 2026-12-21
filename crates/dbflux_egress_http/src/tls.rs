use std::sync::{Arc, OnceLock};

use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, RootCertStore};

use crate::EgressHttpError;

/// The authorities every connector of this process trusts besides the bundled
/// roots: the daemon's `egress_ca_file`, installed once at start.
static PROCESS_AUTHORITIES: OnceLock<Vec<CertificateDer<'static>>> = OnceLock::new();

/// Trusts the PEM certificate(s) in `pem` in every connector this process
/// builds from now on, in addition to the bundled web PKI roots. It is for a
/// private certificate authority an operator declared for the whole process
/// (an on-prem S3, MinIO, a TLS front for an emulator), never for anything a
/// profile names.
///
/// Installing the same certificates again is accepted; different ones are
/// refused, because a connector already built would not see them.
pub fn install_process_authorities(pem: &[u8]) -> Result<(), EgressHttpError> {
    let parsed = checked_authorities(pem)?;
    let installed = PROCESS_AUTHORITIES.get_or_init(|| parsed.clone());
    if *installed == parsed {
        Ok(())
    } else {
        Err(EgressHttpError::InvalidAuthority(
            "a different process-wide certificate authority is already installed".to_string(),
        ))
    }
}

/// Checks that `pem` holds at least one certificate and that each can anchor
/// trust, without installing anything: a configuration check at start.
pub fn check_authorities(pem: &[u8]) -> Result<(), EgressHttpError> {
    checked_authorities(pem).map(|_| ())
}

fn checked_authorities(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, EgressHttpError> {
    let parsed = parse_authorities(pem)?;
    // Checked as a trust store would use them, so a certificate that parses
    // but cannot anchor trust is refused here and not at the first request.
    let mut roots = RootCertStore::empty();
    for authority in &parsed {
        roots
            .add(authority.clone())
            .map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?;
    }
    for authority in &parsed {
        require_certificate_authority(authority)?;
    }
    Ok(parsed)
}

/// `RootCertStore::add` accepts any certificate, so a self-signed server
/// certificate would become a trust anchor for every host it can be made to
/// vouch for. Only a certificate that declares itself a CA
/// (`basicConstraints: CA:TRUE`) may anchor trust here.
fn require_certificate_authority(
    authority: &CertificateDer<'static>,
) -> Result<(), EgressHttpError> {
    let (_, certificate) = x509_parser::parse_x509_certificate(authority.as_ref())
        .map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?;
    let is_authority = certificate
        .basic_constraints()
        .map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?
        .is_some_and(|constraints| constraints.value.ca);
    if is_authority {
        Ok(())
    } else {
        Err(EgressHttpError::InvalidAuthority(format!(
            "the certificate '{}' is not a certificate authority (it has no basicConstraints \
             CA:TRUE), so it cannot anchor trust",
            certificate.subject()
        )))
    }
}

fn parse_authorities(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, EgressHttpError> {
    let mut parsed = Vec::new();
    for certificate in CertificateDer::pem_slice_iter(pem) {
        parsed.push(
            certificate.map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?,
        );
    }
    if parsed.is_empty() {
        return Err(EgressHttpError::InvalidAuthority(
            "no PEM certificate found".to_string(),
        ));
    }
    Ok(parsed)
}

/// How the connector verifies the server: the bundled web PKI roots, plus the
/// authorities the caller adds. There is no setting that skips verification.
#[derive(Debug, Clone, Default)]
pub struct TlsSettings {
    extra_authorities: Vec<CertificateDer<'static>>,
    http2: bool,
}

impl TlsSettings {
    pub fn new() -> Self {
        Self::default()
    }

    /// Trusts the PEM certificate(s) in `pem` in addition to the web PKI roots.
    /// Every certificate must be a certificate authority, as for
    /// [`check_authorities`].
    pub fn with_ca_pem(mut self, pem: &[u8]) -> Result<Self, EgressHttpError> {
        self.extra_authorities.extend(checked_authorities(pem)?);
        Ok(self)
    }

    /// Offers HTTP/2 next to HTTP/1.1 during the handshake.
    pub fn with_http2(mut self) -> Self {
        self.http2 = true;
        self
    }

    pub(crate) fn client_config(&self) -> Result<Arc<ClientConfig>, EgressHttpError> {
        let mut roots = RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let process = PROCESS_AUTHORITIES
            .get()
            .map(Vec::as_slice)
            .unwrap_or_default();
        for authority in process.iter().chain(&self.extra_authorities) {
            roots
                .add(authority.clone())
                .map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?;
        }
        // The provider is named, never the process default: the workspace links
        // more than one backend and rustls refuses to guess between them.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = if self.http2 {
            vec![b"h2".to_vec(), b"http/1.1".to_vec()]
        } else {
            vec![b"http/1.1".to_vec()]
        };
        Ok(Arc::new(config))
    }
}
