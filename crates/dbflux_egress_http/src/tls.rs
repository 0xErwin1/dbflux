use std::sync::Arc;

use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, RootCertStore};

use crate::EgressHttpError;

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
    pub fn with_ca_pem(mut self, pem: &[u8]) -> Result<Self, EgressHttpError> {
        let mut added = 0usize;
        for certificate in CertificateDer::pem_slice_iter(pem) {
            let certificate = certificate
                .map_err(|error| EgressHttpError::InvalidAuthority(error.to_string()))?;
            self.extra_authorities.push(certificate);
            added += 1;
        }
        if added == 0 {
            return Err(EgressHttpError::InvalidAuthority(
                "no PEM certificate found".to_string(),
            ));
        }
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
        for authority in &self.extra_authorities {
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
