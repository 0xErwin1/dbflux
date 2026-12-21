//! The TLS client configuration for a Redis session over a provided stream.
//!
//! It mirrors what the redis crate builds for a `rediss://` connection with
//! certificates (`Client::build_with_tls`): a custom root CA replaces the
//! system roots, without one the system roots decide, and a client certificate
//! with its private key is sent for mutual TLS. The crypto provider is named
//! explicitly, as the other drivers do, instead of relying on whichever
//! provider the process happens to have installed.

use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};

/// A client certificate and its private key, both PEM.
pub(crate) struct ClientIdentity<'a> {
    pub(crate) certificate_pem: &'a [u8],
    pub(crate) private_key_pem: &'a [u8],
}

/// Builds the verifying client configuration.
///
/// `root_pem` is a custom root CA bundle; `None` uses the system roots.
pub(crate) fn client_config(
    root_pem: Option<&[u8]>,
    identity: Option<ClientIdentity<'_>>,
) -> Result<Arc<ClientConfig>, String> {
    let roots = match root_pem {
        Some(pem) => custom_roots(pem)?,
        None => system_roots()?,
    };

    let builder =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|error| format!("Redis TLS: unsupported protocol versions: {error}"))?
            .with_root_certificates(roots);

    let config = match identity {
        None => builder.with_no_client_auth(),
        Some(identity) => {
            let chain = CertificateDer::pem_slice_iter(identity.certificate_pem)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| format!("Redis client certificate is not valid PEM: {error}"))?;
            if chain.is_empty() {
                return Err("Redis client certificate file holds no certificate".to_string());
            }
            let private_key = PrivateKeyDer::from_pem_slice(identity.private_key_pem)
                .map_err(|error| format!("Redis client private key is not valid PEM: {error}"))?;
            builder
                .with_client_auth_cert(chain, private_key)
                .map_err(|error| {
                    format!("Redis client certificate and key do not match: {error}")
                })?
        }
    };
    Ok(Arc::new(config))
}

fn custom_roots(pem: &[u8]) -> Result<RootCertStore, String> {
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(pem) {
        let certificate =
            certificate.map_err(|error| format!("Redis root CA is not valid PEM: {error}"))?;
        roots
            .add(certificate)
            .map_err(|error| format!("Redis root CA is not a usable certificate: {error}"))?;
    }
    if roots.is_empty() {
        return Err("Redis root CA file holds no certificate".to_string());
    }
    Ok(roots)
}

fn system_roots() -> Result<RootCertStore, String> {
    let loaded = rustls_native_certs::load_native_certs();
    for error in &loaded.errors {
        log::warn!("Redis TLS: a system root certificate could not be loaded: {error}");
    }
    let mut roots = RootCertStore::empty();
    let (added, ignored) = roots.add_parsable_certificates(loaded.certs);
    if ignored > 0 {
        log::warn!("Redis TLS: {ignored} system root certificates were not parsable");
    }
    if added == 0 {
        return Err(
            "Redis TLS: no system root certificate is available to verify the server; set a \
             root CA certificate path on the connection"
                .to_string(),
        );
    }
    Ok(roots)
}
