//! Read-only connection diagnostics probes (TLS and privileges).

use dbflux_core::{DbError, DiagnosticProbe, TlsObservation};
use mysql::Conn;
use mysql::prelude::*;

use crate::driver::format_mysql_query_error;

#[cfg(test)]
mod tests;

const SSL_VERSION_QUERY: &str = "SHOW SESSION STATUS LIKE 'Ssl_version'";
const SSL_CIPHER_QUERY: &str = "SHOW SESSION STATUS LIKE 'Ssl_cipher'";
const CURRENT_USER_QUERY: &str = "SELECT CURRENT_USER()";

/// Builds the observation from the `Ssl_version` and `Ssl_cipher` session
/// status values. The server reports both as empty strings (or omits them)
/// on a connection that is not encrypted.
pub(crate) fn tls_observation(version: Option<String>, cipher: Option<String>) -> TlsObservation {
    let version = version.filter(|value| !value.is_empty());
    let cipher = cipher.filter(|value| !value.is_empty());

    TlsObservation {
        encrypted: version.is_some() || cipher.is_some(),
        version,
        cipher,
    }
}

fn session_status(conn: &mut Conn, query: &str) -> Result<Option<String>, DbError> {
    let row: Option<(String, String)> = conn
        .query_first(query)
        .map_err(|error| format_mysql_query_error(&error))?;

    Ok(row.map(|(_, value)| value))
}

pub(crate) fn diagnose_tls(conn: &mut Conn) -> Result<DiagnosticProbe<TlsObservation>, DbError> {
    let version = session_status(conn, SSL_VERSION_QUERY)?;
    let cipher = session_status(conn, SSL_CIPHER_QUERY)?;

    Ok(DiagnosticProbe::Supported(tls_observation(version, cipher)))
}

pub(crate) fn current_user(conn: &mut Conn) -> Result<Option<String>, DbError> {
    conn.query_first::<String, _>(CURRENT_USER_QUERY)
        .map_err(|error| format_mysql_query_error(&error))
}
