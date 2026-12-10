use dbflux_core::{DbError, DiagnosticProbe, PrivilegeObservation, TlsObservation};
use postgres::Client;

use crate::driver::format_pg_query_error;

#[cfg(test)]
mod tests;

const TLS_QUERY: &str = "SELECT ssl, version, cipher FROM pg_stat_ssl WHERE pid = pg_backend_pid()";

// `current_schema()` and `current_schemas()` skip schemas without USAGE, so a
// denied schema on the search path would never show up through them. The
// configured `search_path` is resolved by name instead; `$user` stands for the
// session user and names that do not exist are ignored.
const PRIVILEGE_QUERY: &str = "SELECT current_user::text, \
     has_database_privilege(current_database(), 'CONNECT'), \
     (SELECT array_agg(namespace.nspname::text ORDER BY namespace.nspname) \
        FROM pg_namespace namespace \
       WHERE namespace.nspname IN ( \
              SELECT CASE WHEN entry = '$user' THEN session_user::text ELSE entry END \
                FROM unnest(string_to_array( \
                       replace(regexp_replace(current_setting('search_path'), '\\s', '', 'g'), '\"', ''), \
                       ',')) AS entry) \
         AND NOT has_schema_privilege(namespace.oid, 'USAGE'))";

pub(crate) struct SslRow {
    pub(crate) ssl: bool,
    pub(crate) version: Option<String>,
    pub(crate) cipher: Option<String>,
}

pub(crate) fn tls_observation(row: SslRow) -> TlsObservation {
    if !row.ssl {
        return TlsObservation {
            encrypted: false,
            version: None,
            cipher: None,
        };
    }

    TlsObservation {
        encrypted: true,
        version: row.version.filter(|value| !value.is_empty()),
        cipher: row.cipher.filter(|value| !value.is_empty()),
    }
}

/// Names what the role cannot do, from the answers of the cheap catalog
/// checks. A `None` answer means the server could not say and is not a
/// limitation.
pub(crate) fn privilege_limitations(
    can_connect: Option<bool>,
    schemas_without_usage: &[String],
) -> Vec<String> {
    let mut limitations = Vec::new();

    if can_connect == Some(false) {
        limitations.push("CONNECT privilege on the current database is missing".to_string());
    }

    limitations.extend(
        schemas_without_usage
            .iter()
            .map(|name| format!("USAGE privilege on schema {name} is missing")),
    );

    limitations
}

pub(crate) fn diagnose_tls(
    client: &mut Client,
) -> Result<DiagnosticProbe<TlsObservation>, DbError> {
    let row = client
        .query_opt(TLS_QUERY, &[])
        .map_err(|error| format_pg_query_error(&error))?
        .ok_or_else(|| {
            DbError::QueryFailed(
                "pg_stat_ssl has no row for this session, so its TLS state is not visible".into(),
            )
        })?;

    let ssl_row = SslRow {
        ssl: row
            .try_get(0)
            .map_err(|error| format_pg_query_error(&error))?,
        version: row
            .try_get(1)
            .map_err(|error| format_pg_query_error(&error))?,
        cipher: row
            .try_get(2)
            .map_err(|error| format_pg_query_error(&error))?,
    };

    Ok(DiagnosticProbe::Supported(tls_observation(ssl_row)))
}

pub(crate) fn diagnose_privileges(
    client: &mut Client,
) -> Result<DiagnosticProbe<PrivilegeObservation>, DbError> {
    let row = client
        .query_one(PRIVILEGE_QUERY, &[])
        .map_err(|error| format_pg_query_error(&error))?;

    let user: Option<String> = row
        .try_get(0)
        .map_err(|error| format_pg_query_error(&error))?;
    let can_connect: Option<bool> = row
        .try_get(1)
        .map_err(|error| format_pg_query_error(&error))?;
    let schemas_without_usage: Option<Vec<String>> = row
        .try_get(2)
        .map_err(|error| format_pg_query_error(&error))?;

    let write = crate::instance_catalog::probe_postgres_write_privilege(client);

    Ok(DiagnosticProbe::Supported(PrivilegeObservation {
        user,
        write,
        limitations: privilege_limitations(can_connect, &schemas_without_usage.unwrap_or_default()),
    }))
}
