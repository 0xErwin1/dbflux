use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, TryLockError};
use std::time::Instant;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use dbflux_core::OffRuntimeDrop;
use dbflux_core::{
    ActiveQuery, ColumnMeta, Connection, ConnectionExt, DatabaseInfo, DbError, DbKind,
    DocumentConnection, DriverMetadata, ExecutionClassification, KeyValueConnection,
    QueryCancelHandle, QueryHandle, QueryLanguage, QueryRequest, QueryResult, RelationalConnection,
    RelationalSchema, Row, SchemaFeatures, SchemaLoadingStrategy, SchemaSnapshot, SqlDialect,
    TableInfo, Value, classify_query_for_language,
};
use dbflux_ssh::SshTunnel;
use native_tls::TlsConnector;
use postgres::config::SslMode;
use postgres::fallible_iterator::FallibleIterator;
use postgres::types::{FromSql, Type};
use postgres::{CancelToken, Client, Config, NoTls};
use postgres_native_tls::MakeTlsConnector;
use uuid::Uuid;

use crate::connect_limit::{apply_connect_defaults, connect_limit, within};
use crate::dialect::REDSHIFT_DIALECT;
use crate::driver::METADATA;
use crate::error_formatter::{
    format_redshift_connection_error, format_redshift_query_error, format_redshift_query_error_in,
};
use crate::introspection::{get_current_database, get_databases, get_schemas, get_table_details};
use crate::transport::StreamRoute;
use crate::types::{decode_defensive_fallback, decode_numeric_fallback, redshift_oid_to_kind};

/// Optional TLS certificate material resolved from a connection profile.
///
/// `root_cert_path` pins a private certificate authority (added on top of the
/// system trust store); `client_cert_path` + `client_key_path` supply a PEM
/// certificate/key pair for mutual TLS. All three are independent paths on
/// disk, loaded lazily when a TLS-enabled connection is opened.
#[derive(Debug, Default, Clone)]
pub(crate) struct RedshiftTlsCerts {
    pub root_cert_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
}

/// Parameters for a direct (host/port) Redshift connection.
pub(crate) struct RedshiftConnectParams<'a> {
    pub host: &'a str,
    pub port: u16,
    pub user: &'a str,
    pub password: &'a str,
    pub database: &'a str,
    /// libpq-style sslmode identifier (e.g. `"require"`, `"verify-ca"`).
    pub ssl_mode: &'a str,
    /// Root CA / client-certificate paths honored by the native-tls connector.
    pub tls_certs: &'a RedshiftTlsCerts,
}

/// Unified libpq `sslmode` representation, parsed once and shared by both the
/// direct/form connect path and the URI connect path.
///
/// Redshift follows PostgreSQL's `sslmode` semantics. The six libpq values
/// collapse into five connection behaviors: `disable` skips TLS entirely;
/// `allow`/`prefer` attempt TLS and fall back to plaintext; `require` mandates
/// TLS without certificate validation; `verify-ca` mandates TLS and validates
/// the certificate chain; and `verify-full` also validates the hostname.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RedshiftSslMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TlsVerification {
    pub chain: bool,
    pub hostname: bool,
}

impl RedshiftSslMode {
    /// Parses a libpq `sslmode` value. Unknown values (and the empty string)
    /// fall back to `prefer`, matching libpq's own default posture.
    pub(crate) fn parse(value: &str) -> RedshiftSslMode {
        match value.to_ascii_lowercase().as_str() {
            "disable" => RedshiftSslMode::Disable,
            "require" => RedshiftSslMode::Require,
            "verify-ca" => RedshiftSslMode::VerifyCa,
            "verify-full" => RedshiftSslMode::VerifyFull,
            // "allow" | "prefer" and any unrecognized value.
            _ => RedshiftSslMode::Prefer,
        }
    }

    /// The libpq spelling of the mode, for messages.
    pub(crate) fn name(self) -> &'static str {
        match self {
            RedshiftSslMode::Disable => "disable",
            RedshiftSslMode::Prefer => "prefer",
            RedshiftSslMode::Require => "require",
            RedshiftSslMode::VerifyCa => "verify-ca",
            RedshiftSslMode::VerifyFull => "verify-full",
        }
    }

    /// Maps to the protocol-level `postgres::Config` ssl mode. The verify modes
    /// mandate TLS at the protocol level (`Require`) and defer certificate
    /// validation to the native-tls connector built in [`connect_with_ssl_mode`].
    pub(crate) fn config_ssl_mode(self) -> SslMode {
        match self {
            RedshiftSslMode::Disable => SslMode::Disable,
            RedshiftSslMode::Prefer => SslMode::Prefer,
            RedshiftSslMode::Require | RedshiftSslMode::VerifyCa | RedshiftSslMode::VerifyFull => {
                SslMode::Require
            }
        }
    }

    pub(crate) fn tls_verification(self) -> TlsVerification {
        match self {
            RedshiftSslMode::Disable | RedshiftSslMode::Prefer | RedshiftSslMode::Require => {
                TlsVerification {
                    chain: false,
                    hostname: false,
                }
            }
            RedshiftSslMode::VerifyCa => TlsVerification {
                chain: true,
                hostname: false,
            },
            RedshiftSslMode::VerifyFull => TlsVerification {
                chain: true,
                hostname: true,
            },
        }
    }
}

/// Builds a fully-escaped `postgres::Config` for a direct/tunnel connection.
///
/// Every field is set through the typed builder rather than concatenated into a
/// libpq key=value string, so a password (or any other field) containing a
/// space, a quote, a backslash, or a substring such as `sslmode=disable` is
/// carried as an opaque value and can neither break parsing nor inject or
/// downgrade another connection parameter.
pub(crate) fn build_base_config(
    params: &RedshiftConnectParams,
    ssl_mode: RedshiftSslMode,
) -> Config {
    let mut config = Config::new();

    config
        .host(params.host)
        .port(params.port)
        .user(params.user)
        .password(params.password)
        .dbname(params.database)
        .ssl_mode(ssl_mode.config_ssl_mode())
        .application_name(dbflux_core::client_identity());

    apply_connect_defaults(&mut config, "");

    config
}

/// Opens a Redshift connection for a fully-built [`Config`] using the native-tls
/// connector policy for `ssl_mode`.
///
/// Shared by the direct/form path and the URI path so the per-mode certificate
/// policy lives in exactly one place: `disable` connects without TLS;
/// `require`/`prefer` accept invalid certificates; `verify-ca` validates the
/// chain; `verify-full` also validates the hostname; and `prefer` (like libpq)
/// retries in plaintext when the TLS
/// attempt fails. `map_err` lets each caller attach its own connection-error
/// context (host/port for the direct path, sanitized URI for the URI path).
pub(crate) fn connect_with_ssl_mode(
    config: &Config,
    ssl_mode: RedshiftSslMode,
    tls_certs: &RedshiftTlsCerts,
    map_err: impl Fn(&postgres::Error) -> DbError,
) -> Result<(Client, Option<MakeTlsConnector>), DbError> {
    let limit = connect_limit(config);
    let plaintext = || {
        let config = config.clone();
        within(limit, move || config.connect(NoTls))?
            .map(|client| (client, None))
            .map_err(|e| map_err(&e))
    };

    if ssl_mode == RedshiftSslMode::Disable {
        return plaintext();
    }

    // A cancel opens a new socket, so the connector that established the
    // session is kept: the cancel packet then uses the same trust roots and
    // hostname verification, and never travels in clear over a TLS session.
    let tls = MakeTlsConnector::new(build_tls_connector(ssl_mode.tls_verification(), tls_certs)?);

    let attempt = {
        let (config, tls) = (config.clone(), tls.clone());
        within(limit, move || config.connect(tls))?
    };

    match attempt {
        Ok(client) => Ok((client, Some(tls))),
        Err(_) if ssl_mode == RedshiftSslMode::Prefer => plaintext(),
        Err(e) => Err(map_err(&e)),
    }
}

/// Builds the native-tls connector for a TLS-enabled Redshift connection.
///
/// `verification` carries the per-mode validation policy (`require` accepts
/// any certificate, `verify-ca` skips only the hostname check). On top of it,
/// a pinned private CA is added when [`RedshiftTlsCerts::root_cert_path`] is set, and a
/// client identity for mutual TLS is applied when both client cert and key
/// paths are set. Loading a cert never weakens validation: the root CA is
/// *added* to the trust store, not substituted for validation. Modes that do
/// not validate the chain skip the root CA: it would change nothing, and a
/// stale path hidden by the form in those modes must not break the connection.
pub(crate) fn build_tls_connector(
    verification: TlsVerification,
    tls_certs: &RedshiftTlsCerts,
) -> Result<TlsConnector, DbError> {
    let mut builder = TlsConnector::builder();
    builder
        .danger_accept_invalid_certs(!verification.chain)
        .danger_accept_invalid_hostnames(!verification.hostname);

    if verification.chain
        && let Some(path) = tls_certs.root_cert_path.as_deref()
    {
        for certificate in load_root_certificates(path)? {
            builder.add_root_certificate(certificate);
        }
    }

    if let Some(identity) = load_client_identity(tls_certs)? {
        builder.identity(identity);
    }

    builder
        .build()
        .map_err(|e| DbError::ConnectionFailed(format!("TLS setup failed: {e}").into()))
}

/// Reads and parses every PEM certificate in the root CA file at `path`, so a
/// CA bundle such as AWS's `redshift-ca-bundle.crt` trusts all of its CAs.
///
/// A missing/unreadable file, an invalid PEM block or a file without any
/// certificate surfaces as a clear [`DbError::ConnectionFailed`] rather than a
/// panic or a silent fallback to the system trust store. Only the path (never
/// file contents) appears in the error message.
pub(crate) fn load_root_certificates(path: &str) -> Result<Vec<native_tls::Certificate>, DbError> {
    let pem = std::fs::read(path).map_err(|e| {
        DbError::ConnectionFailed(
            format!("Failed to read TLS root certificate '{path}': {e}").into(),
        )
    })?;

    // SChannel's `stack_from_pem` (Windows) unwraps `from_utf8` on the whole
    // buffer, so non-UTF-8 input would panic instead of returning an error.
    if std::str::from_utf8(&pem).is_err() {
        return Err(DbError::ConnectionFailed(
            format!("Invalid TLS root certificate '{path}': the file is not UTF-8 PEM text").into(),
        ));
    }

    let certificates = native_tls::Certificate::stack_from_pem(&pem).map_err(|e| {
        DbError::ConnectionFailed(format!("Invalid TLS root certificate '{path}': {e}").into())
    })?;

    if certificates.is_empty() {
        return Err(DbError::ConnectionFailed(
            format!("Invalid TLS root certificate '{path}': no PEM certificates found").into(),
        ));
    }

    Ok(certificates)
}

/// Builds a client [`native_tls::Identity`] for mutual TLS from the PEM
/// certificate and private-key paths.
///
/// Returns `Ok(None)` when neither path is configured (mTLS is optional). When
/// only one of the pair is set, or a file is missing/unreadable or not valid
/// PEM, it returns a clear [`DbError::ConnectionFailed`]. The private key's
/// contents are never included in any error message.
pub(crate) fn load_client_identity(
    tls_certs: &RedshiftTlsCerts,
) -> Result<Option<native_tls::Identity>, DbError> {
    match (
        tls_certs.client_cert_path.as_deref(),
        tls_certs.client_key_path.as_deref(),
    ) {
        (None, None) => Ok(None),

        (Some(cert_path), Some(key_path)) => {
            let cert_pem = std::fs::read(cert_path).map_err(|e| {
                DbError::ConnectionFailed(
                    format!("Failed to read TLS client certificate '{cert_path}': {e}").into(),
                )
            })?;

            let key_pem = std::fs::read(key_path).map_err(|e| {
                DbError::ConnectionFailed(
                    format!("Failed to read TLS client key '{key_path}': {e}").into(),
                )
            })?;

            let identity = native_tls::Identity::from_pkcs8(&cert_pem, &key_pem).map_err(|e| {
                DbError::ConnectionFailed(
                    format!("Invalid TLS client certificate '{cert_path}' or its private key: {e}")
                        .into(),
                )
            })?;

            Ok(Some(identity))
        }

        (Some(_), None) => Err(DbError::ConnectionFailed(
            "TLS client certificate provided without a matching private key".into(),
        )),

        (None, Some(_)) => Err(DbError::ConnectionFailed(
            "TLS client private key provided without a matching certificate".into(),
        )),
    }
}

/// Opens a Redshift connection using the same libpq `sslmode` semantics as
/// PostgreSQL (see [`RedshiftSslMode`]).
pub(crate) fn connect_redshift(
    params: &RedshiftConnectParams,
) -> Result<(Client, Option<MakeTlsConnector>), DbError> {
    let ssl_mode = RedshiftSslMode::parse(params.ssl_mode);
    let config = build_base_config(params, ssl_mode);

    connect_with_ssl_mode(&config, ssl_mode, params.tls_certs, |e| {
        format_redshift_connection_error(e, params.host, params.port)
    })
}

/// Classifies `sql` and rejects anything that is not a read/metadata
/// statement.
///
/// This is the authoritative read-only enforcement point: `DriverCapabilities`
/// already omits every write/DDL flag, but the grid's inline-edit gating keys
/// off `MutationPolicy` (a profile-level setting), not driver capabilities. A
/// caller could otherwise still route a raw INSERT/UPDATE/DELETE/DDL statement
/// through `execute()`, so this check runs before any statement reaches the
/// wire.
///
/// Multi-statement input is rejected outright: this driver runs a single
/// read-only statement through `client.prepare()`, so a multi-statement buffer
/// would otherwise reach the wire as a raw protocol error. The shared
/// classifier's `SELECT`/`WITH` path already rejects multi-statement input, but
/// its `EXPLAIN`/`SHOW`/`DESC` path maps straight to `Metadata` with no such
/// check — so a buffer like `EXPLAIN SELECT 1; DROP TABLE t` would otherwise
/// slip past. This guard runs first and covers every leading keyword. The
/// comment/quote-aware tokenizer counts top-level `;`-separated statements so a
/// `;` inside a string literal, quoted identifier, or comment — and a single
/// optional trailing `;` — do not trip the check.
///
/// `SELECT ... INTO` gets a dedicated check on top of the shared classifier:
/// `classify_query_for_language` only inspects the leading keyword, so it
/// treats `SELECT ... INTO newtable FROM t` — and its CTE-prefixed variant
/// `WITH c AS (...) SELECT ... INTO newtable FROM t`, whose leading keyword
/// is `WITH` — as an ordinary read. On Redshift (and PostgreSQL) that form is
/// CTAS — it creates a table — so it must be rejected here, before any
/// statement reaches the wire, rather than relying on the shared classifier
/// used by every other SQL driver (some of which legitimately allow
/// `SELECT ... INTO @var`).
///
/// `EXPLAIN`- and `WITH`-led statements get the same treatment for the same
/// reason: the shared classifier maps `EXPLAIN` straight to `Metadata` and
/// `WITH` straight to `Read` from the leading keyword alone, so neither
/// `EXPLAIN ANALYZE DELETE FROM t` nor the data-modifying CTE
/// `WITH c AS (DELETE FROM t RETURNING *) SELECT * FROM c` would be caught.
/// Redshift's own grammar rejects both forms today, but relying on the server
/// to protect the driver's only safety boundary would silently rot if AWS ever
/// widened the dialect, so the write keyword is rejected locally instead.
fn ensure_read_only(sql: &str) -> Result<(), DbError> {
    ensure_reading_is_read_only(sql)?;

    // Redshift also ends a line comment at a carriage return.
    if sql.contains('\r') {
        ensure_reading_is_read_only(&sql.replace('\r', "\n"))?;
    }

    Ok(())
}

fn ensure_reading_is_read_only(sql: &str) -> Result<(), DbError> {
    if has_multiple_statements(sql) {
        return Err(DbError::NotSupported(
            "Redshift driver runs a single read-only statement at a time; multiple statements are not supported".to_string(),
        ));
    }

    if is_select_into(sql) {
        return Err(DbError::NotSupported(
            "Amazon Redshift connections are read-only in DBFlux; SELECT ... INTO creates a table and is not supported".to_string(),
        ));
    }

    if let Some(keyword) = nested_write_keyword(sql) {
        return Err(DbError::NotSupported(format!(
            "Amazon Redshift connections are read-only in DBFlux; {keyword} is not supported"
        )));
    }

    match classify_query_for_language(&QueryLanguage::Sql, sql) {
        ExecutionClassification::Read | ExecutionClassification::Metadata => Ok(()),
        _ => Err(DbError::NotSupported(
            "Amazon Redshift connections are read-only in DBFlux; only SELECT/EXPLAIN/SHOW statements are supported".to_string(),
        )),
    }
}

fn map_statement_error(error: &postgres::Error, sql: &str) -> DbError {
    if error.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) {
        DbError::Cancelled
    } else {
        format_redshift_query_error_in(error, Some(sql))
    }
}

/// Rows one statement produced, already converted, and whether the request's
/// row budget dropped any of them.
struct StatementRows {
    columns: Vec<ColumnMeta>,
    rows: Vec<Row>,
    truncated: bool,
}

/// Pulls every item from `next_item`, retaining items only while
/// `remaining_rows` lasts and deducting the items it retains. `None` means no
/// budget, so every item is retained.
///
/// The source is always drained to the end, so the statement completes on the
/// server before the session is reused. The returned flag is `true` only when
/// this source produced items the budget could not retain.
fn retain_within_budget<Item, Retained, Error>(
    mut next_item: impl FnMut() -> Result<Option<Item>, Error>,
    remaining_rows: &mut Option<usize>,
    mut convert: impl FnMut(Item) -> Retained,
) -> Result<(Vec<Retained>, bool), Error> {
    let mut retained = Vec::new();
    let mut truncated = false;

    while let Some(item) = next_item()? {
        match remaining_rows {
            Some(0) => truncated = true,
            Some(remaining) => {
                *remaining -= 1;
                retained.push(convert(item));
            }
            None => retained.push(convert(item)),
        }
    }

    Ok((retained, truncated))
}

/// Prepares and streams one statement, retaining rows only within
/// `remaining_rows`.
fn run_statement(
    client: &mut postgres::Client,
    sql: &str,
    remaining_rows: &mut Option<usize>,
) -> Result<StatementRows, DbError> {
    let statement = client
        .prepare(sql)
        .map_err(|error| map_statement_error(&error, sql))?;

    let columns: Vec<ColumnMeta> = statement
        .columns()
        .iter()
        .map(|col| ColumnMeta {
            name: col.name().to_string(),
            type_name: col.type_().name().to_string(),
            kind: redshift_oid_to_kind(col.type_().oid()),
            nullable: true,
            is_primary_key: false,
        })
        .collect();

    let mut stream = client
        .query_raw(&statement, std::iter::empty::<i32>())
        .map_err(|error| map_statement_error(&error, sql))?;

    let column_count = columns.len();
    let (rows, truncated) = retain_within_budget(
        || {
            stream
                .next()
                .map_err(|error| map_statement_error(&error, sql))
        },
        remaining_rows,
        |row| {
            (0..column_count)
                .map(|index| redshift_value_to_value(&row, index))
                .collect()
        },
    )?;

    Ok(StatementRows {
        columns,
        rows,
        truncated,
    })
}

/// Runs one statement inside `BEGIN READ ONLY` and always rolls it back, so
/// the server refuses any write the local read-only check missed.
///
/// No user transaction can be open on this session: [`ensure_read_only`]
/// refuses `BEGIN`, `START TRANSACTION` and every other statement that is not
/// a read, so nothing the driver ran before left a block open.
fn run_read_only_statement(
    client: &mut postgres::Client,
    sql: &str,
    remaining_rows: &mut Option<usize>,
) -> Result<StatementRows, DbError> {
    client
        .batch_execute("BEGIN READ ONLY")
        .map_err(|error| format_redshift_query_error(&error))?;

    let outcome = run_statement(client, sql, remaining_rows);

    match client.batch_execute("ROLLBACK") {
        Ok(()) => outcome,
        Err(error) => {
            log::warn!("[QUERY] ROLLBACK of a read-only Redshift request failed: {error}");
            outcome.and(Err(format_redshift_query_error(&error)))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SqlScanState {
    Normal,
    LineComment,
    BlockComment,
    SingleQuote,
    DoubleQuote,
}

/// Returns `true` when `sql` is a `SELECT` or `WITH`-led statement containing
/// a top-level `INTO` keyword (the `SELECT ... INTO newtable FROM ...` CTAS
/// form, including its CTE-prefixed variant `WITH c AS (...) SELECT ... INTO
/// newtable FROM ...`).
///
/// `WITH` is included alongside `SELECT` because a CTE-prefixed CTAS still
/// has `WITH` as its leading keyword, and `INTO` is not valid syntax inside a
/// CTE's own parenthesized body — so a top-level `INTO` found anywhere after
/// a `WITH`-led statement always belongs to the outer `SELECT ... INTO`.
///
/// Comments and quoted string/identifier contents are stripped before
/// tokenizing, so `INTO` appearing inside a comment, a string literal, or a
/// quoted identifier is never mistaken for the keyword, and `INTO` is only
/// matched as a whole word (not a substring of an identifier like
/// `point_into`).
fn is_select_into(sql: &str) -> bool {
    let scanned = strip_comments_and_quoted_content(sql);

    let mut words = scanned
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|word| !word.is_empty());

    let Some(leading_keyword) = words.next() else {
        return false;
    };

    if !leading_keyword.eq_ignore_ascii_case("select")
        && !leading_keyword.eq_ignore_ascii_case("with")
    {
        return false;
    }

    words.any(|word| word.eq_ignore_ascii_case("into"))
}

/// Write keywords that must never appear inside an `EXPLAIN`- or `WITH`-led
/// statement, whose leading keyword alone would otherwise classify the whole
/// buffer as `Metadata` or `Read`.
const NESTED_WRITE_KEYWORDS: &[&str] = &[
    "insert", "update", "delete", "merge", "truncate", "drop", "create", "alter", "grant",
    "revoke", "copy", "unload", "vacuum",
];

/// Returns the write keyword found inside an `EXPLAIN`- or `WITH`-led
/// statement, if any.
///
/// Only those two leading keywords are inspected: every other leading keyword
/// is already classified accurately by `classify_query_for_language`, so
/// scanning them here would reject reads whose identifiers merely collide with
/// a keyword.
///
/// Comments and quoted content are stripped first and keywords are matched as
/// whole words, so `EXPLAIN SELECT * FROM delete_log`, `SELECT a AS drop_ts`,
/// and `EXPLAIN SELECT 'delete'` are all left alone. An identifier that is bare
/// and *exactly* a write keyword would be a false positive, but Redshift
/// reserves these words — such an identifier has to be quoted, and quoted
/// content never reaches the scan.
fn nested_write_keyword(sql: &str) -> Option<&'static str> {
    let scanned = strip_comments_and_quoted_content(sql);

    let mut words = scanned
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|word| !word.is_empty());

    let leading_keyword = words.next()?;

    if !leading_keyword.eq_ignore_ascii_case("explain")
        && !leading_keyword.eq_ignore_ascii_case("with")
    {
        return None;
    }

    words.find_map(|word| {
        NESTED_WRITE_KEYWORDS
            .iter()
            .find(|keyword| word.eq_ignore_ascii_case(keyword))
            .copied()
    })
}

/// Returns `true` when `sql` contains more than one non-empty top-level
/// statement.
///
/// Comments and quoted string/identifier contents are stripped first so a `;`
/// inside a literal (`SELECT ';'`), a quoted identifier, or a comment is not
/// counted as a statement separator. A single optional trailing `;` leaves one
/// non-empty segment and is therefore allowed.
fn has_multiple_statements(sql: &str) -> bool {
    let scanned = strip_comments_and_quoted_content(sql);

    scanned
        .split(';')
        .filter(|segment| !segment.trim().is_empty())
        .count()
        > 1
}

/// Removes comments and the contents of single/double-quoted regions from
/// `sql`, replacing each with whitespace so word-boundary tokenization
/// cannot reconstruct a keyword from inside a literal. Doubled quote escapes
/// (`''`, `""`) are honored so an escaped quote does not end the literal
/// early.
///
/// `index` is always in-bounds: the loop condition below checks it against
/// `chars.len()` before every indexed read.
#[allow(clippy::indexing_slicing)]
fn strip_comments_and_quoted_content(sql: &str) -> String {
    let chars: Vec<char> = sql.chars().collect();
    let mut result = String::with_capacity(sql.len());
    let mut state = SqlScanState::Normal;
    let mut index = 0;

    while index < chars.len() {
        let current = chars[index];
        let next = chars.get(index + 1).copied();

        match state {
            SqlScanState::Normal => {
                if current == '-' && next == Some('-') {
                    state = SqlScanState::LineComment;
                    index += 2;
                    continue;
                }

                if current == '/' && next == Some('*') {
                    state = SqlScanState::BlockComment;
                    index += 2;
                    continue;
                }

                if current == '\'' {
                    state = SqlScanState::SingleQuote;
                    result.push(' ');
                    index += 1;
                    continue;
                }

                if current == '"' {
                    state = SqlScanState::DoubleQuote;
                    result.push(' ');
                    index += 1;
                    continue;
                }

                result.push(current);
                index += 1;
            }

            SqlScanState::LineComment => {
                if current == '\n' {
                    result.push('\n');
                    state = SqlScanState::Normal;
                }
                index += 1;
            }

            SqlScanState::BlockComment => {
                if current == '*' && next == Some('/') {
                    state = SqlScanState::Normal;
                    index += 2;
                } else {
                    index += 1;
                }
            }

            SqlScanState::SingleQuote => {
                if current == '\'' {
                    if next == Some('\'') {
                        index += 2;
                        continue;
                    }
                    state = SqlScanState::Normal;
                }
                index += 1;
            }

            SqlScanState::DoubleQuote => {
                if current == '"' {
                    if next == Some('"') {
                        index += 2;
                        continue;
                    }
                    state = SqlScanState::Normal;
                }
                index += 1;
            }
        }
    }

    result
}

pub struct RedshiftConnection {
    pub(crate) client: Arc<Mutex<OffRuntimeDrop<Client>>>,
    #[allow(dead_code)]
    pub(crate) ssh_tunnel: Option<SshTunnel>,
    /// The provided stream route the session was made over, when it was: a
    /// cancel opens its stream through it, and it keeps the hop alive.
    pub(crate) route: Option<StreamRoute>,
    pub(crate) cancel_token: CancelToken,
    pub(crate) cancel_tls: Option<MakeTlsConnector>,
    pub(crate) active_query: Arc<RwLock<Option<Uuid>>>,
    pub(crate) cancelled: Arc<AtomicBool>,
}

struct RedshiftCancelHandle {
    active_query: Arc<RwLock<Option<Uuid>>>,
    route: Option<StreamRoute>,
    cancel_token: CancelToken,
    cancel_tls: Option<MakeTlsConnector>,
    cancelled: Arc<AtomicBool>,
}

impl RedshiftCancelHandle {
    fn send_cancel(&self) -> Result<(), DbError> {
        send_cancel(
            &self.cancel_token,
            self.cancel_tls.as_ref(),
            self.route.as_ref(),
        )
    }
}

impl RedshiftConnection {
    fn send_cancel(&self) -> Result<(), DbError> {
        send_cancel(
            &self.cancel_token,
            self.cancel_tls.as_ref(),
            self.route.as_ref(),
        )
    }
}

/// Sends a server cancel request. A session made over a provided stream
/// cancels over one too, through the same hop; any other session reuses the
/// connector that established it, so a TLS session is never cancelled in
/// clear.
fn send_cancel(
    cancel_token: &CancelToken,
    tls: Option<&MakeTlsConnector>,
    route: Option<&StreamRoute>,
) -> Result<(), DbError> {
    let sent = match (route, tls) {
        (Some(route), tls) => route.cancel(cancel_token, tls),
        (None, Some(tls)) => cancel_token
            .cancel_query(tls.clone())
            .map_err(|e| DbError::QueryFailed(format!("Failed to cancel query: {e}").into())),
        (None, None) => cancel_token
            .cancel_query(NoTls)
            .map_err(|e| DbError::QueryFailed(format!("Failed to cancel query: {e}").into())),
    };
    sent.inspect_err(|error| log::error!("[CANCEL] Failed to cancel Redshift query: {error}"))
}

/// Reports whether `execute` is currently running a cancellable query.
///
/// The server applies a cancel request to whatever statement is executing
/// when it arrives, so a cancel is only sent while the marker is set. Other
/// calls that hold the client mutex, such as `ping` or schema loads, never
/// set it and are therefore never cancelled.
fn has_active_query(active_query: &RwLock<Option<Uuid>>) -> Result<bool, DbError> {
    let active = active_query
        .read()
        .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;

    Ok(active.is_some())
}

impl QueryCancelHandle for RedshiftCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);

        if !has_active_query(&self.active_query)? {
            log::debug!("[CANCEL] No Redshift query is running, no cancel request sent");
            return Ok(());
        }

        self.send_cancel()?;

        Ok(())
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// The statement `execute` is running, as a cancel request records it.
///
/// Called on the UI thread, so it never waits for the marker. The marker is
/// busy only while a statement starts or ends, or while an earlier cancel is
/// being sent with a statement waiting to end; none of those leaves a
/// statement for this cancel to stop.
fn recorded_active_query(active_query: &RwLock<Option<Uuid>>) -> ActiveQuery {
    match active_query.try_read() {
        Ok(active) => match *active {
            Some(id) => ActiveQuery::Running(QueryHandle { id }),
            None => ActiveQuery::Idle,
        },
        Err(TryLockError::WouldBlock) => ActiveQuery::Idle,
        Err(TryLockError::Poisoned(error)) => {
            log::warn!("[CANCEL] Failed to read the active Redshift query: {error}");
            ActiveQuery::Untracked
        }
    }
}

/// Calls `send` only while `query` is the statement `execute` is running.
///
/// The marker's read lock stays held while `send` runs. `execute` clears the
/// marker before it releases the client, so the next statement cannot start
/// until the cancel request is sent, and no request is sent for a statement
/// that already finished.
fn cancel_while_running(
    active_query: &RwLock<Option<Uuid>>,
    query: &QueryHandle,
    send: impl FnOnce() -> Result<(), DbError>,
) -> Result<(), DbError> {
    let active = active_query
        .read()
        .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

    if *active != Some(query.id) {
        log::debug!(
            "[CANCEL] Redshift query {} is no longer running, no cancel request sent",
            query.id
        );
        return Ok(());
    }

    let sent = send();
    drop(active);
    sent
}

struct ActiveQueryGuard<'a> {
    active_query: &'a RwLock<Option<Uuid>>,
}

impl<'a> ActiveQueryGuard<'a> {
    fn activate(active_query: &'a RwLock<Option<Uuid>>, query_id: Uuid) -> Result<Self, DbError> {
        let mut active = active_query
            .write()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;
        *active = Some(query_id);
        drop(active);

        Ok(Self { active_query })
    }
}

impl Drop for ActiveQueryGuard<'_> {
    fn drop(&mut self) {
        match self.active_query.write() {
            Ok(mut active) => *active = None,
            Err(error) => {
                log::warn!("[CLEANUP] Failed to clear active Redshift query state: {error}");
            }
        }
    }
}

impl Connection for RedshiftConnection {
    fn metadata(&self) -> &DriverMetadata {
        &METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;
        client
            .simple_query("SELECT 1")
            .map_err(|e| format_redshift_query_error(&e))?;
        Ok(())
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        if req.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "Redshift cannot enforce a requested statement timeout before execution"
                    .to_string(),
            ));
        }

        ensure_read_only(&req.sql)?;

        self.cancelled.store(false, Ordering::SeqCst);

        let start = Instant::now();
        let query_id = Uuid::new_v4();

        let mut client = match self.client.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };

        // Declared after `client` so it drops first: the marker must be cleared
        // before the connection is released, or a cancel arriving in between
        // would land on the next statement run on this connection.
        let active_query_guard = ActiveQueryGuard::activate(&self.active_query, query_id)?;

        let mut remaining_rows = req.limit.map(|limit| limit as usize);

        let statement_rows = if req.read_only.is_required() {
            run_read_only_statement(&mut client, &req.sql, &mut remaining_rows)?
        } else {
            run_statement(&mut client, &req.sql, &mut remaining_rows)?
        };

        drop(active_query_guard);
        drop(client);

        let mut result = QueryResult::table(
            statement_rows.columns,
            statement_rows.rows,
            None,
            start.elapsed(),
        );
        result.set_rows_truncated(statement_rows.truncated);
        Ok(result)
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        let active = self
            .active_query
            .read()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;

        if *active != Some(handle.id) {
            return Err(DbError::QueryFailed(
                "No matching active query to cancel".to_string().into(),
            ));
        }

        drop(active);

        self.send_cancel()
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);

        if !has_active_query(&self.active_query)? {
            log::debug!("[CANCEL] No Redshift query is running, no cancel request sent");
            return Ok(());
        }

        self.send_cancel()
    }

    fn active_query(&self) -> ActiveQuery {
        recorded_active_query(&self.active_query)
    }

    fn cancel_if_running(&self, query: &QueryHandle) -> Result<(), DbError> {
        cancel_while_running(&self.active_query, query, || {
            self.cancelled.store(true, Ordering::SeqCst);

            self.send_cancel()
        })
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(RedshiftCancelHandle {
            active_query: self.active_query.clone(),
            route: self.route.clone(),
            cancel_token: self.cancel_token.clone(),
            cancel_tls: self.cancel_tls.clone(),
            cancelled: self.cancelled.clone(),
        })
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;

        let databases = get_databases(&mut client)?;
        let current_database = get_current_database(&mut client)?;
        let schemas = get_schemas(&mut client)?;

        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database,
            schemas,
            tables: Vec::new(),
            views: Vec::new(),
        }))
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;

        get_databases(&mut client)
    }

    fn table_details(
        &self,
        _database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;

        get_table_details(&mut client, schema_name, table)
    }

    /// Redshift accepts (but does not enforce) PK/FK/UNIQUE constraints, so
    /// this driver populates them from the catalog like PostgreSQL — the
    /// `storage_hints` "Constraints advisory" entry is what tells the UI they
    /// are informational only. Redshift has no true indexes and no CHECK
    /// constraints, so those feature flags stay unset.
    fn schema_features(&self) -> SchemaFeatures {
        SchemaFeatures::FOREIGN_KEYS | SchemaFeatures::UNIQUE_CONSTRAINTS
    }

    fn table_view_features(&self) -> dbflux_core::TableViewFeatures {
        dbflux_core::TableViewFeatures::COLUMN_PROFILE
            | dbflux_core::TableViewFeatures::COLUMN_PROJECTION
    }

    fn table_profile(
        &self,
        table: &dbflux_core::TableRef,
    ) -> Result<dbflux_core::TableProfile, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {e}").into()))?;

        crate::table_views::table_profile(&mut client, table)
    }

    fn kind(&self) -> DbKind {
        DbKind::Redshift
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::ConnectionPerDatabase
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &REDSHIFT_DIALECT
    }
}

impl RelationalConnection for RedshiftConnection {}

impl ConnectionExt for RedshiftConnection {
    fn as_relational(&self) -> Option<&dyn RelationalConnection> {
        Some(self)
    }

    fn as_document(&self) -> Option<&dyn DocumentConnection> {
        None
    }

    fn as_keyvalue(&self) -> Option<&dyn KeyValueConnection> {
        None
    }
}

/// Wrapper that captures a column's raw wire bytes unconditionally.
///
/// The `postgres` crate's `FromSql<String>` only accepts the handful of OIDs
/// it recognises as textual, so Redshift's extended types (`SUPER`,
/// `VARBYTE`, `GEOMETRY`, `GEOGRAPHY`, `HLLSKETCH`) and any other
/// unrecognised type fail that check silently. This wrapper accepts every
/// type and copies the wire bytes verbatim — it never fails — so the actual
/// decode/fallback decision lives in the pure, unit-tested
/// [`decode_defensive_fallback`].
struct RedshiftRawBytes(Vec<u8>);

impl<'a> FromSql<'a> for RedshiftRawBytes {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(RedshiftRawBytes(raw.to_vec()))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

/// Decodes column `idx` as `T`, falling back to the defensive text decode
/// (see [`decode_defensive_fallback`]) when the typed decode itself fails.
///
/// A failed `try_get` means the value is present but this Rust type could
/// not decode it (e.g. a type/format mismatch) — that must not be conflated
/// with a genuine SQL NULL (`Ok(None)`), which is the only case that yields
/// `Value::Null`.
fn decode_typed_or_fallback<T>(
    row: &postgres::Row,
    idx: usize,
    oid: u32,
    type_name: &str,
    to_value: impl FnOnce(T) -> Value,
) -> Value
where
    T: for<'a> FromSql<'a>,
{
    match row.try_get::<_, Option<T>>(idx) {
        Ok(Some(value)) => to_value(value),
        Ok(None) => Value::Null,
        Err(_) => decode_via_raw_bytes(row, idx, oid, type_name, decode_defensive_fallback),
    }
}

/// Captures column `idx`'s raw wire bytes via [`RedshiftRawBytes`] (which
/// accepts every type) and hands them to `decode` for the final `Value`.
/// Used both as the fallback path for typed decode failures and directly for
/// types this driver never attempts to decode through a native Rust type.
fn decode_via_raw_bytes(
    row: &postgres::Row,
    idx: usize,
    oid: u32,
    type_name: &str,
    decode: impl FnOnce(u32, &str, Option<&[u8]>) -> Value,
) -> Value {
    match row.try_get::<_, Option<RedshiftRawBytes>>(idx) {
        Ok(raw) => decode(
            oid,
            type_name,
            raw.as_ref().map(|RedshiftRawBytes(bytes)| bytes.as_slice()),
        ),
        Err(error) => {
            log::info!(
                "Unsupported Redshift type '{type_name}' (oid {oid}) at column index {idx}: {error}"
            );
            Value::Unsupported(type_name.to_string())
        }
    }
}

/// Decodes a single column of a `postgres::Row` into a core `Value`.
///
/// Known scalar types decode through their native Rust representation.
/// Anything else (enums, domains, Redshift's extended types) falls back to
/// [`decode_defensive_fallback`], which degrades to `Value::Unsupported`
/// instead of panicking. `NUMERIC`/`DECIMAL` gets its own decoder,
/// [`decode_numeric_fallback`], because `f64: FromSql` never accepts that
/// OID: it decodes the binary `NUMERIC` wire format directly into an exact
/// `Value::Decimal` string, which is required to avoid silently corrupting or
/// dropping every decimal value.
///
/// `idx` is always in-bounds: callers derive it from `0..columns.len()` where
/// `columns` was itself built from the same row's column list.
#[allow(clippy::indexing_slicing)]
fn redshift_value_to_value(row: &postgres::Row, idx: usize) -> Value {
    let col_type = row.columns()[idx].type_();
    let type_name = col_type.name();
    let oid = col_type.oid();

    match type_name {
        "bool" => decode_typed_or_fallback::<bool>(row, idx, oid, type_name, Value::Bool),

        "int2" => {
            decode_typed_or_fallback::<i16>(row, idx, oid, type_name, |v| Value::Int(v as i64))
        }

        "int4" => {
            decode_typed_or_fallback::<i32>(row, idx, oid, type_name, |v| Value::Int(v as i64))
        }

        "int8" => decode_typed_or_fallback::<i64>(row, idx, oid, type_name, Value::Int),

        "float4" => {
            decode_typed_or_fallback::<f32>(row, idx, oid, type_name, |v| Value::Float(v as f64))
        }

        "float8" => decode_typed_or_fallback::<f64>(row, idx, oid, type_name, Value::Float),

        "numeric" => decode_via_raw_bytes(row, idx, oid, type_name, decode_numeric_fallback),

        "text" | "varchar" | "bpchar" | "name" => {
            decode_typed_or_fallback::<String>(row, idx, oid, type_name, Value::Text)
        }

        "date" => decode_typed_or_fallback::<NaiveDate>(row, idx, oid, type_name, Value::Date),

        "time" => decode_typed_or_fallback::<NaiveTime>(row, idx, oid, type_name, Value::Time),

        "timestamp" => {
            decode_typed_or_fallback::<NaiveDateTime>(row, idx, oid, type_name, |timestamp| {
                Value::DateTime(DateTime::<Utc>::from_naive_utc_and_offset(timestamp, Utc))
            })
        }

        "timestamptz" => {
            decode_typed_or_fallback::<DateTime<Utc>>(row, idx, oid, type_name, Value::DateTime)
        }

        "inet" => decode_typed_or_fallback::<IpAddr>(row, idx, oid, type_name, |ip| {
            Value::Text(ip.to_string())
        }),

        "bytea" => decode_typed_or_fallback::<Vec<u8>>(row, idx, oid, type_name, Value::Bytes),

        _ => decode_via_raw_bytes(row, idx, oid, type_name, decode_defensive_fallback),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        RedshiftConnectParams, RedshiftSslMode, RedshiftTlsCerts, TlsVerification,
        build_base_config, build_tls_connector, ensure_read_only, load_client_identity,
        load_root_certificates,
    };

    #[test]
    fn read_only_check_also_ends_comments_at_a_carriage_return() {
        for sql in [
            "-- c\rSELECT * INTO copied FROM t",
            "SELECT 1 -- c\r INTO copied",
            "EXPLAIN -- c\r DELETE FROM t",
        ] {
            assert!(ensure_read_only(sql).is_err(), "{sql:?}");
        }

        assert!(ensure_read_only("-- note\r\nSELECT 1\r\n").is_ok());
    }
    use dbflux_core::DbError;
    use postgres::config::SslMode;
    use std::sync::RwLock;
    use std::time::Duration;
    use uuid::Uuid;

    fn drain_into_budget(
        produced: Vec<u32>,
        remaining_rows: &mut Option<usize>,
    ) -> (Vec<u32>, bool) {
        let mut source = produced.into_iter();
        super::retain_within_budget(
            || Ok::<_, DbError>(source.next()),
            remaining_rows,
            |value| value,
        )
        .expect("infallible source")
    }

    #[test]
    fn bounded_collection_retains_everything_within_the_budget() {
        let mut remaining = Some(5);

        let (rows, truncated) = drain_into_budget(vec![1, 2, 3], &mut remaining);

        assert_eq!(rows, vec![1, 2, 3]);
        assert!(!truncated);
        assert_eq!(remaining, Some(2));
    }

    #[test]
    fn bounded_collection_exactly_at_budget_is_not_truncated() {
        let mut remaining = Some(3);

        let (rows, truncated) = drain_into_budget(vec![1, 2, 3], &mut remaining);

        assert_eq!(rows, vec![1, 2, 3]);
        assert!(!truncated);
        assert_eq!(remaining, Some(0));
    }

    #[test]
    fn bounded_collection_drops_rows_past_the_budget_and_flags_truncation() {
        let mut remaining = Some(2);

        let (rows, truncated) = drain_into_budget(vec![1, 2, 3, 4], &mut remaining);

        assert_eq!(rows, vec![1, 2]);
        assert!(truncated);
        assert_eq!(remaining, Some(0));
    }

    #[test]
    fn bounded_collection_budget_is_shared_across_result_sets() {
        let mut remaining = Some(3);

        let (first, first_truncated) = drain_into_budget(vec![1, 2], &mut remaining);
        let (second, second_truncated) = drain_into_budget(vec![3, 4], &mut remaining);
        let (third, third_truncated) = drain_into_budget(vec![], &mut remaining);

        assert_eq!(first, vec![1, 2]);
        assert!(!first_truncated);
        assert_eq!(second, vec![3]);
        assert!(second_truncated);
        assert!(third.is_empty());
        assert!(!third_truncated);
    }

    #[test]
    fn bounded_collection_with_zero_limit_retains_nothing() {
        let mut remaining = Some(0);

        let (rows, truncated) = drain_into_budget(vec![1], &mut remaining);
        assert!(rows.is_empty());
        assert!(truncated);

        let (empty, empty_truncated) = drain_into_budget(vec![], &mut remaining);
        assert!(empty.is_empty());
        assert!(!empty_truncated);
    }

    #[test]
    fn unbounded_collection_retains_every_row() {
        let mut remaining = None;

        let (rows, truncated) = drain_into_budget(vec![1, 2, 3], &mut remaining);

        assert_eq!(rows, vec![1, 2, 3]);
        assert!(!truncated);
        assert_eq!(remaining, None);
    }

    #[test]
    fn bounded_collection_propagates_source_errors() {
        let mut remaining = Some(1);
        let outcome = super::retain_within_budget(
            || Err::<Option<u32>, _>(DbError::Cancelled),
            &mut remaining,
            |value| value,
        );

        assert!(matches!(outcome, Err(DbError::Cancelled)));
    }

    #[test]
    fn has_active_query_reports_false_when_nothing_is_running() {
        let marker = RwLock::new(None);

        assert!(!super::has_active_query(&marker).expect("read marker"));
    }

    #[test]
    fn has_active_query_reports_true_while_a_query_is_marked() {
        let marker = RwLock::new(Some(Uuid::new_v4()));

        assert!(super::has_active_query(&marker).expect("read marker"));
    }

    #[test]
    fn active_query_guard_marks_the_query_and_clears_it_on_drop() {
        let marker = RwLock::new(None);
        let query_id = Uuid::new_v4();

        let guard = super::ActiveQueryGuard::activate(&marker, query_id).expect("activate");
        assert_eq!(*marker.read().expect("read marker"), Some(query_id));

        drop(guard);
        assert_eq!(*marker.read().expect("read marker"), None);
    }

    #[test]
    fn cancel_while_running_sends_the_cancel_for_the_running_query() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(query.id));
        let mut sent = false;

        super::cancel_while_running(&marker, &query, || {
            sent = true;
            Ok(())
        })
        .expect("cancel");

        assert!(sent);
    }

    #[test]
    fn cancel_while_running_sends_nothing_once_the_query_finished() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(None);

        super::cancel_while_running(&marker, &query, || {
            panic!("no cancel may be sent for a finished query")
        })
        .expect("a finished query is not an error");
    }

    #[test]
    fn cancel_while_running_never_cancels_the_next_query() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(Uuid::new_v4()));

        super::cancel_while_running(&marker, &query, || {
            panic!("the cancel would stop the next query")
        })
        .expect("a superseded query is not an error");

        assert!(marker.read().expect("read marker").is_some());
    }

    #[test]
    fn cancel_while_running_holds_the_marker_until_the_cancel_is_sent() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(query.id));

        super::cancel_while_running(&marker, &query, || {
            assert!(
                matches!(marker.try_write(), Err(std::sync::TryLockError::WouldBlock)),
                "the query must not clear its marker, and so release the connection, mid-cancel"
            );
            Ok(())
        })
        .expect("cancel");

        assert!(marker.try_write().is_ok());
    }

    #[test]
    fn cancel_while_running_returns_the_send_failure() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(query.id));

        let result = super::cancel_while_running(&marker, &query, || {
            Err(DbError::QueryFailed("unreachable".to_string().into()))
        });

        assert!(matches!(result, Err(DbError::QueryFailed(_))));
    }

    #[test]
    fn recorded_active_query_reports_the_running_query_or_idle() {
        let query_id = Uuid::new_v4();

        assert!(matches!(
            super::recorded_active_query(&RwLock::new(Some(query_id))),
            dbflux_core::ActiveQuery::Running(handle) if handle.id == query_id
        ));
        assert!(matches!(
            super::recorded_active_query(&RwLock::new(None)),
            dbflux_core::ActiveQuery::Idle
        ));
    }

    #[test]
    fn recorded_active_query_does_not_wait_behind_a_queued_writer() {
        let marker = std::sync::Arc::new(RwLock::new(Some(Uuid::new_v4())));
        let reader = marker.read().expect("read marker");
        let writer = std::thread::spawn({
            let marker = marker.clone();
            move || *marker.write().expect("write marker") = None
        });
        std::thread::sleep(std::time::Duration::from_millis(100));

        let (sender, received) = std::sync::mpsc::channel();
        std::thread::spawn({
            let marker = marker.clone();
            move || {
                sender
                    .send(super::recorded_active_query(&marker))
                    .expect("send recorded query")
            }
        });
        let recorded = received
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("recorded_active_query must not wait for the marker");

        assert!(!matches!(recorded, dbflux_core::ActiveQuery::Untracked));
        drop(reader);
        writer.join().expect("writer");
    }

    #[test]
    fn recorded_active_query_does_not_wait_for_a_busy_marker() {
        let marker = RwLock::new(Some(Uuid::new_v4()));
        let _writer = marker.write().expect("write marker");

        assert!(matches!(
            super::recorded_active_query(&marker),
            dbflux_core::ActiveQuery::Idle
        ));
    }

    /// A real self-signed EC certificate (P-256) in PEM form, paired with
    /// [`TEST_CLIENT_KEY_PEM`]. It only needs to be a structurally valid
    /// certificate that `native_tls` accepts as a root CA and as a client
    /// identity; it is never used to complete a handshake in these tests.
    const TEST_CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIBhzCCAS2gAwIBAgIUfDqUB953evSPLrRZKIAd1X3MCjYwCgYIKoZIzj0EAwIw\nGTEXMBUGA1UEAwwOREJGbHV4IFRlc3QgQ0EwHhcNMjYwNzE0MDA1MjIyWhcNMzYw\nNzExMDA1MjIyWjAZMRcwFQYDVQQDDA5EQkZsdXggVGVzdCBDQTBZMBMGByqGSM49\nAgEGCCqGSM49AwEHA0IABOFT5ZRd/rfnrUqTlNwrr9re7uketQQVH75KLhtCI+20\nw/mw4zpxD6qN0stYTUGGgBIlEHLqiCst1FRYEW/SCcGjUzBRMB0GA1UdDgQWBBRE\nfkCdgdaJ5XNuMH8foiUchEXQSzAfBgNVHSMEGDAWgBREfkCdgdaJ5XNuMH8foiUc\nhEXQSzAPBgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIQD7tjjn6DCZ\nns9mSa35tCapkZPLQOL3lwhXI/9yZDr7WQIgejmcfurHGyGi88nkFtU3kvppcPU6\niDUm/dkd5PZo3ck=\n-----END CERTIFICATE-----\n";

    /// The PKCS#8 private key matching [`TEST_CA_PEM`], used to exercise the
    /// client-identity (mutual-TLS) load path.
    const TEST_CLIENT_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgZmGGhghb5mjXoMRq\nSIgHgMKHiGoK1t5+k0wO/C8gYC6hRANCAAThU+WUXf63561Kk5TcK6/a3u7pHrUE\nFR++Si4bQiPttMP5sOM6cQ+qjdLLWE1BhoASJRBy6ogrLdRUWBFv0gnB\n-----END PRIVATE KEY-----\n";

    /// Writes `contents` to a uniquely-named file under the system temp dir and
    /// returns its path. The caller is responsible for reading it back before
    /// the process exits; tests remove it explicitly.
    fn write_temp_file(label: &str, contents: &[u8]) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);

        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "dbflux_redshift_tls_{label}_{}_{unique}",
            std::process::id()
        ));

        std::fs::write(&path, contents).expect("temp file write should succeed");
        path
    }

    #[test]
    fn ssl_mode_parse_maps_every_libpq_value() {
        assert_eq!(RedshiftSslMode::parse("disable"), RedshiftSslMode::Disable);
        assert_eq!(RedshiftSslMode::parse("allow"), RedshiftSslMode::Prefer);
        assert_eq!(RedshiftSslMode::parse("prefer"), RedshiftSslMode::Prefer);
        assert_eq!(RedshiftSslMode::parse("require"), RedshiftSslMode::Require);
        assert_eq!(
            RedshiftSslMode::parse("verify-ca"),
            RedshiftSslMode::VerifyCa
        );
        assert_eq!(
            RedshiftSslMode::parse("verify-full"),
            RedshiftSslMode::VerifyFull
        );

        // Case-insensitive, and unknown/empty fall back to prefer.
        assert_eq!(RedshiftSslMode::parse("REQUIRE"), RedshiftSslMode::Require);
        assert_eq!(RedshiftSslMode::parse("bogus"), RedshiftSslMode::Prefer);
        assert_eq!(RedshiftSslMode::parse(""), RedshiftSslMode::Prefer);
    }

    #[test]
    fn verify_ca_checks_the_chain_but_not_the_hostname() {
        assert_eq!(
            RedshiftSslMode::VerifyCa.tls_verification(),
            TlsVerification {
                chain: true,
                hostname: false
            }
        );
        assert_eq!(
            RedshiftSslMode::VerifyFull.tls_verification(),
            TlsVerification {
                chain: true,
                hostname: true
            }
        );
        for mode in [RedshiftSslMode::Prefer, RedshiftSslMode::Require] {
            assert_eq!(
                mode.tls_verification(),
                TlsVerification {
                    chain: false,
                    hostname: false
                }
            );
        }
    }

    #[test]
    fn verify_ca_mandates_tls_at_the_protocol_level() {
        assert_eq!(
            RedshiftSslMode::VerifyCa.config_ssl_mode(),
            SslMode::Require
        );
    }

    #[test]
    fn special_characters_in_password_are_carried_opaquely() {
        // A password containing a space, a quote, a backslash, and a substring
        // that looks like another connection parameter would break a raw
        // `key=value` string; the builder must carry it verbatim.
        let password = "pa ss'wo\\rd sslmode=disable";

        let tls_certs = RedshiftTlsCerts::default();
        let params = RedshiftConnectParams {
            host: "cluster.example.com",
            port: 5439,
            user: "awsuser",
            password,
            database: "dev",
            ssl_mode: "verify-full",
            tls_certs: &tls_certs,
        };
        let ssl_mode = RedshiftSslMode::parse(params.ssl_mode);
        let config = build_base_config(&params, ssl_mode);

        assert_eq!(config.get_password(), Some(password.as_bytes()));

        // The `sslmode=disable` substring inside the password must not downgrade
        // the negotiated ssl mode: verify-full mandates TLS at the protocol
        // level (`Require`).
        assert_eq!(config.get_ssl_mode(), SslMode::Require);
        assert_eq!(config.get_dbname(), Some("dev"));
        assert_eq!(config.get_user(), Some("awsuser"));
    }

    #[test]
    fn build_base_config_reports_dbflux_as_the_application_name() {
        let tls_certs = RedshiftTlsCerts::default();
        let params = RedshiftConnectParams {
            host: "cluster.example.com",
            port: 5439,
            user: "awsuser",
            password: "secret",
            database: "dev",
            ssl_mode: "require",
            tls_certs: &tls_certs,
        };
        let config = build_base_config(&params, RedshiftSslMode::parse(params.ssl_mode));

        assert_eq!(
            config.get_application_name(),
            Some(dbflux_core::client_identity())
        );
    }

    #[test]
    fn build_base_config_applies_the_default_connect_timeout() {
        let tls_certs = RedshiftTlsCerts::default();
        let params = RedshiftConnectParams {
            host: "cluster.example.com",
            port: 5439,
            user: "awsuser",
            password: "secret",
            database: "dev",
            ssl_mode: "require",
            tls_certs: &tls_certs,
        };
        let config = build_base_config(&params, RedshiftSslMode::parse(params.ssl_mode));

        assert_eq!(config.get_connect_timeout(), Some(&Duration::from_secs(30)));
    }

    #[test]
    fn load_root_certificates_reads_a_valid_pem_file() {
        let path = write_temp_file("ca", TEST_CA_PEM.as_bytes());

        let result = load_root_certificates(&path.to_string_lossy());

        let removed = std::fs::remove_file(&path);
        match result {
            Ok(certificates) => assert_eq!(certificates.len(), 1),
            Err(error) => panic!("valid CA PEM should load: {error:?}"),
        }
        assert!(removed.is_ok());
    }

    #[test]
    fn load_root_certificates_adds_every_certificate_of_a_bundle() {
        let path = write_temp_file(
            "ca_bundle",
            format!("{TEST_CA_PEM}{TEST_CA_PEM}").as_bytes(),
        );

        let result = load_root_certificates(&path.to_string_lossy());

        let removed = std::fs::remove_file(&path);
        match result {
            Ok(certificates) => assert_eq!(certificates.len(), 2),
            Err(error) => panic!("CA bundle should load: {error:?}"),
        }
        assert!(removed.is_ok());
    }

    #[test]
    fn load_root_certificates_errors_on_an_empty_file() {
        let path = write_temp_file("empty_ca", b"");

        let result = load_root_certificates(&path.to_string_lossy());

        let removed = std::fs::remove_file(&path);
        assert!(matches!(result, Err(DbError::ConnectionFailed(_))));
        assert!(removed.is_ok());
    }

    #[test]
    fn load_root_certificates_errors_on_a_non_utf8_file() {
        let path = write_temp_file("non_utf8_ca", &[0xff, 0xfe, 0x00, 0x80]);

        let result = load_root_certificates(&path.to_string_lossy());

        let removed = std::fs::remove_file(&path);
        assert!(matches!(result, Err(DbError::ConnectionFailed(_))));
        assert!(removed.is_ok());
    }

    #[test]
    fn build_tls_connector_ignores_a_stale_root_certificate_without_chain_validation() {
        let missing = std::env::temp_dir().join("dbflux_redshift_tls_stale_ca_does_not_exist");
        let certs = RedshiftTlsCerts {
            root_cert_path: Some(missing.to_string_lossy().to_string()),
            client_cert_path: None,
            client_key_path: None,
        };

        let require = build_tls_connector(RedshiftSslMode::Require.tls_verification(), &certs);
        assert!(
            require.is_ok(),
            "require must not load the root certificate"
        );

        let verify_ca = build_tls_connector(RedshiftSslMode::VerifyCa.tls_verification(), &certs);
        assert!(matches!(verify_ca, Err(DbError::ConnectionFailed(_))));
    }

    #[test]
    fn load_root_certificate_errors_on_missing_path() {
        let missing = std::env::temp_dir().join("dbflux_redshift_tls_missing_ca_does_not_exist");

        let result = load_root_certificates(&missing.to_string_lossy());

        assert!(matches!(result, Err(DbError::ConnectionFailed(_))));
    }

    #[test]
    fn load_root_certificate_errors_on_garbage_pem() {
        let path = write_temp_file("garbage_ca", b"not a certificate at all");

        let result = load_root_certificates(&path.to_string_lossy());

        let _removed = std::fs::remove_file(&path);
        assert!(matches!(result, Err(DbError::ConnectionFailed(_))));
    }

    #[test]
    fn load_client_identity_returns_none_when_no_paths_are_set() {
        let identity = load_client_identity(&RedshiftTlsCerts::default())
            .expect("no cert material should yield Ok(None)");
        assert!(identity.is_none());
    }

    #[test]
    fn load_client_identity_builds_identity_from_valid_cert_and_key() {
        let cert_path = write_temp_file("client_cert", TEST_CA_PEM.as_bytes());
        let key_path = write_temp_file("client_key", TEST_CLIENT_KEY_PEM.as_bytes());

        let certs = RedshiftTlsCerts {
            root_cert_path: None,
            client_cert_path: Some(cert_path.to_string_lossy().to_string()),
            client_key_path: Some(key_path.to_string_lossy().to_string()),
        };

        let result = load_client_identity(&certs);

        let _c = std::fs::remove_file(&cert_path);
        let _k = std::fs::remove_file(&key_path);
        match result {
            Ok(Some(_)) => {}
            Ok(None) => panic!("valid client cert+key should build an identity, got Ok(None)"),
            Err(error) => panic!("valid client cert+key should build an identity: {error:?}"),
        }
    }

    #[test]
    fn load_client_identity_errors_when_only_the_certificate_is_set() {
        let certs = RedshiftTlsCerts {
            root_cert_path: None,
            client_cert_path: Some("/some/cert.pem".to_string()),
            client_key_path: None,
        };

        assert!(matches!(
            load_client_identity(&certs),
            Err(DbError::ConnectionFailed(_))
        ));
    }

    #[test]
    fn load_client_identity_errors_when_only_the_key_is_set() {
        let certs = RedshiftTlsCerts {
            root_cert_path: None,
            client_cert_path: None,
            client_key_path: Some("/some/key.pem".to_string()),
        };

        assert!(matches!(
            load_client_identity(&certs),
            Err(DbError::ConnectionFailed(_))
        ));
    }

    #[test]
    fn load_client_identity_errors_on_unreadable_cert_path() {
        let key_path = write_temp_file("lonely_key", TEST_CLIENT_KEY_PEM.as_bytes());

        let certs = RedshiftTlsCerts {
            root_cert_path: None,
            client_cert_path: Some(
                std::env::temp_dir()
                    .join("dbflux_redshift_tls_missing_client_cert")
                    .to_string_lossy()
                    .to_string(),
            ),
            client_key_path: Some(key_path.to_string_lossy().to_string()),
        };

        let result = load_client_identity(&certs);

        let _k = std::fs::remove_file(&key_path);
        assert!(matches!(result, Err(DbError::ConnectionFailed(_))));
    }

    #[test]
    fn client_identity_errors_never_leak_key_contents() {
        let cert_path = write_temp_file("leak_cert", TEST_CA_PEM.as_bytes());
        let key_path = write_temp_file(
            "leak_key",
            b"-----BEGIN PRIVATE KEY-----\nSUPERSECRETKEYBYTES\n-----END PRIVATE KEY-----\n",
        );

        let certs = RedshiftTlsCerts {
            root_cert_path: None,
            client_cert_path: Some(cert_path.to_string_lossy().to_string()),
            client_key_path: Some(key_path.to_string_lossy().to_string()),
        };

        let result = load_client_identity(&certs);

        let _c = std::fs::remove_file(&cert_path);
        let _k = std::fs::remove_file(&key_path);

        let Err(DbError::ConnectionFailed(error)) = result else {
            panic!("expected a ConnectionFailed error for a bad key");
        };
        let message = error.to_string();
        assert!(
            !message.contains("SUPERSECRETKEYBYTES"),
            "error message must never contain private key contents: {message}"
        );
    }

    #[test]
    fn select_is_allowed() {
        assert!(ensure_read_only("SELECT * FROM users").is_ok());
        assert!(ensure_read_only("select id from orders where id = 1").is_ok());
    }

    #[test]
    fn metadata_statements_are_allowed() {
        assert!(ensure_read_only("EXPLAIN SELECT 1").is_ok());
        assert!(ensure_read_only("SHOW search_path").is_ok());
        assert!(ensure_read_only("").is_ok());
    }

    #[test]
    fn insert_is_rejected() {
        let result = ensure_read_only("INSERT INTO users (name) VALUES ('a')");
        assert!(matches!(result, Err(DbError::NotSupported(_))));
    }

    #[test]
    fn update_is_rejected() {
        let result = ensure_read_only("UPDATE users SET name = 'a' WHERE id = 1");
        assert!(matches!(result, Err(DbError::NotSupported(_))));
    }

    #[test]
    fn delete_is_rejected() {
        let result = ensure_read_only("DELETE FROM users WHERE id = 1");
        assert!(matches!(result, Err(DbError::NotSupported(_))));
    }

    #[test]
    fn ddl_statements_are_rejected() {
        for sql in [
            "CREATE TABLE t (id int)",
            "DROP TABLE users",
            "TRUNCATE TABLE users",
            "ALTER TABLE users ADD COLUMN x int",
        ] {
            let result = ensure_read_only(sql);
            assert!(
                matches!(result, Err(DbError::NotSupported(_))),
                "expected {sql:?} to be rejected"
            );
        }
    }

    #[test]
    fn rejection_message_never_dumps_raw_debug_output() {
        let Err(DbError::NotSupported(message)) = ensure_read_only("DELETE FROM users") else {
            panic!("expected DbError::NotSupported");
        };

        assert!(!message.contains("ExecutionClassification"));
        assert!(message.contains("read-only"));
    }

    #[test]
    fn select_into_is_rejected() {
        let result = ensure_read_only("SELECT a INTO t FROM x");
        assert!(matches!(result, Err(DbError::NotSupported(_))));
    }

    #[test]
    fn select_into_is_rejected_regardless_of_case_and_whitespace() {
        for sql in [
            "select a into t from x",
            "SELECT a\nINTO\tt FROM x",
            "  SELECT a INTO t FROM x  ",
        ] {
            let result = ensure_read_only(sql);
            assert!(
                matches!(result, Err(DbError::NotSupported(_))),
                "expected {sql:?} to be rejected"
            );
        }
    }

    #[test]
    fn select_into_as_column_alias_or_literal_is_not_a_false_positive() {
        for sql in [
            "SELECT a AS into_col FROM x",
            "SELECT 'into' FROM x",
            "SELECT /* into */ 1",
            "SELECT point_into FROM x",
        ] {
            assert!(
                ensure_read_only(sql).is_ok(),
                "expected {sql:?} to be allowed"
            );
        }
    }

    #[test]
    fn plain_select_and_cte_are_still_allowed() {
        assert!(ensure_read_only("SELECT 1").is_ok());
        assert!(ensure_read_only("WITH c AS (SELECT 1) SELECT * FROM c").is_ok());
    }

    #[test]
    fn cte_prefixed_select_into_is_rejected() {
        let result = ensure_read_only("WITH c AS (SELECT 1) SELECT a INTO t FROM c");
        assert!(matches!(result, Err(DbError::NotSupported(_))));
    }

    #[test]
    fn cte_without_into_is_allowed() {
        for sql in [
            "WITH c AS (SELECT 1) SELECT * FROM c",
            "WITH c AS (SELECT 1) SELECT a AS into_col FROM c",
        ] {
            assert!(
                ensure_read_only(sql).is_ok(),
                "expected {sql:?} to be allowed"
            );
        }
    }

    #[test]
    fn explain_wrapping_a_write_is_rejected() {
        for sql in [
            "EXPLAIN ANALYZE DELETE FROM users",
            "EXPLAIN ANALYZE INSERT INTO users (name) VALUES ('a')",
            "EXPLAIN VERBOSE UPDATE users SET name = 'a'",
            "EXPLAIN DROP TABLE users",
        ] {
            assert!(
                matches!(ensure_read_only(sql), Err(DbError::NotSupported(_))),
                "expected {sql:?} to be rejected"
            );
        }
    }

    #[test]
    fn data_modifying_cte_is_rejected() {
        for sql in [
            "WITH c AS (DELETE FROM users RETURNING *) SELECT * FROM c",
            "WITH c AS (INSERT INTO users (name) VALUES ('a') RETURNING id) SELECT * FROM c",
            "WITH c AS (UPDATE users SET name = 'a' RETURNING id) SELECT * FROM c",
        ] {
            assert!(
                matches!(ensure_read_only(sql), Err(DbError::NotSupported(_))),
                "expected {sql:?} to be rejected"
            );
        }
    }

    #[test]
    fn reads_colliding_with_write_keywords_are_allowed() {
        for sql in [
            "EXPLAIN SELECT * FROM delete_log",
            "EXPLAIN SELECT a AS drop_ts FROM t",
            "EXPLAIN SELECT 'delete' FROM t",
            "WITH c AS (SELECT 1) SELECT * FROM c JOIN update_history u ON u.id = c.id",
            "WITH c AS (SELECT 1) SELECT * FROM c -- delete this later",
        ] {
            assert!(
                ensure_read_only(sql).is_ok(),
                "expected {sql:?} to be allowed"
            );
        }
    }

    #[test]
    fn multiple_statements_are_rejected() {
        // `EXPLAIN`/`SHOW`-led buffers are the load-bearing cases: the shared
        // classifier maps their leading keyword straight to `Metadata` without
        // a multi-statement check, so without this guard the trailing DROP/
        // DELETE would reach the wire. The `SELECT`-led cases are also rejected
        // (belt-and-suspenders with the classifier's own check).
        for sql in [
            "SELECT 1; DELETE FROM t",
            "SELECT 1; SELECT 2",
            "EXPLAIN SELECT 1; DROP TABLE t",
            "SHOW search_path; DELETE FROM t",
        ] {
            let Err(DbError::NotSupported(message)) = ensure_read_only(sql) else {
                panic!("expected {sql:?} to be rejected as NotSupported");
            };
            assert!(
                message.contains("multiple statements"),
                "expected {sql:?} to be rejected by the multi-statement guard, got: {message}"
            );
        }
    }

    #[test]
    fn single_statement_with_trailing_semicolon_is_allowed() {
        for sql in [
            "SELECT 1;",
            "SELECT * FROM users ;",
            "WITH c AS (SELECT 1) SELECT * FROM c;",
        ] {
            assert!(
                ensure_read_only(sql).is_ok(),
                "expected {sql:?} to be allowed"
            );
        }
    }

    #[test]
    fn semicolon_inside_string_or_comment_is_not_a_statement_separator() {
        for sql in ["SELECT ';'", "SELECT 1 -- a; b", "SELECT 1 /* a; b */"] {
            assert!(
                ensure_read_only(sql).is_ok(),
                "expected {sql:?} to be allowed"
            );
        }
    }
}
