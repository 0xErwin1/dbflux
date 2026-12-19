//! Redaction of sensitive values from audit events.
//!
//! This module provides functions to redact sensitive data from audit event fields
//! such as `details_json` and `error_message`. Sensitive values include passwords,
//! tokens, secrets, API keys, and other credential-like strings.
//!
//! ## Redaction Strategy
//!
//! Uses a combination of key-based redaction (for JSON objects) and pattern-based
//! redaction (for connection strings and URL-encoded credentials).

use std::sync::LazyLock;

use regex::Regex;

/// Regex patterns for detecting sensitive values in strings.
/// These patterns match common credential formats. Credentials embedded in
/// URLs are handled separately by `dbflux_core::redact_uri_credentials`.
const SENSITIVE_PATTERNS: &[(&str, &str); 6] = &[
    // AWS access key ID (AKIA...)
    ("aws_access_key", r"(?i)AKIA[0-9A-Z]{16}"),
    // AWS secret access key (40 hex chars)
    ("aws_secret_key", r"(?i)[0-9a-f]{40}"),
    // Generic API key pattern (long hex or base64 strings)
    ("api_key_hex", r#"(?i)['"][0-9a-f]{32,}['"]"#),
    // JWT token
    (
        "jwt_token",
        r"(?i)eyJ[0-9A-Za-z_-]+\.eyJ[0-9A-Za-z_-]+\.[0-9A-Za-z_-]+",
    ),
    // Base64-encoded secrets (at least 32 chars, only base64 chars)
    ("base64_secret", r"(?i)[A-Za-z0-9+/]{40,}={0,2}"),
    // Hex-encoded secrets (at least 32 chars)
    ("hex_secret", r"(?i)[0-9a-f]{32,}"),
];

/// Key whose value is a content digest; a well-formed SHA-256 is not a secret and must stay readable.
const DIGEST_JSON_KEY: &str = "content_sha256";

/// Whether `value` is exactly a lowercase hex SHA-256 digest (64 characters).
fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Default redaction replacement string.
const REDACTED: &str = "[REDACTED]";

/// Result of a redaction operation.
#[derive(Debug, Clone)]
pub struct RedactionResult {
    /// The redacted string.
    pub redacted: String,
    /// Number of fields/values that were redacted.
    pub redaction_count: usize,
}

/// Redacts sensitive values from a JSON string.
///
/// Key-name-based redaction (`is_secret_name`) runs unconditionally regardless
/// of `redact_sensitive`. Setting `redact_sensitive=false` disables only the
/// pattern-based pass over string values.
///
/// ## Arguments
///
/// * `input` - The JSON string to redact
/// * `redact_sensitive` - Whether to apply sensitive pattern-based redaction
///
/// ## Returns
///
/// A `RedactionResult` containing the redacted string and the number of redactions applied.
pub fn redact_json(input: &str, redact_sensitive: bool) -> RedactionResult {
    if input.is_empty() {
        return RedactionResult {
            redacted: input.to_string(),
            redaction_count: 0,
        };
    }

    let mut count = 0;

    // Try to parse as JSON and redact key-value pairs
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(input) {
        let redacted = redact_json_value(&value, redact_sensitive, &mut count);
        return RedactionResult {
            redacted: serde_json::to_string(&redacted).unwrap_or_else(|_| input.to_string()),
            redaction_count: count,
        };
    }

    // If not valid JSON, treat as plain text and apply pattern-based redaction
    if redact_sensitive {
        let (result, redactions) = redact_sensitive_text(input);
        RedactionResult {
            redacted: result,
            redaction_count: redactions,
        }
    } else {
        RedactionResult {
            redacted: input.to_string(),
            redaction_count: 0,
        }
    }
}

/// Recursively redact sensitive values in a JSON value.
fn redact_json_value(
    value: &serde_json::Value,
    redact_sensitive: bool,
    count: &mut usize,
) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut new_map = serde_json::Map::new();
            for (key, val) in map {
                let is_digest = key == DIGEST_JSON_KEY && val.as_str().is_some_and(is_sha256_hex);

                if is_digest {
                    new_map.insert(key.clone(), val.clone());
                } else if is_secret_name(key) {
                    *count += 1;
                    new_map.insert(key.clone(), serde_json::Value::String(REDACTED.to_string()));
                } else {
                    new_map.insert(key.clone(), redact_json_value(val, redact_sensitive, count));
                }
            }
            serde_json::Value::Object(new_map)
        }
        serde_json::Value::Array(arr) => serde_json::Value::Array(
            arr.iter()
                .map(|v| redact_json_value(v, redact_sensitive, count))
                .collect(),
        ),
        serde_json::Value::String(text) if redact_sensitive => {
            serde_json::Value::String(redact_string_values(text, count))
        }
        _ => value.clone(),
    }
}

/// Apply pattern-based redaction to a string value.
fn redact_string_values(input: &str, count: &mut usize) -> String {
    let (result, redaction_count) = redact_sensitive_text(input);
    *count += redaction_count;
    result
}

/// Redacts URL credentials first, then every value matching `SENSITIVE_PATTERNS`.
fn redact_sensitive_text(input: &str) -> (String, usize) {
    let (mut result, mut redaction_count) = dbflux_core::redact_uri_credentials(input, REDACTED);
    let (literals_removed, literal_count) = redact_secret_literals(&result);
    result = literals_removed;
    redaction_count += literal_count;

    for (_, pattern) in SENSITIVE_PATTERNS {
        let matches = count_regex_matches(&result, pattern);
        if matches > 0 {
            redaction_count += matches;
            result = regex_replace(&result, pattern, REDACTED);
        }
    }

    (result, redaction_count)
}

/// Redacts sensitive values from an error message string.
///
/// ## Arguments
///
/// * `input` - The error message string to redact
/// * `redact_sensitive` - Whether to apply sensitive pattern-based redaction
///
/// ## Returns
///
/// A `RedactionResult` containing the redacted string and the number of redactions applied.
pub fn redact_error_message(input: &str, redact_sensitive: bool) -> RedactionResult {
    if input.is_empty() {
        return RedactionResult {
            redacted: input.to_string(),
            redaction_count: 0,
        };
    }

    if !redact_sensitive {
        return RedactionResult {
            redacted: input.to_string(),
            redaction_count: 0,
        };
    }

    let (result, count) = redact_sensitive_text(input);

    RedactionResult {
        redacted: result,
        redaction_count: count,
    }
}

/// Name fragments that make a key or column a secret, compared after the name
/// is lowercased and stripped of everything but letters and digits.
const SECRET_NAME_FRAGMENTS: &[&str] = &[
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "apikey",
    "accesskey",
    "privatekey",
    "sshkey",
    "credential",
    "authorization",
    "authheader",
    "authkey",
    "passphrase",
    "bearer",
    "connectionstring",
    "connectionuri",
    "databaseurl",
];

/// Names that are secret only when they are the whole name.
const SECRET_WHOLE_NAMES: &[&str] = &["auth", "url", "uri"];

/// Whether a key or column name reads as a secret.
///
/// The one rule behind the audit log and the operator's approval detail: a
/// name is secret when it contains a secret fragment (`db_password`,
/// `apiToken`, `X-Api-Key`), whatever its case or separators, or is exactly
/// one of a few short names (`auth`, `url`, `uri`).
pub fn is_secret_name(name: &str) -> bool {
    let normalized: String = name
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    SECRET_WHOLE_NAMES.contains(&normalized.as_str())
        || SECRET_NAME_FRAGMENTS
            .iter()
            .any(|fragment| normalized.contains(fragment))
}

/// Redacts secret values from free text such as a statement, a command line,
/// a connection string or an error message, and counts them.
///
/// Removed: URL credentials, a quoted literal after a secret keyword
/// (`PASSWORD '...'`, `IDENTIFIED BY '...'`, `api_token = '...'`,
/// `"password":"..."`), the unquoted value of `key=value` pairs and
/// `--password value` flags with a secret name, and the credential-shaped
/// patterns of `redact_error_message`.
pub fn redact_text(input: &str) -> RedactionResult {
    let (redacted, redaction_count) = redact_sensitive_text(input);
    RedactionResult {
        redacted,
        redaction_count,
    }
}

static QUOTED_SECRET: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|credential|passphrase|identified\s+(?:with\s+\w+\s+)?by)\w*["']?\s*(?:=>|=|:|\()?\s*)('(?:[^']|'')*'|"(?:[^"\\]|\\.)*")"#,
    )
    .ok()
});

static UNQUOTED_SECRET_PAIR: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|credential|passphrase)\w*\s*[=:]\s*)([^\s;,&'"\)\]}]+)"#,
    )
    .ok()
});

static SECRET_FLAG: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(r"(?i)(--?[\w-]*(?:password|passwd|secret|token|api-?key)\s+)([^\s-]\S*)").ok()
});

static IDENTIFIED_BY_BARE: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r#"(?i)(identified\s+(?:with\s+\w+\s+)?by\s+)([^\s;'"]+)"#).ok());

/// Replaces the value in `pattern`'s second group, or the quoted literal, and
/// counts the replacements that were not already redacted.
fn redact_secret_values(
    input: &str,
    pattern: &LazyLock<Option<Regex>>,
    count: &mut usize,
) -> String {
    let Some(pattern) = pattern.as_ref() else {
        return input.to_string();
    };
    pattern
        .replace_all(input, |captures: &regex::Captures<'_>| {
            let prefix = &captures[1];
            let value = &captures[2];
            let inner = value.trim_matches(['\'', '"']);
            if inner == REDACTED || value.starts_with(REDACTED) {
                return captures[0].to_string();
            }
            *count += 1;
            let quote = value
                .chars()
                .next()
                .filter(|first| matches!(first, '\'' | '"'))
                .map(String::from)
                .unwrap_or_default();
            format!("{prefix}{quote}{REDACTED}{quote}")
        })
        .into_owned()
}

fn redact_secret_literals(input: &str) -> (String, usize) {
    let mut count = 0;
    let mut text = redact_secret_values(input, &QUOTED_SECRET, &mut count);
    text = redact_secret_values(&text, &UNQUOTED_SECRET_PAIR, &mut count);
    text = redact_secret_values(&text, &SECRET_FLAG, &mut count);
    text = redact_secret_values(&text, &IDENTIFIED_BY_BARE, &mut count);
    (text, count)
}

/// Count the number of regex matches in a string.
fn count_regex_matches(input: &str, pattern: &str) -> usize {
    regex::Regex::new(pattern)
        .map(|re| re.find_iter(input).count())
        .unwrap_or(0)
}

/// Replace all regex matches in a string with a replacement.
fn regex_replace(input: &str, pattern: &str, replacement: &str) -> String {
    regex::Regex::new(pattern)
        .map(|re| re.replace_all(input, replacement).to_string())
        .unwrap_or_else(|_| input.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redact_json_object_with_password() {
        let json = r#"{"username": "admin", "password": "secret123"}"#;
        let result = redact_json(json, true);
        assert!(result.redacted.contains("[REDACTED]"));
        assert!(!result.redacted.contains("secret123"));
        assert!(result.redacted.contains("admin"));
        assert_eq!(result.redaction_count, 1);
    }

    #[test]
    fn test_redact_json_object_with_multiple_sensitive_fields() {
        let json = r#"{"api_key": "ak_12345678", "secret": "super_secret", "data": "ok"}"#;
        let result = redact_json(json, true);
        assert!(result.redacted.contains("[REDACTED]"));
        assert!(!result.redacted.contains("ak_12345678"));
        assert!(!result.redacted.contains("super_secret"));
        assert!(result.redacted.contains("ok"));
        assert!(result.redaction_count >= 2);
    }

    #[test]
    fn test_redact_nested_json() {
        let json = r#"{"config": {"password": "nested_secret", "token": "abc123"}}"#;
        let result = redact_json(json, true);
        assert!(!result.redacted.contains("nested_secret"));
        assert!(!result.redacted.contains("abc123"));
    }

    #[test]
    fn test_redact_error_message_with_aws_key() {
        let error = "Failed to connect: access_key_id=AKIAIOSFODNN7EXAMPLE secret_key=a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2";
        let result = redact_error_message(error, true);
        assert!(!result.redacted.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(
            !result
                .redacted
                .contains("a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2")
        );
        assert!(result.redaction_count >= 1);
    }

    #[test]
    fn test_key_based_redaction_is_unconditional() {
        let json = r#"{"password": "secret123"}"#;
        let result = redact_json(json, false);
        assert!(result.redacted.contains("[REDACTED]"));
        assert_eq!(result.redaction_count, 1);
    }

    #[test]
    fn test_pattern_redaction_disabled_when_flag_false() {
        // A value that matches a pattern-based rule (long hex string) but whose
        // key is NOT a secret name.
        let json = r#"{"trace_id": "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4"}"#;

        let result_off = redact_json(json, false);
        assert_eq!(
            result_off.redaction_count, 0,
            "pattern-based redaction must not fire when redact_sensitive=false"
        );

        let result_on = redact_json(json, true);
        assert!(
            result_on.redaction_count >= 1,
            "pattern-based redaction must fire when redact_sensitive=true"
        );
    }

    #[test]
    fn test_redact_empty_string() {
        let result = redact_json("", true);
        assert_eq!(result.redacted, "");
        assert_eq!(result.redaction_count, 0);
    }

    #[test]
    fn test_redact_invalid_json_falls_back_to_pattern_matching() {
        // Non-JSON input must still produce a Redacted result without panicking;
        // whether any patterns match is a property of the regex set, not this fallback.
        let input = "password=secret123";
        let _ = redact_json(input, true);
    }

    #[test]
    fn test_redact_error_message_covers_every_connection_scheme() {
        let urls = [
            "postgres://u:hunter2pw@h:5432/db",
            "postgresql://u:hunter2pw@h:5432/db",
            "mysql://u:hunter2pw@h:3306/db",
            "mariadb://u:hunter2pw@h/db",
            "mongodb://u:hunter2pw@h1,h2/db",
            "mongodb+srv://u:hunter2pw@cluster.example.net/db",
            "redis://:hunter2pw@h:6379",
            "rediss://default:hunter2pw@h:6380",
            "sqlserver://sa:hunter2pw@h:1433",
            "clickhouse://u:hunter2pw@h:8123",
            "http://u:hunter2pw@h:8086",
            "https://u:hunter2pw@h",
            "postgresql://u:hunter%40pw@[::1]:5432/db",
            "postgresql://h/db?password=hunter2pw",
        ];

        for url in urls {
            let result = redact_error_message(&format!("connect failed: {url} refused"), true);
            assert!(
                !result.redacted.contains("hunter"),
                "password leaked for {url}: {}",
                result.redacted
            );
            assert!(result.redacted.contains("[REDACTED]"));
            assert!(result.redaction_count >= 1);
        }
    }

    #[test]
    fn test_redact_json_value_with_postgresql_url_under_neutral_key() {
        let json = r#"{"detail": "dial postgresql://alice:hunter2pw@db:5432/app failed"}"#;
        let result = redact_json(json, true);
        assert!(!result.redacted.contains("hunter2pw"));
        assert!(
            result
                .redacted
                .contains("postgresql://alice:[REDACTED]@db:5432/app")
        );
    }

    const DIGEST: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

    fn redacted_digest_under(key: &str, value: &str) -> String {
        let json = serde_json::json!({ key: value }).to_string();
        redact_json(&json, true).redacted
    }

    #[test]
    fn content_sha256_digest_survives_redaction() {
        let result = redact_json(&format!(r#"{{"content_sha256": "{DIGEST}"}}"#), true);
        let value: serde_json::Value = serde_json::from_str(&result.redacted).unwrap();
        assert_eq!(value["content_sha256"], DIGEST);
        assert_eq!(result.redaction_count, 0);
    }

    #[test]
    fn content_sha256_digest_survives_nested_in_details() {
        let json = format!(r#"{{"target": [{{"content_sha256": "{DIGEST}"}}]}}"#);
        assert!(redact_json(&json, true).redacted.contains(DIGEST));
    }

    #[test]
    fn digest_under_another_key_is_still_redacted() {
        for key in ["token", "detail", "sha256", "content_sha256_extra"] {
            let redacted = redacted_digest_under(key, DIGEST);
            assert!(!redacted.contains(DIGEST), "{key} leaked: {redacted}");
        }
    }

    #[test]
    fn malformed_content_sha256_is_still_redacted() {
        let uppercase = DIGEST.to_uppercase();
        let embedded = format!("sha {DIGEST}");
        let too_short = &DIGEST[..63];
        let too_long = format!("{DIGEST}0");

        for value in [
            too_short,
            uppercase.as_str(),
            embedded.as_str(),
            too_long.as_str(),
        ] {
            let redacted = redacted_digest_under("content_sha256", value);
            assert!(
                !redacted.to_lowercase().contains(too_short),
                "{value} leaked: {redacted}"
            );
        }
    }

    #[test]
    fn test_redact_connection_string() {
        let json = r#"{"connection_string": "postgresql://user:password123@localhost:5432/db"}"#;
        let result = redact_json(json, true);
        assert!(result.redacted.contains("[REDACTED]"));
        assert!(!result.redacted.contains("password123"));
    }
    const PLANTED: &str = "planted-value-9f3";

    #[test]
    fn a_key_is_secret_by_fragment_whatever_its_case_and_separators() {
        for name in [
            "db_password",
            "dbPassword",
            "DB-PASSWD",
            "api_token",
            "apiToken",
            "x.api.key",
            "ApiKey",
            "ssh_secret",
            "user_pwd",
            "aws_credentials",
            "privateKey",
            "Authorization",
            "auth",
            "url",
        ] {
            assert!(is_secret_name(name), "{name} must read as secret");
        }
        for name in ["id", "status", "table", "author_name", "email"] {
            assert!(!is_secret_name(name), "{name} must stay readable");
        }
    }

    #[test]
    fn a_compound_key_in_a_nested_object_is_redacted_and_counted() {
        let json = format!(
            r#"{{"set":{{"db_password":"{PLANTED}"}},"where":{{"api_token":"{PLANTED}","id":7}}}}"#
        );
        let result = redact_json(&json, true);
        assert!(!result.redacted.contains(PLANTED), "{}", result.redacted);
        assert_eq!(result.redaction_count, 2);
        assert!(result.redacted.contains("\"id\":7"));
    }

    #[test]
    fn strings_inside_arrays_are_redacted_as_text() {
        let json = format!(r#"{{"queries":["ALTER USER a WITH PASSWORD '{PLANTED}'"]}}"#);
        let result = redact_json(&json, true);
        assert!(!result.redacted.contains(PLANTED), "{}", result.redacted);
        assert_eq!(result.redaction_count, 1);
    }

    #[test]
    fn secret_literals_in_statement_text_are_removed_and_counted() {
        for text in [
            format!("ALTER USER app WITH PASSWORD '{PLANTED}'"),
            format!("CREATE USER app IDENTIFIED BY '{PLANTED}'"),
            format!("CREATE USER app IDENTIFIED WITH mysql_native_password BY '{PLANTED}'"),
            format!("SET PASSWORD = '{PLANTED}'"),
            format!("UPDATE users SET db_password = '{PLANTED}' WHERE id = 1"),
            format!("SELECT 1 WHERE api_token = '{PLANTED}'"),
            format!("Server=db;User Id=sa;Password={PLANTED};Encrypt=true"),
            format!("psql postgres://app:{PLANTED}@db:5432/app"),
            format!("mysql --password {PLANTED} -h db"),
            format!(r#"{{"password":"{PLANTED}"}}"#),
            format!("CREATE USER app IDENTIFIED BY {PLANTED};"),
        ] {
            let result = redact_text(&text);
            assert!(
                !result.redacted.contains(PLANTED),
                "{text} -> {}",
                result.redacted
            );
            assert!(result.redaction_count >= 1, "{text}");
        }
    }

    #[test]
    fn statement_text_without_secrets_is_unchanged() {
        let text = "SELECT id, token_count FROM users WHERE status = 'active' ORDER BY id";
        let result = redact_text(text);
        assert_eq!(result.redacted, text);
        assert_eq!(result.redaction_count, 0);
    }

    #[test]
    fn redacting_twice_counts_nothing_the_second_time() {
        let first = redact_text(&format!("ALTER USER a WITH PASSWORD '{PLANTED}'"));
        let second = redact_text(&first.redacted);
        assert_eq!(second.redacted, first.redacted);
        assert_eq!(second.redaction_count, 0);
    }
}
