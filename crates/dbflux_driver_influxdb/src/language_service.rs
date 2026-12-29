//! Language service for InfluxDB's two query dialects (InfluxQL and Flux).
//!
//! `Connection::language_service()` carries no per-query context, unlike
//! `InfluxConnection::resolve_language` (`connection.rs`), which knows the
//! active dialect from the `QueryRequest`'s query mode. This service instead
//! sniffs the dialect straight from the query text (`dbflux_core::is_flux_query`):
//! everything that is not shaped like Flux is treated as InfluxQL, matching the
//! driver's own default for both InfluxDB versions.

use dbflux_core::{
    DangerousQueryKind, Diagnostic, ExecutionClassification, LanguageService, ValidationResult,
    classify_influx_query, classify_influx_query_in_mode, is_flux_query, may_be_influxql,
};

pub struct InfluxLanguageService;

impl LanguageService for InfluxLanguageService {
    fn validate(&self, query: &str) -> ValidationResult {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return ValidationResult::Valid;
        }

        match unbalanced_delimiters(trimmed) {
            Some(message) => ValidationResult::SyntaxError(Diagnostic::error(message)),
            None => ValidationResult::Valid,
        }
    }

    fn detect_dangerous(&self, query: &str) -> Option<DangerousQueryKind> {
        if !is_flux_query(query) {
            return detect_dangerous_influxql(query);
        }

        detect_dangerous_flux(query).or_else(|| {
            may_be_influxql(query)
                .then(|| detect_dangerous_influxql(query))
                .flatten()
        })
    }

    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        Some(classify_influx_query(query))
    }

    fn classify_in_mode(&self, query: &str, mode: &str) -> Option<ExecutionClassification> {
        classify_influx_query_in_mode(query, mode)
    }
}

/// Replace the contents of quoted regions (single- or double-quoted) with
/// spaces, so keyword detection never matches text living inside a string
/// literal or a quoted identifier.
fn strip_quoted_literals(query: &str) -> String {
    let mut result = String::with_capacity(query.len());
    let mut quote: Option<char> = None;

    for c in query.chars() {
        match quote {
            Some(q) if c == q => {
                quote = None;
                result.push(' ');
            }
            Some(_) => result.push(' '),
            None if c == '\'' || c == '"' => {
                quote = Some(c);
                result.push(' ');
            }
            None => result.push(c),
        }
    }

    result
}

fn contains_where_token(normalized: &str) -> bool {
    normalized
        .split(|c: char| c.is_whitespace() || c == '(' || c == ')')
        .any(|token| token == "where")
}

/// Detect dangerous InfluxQL patterns.
///
/// `DROP DATABASE|MEASUREMENT|SERIES|RETENTION POLICY|SHARD` are always
/// destructive, mirroring SQL's `DROP` (irreversible regardless of any
/// predicate). `DELETE` follows the same WHERE-presence convention used
/// everywhere else in the codebase: a `DELETE` with no `WHERE` clause matches
/// every point in the target and is flagged, a scoped `DELETE ... WHERE ...`
/// is not.
fn detect_dangerous_influxql(query: &str) -> Option<DangerousQueryKind> {
    let normalized = strip_quoted_literals(query).trim().to_lowercase();
    if normalized.is_empty() {
        return None;
    }

    if normalized.starts_with("drop ") {
        return Some(DangerousQueryKind::Drop);
    }

    if normalized.starts_with("delete") && !contains_where_token(&normalized) {
        return Some(DangerousQueryKind::DeleteNoWhere);
    }

    None
}

/// Detect a Flux `delete(...)` call, bare or namespaced (e.g.
/// `influxdb.delete(...)`). Bucket deletion through the InfluxDB HTTP API is
/// not query-shaped and is out of scope for query-text analysis.
///
/// The match requires a word boundary immediately before `delete(` so
/// identifiers like `mydelete(` are not mistaken for the delete call, while
/// `.delete(` (method-style, namespaced) is accepted.
fn contains_flux_delete_call(normalized: &str) -> bool {
    let needle = "delete(";
    let mut search_start = 0;

    while let Some(offset) = normalized[search_start..].find(needle) {
        let idx = search_start + offset;
        let preceding_is_ident = normalized[..idx]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');

        if !preceding_is_ident {
            return true;
        }

        search_start = idx + needle.len();
    }

    false
}

/// Detect dangerous Flux patterns.
///
/// Flux's `delete()` package function always takes a bucket, predicate,
/// start, and stop — there is no narrower row-identity concept comparable to
/// SQL's `WHERE id = ...`, so any invocation is treated as a broad delete and
/// flagged uniformly, without trying to inspect the predicate argument.
fn detect_dangerous_flux(query: &str) -> Option<DangerousQueryKind> {
    let normalized = strip_quoted_literals(query).to_lowercase();

    if contains_flux_delete_call(&normalized) {
        return Some(DangerousQueryKind::DeleteNoWhere);
    }

    None
}

/// Check that parentheses/brackets/braces are balanced and every quoted
/// region is closed. This is a syntactic sanity check, not a parser: it
/// rejects obviously malformed input (an unterminated string, a stray closing
/// bracket) and accepts everything else, since neither InfluxQL nor Flux has
/// a bundled grammar in this codebase.
fn unbalanced_delimiters(query: &str) -> Option<String> {
    let mut stack: Vec<char> = Vec::new();
    let mut quote: Option<char> = None;

    for c in query.chars() {
        if let Some(q) = quote {
            if c == q {
                quote = None;
            }
            continue;
        }

        match c {
            '\'' | '"' => quote = Some(c),
            '(' | '[' | '{' => stack.push(c),
            ')' if stack.pop() != Some('(') => return Some("Unmatched ')'".to_string()),
            ']' if stack.pop() != Some('[') => return Some("Unmatched ']'".to_string()),
            '}' if stack.pop() != Some('{') => return Some("Unmatched '}'".to_string()),
            _ => {}
        }
    }

    if quote.is_some() {
        return Some("Unterminated string literal".to_string());
    }

    stack
        .pop()
        .map(|unclosed| format!("Unmatched '{unclosed}'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{QueryLanguage, classify_user_query};

    // ==================== InfluxQL dangerous patterns ====================

    #[test]
    fn influxql_drop_database_is_dangerous() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DROP DATABASE mydb"),
            Some(DangerousQueryKind::Drop)
        );
    }

    #[test]
    fn influxql_drop_measurement_is_dangerous() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DROP MEASUREMENT cpu"),
            Some(DangerousQueryKind::Drop)
        );
    }

    #[test]
    fn influxql_drop_series_is_dangerous() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DROP SERIES FROM cpu WHERE region = 'us-west'"),
            Some(DangerousQueryKind::Drop)
        );
    }

    #[test]
    fn influxql_drop_retention_policy_is_dangerous() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DROP RETENTION POLICY \"weekly\" ON mydb"),
            Some(DangerousQueryKind::Drop)
        );
    }

    #[test]
    fn influxql_drop_shard_is_dangerous() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DROP SHARD 1"),
            Some(DangerousQueryKind::Drop)
        );
    }

    #[test]
    fn influxql_delete_without_where_is_dangerous() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DELETE FROM cpu"),
            Some(DangerousQueryKind::DeleteNoWhere)
        );
    }

    #[test]
    fn influxql_delete_with_where_is_safe() {
        assert_eq!(
            InfluxLanguageService
                .detect_dangerous("DELETE FROM cpu WHERE time < '2024-01-01T00:00:00Z'"),
            None
        );
    }

    #[test]
    fn influxql_select_is_safe() {
        assert_eq!(
            InfluxLanguageService.detect_dangerous("SELECT * FROM cpu WHERE time > now() - 1h"),
            None
        );
    }

    #[test]
    fn influxql_drop_word_inside_string_is_safe() {
        // "drop" appearing inside a string literal must not trigger the gate.
        let query = "SELECT * FROM cpu WHERE status = 'drop'";
        assert_eq!(InfluxLanguageService.detect_dangerous(query), None);
    }

    // ==================== Flux dangerous patterns ====================

    #[test]
    fn flux_bare_delete_call_is_dangerous() {
        let query =
            r#"delete(bucket: "b", start: 2024-01-01T00:00:00Z, stop: 2024-01-02T00:00:00Z)"#;
        assert_eq!(
            InfluxLanguageService.detect_dangerous(query),
            Some(DangerousQueryKind::DeleteNoWhere)
        );
    }

    #[test]
    fn flux_namespaced_delete_call_is_dangerous() {
        let query = r#"
import "influxdata/influxdb/v1"
influxdb.delete(bucket: "b", predicate: (r) => true, start: 2024-01-01T00:00:00Z, stop: 2024-01-02T00:00:00Z)
"#;
        assert_eq!(
            InfluxLanguageService.detect_dangerous(query),
            Some(DangerousQueryKind::DeleteNoWhere)
        );
    }

    #[test]
    fn flux_query_with_drop_word_in_string_is_safe() {
        let query =
            r#"from(bucket:"b") |> range(start: -1h) |> filter(fn: (r) => r.tag == "drop")"#;
        assert_eq!(InfluxLanguageService.detect_dangerous(query), None);
    }

    #[test]
    fn flux_identifier_containing_delete_is_not_a_call() {
        let query = r#"from(bucket:"b") |> filter(fn: (r) => r._field == "mydelete")"#;
        assert_eq!(InfluxLanguageService.detect_dangerous(query), None);
    }

    // ==================== classify_execution ====================

    #[test]
    fn influxql_select_classifies_as_read() {
        assert_eq!(
            InfluxLanguageService.classify_execution("SELECT * FROM cpu"),
            Some(ExecutionClassification::Read)
        );
    }

    #[test]
    fn influxql_show_classifies_as_metadata() {
        assert_eq!(
            InfluxLanguageService.classify_execution("SHOW MEASUREMENTS"),
            Some(ExecutionClassification::Metadata)
        );
    }

    #[test]
    fn influxql_delete_classifies_as_destructive() {
        assert_eq!(
            InfluxLanguageService.classify_execution("DELETE FROM cpu"),
            Some(ExecutionClassification::Destructive)
        );
    }

    #[test]
    fn influxql_insert_classifies_as_write() {
        assert_eq!(
            InfluxLanguageService.classify_execution("INSERT cpu,host=a value=1"),
            Some(ExecutionClassification::Write)
        );
    }

    #[test]
    fn flux_from_pipeline_classifies_as_read() {
        let query = r#"from(bucket:"b") |> range(start: -1h)"#;
        assert_eq!(
            InfluxLanguageService.classify_execution(query),
            Some(ExecutionClassification::Read)
        );
    }

    #[test]
    fn flux_delete_call_classifies_as_destructive() {
        let query =
            r#"delete(bucket: "b", start: 2024-01-01T00:00:00Z, stop: 2024-01-02T00:00:00Z)"#;
        assert_eq!(
            InfluxLanguageService.classify_execution(query),
            Some(ExecutionClassification::Destructive)
        );
    }

    #[test]
    fn a_pipe_inside_an_influxql_string_does_not_turn_a_write_into_a_read() {
        let query = "SELECT usage INTO copy FROM (SELECT usage FROM cpu) WHERE tag = '|>'";

        assert_eq!(
            classify_user_query(
                &QueryLanguage::InfluxQuery,
                query,
                Some(&InfluxLanguageService)
            ),
            ExecutionClassification::Write
        );
        assert_eq!(
            InfluxLanguageService.detect_dangerous("DELETE FROM cpu -- |>"),
            Some(DangerousQueryKind::DeleteNoWhere)
        );
    }

    #[test]
    fn writes_of_both_dialects_are_never_reads_on_the_desktop() {
        for query in [
            "SELECT usage INTO copy FROM cpu",
            "DELETE FROM cpu",
            "DROP MEASUREMENT cpu",
            "SELECT usage FROM cpu; DROP MEASUREMENT cpu",
            "SELECT usage FROM cpu --\n; DELETE FROM cpu",
            r#"from(bucket:"b") |> range(start:-1h) |> to(bucket:"c")"#,
            r#"influxdb.delete(bucket:"b", start: 0, stop: 1)"#,
            "from(bucket:\"b\") // read\n|> to(bucket:\"c\")",
        ] {
            let rated = classify_user_query(
                &QueryLanguage::InfluxQuery,
                query,
                Some(&InfluxLanguageService),
            );
            assert!(
                !matches!(
                    rated,
                    ExecutionClassification::Read | ExecutionClassification::Metadata
                ),
                "{query:?}"
            );
        }
    }

    // ==================== validate ====================

    #[test]
    fn empty_query_is_valid() {
        assert!(matches!(
            InfluxLanguageService.validate(""),
            ValidationResult::Valid
        ));
    }

    #[test]
    fn valid_influxql_has_no_syntax_error() {
        assert!(matches!(
            InfluxLanguageService.validate("SELECT * FROM cpu WHERE time > now() - 1h"),
            ValidationResult::Valid
        ));
    }

    #[test]
    fn valid_flux_has_no_syntax_error() {
        let query =
            r#"from(bucket:"b") |> range(start: -1h) |> filter(fn: (r) => r._field == "usage")"#;
        assert!(matches!(
            InfluxLanguageService.validate(query),
            ValidationResult::Valid
        ));
    }

    #[test]
    fn unbalanced_parens_is_syntax_error() {
        assert!(matches!(
            InfluxLanguageService.validate("SELECT * FROM cpu WHERE time IN (1, 2"),
            ValidationResult::SyntaxError(_)
        ));
    }

    #[test]
    fn unterminated_string_is_syntax_error() {
        assert!(matches!(
            InfluxLanguageService.validate("SELECT * FROM cpu WHERE status = 'open"),
            ValidationResult::SyntaxError(_)
        ));
    }

    #[test]
    fn stray_closing_paren_is_syntax_error() {
        assert!(matches!(
            InfluxLanguageService.validate("SELECT * FROM cpu)"),
            ValidationResult::SyntaxError(_)
        ));
    }
}
