use dbflux_core::{QueryResult, SqlDialect, Value};
use rmcp::ErrorData;
use rmcp::model::ContentBlock;
use serde::Serialize;

/// Serialize a value to pretty JSON wrapped in an MCP text `ContentBlock`.
///
/// Replaces the `serde_json::to_string_pretty(..).unwrap()` pattern repeated
/// across the tool handlers. Serializing the handlers' own response DTOs is
/// effectively infallible, but this lives on the MCP request path, so a
/// serialization failure is surfaced as an `ErrorData` instead of a panic.
pub(crate) fn to_json_content<T: Serialize>(value: &T) -> Result<ContentBlock, ErrorData> {
    serde_json::to_string_pretty(value)
        .map(|serialized| {
            #[cfg(feature = "telemetry")]
            if crate::telemetry_usage::observing()
                && let Ok(value) = serde_json::from_str(&serialized)
            {
                crate::telemetry_usage::observe_json(&value);
            }
            ContentBlock::text(serialized)
        })
        .map_err(|error| {
            ErrorData::internal_error(format!("Failed to serialize response: {error}"), None)
        })
}

/// Render a JSON value as a SQL literal through the dialect's own literal
/// rules. Strings go through `value_to_literal`, not a hand-rolled quote
/// doubling: dialects such as MySQL treat `\` as an escape, so `a\' , x`
/// would otherwise close the string early.
pub(crate) fn json_to_sql_literal(value: &serde_json::Value, dialect: &dyn SqlDialect) -> String {
    match value {
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::Bool(b) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => dialect.value_to_literal(&Value::Text(s.clone())),
        serde_json::Value::Array(arr) => {
            let items: Vec<String> = arr
                .iter()
                .map(|v| json_to_sql_literal(v, dialect))
                .collect();
            format!("({})", items.join(", "))
        }
        serde_json::Value::Object(_) => dialect.value_to_literal(&Value::Json(value.to_string())),
    }
}

#[allow(dead_code)]
pub(crate) fn json_to_db_value(value: serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Text(n.to_string())
            }
        }
        serde_json::Value::String(s) => Value::Text(s),
        serde_json::Value::Array(arr) => {
            Value::Array(arr.into_iter().map(json_to_db_value).collect())
        }
        serde_json::Value::Object(obj) => Value::Document(
            obj.iter()
                .map(|(k, v)| (k.clone(), json_to_db_value(v.clone())))
                .collect::<std::collections::BTreeMap<_, _>>(),
        ),
    }
}

/// Serialize a QueryResult into a JSON value suitable for MCP responses.
///
/// Drivers whose protocol can return multiple result sets per batch
/// (currently MSSQL via `SELECT 1; SELECT 2;` or multi-`SELECT` stored
/// procs) populate `QueryResult.additional_results`. Surfacing only the
/// primary set across the MCP boundary would silently drop every set
/// except the last, so when extras are present we emit a `result_sets`
/// array containing every set in batch order.
#[allow(dead_code)]
pub(crate) fn serialize_query_result(result: &QueryResult) -> serde_json::Value {
    #[cfg(feature = "telemetry")]
    observe_query_result(result);
    let columns: Vec<&str> = result.columns.iter().map(|c| c.name.as_str()).collect();
    let rows = serialize_rows(result);

    if result.has_additional_results() {
        let result_sets: Vec<serde_json::Value> = result
            .iter_result_sets()
            .map(serialize_single_result_set)
            .collect();
        serde_json::json!({
            "columns": columns,
            "rows": rows,
            "row_count": result.rows.len(),
            "result_sets": result_sets,
        })
    } else {
        serde_json::json!({
            "columns": columns,
            "rows": rows,
            "row_count": result.rows.len(),
        })
    }
}

#[cfg(feature = "telemetry")]
pub(crate) fn observe_query_result(result: &QueryResult) {
    crate::telemetry_usage::observe_typed(result);
}

/// The failure that stopped a multi-statement script run, when the result
/// records one under the `script_failure` metadata key (`{ "index", "message" }`).
///
/// A script engine reports a statement that failed or was refused mid-run in
/// the result's metadata rather than as an error, so the statements that
/// already ran keep their results. An MCP client must not read such a result
/// as a success, so callers turn this message into a tool error.
pub(crate) fn script_failure_message(result: &QueryResult) -> Option<String> {
    let failure = result.metadata_extra.as_ref()?.get("script_failure")?;

    let message = failure
        .get("message")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("the script failed");

    let statement = failure
        .get("index")
        .and_then(serde_json::Value::as_u64)
        .map(|index| format!(" at statement {index}"))
        .unwrap_or_default();

    Some(format!(
        "Script stopped{statement}; statements before it may have run: {message}"
    ))
}

fn serialize_single_result_set(result: &QueryResult) -> serde_json::Value {
    let columns: Vec<&str> = result.columns.iter().map(|c| c.name.as_str()).collect();
    serde_json::json!({
        "columns": columns,
        "rows": serialize_rows(result),
        "row_count": result.rows.len(),
    })
}

pub(crate) fn serialize_rows(result: &QueryResult) -> Vec<serde_json::Value> {
    let columns: Vec<&str> = result.columns.iter().map(|c| c.name.as_str()).collect();

    result
        .rows
        .iter()
        .map(|row| {
            let mut obj = serde_json::Map::new();
            for (col, cell) in columns.iter().zip(row.iter()) {
                obj.insert((*col).to_string(), value_to_json(cell));
            }
            serde_json::Value::Object(obj)
        })
        .collect()
}

pub(crate) fn mutation_affected_rows(result: &QueryResult) -> u64 {
    result.affected_rows.unwrap_or(result.rows.len() as u64)
}

pub(crate) fn serialize_mutation_result(
    result: &QueryResult,
    affected_key: &str,
    include_records: bool,
) -> serde_json::Value {
    #[cfg(feature = "telemetry")]
    {
        crate::telemetry_usage::observe_primary_mutation(result, affected_key);
    }
    let mut response = serde_json::Map::new();
    response.insert(
        affected_key.to_string(),
        serde_json::json!(mutation_affected_rows(result)),
    );

    if include_records {
        response.insert(
            "records".to_string(),
            serde_json::Value::Array(serialize_rows(result)),
        );
    }

    serde_json::Value::Object(response)
}

#[allow(dead_code)]
pub(crate) fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Int(i) => serde_json::json!(i),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or_else(|| serde_json::Value::String(f.to_string())),
        Value::Text(s)
        | Value::Json(s)
        | Value::Decimal(s)
        | Value::ObjectId(s)
        | Value::Unsupported(s) => serde_json::Value::String(s.clone()),
        Value::Bytes(b) => serde_json::json!({ "_type": "bytes", "length": b.len() }),
        Value::DateTime(dt) => serde_json::Value::String(dt.to_rfc3339()),
        Value::Date(d) => serde_json::Value::String(d.to_string()),
        Value::Time(t) => serde_json::Value::String(t.to_string()),
        Value::Array(arr) => serde_json::Value::Array(arr.iter().map(value_to_json).collect()),
        Value::Document(doc) => {
            let map: serde_json::Map<_, _> = doc
                .iter()
                .map(|(k, v)| (k.clone(), value_to_json(v)))
                .collect();
            serde_json::Value::Object(map)
        }
    }
}

/// Helper trait to convert String errors to ErrorData
#[allow(dead_code)]
pub(crate) trait IntoErrorData {
    fn into_error_data(self) -> ErrorData;
}

impl IntoErrorData for String {
    fn into_error_data(self) -> ErrorData {
        ErrorData::internal_error(self, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, Value};
    use std::time::Duration;

    /// A MySQL-shaped dialect: `escape_string` only doubles quotes (exactly like
    /// the real one), while `value_to_literal` hex-encodes text that carries a
    /// quote or backslash so it is correct under every `sql_mode`.
    struct MysqlLikeDialect;

    impl SqlDialect for MysqlLikeDialect {
        fn quote_identifier(&self, name: &str) -> String {
            format!("`{name}`")
        }

        fn qualified_table(&self, _schema: Option<&str>, table: &str) -> String {
            self.quote_identifier(table)
        }

        fn value_to_literal(&self, value: &Value) -> String {
            match value {
                Value::Text(text) | Value::Json(text) => {
                    if text
                        .chars()
                        .any(|c| c == '\'' || c == '\\' || c.is_control())
                    {
                        let hex: String = text.bytes().map(|byte| format!("{byte:02x}")).collect();
                        format!("X'{hex}'")
                    } else {
                        format!("'{text}'")
                    }
                }
                other => format!("{other:?}"),
            }
        }

        fn escape_string(&self, text: &str) -> String {
            text.replace('\'', "''")
        }

        fn placeholder_style(&self) -> dbflux_core::PlaceholderStyle {
            dbflux_core::PlaceholderStyle::QuestionMark
        }
    }

    #[test]
    fn json_to_sql_literal_keeps_backslash_quote_inside_one_mysql_string() {
        let literal = json_to_sql_literal(&serde_json::json!("a\\' , x"), &MysqlLikeDialect);

        assert_eq!(literal, "X'615c27202c2078'");
    }

    #[test]
    fn json_to_sql_literal_escapes_nested_strings_through_the_dialect() {
        let literal = json_to_sql_literal(&serde_json::json!(["a\\'", "ok"]), &MysqlLikeDialect);
        assert_eq!(literal, "(X'615c27', 'ok')");

        let object = json_to_sql_literal(&serde_json::json!({"k": "v'"}), &MysqlLikeDialect);
        assert!(object.starts_with("X'"), "object literal: {object}");
    }

    #[test]
    fn json_to_sql_literal_keeps_default_dialect_output() {
        let dialect = dbflux_core::DefaultSqlDialect;

        assert_eq!(
            json_to_sql_literal(&serde_json::json!("it's"), &dialect),
            "'it''s'"
        );
        assert_eq!(
            json_to_sql_literal(&serde_json::json!(null), &dialect),
            "NULL"
        );
        assert_eq!(
            json_to_sql_literal(&serde_json::json!(true), &dialect),
            "TRUE"
        );
        assert_eq!(json_to_sql_literal(&serde_json::json!(42), &dialect), "42");
        assert_eq!(
            json_to_sql_literal(&serde_json::json!([1, "a"]), &dialect),
            "(1, 'a')"
        );
    }

    #[cfg(feature = "telemetry")]
    #[tokio::test]
    async fn telemetry_mutation_serialization_keeps_nested_failure_private() {
        use crate::{
            governance::tests::{create_test_state, mcp_tool_credits, with_usage_owner},
            telemetry_usage::scope_call,
        };
        let state = create_test_state();
        let mut policy = dbflux_mcp::builtin_policies()
            .into_iter()
            .find(|policy| policy.id == "builtin/admin")
            .expect("policy");
        policy.allowed_classes.append(&mut policy.approval_classes);
        state
            .runtime
            .write()
            .await
            .upsert_policy_mut(policy)
            .expect("allow mutation");
        let (responses, finishes, counts, leases) =
            with_usage_owner(state, |middleware| async move {
                let mut responses = Vec::new();
                for failure in [true, false] {
                    let mut result = QueryResult::empty();
                    result.affected_rows = Some(0);
                    let mut nested = QueryResult::empty();
                    nested.metadata_extra = Some(std::collections::HashMap::from([(
                        if failure {
                            "script_failure"
                        } else {
                            "rows_truncated"
                        }
                        .into(),
                        serde_json::json!(true),
                    )]));
                    let mut extra = QueryResult::empty();
                    extra.additional_results.push(nested);
                    result.additional_results.push(extra);
                    let response = scope_call(middleware.authorize_and_execute(
                        "update_records",
                        None,
                        dbflux_policy::ExecutionClassification::Write,
                        || async {
                            let value = serialize_mutation_result(&result, "updated", true);
                            Ok(rmcp::model::CallToolResult::success(vec![to_json_content(
                                &value,
                            )?]))
                        },
                    ))
                    .await
                    .expect("unchanged mutation result");
                    responses.push(response);
                }
                responses
            })
            .await;
        assert_eq!(
            serde_json::to_value(&responses[0]).expect("serialize"),
            serde_json::to_value(&responses[1]).expect("serialize")
        );
        assert_eq!(finishes, [false, true]);
        assert_eq!(counts, mcp_tool_credits(1));
        assert_eq!(leases, 0);
    }

    #[test]
    fn mutation_affected_rows_prefers_driver_metadata() {
        let result = QueryResult::table(Vec::new(), Vec::new(), Some(7), Duration::ZERO);

        assert_eq!(mutation_affected_rows(&result), 7);
    }

    #[test]
    fn mutation_affected_rows_falls_back_to_returned_row_count() {
        let result = QueryResult::table(
            vec![ColumnMeta {
                name: "id".into(),
                type_name: "int".into(),
                kind: ColumnKind::Unknown,
                nullable: false,
                is_primary_key: true,
            }],
            vec![vec![Value::Int(1)], vec![Value::Int(2)]],
            None,
            Duration::ZERO,
        );

        assert_eq!(mutation_affected_rows(&result), 2);
    }

    #[test]
    fn serialize_query_result_emits_result_sets_when_multiple_present() {
        let column = |name: &str| ColumnMeta {
            name: name.into(),
            type_name: "int".into(),
            kind: ColumnKind::Integer,
            nullable: false,
            is_primary_key: false,
        };

        let mut primary = QueryResult::table(
            vec![column("b")],
            vec![vec![Value::Int(2)]],
            None,
            Duration::ZERO,
        );
        let earlier = QueryResult::table(
            vec![column("a")],
            vec![vec![Value::Int(1)]],
            None,
            Duration::ZERO,
        );
        primary.push_additional_result(earlier);

        let json = serialize_query_result(&primary);
        let sets = json
            .get("result_sets")
            .and_then(|v| v.as_array())
            .expect("result_sets present");
        assert_eq!(sets.len(), 2);
        // Primary first, then the earlier set in batch order.
        assert_eq!(sets[0]["columns"][0], serde_json::json!("b"));
        assert_eq!(sets[1]["columns"][0], serde_json::json!("a"));
    }

    #[test]
    fn script_failure_message_reads_the_failure_a_script_run_recorded() {
        let mut result = QueryResult::table(Vec::new(), Vec::new(), None, Duration::ZERO);
        assert_eq!(script_failure_message(&result), None);

        result.metadata_extra = Some(std::collections::HashMap::from([(
            "script_failure".to_string(),
            serde_json::json!({ "index": 1, "message": "exceeds the confirmed Read ceiling" }),
        )]));

        let message = script_failure_message(&result).expect("the failure must be reported");
        assert!(message.contains("statement 1"), "{message}");
        assert!(
            message.contains("exceeds the confirmed Read ceiling"),
            "{message}"
        );
    }

    #[test]
    fn serialize_query_result_omits_result_sets_for_single_set() {
        let result = QueryResult::table(
            vec![ColumnMeta {
                name: "n".into(),
                type_name: "int".into(),
                kind: ColumnKind::Integer,
                nullable: false,
                is_primary_key: false,
            }],
            vec![vec![Value::Int(1)]],
            None,
            Duration::ZERO,
        );

        let json = serialize_query_result(&result);
        assert!(json.get("result_sets").is_none());
    }
}
