use dbflux_core::{PlaceholderStyle, SqlDialect, Value};

pub struct TrinoDialect;

impl SqlDialect for TrinoDialect {
    fn quote_identifier(&self, name: &str) -> String {
        format!("\"{}\"", name.replace('"', "\"\""))
    }

    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
        match schema {
            Some(schema) => format!(
                "{}.{}",
                self.quote_identifier(schema),
                self.quote_identifier(table)
            ),
            None => self.quote_identifier(table),
        }
    }

    fn value_to_literal(&self, value: &Value) -> String {
        match value {
            Value::Null | Value::Unsupported(_) => "NULL".to_string(),
            Value::Bool(value) => if *value { "true" } else { "false" }.to_string(),
            Value::Int(value) => value.to_string(),
            Value::Float(value) if value.is_nan() => "nan()".to_string(),
            Value::Float(value) if value.is_infinite() && value.is_sign_positive() => {
                "infinity()".to_string()
            }
            Value::Float(value) if value.is_infinite() => "-infinity()".to_string(),
            // `1.5` alone would be a decimal; the exponent makes it a double.
            Value::Float(value) => format!("{value:e}"),
            Value::Decimal(value) => format!("DECIMAL '{}'", self.escape_string(value)),
            Value::Text(value) | Value::ObjectId(value) => {
                format!("'{}'", self.escape_string(value))
            }
            Value::Json(value) => format!("JSON '{}'", self.escape_string(value)),
            Value::Bytes(value) => format!("X'{}'", hex_encode(value)),
            Value::DateTime(value) => {
                format!("TIMESTAMP '{} UTC'", value.format("%Y-%m-%d %H:%M:%S%.3f"))
            }
            Value::Date(value) => format!("DATE '{}'", value.format("%Y-%m-%d")),
            Value::Time(value) => format!("TIME '{}'", value.format("%H:%M:%S%.3f")),
            Value::Array(values) => format!(
                "ARRAY[{}]",
                values
                    .iter()
                    .map(|value| self.value_to_literal(value))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Value::Document(_) => format!("JSON '{}'", self.escape_string(&value.to_json_string())),
        }
    }

    fn type_value_expressions(&self, type_name: &str) -> Vec<&'static str> {
        use dbflux_core::TypeFamily;

        match dbflux_core::type_family(type_name) {
            Some(TypeFamily::Timestamp) => vec!["current_timestamp"],
            Some(TypeFamily::Date) => vec!["current_date"],
            Some(TypeFamily::Time) => vec!["current_time"],
            Some(TypeFamily::Boolean) => vec!["true", "false"],
            Some(TypeFamily::Numeric) => vec!["0"],
            Some(TypeFamily::Text) => vec!["''"],
            Some(TypeFamily::Uuid) => vec!["uuid()"],
            None => Vec::new(),
        }
    }

    fn text_column_type(&self) -> &'static str {
        "varchar"
    }

    fn escape_string(&self, value: &str) -> String {
        value.replace('\'', "''")
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    /// Trino reads `OFFSET` before `LIMIT`; `LIMIT n OFFSET m` is a syntax error.
    fn limit_offset_clause(&self, n: u32, offset: u64) -> String {
        if offset == 0 {
            return self.limit_clause(n);
        }
        format!("OFFSET {offset} LIMIT {n}")
    }

    fn select_limit_offset_clause(
        &self,
        limit: Option<u64>,
        offset: u64,
        _has_order_by: bool,
    ) -> Option<String> {
        match (limit, offset) {
            (None, 0) => None,
            (Some(limit), 0) => Some(format!("LIMIT {limit}")),
            (None, offset) => Some(format!("OFFSET {offset}")),
            (Some(limit), offset) => Some(format!("OFFSET {offset}\nLIMIT {limit}")),
        }
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub static TRINO_DIALECT: TrinoDialect = TrinoDialect;

#[cfg(test)]
mod tests {
    use super::{TRINO_DIALECT, TrinoDialect};
    use chrono::{NaiveDate, TimeZone, Utc};
    use dbflux_core::{PlaceholderStyle, SqlDialect, Value};
    use std::collections::BTreeMap;

    #[test]
    fn quotes_identifiers_by_doubling_double_quotes() {
        assert_eq!(TRINO_DIALECT.quote_identifier("events"), "\"events\"");
        assert_eq!(TRINO_DIALECT.quote_identifier("od\"d"), "\"od\"\"d\"");
        assert_eq!(
            TRINO_DIALECT.qualified_table(Some("web"), "events"),
            "\"web\".\"events\""
        );
        assert_eq!(TRINO_DIALECT.qualified_table(None, "events"), "\"events\"");
    }

    #[test]
    fn string_literals_double_quotes_and_never_use_backslashes() {
        assert!(!TrinoDialect.string_backslash_escapes());
        assert_eq!(
            TRINO_DIALECT.value_to_literal(&Value::Text("O'Re\\illy".to_string())),
            "'O''Re\\illy'"
        );
        assert_eq!(
            TRINO_DIALECT.placeholder_style(),
            PlaceholderStyle::QuestionMark
        );
    }

    #[test]
    fn renders_typed_literals() {
        let literal = |value| TRINO_DIALECT.value_to_literal(&value);
        assert_eq!(literal(Value::Null), "NULL");
        assert_eq!(literal(Value::Bool(true)), "true");
        assert_eq!(literal(Value::Int(-4)), "-4");
        assert_eq!(literal(Value::Float(1.5)), "1.5e0");
        assert_eq!(literal(Value::Float(f64::NAN)), "nan()");
        assert_eq!(literal(Value::Float(f64::NEG_INFINITY)), "-infinity()");
        assert_eq!(
            literal(Value::Decimal("1.50".to_string())),
            "DECIMAL '1.50'"
        );
        assert_eq!(literal(Value::Bytes(vec![0xde, 0xad])), "X'dead'");
        assert_eq!(
            literal(Value::Json("{\"a\":\"it's\"}".to_string())),
            "JSON '{\"a\":\"it''s\"}'"
        );
        assert_eq!(
            literal(Value::Date(NaiveDate::from_ymd_opt(2024, 2, 29).unwrap())),
            "DATE '2024-02-29'"
        );
        assert_eq!(
            literal(Value::DateTime(
                Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap()
            )),
            "TIMESTAMP '2024-01-02 03:04:05.000 UTC'"
        );
        assert_eq!(
            literal(Value::Array(vec![
                Value::Int(1),
                Value::Text("a".to_string())
            ])),
            "ARRAY[1, 'a']"
        );
        assert_eq!(
            literal(Value::Document(BTreeMap::from([(
                "k".to_string(),
                Value::Int(1)
            )]))),
            "JSON '{\"k\":1}'"
        );
    }

    #[test]
    fn limit_and_offset_follow_trino_clause_order() {
        assert_eq!(TRINO_DIALECT.limit_clause(5), "LIMIT 5");
        assert_eq!(TRINO_DIALECT.limit_offset_clause(5, 0), "LIMIT 5");
        assert_eq!(
            TRINO_DIALECT.limit_offset_clause(5, 10),
            "OFFSET 10 LIMIT 5"
        );
        assert_eq!(
            TRINO_DIALECT.select_limit_offset_clause(None, 0, false),
            None
        );
        assert_eq!(
            TRINO_DIALECT
                .select_limit_offset_clause(Some(5), 0, false)
                .as_deref(),
            Some("LIMIT 5")
        );
        assert_eq!(
            TRINO_DIALECT
                .select_limit_offset_clause(None, 7, true)
                .as_deref(),
            Some("OFFSET 7")
        );
        assert_eq!(
            TRINO_DIALECT
                .select_limit_offset_clause(Some(5), 10, true)
                .as_deref(),
            Some("OFFSET 10\nLIMIT 5")
        );
    }

    #[test]
    fn suggests_trino_functions_for_typed_defaults() {
        assert_eq!(
            TRINO_DIALECT.type_value_expressions("timestamp(3)"),
            vec!["current_timestamp"]
        );
        assert_eq!(TRINO_DIALECT.type_value_expressions("uuid"), vec!["uuid()"]);
        assert_eq!(TRINO_DIALECT.text_column_type(), "varchar");
    }
}
