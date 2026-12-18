use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use dbflux_core::{ColumnKind, Value};
use serde_json::Value as JsonValue;

const MAX_TYPE_INPUT_BYTES: usize = 4096;
const MAX_TYPE_DEPTH: usize = 32;

/// A type as the server prints it, for example `decimal(10,2)`,
/// `timestamp(3) with time zone` or `row(a integer, b array(varchar))`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrinoType {
    /// Lower-cased name with its parameters removed. Words that follow the
    /// parameters stay part of it: `timestamp with time zone`.
    pub name: String,
    pub arguments: Vec<TypeArgument>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeArgument {
    Type(TrinoType),
    Literal(String),
    /// A named `row` field.
    Field {
        name: String,
        data_type: TrinoType,
    },
}

impl TrinoType {
    fn unknown(input: &str) -> Self {
        Self {
            name: input.trim().to_lowercase(),
            arguments: Vec::new(),
        }
    }
}

pub fn parse_trino_type(input: &str) -> TrinoType {
    if input.len() > MAX_TYPE_INPUT_BYTES {
        return TrinoType::unknown("");
    }
    parse_type(input, 0).unwrap_or_else(|| TrinoType::unknown(input))
}

fn parse_type(input: &str, depth: usize) -> Option<TrinoType> {
    if depth > MAX_TYPE_DEPTH {
        return None;
    }
    let input = input.trim();
    let Some(open) = find_top_level(input, '(') else {
        return Some(TrinoType {
            name: normalize_words(input),
            arguments: Vec::new(),
        });
    };
    let close = matching_paren(input, open)?;
    let head = input.get(..open)?;
    let inner = input.get(open + 1..close)?;
    let tail = input.get(close + 1..)?;
    let name = normalize_words(&format!("{head} {tail}"));
    let arguments = split_top_level(inner)
        .into_iter()
        .map(|argument| parse_argument(&name, argument, depth))
        .collect::<Option<Vec<_>>>()?;
    Some(TrinoType { name, arguments })
}

fn parse_argument(container: &str, argument: &str, depth: usize) -> Option<TypeArgument> {
    let argument = argument.trim();
    if argument.chars().all(|character| character.is_ascii_digit()) && !argument.is_empty() {
        return Some(TypeArgument::Literal(argument.to_string()));
    }
    if container == "row" {
        return parse_row_field(argument, depth);
    }
    parse_type(argument, depth + 1).map(TypeArgument::Type)
}

/// `name type` or just `type`. A field name is a quoted identifier or a first
/// word that is not itself the start of a multi-word type.
fn parse_row_field(argument: &str, depth: usize) -> Option<TypeArgument> {
    if let Some(rest) = argument.strip_prefix('"') {
        let end = quoted_identifier_end(rest)?;
        let name = rest.get(..end)?.replace("\"\"", "\"");
        let data_type = parse_type(rest.get(end + 1..)?, depth + 1)?;
        return Some(TypeArgument::Field { name, data_type });
    }
    if let Some((first, rest)) = argument.split_once(char::is_whitespace) {
        // A field name is a bare word. A first token holding `(` or `,` is the
        // start of an anonymous type that has whitespace inside its
        // parameters, such as `map(varchar, bigint)` or `decimal(10, 2)`.
        let is_bare_word = !first.contains(['(', ')', ',']);
        let leads_a_type = matches!(
            first
                .split('(')
                .next()
                .unwrap_or(first)
                .to_ascii_lowercase()
                .as_str(),
            "timestamp" | "time" | "double" | "interval"
        );
        if is_bare_word && !leads_a_type && !rest.trim().is_empty() {
            let data_type = parse_type(rest, depth + 1)?;
            return Some(TypeArgument::Field {
                name: first.to_string(),
                data_type,
            });
        }
    }
    parse_type(argument, depth + 1).map(TypeArgument::Type)
}

/// Index of the closing quote in text that follows an opening `"`.
fn quoted_identifier_end(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes.get(index) == Some(&b'"') {
            if bytes.get(index + 1) == Some(&b'"') {
                index += 2;
                continue;
            }
            return Some(index);
        }
        index += 1;
    }
    None
}

fn normalize_words(text: &str) -> String {
    text.split_whitespace()
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

fn find_top_level(input: &str, target: char) -> Option<usize> {
    let mut in_quotes = false;
    for (index, character) in input.char_indices() {
        match character {
            '"' => in_quotes = !in_quotes,
            character if character == target && !in_quotes => return Some(index),
            _ => {}
        }
    }
    None
}

fn matching_paren(input: &str, open: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut in_quotes = false;
    for (index, character) in input.char_indices().skip_while(|(index, _)| *index < open) {
        match character {
            '"' => in_quotes = !in_quotes,
            '(' if !in_quotes => depth += 1,
            ')' if !in_quotes => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
    }
    None
}

fn split_top_level(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut in_quotes = false;
    let mut start = 0;
    for (index, character) in input.char_indices() {
        match character {
            '"' => in_quotes = !in_quotes,
            '(' if !in_quotes => depth += 1,
            ')' if !in_quotes => depth = depth.saturating_sub(1),
            ',' if !in_quotes && depth == 0 => {
                parts.push(input.get(start..index).unwrap_or_default());
                start = index + 1;
            }
            _ => {}
        }
    }
    parts.push(input.get(start..).unwrap_or_default());
    parts
}

pub fn trino_type_to_column_kind(data_type: &TrinoType) -> ColumnKind {
    match data_type.name.as_str() {
        "tinyint" | "smallint" | "integer" | "int" | "bigint" => ColumnKind::Integer,
        "real" | "double" | "decimal" => ColumnKind::Float,
        // `time` decodes to `Value::Time`, which the chart engine cannot place
        // on a time axis, so a time-of-day column stays unclassified.
        "date" | "timestamp" | "timestamp with time zone" => ColumnKind::Timestamp,
        "varchar" | "char" | "uuid" | "json" | "ipaddress" => ColumnKind::Text,
        _ => ColumnKind::Unknown,
    }
}

pub(crate) fn json_to_value(value: &JsonValue, data_type: &TrinoType) -> Value {
    if value.is_null() {
        return Value::Null;
    }
    match data_type.name.as_str() {
        "boolean" => parse_bool(value),
        "tinyint" | "smallint" | "integer" | "int" | "bigint" => parse_integer(value),
        "real" | "double" => parse_float(value),
        "decimal" => Value::Decimal(scalar_text(value)),
        "varbinary" => parse_bytes(value),
        "json" => Value::Json(scalar_text(value)),
        "date" => parse_date(value),
        "time" => parse_time(value),
        "timestamp" => parse_timestamp(value),
        "timestamp with time zone" => parse_timestamp_with_zone(value),
        "array" | "map" | "row" => structured_json(value),
        _ => match value {
            JsonValue::String(text) => Value::Text(text.clone()),
            JsonValue::Bool(boolean) => Value::Bool(*boolean),
            JsonValue::Number(number) => number
                .as_i64()
                .map(Value::Int)
                .or_else(|| number.as_f64().map(Value::Float))
                .unwrap_or_else(|| Value::Text(number.to_string())),
            JsonValue::Array(_) | JsonValue::Object(_) => Value::Json(value.to_string()),
            JsonValue::Null => Value::Null,
        },
    }
}

/// Trino sends an `array`, `map` or `row` as nested JSON. Presto sends the
/// same value as a string that already holds its JSON text, which must not be
/// quoted a second time.
fn structured_json(value: &JsonValue) -> Value {
    match value {
        JsonValue::String(text) => Value::Json(text.clone()),
        other => Value::Json(other.to_string()),
    }
}

fn scalar_text(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn parse_bool(value: &JsonValue) -> Value {
    match value {
        JsonValue::Bool(value) => Value::Bool(*value),
        JsonValue::String(text) if text.eq_ignore_ascii_case("true") => Value::Bool(true),
        JsonValue::String(text) if text.eq_ignore_ascii_case("false") => Value::Bool(false),
        other => Value::Text(scalar_text(other)),
    }
}

fn parse_integer(value: &JsonValue) -> Value {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
        .map(Value::Int)
        .unwrap_or_else(|| Value::Decimal(scalar_text(value)))
}

fn parse_float(value: &JsonValue) -> Value {
    if let Some(number) = value.as_f64() {
        return Value::Float(number);
    }
    match value.as_str() {
        Some("NaN") => Value::Float(f64::NAN),
        Some("Infinity" | "+Infinity") => Value::Float(f64::INFINITY),
        Some("-Infinity") => Value::Float(f64::NEG_INFINITY),
        Some(text) => text
            .parse::<f64>()
            .map(Value::Float)
            .unwrap_or_else(|_| Value::Text(text.to_string())),
        None => Value::Text(scalar_text(value)),
    }
}

fn parse_bytes(value: &JsonValue) -> Value {
    let Some(text) = value.as_str() else {
        return Value::Text(scalar_text(value));
    };
    STANDARD
        .decode(text)
        .map(Value::Bytes)
        .unwrap_or_else(|_| Value::Text(text.to_string()))
}

fn parse_date(value: &JsonValue) -> Value {
    value
        .as_str()
        .and_then(|text| NaiveDate::parse_from_str(text, "%Y-%m-%d").ok())
        .map(Value::Date)
        .unwrap_or_else(|| Value::Text(scalar_text(value)))
}

fn parse_time(value: &JsonValue) -> Value {
    value
        .as_str()
        .and_then(|text| NaiveTime::parse_from_str(text, "%H:%M:%S%.f").ok())
        .map(Value::Time)
        .unwrap_or_else(|| Value::Text(scalar_text(value)))
}

/// A `timestamp` has no zone; like the other drivers it is read as UTC.
fn parse_timestamp(value: &JsonValue) -> Value {
    value
        .as_str()
        .and_then(|text| NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").ok())
        .map(|naive| Value::DateTime(DateTime::from_naive_utc_and_offset(naive, Utc)))
        .unwrap_or_else(|| Value::Text(scalar_text(value)))
}

/// `2020-01-01 12:00:00.000 +01:00` or `... UTC`. A named region such as
/// `Europe/Paris` needs a zone database, so it stays text.
fn parse_timestamp_with_zone(value: &JsonValue) -> Value {
    let Some(text) = value.as_str() else {
        return Value::Text(scalar_text(value));
    };
    let parsed = text.rsplit_once(' ').and_then(|(local, zone)| {
        let naive = NaiveDateTime::parse_from_str(local, "%Y-%m-%d %H:%M:%S%.f").ok()?;
        let offset = if zone == "UTC" || zone == "Z" {
            FixedOffset::east_opt(0)?
        } else {
            DateTime::parse_from_str(
                &format!("2000-01-01 00:00:00 {zone}"),
                "%Y-%m-%d %H:%M:%S %:z",
            )
            .ok()?
            .offset()
            .to_owned()
        };
        naive
            .and_local_timezone(offset)
            .single()
            .map(|instant| instant.with_timezone(&Utc))
    });
    parsed
        .map(Value::DateTime)
        .unwrap_or_else(|| Value::Text(text.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn kind(type_name: &str) -> ColumnKind {
        trino_type_to_column_kind(&parse_trino_type(type_name))
    }

    #[test]
    fn parses_parameterized_and_multi_word_types() {
        assert_eq!(
            parse_trino_type("varchar(10)"),
            TrinoType {
                name: "varchar".to_string(),
                arguments: vec![TypeArgument::Literal("10".to_string())],
            }
        );
        let decimal = parse_trino_type("decimal(10,2)");
        assert_eq!(decimal.name, "decimal");
        assert_eq!(
            decimal.arguments,
            vec![
                TypeArgument::Literal("10".to_string()),
                TypeArgument::Literal("2".to_string())
            ]
        );
        let timestamp = parse_trino_type("timestamp(3) with time zone");
        assert_eq!(timestamp.name, "timestamp with time zone");
        assert_eq!(
            timestamp.arguments,
            vec![TypeArgument::Literal("3".to_string())]
        );
        assert_eq!(parse_trino_type("BIGINT").name, "bigint");
    }

    #[test]
    fn parses_nested_array_map_and_row_types() {
        let array = parse_trino_type("array(integer)");
        assert_eq!(array.name, "array");
        assert_eq!(
            array.arguments,
            vec![TypeArgument::Type(parse_trino_type("integer"))]
        );

        let map = parse_trino_type("map(varchar, bigint)");
        assert_eq!(map.arguments.len(), 2);
        assert_eq!(
            map.arguments.get(1),
            Some(&TypeArgument::Type(parse_trino_type("bigint")))
        );

        let row = parse_trino_type(
            "row(a integer, \"b c\" array(varchar(5)), timestamp(3) with time zone)",
        );
        assert_eq!(row.name, "row");
        assert_eq!(row.arguments.len(), 3);
        assert_eq!(
            row.arguments.first(),
            Some(&TypeArgument::Field {
                name: "a".to_string(),
                data_type: parse_trino_type("integer")
            })
        );
        assert!(matches!(
            row.arguments.get(1),
            Some(TypeArgument::Field { name, .. }) if name == "b c"
        ));
        assert_eq!(
            row.arguments.get(2),
            Some(&TypeArgument::Type(parse_trino_type(
                "timestamp(3) with time zone"
            )))
        );
    }

    #[test]
    fn row_fields_split_their_name_only_at_a_top_level_word() {
        let anonymous_map = parse_trino_type("row(map(varchar, bigint))");
        assert_eq!(
            anonymous_map.arguments,
            vec![TypeArgument::Type(parse_trino_type("map(varchar, bigint)"))]
        );

        let anonymous_decimal = parse_trino_type("row(decimal(10, 2))");
        assert_eq!(
            anonymous_decimal.arguments,
            vec![TypeArgument::Type(parse_trino_type("decimal(10, 2)"))]
        );

        let named_map = parse_trino_type("row(m map(varchar, bigint))");
        assert_eq!(
            named_map.arguments,
            vec![TypeArgument::Field {
                name: "m".to_string(),
                data_type: parse_trino_type("map(varchar, bigint)"),
            }]
        );
    }

    #[test]
    fn malformed_and_oversized_types_fall_back_without_panicking() {
        assert_eq!(parse_trino_type("array(integer").name, "array(integer");
        assert_eq!(parse_trino_type(&"x".repeat(5000)).name, "");
        let deep = format!("{}integer{}", "array(".repeat(100), ")".repeat(100));
        assert!(!parse_trino_type(&deep).name.is_empty());
    }

    #[test]
    fn maps_types_to_column_kinds() {
        for integer in ["tinyint", "smallint", "integer", "bigint"] {
            assert_eq!(kind(integer), ColumnKind::Integer, "{integer}");
        }
        for float in ["real", "double", "decimal(10,2)"] {
            assert_eq!(kind(float), ColumnKind::Float, "{float}");
        }
        for timestamp in ["date", "timestamp(6)", "timestamp(3) with time zone"] {
            assert_eq!(kind(timestamp), ColumnKind::Timestamp, "{timestamp}");
        }
        for text in [
            "varchar",
            "varchar(10)",
            "char(3)",
            "uuid",
            "json",
            "ipaddress",
        ] {
            assert_eq!(kind(text), ColumnKind::Text, "{text}");
        }
        for other in [
            "boolean",
            "varbinary",
            "array(integer)",
            "row(a integer)",
            "map(varchar, bigint)",
            "interval day to second",
            "time(3)",
            "time(3) with time zone",
        ] {
            assert_eq!(kind(other), ColumnKind::Unknown, "{other}");
        }
    }

    fn value(json: JsonValue, type_name: &str) -> Value {
        json_to_value(&json, &parse_trino_type(type_name))
    }

    #[test]
    fn maps_numbers_booleans_and_nulls() {
        assert_eq!(value(json!(null), "bigint"), Value::Null);
        assert_eq!(value(json!(42), "bigint"), Value::Int(42));
        assert_eq!(
            value(json!("9223372036854775807"), "bigint"),
            Value::Int(i64::MAX)
        );
        assert_eq!(value(json!(true), "boolean"), Value::Bool(true));
        assert_eq!(value(json!(1.5), "double"), Value::Float(1.5));
        assert_eq!(
            value(json!("12.50"), "decimal(10,2)"),
            Value::Decimal("12.50".to_string())
        );
    }

    #[test]
    fn maps_non_finite_floats_from_their_string_form() {
        assert!(matches!(value(json!("NaN"), "double"), Value::Float(number) if number.is_nan()));
        assert_eq!(
            value(json!("Infinity"), "double"),
            Value::Float(f64::INFINITY)
        );
        assert_eq!(
            value(json!("-Infinity"), "real"),
            Value::Float(f64::NEG_INFINITY)
        );
    }

    #[test]
    fn maps_binary_json_and_composite_values() {
        assert_eq!(
            value(json!("aGk="), "varbinary"),
            Value::Bytes(b"hi".to_vec())
        );
        assert_eq!(
            value(json!("%%%"), "varbinary"),
            Value::Text("%%%".to_string())
        );
        assert_eq!(
            value(json!("{\"a\":1}"), "json"),
            Value::Json("{\"a\":1}".to_string())
        );
        assert_eq!(
            value(json!([1, 2]), "array(integer)"),
            Value::Json("[1,2]".to_string())
        );
        assert_eq!(
            value(json!({"a": 1}), "map(varchar, bigint)"),
            Value::Json("{\"a\":1}".to_string())
        );
        assert_eq!(
            value(json!([1, "x"]), "row(a integer, b varchar)"),
            Value::Json("[1,\"x\"]".to_string())
        );
        assert_eq!(
            value(json!("hello"), "varchar(10)"),
            Value::Text("hello".to_string())
        );
    }

    #[test]
    fn structured_values_sent_as_json_text_are_not_quoted_again() {
        assert_eq!(
            value(json!("[ 1, 2 ]"), "array(integer)"),
            Value::Json("[ 1, 2 ]".to_string())
        );
        assert_eq!(
            value(json!("{\n  \"a\" : 1\n}"), "map(varchar(1),integer)"),
            Value::Json("{\n  \"a\" : 1\n}".to_string())
        );
        assert_eq!(
            value(json!("[ 1, \"x\" ]"), "row(a integer,b varchar)"),
            Value::Json("[ 1, \"x\" ]".to_string())
        );
    }

    #[test]
    fn parses_the_compact_type_names_presto_prints() {
        let row = parse_trino_type("row(a integer,b varchar)");
        assert_eq!(row.name, "row");
        assert_eq!(
            row.arguments,
            vec![
                TypeArgument::Field {
                    name: "a".to_string(),
                    data_type: parse_trino_type("integer")
                },
                TypeArgument::Field {
                    name: "b".to_string(),
                    data_type: parse_trino_type("varchar")
                },
            ]
        );
        assert_eq!(kind("map(varchar(1),integer)"), ColumnKind::Unknown);
        assert_eq!(kind("timestamp with time zone"), ColumnKind::Timestamp);
        assert_eq!(kind("timestamp"), ColumnKind::Timestamp);
        assert_eq!(kind("unknown"), ColumnKind::Unknown);
        assert_eq!(value(json!(null), "unknown"), Value::Null);
    }

    #[test]
    fn maps_dates_times_and_timestamps() {
        assert_eq!(
            value(json!("2024-02-29"), "date"),
            Value::Date(NaiveDate::from_ymd_opt(2024, 2, 29).unwrap())
        );
        assert_eq!(
            value(json!("12:34:56.789"), "time(3)"),
            Value::Time(NaiveTime::from_hms_milli_opt(12, 34, 56, 789).unwrap())
        );
        let expected = DateTime::parse_from_rfc3339("2024-01-02T03:04:05.123Z")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            value(json!("2024-01-02 03:04:05.123"), "timestamp(3)"),
            Value::DateTime(expected)
        );
        assert_eq!(
            value(
                json!("2024-01-02 04:04:05.123 +01:00"),
                "timestamp(3) with time zone"
            ),
            Value::DateTime(expected)
        );
        assert_eq!(
            value(
                json!("2024-01-02 03:04:05.123 UTC"),
                "timestamp(3) with time zone"
            ),
            Value::DateTime(expected)
        );
        assert_eq!(
            value(
                json!("2024-01-02 03:04:05.123 Europe/Paris"),
                "timestamp(3) with time zone"
            ),
            Value::Text("2024-01-02 03:04:05.123 Europe/Paris".to_string())
        );
    }
}
