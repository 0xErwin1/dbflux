use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};

use super::Error;
use super::wire::WireValue;

/// A SQLite value as the server stores it.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

/// Integers travel as decimal strings, because a JSON number cannot hold the
/// whole 64-bit range, and blobs as base64. A NaN is bound as NULL, which is
/// what SQLite does with it, and an infinity cannot be sent.
pub(super) fn encode(value: &Value) -> Result<WireValue, Error> {
    Ok(match value {
        Value::Null => WireValue::Null,
        Value::Integer(number) => WireValue::Integer {
            value: number.to_string(),
        },
        Value::Real(number) if number.is_nan() => WireValue::Null,
        Value::Real(number) if number.is_infinite() => {
            return Err(Error::Misuse(
                "infinite float values cannot be sent over the protocol".to_string(),
            ));
        }
        Value::Real(number) => WireValue::Float {
            value: Some(*number),
        },
        Value::Text(text) => WireValue::Text {
            value: text.clone(),
        },
        Value::Blob(bytes) => WireValue::Blob {
            base64: STANDARD.encode(bytes),
        },
    })
}

/// The server writes blobs as unpadded base64 and accepts both forms; a float
/// without a number is a non-finite one, which reads as NaN.
pub(super) fn decode(value: WireValue) -> Result<Value, Error> {
    Ok(match value {
        WireValue::Null => Value::Null,
        WireValue::Integer { value } => Value::Integer(value.parse().map_err(|error| {
            Error::Sql(format!("invalid integer value in server response: {error}"))
        })?),
        WireValue::Float { value } => Value::Real(value.unwrap_or(f64::NAN)),
        WireValue::Text { value } => Value::Text(value),
        WireValue::Blob { base64 } => {
            let bytes = STANDARD_NO_PAD
                .decode(base64.trim_end_matches('='))
                .map_err(|error| {
                    Error::Sql(format!("invalid base64 in server response: {error}"))
                })?;
            Value::Blob(bytes)
        }
    })
}
