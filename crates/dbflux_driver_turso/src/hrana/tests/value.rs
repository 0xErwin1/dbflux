use serde_json::json;

use crate::hrana::Value;
use crate::hrana::value::{decode, encode};
use crate::hrana::wire::WireValue;

fn wire(value: &Value) -> serde_json::Value {
    serde_json::to_value(encode(value).expect("encodes")).expect("serializes")
}

#[test]
fn integers_travel_as_decimal_strings_so_the_64_bit_range_survives() {
    assert_eq!(
        wire(&Value::Integer(i64::MAX)),
        json!({"type": "integer", "value": "9223372036854775807"})
    );
    for number in [i64::MIN, -1, 0, 1, i64::MAX] {
        let sent = encode(&Value::Integer(number)).unwrap();
        assert_eq!(decode(sent).unwrap(), Value::Integer(number));
    }
}

#[test]
fn every_value_has_its_wire_shape() {
    assert_eq!(wire(&Value::Null), json!({"type": "null"}));
    assert_eq!(
        wire(&Value::Real(1.5)),
        json!({"type": "float", "value": 1.5})
    );
    assert_eq!(
        wire(&Value::Text("a\u{0}b é".into())),
        json!({"type": "text", "value": "a\u{0}b é"})
    );
    assert_eq!(
        wire(&Value::Blob(vec![0xde, 0xad, 0xbe, 0xef])),
        json!({"type": "blob", "base64": "3q2+7w=="})
    );
}

#[test]
fn a_nan_is_bound_as_null_and_an_infinity_cannot_be_sent() {
    assert_eq!(wire(&Value::Real(f64::NAN)), json!({"type": "null"}));
    assert!(encode(&Value::Real(f64::INFINITY)).is_err());
    assert!(encode(&Value::Real(f64::NEG_INFINITY)).is_err());
}

#[test]
fn a_blob_is_read_with_or_without_padding() {
    for text in ["3q2+7w", "3q2+7w=="] {
        let value = decode(WireValue::Blob {
            base64: text.to_string(),
        })
        .unwrap();
        assert_eq!(value, Value::Blob(vec![0xde, 0xad, 0xbe, 0xef]), "{text}");
    }
    assert_eq!(
        decode(WireValue::Blob {
            base64: String::new()
        })
        .unwrap(),
        Value::Blob(Vec::new())
    );
}

#[test]
fn a_float_without_a_number_reads_as_nan() {
    match decode(WireValue::Float { value: None }).unwrap() {
        Value::Real(number) => assert!(number.is_nan()),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_value_the_server_garbled_is_an_error_not_a_guess() {
    let integer = decode(WireValue::Integer {
        value: "12x".into(),
    })
    .unwrap_err();
    assert!(integer.to_string().contains("invalid integer"), "{integer}");
    let blob = decode(WireValue::Blob {
        base64: "***".into(),
    })
    .unwrap_err();
    assert!(blob.to_string().contains("invalid base64"), "{blob}");
}
