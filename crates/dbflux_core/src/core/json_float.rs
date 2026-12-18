//! JSON has no NaN or infinity: `serde_json` writes them as `null`, which a
//! float field then refuses to read, so one such value in a result set made
//! the whole reply frame invalid. These `serde(with = ...)` adapters write a
//! non-finite float as the string `"NaN"`, `"Infinity"` or `"-Infinity"` in
//! a human-readable format and read it back exactly. A finite float stays a
//! plain number, and a binary format (postcard) keeps its own `f64`/`f32`
//! encoding untouched.

use serde::de::{self, Visitor};
use serde::{Deserializer, Serializer};

const NAN: &str = "NaN";
const INFINITY: &str = "Infinity";
const NEGATIVE_INFINITY: &str = "-Infinity";

fn non_finite_name(value: f64) -> Option<&'static str> {
    if value.is_nan() {
        Some(NAN)
    } else if value == f64::INFINITY {
        Some(INFINITY)
    } else if value == f64::NEG_INFINITY {
        Some(NEGATIVE_INFINITY)
    } else {
        None
    }
}

struct FloatVisitor;

impl Visitor<'_> for FloatVisitor {
    type Value = f64;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a number, or \"NaN\", \"Infinity\" or \"-Infinity\"")
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<f64, E> {
        Ok(value)
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<f64, E> {
        Ok(value as f64)
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<f64, E> {
        Ok(value as f64)
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<f64, E> {
        match value {
            NAN => Ok(f64::NAN),
            INFINITY => Ok(f64::INFINITY),
            NEGATIVE_INFINITY => Ok(f64::NEG_INFINITY),
            other => Err(E::invalid_value(de::Unexpected::Str(other), &self)),
        }
    }
}

fn serialize_f64<S: Serializer>(value: f64, serializer: S) -> Result<S::Ok, S::Error> {
    match non_finite_name(value) {
        Some(name) if serializer.is_human_readable() => serializer.serialize_str(name),
        _ => serializer.serialize_f64(value),
    }
}

fn deserialize_f64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    if deserializer.is_human_readable() {
        deserializer.deserialize_any(FloatVisitor)
    } else {
        de::Deserialize::deserialize(deserializer)
    }
}

/// For an `f64` field.
pub(crate) mod f64_value {
    use super::*;

    pub(crate) fn serialize<S: Serializer>(value: &f64, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_f64(*value, serializer)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
        deserialize_f64(deserializer)
    }
}

struct Wide(f64);

impl serde::Serialize for Wide {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serialize_f64(self.0, serializer)
    }
}

impl<'de> serde::Deserialize<'de> for Wide {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserialize_f64(deserializer).map(Wide)
    }
}

/// For an `Option<f32>` field; absent and `null` read as `None`.
pub(crate) mod f32_option {
    use super::*;
    use serde::{Deserialize, Serialize};

    pub(crate) fn serialize<S: Serializer>(
        value: &Option<f32>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            value
                .map(|value| Wide(f64::from(value)))
                .serialize(serializer)
        } else {
            value.serialize(serializer)
        }
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<f32>, D::Error> {
        if deserializer.is_human_readable() {
            Ok(Option::<Wide>::deserialize(deserializer)?.map(|wide| wide.0 as f32))
        } else {
            Option::<f32>::deserialize(deserializer)
        }
    }
}

/// For a `Vec<(String, f64)>` field.
pub(crate) mod f64_pairs {
    use super::*;
    use serde::{Deserialize, Serialize};

    pub(crate) fn serialize<S: Serializer>(
        value: &[(String, f64)],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            let pairs: Vec<(&String, Wide)> = value
                .iter()
                .map(|(name, score)| (name, Wide(*score)))
                .collect();
            pairs.serialize(serializer)
        } else {
            value.serialize(serializer)
        }
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<(String, f64)>, D::Error> {
        if deserializer.is_human_readable() {
            let pairs = Vec::<(String, Wide)>::deserialize(deserializer)?;
            Ok(pairs
                .into_iter()
                .map(|(name, wide)| (name, wide.0))
                .collect())
        } else {
            Vec::<(String, f64)>::deserialize(deserializer)
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::Value;

    #[test]
    fn non_finite_floats_read_back_exactly_from_json() {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.1, -0.0] {
            let line = serde_json::to_string(&Value::Float(value)).unwrap();
            let Value::Float(back) = serde_json::from_str(&line).unwrap() else {
                panic!("not a float");
            };
            assert!(
                back.to_bits() == value.to_bits() || (back.is_nan() && value.is_nan()),
                "{line}"
            );
        }
    }
}

#[cfg(test)]
mod request_and_field_tests {
    use crate::{
        DocumentValue, FieldInfo, LiteralValue, ScalarLiteral, ZSetAddRequest, ZSetMember,
    };

    fn json_round_trip<T: serde::Serialize + serde::de::DeserializeOwned>(value: &T) -> T {
        let line = serde_json::to_string(value).unwrap();
        serde_json::from_str(&line).unwrap_or_else(|error| panic!("{error}: {line}"))
    }

    #[test]
    fn a_zset_member_score_round_trips_non_finite_values() {
        for score in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 2.5] {
            let back = json_round_trip(&ZSetMember {
                member: "m".to_string(),
                score,
            });
            assert!(
                back.score.to_bits() == score.to_bits() || back.score.is_nan() && score.is_nan()
            );
        }
    }

    #[test]
    fn a_zset_add_request_round_trips_non_finite_scores() {
        let back = json_round_trip(&ZSetAddRequest {
            key: "k".to_string(),
            members: vec![
                ("a".to_string(), f64::NAN),
                ("b".to_string(), f64::INFINITY),
            ],
            keyspace: Some(1),
        });
        assert!(back.members[0].1.is_nan());
        assert_eq!(back.members[1].1, f64::INFINITY);
    }

    #[test]
    fn an_occurrence_rate_round_trips_and_may_be_absent() {
        let field = |rate| FieldInfo {
            name: "f".to_string(),
            common_type: "t".to_string(),
            occurrence_rate: rate,
            nested_fields: None,
        };
        assert!(
            json_round_trip(&field(Some(f32::NAN)))
                .occurrence_rate
                .is_some_and(f32::is_nan)
        );
        assert_eq!(
            json_round_trip(&field(Some(f32::NEG_INFINITY))).occurrence_rate,
            Some(f32::NEG_INFINITY)
        );
        assert_eq!(
            json_round_trip(&field(Some(0.5))).occurrence_rate,
            Some(0.5)
        );
        assert_eq!(json_round_trip(&field(None)).occurrence_rate, None);
        let absent: FieldInfo =
            serde_json::from_str(r#"{"name":"f","common_type":"t","nested_fields":null}"#).unwrap();
        assert_eq!(absent.occurrence_rate, None);
    }

    #[test]
    fn query_literals_round_trip_non_finite_floats() {
        for value in [f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(
                json_round_trip(&LiteralValue::Float(value)),
                LiteralValue::Float(value)
            );
            assert_eq!(
                json_round_trip(&ScalarLiteral::Float(value)),
                ScalarLiteral::Float(value)
            );
            assert_eq!(
                json_round_trip(&DocumentValue::Decimal(value)),
                DocumentValue::Decimal(value)
            );
        }
        assert!(
            matches!(json_round_trip(&LiteralValue::Float(f64::NAN)), LiteralValue::Float(f) if f.is_nan())
        );
        assert_eq!(
            serde_json::to_string(&LiteralValue::Float(1.5)).unwrap(),
            r#"{"Float":1.5}"#
        );
    }
}
