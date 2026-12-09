//! The one JSON form of each message (README "Wire format").
//!
//! The README gives every struct an object with named fields and every tagged
//! union a named `type`. A derived `Deserialize` also accepts a positional
//! array for a struct and a tag-first array for an internally tagged enum, so
//! each wire type derives on a private mirror that is reachable only through
//! [`Object`], a map-only visitor. `object_struct!` and `object_enum!` generate
//! that mirror, so a field or variant list is written once.

use std::{fmt, marker::PhantomData};

use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};

/// A value that deserializes from a JSON object and from nothing else.
pub(crate) struct Object<T>(pub(crate) T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer
            .deserialize_map(ObjectVisitor(PhantomData))
            .map(Object)
    }
}

struct ObjectVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjectVisitor<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object with named fields")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::deserialize(de::value::MapAccessDeserializer::new(map))
    }
}

/// A message struct that only ever parses from a JSON object with named fields.
macro_rules! object_struct {
    (
        $(#[$meta:meta])*
        pub struct $name:ident {
            $(
                $(#[$field_meta:meta])*
                pub $field:ident: $field_type:ty
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(serde::Serialize)]
        pub struct $name {
            $(
                $(#[$field_meta])*
                pub $field: $field_type,
            )+
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Mirror {
                    $(
                        $(#[$field_meta])*
                        $field: $field_type,
                    )+
                }

                let $crate::wire::Object(mirror) =
                    <$crate::wire::Object<Mirror> as serde::Deserialize>::deserialize(deserializer)?;

                Ok($name {
                    $($field: mirror.$field,)+
                })
            }
        }
    };
}

/// A tagged union whose only JSON form is an object with a named `type`.
///
/// Every variant is an object too, including one without fields (`Recovery {}`):
/// serde ignores unknown fields on a unit variant of an internally tagged enum,
/// and a struct variant rejects them.
macro_rules! object_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $(
                $(#[$variant_meta:meta])*
                $variant:ident {
                    $($(#[$field_meta:meta])* $field:ident: $field_type:ty),* $(,)?
                }
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(serde::Serialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        $vis enum $name {
            $(
                $(#[$variant_meta])*
                $variant {
                    $($(#[$field_meta])* $field: $field_type,)*
                }
            ),+
        }

        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: serde::Deserializer<'de>,
            {
                #[derive(serde::Deserialize)]
                #[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
                enum Mirror {
                    $(
                        $(#[$variant_meta])*
                        $variant {
                            $($(#[$field_meta])* $field: $field_type,)*
                        }
                    ),+
                }

                let $crate::wire::Object(mirror) =
                    <$crate::wire::Object<Mirror> as serde::Deserialize>::deserialize(deserializer)?;

                Ok(match mirror {
                    $(
                        Mirror::$variant { $($field),* } => $name::$variant { $($field),* },
                    )+
                })
            }
        }
    };
}
