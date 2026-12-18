//! What differs between the products that speak the Trino client protocol.
//!
//! The connection, introspection, type mapping, dialect and browsing logic is
//! the same for every product; a [`Product`] carries the few places where they
//! part ways, so a driver for another product builds on this crate instead of
//! copying it.

use dbflux_core::{DbKind, DriverMetadata};

use crate::protocol::ProtocolFlavor;

pub struct Product {
    /// Name shown in messages, for example `Trino`.
    pub name: &'static str,
    pub kind: DbKind,
    pub flavor: ProtocolFlavor,
    pub metadata: fn() -> &'static DriverMetadata,
    /// Session property that switches the `OFFSET` clause on, for a server
    /// that rejects it unless asked. Sent only with statements that use
    /// `OFFSET`.
    pub offset_session_property: Option<&'static str>,
    /// The server reports a missing catalog, schema, table or column as a
    /// plain syntax error, so the message is what tells them apart.
    pub missing_objects_are_syntax_errors: bool,
    /// Why a password may not travel over plain `http://`, shown after
    /// "A password requires an https:// URL: ".
    pub insecure_transport_reason: &'static str,
}

pub static TRINO: Product = Product {
    name: "Trino",
    kind: DbKind::Trino,
    flavor: ProtocolFlavor::TRINO,
    metadata: crate::driver::trino_metadata,
    offset_session_property: None,
    missing_objects_are_syntax_errors: false,
    insecure_transport_reason: "Trino rejects password authentication over plain HTTP, and the password would travel unencrypted",
};

/// Whether `sql` uses the `OFFSET` keyword. A column or alias with that name
/// also matches, which only costs a session property the server accepts.
pub(crate) fn mentions_offset(sql: &str) -> bool {
    sql.split(|character: char| !(character.is_alphanumeric() || character == '_'))
        .any(|word| word.eq_ignore_ascii_case("offset"))
}

/// Whether a syntax error's message says an object is missing rather than
/// that the statement is malformed.
///
/// A missing-object diagnostic ends with the phrase, while a parser error
/// quotes the offending token and then lists what it expected, so a phrase
/// inside quoted SQL never ends the message.
pub(crate) fn is_missing_object_message(message: &str) -> bool {
    let message = message.trim();
    let diagnostic = match message.strip_prefix("line ") {
        Some(rest) => rest.split_once(": ").map_or(message, |(_, text)| text),
        None => message,
    };

    [
        "mismatched input",
        "extraneous input",
        "no viable alternative",
    ]
    .iter()
    .all(|parser_error| !diagnostic.starts_with(parser_error))
        && ["does not exist", "cannot be resolved", "not registered"]
            .iter()
            .any(|phrase| diagnostic.ends_with(phrase))
}

#[cfg(test)]
mod tests {
    use super::{TRINO, is_missing_object_message, mentions_offset};

    #[test]
    fn offset_is_detected_as_a_word_in_any_case() {
        assert!(mentions_offset("SELECT 1 OFFSET 5 LIMIT 2"));
        assert!(mentions_offset("select 1\noffset\t5"));
        assert!(!mentions_offset("SELECT offset_value FROM t"));
        assert!(!mentions_offset("SELECT 1"));
    }

    #[test]
    fn missing_object_messages_are_recognised() {
        for message in [
            "Table tpch.tiny.nope does not exist",
            "line 1:8: Column 'x' cannot be resolved",
            "line 1:8: Function f not registered",
        ] {
            assert!(is_missing_object_message(message), "{message}");
        }
        assert!(!is_missing_object_message("line 1:1: mismatched input"));
    }

    #[test]
    fn quoted_parser_input_is_not_a_missing_object() {
        for message in [
            "line 1:15: mismatched input ''does not exist''. Expecting: <identifier>",
            "line 1:15: mismatched input ''does not exist''",
            "line 1:8: extraneous input 'x cannot be resolved' expecting {<EOF>, ','}",
            "line 1:8: no viable alternative at input 'f not registered'",
        ] {
            assert!(!is_missing_object_message(message), "{message}");
        }
    }

    #[test]
    fn trino_needs_neither_workaround() {
        assert_eq!(TRINO.name, "Trino");
        assert!(TRINO.offset_session_property.is_none());
        assert!(!TRINO.missing_objects_are_syntax_errors);
    }
}
