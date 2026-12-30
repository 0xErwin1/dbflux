use super::*;
use crate::choice::KindPreference;

fn saved_query() -> Body {
    Body::Item(RecordContent::SavedSqlQuery(SavedQueryContent {
        name: "n".into(),
        sql: "SELECT \"é\"\n".into(),
        is_favorite: true,
        created_at: "2026-01-01T00:00:00Z".into(),
    }))
}

fn snippet() -> Body {
    Body::Item(RecordContent::Snippet(SnippetDraft {
        name: "n".into(),
        prefix: "p".into(),
        language: "sql".into(),
        body: " SELECT 1 ".into(),
    }))
}

fn preferences() -> Body {
    Body::Preferences(Preferences {
        saved_sql_query: KindPreference {
            on: true,
            generation: 0,
        },
        snippet: KindPreference {
            on: false,
            generation: 2,
        },
    })
}

fn pinned() -> [(Body, &'static str, &'static str); 3] {
    [
        (
            saved_query(),
            r#"{"name":"n","sql":"SELECT \"é\"\n","is_favorite":true,"created_at":"2026-01-01T00:00:00Z"}"#,
            "6f6cb63dc6614021e916fc747168e1babe04672ac38bca02d4ca004560d14d41",
        ),
        (
            snippet(),
            r#"{"name":"n","prefix":"p","language":"sql","body":" SELECT 1 "}"#,
            "7299160eed5f7275d22d4884fabeac8cb7c96f2d68252280f3fc39d03cd08c1b",
        ),
        (
            preferences(),
            r#"{"saved_sql_query":{"on":true,"generation":0},"snippet":{"on":false,"generation":2}}"#,
            "15fb2a241a27fea3c180460c851769fc947b4bd767c0ff43bdd4c20b296d7f56",
        ),
    ]
}

fn hex(digest: Digest) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn the_bytes_and_the_digest_of_each_body_are_pinned() {
    for (body, bytes, digest) in pinned() {
        let encoded = body.encode().expect("encode");
        assert_eq!(std::str::from_utf8(&encoded).expect("utf-8"), bytes);
        assert_eq!(hex(body.digest().expect("digest")), digest);
        let decoded = Body::decode(body.collection(), FORMAT, &encoded);
        assert!(decoded == Ok(body));
    }
}

#[test]
fn the_same_content_gives_the_same_digest_however_it_was_written() {
    let reordered = br#"{ "body":" SELECT 1 ", "language":"sql", "prefix":"p", "name":"n" }"#;

    let decoded = Body::decode("snippet", FORMAT, reordered).expect("decode");

    assert_eq!(
        decoded.digest().expect("digest"),
        snippet().digest().expect("digest")
    );
}

fn refused(collection: &str, format: u32, bytes: &str) -> Option<NotUnderstood> {
    Body::decode(collection, format, bytes.as_bytes()).err()
}

#[test]
fn an_unknown_or_missing_field_is_not_format_1() {
    for (body, bytes, _) in pinned() {
        let collection = body.collection();
        let extra = bytes.replacen('{', r#"{"extra":1,"#, 1);
        assert_eq!(
            refused(collection, FORMAT, &extra),
            Some(NotUnderstood::Invalid)
        );

        let object: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(bytes).expect("object");
        for field in object.keys() {
            let mut missing = object.clone();
            missing.remove(field);
            let missing = serde_json::Value::Object(missing).to_string();
            assert_eq!(
                refused(collection, FORMAT, &missing),
                Some(NotUnderstood::Invalid),
                "{collection} without {field}"
            );
        }
    }
}

#[test]
fn what_is_not_an_object_of_format_1_is_refused() {
    let invalid = Some(NotUnderstood::Invalid);
    assert_eq!(
        refused("snippet", FORMAT, r#"["n","p","sql","b"]"#),
        invalid
    );
    let nested = r#"{"saved_sql_query":[true,0],"snippet":{"on":true,"generation":0}}"#;
    assert_eq!(refused(PREFERENCES, FORMAT, nested), invalid);
    let twice = r#"{"name":"n","name":"n","prefix":"p","language":"sql","body":"b"}"#;
    assert_eq!(refused("snippet", FORMAT, twice), invalid);
    assert_eq!(refused("snippet", 0, "{}"), invalid);
    assert_eq!(
        refused("snippet", 2, "{}"),
        Some(NotUnderstood::NewerFormat)
    );
    assert_eq!(
        refused("saved_chart", 9, "{}"),
        Some(NotUnderstood::UnknownCollection)
    );
}

#[test]
fn a_snippet_that_storage_would_change_or_refuse_is_refused() {
    let snippet = |name: &str, prefix: &str, language: &str, body: &str| {
        let body = serde_json::json!({
            "name": name, "prefix": prefix, "language": language, "body": body
        });
        refused("snippet", FORMAT, &body.to_string())
    };
    let invalid = Some(NotUnderstood::Invalid);

    assert_eq!(snippet(" n", "p", "sql", "b"), invalid);
    assert_eq!(snippet("", "p", "sql", "b"), invalid);
    assert_eq!(snippet("n", "p ", "sql", "b"), invalid);
    assert_eq!(snippet("n", "", "sql", "b"), invalid);
    assert_eq!(snippet("n", "p", "SQL", "b"), invalid);
    assert_eq!(snippet("n", "p", "", "b"), invalid);
    assert_eq!(snippet("n", "p", "sql", "  "), invalid);
    assert_eq!(snippet("n", "p", "sql", " b "), None);
}

#[test]
fn a_counter_outside_what_the_protocol_holds_is_refused() {
    let counter = |generation: &str| {
        let body = format!(
            r#"{{"saved_sql_query":{{"on":true,"generation":0}},"snippet":{{"on":true,"generation":{generation}}}}}"#
        );
        refused(PREFERENCES, FORMAT, &body)
    };

    assert_eq!(counter("0"), None);
    assert_eq!(counter("9007199254740991"), None);
    assert_eq!(counter("9007199254740992"), Some(NotUnderstood::Invalid));
    assert_eq!(counter("-1"), Some(NotUnderstood::Invalid));
}

#[test]
fn a_prefix_that_begins_with_a_control_character_is_refused() {
    let snippet = |prefix: &str| {
        let body = serde_json::json!({
            "name": "n", "prefix": prefix, "language": "sql", "body": "b"
        });
        refused("snippet", FORMAT, &body.to_string())
    };

    assert_eq!(snippet("\u{1}b"), Some(NotUnderstood::Invalid));
    assert_eq!(snippet("\u{7f}"), Some(NotUnderstood::Invalid));
    assert_eq!(snippet("a\u{1}"), None);
}

#[test]
fn a_choice_record_of_a_kind_of_its_own_has_its_own_body() {
    let body = Body::KindChoice {
        kind: "dream".into(),
        choice: KindPreference {
            on: false,
            generation: 2,
        },
    };
    let encoded = body.encode().expect("encode");
    assert_eq!(
        std::str::from_utf8(&encoded).expect("utf-8"),
        r#"{"on":false,"generation":2}"#
    );
    assert_eq!(
        Body::decode_record(PREFERENCES, "sync:dream", FORMAT, &encoded),
        Ok(body)
    );
    for text in [
        "{}",
        r#"{"on":true,"generation":-1}"#,
        r#"{"on":true,"generation":9007199254740992}"#,
        r#"{"on":true,"generation":0,"more":1}"#,
    ] {
        assert_eq!(
            refused_record(PREFERENCES, "sync:dream", FORMAT, text),
            Some(NotUnderstood::Invalid),
            "{text}"
        );
    }
}

#[test]
fn an_older_build_refuses_the_id_and_the_body_of_an_own_choice_record() {
    let body = r#"{"on":true,"generation":1}"#;
    assert_eq!(
        refused_record(PREFERENCES, "sync:dream", FORMAT, body),
        None
    );
    // The rules of format 1 before own choice records existed: `decode` reads
    // the shared record, and `belongs` only takes its id.
    assert_eq!(
        refused(PREFERENCES, FORMAT, body),
        Some(NotUnderstood::Invalid)
    );
    assert_ne!(PREFERENCES_ID, "sync:dream");
}

#[test]
fn the_shared_preferences_record_keeps_the_same_bytes_and_field_set() {
    assert_eq!(
        std::str::from_utf8(&preferences().encode().expect("encode")).expect("utf-8"),
        r#"{"saved_sql_query":{"on":true,"generation":0},"snippet":{"on":false,"generation":2}}"#
    );
}

fn refused_record(collection: &str, id: &str, format: u32, bytes: &str) -> Option<NotUnderstood> {
    Body::decode_record(collection, id, format, bytes.as_bytes()).err()
}
