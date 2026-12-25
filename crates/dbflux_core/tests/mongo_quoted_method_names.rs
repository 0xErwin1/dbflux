use dbflux_core::{ExecutionClassification, QueryLanguage, classify_query_for_language};

fn classify(query: &str) -> ExecutionClassification {
    classify_query_for_language(&QueryLanguage::MongoQuery, query)
}

#[test]
fn a_method_name_in_a_quoted_string_does_not_raise_a_read() {
    for name in [".runCommand(", ".adminCommand(", ".createCollection("] {
        for query in [
            format!("db.logs.find({{message: \"{name}\"}})"),
            format!("db.logs.find({{message: '{name}'}})"),
            format!("db.logs.find({{message: 'it\\'s {name}'}})"),
        ] {
            assert_eq!(classify(&query), ExecutionClassification::Read, "{query}");
        }
    }
}

#[test]
fn a_call_the_text_cannot_hide_keeps_its_rating() {
    for query in [
        "db.runCommand({ping: 1})",
        "db.logs.find({u: 'http://x'}); db.runCommand({ping: 1})",
        "db.logs.find({u: /'/}); db.runCommand({a: '1'})",
        "`${db.runCommand({ping: 1})}`",
        "/* ' */ db.adminCommand({ping: 1}) // '",
        "db.logs.find({u: 'open}); db.runCommand({ping: 1})",
    ] {
        assert_eq!(
            classify(query),
            ExecutionClassification::AdminDestructive,
            "{query}"
        );
    }
    assert_eq!(
        classify("db.createCollection('audit')"),
        ExecutionClassification::AdminSafe
    );
}
