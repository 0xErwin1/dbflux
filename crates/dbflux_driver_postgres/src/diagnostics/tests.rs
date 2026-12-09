use super::*;

fn ssl_row(ssl: bool, version: Option<&str>, cipher: Option<&str>) -> SslRow {
    SslRow {
        ssl,
        version: version.map(str::to_string),
        cipher: cipher.map(str::to_string),
    }
}

#[test]
fn encrypted_session_carries_version_and_cipher() {
    let observation = tls_observation(ssl_row(
        true,
        Some("TLSv1.3"),
        Some("TLS_AES_256_GCM_SHA384"),
    ));

    assert!(observation.encrypted);
    assert_eq!(observation.version.as_deref(), Some("TLSv1.3"));
    assert_eq!(
        observation.cipher.as_deref(),
        Some("TLS_AES_256_GCM_SHA384")
    );
}

#[test]
fn plain_session_reports_not_encrypted_without_details() {
    let observation = tls_observation(ssl_row(false, Some("TLSv1.3"), Some("x")));

    assert!(!observation.encrypted);
    assert_eq!(observation.version, None);
    assert_eq!(observation.cipher, None);
}

#[test]
fn empty_tls_details_are_dropped() {
    let observation = tls_observation(ssl_row(true, Some(""), None));

    assert!(observation.encrypted);
    assert_eq!(observation.version, None);
    assert_eq!(observation.cipher, None);
}

#[test]
fn full_privileges_have_no_limitations() {
    assert!(privilege_limitations(Some(true), Some("public"), Some(true)).is_empty());
}

#[test]
fn unknown_answers_are_not_limitations() {
    assert!(privilege_limitations(None, None, None).is_empty());
}

#[test]
fn missing_connect_and_usage_are_named() {
    assert_eq!(
        privilege_limitations(Some(false), Some("app"), Some(false)),
        vec![
            "CONNECT privilege on the current database is missing".to_string(),
            "USAGE privilege on schema app is missing".to_string(),
        ]
    );
}

#[test]
fn missing_usage_without_schema_name_uses_generic_wording() {
    assert_eq!(
        privilege_limitations(Some(true), None, Some(false)),
        vec!["USAGE privilege on the current schema is missing".to_string()]
    );
}
