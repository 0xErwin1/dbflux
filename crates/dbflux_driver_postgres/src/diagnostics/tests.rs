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
    assert!(privilege_limitations(Some(true), &[]).is_empty());
}

#[test]
fn unknown_answers_are_not_limitations() {
    assert!(privilege_limitations(None, &[]).is_empty());
}

#[test]
fn missing_connect_and_usage_are_named() {
    assert_eq!(
        privilege_limitations(Some(false), &["app".to_string(), "audit".to_string()]),
        vec![
            "CONNECT privilege on the current database is missing".to_string(),
            "USAGE privilege on schema app is missing".to_string(),
            "USAGE privilege on schema audit is missing".to_string(),
        ]
    );
}

fn names(setting: &str) -> Vec<String> {
    parse_search_path(setting, "alice")
}

#[test]
fn quoted_search_path_names_keep_spaces_commas_and_quotes() {
    assert_eq!(
        names(r#""App Data", "a,b", "x""y""#),
        vec!["App Data", "a,b", r#"x"y"#]
    );
}

#[test]
fn unquoted_search_path_names_are_folded_and_trimmed() {
    assert_eq!(names("  Public ,  Audit"), vec!["public", "audit"]);
    assert_eq!(names(r#""Public", Public"#), vec!["Public", "public"]);
}

#[test]
fn user_stands_for_the_current_user() {
    assert_eq!(names(r#""$user", public"#), vec!["alice", "public"]);
    assert_eq!(names("$user"), vec!["alice"]);
}

#[test]
fn empty_search_path_entries_are_ignored() {
    assert!(names("").is_empty());
    assert_eq!(names("a,,b,"), vec!["a", "b"]);
}
