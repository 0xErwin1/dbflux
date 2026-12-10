use super::*;

#[test]
fn version_and_cipher_mean_encrypted() {
    let observation = tls_observation(
        Some("TLSv1.3".to_string()),
        Some("TLS_AES_256_GCM_SHA384".to_string()),
    );

    assert!(observation.encrypted);
    assert_eq!(observation.version.as_deref(), Some("TLSv1.3"));
    assert_eq!(
        observation.cipher.as_deref(),
        Some("TLS_AES_256_GCM_SHA384")
    );
}

#[test]
fn empty_values_mean_not_encrypted() {
    let observation = tls_observation(Some(String::new()), Some(String::new()));

    assert!(!observation.encrypted);
    assert_eq!(observation.version, None);
    assert_eq!(observation.cipher, None);
}

#[test]
fn missing_rows_mean_not_encrypted() {
    let observation = tls_observation(None, None);

    assert!(!observation.encrypted);
}

#[test]
fn cipher_alone_still_means_encrypted() {
    let observation = tls_observation(Some(String::new()), Some("ECDHE-RSA".to_string()));

    assert!(observation.encrypted);
    assert_eq!(observation.version, None);
    assert_eq!(observation.cipher.as_deref(), Some("ECDHE-RSA"));
}
