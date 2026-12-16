use super::*;

fn key(byte: u8) -> HostKey {
    HostKey::from_base64(&blob_for_tests([byte; 32])).expect("valid key")
}

#[test]
fn a_valid_key_round_trips_through_base64() {
    let encoded = blob_for_tests([7; 32]);

    let parsed = HostKey::from_base64(&encoded).expect("valid");

    assert_eq!(parsed.to_base64(), encoded);
}

#[test]
fn the_fingerprint_is_sha256_base64_without_padding() {
    let fingerprint = key(1).fingerprint();

    assert!(fingerprint.starts_with("SHA256:"));
    let payload = fingerprint.trim_start_matches("SHA256:");
    assert_eq!(payload.len(), 43);
    assert!(!payload.contains('='));
    assert_ne!(fingerprint, key(2).fingerprint());
}

#[test]
fn a_known_key_has_the_fingerprint_ssh_keygen_prints() {
    // `ssh-keygen -lf` of this public key prints
    // SHA256:gnG1nBZjELhuqpeHqV9MRlcnvNEtA/n2IaGJNKeOP/Y.
    let encoded = "AAAAC3NzaC1lZDI1NTE5AAAAIAo/kDFa7EAmaIGqDemYGjZr5r+U++30GaIAR47pEfYu";
    let parsed = HostKey::from_base64(encoded).expect("valid");

    assert_eq!(
        parsed.fingerprint(),
        "SHA256:gnG1nBZjELhuqpeHqV9MRlcnvNEtA/n2IaGJNKeOP/Y"
    );
}

#[test]
fn another_algorithm_is_refused() {
    let mut blob = Vec::new();
    blob.extend_from_slice(&7u32.to_be_bytes());
    blob.extend_from_slice(b"ssh-rsa");
    blob.extend_from_slice(&32u32.to_be_bytes());
    blob.extend_from_slice(&[0; 32]);

    let error = HostKey::from_base64(&STANDARD.encode(blob)).expect_err("rsa is refused");

    assert_eq!(error.0, "the algorithm is not ssh-ed25519");
}

#[test]
fn a_wrong_length_trailing_bytes_and_garbage_are_refused() {
    let mut short = Vec::new();
    short.extend_from_slice(&11u32.to_be_bytes());
    short.extend_from_slice(b"ssh-ed25519");
    short.extend_from_slice(&31u32.to_be_bytes());
    short.extend_from_slice(&[0; 31]);
    assert!(HostKey::from_base64(&STANDARD.encode(&short)).is_err());

    let valid = STANDARD.decode(blob_for_tests([1; 32])).expect("decode");
    let mut trailing = valid.clone();
    trailing.push(0);
    assert!(HostKey::from_base64(&STANDARD.encode(&trailing)).is_err());

    let truncated = valid.get(..20).expect("prefix").to_vec();
    assert!(HostKey::from_base64(&STANDARD.encode(&truncated)).is_err());

    assert!(HostKey::from_base64("!!not base64!!").is_err());
    assert!(HostKey::from_base64(&"A".repeat(10_000)).is_err());
}
