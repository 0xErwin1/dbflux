use super::*;

const KEY: &str = "ssh_host_key_pin";
const PIN: &str = "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk";

#[test]
fn a_canonical_fingerprint_is_accepted_unchanged() {
    assert_eq!(parse_host_key_pin(KEY, PIN), Ok(PIN.to_string()));
}

#[test]
fn whitespace_and_a_lowercase_prefix_are_normalized() {
    let pasted = format!("  sha256:{}\n", PIN.trim_start_matches("SHA256:"));
    assert_eq!(parse_host_key_pin(KEY, &pasted), Ok(PIN.to_string()));
}

#[test]
fn every_malformed_value_is_refused_naming_the_key_and_the_value() {
    for value in [
        "",
        "SHA256:",
        "not-a-fingerprint",
        "SHA256:short",
        "MD5:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk",
        // Padded, which `ssh-keygen -lf` never prints.
        "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk=",
        // One digest byte too long.
        "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERkAA",
        // Not base64 at all.
        "SHA256:!!!hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk",
        // Non-canonical trailing bits: decodes, but re-encodes differently.
        "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERl",
    ] {
        let error = parse_host_key_pin(KEY, value).expect_err(value);
        assert_eq!(error.key, KEY);
        assert_eq!(error.value, value);
        let message = error.to_string();
        assert!(
            message.contains(&format!("'{KEY}'")) && message.contains(&format!("'{value}'")),
            "the message must name the key and the value: {message}"
        );
    }
}
