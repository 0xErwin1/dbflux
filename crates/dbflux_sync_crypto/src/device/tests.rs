use dbflux_sync_protocol::{DeviceId, DeviceRole};
use uuid::Uuid;

use super::DeviceKeys;
use crate::{error::Error, random::tests::Script};

/// RFC 8032, section 7.1, test 1: private key, public key, signature of nothing.
const SIGN_SEED: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";
const SIGN_PUBLIC: &str = "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a";
const EMPTY_SIGNATURE: &str = "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b";

/// RFC 7748, section 6.1: Alice's private and public key.
const KEM_PRIVATE: &str = "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a";
const KEM_PUBLIC: &str = "8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a";

fn rfc_keys() -> DeviceKeys {
    let mut bytes = hex::decode(SIGN_SEED).unwrap();
    bytes.extend(hex::decode(KEM_PRIVATE).unwrap());
    DeviceKeys::generate_with(&mut Script::new(bytes)).unwrap()
}

fn device_id() -> DeviceId {
    DeviceId::new(Uuid::from_bytes([7; 16]))
}

#[test]
fn the_entry_holds_both_public_keys_of_two_separate_draws() {
    let entry = rfc_keys().entry(device_id());

    assert_eq!(entry.device_id, device_id());
    assert_eq!(entry.role, DeviceRole::Full);
    assert_eq!(hex::encode(entry.sign_public.as_bytes()), SIGN_PUBLIC);
    assert_eq!(hex::encode(entry.kem_public.as_bytes()), KEM_PUBLIC);
}

#[test]
fn signs_as_rfc_8032() {
    let signature = rfc_keys().sign(b"");

    assert_eq!(hex::encode(signature.as_bytes()), EMPTY_SIGNATURE);
}

#[test]
fn generated_keys_differ_each_time() {
    let first = DeviceKeys::generate().unwrap().entry(device_id());
    let second = DeviceKeys::generate().unwrap().entry(device_id());

    assert_ne!(first.sign_public, second.sign_public);
    assert_ne!(first.kem_public, second.kem_public);
}

#[test]
fn a_failure_of_the_randomness_is_an_error() {
    for available in [0, 31, 32, 63] {
        let result = DeviceKeys::generate_with(&mut Script::new(vec![1; available]));

        assert_eq!(result.err(), Some(Error::Randomness), "{available}");
    }
}

#[test]
fn an_export_is_imported_with_the_same_keys() {
    let keys = rfc_keys();
    let text = keys.export();

    assert!(text.starts_with("dbflux-sync-device-v1:"), "version tag");
    assert_eq!(text.len(), 22 + 172);

    let imported = DeviceKeys::import(&text).unwrap();
    assert_eq!(imported.entry(device_id()), keys.entry(device_id()));
    assert_eq!(imported.sign(b"message"), keys.sign(b"message"));
}

#[test]
fn an_import_rejects_another_version() {
    let text = rfc_keys().export().replace("-v1:", "-v2:");

    assert_eq!(
        DeviceKeys::import(&text).err(),
        Some(Error::DeviceKeysVersion)
    );
}

#[test]
fn an_import_rejects_a_wrong_length_or_format() {
    let text = rfc_keys().export();
    let truncated = text[..text.len() - 4].to_owned();
    let extended = format!("{}AAAA", *text);
    let spaced = format!("{}\n", *text);
    let not_base64 = format!("{}*", &text[..text.len() - 1]);
    let other = "something else".to_owned();

    for case in [
        truncated,
        extended,
        spaced,
        not_base64,
        other,
        String::new(),
    ] {
        assert_eq!(
            DeviceKeys::import(&case).err(),
            Some(Error::DeviceKeysFormat),
            "{}",
            case.len()
        );
    }
}

#[test]
fn an_import_checks_that_the_public_keys_match() {
    let text = rfc_keys().export();

    // One character inside each of the four 32-byte regions of the base64 text.
    for position in [22 + 5, 22 + 48, 22 + 91, 22 + 134] {
        let mut bytes = text.as_bytes().to_vec();
        bytes[position] = if bytes[position] == b'A' { b'B' } else { b'A' };
        let tampered = String::from_utf8(bytes).unwrap();

        assert_eq!(
            DeviceKeys::import(&tampered).err(),
            Some(Error::DeviceKeysMismatch),
            "{position}"
        );
    }
}

#[test]
fn debug_shows_nothing() {
    assert_eq!(format!("{:?}", rfc_keys()), "DeviceKeys(redacted)");
}
