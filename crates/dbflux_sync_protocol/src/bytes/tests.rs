#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use crate::{Ciphertext, Error, Hash, Nonce, PublicKey, Signature, WrappedKey};

#[test]
fn fixed_lengths_are_checked_on_construction() {
    assert!(Nonce::try_from([0u8; 24].as_slice()).is_ok());
    assert!(Signature::try_from([0u8; 64].as_slice()).is_ok());
    assert!(PublicKey::try_from([0u8; 32].as_slice()).is_ok());
    assert!(Hash::try_from([0u8; 32].as_slice()).is_ok());

    assert_eq!(
        Nonce::try_from([0u8; 23].as_slice()),
        Err(Error::WrongLength {
            what: "Nonce",
            expected: 24,
            actual: 23
        })
    );
    assert_eq!(
        Signature::try_from([0u8; 65].as_slice()),
        Err(Error::WrongLength {
            what: "Signature",
            expected: 64,
            actual: 65
        })
    );
}

#[test]
fn json_is_standard_base64_with_padding() {
    assert_eq!(
        serde_json::to_string(&Hash::new([0x77; 32])).unwrap(),
        "\"d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3c=\""
    );
    assert_eq!(
        serde_json::to_string(&Ciphertext::new(vec![0xaa; 5])).unwrap(),
        "\"qqqqqqo=\""
    );
    assert_eq!(
        serde_json::to_string(&WrappedKey::new(Vec::new())).unwrap(),
        "\"\""
    );
}

#[test]
fn json_round_trips() {
    let nonce = Nonce::new([7; 24]);
    let back: Nonce = serde_json::from_str(&serde_json::to_string(&nonce).unwrap()).unwrap();
    assert_eq!(back, nonce);

    let ciphertext = Ciphertext::new((0..=255).collect());
    let back: Ciphertext =
        serde_json::from_str(&serde_json::to_string(&ciphertext).unwrap()).unwrap();
    assert_eq!(back, ciphertext);
}

#[test]
fn wrong_length_is_rejected_on_deserialize() {
    // 23 and 25 bytes of 0x55 for a 24-byte nonce.
    for text in [
        "\"VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVU=\"",
        "\"VVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVQ==\"",
        "\"\"",
    ] {
        let error = serde_json::from_str::<Nonce>(text).unwrap_err().to_string();
        assert!(error.contains("Nonce must be 24 bytes"), "{text}: {error}");
    }
}

#[test]
fn base64_that_is_not_standard_with_padding_is_rejected() {
    // Missing padding, URL-safe alphabet, whitespace, non-zero trailing bits.
    for text in [
        "\"qqqqqqo\"",
        "\"qqqqqq-=\"",
        "\"qqqq qqo=\"",
        "\"qqqqqqp=\"",
        "\"!!!!\"",
    ] {
        assert!(serde_json::from_str::<Ciphertext>(text).is_err(), "{text}");
    }
}

#[test]
fn non_strings_are_rejected() {
    assert!(serde_json::from_str::<Hash>("[1,2]").is_err());
    assert!(serde_json::from_str::<Ciphertext>("5").is_err());
}

#[test]
fn zero_hash_is_detected() {
    assert!(Hash::ZERO.is_zero());
    assert!(!Hash::new([1; 32]).is_zero());
    let mut almost = [0u8; 32];
    almost[31] = 1;
    assert!(!Hash::new(almost).is_zero());
}

#[test]
fn debug_output_is_short() {
    assert_eq!(
        format!("{:?}", Nonce::new([0xab; 24])),
        format!("Nonce({})", "ab".repeat(24))
    );
    assert_eq!(
        format!("{:?}", Ciphertext::new(vec![1; 1000])),
        "Ciphertext(1000 bytes)"
    );
    assert_eq!(
        format!("{:?}", WrappedKey::new(vec![1; 3])),
        "WrappedKey(3 bytes)"
    );
}

#[test]
fn the_url_safe_alphabet_is_rejected() {
    let value = Hash::new(core::array::from_fn(|i| 0xe0 + i as u8));
    let standard = serde_json::to_string(&value).unwrap();
    assert_eq!(standard, "\"4OHi4+Tl5ufo6err7O3u7/Dx8vP09fb3+Pn6+/z9/v8=\"");
    assert_eq!(serde_json::from_str::<Hash>(&standard).unwrap(), value);

    let url_safe = "\"4OHi4-Tl5ufo6err7O3u7_Dx8vP09fb3-Pn6-_z9_v8=\"";
    assert!(serde_json::from_str::<Hash>(url_safe).is_err());
}
