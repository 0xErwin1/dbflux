use super::derive_key;

// RFC 5869, test case 3: SHA-256, 22 bytes of 0x0b, empty salt and info. The
// first 32 bytes of its OKM.
#[test]
fn matches_rfc_5869_with_empty_salt() {
    let key = derive_key(&[0x0b; 22], b"").unwrap();

    assert_eq!(
        hex::encode(key.expose()),
        "8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d"
    );
}
