#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use uuid::Uuid;

use super::{Writer, labels};
use crate::{
    Error,
    test_support::{be32, be64, bei64, cat, hex_of, string},
};

#[test]
fn label_constants_match_the_readme_table() {
    assert_eq!(
        labels::RECOVERY_REPLACE_SIG,
        "dbflux-sync/v1/recovery-replace-sig"
    );
    assert_eq!(labels::CHECK_DEVICE, "dbflux-sync/v1/check-device");
    assert_eq!(labels::CHECK_ACCOUNT, "dbflux-sync/v1/check-account");
    assert_eq!(labels::RECORD_AAD, "dbflux-sync/v1/record-aad");
    assert_eq!(labels::RECORD_SIG, "dbflux-sync/v1/record-sig");
    assert_eq!(labels::RECORD_HASH, "dbflux-sync/v1/record-hash");
    assert_eq!(labels::RECORD_ID, "dbflux-sync/v1/record-id");
    assert_eq!(labels::COMMIT_SIG, "dbflux-sync/v1/commit-sig");
    assert_eq!(labels::COMMIT_HASH, "dbflux-sync/v1/commit-hash");
    assert_eq!(labels::IDENTITY_SIG, "dbflux-sync/v1/identity-sig");
    assert_eq!(labels::IDENTITY_HASH, "dbflux-sync/v1/identity-hash");
    assert_eq!(
        labels::RECOVERY_ACCEPT_SIG,
        "dbflux-sync/v1/recovery-accept-sig"
    );
    assert_eq!(labels::SPACE_SIG, "dbflux-sync/v1/space-sig");
    assert_eq!(labels::SPACE_HASH, "dbflux-sync/v1/space-hash");
    assert_eq!(labels::KEY_WRAP_INFO, "dbflux-sync/v1/key-wrap-info");
    assert_eq!(labels::KEY_WRAP_SIG, "dbflux-sync/v1/key-wrap-sig");
    assert_eq!(labels::LOGIN_SIG, "dbflux-sync/v1/login-sig");
    assert_eq!(labels::ENROLL_ID, "dbflux-sync/v1/enroll-id");
    assert_eq!(labels::ENROLL_REQUEST, "dbflux-sync/v1/enroll-request");
    assert_eq!(labels::ENROLL_REPLY, "dbflux-sync/v1/enroll-reply");
    assert_eq!(labels::RECOVERY_SIGN, "dbflux-sync/v1/recovery-sign");
    assert_eq!(labels::RECOVERY_KEM, "dbflux-sync/v1/recovery-kem");
    assert_eq!(labels::RECORD_KEY, "dbflux-sync/v1/record-key");
    assert_eq!(labels::RECORD_IDS_KEY, "dbflux-sync/v1/record-ids-key");
}

#[test]
fn a_new_writer_holds_exactly_the_label_as_a_string() {
    let writer = Writer::new("ab").unwrap();
    assert_eq!(hex_of(&writer.finish()), "000000026162");
}

#[test]
fn every_label_starts_with_its_length_and_text() {
    let all = [
        labels::RECORD_AAD,
        labels::RECORD_SIG,
        labels::RECORD_HASH,
        labels::RECORD_ID,
        labels::COMMIT_SIG,
        labels::COMMIT_HASH,
        labels::IDENTITY_SIG,
        labels::IDENTITY_HASH,
        labels::RECOVERY_ACCEPT_SIG,
        labels::SPACE_SIG,
        labels::SPACE_HASH,
        labels::KEY_WRAP_INFO,
        labels::KEY_WRAP_SIG,
        labels::LOGIN_SIG,
        labels::ENROLL_ID,
        labels::ENROLL_REQUEST,
        labels::ENROLL_REPLY,
    ];

    for label in all {
        assert_eq!(
            Writer::new(label).unwrap().finish(),
            string(label),
            "{label}"
        );
    }
}

#[test]
fn labels_are_distinct_and_none_encodes_as_a_prefix_of_another() {
    let all = [
        labels::RECORD_AAD,
        labels::RECORD_SIG,
        labels::RECORD_HASH,
        labels::RECORD_ID,
        labels::COMMIT_SIG,
        labels::COMMIT_HASH,
        labels::IDENTITY_SIG,
        labels::IDENTITY_HASH,
        labels::RECOVERY_ACCEPT_SIG,
        labels::SPACE_SIG,
        labels::SPACE_HASH,
        labels::KEY_WRAP_INFO,
        labels::KEY_WRAP_SIG,
        labels::LOGIN_SIG,
        labels::ENROLL_ID,
        labels::ENROLL_REQUEST,
        labels::ENROLL_REPLY,
    ];

    for (i, a) in all.iter().enumerate() {
        for b in &all[i + 1..] {
            assert!(!string(a).starts_with(&string(b)), "{a} vs {b}");
            assert!(!string(b).starts_with(&string(a)), "{a} vs {b}");
        }
    }
}

#[test]
fn integers_are_big_endian_fixed_width() {
    let mut writer = Writer::new("").unwrap();
    writer.u8(0xab);
    writer.u32(0x0102_0304);
    writer.u64(0x0102_0304_0506_0708);
    writer.i64(-2);
    writer.i64(0x0102_0304_0506_0708);

    let expected = cat(vec![
        be32(0),
        vec![0xab],
        vec![1, 2, 3, 4],
        be64(0x0102_0304_0506_0708),
        vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe],
        bei64(0x0102_0304_0506_0708),
    ]);
    assert_eq!(hex_of(&writer.finish()), hex_of(&expected));
}

#[test]
fn bool_is_one_byte_zero_or_one() {
    let mut writer = Writer::new("").unwrap();
    writer.bool(false);
    writer.bool(true);
    assert_eq!(hex_of(&writer.finish()), "000000000001");
}

#[test]
fn uuid_is_sixteen_bytes_in_rfc_4122_order() {
    let parsed = Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
    let mut writer = Writer::new("").unwrap();
    writer.uuid(&parsed);
    assert_eq!(
        hex_of(&writer.finish()),
        "0000000000112233445566778899aabbccddeeff"
    );
}

#[test]
fn fixed_has_no_length_prefix() {
    let mut writer = Writer::new("").unwrap();
    writer.fixed(&[1, 2, 3]);
    assert_eq!(hex_of(&writer.finish()), "00000000010203");
}

#[test]
fn bytes_and_string_have_a_u32_length_prefix() {
    let mut writer = Writer::new("").unwrap();
    writer.bytes(&[9, 8]).unwrap();
    writer.string("é").unwrap();
    // "é" is two UTF-8 bytes: the length counts bytes, not characters.
    assert_eq!(hex_of(&writer.finish()), "0000000000000002090800000002c3a9");
}

#[test]
fn list_count_and_tag_are_u32_and_u8() {
    let mut writer = Writer::new("").unwrap();
    writer.list_count(3).unwrap();
    writer.tag(2);
    assert_eq!(hex_of(&writer.finish()), "000000000000000302");
}

#[test]
fn a_length_that_does_not_fit_u32_is_an_error() {
    let too_long = usize::try_from(u64::from(u32::MAX) + 1).unwrap();
    let mut writer = Writer::new("").unwrap();
    assert_eq!(
        writer.list_count(too_long),
        Err(Error::LengthOverflow { len: too_long })
    );
    // The failed write leaves the buffer untouched.
    assert_eq!(writer.finish(), be32(0));
}

#[test]
fn the_largest_u32_count_is_accepted() {
    let mut writer = Writer::new("").unwrap();
    writer
        .list_count(usize::try_from(u32::MAX).unwrap())
        .unwrap();
    assert_eq!(hex_of(&writer.finish()), "00000000ffffffff");
}
