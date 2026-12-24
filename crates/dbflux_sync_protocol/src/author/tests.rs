#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use super::Author;
use crate::{
    Error,
    encoding::Writer,
    test_support::{author, author_bytes, be32, cat, hex_of, positional, wire},
};

#[test]
fn canonical_form_is_the_fields_in_readme_order() {
    let mut writer = Writer::new("").unwrap();
    author().write(&mut writer);
    let expected = cat(vec![be32(0), author_bytes()]);
    assert_eq!(hex_of(&writer.finish()), hex_of(&expected));
}

#[test]
fn identity_seq_is_at_least_one_and_below_2_pow_53() {
    let with = |identity_seq| Author {
        identity_seq,
        ..author()
    };

    for identity_seq in [1, (1 << 53) - 1] {
        assert_eq!(with(identity_seq).validate(), Ok(()), "{identity_seq}");
    }
    assert_eq!(with(0).validate(), Err(Error::IdentitySeqZero));
    assert_eq!(
        with(1 << 53).validate(),
        Err(Error::IntegerOutOfRange {
            field: "identity_seq",
            value: 1 << 53
        })
    );
}

const AUTHOR_JSON: &str = "{\"account_id\":\"1a1a1a1a-1a1a-1a1a-1a1a-1a1a1a1a1a1a\",\"device_id\":\"44444444-4444-4444-4444-444444444444\",\"identity_seq\":5,\"identity_head\":\"mZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZmZk=\"}";

#[test]
fn json_wire_shape_is_pinned() {
    assert_eq!(wire(&author()), AUTHOR_JSON);
    assert_eq!(
        serde_json::from_str::<Author>(AUTHOR_JSON).unwrap(),
        author()
    );
}

#[test]
fn json_rejects_unknown_missing_and_positional_fields() {
    let extra = AUTHOR_JSON.replacen('{', "{\"x\":1,", 1);
    assert!(serde_json::from_str::<Author>(&extra).is_err());

    let missing = AUTHOR_JSON.replacen("\"identity_seq\":5,", "", 1);
    assert_ne!(missing, AUTHOR_JSON);
    assert!(serde_json::from_str::<Author>(&missing).is_err());

    let value = author();
    let array = positional(vec![
        wire(&value.account_id),
        wire(&value.device_id),
        value.identity_seq.to_string(),
        wire(&value.identity_head),
    ]);
    assert!(serde_json::from_str::<Author>(&array).is_err());
}
