#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use crate::{Error, Suite};

#[test]
fn v1_is_id_one() {
    assert_eq!(Suite::V1.id(), 1);
    assert_eq!(Suite::try_from(1), Ok(Suite::V1));
}

#[test]
fn unknown_suite_ids_are_rejected() {
    assert_eq!(Suite::try_from(0), Err(Error::UnknownSuite(0)));
    assert_eq!(Suite::try_from(2), Err(Error::UnknownSuite(2)));
    assert_eq!(Suite::try_from(255), Err(Error::UnknownSuite(255)));
}

#[test]
fn suite_is_a_json_number() {
    assert_eq!(serde_json::to_string(&Suite::V1).unwrap(), "1");
    assert_eq!(serde_json::from_str::<Suite>("1").unwrap(), Suite::V1);
}

#[test]
fn json_rejects_unknown_suite_and_non_numbers() {
    for text in ["0", "2", "256", "-1", "\"1\"", "1.5", "null"] {
        assert!(serde_json::from_str::<Suite>(text).is_err(), "{text}");
    }
}
