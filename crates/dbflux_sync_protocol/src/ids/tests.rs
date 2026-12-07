#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use uuid::Uuid;

use super::collections;
use crate::{AccountId, CollectionName, DeviceId, Error, KeyId, RecordId};

#[test]
fn ids_serialize_as_lowercase_hyphenated_strings() {
    let uuid = Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
    let expected = "\"00112233-4455-6677-8899-aabbccddeeff\"";

    assert_eq!(
        serde_json::to_string(&AccountId::new(uuid)).unwrap(),
        expected
    );
    assert_eq!(
        serde_json::to_string(&DeviceId::new(uuid)).unwrap(),
        expected
    );
    assert_eq!(
        serde_json::to_string(&RecordId::new(uuid)).unwrap(),
        expected
    );
    assert_eq!(serde_json::to_string(&KeyId::new(uuid)).unwrap(), expected);
    assert_eq!(
        serde_json::from_str::<KeyId>(expected).unwrap().as_uuid(),
        &uuid
    );
}

#[test]
fn ids_reject_every_other_uuid_spelling() {
    for text in [
        "\"00112233-4455-6677-8899-AABBCCDDEEFF\"",
        "\"00112233445566778899aabbccddeeff\"",
        "\"{00112233-4455-6677-8899-aabbccddeeff}\"",
        "\"urn:uuid:00112233-4455-6677-8899-aabbccddeeff\"",
        "\"not-a-uuid\"",
        "\"\"",
        "5",
    ] {
        assert!(serde_json::from_str::<AccountId>(text).is_err(), "{text}");
    }
}

#[test]
fn valid_collection_names_are_accepted() {
    for name in [
        "a",
        "connection_profile",
        "a0_",
        &format!("a{}", "z".repeat(63)),
    ] {
        assert!(CollectionName::new(name).is_ok(), "{name}");
    }
}

#[test]
fn invalid_collection_names_are_rejected_with_the_name() {
    let too_long = format!("a{}", "z".repeat(64));

    for name in [
        "",
        "A",
        "1a",
        "_a",
        "a-b",
        "a b",
        "aB",
        "é",
        "a.",
        too_long.as_str(),
    ] {
        assert_eq!(
            CollectionName::new(name),
            Err(Error::InvalidCollectionName {
                name: name.to_owned()
            }),
            "{name}"
        );
    }
}

#[test]
fn collection_name_is_validated_on_deserialize() {
    let name: CollectionName = serde_json::from_str("\"snippet\"").unwrap();
    assert_eq!(name.as_str(), "snippet");
    assert_eq!(serde_json::to_string(&name).unwrap(), "\"snippet\"");

    for text in ["\"Snippet\"", "\"\"", "\"9\"", "3"] {
        assert!(
            serde_json::from_str::<CollectionName>(text).is_err(),
            "{text}"
        );
    }
}

#[test]
fn every_listed_collection_name_is_valid_and_the_list_is_the_readme_list() {
    assert_eq!(collections::ALL.len(), 17);

    for name in collections::ALL {
        assert!(CollectionName::new(name).is_ok(), "{name}");
    }

    let unique: std::collections::HashSet<_> = collections::ALL.iter().collect();
    assert_eq!(unique.len(), 17);
    assert_eq!(collections::CONNECTION_PROFILE, "connection_profile");
    assert_eq!(collections::DEVICE_INFO, "device_info");
}
