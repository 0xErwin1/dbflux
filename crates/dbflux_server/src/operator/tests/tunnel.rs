//! The driver tunnel through the wire protocol: what a request of the driver
//! protocol meets on its way to the session's connection.

use serde_json::json;

use super::harness::{FakeDatabase, Harness};

#[tokio::test]
async fn a_profile_listing_carries_the_metadata_of_its_driver_and_no_secret() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;

    let answer = peer.call(json!({"op": "list_profiles"})).await;

    assert_eq!(answer["type"], "profiles", "{answer}");
    let profile = &answer["profiles"][0];
    let metadata = &profile["driver_metadata"];
    assert_eq!(metadata["id"], "postgres", "{answer}");
    assert_eq!(metadata["category"], "Relational", "{answer}");
    assert_eq!(metadata["query_language"], "Sql", "{answer}");
    assert!(metadata["capabilities"].is_string() || metadata["capabilities"].is_number());
    let frame = answer.to_string();
    assert!(!frame.contains("db.internal"), "no profile detail: {frame}");
    assert!(!frame.contains("\"app\""), "no profile detail: {frame}");
}
