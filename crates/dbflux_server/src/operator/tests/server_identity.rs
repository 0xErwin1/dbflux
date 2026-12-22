//! The server id in the hello: created once, kept across restarts.

use dbflux_storage::repositories::server_identity::ServerIdentityRepository;

use super::harness::{FakeDatabase, Harness, ProfileSetup};

async fn with_profile_store() -> Harness {
    Harness::start_with(
        FakeDatabase::new(),
        ProfileSetup {
            with_profile_store: true,
            ..ProfileSetup::default()
        },
    )
    .await
}

#[tokio::test]
async fn the_hello_carries_the_id_stored_in_the_daemons_database() {
    let harness = with_profile_store().await;
    let peer = harness.full_peer().await;

    let path = harness
        .server
        .state
        .profile_store_path
        .clone()
        .expect("a profile store");
    let stored = ServerIdentityRepository::open_at(&path)
        .expect("open")
        .get()
        .expect("read")
        .expect("created when the server started");
    assert_eq!(
        peer.hello["server_id"],
        stored.to_string(),
        "{}",
        peer.hello
    );
    assert_eq!(stored.get_version(), Some(uuid::Version::Random));
}

#[tokio::test]
async fn every_connection_is_told_the_same_id() {
    let harness = with_profile_store().await;
    let first = harness.full_peer().await;
    let second = harness.full_peer().await;

    assert_eq!(first.hello["server_id"], second.hello["server_id"]);
    assert!(first.hello["server_id"].is_string());
}

#[tokio::test]
async fn a_daemon_restarted_on_the_same_database_keeps_its_id() {
    let harness = with_profile_store().await;
    let path = harness
        .server
        .state
        .profile_store_path
        .clone()
        .expect("a profile store");
    let before = harness.server.server_id().expect("an id");

    assert_eq!(
        crate::operator::server_identity::load(Some(&path)),
        Some(before)
    );
    assert_eq!(harness.server.server_id(), Some(before));
}

#[tokio::test]
async fn a_daemon_without_a_database_omits_the_id_instead_of_inventing_one() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let peer = harness.full_peer().await;

    assert!(peer.hello.get("server_id").is_none(), "{}", peer.hello);
}
