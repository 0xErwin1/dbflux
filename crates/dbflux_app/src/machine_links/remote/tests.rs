use dbflux_core::{ConnectionEnvironment, DbKind};
use dbflux_ipc::daemon_socket::ProfileSummary;

use super::{RemoteProfileEntry, RemoteProfiles};

fn summary(id: &str, name: &str) -> ProfileSummary {
    ProfileSummary {
        id: id.to_string(),
        name: name.to_string(),
        driver: "postgres".to_string(),
        environment: Some("production".to_string()),
        read_only: true,
        secret_source: "store".to_string(),
        driver_metadata: None,
    }
}

#[test]
fn the_profile_carries_the_origin_and_the_flags_the_machine_reported() {
    let entry = RemoteProfileEntry::new("m1", "vps-agents", summary("p1", "shop-eu"));

    let profile = entry.profile(DbKind::Postgres);

    assert_eq!(profile.id, entry.local_id);
    assert_eq!(profile.name, "shop-eu");
    assert_eq!(profile.driver_id().as_str(), "postgres");
    assert!(profile.read_only_flag);
    assert_eq!(profile.environment, Some(ConnectionEnvironment::Production));
    let origin = profile.runtime.origin.unwrap();
    assert_eq!(
        (origin.machine_name.as_str(), origin.profile_id.as_str()),
        ("vps-agents", "p1")
    );
    assert!(!profile.save_password);
}

#[test]
fn an_environment_this_desktop_does_not_know_is_left_off() {
    let mut unknown = summary("p1", "shop-eu");
    unknown.environment = Some("qa-lab".to_string());

    let profile = RemoteProfileEntry::new("m1", "vps", unknown).profile(DbKind::Postgres);

    assert_eq!(profile.environment, None);
}

#[test]
fn the_same_remote_id_on_two_machines_gets_two_local_ids() {
    let first = RemoteProfileEntry::new("m1", "a", summary("p1", "x"));
    let second = RemoteProfileEntry::new("m2", "b", summary("p1", "x"));

    assert_ne!(first.local_id, second.local_id);
}

#[test]
fn replacing_a_listing_reports_the_profiles_that_went_away() {
    let mut profiles = RemoteProfiles::default();
    profiles.replace("m1", "vps", vec![summary("p1", "a"), summary("p2", "b")]);
    let gone = RemoteProfileEntry::new("m1", "vps", summary("p2", "b")).local_id;

    let removed = profiles.replace("m1", "vps", vec![summary("p1", "a")]);

    assert_eq!(removed, vec![gone]);
    assert_eq!(profiles.for_machine("m1").len(), 1);
    assert!(profiles.get(gone).is_none());
}

#[test]
fn clearing_a_machine_forgets_its_profiles_and_no_other() {
    let mut profiles = RemoteProfiles::default();
    profiles.replace("m1", "vps", vec![summary("p1", "a")]);
    profiles.replace("m2", "vps2", vec![summary("p1", "a")]);

    assert_eq!(profiles.clear("m1").len(), 1);

    assert!(profiles.for_machine("m1").is_empty());
    assert_eq!(profiles.for_machine("m2").len(), 1);
}
