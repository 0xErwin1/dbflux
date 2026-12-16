use dbflux_core::{
    ConnectionOrigin, ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, DriverCapabilities,
};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, error_code};

use crate::test_support::replies::error;
use crate::test_support::{FakeMachine, driver, metadata};

fn remote_profile() -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "shop-eu",
        DbConfig::External {
            kind: DbKind::Postgres,
            values: Default::default(),
        },
    );
    profile.runtime.origin = Some(ConnectionOrigin {
        machine_id: "m1".to_string(),
        machine_name: "vps-agents".to_string(),
        profile_id: "remote-1".to_string(),
    });
    profile
}

#[test]
fn the_metadata_keeps_what_the_link_serves_and_drops_what_it_cannot() {
    let machine = FakeMachine::new(|_| panic!("no request"));
    let (driver, _) = driver(&machine);

    let capabilities = driver.metadata().capabilities;

    assert!(capabilities.contains(DriverCapabilities::REQUEST_ROW_LIMIT));
    assert!(capabilities.contains(DriverCapabilities::SCHEMAS));
    assert!(!capabilities.contains(DriverCapabilities::KV_SCAN));
    assert!(!capabilities.contains(DriverCapabilities::ROOT_SECTIONS));
    assert!(!capabilities.contains(DriverCapabilities::QUERY_TIMEOUT));
    assert_eq!(driver.metadata().display_name, metadata().display_name);
}

#[test]
fn connecting_opens_the_remote_profile_and_registers_the_session() {
    let machine = FakeMachine::new(|op| match op {
        OperatorOp::OpenSession { profile_id } if profile_id == "remote-1" => {
            Ok(OperatorReply::SessionOpened {
                session_id: "s-9".to_string(),
            })
        }
        other => panic!("unexpected {other:?}"),
    });
    let (driver, sessions) = driver(&machine);
    let profile = remote_profile();

    let connection = driver.connect_with_secrets(&profile, None, None);

    assert!(connection.is_ok());
    assert!(sessions.get(profile.id).is_some());
}

#[test]
fn a_profile_without_an_origin_is_not_opened() {
    let machine = FakeMachine::new(|_| panic!("no request"));
    let (driver, _) = driver(&machine);
    let profile = ConnectionProfile::new("local", DbConfig::default_postgres());

    let failure = driver
        .connect_with_secrets(&profile, None, None)
        .err()
        .unwrap();

    assert!(matches!(failure, DbError::InvalidProfile(_)));
}

#[test]
fn a_locked_store_and_a_vanished_profile_say_what_to_do() {
    for (code, expected) in [
        (error_code::SECRETS_LOCKED, "is locked"),
        (error_code::UNKNOWN_PROFILE, "no longer has this profile"),
    ] {
        let machine = FakeMachine::new(move |_| Ok(error(code, "x")));
        let (driver, _) = driver(&machine);

        let failure = driver
            .connect_with_secrets(&remote_profile(), None, None)
            .err()
            .unwrap();

        assert!(
            format!("{failure:?}").contains(expected),
            "{code}: {failure:?}"
        );
    }
}

#[test]
fn a_non_relational_profile_is_refused_with_a_message_that_names_it() {
    let machine = FakeMachine::new(|_| panic!("no request"));
    let mut local = metadata();
    local.category = dbflux_core::DatabaseCategory::Document;
    local.display_name = "MongoDB".to_string();
    let sessions = crate::Sessions::new();
    let driver = crate::RemoteDriver::new(
        machine.clone(),
        "vps-agents".to_string(),
        DbKind::MongoDB,
        &local,
        sessions,
    );

    let failure = driver
        .connect_with_secrets(&remote_profile(), None, None)
        .err()
        .unwrap();

    assert!(
        failure.to_string().contains("only relational connections"),
        "{failure}"
    );
    assert!(machine.seen().is_empty());
}
