use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, SchemaLoadingStrategy,
};
use dbflux_ipc::daemon_socket::{OperatorOp, error_code};

use crate::test_support::replies::error;
use crate::test_support::{FakeMachine, driver, metadata, remote_profile};

#[test]
fn the_metadata_keeps_what_the_tunnel_serves_and_drops_what_it_cannot() {
    let machine = FakeMachine::new(|_, _| panic!("no request"));
    let driver = driver(&machine, None);

    let capabilities = driver.metadata().capabilities;

    assert!(capabilities.contains(DriverCapabilities::REQUEST_ROW_LIMIT));
    assert!(capabilities.contains(DriverCapabilities::SCHEMAS));
    assert!(capabilities.contains(DriverCapabilities::KV_SCAN));
    assert!(capabilities.contains(DriverCapabilities::ROOT_SECTIONS));
    assert!(!capabilities.contains(DriverCapabilities::QUERY_TIMEOUT));
    assert!(!capabilities.contains(DriverCapabilities::DASHBOARD_SYNC));
    assert_eq!(driver.metadata().display_name, metadata().display_name);
}

#[test]
fn connecting_opens_the_remote_profile_then_describes_the_session_through_the_tunnel() {
    let machine = FakeMachine::new(|_, _| panic!("no tunnelled request"));
    let driver = driver(&machine, None);

    let connection = driver.connect_with_secrets(&remote_profile(), None, None);

    assert!(connection.is_ok());
    let operations = machine.operations();
    assert!(matches!(
        &operations[0],
        OperatorOp::OpenSession { profile_id } if profile_id == "remote-1"
    ));
    assert_eq!(
        operations
            .iter()
            .filter(|operation| matches!(operation, OperatorOp::DriverRequest { .. }))
            .count(),
        2,
        "the hello and the session's own facts"
    );
}

#[test]
fn a_profile_without_an_origin_is_not_opened() {
    let machine = FakeMachine::new(|_, _| panic!("no request"));
    let driver = driver(&machine, None);
    let profile = ConnectionProfile::new("local", DbConfig::default_postgres());

    let failure = driver
        .connect_with_secrets(&profile, None, None)
        .err()
        .unwrap();

    assert!(matches!(failure, DbError::InvalidProfile(_)));
}

#[test]
fn a_locked_store_and_a_vanished_profile_say_what_to_do() {
    use crate::transport::{RemoteTransport, TransportError};
    use dbflux_ipc::daemon_socket::OperatorReply;

    struct Refusing(&'static str);
    impl RemoteTransport for Refusing {
        fn request(&self, _: OperatorOp) -> Result<OperatorReply, TransportError> {
            Ok(error(self.0, "x"))
        }
    }

    for (code, expected) in [
        (error_code::SECRETS_LOCKED, "is locked"),
        (error_code::UNKNOWN_PROFILE, "no longer has this profile"),
    ] {
        let driver = crate::RemoteDriver::new(
            std::sync::Arc::new(Refusing(code)),
            "vps-agents".to_string(),
            dbflux_core::DbKind::Postgres,
            &metadata(),
            None,
            None,
        );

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
fn every_category_connects_over_the_tunnel() {
    for category in [
        dbflux_core::DatabaseCategory::Document,
        dbflux_core::DatabaseCategory::KeyValue,
        dbflux_core::DatabaseCategory::ObjectStorage,
        dbflux_core::DatabaseCategory::TimeSeries,
        dbflux_core::DatabaseCategory::LogStream,
    ] {
        let mut declared = metadata();
        declared.category = category;
        let machine =
            FakeMachine::describing(declared, SchemaLoadingStrategy::LazyPerDatabase, |_, _| {
                panic!("no tunnelled request")
            });

        let connected = driver(&machine, None).connect_with_secrets(&remote_profile(), None, None);

        assert!(connected.is_ok(), "{category:?}: {:?}", connected.err());
    }
}

#[test]
fn every_request_of_a_test_connection_that_was_not_audited_reaches_the_operator() {
    let machine = FakeMachine::new(|body, _| match body {
        dbflux_ipc::driver_protocol::DriverRequestBody::Ping => {
            crate::test_support::replies::driver_response(
                dbflux_ipc::driver_protocol::DriverResponseBody::Pong,
                None,
            )
        }
        other => panic!("unexpected {other:?}"),
    });
    machine.stop_auditing("the audit row was not written");
    let sink = crate::test_support::FakeSink::new();

    crate::test_support::driver_noticing(&machine, &sink)
        .test_connection(&remote_profile())
        .expect("the database answers");

    let operations = machine.operations();
    assert!(
        operations
            .iter()
            .any(|operation| matches!(operation, OperatorOp::OpenSession { .. }))
    );
    assert!(
        operations
            .iter()
            .any(|operation| matches!(operation, OperatorOp::CloseSession { .. }))
    );
    let told = sink.unaudited();
    assert_eq!(
        told.len(),
        operations.len(),
        "each request the machine did not audit is told once: {told:?}"
    );
    assert!(told.iter().all(|notice| notice.machine == "vps-agents"
        && notice.profile_name == "shop-eu"
        && notice.detail == "the audit row was not written"));
}

#[test]
fn a_test_connection_the_database_and_closes_the_session() {
    let machine = FakeMachine::new(|body, _| match body {
        dbflux_ipc::driver_protocol::DriverRequestBody::Ping => {
            crate::test_support::replies::driver_response(
                dbflux_ipc::driver_protocol::DriverResponseBody::Pong,
                None,
            )
        }
        other => panic!("unexpected {other:?}"),
    });

    driver(&machine, None)
        .test_connection(&remote_profile())
        .expect("the database answers");

    assert!(
        machine
            .operations()
            .iter()
            .any(|operation| matches!(operation, OperatorOp::CloseSession { .. }))
    );
}
