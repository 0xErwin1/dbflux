use std::time::Duration;

use dbflux_driver_remote::TransportError;
use dbflux_ipc::daemon_socket::{OperatorCapability, OperatorOp, OperatorReply};
use dbflux_machine_link::{ClientError, LinkError};

use super::{settle, transport_error};

#[test]
fn a_link_that_is_not_connected_says_so() {
    assert!(matches!(
        transport_error(LinkError::NotConnected),
        TransportError::NotConnected(_)
    ));
}

#[test]
fn a_connection_that_ended_is_not_connected_and_keeps_its_reason() {
    let error = transport_error(LinkError::Client(ClientError::Closed("eof".to_string())));

    assert_eq!(error, TransportError::NotConnected("eof".to_string()));
}

#[test]
fn a_missing_capability_and_a_slow_answer_are_told_apart() {
    assert!(matches!(
        transport_error(LinkError::Client(ClientError::CapabilityUnavailable {
            capability: OperatorCapability::ResultPaging
        })),
        TransportError::CapabilityUnavailable(_)
    ));
    assert!(matches!(
        transport_error(LinkError::Client(ClientError::RequestTimeout {
            after: Duration::from_secs(300)
        })),
        TransportError::Timeout(text) if text.contains("300")
    ));
}

fn profiles() -> OperatorReply {
    OperatorReply::Profiles {
        profiles: Vec::new(),
    }
}

#[test]
fn a_notice_the_link_returned_reaches_the_connection_with_its_reply() {
    let answered: Result<_, tokio::task::JoinError> = Ok(Ok((
        profiles(),
        Some("the audit row was not written".to_string()),
    )));

    let (reply, notice) = settle(answered).expect("answered");

    assert!(matches!(reply, OperatorReply::Profiles { .. }));
    assert_eq!(notice.as_deref(), Some("the audit row was not written"));
}

#[test]
fn a_reply_without_a_notice_has_none() {
    let answered: Result<_, tokio::task::JoinError> = Ok(Ok((profiles(), None::<String>)));

    let (_, notice) = settle(answered).expect("answered");

    assert_eq!(notice, None);
}

#[test]
fn a_link_that_failed_is_a_transport_failure_whatever_the_reply_type() {
    let answered: Result<Result<(OperatorReply, Option<String>), _>, tokio::task::JoinError> =
        Ok(Err(LinkError::NotConnected));

    assert!(matches!(
        settle(answered),
        Err(TransportError::NotConnected(_))
    ));
}

#[test]
fn a_machine_with_no_link_is_not_connected_for_a_noticed_request_too() {
    use std::sync::Arc;

    use dbflux_driver_remote::RemoteTransport as _;

    let directory = tempfile::tempdir().expect("temp dir");
    let runtime =
        dbflux_storage::bootstrap::StorageRuntime::for_path(directory.path().join("dbflux.db"))
            .expect("runtime");
    let host = Arc::new(
        crate::machine_links::MachinesHost::production(
            runtime.dbflux_db_path(),
            Arc::new(crate::machine_links::tests::MemoryKeyring::default()),
        )
        .expect("host"),
    );
    let transport = super::MachineTransport::new(host, "nobody");

    assert!(matches!(
        transport.request_noticed(OperatorOp::ListProfiles),
        Err(TransportError::NotConnected(_))
    ));
    assert!(matches!(
        transport.request(OperatorOp::ListProfiles),
        Err(TransportError::NotConnected(_))
    ));
}
