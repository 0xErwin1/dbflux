use std::time::Duration;

use dbflux_driver_remote::TransportError;
use dbflux_ipc::daemon_socket::OperatorCapability;
use dbflux_machine_link::{ClientError, LinkError};

use super::transport_error;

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
