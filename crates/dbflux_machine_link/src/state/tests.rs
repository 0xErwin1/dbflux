use super::*;

#[test]
fn only_a_connected_state_is_connected() {
    let connected = LinkState::Connected {
        server_version: "1.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    };

    assert!(connected.is_connected());
    assert!(!LinkState::Connecting { attempt: 0 }.is_connected());
    assert!(!LinkState::PinMismatch(PinProblem::KeyringMismatch).is_connected());
    assert!(!LinkState::Stopped.is_connected());
}

#[test]
fn an_unreachable_reason_names_what_failed() {
    let reason = UnreachableReason::Ssh {
        exit_code: Some(255),
        detail: "Permission denied (publickey).".to_string(),
    };

    assert_eq!(
        reason.to_string(),
        "ssh exited with status 255: Permission denied (publickey)."
    );
}
