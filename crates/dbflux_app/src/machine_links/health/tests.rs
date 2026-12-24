use std::time::Duration;

use dbflux_machine_link::{LinkState, PinProblem, UnreachableReason};

use super::MachineHealth;

fn unreachable_state() -> LinkState {
    LinkState::Unreachable {
        reason: UnreachableReason::ConnectionLost("gone".to_string()),
        attempt: 1,
        retry_in: Duration::from_secs(5),
    }
}

#[test]
fn a_machine_with_no_problem_is_normal() {
    assert_eq!(MachineHealth::from_link(None), MachineHealth::Normal);
    assert_eq!(
        MachineHealth::from_link(Some(&LinkState::Connecting { attempt: 1 })),
        MachineHealth::Normal
    );
    assert_eq!(
        MachineHealth::from_link(Some(&LinkState::Connected {
            server_version: "0.13".to_string(),
            capabilities: Vec::new(),
            server_id: None,
            egress_mode: None,
        })),
        MachineHealth::Normal
    );
}

#[test]
fn a_failed_or_stopped_link_is_unreachable() {
    assert_eq!(
        MachineHealth::from_link(Some(&unreachable_state())),
        MachineHealth::Unreachable
    );
    assert_eq!(
        MachineHealth::from_link(Some(&LinkState::Stopped)),
        MachineHealth::Unreachable
    );
}

#[test]
fn a_locked_keyring_is_locked_and_any_other_pin_problem_is_unreachable() {
    assert_eq!(
        MachineHealth::from_link(Some(&LinkState::PinMismatch(
            PinProblem::KeyringUnavailable
        ))),
        MachineHealth::KeyringLocked
    );
    assert_eq!(
        MachineHealth::from_link(Some(&LinkState::PinMismatch(PinProblem::HostKeyRejected))),
        MachineHealth::Unreachable
    );
}
