use std::time::Duration;

use dbflux_components::icons::AppIcon;
use dbflux_machine_link::{
    EnrollmentState, LinkState, MachineRecord, NewMachine, PinProblem, UnreachableReason,
};

use super::{Destination, DestinationAction};
use crate::machines::model::{EgressKind, MachineRow, RowTone, StoreFacet, StoreKind};

fn record(enrollment: EnrollmentState) -> MachineRecord {
    let machine = NewMachine {
        display_name: "vps-agents".to_string(),
        host: "203.0.113.42".to_string(),
        port: 22,
        user: "dbflux-operator".to_string(),
        identity_file: None,
        remote_socket_path: "/run/dbflux/operator.sock".to_string(),
    };
    let fingerprint = (enrollment == EnrollmentState::Pinned)
        .then(|| "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string());
    MachineRecord::restore("machine-1".to_string(), machine, fingerprint, enrollment)
        .expect("a valid record")
}

fn row(link: Option<LinkState>) -> MachineRow {
    MachineRow::new(&record(EnrollmentState::Pinned), link)
}

fn connected() -> MachineRow {
    row(Some(LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    }))
}

fn store(state: StoreKind) -> StoreFacet {
    StoreFacet {
        state,
        restarted_ms_ago: 7_200_000,
        unavailable_profiles: 3,
    }
}

#[test]
fn a_connected_machine_with_an_open_or_unreported_store_is_ready() {
    for facet in [None, Some(store(StoreKind::Unlocked))] {
        let destination = Destination::from_row(&connected().with_store(facet));

        assert!(destination.ready);
        assert!(destination.selectable);
        assert_eq!(destination.badge, "v1.0.0");
        assert_eq!(destination.reason, None);
        assert_eq!(destination.action, None);
        assert_eq!(destination.address, "203.0.113.42");
    }
}

#[test]
fn a_locked_store_can_be_picked_but_is_not_ready_and_offers_unlock() {
    let destination =
        Destination::from_row(&connected().with_store(Some(store(StoreKind::Locked))));

    assert!(destination.selectable);
    assert!(!destination.ready);
    assert_eq!(
        destination.badge,
        dbflux_i18n::t!("machines.copy.state.secrets_locked")
    );
    assert_eq!(
        destination.reason.as_deref(),
        Some(dbflux_i18n::t!("machines.copy.reason.secrets_locked").as_str())
    );
    assert_eq!(destination.action, Some(DestinationAction::Unlock));
    assert_eq!(destination.tone, RowTone::Warning);
}

#[test]
fn a_machine_with_no_store_cannot_be_picked_and_says_how_to_make_one() {
    let destination =
        Destination::from_row(&connected().with_store(Some(store(StoreKind::NotInitialized))));

    assert!(!destination.selectable);
    assert_eq!(
        destination.badge,
        dbflux_i18n::t!("machines.copy.state.no_store")
    );
    assert_eq!(
        destination.reason.as_deref(),
        Some(dbflux_i18n::t!("machines.copy.reason.no_store").as_str())
    );
    assert_eq!(destination.action, None);
}

#[test]
fn a_server_without_copy_profile_cannot_be_picked() {
    let destination = Destination::from_row(&connected().with_copy_support(false));

    assert!(!destination.selectable);
    assert_eq!(
        destination.badge,
        dbflux_i18n::t!("machines.copy.state.cannot_receive")
    );
    assert_eq!(
        destination.reason.as_deref(),
        Some(dbflux_i18n::t!("machines.copy.reason.cannot_receive").as_str())
    );
}

#[test]
fn a_connecting_machine_shows_its_attempt() {
    let destination = Destination::from_row(&row(Some(LinkState::Connecting { attempt: 2 })));

    assert!(!destination.selectable);
    assert_eq!(destination.tone, RowTone::Busy);
    assert_eq!(
        destination.reason.as_deref(),
        Some(dbflux_i18n::t!("machines.copy.reason.dialing", attempt = 2).as_str())
    );
}

#[test]
fn an_unreachable_machine_carries_the_links_message_attempt_and_retry() {
    let destination = Destination::from_row(
        &row(Some(LinkState::Unreachable {
            reason: UnreachableReason::Handshake("timed out".to_string()),
            attempt: 3,
            retry_in: Duration::from_secs(5),
        }))
        .with_retry_remaining(Duration::from_secs(5)),
    );

    assert!(!destination.selectable);
    assert_eq!(destination.tone, RowTone::Danger);
    assert_eq!(
        destination.reason.as_deref(),
        Some(
            dbflux_i18n::t!(
                "machines.copy.reason.retry",
                detail = "timed out",
                attempt = 3,
                seconds = 5
            )
            .as_str()
        )
    );
    assert_eq!(destination.action, None);
}

#[test]
fn a_changed_host_key_is_red_with_the_cores_words_and_no_action() {
    let destination = Destination::from_row(&row(Some(LinkState::PinMismatch(
        PinProblem::HostKeyRejected,
    ))));

    assert_eq!(destination.tone, RowTone::Danger);
    assert_eq!(
        destination.badge,
        dbflux_i18n::t!("machines.state.host_key_changed")
    );
    assert_eq!(
        destination.reason.as_deref(),
        Some(PinProblem::HostKeyRejected.to_string().as_str())
    );
    assert!(!destination.selectable);
    assert_eq!(destination.action, None);
}

#[test]
fn a_locked_keyring_offers_check_again() {
    let destination = Destination::from_row(&row(Some(LinkState::PinMismatch(
        PinProblem::KeyringUnavailable,
    ))));

    assert_eq!(destination.tone, RowTone::Warning);
    assert_eq!(destination.action, Some(DestinationAction::CheckAgain));
    assert_eq!(destination.icon, Some(AppIcon::Lock));
}

#[test]
fn a_machine_that_is_not_enrolled_offers_enrollment() {
    let destination =
        Destination::from_row(&MachineRow::new(&record(EnrollmentState::Unenrolled), None));

    assert!(!destination.selectable);
    assert_eq!(destination.action, Some(DestinationAction::Enroll));
    assert_eq!(
        destination.reason.as_deref(),
        Some(dbflux_i18n::t!("machines.hint.not_enrolled").as_str())
    );
}

#[test]
fn a_machine_whose_link_closed_offers_connect() {
    let destination = Destination::from_row(&row(None));

    assert!(!destination.selectable);
    assert_eq!(destination.action, Some(DestinationAction::Connect));
    assert_eq!(
        destination.reason.as_deref(),
        Some(dbflux_i18n::t!("machines.hint.disconnected").as_str())
    );
}

#[test]
fn each_destination_action_maps_to_its_machine_action() {
    use crate::machines::model::MachineAction;

    assert_eq!(
        DestinationAction::Unlock.machine_action(),
        MachineAction::Unlock
    );
    assert_eq!(
        DestinationAction::CheckAgain.machine_action(),
        MachineAction::CheckAgain
    );
    assert_eq!(
        DestinationAction::Enroll.machine_action(),
        MachineAction::Enroll
    );
    assert_eq!(
        DestinationAction::Connect.machine_action(),
        MachineAction::Connect
    );
}

#[test]
fn a_destination_carries_the_mode_its_machine_reports() {
    for mode in [None, Some(dbflux_core::DaemonEgressMode::Relaxed)] {
        let destination = Destination::from_row(&row(Some(LinkState::Connected {
            server_version: "1.0.0".to_string(),
            capabilities: Vec::new(),
            server_id: None,
            egress_mode: mode,
        })));

        assert_eq!(destination.egress_mode, mode.map(EgressKind::from));
    }
}
