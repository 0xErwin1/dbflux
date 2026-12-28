use std::time::Duration;

use dbflux_machine_link::{
    EnrollmentState, LinkState, MachineRecord, NewMachine, PinProblem, UnreachableReason,
};

use dbflux_components::icons::AppIcon;
use dbflux_core::DaemonEgressMode;

use crate::machines::egress_mode::egress_mode_mark;

use super::{
    EgressKind, MachineAction, MachineRow, RowState, RowTone, StoreFacet, StoreKind, age_unit,
};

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

fn unreachable(reason: UnreachableReason) -> LinkState {
    LinkState::Unreachable {
        reason,
        attempt: 3,
        retry_in: Duration::from_millis(3_200),
    }
}

#[test]
fn an_unenrolled_machine_has_no_link_and_offers_enrollment() {
    let row = MachineRow::new(&record(EnrollmentState::Unenrolled), None);

    assert_eq!(row.state, RowState::NotEnrolled);
    assert_eq!(
        row.inline_actions(),
        [MachineAction::Enroll, MachineAction::Unlink]
    );
    assert_eq!(
        row.menu_actions(),
        [MachineAction::Enroll, MachineAction::Unlink]
    );
    assert_eq!(row.tone(), RowTone::Warning);
}

#[test]
fn a_pinned_machine_without_a_link_is_disconnected() {
    let row = row(None);

    assert_eq!(row.state, RowState::Disconnected);
    assert_eq!(
        row.menu_actions(),
        [MachineAction::Connect, MachineAction::Unlink]
    );
    assert_eq!(
        row.inline_actions(),
        [MachineAction::Connect, MachineAction::Unlink]
    );
}

#[test]
fn a_stopped_link_is_disconnected() {
    assert_eq!(row(Some(LinkState::Stopped)).state, RowState::Disconnected);
}

#[test]
fn a_connecting_link_shows_its_attempt_and_can_be_closed() {
    let row = row(Some(LinkState::Connecting { attempt: 2 }));

    assert_eq!(row.state, RowState::Connecting { attempt: 2 });
    assert_eq!(row.tone(), RowTone::Busy);
    assert_eq!(
        row.menu_actions(),
        [MachineAction::Disconnect, MachineAction::Unlink]
    );
    assert!(row.inline_actions().is_empty());
}

#[test]
fn a_connected_link_shows_the_server_version_and_only_the_menu_acts() {
    let row = row(Some(LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    }));

    assert_eq!(
        row.state,
        RowState::Connected {
            server_version: "1.0.0".to_string()
        }
    );
    assert_eq!(row.tone(), RowTone::Connected);
    assert_eq!(
        row.menu_actions(),
        [MachineAction::Disconnect, MachineAction::Unlink]
    );
    assert!(row.inline_actions().is_empty());
}

#[test]
fn an_unreachable_link_carries_the_links_own_message_and_the_countdown() {
    let reason = UnreachableReason::Spawn("No such file or directory (os error 2)".to_string());
    let row = row(Some(unreachable(reason.clone())));

    assert_eq!(
        row.state,
        RowState::Unreachable {
            detail: reason.to_string(),
            attempt: 3,
            retry_in_seconds: 4,
        }
    );
    assert_eq!(row.detail(), Some(reason.to_string()));
    assert_eq!(row.tone(), RowTone::Danger, "unreachable is red in 06");
    assert_eq!(row.inline_actions(), [MachineAction::Unlink]);
    assert_eq!(
        row.menu_actions(),
        [MachineAction::Connect, MachineAction::Unlink]
    );
}

#[test]
fn a_retry_under_a_second_still_reads_one_second() {
    let state = LinkState::Unreachable {
        reason: UnreachableReason::ConnectionLost("end of stream".to_string()),
        attempt: 1,
        retry_in: Duration::from_millis(1),
    };

    assert!(matches!(
        row(Some(state)).state,
        RowState::Unreachable {
            retry_in_seconds: 1,
            ..
        }
    ));
}

#[test]
fn the_retry_countdown_reads_what_is_left_of_the_backoff() {
    let state = unreachable(UnreachableReason::ConnectionLost(
        "end of stream".to_string(),
    ));

    let counting = row(Some(state)).with_retry_remaining(Duration::from_secs(10));

    assert!(matches!(
        counting.state,
        RowState::Unreachable {
            retry_in_seconds: 10,
            attempt: 3,
            ..
        }
    ));
}

#[test]
fn a_retry_countdown_leaves_a_machine_that_is_not_waiting_alone() {
    let connected = row(Some(LinkState::Stopped));

    assert_eq!(
        connected
            .clone()
            .with_retry_remaining(Duration::from_secs(5)),
        connected
    );
}

#[test]
fn each_pin_problem_has_one_state_one_tone_and_its_actions() {
    let cases = [
        (
            PinProblem::HostKeyRejected,
            RowTone::Danger,
            vec![MachineAction::Details, MachineAction::Unlink],
        ),
        (
            PinProblem::HostKeyTypeUnsupported,
            RowTone::Warning,
            vec![MachineAction::Unlink],
        ),
        (
            PinProblem::KeyringUnavailable,
            RowTone::Warning,
            vec![MachineAction::CheckAgain, MachineAction::Unlink],
        ),
        (
            PinProblem::KeyringMismatch,
            RowTone::Danger,
            vec![MachineAction::Details, MachineAction::Unlink],
        ),
        (
            PinProblem::KeyringEntryMissing,
            RowTone::Danger,
            vec![MachineAction::Details, MachineAction::Unlink],
        ),
        (
            PinProblem::FileInsecure("mode 0644".to_string()),
            RowTone::Danger,
            vec![MachineAction::CheckAgain, MachineAction::Unlink],
        ),
        (
            PinProblem::FileUnreadable("denied".to_string()),
            RowTone::Danger,
            vec![MachineAction::CheckAgain, MachineAction::Unlink],
        ),
        (
            PinProblem::FileMalformed("two lines".to_string()),
            RowTone::Danger,
            vec![MachineAction::CheckAgain, MachineAction::Unlink],
        ),
        (
            PinProblem::RecordDisagrees,
            RowTone::Danger,
            vec![MachineAction::CheckAgain, MachineAction::Unlink],
        ),
    ];

    for (problem, tone, actions) in cases {
        let row = row(Some(LinkState::PinMismatch(problem.clone())));

        assert_eq!(row.tone(), tone, "{problem:?}");
        assert_eq!(row.inline_actions(), actions, "{problem:?}");
        assert_eq!(
            row.detail(),
            Some(problem.to_string()),
            "the detail is the link's own message for {problem:?}"
        );
    }
}

#[test]
fn a_pin_that_is_missing_reads_as_not_enrolled() {
    let row = row(Some(LinkState::PinMismatch(PinProblem::NotEnrolled)));

    assert_eq!(row.state, RowState::NotEnrolled);
    assert_eq!(
        row.menu_actions(),
        [MachineAction::Enroll, MachineAction::Unlink]
    );
}

#[test]
fn the_address_names_user_host_and_port() {
    assert_eq!(row(None).address, "dbflux-operator@203.0.113.42:22");
}

#[test]
fn every_pin_problem_state_has_a_distinct_label_key() {
    let keys: std::collections::HashSet<_> = [
        PinProblem::HostKeyRejected,
        PinProblem::HostKeyTypeUnsupported,
        PinProblem::KeyringUnavailable,
        PinProblem::KeyringMismatch,
        PinProblem::FileInsecure(String::new()),
    ]
    .into_iter()
    .map(|problem| row(Some(LinkState::PinMismatch(problem))).state.label_key())
    .collect();

    assert_eq!(keys.len(), 5);
}

#[test]
fn only_a_row_with_something_to_say_or_do_has_a_block() {
    let connected = row(Some(LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    }));
    let connecting = row(Some(LinkState::Connecting { attempt: 1 }));

    assert!(!connected.has_block());
    assert!(!connecting.has_block(), "the badge already says connecting");
    assert!(row(None).has_block());
    assert_eq!(connected.badge_text(), "v1.0.0");
}

#[test]
fn a_block_without_an_error_keeps_its_actions_and_says_nothing() {
    let not_enrolled = MachineRow::new(&record(EnrollmentState::Unenrolled), None);
    let disconnected = row(Some(LinkState::Stopped));

    for quiet in [not_enrolled, disconnected] {
        assert_eq!(quiet.detail_text(), None, "{:?}", quiet.state);
        assert!(!quiet.inline_actions().is_empty());
        assert!(quiet.has_block());
    }
}

#[test]
fn an_unreachable_machine_says_why_and_when_it_retries() {
    let unreachable = row(Some(LinkState::Unreachable {
        reason: UnreachableReason::Ssh {
            exit_code: Some(255),
            detail: "connection refused".to_string(),
        },
        attempt: 3,
        retry_in: Duration::from_secs(4),
    }));

    assert_eq!(
        unreachable.detail_text(),
        Some(format!(
            "{}\n{}",
            unreachable.detail().expect("the link's message"),
            dbflux_i18n::t!("machines.row.retry_in", seconds = 4)
        ))
    );
}

#[gpui::test]
fn only_a_relaxed_machine_is_marked(cx: &mut gpui::TestAppContext) {
    cx.update(|cx| {
        gpui_component::init(cx);
        assert!(egress_mode_mark("strict".into(), EgressKind::Strict, cx).is_none());
        assert!(egress_mode_mark("relaxed".into(), EgressKind::Relaxed, cx).is_some());
    });
}

#[test]
fn enter_does_the_one_thing_the_state_asks_for() {
    assert_eq!(
        MachineRow::new(&record(EnrollmentState::Unenrolled), None).primary_action(),
        Some(MachineAction::Enroll)
    );
    assert_eq!(row(None).primary_action(), Some(MachineAction::Connect));
    assert_eq!(
        row(Some(LinkState::PinMismatch(PinProblem::HostKeyRejected))).primary_action(),
        Some(MachineAction::Details)
    );
    assert_eq!(
        row(Some(LinkState::PinMismatch(PinProblem::KeyringUnavailable))).primary_action(),
        Some(MachineAction::CheckAgain)
    );
    assert_eq!(
        row(Some(LinkState::Connecting { attempt: 1 })).primary_action(),
        None
    );
}

#[test]
fn every_state_has_the_glyph_and_the_dimming_06_gives_it() {
    let glyph = |link: Option<LinkState>| row(link).state.icon();

    assert_eq!(glyph(Some(LinkState::Stopped)), Some(AppIcon::CircleX));
    assert_eq!(
        glyph(Some(LinkState::Connecting { attempt: 1 })),
        Some(AppIcon::Loader)
    );
    assert_eq!(
        glyph(Some(LinkState::Connected {
            server_version: "1.0.0".to_string(),
            capabilities: Vec::new(),
            server_id: None,
            egress_mode: None,
        })),
        None,
        "a connected machine draws the status diamond"
    );
    assert_eq!(
        glyph(Some(LinkState::PinMismatch(
            PinProblem::HostKeyTypeUnsupported
        ))),
        Some(AppIcon::KeyRound)
    );
    assert_eq!(
        glyph(Some(LinkState::PinMismatch(PinProblem::KeyringUnavailable))),
        Some(AppIcon::Lock)
    );
    assert_eq!(
        glyph(Some(LinkState::PinMismatch(PinProblem::HostKeyRejected))),
        Some(AppIcon::TriangleAlert)
    );
    assert!(row(None).is_dimmed());
    assert!(!row(Some(LinkState::Connecting { attempt: 1 })).is_dimmed());
}

#[test]
fn unlink_is_the_trash_and_the_other_actions_keep_their_own_glyphs() {
    assert_eq!(MachineAction::Unlink.icon(), AppIcon::Trash2);
    assert_eq!(MachineAction::Enroll.icon(), AppIcon::FingerprintPattern);
    assert_eq!(MachineAction::Connect.icon(), AppIcon::Plug);
    assert_eq!(MachineAction::Disconnect.icon(), AppIcon::Plug);
    assert_eq!(MachineAction::Details.icon(), AppIcon::Info);
    assert_eq!(MachineAction::CheckAgain.icon(), AppIcon::RefreshCcw);
}

#[test]
fn the_profiles_of_a_machine_are_offered_only_while_its_link_is_connected() {
    let listed = vec![super::RemoteProfileRow {
        local_id: uuid::Uuid::new_v4(),
        name: "shop-eu".to_string(),
    }];
    let connected = LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    };

    assert_eq!(
        row(Some(connected))
            .with_profiles(listed.clone())
            .visible_profiles(),
        listed
    );
    assert!(
        row(Some(LinkState::Stopped))
            .with_profiles(listed.clone())
            .visible_profiles()
            .is_empty()
    );
    assert!(
        row(None)
            .with_profiles(listed)
            .visible_profiles()
            .is_empty()
    );
}

fn connected_row() -> MachineRow {
    row(Some(LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode: None,
    }))
}

#[test]
fn a_connected_machine_that_could_not_list_keeps_its_version_and_dot_and_gets_a_block() {
    let failed = connected_row().with_listing_failure(Some(
        "internal: profile file /etc/dbflux/profiles.toml, line 14: expected a string".to_string(),
    ));

    assert!(failed.is_connected());
    assert_eq!(failed.tone(), RowTone::Connected, "the dot is the link's");
    assert_eq!(failed.badge_text(), "v1.0.0");
    assert_eq!(failed.block_tone(), RowTone::Danger);
    assert!(failed.has_block());
    assert_eq!(failed.detail_title_lines(), 1);
    assert!(failed.visible_profiles().is_empty());
    assert_eq!(
        failed.detail_text().expect("the block's text"),
        format!(
            "{}\n{}",
            dbflux_i18n::t!("machines.profiles.listing_failed"),
            "internal: profile file /etc/dbflux/profiles.toml, line 14: expected a string"
        )
    );
}

#[test]
fn check_again_is_offered_on_the_block_and_first_in_the_menu_of_a_failed_listing() {
    let failed = connected_row().with_listing_failure(Some("internal: x".to_string()));

    assert_eq!(failed.inline_actions(), vec![MachineAction::CheckAgain]);
    assert_eq!(
        failed.menu_actions(),
        vec![
            MachineAction::CheckAgain,
            MachineAction::Disconnect,
            MachineAction::Unlink
        ]
    );
}

#[test]
fn a_connected_machine_that_listed_fine_is_unchanged() {
    let fine = connected_row();

    assert!(!fine.has_block());
    assert_eq!(fine.block_tone(), RowTone::Connected);
    assert_eq!(fine.detail_title_lines(), 0);
    assert!(fine.inline_actions().is_empty());
    assert_eq!(
        fine.menu_actions(),
        vec![MachineAction::Disconnect, MachineAction::Unlink]
    );
}

#[test]
fn a_listing_failure_says_nothing_of_a_link_that_is_not_connected() {
    let stopped =
        row(Some(LinkState::Stopped)).with_listing_failure(Some("internal: x".to_string()));

    assert_eq!(stopped.detail_title_lines(), 0);
    assert_eq!(stopped.block_tone(), stopped.tone());
    assert_eq!(stopped.detail_text(), None);
}

fn locked_row() -> MachineRow {
    connected_row().with_store(Some(StoreFacet {
        state: StoreKind::Locked,
        restarted_ms_ago: 2 * 3_600_000,
        unavailable_profiles: 3,
    }))
}

fn no_store_row() -> MachineRow {
    connected_row().with_store(Some(StoreFacet {
        state: StoreKind::NotInitialized,
        restarted_ms_ago: 60_000,
        unavailable_profiles: 0,
    }))
}

#[test]
fn a_locked_store_replaces_the_version_with_its_word_and_the_lock() {
    let row = locked_row();

    assert_eq!(row.badge_text(), dbflux_i18n::t!("machines.state.locked"));
    assert_eq!(row.glyph(), Some(AppIcon::Lock));
    assert_eq!(row.tone(), RowTone::Warning);
    assert!(row.is_connected(), "the link itself is fine");
}

#[test]
fn a_locked_store_has_a_block_with_the_restart_age_the_waiting_count_and_unlock() {
    let row = locked_row();

    assert!(row.has_block());
    assert_eq!(row.detail_title_lines(), 0);
    assert_eq!(
        row.detail_text(),
        Some(dbflux_i18n::t!(
            "machines.store.locked_detail",
            ago = dbflux_i18n::t!("machines.age.hours", count = 2),
            waiting = 3
        ))
    );
    assert_eq!(row.inline_actions(), [MachineAction::Unlock]);
    assert_eq!(
        row.menu_actions(),
        [
            MachineAction::Unlock,
            MachineAction::Disconnect,
            MachineAction::Unlink
        ]
    );
    assert_eq!(row.block_tone(), RowTone::Warning);
}

#[test]
fn a_machine_with_no_store_says_how_to_make_one_and_offers_no_unlock() {
    let row = no_store_row();

    assert_eq!(row.badge_text(), dbflux_i18n::t!("machines.state.no_store"));
    assert_eq!(row.tone(), RowTone::Warning);
    assert_eq!(
        row.detail_text(),
        Some(dbflux_i18n::t!("machines.store.no_store_detail"))
    );
    assert!(row.inline_actions().is_empty());
    assert!(!row.menu_actions().contains(&MachineAction::Unlock));
}

#[test]
fn an_unlocked_store_leaves_the_row_as_a_connected_one() {
    let plain = connected_row();
    let row = connected_row().with_store(Some(StoreFacet {
        state: StoreKind::Unlocked,
        restarted_ms_ago: 1_000,
        unavailable_profiles: 0,
    }));

    assert_eq!(row.badge_text(), plain.badge_text());
    assert_eq!(row.badge_text(), "v1.0.0");
    assert_eq!(row.glyph(), plain.glyph());
    assert_eq!(row.tone(), plain.tone());
    assert_eq!(row.has_block(), plain.has_block());
    assert_eq!(row.inline_actions(), plain.inline_actions());
    assert_eq!(row.menu_actions(), plain.menu_actions());
}

#[test]
fn a_store_state_says_nothing_of_a_link_that_is_not_connected() {
    let row =
        MachineRow::new(&record(EnrollmentState::Pinned), None).with_store(Some(StoreFacet {
            state: StoreKind::Locked,
            restarted_ms_ago: 1,
            unavailable_profiles: 0,
        }));

    assert_eq!(
        row.badge_text(),
        dbflux_i18n::t!("machines.state.disconnected")
    );
    assert!(!row.inline_actions().contains(&MachineAction::Unlock));
}

#[test]
fn a_failed_listing_keeps_its_block_over_the_stores() {
    let row = locked_row().with_listing_failure(Some("no".to_string()));

    assert_eq!(
        row.inline_actions().first(),
        Some(&MachineAction::CheckAgain)
    );
}

#[test]
fn the_restart_age_reads_in_the_largest_whole_unit() {
    for (milliseconds, expected) in [
        (5_000, ("machines.age.seconds", 5)),
        (59_999, ("machines.age.seconds", 59)),
        (60_000, ("machines.age.minutes", 1)),
        (3_599_000, ("machines.age.minutes", 59)),
        (7_200_000, ("machines.age.hours", 2)),
        (172_800_000, ("machines.age.days", 2)),
    ] {
        assert_eq!(age_unit(milliseconds), expected, "{milliseconds} ms");
    }
}

#[test]
fn a_machine_that_cannot_receive_copies_says_so() {
    let row = connected_row().with_copy_support(false);

    assert!(!row.receives_copies);
    assert!(connected_row().receives_copies);
}

#[test]
fn unlock_is_the_lock_glyph_and_its_own_id() {
    assert_eq!(MachineAction::Unlock.icon(), AppIcon::Lock);
    assert_eq!(MachineAction::Unlock.id(), "unlock");
    assert_ne!(
        MachineAction::Unlock.label_key(true),
        MachineAction::Unlock.label_key(false)
    );
}

#[test]
fn the_connections_of_a_machine_whose_store_is_not_open_are_dimmed() {
    let first = uuid::Uuid::new_v4();
    let second = uuid::Uuid::new_v4();
    let profiles = vec![
        super::RemoteProfileRow {
            local_id: first,
            name: "shop-dev".to_string(),
        },
        super::RemoteProfileRow {
            local_id: second,
            name: "shop-prod".to_string(),
        },
    ];

    let locked = locked_row().with_profiles(profiles.clone());
    assert!(locked.dims_profile(first));
    assert!(locked.dims_profile(second));
    assert!(!locked.dims_profile(uuid::Uuid::new_v4()), "not its own");

    assert!(
        no_store_row()
            .with_profiles(profiles.clone())
            .dims_profile(first)
    );

    let open = connected_row()
        .with_store(Some(StoreFacet {
            state: StoreKind::Unlocked,
            restarted_ms_ago: 0,
            unavailable_profiles: 0,
        }))
        .with_profiles(profiles);
    assert!(!open.dims_profile(first), "an open store dims nothing");
}

fn connected_in(egress_mode: Option<DaemonEgressMode>) -> LinkState {
    LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
        server_id: None,
        egress_mode,
    }
}

#[test]
fn a_connected_row_carries_the_mode_its_server_reports() {
    for mode in [DaemonEgressMode::Strict, DaemonEgressMode::Relaxed] {
        assert_eq!(
            row(Some(connected_in(Some(mode)))).egress_mode,
            Some(EgressKind::from(mode)),
            "{mode:?}"
        );
    }
}

#[test]
fn a_row_shows_no_mode_without_a_connected_server_that_reports_one() {
    assert_eq!(row(Some(connected_in(None))).egress_mode, None);
    assert_eq!(row(None).egress_mode, None);
    assert_eq!(row(Some(LinkState::Stopped)).egress_mode, None);
}
