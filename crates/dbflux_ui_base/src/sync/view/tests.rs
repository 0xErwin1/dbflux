#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime};

use chrono::{DateTime, Local, TimeZone as _};
use dbflux_app::sync::worker::{
    AccountInfo, DeviceInfo, FlowKind, KindInfo, Revocation, Status, StoppedReason, SyncState,
};
use dbflux_storage::SyncCollection;
use dbflux_sync_protocol::AccountId;

use super::{
    SectionView, StatusItem, SyncAction, SyncBanner, SyncTone, ViewInput, last_seen_label,
    section_view, short_id, status_item,
};
use crate::sync::{DeviceId, KeyringError, KindState, RevokedBy, Signer, Waiting};

fn now() -> DateTime<Local> {
    Local.with_ymd_and_hms(2026, 12, 27, 14, 30, 0).unwrap()
}

fn ago(minutes: u64) -> SystemTime {
    SystemTime::from(now()) - Duration::from_secs(minutes * 60)
}

fn device(n: u8) -> DeviceId {
    DeviceId::new(uuid::Uuid::from_bytes([n; 16]))
}

fn member(status: Status) -> SyncState {
    SyncState {
        status,
        last_sync: Some(ago(2)),
        account: Some(AccountInfo {
            server: "https://sync.example.com".to_owned(),
            device: device(1),
        }),
        ..SyncState::default()
    }
}

fn vacant(status: Status, unfinished: Vec<FlowKind>) -> SyncState {
    SyncState {
        status,
        unfinished,
        ..SyncState::default()
    }
}

fn view(state: &SyncState) -> SectionView {
    section_view(&ViewInput {
        state,
        notices: &[],
        now: now(),
        joined: false,
        closed: &[],
        departed: &[],
        needs_keyring: None,
        starting: None,
    })
}

/// The one banner of the status block.
fn status_banner(state: &SyncState) -> SyncBanner {
    let banners = view(state).banners;
    assert_eq!(banners.len(), 1, "{banners:?}");
    banners.into_iter().next().unwrap()
}

type Shown = (SyncTone, String, Option<String>, Vec<SyncAction>);

fn shown(state: &SyncState) -> Shown {
    let banner = status_banner(state);
    let actions = banner.actions.iter().map(|(action, _)| *action).collect();
    (banner.tone, banner.title, banner.detail, actions)
}

fn text(title: &str) -> String {
    title.to_owned()
}

#[test]
fn off_shows_the_ways_to_turn_it_on_and_no_banner() {
    let view = view(&vacant(Status::Off, Vec::new()));

    assert!(view.turn_on && !view.account);
    assert!(view.banners.is_empty() && view.approval.is_none());
}

#[test]
fn a_round_that_ended_well_says_when_and_where() {
    assert_eq!(
        shown(&member(Status::UpToDate)),
        (
            SyncTone::Success,
            text("Up to date"),
            Some(text("Last sync 2 min ago \u{b7} https://sync.example.com")),
            vec![SyncAction::SyncNow],
        )
    );
    assert!(view(&member(Status::UpToDate)).account);
}

#[test]
fn a_round_at_work_keeps_sync_now_disabled() {
    for status in [Status::Syncing, Status::Starting] {
        let banner = status_banner(&member(status));
        assert_eq!(banner.tone, SyncTone::Progress);
        assert_eq!(banner.title, "Syncing");
        assert_eq!(banner.detail, None);
        assert_eq!(banner.actions, [(SyncAction::SyncNow, false)]);
    }
}

#[test]
fn another_process_syncing_offers_nothing() {
    assert_eq!(
        shown(&vacant(Status::OtherProcess, Vec::new())),
        (
            SyncTone::Progress,
            text("Another DBFlux process is syncing"),
            None,
            Vec::new(),
        )
    );
}

#[test]
fn offline_explains_itself_and_gives_the_time_of_the_last_sync() {
    let banner = status_banner(&member(Status::Offline));

    assert_eq!(banner.tone, SyncTone::Warning);
    assert_eq!(banner.title, "Offline. Synced items are read-only");
    assert_eq!(banner.detail.as_deref(), Some("Last sync 14:28"));
    assert_eq!(banner.actions, [(SyncAction::Retry, true)]);
    assert!(
        banner
            .help
            .is_some_and(|help| help.starts_with("You can open"))
    );
}

#[test]
fn a_server_error_says_its_status_when_there_is_one() {
    let actions = vec![SyncAction::ViewInAudit, SyncAction::Retry];
    assert_eq!(
        shown(&member(Status::ServerError(Some(503)))),
        (
            SyncTone::Danger,
            text("Could not sync"),
            Some(text("The server answered 503.")),
            actions.clone(),
        )
    );
    assert_eq!(
        shown(&member(Status::ServerError(None))),
        (SyncTone::Danger, text("Could not sync"), None, actions)
    );
}

#[test]
fn every_reason_to_stop_has_its_banner() {
    use SyncAction::{CheckAgain, ViewInAudit};
    let gone = "Sync stopped: the keys of this device are gone";
    let restore = "Restore them, or revoke this device from another one.";
    let cases: [(StoppedReason, &str, Option<&str>, Vec<SyncAction>); 11] = [
        (
            StoppedReason::Keyring(KeyringError::Unavailable),
            "Sync stopped: this system has no keyring",
            None,
            vec![CheckAgain],
        ),
        (
            StoppedReason::Keyring(KeyringError::Locked),
            "Sync stopped: the system keyring is locked",
            None,
            vec![CheckAgain],
        ),
        (
            StoppedReason::Keyring(KeyringError::NotFound),
            gone,
            Some(restore),
            vec![CheckAgain],
        ),
        (
            StoppedReason::Keyring(KeyringError::Failed),
            "Sync stopped",
            None,
            vec![ViewInAudit, CheckAgain],
        ),
        (
            StoppedReason::KeysGone,
            gone,
            Some(restore),
            vec![CheckAgain],
        ),
        (
            StoppedReason::BadData,
            "Sync stopped",
            Some("The server sent invalid data."),
            vec![ViewInAudit],
        ),
        (
            StoppedReason::NewerChoice,
            "Written by a newer DBFlux",
            Some("Update this one."),
            Vec::new(),
        ),
        (
            StoppedReason::Storage,
            "Sync stopped",
            None,
            vec![ViewInAudit, CheckAgain],
        ),
        (
            StoppedReason::OtherChannel,
            "Sync stopped",
            None,
            vec![ViewInAudit, CheckAgain],
        ),
        (
            StoppedReason::Refused,
            "Sync stopped",
            None,
            vec![ViewInAudit, CheckAgain],
        ),
        (
            StoppedReason::Crashed,
            "Sync stopped",
            Some("Restart DBFlux."),
            vec![ViewInAudit],
        ),
    ];

    for (reason, title, detail, actions) in cases {
        let (_, got_title, got_detail, got_actions) = shown(&member(Status::Stopped(reason)));
        assert_eq!(
            (got_title.as_str(), got_detail.as_deref(), got_actions),
            (title, detail, actions),
            "{reason:?}"
        );
    }
}

#[test]
fn without_its_keys_only_the_banner_is_left() {
    for reason in [
        StoppedReason::Keyring(KeyringError::Unavailable),
        StoppedReason::Keyring(KeyringError::Locked),
        StoppedReason::KeysGone,
    ] {
        assert!(
            !view(&member(Status::Stopped(reason))).account,
            "{reason:?}"
        );
    }
    assert!(view(&member(Status::Stopped(StoppedReason::BadData))).account);
}

#[test]
fn a_full_space_says_what_to_do() {
    let state = SyncState {
        space_full: true,
        ..member(Status::UpToDate)
    };

    assert_eq!(
        shown(&state),
        (
            SyncTone::Warning,
            text("The space is full: delete some items first."),
            None,
            vec![SyncAction::SyncNow],
        )
    );
}

#[test]
fn a_deletion_still_going_on_says_what_is_left() {
    for (kind, title) in [
        (
            SyncCollection::SavedSqlQuery,
            "Still deleting your saved queries",
        ),
        (SyncCollection::Snippet, "Still deleting your snippets"),
    ] {
        let state = SyncState {
            kinds: vec![KindInfo {
                kind,
                items: 11,
                state: KindState::Deleting { left: 5 },
                waiting: false,
            }],
            ..member(Status::Syncing)
        };

        assert_eq!(
            shown(&state),
            (
                SyncTone::Progress,
                text(title),
                Some(text("5 left")),
                Vec::new()
            )
        );
    }
}

#[test]
fn a_flow_that_makes_an_account_waits_with_discard_and_continue() {
    for (kind, title, may) in [
        (
            FlowKind::Creating,
            "Creating your account is not finished",
            "The account may exist: keep its 24 words",
        ),
        (
            FlowKind::Joining,
            "Joining your account is not finished",
            "This device may have been added: revoke it from another one",
        ),
        (
            FlowKind::Recovering,
            "Recovery is not finished",
            "This device may have been added: revoke it from another one",
        ),
    ] {
        for may_exist in [true, false] {
            let state = SyncState {
                unfinished_may_exist: may_exist,
                ..vacant(Status::Off, vec![kind])
            };
            let view = view(&state);
            assert!(!view.turn_on, "the unfinished one comes first");

            let banner = status_banner(&state);
            assert_eq!(banner.tone, SyncTone::Warning);
            assert_eq!(banner.title, title);
            assert_eq!(banner.note.as_deref(), may_exist.then_some(may));
            assert_eq!(
                banner.actions,
                [
                    (SyncAction::Discard(kind), true),
                    (SyncAction::Continue(kind), true)
                ]
            );
        }
    }
}

#[test]
fn what_is_unfinished_on_a_member_follows_the_status() {
    for (kind, title, note, actions) in [
        (
            FlowKind::ChangingWords,
            "Changing the 24 words is not finished",
            Some("Keep both sets of words"),
            vec![SyncAction::Continue(FlowKind::ChangingWords)],
        ),
        (
            FlowKind::Revocation,
            "Revoking a device is not finished",
            None,
            vec![
                SyncAction::Discard(FlowKind::Revocation),
                SyncAction::Continue(FlowKind::Revocation),
            ],
        ),
    ] {
        let state = SyncState {
            unfinished: vec![kind],
            ..member(Status::UpToDate)
        };
        let banners = view(&state).banners;

        assert_eq!(banners.len(), 2);
        assert_eq!(banners[1].title, title);
        assert_eq!(banners[1].note.as_deref(), note);
        let got: Vec<SyncAction> = banners[1].actions.iter().map(|(a, _)| *a).collect();
        assert_eq!(got, actions);
    }
}

/// The worker tries a rotation again by itself.
#[test]
fn an_unfinished_rotation_shows_nothing() {
    let state = SyncState {
        unfinished: vec![FlowKind::Rotation],
        ..member(Status::UpToDate)
    };

    assert_eq!(view(&state).banners.len(), 1, "the status only");
}

#[test]
fn an_approval_that_waits_sits_with_the_devices() {
    let state = SyncState {
        unfinished: vec![FlowKind::Approval],
        unfinished_approval: Some(device(0xa4)),
        ..member(Status::UpToDate)
    };
    let view = view(&state);

    assert_eq!(view.banners.len(), 1, "the status only");
    let approval = view.approval.expect("the approval");
    assert_eq!(approval.title, "Approval of a4a4-a4a4 not finished");
    assert_eq!(
        approval.actions,
        [
            (SyncAction::CloseApproval, true),
            (SyncAction::Continue(FlowKind::Approval), true)
        ]
    );
}

fn told(notices: &[Waiting]) -> Vec<(String, Vec<SyncAction>)> {
    let state = member(Status::UpToDate);
    let view = section_view(&ViewInput {
        state: &state,
        notices,
        now: now(),
        joined: false,
        closed: &[],
        departed: &[],
        needs_keyring: None,
        starting: None,
    });

    view.notices
        .into_iter()
        .map(|banner| {
            let actions = banner.actions.iter().map(|(a, _)| *a).collect();
            (banner.title, actions)
        })
        .collect()
}

#[test]
fn each_thing_to_be_told_names_its_device_and_can_be_closed() {
    use dbflux_sync_client::Notice;

    let account_id = AccountId::new(uuid::Uuid::from_bytes([9; 16]));
    let may = |name: &str| {
        format!("{name} may be in your account. Revoke it if you do not recognize it.")
    };
    let added = "This device may have been added: revoke it from another one";
    let close = |index| vec![SyncAction::Dismiss(index)];

    let got = told(&[
        Waiting::MayBeInAccount(device(2)),
        Waiting::Account(Notice::ApprovalExpired {
            account_id,
            device_id: device(3),
        }),
        Waiting::Account(Notice::AnsweredByOther {
            account_id,
            device_id: device(4),
            also: Some(device(5)),
        }),
        Waiting::Account(Notice::JoinDropped {
            account_id: None,
            device_id: device(1),
        }),
        Waiting::Account(Notice::RecoveryAbandoned {
            account_id,
            device_id: device(1),
        }),
        Waiting::Account(Notice::LeftListed {
            account_id,
            device_id: device(1),
        }),
        Waiting::Account(Notice::KeysNotOpened {
            account_id,
            keys: Vec::new(),
        }),
    ]);

    assert_eq!(
        got,
        [
            (may("0202-0202"), close(0)),
            (may("0303-0303"), close(1)),
            (may("0404-0404"), close(2)),
            (may("0505-0505"), close(3)),
            // The two that are said in the same words are one.
            (added.to_owned(), close(4)),
            (
                "This device stays in the account until you revoke it from another one".to_owned(),
                close(5)
            ),
            (
                "This device does not hold some keys: what they protect stays closed.".to_owned(),
                close(6)
            ),
        ]
    );
}

fn revoked(by: Option<Signer>, deleted: &[(SyncCollection, usize)]) -> SyncState {
    let at_ms = Local
        .with_ymd_and_hms(2026, 12, 24, 9, 0, 0)
        .unwrap()
        .timestamp_millis();

    vacant(
        Status::Revoked(Revocation {
            by: by.map(|signer| RevokedBy { signer, at_ms }),
            by_name: None,
            deleted: BTreeMap::from_iter(deleted.iter().copied()),
        }),
        Vec::new(),
    )
}

#[test]
fn a_revoked_device_says_by_whom_and_what_was_deleted() {
    let by = Signer::Device {
        device_id: device(0xa4),
    };
    let mut state = revoked(
        Some(by.clone()),
        &[
            (SyncCollection::SavedSqlQuery, 34),
            (SyncCollection::Snippet, 11),
        ],
    );
    if let Status::Revoked(revocation) = &mut state.status {
        revocation.by_name = Some("desk-pc".to_owned());
    }
    let named = view(&state);

    assert!(named.turn_on && !named.account);
    let banner = &named.banners[0];
    assert_eq!(banner.title, "Revoked by desk-pc on 2026-12-24");
    assert_eq!(
        banner.detail.as_deref(),
        Some("34 saved queries and 11 snippets were deleted.")
    );
    assert!(
        banner.actions.is_empty(),
        "the three rows are right below it"
    );

    // A device that left without knowing the name.
    let banner = status_banner(&revoked(Some(by), &[(SyncCollection::Snippet, 1)]));
    assert_eq!(banner.title, "Revoked by a4a4-a4a4 on 2026-12-24");
    assert_eq!(banner.detail.as_deref(), Some("1 snippet was deleted."));
}

#[test]
fn a_revocation_with_the_words_says_what_to_do() {
    let banner = status_banner(&revoked(Some(Signer::Recovery), &[]));

    assert_eq!(banner.title, "Revoked with your 24 words on 2026-12-24");
    assert_eq!(
        banner.detail.as_deref(),
        Some("If it was not you, change them on another device.")
    );

    let unknown = status_banner(&revoked(None, &[]));
    assert_eq!(unknown.title, "This device was revoked");
    assert_eq!(unknown.detail, None);
}

#[test]
fn the_status_bar_has_an_item_only_for_an_account() {
    let item = |state: &SyncState| status_item(state, None);

    assert_eq!(item(&vacant(Status::Off, Vec::new())), None);
    assert_eq!(item(&vacant(Status::Starting, Vec::new())), None);
    assert_eq!(item(&vacant(Status::OtherProcess, Vec::new())), None);
    assert_eq!(item(&revoked(None, &[])), None);
    assert_eq!(item(&member(Status::UpToDate)), Some(StatusItem::Synced));
    assert_eq!(item(&member(Status::Syncing)), Some(StatusItem::Syncing));
    assert_eq!(item(&member(Status::Offline)), Some(StatusItem::Offline));
    assert_eq!(
        item(&member(Status::ServerError(None))),
        Some(StatusItem::Error)
    );
    // Stopped or failing before the account was opened.
    assert_eq!(
        item(&vacant(
            Status::Stopped(StoppedReason::KeysGone),
            Vec::new()
        )),
        Some(StatusItem::Error)
    );
    assert_eq!(
        item(&vacant(Status::Offline, Vec::new())),
        Some(StatusItem::Offline)
    );
}

#[test]
fn devices_show_a_short_id_and_how_long_ago_they_were_seen() {
    assert_eq!(short_id(device(0x3f)), "3f3f-3f3f");

    let seen = |minutes: i64, this_device: bool| {
        let info = DeviceInfo {
            id: device(1),
            name: None,
            added_ms: None,
            last_seen_ms: Some((now() - chrono::Duration::minutes(minutes)).timestamp_millis()),
            this_device,
        };
        last_seen_label(&info, now())
    };

    assert_eq!(seen(500, true), "Now");
    assert_eq!(seen(0, false), "just now");
    assert_eq!(seen(60, false), "1 h ago");
    assert_eq!(seen(34 * 24 * 60, false), "34 d ago");
}

#[test]
fn the_three_newer_notices_name_their_device() {
    use dbflux_sync_client::Notice;

    let account_id = AccountId::new(uuid::Uuid::from_bytes([9; 16]));
    let got = told(&[
        Waiting::Account(Notice::AddedMeanwhile {
            account_id,
            device_id: device(2),
        }),
        Waiting::Account(Notice::RevocationLeft {
            account_id,
            device_id: device(3),
        }),
        Waiting::Account(Notice::ApprovalLeft {
            account_id,
            device_id: device(4),
        }),
    ]);
    let titles: Vec<&str> = got.iter().map(|(title, _)| title.as_str()).collect();

    assert_eq!(
        titles,
        [
            "0202-0202 was added by the device you revoked. Revoke it if you do not recognize it.",
            "0303-0303 may still be in the account: revoke it from another device.",
            "0404-0404 may be in your account. Revoke it from another device if you do not \
             recognize it.",
        ]
    );
    assert_eq!(got[1].1, [SyncAction::Dismiss(1)]);
}

fn kind_info(kind: SyncCollection, state: KindState, waiting: bool) -> KindInfo {
    KindInfo {
        kind,
        items: 0,
        state,
        waiting,
    }
}

/// An account whose kinds are these, with nothing under way.
fn with_kinds(kinds: Vec<KindInfo>) -> SyncState {
    SyncState {
        kinds,
        ..member(Status::UpToDate)
    }
}

const QUERIES: SyncCollection = SyncCollection::SavedSqlQuery;
const SNIPPETS: SyncCollection = SyncCollection::Snippet;

#[test]
fn a_kind_that_waits_is_not_up_to_date_and_is_named() {
    let one = with_kinds(vec![
        kind_info(QUERIES, KindState::On, false),
        kind_info(SNIPPETS, KindState::Off, true),
    ]);
    assert_eq!(
        shown(&one),
        (
            SyncTone::Warning,
            text("Not synced on this device yet"),
            Some(text("Your snippets")),
            vec![SyncAction::Review],
        )
    );
    assert_eq!(status_item(&one, None), Some(StatusItem::Review));

    let both = with_kinds(vec![
        kind_info(QUERIES, KindState::Off, true),
        kind_info(SNIPPETS, KindState::Off, true),
    ]);
    assert_eq!(
        shown(&both).2,
        Some(text("Saved SQL queries, Your snippets"))
    );
}

#[test]
fn what_does_not_wait_is_up_to_date_and_a_full_space_comes_first() {
    for state in [KindState::Off, KindState::On] {
        let state = with_kinds(vec![kind_info(SNIPPETS, state, false)]);
        assert_eq!(shown(&state).1, "Up to date");
        assert_eq!(status_item(&state, None), Some(StatusItem::Synced));
    }
    // Accepted, and the first round has not ended.
    let accepted = with_kinds(vec![kind_info(SNIPPETS, KindState::FirstSync, true)]);
    assert_eq!(shown(&accepted).1, "Syncing");
    assert_eq!(status_item(&accepted, None), Some(StatusItem::Syncing));

    let mut full = with_kinds(vec![kind_info(SNIPPETS, KindState::Off, true)]);
    full.space_full = true;
    assert_eq!(
        shown(&full).1,
        "The space is full: delete some items first."
    );
    assert_eq!(status_item(&full, None), Some(StatusItem::Error));
}

#[test]
fn a_device_that_joined_shows_work_until_the_state_says_it_is_a_member() {
    let revoked = Status::Revoked(Revocation {
        by: None,
        by_name: None,
        deleted: BTreeMap::new(),
    });
    let off = vacant(Status::Off, vec![]);
    let stale = vacant(Status::Off, vec![FlowKind::Creating]);

    for state in [off, stale, vacant(revoked, vec![])] {
        let view = section_view(&ViewInput {
            state: &state,
            notices: &[],
            now: now(),
            joined: true,
            closed: &[],
            departed: &[],
            needs_keyring: None,
            starting: None,
        });

        assert!(!view.turn_on, "{state:?}");
        let titles: Vec<&str> = view.banners.iter().map(|b| b.title.as_str()).collect();
        assert_eq!(titles, ["Syncing"], "{state:?}");
    }
}

#[test]
fn a_revoked_device_names_every_kind_that_was_deleted() {
    let banner = status_banner(&revoked(
        None,
        &[
            (SyncCollection::SavedSqlQuery, 2),
            (SyncCollection::Snippet, 1),
            (SyncCollection::SshTunnel, 3),
        ],
    ));

    let detail = banner.detail.expect("a detail");
    assert!(
        detail.starts_with("2 saved queries, 1 snippet and 3 SSH tunnels were deleted."),
        "{detail}"
    );
}

#[test]
fn what_was_deleted_agrees_in_portuguese() {
    for key in [
        "sync.revoked.deleted_one",
        "sync.revoked.deleted_many",
        "sync.revoked.deleted_both",
    ] {
        // The items are queries, which are feminine, or snippets, which are
        // not: the line agrees with neither.
        let line = dbflux_i18n::t!(key, locale = "pt_BR");

        assert!(!line.contains("excluído"), "{line}");
    }
}

#[test]
fn a_revoked_device_with_something_unfinished_has_only_what_resolves_it() {
    let mut state = revoked(None, &[]);
    state.unfinished = vec![FlowKind::Joining];

    let shown = view(&state);

    assert!(!shown.turn_on, "the worker would refuse the three rows");
    assert_eq!(
        shown.banners[1].actions,
        [
            (SyncAction::Discard(FlowKind::Joining), true),
            (SyncAction::Continue(FlowKind::Joining), true)
        ]
    );
}
