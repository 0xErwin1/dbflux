#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::SystemTime;

use dbflux_app::sync::worker::{
    AccountInfo, Answer, DeviceInfo, FlowKind, KindInfo, Reason, Request, Revocation, Status,
    StoppedReason, SyncEvent, SyncState,
};
use dbflux_storage::SyncCollection;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_sync_client::{KeyRef, Keyring, KeyringError};
use dbflux_sync_protocol::AccountId;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use dbflux_ui_base::keymap::init_keymap;
use dbflux_ui_base::sync::{AccountNotice, DeviceId, KindState, SyncDialog, SyncHandle};
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use dbflux_ui_base::user_error::capture::capture_user_error_events;
use gpui::{AppContext as _, Entity, Modifiers, TestAppContext, VisualTestContext};
use zeroize::Zeroizing;

use super::SyncSection;
use crate::settings::{ActiveSettingsSection, SettingsCoordinator, SettingsSectionId};

/// Never the keyring of the system. Without an account nothing asks it.
pub(in crate::settings) struct NoKeyring;

impl Keyring for NoKeyring {
    fn store(&self, _key: &KeyRef, _secret: &str) -> Result<(), KeyringError> {
        Err(KeyringError::Unavailable)
    }

    fn load(&self, _key: &KeyRef) -> Result<Zeroizing<String>, KeyringError> {
        Err(KeyringError::Unavailable)
    }

    fn delete(&self, _key: &KeyRef) -> Result<(), KeyringError> {
        Err(KeyringError::Unavailable)
    }
}

pub(super) struct Rig<'a> {
    pub(super) app_state: Entity<AppStateEntity>,
    pub(super) sync: Entity<SyncHandle>,
    pub(super) settings: Entity<SettingsCoordinator>,
    pub(super) window: &'a mut VisualTestContext,
}

pub(super) fn device(n: u8) -> DeviceId {
    DeviceId::new(uuid::Uuid::from_bytes([n; 16]))
}

/// One time for every state of a test: another one says that a round ended.
static LAST_ROUND: std::sync::LazyLock<SystemTime> = std::sync::LazyLock::new(SystemTime::now);

pub(super) fn member(status: Status) -> SyncState {
    let device_info = |n: u8, this_device| DeviceInfo {
        id: device(n),
        name: Some(format!("device-{n}")),
        added_ms: Some(0),
        last_seen_ms: Some(0),
        this_device,
    };
    let kind = |kind| KindInfo {
        kind,
        items: 3,
        state: KindState::On,
        waiting: false,
    };

    SyncState {
        status,
        last_sync: Some(*LAST_ROUND),
        account: Some(AccountInfo {
            server: "https://sync.example.com".to_owned(),
            device: device(1),
        }),
        devices: vec![device_info(1, true), device_info(2, false)],
        kinds: vec![
            kind(SyncCollection::SavedSqlQuery),
            kind(SyncCollection::Snippet),
        ],
        ..SyncState::default()
    }
}

pub(super) fn off() -> SyncState {
    SyncState {
        status: Status::Off,
        ..SyncState::default()
    }
}

pub(super) fn open(cx: &mut TestAppContext) -> Rig<'_> {
    open_with(cx, |app_state, cx| {
        dbflux_ui_base::sync::test_support::install(app_state, Arc::new(NoKeyring), cx)
    })
}

pub(super) fn open_with(
    cx: &mut TestAppContext,
    sync: impl FnOnce(&Entity<AppStateEntity>, &mut gpui::App) -> Entity<SyncHandle>,
) -> Rig<'_> {
    // The worker is a real thread.
    cx.executor().allow_parking();
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(init_keymap);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    let sync = cx.update(|cx| sync(&app_state, cx));

    let slot: Rc<RefCell<Option<Entity<SettingsCoordinator>>>> = Rc::default();
    let (_, window) = cx.add_window_view({
        let slot = slot.clone();
        let app_state = app_state.clone();
        move |window, cx| {
            let settings = cx.new(|cx| {
                SettingsCoordinator::new_with_section(
                    app_state,
                    SettingsSectionId::Sync,
                    window,
                    cx,
                )
            });
            slot.replace(Some(settings.clone()));
            gpui_component::Root::new(settings, window, cx)
        }
    });
    window.run_until_parked();
    let settings = slot.borrow().clone().expect("the settings window is built");

    Rig {
        app_state,
        sync,
        settings,
        window,
    }
}

impl Rig<'_> {
    pub(super) fn tell(&mut self, event: SyncEvent) {
        let sync = self.sync.clone();
        self.window
            .update(|_, cx| sync.update(cx, |sync, cx| sync.tell(event, cx)));
        self.window.update(|window, _| window.refresh());
        self.window.run_until_parked();
    }

    pub(super) fn state(&mut self, state: SyncState) {
        self.tell(SyncEvent::State(state));
    }

    pub(super) fn drawn(&mut self, id: &str) -> bool {
        let id: &'static str = Box::leak(id.to_owned().into_boxed_str());
        self.window.debug_bounds(id).is_some()
    }

    pub(super) fn assert_drawn(&mut self, drawn: &[&str], absent: &[&str]) {
        for id in drawn {
            assert!(self.drawn(id), "{id} is missing");
        }
        for id in absent {
            assert!(!self.drawn(id), "{id} should not be there");
        }
    }

    pub(super) fn click(&mut self, id: &str) {
        let id: &'static str = Box::leak(id.to_owned().into_boxed_str());
        let bounds = self
            .window
            .debug_bounds(id)
            .unwrap_or_else(|| panic!("{id} is not drawn"));
        self.window
            .simulate_click(bounds.center(), Modifiers::default());
        self.window.run_until_parked();
    }

    pub(super) fn sent(&mut self) -> Vec<Request> {
        self.window.update(|_, cx| {
            self.sync
                .read(cx)
                .sent()
                .iter()
                .map(|(_, request)| request.clone())
                .collect()
        })
    }

    pub(super) fn section(&mut self) -> Entity<SyncSection> {
        self.window.update(
            |_, cx| match &self.settings.read(cx).active_section_entity {
                ActiveSettingsSection::Sync(section) => section.clone(),
                _ => unreachable!("the sync section is open"),
            },
        )
    }

    /// Escape, which closes the dialog that is open.
    pub(super) fn close_dialog(&mut self) {
        self.window.run_until_parked();
        self.window.update(|window, _| window.refresh());
        self.window.run_until_parked();
        self.window.simulate_keystrokes("escape");
        self.window.run_until_parked();
        self.window.update(|window, _| window.refresh());
        self.window.run_until_parked();
    }
}

const ROWS_OFF: [&str; 3] = ["sync-create", "sync-join", "sync-recover"];

#[gpui::test]
fn off_shows_the_three_ways_to_turn_it_on(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());

    rig.assert_drawn(&ROWS_OFF, &["sync-status", "sync-devices", "sync-turn-off"]);
    rig.assert_drawn(&["sync-title-help"], &[]);
}

#[gpui::test]
fn on_shows_the_status_the_devices_and_what_is_synced(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    let other = format!("sync-revoke-{}", device(2));
    let this = format!("sync-revoke-{}", device(1));

    rig.assert_drawn(
        &[
            "sync-status",
            "sync-now",
            "sync-devices",
            &other,
            "sync-add-device",
            "sync-kinds-help",
            "sync-kind-saved_sql_query",
            "sync-kind-snippet",
            "sync-change-words",
            "sync-turn-off",
        ],
        &["sync-create", &this],
    );
}

#[gpui::test]
fn every_state_draws_its_controls(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let cases: [(Status, &[&str], &[&str]); 7] = [
        (Status::Syncing, &["sync-status", "sync-now"], &[]),
        (
            Status::OtherProcess,
            &["sync-status"],
            &["sync-now", "sync-retry"],
        ),
        (
            Status::Offline,
            &["sync-retry", "sync-offline-help"],
            &["sync-now"],
        ),
        (
            Status::ServerError(Some(503)),
            &["sync-view-audit", "sync-retry"],
            &[],
        ),
        (
            Status::Stopped(StoppedReason::BadData),
            &["sync-view-audit", "sync-devices"],
            &["sync-check-again"],
        ),
        (
            Status::Stopped(StoppedReason::Keyring(KeyringError::Locked)),
            &["sync-check-again"],
            &["sync-devices", "sync-turn-off"],
        ),
        (
            Status::Revoked(Revocation {
                by: None,
                by_name: None,
                deleted: BTreeMap::new(),
            }),
            &["sync-create"],
            &["sync-devices"],
        ),
    ];

    for (status, drawn, absent) in cases {
        rig.state(member(status));
        rig.assert_drawn(drawn, absent);
    }
}

#[gpui::test]
fn what_is_unfinished_draws_its_controls(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Creating],
        unfinished_may_exist: true,
        ..off()
    });
    rig.assert_drawn(
        &[
            "sync-discard-creating",
            "sync-continue-creating",
            "sync-unfinished-creating-note",
        ],
        &ROWS_OFF,
    );

    rig.state(SyncState {
        unfinished: vec![FlowKind::Approval],
        unfinished_approval: Some(device(3)),
        ..member(Status::UpToDate)
    });
    rig.assert_drawn(
        &[
            "sync-approval",
            "sync-close-approval",
            "sync-continue-approval",
        ],
        &[],
    );
}

#[gpui::test]
fn the_controls_that_work_now_send_their_request(cx: &mut TestAppContext) {
    let mut rig = open(cx);

    for (status, button) in [
        (Status::UpToDate, "sync-now"),
        (Status::Offline, "sync-retry"),
        (Status::Stopped(StoppedReason::KeysGone), "sync-check-again"),
    ] {
        rig.state(member(status));
        rig.click(button);
        assert!(
            matches!(rig.sent().last(), Some(Request::SyncNow)),
            "{button}"
        );
    }
    assert_eq!(rig.sent().len(), 3);

    rig.state(SyncState {
        unfinished: vec![FlowKind::Joining],
        ..off()
    });
    rig.click("sync-discard-joining");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Discard(FlowKind::Joining))
    ));

    rig.state(SyncState {
        unfinished: vec![FlowKind::Approval],
        unfinished_approval: Some(device(3)),
        ..member(Status::UpToDate)
    });
    rig.click("sync-close-approval");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Discard(FlowKind::Approval))
    ));
}

#[gpui::test]
fn each_control_asks_for_its_dialog(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let revoke = format!("sync-revoke-{}", device(2));

    rig.state(off());
    for (button, dialog) in [
        ("sync-create", SyncDialog::CreateAccount),
        ("sync-join", SyncDialog::AddThisDevice),
        ("sync-recover", SyncDialog::Recover),
    ] {
        rig.click(button);
        assert_eq!(rig.requested(), Some(dialog), "{button}");
        rig.close_dialog();
    }

    rig.state(member(Status::UpToDate));
    for (button, dialog) in [
        (revoke.as_str(), SyncDialog::Revoke(device(2))),
        ("sync-add-device", SyncDialog::AddDevice),
        (
            "sync-kind-snippet",
            SyncDialog::Kind {
                kind: SyncCollection::Snippet,
                turn_on: false,
            },
        ),
        ("sync-change-words", SyncDialog::ChangeWords),
        ("sync-turn-off", SyncDialog::TurnOff),
    ] {
        rig.click(button);
        assert_eq!(rig.requested(), Some(dialog), "{button}");
        rig.close_dialog();
    }

    rig.state(SyncState {
        unfinished: vec![FlowKind::ChangingWords],
        ..member(Status::UpToDate)
    });
    assert!(
        rig.sent()
            .iter()
            .all(|request| matches!(request, Request::Revoke { .. } | Request::Cancel(_))),
        "only revoking asks the worker before the person acts"
    );

    rig.click("sync-continue-changing-words");
    assert_eq!(
        rig.requested(),
        Some(SyncDialog::Continue(FlowKind::ChangingWords))
    );
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Continue(FlowKind::ChangingWords))
    ));
}

#[gpui::test]
fn view_in_audit_opens_the_audit(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let asked: Rc<RefCell<usize>> = Rc::default();
    let app_state = rig.app_state.clone();
    rig.window.update(|_, cx| {
        let asked = asked.clone();
        cx.subscribe(
            &app_state,
            move |_, _: &dbflux_ui_base::OpenAuditRequested, _| {
                *asked.borrow_mut() += 1;
            },
        )
        .detach();
    });

    rig.state(member(Status::ServerError(None)));
    rig.click("sync-view-audit");

    assert_eq!(*asked.borrow(), 1);
}

#[gpui::test]
fn a_request_that_fails_is_reported_and_one_that_is_done_is_not(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    rig.click("sync-now");
    rig.click("sync-now");
    let ids: Vec<_> = rig
        .window
        .update(|_, cx| rig.sync.read(cx).sent().iter().map(|(id, _)| *id).collect());

    let (_, reported) =
        capture_user_error_events(|| rig.tell(SyncEvent::Answer(ids[0], Answer::Done)));
    assert_eq!(reported.len(), 0);

    let (_, reported) = capture_user_error_events(|| {
        rig.tell(SyncEvent::Answer(ids[1], Answer::Failed(Reason::Offline)))
    });
    assert_eq!(reported.len(), 1);
}

#[gpui::test]
fn what_is_told_is_closed_from_the_section(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    rig.assert_drawn(&[], &["sync-told-0"]);

    rig.tell(SyncEvent::MayBeInAccount(device(4)));
    rig.assert_drawn(&["sync-told-0"], &[]);

    rig.click("sync-dismiss-0");
    rig.window.update(|window, _| window.refresh());
    rig.window.run_until_parked();
    rig.assert_drawn(&[], &["sync-told-0"]);

    // Without an account too, above the ways to turn it on.
    rig.state(off());
    rig.tell(SyncEvent::MayBeInAccount(device(5)));
    rig.assert_drawn(&["sync-told-0", "sync-create"], &[]);
}

#[gpui::test]
fn the_keyboard_reaches_every_control(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    let settings = rig.settings.clone();
    rig.window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.focus_handle.focus(window, cx);
            settings.handle_command(dbflux_app::keymap::Command::FocusRight, window, cx);
        })
    });
    rig.window.run_until_parked();

    // The "?" of the title comes first: Enter pins it, Escape closes it.
    rig.window.simulate_keystrokes("enter");
    rig.window.run_until_parked();
    rig.window.update(|window, _| window.refresh());
    rig.assert_drawn(&["sync-title-help-help-body"], &[]);
    rig.window.simulate_keystrokes("escape");
    rig.window.run_until_parked();
    rig.window.update(|window, _| window.refresh());
    rig.assert_drawn(&[], &["sync-title-help-help-body"]);

    // Enter again pins it, and Enter closes it.
    rig.window.simulate_keystrokes("enter");
    rig.window.simulate_keystrokes("enter");
    rig.window.run_until_parked();
    rig.window.update(|window, _| window.refresh());
    rig.assert_drawn(&[], &["sync-title-help-help-body"]);

    rig.window.simulate_keystrokes("j enter");
    assert_eq!(rig.requested(), Some(SyncDialog::CreateAccount));
    rig.close_dialog();
    rig.window.simulate_keystrokes("j j enter");
    assert_eq!(rig.requested(), Some(SyncDialog::Recover));
    rig.close_dialog();
    rig.window.simulate_keystrokes("j j k enter");
    assert_eq!(rig.requested(), Some(SyncDialog::AddThisDevice));
}

#[gpui::test]
fn every_control_of_the_section_is_covered(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use crate::settings::keyboard_tests::SYNC_SURFACE;
    use dbflux_ui_base::keyboard_coverage::Coverage;

    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let states = [
        member(Status::UpToDate),
        member(Status::Offline),
        member(Status::ServerError(None)),
        member(Status::Revoked(Revocation {
            by: None,
            by_name: None,
            deleted: BTreeMap::new(),
        })),
        SyncState {
            unfinished: vec![FlowKind::Recovering],
            ..off()
        },
        SyncState {
            unfinished: vec![FlowKind::Approval],
            unfinished_approval: Some(device(3)),
            ..member(Status::Stopped(StoppedReason::Storage))
        },
        not_synced_here(),
    ];

    for state in states {
        rig.state(state);
        Coverage::new(SETTINGS)
            .with_surface(SYNC_SURFACE)
            .assert_covered(&capture.frame(rig.window));
    }

    // A pinned "?" adds its click-away layer.
    rig.state(off());
    rig.click("sync-title-help");
    rig.window.update(|window, _| window.refresh());
    rig.window.run_until_parked();
    let covered = Coverage::new(SETTINGS)
        .with_surface(SYNC_SURFACE)
        .assert_covered(&capture.frame(rig.window));
    assert!(
        covered.iter().any(|id| id == "sync-title-help-help-away"),
        "{covered:?}"
    );
}

/// An account that has snippets on and this device not yet.
fn not_synced_here() -> SyncState {
    let mut state = member(Status::UpToDate);
    for kind in &mut state.kinds {
        if kind.kind == SyncCollection::Snippet {
            kind.state = KindState::Off;
            kind.waiting = true;
        }
    }

    state
}

#[gpui::test]
fn what_waits_is_reviewed_from_a_section_opened_later(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    // The section that opens now did not see the device join.
    rig.state(not_synced_here());
    rig.assert_drawn(&["sync-status", "sync-review"], &["sync-now"]);
    assert!(rig.sent().is_empty());

    rig.click("sync-review");

    assert!(matches!(rig.sent().as_slice(), [Request::Preview]));
}

#[gpui::test]
fn a_member_that_the_state_does_not_show_yet_is_not_offered_the_three_ways(
    cx: &mut TestAppContext,
) {
    let mut rig = open(cx);
    rig.state(off());
    rig.click("sync-recover");
    rig.settle();
    let section = rig.section();
    let dialog = rig
        .window
        .update(|_, cx| section.read(cx).dialog.clone())
        .expect("a dialog");
    rig.window
        .update(|_, cx| dialog.update(cx, |_, cx| cx.emit(super::dialog::DialogEvent::Member)));
    rig.close_dialog();

    rig.assert_drawn(&["sync-status"], &ROWS_OFF);

    rig.state(member(Status::UpToDate));
    rig.assert_drawn(&["sync-devices"], &ROWS_OFF);
    // Turned off later, the three ways are back.
    rig.state(off());
    rig.assert_drawn(&ROWS_OFF, &["sync-status"]);
}

#[gpui::test]
fn closing_a_dialog_gives_the_cursor_back_to_what_opened_it(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    let section = rig.section();
    let at = |rig: &mut Rig<'_>| {
        rig.window.update(|_, cx| {
            let section = section.read(cx);
            section.stops.get(section.cursor).copied()
        })
    };

    for (button, dialog) in [
        ("sync-recover", SyncDialog::Recover),
        ("sync-join", SyncDialog::AddThisDevice),
    ] {
        rig.click(button);
        rig.settle();
        rig.close_dialog();

        assert_eq!(at(&mut rig), Some(super::SyncItem::Open(dialog)));
    }
}

#[gpui::test]
fn a_notice_that_no_longer_holds_leaves_the_section(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    let added = |n| AccountNotice::AddedMeanwhile {
        account_id: AccountId::new(uuid::Uuid::from_bytes([9; 16])),
        device_id: device(n),
    };
    rig.tell(SyncEvent::AccountNotices(vec![added(4), added(5)]));
    rig.assert_drawn(&["sync-told-0", "sync-told-1"], &[]);

    rig.tell(SyncEvent::AccountNoticesDropped(vec![added(4)]));

    rig.assert_drawn(&["sync-told-0"], &["sync-told-1"]);
}

#[gpui::test]
fn what_is_told_twice_is_one_banner_closed_at_once(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    let dropped = |n| AccountNotice::JoinDropped {
        account_id: None,
        device_id: device(n),
    };
    rig.tell(SyncEvent::AccountNotices(vec![dropped(4), dropped(5)]));
    rig.assert_drawn(&["sync-told-0"], &["sync-told-1"]);

    rig.click("sync-dismiss-0");
    rig.settle();

    rig.assert_drawn(&[], &["sync-told-0"]);
    let shown: Vec<Request> = rig.sent();
    assert!(
        matches!(
            shown.as_slice(),
            [Request::NoticeShown(_), Request::NoticeShown(_)]
        ),
        "{shown:?}"
    );
}

#[gpui::test]
fn a_large_font_keeps_the_table_of_devices_readable(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let mut state = member(Status::UpToDate);
    for known in &mut state.devices {
        known.name = Some("phone-of-the-living-room-upstairs".to_owned());
    }
    state.devices[0].added_ms = Some(1_798_000_000_000);
    rig.state(state);
    let part = |rig: &mut Rig<'_>, part: &str, n: u8| {
        let id: &'static str =
            Box::leak(format!("sync-device-{part}-{}", device(n)).into_boxed_str());
        rig.window.debug_bounds(id)
    };
    let revoke: &'static str = Box::leak(format!("sync-revoke-{}", device(2)).into_boxed_str());

    for (font, width, height) in [
        (13.0, 1100.0, 700.0),
        (20.0, 1100.0, 700.0),
        (20.0, 1320.0, 900.0),
    ] {
        rig.window
            .simulate_resize(gpui::size(gpui::px(width), gpui::px(height)));
        rig.window.update(|window, cx| {
            gpui_component::Theme::global_mut(cx).font_size = gpui::px(16.0 * font / 13.0);
            window.refresh();
        });
        rig.settle();
        let context = format!("font {font} at {width}");
        let table = rig.window.debug_bounds("sync-devices").expect("the table");

        for n in [1, 2] {
            let cell = part(&mut rig, "cell", n).expect("the name cell");
            let icon = part(&mut rig, "icon", n).expect("the icon");
            let name = part(&mut rig, "name", n).expect("the name");
            assert!(icon.size.width > gpui::px(10.0), "{context}: {icon:?}");
            assert!(name.size.width > gpui::px(60.0), "{context}: {name:?}");
            assert!(name.right() <= cell.right(), "{context}: {name:?} {cell:?}");
            assert!(cell.right() <= table.right(), "{context}");
            if let Some(next) = part(&mut rig, "next", n) {
                assert!(cell.right() <= next.left(), "{context}: {cell:?} {next:?}");
            }
        }
        let button = rig.window.debug_bounds(revoke).expect("revoke");
        assert!(
            button.right() <= table.right(),
            "{context}: {button:?} {table:?}"
        );
        assert!(
            button.size.width > gpui::px(60.0 * font / 13.0),
            "{context}: {button:?}"
        );
    }
}

#[gpui::test]
fn without_its_keys_sync_can_still_be_turned_off(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::Stopped(StoppedReason::KeysGone)));
    rig.assert_drawn(
        &["sync-status", "sync-turn-off"],
        &["sync-devices", "sync-kinds", "sync-change-words"],
    );

    rig.click("sync-turn-off");
    rig.settle();

    rig.assert_drawn(&["sync-delete-local"], &[]);
}

#[gpui::test]
fn a_kind_with_no_items_has_nothing_to_delete_from_the_server(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let mut state = member(Status::UpToDate);
    for kind in &mut state.kinds {
        kind.items = 0;
    }
    rig.state(state);

    rig.click("sync-kind-snippet");
    rig.settle();

    rig.assert_drawn(&["sync-dialog", "sync-primary"], &["sync-delete-kind"]);
}

#[gpui::test]
fn the_portuguese_dialogs_cancel_in_portuguese(_cx: &mut TestAppContext) {
    assert_eq!(
        dbflux_i18n::t!("modals.confirm.cancel", locale = "pt_BR"),
        "Cancelar"
    );
}

/// The words were set by the second device, which then left the account.
fn words_of_a_revoked_device(rig: &mut Rig<'_>) {
    rig.state(member(Status::UpToDate));
    let mut without = member(Status::UpToDate);
    without.devices.truncate(1);
    rig.state(without);
    rig.tell(SyncEvent::AccountNotices(vec![
        AccountNotice::WordsSetByRevoked {
            account_id: AccountId::new(uuid::Uuid::from_bytes([9; 16])),
            device_id: device(2),
        },
    ]));
}

#[gpui::test]
fn words_set_by_a_revoked_device_are_offered_to_be_changed(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    words_of_a_revoked_device(&mut rig);

    let shown = rig.text_of(&capture, "sync-told-0");
    assert!(shown.starts_with("Change the 24 words"), "{shown}");
    assert!(
        shown.contains("device-2 set them before it was revoked."),
        "{shown}"
    );

    rig.click("sync-told-change-words-0");
    rig.settle();
    rig.assert_drawn(&["sync-dialog", "sync-words-input"], &[]);
    rig.close_dialog();

    // Closed, it is not told again.
    rig.click("sync-dismiss-0");
    rig.settle();
    rig.assert_drawn(&[], &["sync-told-0"]);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::NoticeShown(
            AccountNotice::WordsSetByRevoked { .. }
        ))
    ));
}

#[gpui::test]
fn the_banner_of_the_words_is_covered_by_the_keyboard(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use crate::settings::keyboard_tests::SYNC_SURFACE;
    use dbflux_ui_base::keyboard_coverage::Coverage;

    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    words_of_a_revoked_device(&mut rig);

    let covered = Coverage::new(SETTINGS)
        .with_surface(SYNC_SURFACE)
        .assert_covered(&capture.frame(rig.window));

    assert!(
        covered.iter().any(|id| id == "sync-told-change-words-0"),
        "{covered:?}"
    );
}

#[gpui::test]
fn closing_one_banner_of_a_notice_leaves_the_other(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    rig.tell(SyncEvent::AccountNotices(vec![
        AccountNotice::AnsweredByOther {
            account_id: AccountId::new(uuid::Uuid::from_bytes([9; 16])),
            device_id: device(4),
            also: Some(device(5)),
        },
    ]));
    rig.assert_drawn(&["sync-told-0", "sync-told-1"], &[]);

    rig.click("sync-dismiss-0");
    rig.settle();

    rig.assert_drawn(&["sync-told-0"], &["sync-told-1"]);
    assert!(rig.sent().is_empty(), "it is not all seen yet");

    rig.click("sync-dismiss-0");
    rig.settle();

    rig.assert_drawn(&[], &["sync-told-0"]);
    assert!(matches!(rig.sent().as_slice(), [Request::NoticeShown(_)]));
}

#[gpui::test]
fn discard_is_sent_once_and_shows_that_it_works(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Revocation],
        ..member(Status::UpToDate)
    });

    rig.click("sync-discard-revocation");
    rig.settle();
    rig.click("sync-discard-revocation");
    rig.settle();

    assert_eq!(rig.sent().len(), 1);
    let frame = capture.frame(rig.window);
    let button = frame
        .nodes()
        .find(|(_, node)| node.id() == "sync-discard-revocation")
        .map(|(_, node)| format!("{:?}", frame.accessibility_node(node)))
        .expect("the button");
    assert!(!button.contains("Click"), "{button}");
}

#[gpui::test]
fn closing_a_dialog_goes_back_to_its_button_wherever_the_row_now_is(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(off());
    let section = rig.section();
    let at = |rig: &mut Rig<'_>| {
        rig.window.update(|_, cx| {
            let section = section.read(cx);
            section.stops.get(section.cursor).copied()
        })
    };
    let join = Some(super::SyncItem::Open(SyncDialog::AddThisDevice));

    rig.click("sync-join");
    rig.settle();
    rig.close_dialog();
    // The join that was cancelled is told above the rows.
    rig.tell(SyncEvent::MayBeInAccount(device(4)));
    assert_eq!(at(&mut rig), join, "a notice above");

    // The rows go, and come back.
    rig.state(SyncState {
        unfinished: vec![FlowKind::Joining],
        ..off()
    });
    assert_eq!(at(&mut rig), Some(super::SyncItem::TitleHelp), "no button");
    rig.state(off());
    assert_eq!(at(&mut rig), join, "drawn anew");
}

#[gpui::test]
fn the_control_the_keyboard_selects_is_scrolled_into_view(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(member(Status::UpToDate));
    let height = gpui::px(420.0);
    rig.window
        .simulate_resize(gpui::size(gpui::px(1100.0), height));
    let settings = rig.settings.clone();
    rig.window.update(|window, cx| {
        settings.update(cx, |settings, cx| {
            settings.focus_handle.focus(window, cx);
            settings.handle_command(dbflux_app::keymap::Command::FocusRight, window, cx);
        })
    });
    rig.settle();
    let below = rig.window.debug_bounds("sync-turn-off").expect("drawn");
    assert!(below.bottom() > height, "the window is short: {below:?}");

    for _ in 0..20 {
        rig.window.simulate_keystrokes("j");
    }
    rig.settle();
    let last = rig.window.debug_bounds("sync-turn-off").expect("drawn");
    assert!(last.bottom() <= height, "{last:?}");

    for _ in 0..20 {
        rig.window.simulate_keystrokes("k");
    }
    rig.window.simulate_keystrokes("j");
    rig.settle();
    let first = rig
        .window
        .debug_bounds(format!("sync-revoke-{}", device(2)).leak())
        .expect("drawn");
    assert!(
        first.top() >= gpui::px(0.0) && first.bottom() <= height,
        "{first:?}"
    );
}
