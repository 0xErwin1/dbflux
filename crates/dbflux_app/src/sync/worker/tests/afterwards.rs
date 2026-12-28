//! What is left of what a person began: an open dialog when they leave anyway,
//! and what they are told or shown of it afterwards.

use dbflux_storage::GateState;
use dbflux_sync_client::{
    KeyringError, Notice,
    test_support::{Reply, World, join as join_machine},
};
use dbflux_sync_protocol::DeviceId;

use super::interrupted::{
    asking, cut_while_adding, drop_identity_posts, laptop_of, listed, newcomer, revoke_step,
    with_a_third,
};
use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

fn turn_off_anyway(rig: &Rig) -> Told {
    rig.ask(Request::TurnOff {
        delete_local: false,
        without_server: true,
    })
}

fn assert_left(rig: &Rig, told: &Told, flow: RequestId) {
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert!(told.closed(flow), "{:?}", told.events);
    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.gate(), GateState::Open);
    let after = rig.say(flow, Step::TryAgain);
    assert_eq!(after.answer(), Answer::Refused(Refused::NotNow));
}

#[test]
fn leaving_anyway_ends_a_revocation_that_cannot_be_closed() {
    let (rig, peer, _) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    rig.say(flow, revoke_step(&[]));
    assert_eq!(
        rig.ask(Request::Cancel(flow)).answer(),
        Answer::Failed(Reason::Offline)
    );

    let told = turn_off_anyway(&rig);

    assert_left(&rig, &told, flow);
}

#[test]
fn leaving_anyway_ends_whatever_dialog_is_open() {
    for dialog in ["preview", "approval", "words"] {
        let (world, laptop, words) = dbflux_sync_client::test_support::account();
        let mut rig = Rig::new(world);
        join(&rig, &laptop);
        rig.start();
        let request = match dialog {
            "preview" => Request::Preview,
            "approval" => Request::Approve {
                code: newcomer(&rig),
            },
            _ => Request::ChangeWords {
                words: Secret::new(words),
                seen_by_others: false,
            },
        };
        let flow = rig.ask(request).id;

        let told = turn_off_anyway(&rig);

        assert_left(&rig, &told, flow);
    }
}

#[test]
fn a_dialog_without_an_account_is_left_as_it_is() {
    let mut rig = Rig::new(World::empty());
    rig.start();
    let flow = rig
        .ask(Request::Create {
            server: rig.server(),
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
            name: "mine".to_owned(),
        })
        .id;

    let told = turn_off_anyway(&rig);

    assert_eq!(told.answer(), Answer::Refused(Refused::NoAccount));
    let told = rig.say(flow, Step::WordsWritten);
    assert!(matches!(told.step(flow), FlowStep::AskWords(_)));
}

fn notices(events: &[SyncEvent]) -> Vec<Notice> {
    events
        .iter()
        .filter_map(|event| match event {
            SyncEvent::AccountNotices(notices) => Some(notices.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

fn added_meanwhile(events: &[SyncEvent]) -> Vec<DeviceId> {
    notices(events)
        .into_iter()
        .filter_map(|notice| match notice {
            Notice::AddedMeanwhile { device_id, .. } => Some(device_id),
            _ => None,
        })
        .collect()
}

#[test]
fn a_device_that_two_of_the_decision_report_is_told_once_and_until_it_is_shown() {
    let (mut rig, peer, _) = up_to_date();
    let second = join_machine(&rig.world, &peer.machine);
    let second_id = second.member(&rig.world).device_id;
    rig.sync_now();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    let after = join_machine(&rig.world, &second)
        .member(&rig.world)
        .device_id;

    let mut events = rig.say(flow, revoke_step(&[second_id])).events;
    rig.sync_now();
    events.extend(rig.events());

    assert_eq!(added_meanwhile(&events), [after]);
    assert!(
        events
            .iter()
            .all(|event| !matches!(event, SyncEvent::MayBeInAccount(_)))
    );
    // Saved: a start tells it again until the person has seen it.
    rig.restart();
    let events = rig.events();
    assert_eq!(added_meanwhile(&events), [after]);
    let notice = notices(&events)
        .into_iter()
        .find(|notice| matches!(notice, Notice::AddedMeanwhile { .. }))
        .expect("the notice");
    assert_eq!(rig.ask(Request::NoticeShown(notice)).answer(), Answer::Done);
    rig.restart();
    assert_eq!(added_meanwhile(&rig.events()), Vec::new());
}

#[test]
fn what_the_first_device_added_is_told_while_the_second_still_waits() {
    let (rig, _peer, laptop, third) = with_a_third();
    let (flow, _) = asking(&rig, laptop);
    let after = join_machine(&rig.world, &_peer.machine)
        .member(&rig.world)
        .device_id;
    let posted = std::sync::atomic::AtomicUsize::new(0);
    rig.world.answer_instead(move |request| {
        let entry = request.method == "POST" && request.path == "/v1/identity";
        (entry && posted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0).then(Reply::dropped)
    });

    let told = rig.say(flow, revoke_step(&[third]));

    assert!(!told.closed(flow), "{:?}", told.events);
    assert_eq!(added_meanwhile(&told.events), [after]);
}

#[test]
fn leaving_anyway_names_the_devices_of_a_revocation_that_did_not_end() {
    let (rig, _peer, laptop, third) = with_a_third();
    let (flow, _) = asking(&rig, laptop);
    drop_identity_posts(&rig);
    rig.say(flow, revoke_step(&[third]));

    let mut events = turn_off_anyway(&rig).events;
    events.extend(rig.events());

    let left: Vec<DeviceId> = notices(&events)
        .into_iter()
        .filter_map(|notice| match notice {
            Notice::RevocationLeft { device_id, .. } => Some(device_id),
            _ => None,
        })
        .collect();
    assert_eq!(left, [laptop, third]);
}

#[test]
fn leaving_anyway_names_the_device_an_approval_may_have_added() {
    let (rig, _peer, _) = up_to_date();
    let (flow, _) = cut_while_adding(&rig);
    rig.ask(Request::Cancel(flow));
    let device = rig.state().unfinished_approval.expect("listed");

    let mut events = turn_off_anyway(&rig).events;
    events.extend(rig.events());

    assert!(
        notices(&events).iter().any(|notice| {
            matches!(notice, Notice::ApprovalLeft { device_id, .. } if *device_id == device)
        }),
        "{events:?}"
    );
}

#[test]
fn what_is_unfinished_is_told_when_the_server_cannot_be_asked() {
    let (mut rig, peer, _) = up_to_date();
    let (approval, _) = cut_while_adding(&rig);
    rig.ask(Request::Cancel(approval));
    let device = rig.state().unfinished_approval.expect("listed");
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    drop_identity_posts(&rig);
    rig.say(flow, revoke_step(&[]));
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    rig.restart();

    assert_eq!(rig.status(), Status::Offline);
    let listed = [FlowKind::Revocation, FlowKind::Approval];
    assert_eq!(rig.state().unfinished, listed);
    assert_eq!(rig.state().unfinished_approval, Some(device));
    // Nor does anything that keeps the account from being opened hide it.
    rig.stop();
    rig.keyring.fail(Some(KeyringError::Locked));
    rig.start();
    assert_eq!(rig.state().unfinished, listed);
}

#[test]
fn a_device_the_account_does_not_have_is_refused_with_the_decision() {
    let (rig, peer, device) = up_to_date();
    let laptop = laptop_of(&rig, &peer);
    let (flow, _) = asking(&rig, laptop);
    let unknown = DeviceId::new(uuid::Uuid::new_v4());

    let told = rig.say(flow, revoke_step(&[unknown]));

    assert_eq!(
        told.answer(),
        Answer::Refused(Refused::NotNow),
        "{:?}",
        told.events
    );
    assert_eq!(listed(&rig).len(), 2);
    assert!(listed(&rig).contains(&device) && listed(&rig).contains(&laptop));
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_wipe_reaches_every_device_of_the_decision() {
    for restart in [false, true] {
        let (mut rig, peer, _) = up_to_date();
        let laptop = laptop_of(&rig, &peer);
        let third = join_machine(&rig.world, &peer.machine);
        let third_id = third.member(&rig.world).device_id;
        rig.sync_now();
        let (flow, _) = asking(&rig, laptop);
        if restart {
            drop_identity_posts(&rig);
        }

        rig.say(
            flow,
            Step::Revoke {
                wipe: true,
                also: vec![third_id],
            },
        );
        if restart {
            rig.world.honest_again();
            rig.restart();
        }

        let mut replica = third.replica(&rig.world);
        // It ends at the revocation of this device.
        replica.pull(&mut third.session(&rig.world)).expect("pull");
        let identity = replica.identity().expect("identity");
        for device in [laptop, third_id] {
            let revocation = identity.revocation(&device).expect("revoked");
            assert!(revocation.wipe, "{restart}");
        }
    }
}
