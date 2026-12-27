use std::time::Instant;

use dbflux_sync_client::{
    flow::join::{self, JoinRequest},
    test_support::{Machine, MemoryStore, Reply, account},
};
use dbflux_sync_protocol::{DeviceId, DeviceName, DeviceSystem};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

/// A new device that shows a code and waits.
fn newcomer(rig: &Rig) -> (JoinRequest, Secret, String, Machine) {
    let machine = Machine::default();
    let now = Instant::now();
    let name = DeviceName::new("thinkpad").expect("name");
    let mut request = join::start(
        machine.host(&rig.world),
        name,
        DeviceSystem::Linux,
        now,
        &MemoryStore::default(),
    )
    .expect("join");
    request.send(now).expect("send");
    let (code, check) = request.codes().expect("codes");

    (request, code.into(), check.to_string(), machine)
}

fn comparing(rig: &Rig, code: &Secret) -> RequestId {
    let told = rig.ask(Request::Approve { code: code.clone() });
    assert_eq!(told.answer(), Answer::Done);
    assert!(matches!(told.step(told.id), FlowStep::Compare { .. }));

    told.id
}

fn cut_while_adding(rig: &Rig, code: &Secret) -> RequestId {
    let flow = comparing(rig, code);
    rig.world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/reply")).then(Reply::dropped)
    });
    let told = rig.say(flow, Step::CodesMatch);
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(matches!(told.step(flow), FlowStep::Working));
    rig.world.honest_again();

    flow
}

fn may_be_in_account(told: &Told) -> Option<DeviceId> {
    told.events.iter().find_map(|event| match event {
        SyncEvent::MayBeInAccount(device) => Some(*device),
        _ => None,
    })
}

#[test]
fn an_approval_compares_adds_and_shows_the_new_code() {
    let (rig, _peer, _) = up_to_date();
    let (_request, code, check, _machine) = newcomer(&rig);

    let told = rig.ask(Request::Approve { code: code.clone() });

    let FlowStep::Compare {
        name,
        system,
        check: shown,
    } = told.step(told.id)
    else {
        panic!("expected a comparison: {:?}", told.events);
    };
    assert_eq!((name.as_str(), system), ("thinkpad", DeviceSystem::Linux));
    assert_eq!(shown.expose(), check);
    let flow = told.id;
    // Rounds go on while the person compares.
    rig.save_query("later", "SELECT 2");
    rig.advance(secs(1));
    rig.advance(secs(5));
    assert_eq!(rig.status(), Status::UpToDate);
    assert!(
        rig.ui
            .change_tracking()
            .expect("tracking")
            .snapshot(&[])
            .expect("snapshot")
            .pending
            .is_empty()
    );

    let told = rig.say(flow, Step::CodesMatch);

    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::Added {
        device, unopened, ..
    } = told.step(flow)
    else {
        panic!("expected the new code: {:?}", told.events);
    };
    assert_eq!(unopened, 0);
    let added = rig
        .state()
        .devices
        .into_iter()
        .find(|held| held.id == device)
        .expect("listed");
    assert_eq!(added.name.as_deref(), Some("thinkpad"));

    let told = rig.ask(Request::Cancel(flow));
    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(may_be_in_account(&told), None);
    rig.advance(secs(60));
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_code_that_is_no_good_opens_nothing() {
    let (rig, _peer, _) = up_to_date();

    let told = rig.ask(Request::Approve {
        code: Secret::new("nope"),
    });
    assert_eq!(told.answer(), Answer::Failed(Reason::BadCode));
    assert!(told.steps(told.id).is_empty());

    let (request, code, _, _) = newcomer(&rig);
    drop(request);
    rig.world.answer_instead(|request| {
        request
            .path
            .ends_with("/request")
            .then(|| Reply::error(404, "not_found"))
    });
    let told = rig.ask(Request::Approve { code });
    assert_eq!(told.answer(), Answer::Failed(Reason::NoRequest));
    rig.world.honest_again();
}

#[test]
fn codes_that_differ_or_a_cancel_at_the_comparison_add_nothing() {
    let (rig, _peer, _) = up_to_date();
    for cancel in [false, true] {
        let (_request, code, _, _) = newcomer(&rig);
        let flow = comparing(&rig, &code);

        let told = match cancel {
            true => rig.ask(Request::Cancel(flow)),
            false => rig.say(flow, Step::CodesDiffer),
        };

        assert_eq!(told.answer(), Answer::Done);
        assert!(told.closed(flow));
        assert_eq!(may_be_in_account(&told), None);
        rig.advance(secs(60));
        assert_eq!(rig.state().devices.len(), 2);
        assert_eq!(rig.state().unfinished, Vec::new());
    }
}

#[test]
fn an_addition_that_fails_is_tried_again() {
    let (rig, _peer, _) = up_to_date();
    let (_request, code, _, _) = newcomer(&rig);
    let flow = cut_while_adding(&rig, &code);

    let told = rig.say(flow, Step::TryAgain);

    assert_eq!(told.answer(), Answer::Done);
    assert!(matches!(told.step(flow), FlowStep::Added { .. }));
}

#[test]
fn an_approval_left_unfinished_is_told_and_closed_or_taken_up_again() {
    for close in [false, true] {
        let (mut rig, _peer, _) = up_to_date();
        let (_request, code, _, _) = newcomer(&rig);
        let flow = cut_while_adding(&rig, &code);
        let told = rig.ask(Request::Cancel(flow));
        assert!(told.closed(flow));
        rig.restart();
        assert_eq!(rig.state().unfinished, [FlowKind::Approval]);
        let device = rig.state().unfinished_approval.expect("its device");
        let (_other, other, _, _) = newcomer(&rig);
        let told = rig.ask(Request::Approve { code: other });
        assert_eq!(
            told.answer(),
            Answer::Refused(Refused::Unfinished(FlowKind::Approval))
        );

        if close {
            let told = rig.ask(Request::Discard(FlowKind::Approval));
            assert_eq!(told.answer(), Answer::Done);
            assert_eq!(may_be_in_account(&told), Some(device));
        } else {
            // The same code goes on with the reply that was kept.
            let told = rig.ask(Request::Approve { code });
            assert_eq!(told.answer(), Answer::Done);
            assert!(matches!(told.step(told.id), FlowStep::Added { .. }));
            rig.ask(Request::Cancel(told.id));
        }
        rig.advance(secs(60));
        assert_eq!(rig.state().unfinished, Vec::new(), "{close}");
    }
}

#[test]
fn approving_needs_an_account() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();

    let told = rig.ask(Request::Approve {
        code: Secret::new("nope"),
    });

    assert_eq!(told.answer(), Answer::Refused(Refused::NoAccount));
    assert!(rig.tables_of_sync().is_empty());
}

#[test]
fn the_list_of_devices_is_told_as_soon_as_an_approval_ends() {
    let (rig, _peer, _) = up_to_date();
    let (_request, code, _, _) = newcomer(&rig);
    let flow = comparing(&rig, &code);

    let told = rig.say(flow, Step::CodesMatch);

    let listed = told
        .events
        .iter()
        .take_while(|event| !matches!(event, SyncEvent::Answer(..)))
        .filter_map(|event| match event {
            SyncEvent::State(state) => Some(state.devices.len()),
            _ => None,
        })
        .last();
    assert_eq!(listed, Some(3), "{:?}", told.events);
}

#[test]
fn an_approval_that_went_on_is_not_told_as_unfinished() {
    let (mut rig, _peer, _) = up_to_date();
    let (_request, code, _, _) = newcomer(&rig);
    let flow = cut_while_adding(&rig, &code);
    rig.ask(Request::Cancel(flow));
    rig.restart();
    assert_eq!(rig.state().unfinished, [FlowKind::Approval]);

    let told = rig.ask(Request::Approve { code });

    assert!(matches!(told.step(told.id), FlowStep::Added { .. }));
    let state = rig.state();
    assert_eq!(state.unfinished, Vec::new());
    assert_eq!(state.unfinished_approval, None);
}
