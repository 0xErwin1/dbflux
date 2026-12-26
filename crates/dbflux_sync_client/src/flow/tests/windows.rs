//! Two windows of the application on one store.

use dbflux_sync_crypto::DeviceKeys;
use uuid::Uuid;

use super::*;
use crate::{
    Remedy,
    flow::{
        recover,
        resume::{Resumed, resume},
    },
    test_support::Reply,
};

#[test]
fn a_reply_is_not_kept_over_the_approval_of_another_device() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let before = devices(&world);
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    let flows = laptop.flows.clone();
    let other = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(Uuid::new_v4()));
    let other_id = other.device_id;
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path.ends_with("/key-wraps") {
            let base = flows.load().unwrap();
            let mut saved = base.clone();
            saved.approval.as_mut().unwrap().device = other.clone();
            flows.save(&base, &saved).unwrap();
        }
        reply
    });

    let error = adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();

    // Both devices are named: the one of the record, and the one this window
    // had added by then.
    let mine = devices(&world)
        .into_iter()
        .find(|device| !before.contains(device))
        .unwrap();
    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(other_id),
            also: Some(mine),
        }
    );
    assert!(world.state().enrolling.replies.is_empty());
}

#[test]
fn resume_goes_on_from_what_the_last_window_saved() {
    let (world, _, words) = account();
    let world = Arc::new(world);
    let new = Machine::default();
    let mut flow = recover::start(new.host(&world), EMAIL, &words).unwrap();
    world.cut_after(0, false);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    let (behind, copy) = (world.clone(), new.copy.clone());
    let host = stale_host(&world, &new, 0, move || {
        behind.tamper(|_, request, reply| match request.path.as_str() {
            "/v1/identity" if request.method == "POST" => Reply::dropped(),
            _ => reply,
        });
        flow.run(&copy).map(|_| ()).unwrap_err();
        behind.honest_again();
    });

    let Resumed::Recover(flow) = resume(host, &new.copy).unwrap() else {
        panic!("expected a recovery to resume");
    };

    let added = flow.abandon(&new.copy).unwrap().unwrap();
    assert!(devices(&world).contains(&added));
}

#[test]
fn resume_finds_the_member_that_the_last_window_made() {
    let (world, _, words) = account();
    let world = Arc::new(world);
    let new = Machine::default();
    let mut flow = recover::start(new.host(&world), EMAIL, &words).unwrap();
    world.cut_after(0, false);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    let copy = new.copy.clone();
    let host = stale_host(&world, &new, 0, move || {
        flow.run(&copy).unwrap();
    });

    let resumed = resume(host, &new.copy).unwrap();

    assert!(matches!(resumed, Resumed::Member(_)), "{resumed:?}");
}

#[test]
fn a_copy_that_could_not_be_read_is_tried_again() {
    let error = FlowError::Open(crate::OpenError::Store(StoreError::Failed(
        "disk busy".to_owned(),
    )));

    assert_eq!(error.remedy(), Remedy::TryAgain);
}

/// The answer of `add_device` is lost and another window replaces the record.
#[test]
fn both_devices_are_named_when_the_answer_of_an_addition_was_lost() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let before = devices(&world);
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    let flows = laptop.flows.clone();
    let other = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(Uuid::new_v4()));
    let other_id = other.device_id;
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            let base = flows.load().unwrap();
            let mut saved = base.clone();
            saved.approval.as_mut().unwrap().device = other.clone();
            flows.save(&base, &saved).unwrap();
            return Reply::dropped();
        }
        reply
    });
    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();
    world.honest_again();
    let mine = devices(&world)
        .into_iter()
        .find(|device| !before.contains(device))
        .unwrap();

    let error = adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();

    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(other_id),
            also: Some(mine),
        }
    );
}
