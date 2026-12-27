//! A value of an approval that is over, and one that fails late.

use super::*;
use crate::flow::Notice;

fn refuse_wraps(world: &World) {
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
}

/// A run that saved its record and did not reach the server.
fn stopped_before_the_addition(world: &World, laptop: &Machine, adding: &mut Adding) {
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/identity" if request.method == "GET" => reply,
        "/v1/identity" => Reply::error(503, "busy"),
        _ => reply,
    });
    run(world, laptop, adding).unwrap_err();
    // The addition did not arrive.
    world.honest_again();
}

#[test]
fn an_approval_that_was_closed_is_not_taken_up_again() {
    for ran_before in [true, false] {
        let (world, laptop, _) = account();
        let (_request, code) = requesting(&world, &Machine::default());
        let mut adding = comparing(&world, &laptop, &code).codes_match();
        let mut other_window = comparing(&world, &laptop, &code).codes_match();
        let first = match ran_before {
            true => &mut adding,
            false => &mut other_window,
        };
        refuse_wraps(&world);
        run(&world, &laptop, first).unwrap_err();
        world.honest_again();
        close(&laptop.host(&world)).unwrap().unwrap();
        let (saved, added) = (laptop.flows.json(), posts(&world, "/v1/identity"));

        let error = run(&world, &laptop, &mut adding).unwrap_err();

        assert_eq!(
            error,
            FlowError::ApprovalStopped,
            "ran before: {ran_before}"
        );
        assert_eq!(laptop.flows.json(), saved);
        assert_eq!(posts(&world, "/v1/identity"), added);
        assert!(world.state().enrolling.replies.is_empty());
    }
}

#[test]
fn an_approval_that_a_second_device_stopped_is_not_taken_up_again() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    stopped_before_the_addition(&world, &laptop, &mut adding);
    other_request(&world, &code);
    run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap_err();
    let added = devices(&world);

    let error = run(&world, &laptop, &mut adding).unwrap_err();

    assert_eq!(error, FlowError::ApprovalStopped);
    assert_eq!(devices(&world), added);
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

/// While the reply of one approval is on its way, another window closes it and
/// confirms another device under the same code.
#[test]
fn a_late_failure_ends_only_its_own_approval() {
    for refusal in [(404, "not_found"), (409, "already_exists")] {
        let (world, laptop, _) = account();
        let (_request, code) = requesting(&world, &Machine::default());
        let mut adding = comparing(&world, &laptop, &code).codes_match();
        let successor = DeviceKeys::generate()
            .unwrap()
            .entry(DeviceId::new(Uuid::new_v4()));
        let successor_id = successor.device_id;
        let host = laptop.host(&world);
        let before = devices(&world);
        world.tamper(move |state, request, reply| {
            if request.method != "PUT" || !request.path.ends_with("/reply") {
                return reply;
            }
            let mut record = None;
            host.update(|saved| {
                record = saved.approval.clone();
                Ok(())
            })
            .unwrap();
            close(&host).unwrap();
            let mut record = record.unwrap();
            record.device = successor.clone();
            record.reply = None;
            host.update(|saved| {
                saved.approval = Some(record.clone());
                Ok(())
            })
            .unwrap();
            // The server holds another reply than the one on its way.
            let theirs = state.enrolling.requests.values().next().unwrap().clone();
            for kept in state.enrolling.replies.values_mut() {
                *kept = theirs.clone();
            }
            Reply::error(refusal.0, refusal.1)
        });

        let error = run(&world, &laptop, &mut adding).unwrap_err();

        assert!(
            matches!(
                error,
                FlowError::Expired { added: Some(_) }
                    | FlowError::AnsweredByOther { added: Some(_), .. }
            ),
            "{refusal:?}: {error:?}"
        );
        let saved = laptop.host(&world).saved().unwrap();
        let own = devices(&world)
            .into_iter()
            .find(|device| !before.contains(device))
            .unwrap();
        assert!(matches!(
            saved.notices(),
            [Notice::ApprovalExpired { device_id, .. } | Notice::AnsweredByOther { device_id, .. }]
                if *device_id == own
        ));
        let held = saved.approval();
        assert_eq!(held.map(|(_, device)| device), Some(successor_id));
    }
}

#[test]
fn an_approval_stopped_by_closing_another_asks_for_the_code_again() {
    let (world, laptop, _) = account();
    let (_first, code) = requesting(&world, &Machine::default());
    let (_second, other) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &other).codes_match(),
    )
    .unwrap();
    let error = run(&world, &laptop, &mut adding).unwrap_err();
    assert_eq!(error, FlowError::ApprovalPending);
    close(&laptop.host(&world)).unwrap().unwrap();

    let error = run(&world, &laptop, &mut adding).unwrap_err();

    assert_eq!(error.remedy(), Remedy::EnterAgain, "{error:?}");
    run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap();
}

#[test]
fn an_approval_closed_while_it_runs_asks_for_the_code_again() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    let host = laptop.host(&world);
    world.tamper(move |_, request, reply| {
        if request.path.ends_with("/key-wraps") && request.method == "POST" {
            close(&host).unwrap();
        }
        reply
    });

    let error = run(&world, &laptop, &mut adding).unwrap_err();

    assert_eq!(error, FlowError::ApprovalStopped);
    assert!(world.state().enrolling.replies.is_empty());
}

#[test]
fn closing_names_the_device_of_the_approval_it_ended() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap();
    let flows = laptop.flows.clone();
    let successor = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(Uuid::new_v4()));
    let successor_id = successor.device_id;
    // Another window replaces the approval between the read and the save.
    let host = stale_host(&world, &laptop, 0, move || {
        let base = flows.load().unwrap();
        let mut saved = base.clone();
        saved.approval.as_mut().unwrap().device = successor.clone();
        flows.save(&base, &saved).unwrap();
    });

    let named = close(&host).unwrap();

    assert_eq!(named, Some(successor_id));
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

/// An old comparison is about an approval that is over, not about the one that
/// was started since under the same code.
#[test]
fn an_old_comparison_does_not_end_the_approval_that_followed() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let old = comparing(&world, &laptop, &code);
    let mut first = comparing(&world, &laptop, &code).codes_match();
    refuse_wraps(&world);
    run(&world, &laptop, &mut first).unwrap_err();
    close(&laptop.host(&world)).unwrap().unwrap();
    let mut second = comparing(&world, &laptop, &code).codes_match();
    run(&world, &laptop, &mut second).unwrap_err();
    world.honest_again();
    let saved = laptop.flows.json();

    assert_eq!(old.codes_differ(), Ok(None));

    assert_eq!(laptop.flows.json(), saved);
    run(&world, &laptop, &mut second).unwrap();
}

/// A store that fails must not ask the person to try again for nothing.
#[test]
fn codes_that_differ_after_the_approval_ended_save_nothing() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let never_saved = comparing(&world, &laptop, &code);
    let old = comparing(&world, &laptop, &code);
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    refuse_wraps(&world);
    run(&world, &laptop, &mut adding).unwrap_err();
    close(&laptop.host(&world)).unwrap().unwrap();
    laptop.flows.fail_saves_after(Some(0));

    assert_eq!(old.codes_differ(), Ok(None));
    assert_eq!(never_saved.codes_differ(), Ok(None));
}

#[test]
fn codes_that_differ_are_refused_to_another_member() {
    let (world, laptop, _) = account();
    let (_, other, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let compare = comparing(&world, &laptop, &code);
    let mut theirs = other.flows.load().unwrap();
    theirs.origin = Some(world.client.origin().clone());
    laptop
        .flows
        .save(&laptop.flows.load().unwrap(), &theirs)
        .unwrap();
    let saved = laptop.flows.json();

    assert_eq!(compare.codes_differ(), Err(FlowError::NotMember));
    assert_eq!(laptop.flows.json(), saved);
}
