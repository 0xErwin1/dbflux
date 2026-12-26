//! A flow believes only what belongs to the member of its store.

use super::*;
use crate::{
    flow::{
        approve, change, leave, revoke,
        rotate::{Scope, resumed, start},
        wrap::wrap_missing,
    },
    test_support::Reply,
};

#[test]
fn a_rotation_ends_only_on_what_the_member_of_its_store_read() {
    let (world, laptop, _) = account();
    let (elsewhere, other, _) = account();
    let space = world.space_of();
    let mut rotating = start(
        laptop.host(&world),
        Scope::Space(space),
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    let saved = laptop.flows.json();
    let replicas = [
        (other.replica(&elsewhere), other.session(&elsewhere)),
        (laptop.replica(&world), other.session(&elsewhere)),
        (other.replica(&elsewhere), laptop.session(&world)),
    ];

    for (mut replica, mut session) in replicas {
        let ran = rotating.run(&mut replica, &mut session, |_| {});
        let wrapped = wrap_missing(&laptop.host(&world), &mut replica, &mut session);

        assert_eq!(ran, Err(FlowError::NotMember));
        assert_eq!(wrapped, Err(FlowError::NotMember));
        assert_eq!(laptop.flows.json(), saved);
    }
    assert!(resumed(laptop.host(&world)).unwrap().is_some());
}

#[test]
fn a_rotation_is_not_saved_from_the_spaces_of_another_account() {
    let (world, laptop, _) = account();
    let (elsewhere, other, _) = account();
    let saved = laptop.flows.json();

    let started = start(
        laptop.host(&world),
        Scope::Account,
        &mut other.replica(&elsewhere),
        &mut other.session(&elsewhere),
    )
    .map(|_| ());

    assert_eq!(started, Err(FlowError::NotMember));
    assert_eq!(laptop.flows.json(), saved);
}

/// The store gets another member between the two reads of `resumed`.
#[test]
fn a_change_is_resumed_only_for_the_member_it_was_looked_up_for() {
    let (world, laptop, words) = account();
    let shown = match change::start(
        laptop.host(&world),
        &words,
        false,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap()
    {
        change::Start::Ready(shown) => shown,
        other => panic!("{other:?}"),
    };
    let new = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&new, check.positions());
    let mut changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/identity" if request.method == "POST" => Reply::dropped(),
        _ => reply,
    });
    changing
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();
    world.honest_again();
    drop(changing);
    assert!(laptop.host(&world).saved().unwrap().change.is_some());

    let flows = laptop.flows.clone();
    let host = stale_host(&world, &laptop, 0, move || {
        let base = flows.load().unwrap();
        let mut saved = base.clone();
        saved.member.as_mut().unwrap().device_id = DeviceId::new(uuid::Uuid::new_v4());
        flows.save(&base, &saved).unwrap();
    });

    let found = change::resumed(host).map(|_| ());

    assert_eq!(found, Err(FlowError::NotMember));
}

/// A laptop with a phone, and another account that is none of theirs.
struct Two {
    world: World,
    laptop: Machine,
    phone: Machine,
    words: String,
    elsewhere: World,
    other: Machine,
}

impl Two {
    fn new() -> Self {
        let (world, laptop, words) = account();
        let phone = super::join(&world, &laptop);
        let (elsewhere, other, _) = account();

        Self {
            world,
            laptop,
            phone,
            words,
            elsewhere,
            other,
        }
    }

    /// Runs `call` with each pair that is not the laptop's own: it is refused
    /// before anything is asked of a server or saved.
    fn refuses(
        &self,
        mut call: impl FnMut(&mut Replica<MemoryStore>, &mut Session) -> Result<(), FlowError>,
    ) {
        let (world, laptop) = (&self.world, &self.laptop);
        let (elsewhere, other) = (&self.elsewhere, &self.other);
        let pairs = [
            (other.replica(elsewhere), other.session(elsewhere)),
            (laptop.replica(world), other.session(elsewhere)),
            (other.replica(elsewhere), laptop.session(world)),
            // Another device of the same account.
            (laptop.replica(world), self.phone.session(world)),
            (self.phone.replica(world), laptop.session(world)),
        ];

        for (at, (mut replica, mut session)) in pairs.into_iter().enumerate() {
            let saved = laptop.flows.json();
            let asked = (world.server.seen().len(), elsewhere.server.seen().len());

            let done = call(&mut replica, &mut session);

            assert_eq!(done, Err(FlowError::NotMember), "pair {at}");
            assert_eq!(laptop.flows.json(), saved, "pair {at}");
            assert_eq!(
                (world.server.seen().len(), elsewhere.server.seen().len()),
                asked,
                "pair {at}"
            );
        }
    }
}

#[test]
fn a_change_of_the_words_starts_and_runs_only_with_the_members_own() {
    let two = Two::new();
    let (world, laptop) = (&two.world, &two.laptop);
    two.refuses(|replica, session| {
        change::start(laptop.host(world), &two.words, false, replica, session).map(drop)
    });
    let change::Start::Ready(shown) = change::start(
        laptop.host(world),
        &two.words,
        false,
        &mut laptop.replica(world),
        &mut laptop.session(world),
    )
    .unwrap() else {
        panic!("expected new words");
    };
    let new = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&new, check.positions());
    let mut changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();

    two.refuses(|replica, session| changing.run(replica, session).map(drop));
}

#[test]
fn a_revocation_starts_and_runs_only_with_the_members_own() {
    let two = Two::new();
    let (world, laptop) = (&two.world, &two.laptop);
    let target = two.phone.member(world).device_id;
    two.refuses(|replica, session| {
        revoke::start(laptop.host(world), target, replica, session).map(drop)
    });
    let mut revoking = revoke::start(
        laptop.host(world),
        target,
        &mut laptop.replica(world),
        &mut laptop.session(world),
    )
    .unwrap()
    .revoke(false)
    .unwrap();

    two.refuses(|replica, session| revoking.run(replica, session).map(drop));
}

#[test]
fn sync_is_turned_off_only_with_the_members_own() {
    let two = Two::new();

    two.refuses(|replica, session| {
        leave::turn_off(two.laptop.host(&two.world), replica, session).map(drop)
    });
}

/// A server of another account says it has no request and no place for a reply,
/// which would end the approval that is saved.
#[test]
fn an_approval_goes_on_only_with_the_members_own() {
    for reply_kept in [false, true] {
        let two = Two::new();
        let (world, laptop) = (&two.world, &two.laptop);
        let (_request, code) = requesting(world, &Machine::default());
        let mut adding = comparing(world, laptop, &code).codes_match();
        world.tamper(move |_, request, reply| {
            let cut = match reply_kept {
                true => request.path.ends_with("/reply") && request.method == "PUT",
                false => request.path.ends_with("/key-wraps") && request.method == "POST",
            };
            if cut { Reply::dropped() } else { reply }
        });
        adding
            .run(&mut laptop.replica(world), &mut laptop.session(world))
            .unwrap_err();
        world.honest_again();
        assert!(laptop.host(world).saved().unwrap().approval().is_some());

        two.refuses(|replica, session| adding.run(replica, session).map(drop));
        let saved = laptop.flows.json();
        for mut session in [two.other.session(&two.elsewhere), two.phone.session(world)] {
            let started = approve::start(laptop.host(world), &mut session, &code).map(drop);
            assert_eq!(started, Err(FlowError::NotMember), "{reply_kept}");
            assert_eq!(laptop.flows.json(), saved, "{reply_kept}");
        }
        assert!(
            two.elsewhere
                .server
                .seen()
                .iter()
                .all(|request| { !request.path.contains("/enrollments/") })
        );
    }
}
