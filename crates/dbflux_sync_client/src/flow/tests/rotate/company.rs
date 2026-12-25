//! Walks in which another device does several things at once, at any pull of a
//! rotation. The seed is fixed, so a failure is met again.

use std::sync::atomic::AtomicBool;

use super::{
    super::change::{answered_words, begin as change, run as run_change},
    *,
};
use crate::flow::change::Start;

const WALKS: u64 = 16;

fn random(seed: &mut u64, below: u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;

    *seed % below
}

/// One thing the other device does. `words` follows the account.
fn act(world: &World, phone: &Machine, action: u64, body: &str, words: &mut String) {
    let writer = || Writer::of(world, phone);

    match action {
        0 => writer().write(world, &[("one", Write::Body(body.as_bytes()))]),
        1 => writer().write(world, &[("three", Write::Delete)]),
        2 => writer().write(world, &[(body, Write::Body(b"added"))]),
        3 => {
            rotate(world, phone).unwrap();
        }
        4 => {
            let Start::Ready(shown) = change(world, phone, words, true).unwrap() else {
                panic!("expected new words");
            };
            let (mut changing, new) = answered_words(shown);
            run_change(world, phone, &mut changing).unwrap();
            changing.close().unwrap();
            *words = new;
        }
        _ => {
            join(world, phone);
        }
    }
}

fn walk(number: u64, pull: usize, actions: Vec<u64>) {
    let context = format!("walk {number}, pull {pull}, actions {actions:?}");
    let (world, laptop, words, _) = filled();
    let phone = Arc::new(join(&world, &laptop));
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
    let held = Arc::new(Mutex::new(read(&world, &laptop)));
    let words = Arc::new(Mutex::new(words));
    let world = Arc::new(world);
    let (other, device) = (Arc::clone(&world), Arc::clone(&phone));
    let (after, newest) = (Arc::clone(&held), Arc::clone(&words));
    let at = context.clone();
    let ran = Arc::new(AtomicBool::new(false));
    let acted = Arc::clone(&ran);
    let copy = HookedCopy::new(laptop.copy.clone(), At::Append(pull), move || {
        acted.store(true, Ordering::SeqCst);
        for (step, action) in actions.into_iter().enumerate() {
            let body = format!("{at} {step}");
            act(&other, &device, action, &body, &mut newest.lock().unwrap());
        }
        *after.lock().unwrap() = read(&other, &device);
    });
    let mut replica = laptop
        .host(&world)
        .replica(laptop.member(&world), copy)
        .unwrap();

    let done = rotating.run(&mut replica, &mut laptop.session(&world), |_| {});

    assert!(ran.load(Ordering::SeqCst), "nothing was done: {context}");
    assert_eq!(done, Ok(Rotated::default()), "{context}");
    // A change of the words after the run ended leaves a rotation of its own.
    for machine in [&laptop, &phone] {
        if let Some(mut due) = pending(&world, machine) {
            assert_eq!(
                run(&world, machine, &mut due),
                Ok(Rotated::default()),
                "{context}"
            );
        }
    }
    let held = held.lock().unwrap().clone();
    assert!(held.values().all(Option::is_some), "{context}");
    assert_rotated(&world, &laptop, &before, &held, &context);
    assert_eq!(read(&world, &phone), held, "{context}");
    let recovered = Machine::default();
    let recovery =
        crate::flow::recover::start(recovered.host(&world), EMAIL, &words.lock().unwrap())
            .unwrap()
            .run(&recovered.copy)
            .unwrap();
    assert_eq!(recovery.unopened, Vec::new(), "{context}");
    assert_eq!(read(&world, &recovered), held, "{context}");
}

#[test]
fn walks_in_company_lose_nothing() {
    let mut seed = 0x9e37_79b9_7f4a_7c15;

    for number in 0..WALKS {
        let pull = usize::try_from(random(&mut seed, 7)).unwrap();
        let actions = (0..=random(&mut seed, 5))
            .map(|_| random(&mut seed, 6))
            .collect();
        walk(number, pull, actions);
    }
}
