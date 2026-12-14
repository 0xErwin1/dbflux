//! The unlock backoff as pure decisions (C9', F17).

use std::time::{Duration, Instant};

use crate::operator::UNLOCK_FREE_ATTEMPTS;
use crate::operator::unlock::UnlockThrottle;

fn fail_times(throttle: &mut UnlockThrottle, uid: u32, times: u32, at: Instant) {
    for _ in 0..times {
        throttle.record_failure(uid, at);
    }
}

#[test]
fn the_free_attempts_are_never_made_to_wait() {
    let mut throttle = UnlockThrottle::default();
    let now = Instant::now();

    fail_times(&mut throttle, 7, UNLOCK_FREE_ATTEMPTS - 1, now);

    assert_eq!(throttle.wait_remaining(7, now), None);
}

#[test]
fn the_failure_after_the_free_attempts_starts_a_backoff_that_runs_out() {
    let mut throttle = UnlockThrottle::default();
    let now = Instant::now();

    fail_times(&mut throttle, 7, UNLOCK_FREE_ATTEMPTS, now);

    assert_eq!(
        throttle.wait_remaining(7, now),
        Some(Duration::from_secs(2))
    );
    assert_eq!(
        throttle.wait_remaining(7, now + Duration::from_millis(1500)),
        Some(Duration::from_millis(500))
    );
    assert_eq!(
        throttle.wait_remaining(7, now + Duration::from_secs(2)),
        None,
        "the wait is over once its delay has passed"
    );
}

#[test]
fn every_further_failure_doubles_the_wait_up_to_the_cap() {
    let mut throttle = UnlockThrottle::default();
    let now = Instant::now();

    fail_times(&mut throttle, 7, UNLOCK_FREE_ATTEMPTS + 1, now);
    assert_eq!(
        throttle.wait_remaining(7, now),
        Some(Duration::from_secs(4))
    );

    fail_times(&mut throttle, 7, 40, now);
    assert_eq!(
        throttle.wait_remaining(7, now),
        Some(Duration::from_secs(300)),
        "a forgotten passphrase costs five minutes a try, never more"
    );
}

#[test]
fn a_verified_passphrase_clears_the_run_and_other_uids_are_untouched() {
    let mut throttle = UnlockThrottle::default();
    let now = Instant::now();
    fail_times(&mut throttle, 7, UNLOCK_FREE_ATTEMPTS, now);
    fail_times(&mut throttle, 8, UNLOCK_FREE_ATTEMPTS, now);

    throttle.record_success(7);

    assert_eq!(throttle.wait_remaining(7, now), None);
    assert!(throttle.wait_remaining(8, now).is_some());
    assert_eq!(
        throttle.record_failure(7, now),
        1,
        "the count starts over after a success"
    );
}

#[test]
fn the_passphrase_type_the_unlock_carries_is_zeroized_on_drop() {
    fn zeroizes_on_drop<T: zeroize::ZeroizeOnDrop>() {}
    zeroizes_on_drop::<crate::store::Passphrase>();
}
