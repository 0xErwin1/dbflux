//! The token bucket behind the per-uid request-rate limit (C11, F10).

use std::time::{Duration, Instant};

use crate::operator::limits::RequestRates;

#[test]
fn a_fresh_bucket_serves_its_whole_burst_and_then_refuses() {
    let mut rates = RequestRates::new(3, 1);
    let now = Instant::now();

    assert!(rates.try_take(7, now));
    assert!(rates.try_take(7, now));
    assert!(rates.try_take(7, now));
    assert!(!rates.try_take(7, now), "the fourth request has no token");
}

#[test]
fn the_bucket_refills_at_its_rate_and_never_past_its_capacity() {
    let mut rates = RequestRates::new(2, 10);
    let start = Instant::now();
    assert!(rates.try_take(7, start));
    assert!(rates.try_take(7, start));
    assert!(!rates.try_take(7, start));

    // 100 ms at ten tokens a second is one token.
    let later = start + Duration::from_millis(100);
    assert!(rates.try_take(7, later));
    assert!(!rates.try_take(7, later));

    // A long silence refills to the capacity, not beyond it.
    let much_later = later + Duration::from_secs(3600);
    assert!(rates.try_take(7, much_later));
    assert!(rates.try_take(7, much_later));
    assert!(!rates.try_take(7, much_later));
}

#[test]
fn each_uid_has_its_own_bucket() {
    let mut rates = RequestRates::new(1, 1);
    let now = Instant::now();

    assert!(rates.try_take(1, now));
    assert!(!rates.try_take(1, now));
    assert!(rates.try_take(2, now), "another uid's bucket is untouched");
}

#[test]
fn the_wait_names_when_a_token_returns() {
    let mut rates = RequestRates::new(1, 2);
    let now = Instant::now();
    assert!(rates.try_take(1, now));
    assert!(!rates.try_take(1, now));

    assert_eq!(rates.retry_after(1), Duration::from_millis(500));
}
