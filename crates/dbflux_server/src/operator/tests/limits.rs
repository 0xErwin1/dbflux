//! The token bucket behind the per-uid request-rate limit (C11, F10).

use std::time::{Duration, Instant};

use crate::operator::limits::{RequestKind, RequestRates, UidRates, retry_millis};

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

#[test]
fn a_drained_request_bucket_still_leaves_the_cancel_allowance() {
    let mut rates = UidRates::new(RequestRates::new(2, 1), RequestRates::new(2, 1));
    let now = Instant::now();
    assert!(rates.try_take(1, RequestKind::Ordinary, now));
    assert!(rates.try_take(1, RequestKind::Ordinary, now));
    assert!(!rates.try_take(1, RequestKind::Ordinary, now));

    assert!(
        rates.try_take(1, RequestKind::Cancel, now),
        "ordinary traffic cannot consume the cancel allowance"
    );
}

#[test]
fn the_cancel_allowance_is_limited_on_its_own() {
    let mut rates = UidRates::new(RequestRates::new(5, 1), RequestRates::new(1, 1));
    let now = Instant::now();
    assert!(rates.try_take(1, RequestKind::Cancel, now));
    assert!(!rates.try_take(1, RequestKind::Cancel, now));
    assert!(
        rates.try_take(1, RequestKind::Ordinary, now),
        "cancels cannot consume the ordinary bucket either"
    );
}

#[test]
fn only_a_cancel_request_draws_on_the_cancel_allowance() {
    use dbflux_ipc::daemon_socket::OperatorOp;

    let cancel = OperatorOp::CancelStatement {
        session_id: "s".to_string(),
    };
    assert_eq!(RequestKind::of(&cancel), RequestKind::Cancel);
    assert_eq!(
        RequestKind::of(&OperatorOp::ListProfiles),
        RequestKind::Ordinary
    );
}

#[test]
fn the_advertised_wait_rounds_up_to_a_whole_millisecond() {
    assert_eq!(retry_millis(Duration::from_micros(19_500)), 20);
    assert_eq!(retry_millis(Duration::from_millis(20)), 20);
    assert_eq!(
        retry_millis(Duration::ZERO),
        1,
        "the advertised wait is never zero"
    );
    assert_eq!(retry_millis(Duration::from_nanos(1)), 1);
}
