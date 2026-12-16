use super::*;

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

#[test]
fn the_schedule_doubles_from_one_second_and_stops_at_a_minute() {
    let mut backoff = Backoff::new(BackoffPolicy::default());

    let delays: Vec<Duration> = (0..9).map(|_| backoff.next_delay()).collect();

    assert_eq!(delays, [1, 2, 4, 8, 16, 32, 60, 60, 60].map(seconds),);
}

#[test]
fn a_reset_starts_the_schedule_over() {
    let mut backoff = Backoff::new(BackoffPolicy::default());
    for _ in 0..5 {
        backoff.next_delay();
    }

    backoff.reset();

    assert_eq!(backoff.failures(), 0);
    assert_eq!(backoff.next_delay(), seconds(1));
}

#[test]
fn a_long_run_of_failures_never_overflows() {
    let mut backoff = Backoff::new(BackoffPolicy::default());

    for _ in 0..200 {
        assert!(backoff.next_delay() <= seconds(60));
    }
    assert_eq!(backoff.next_delay(), seconds(60));
}

#[test]
fn a_custom_policy_is_honoured() {
    let mut backoff = Backoff::new(BackoffPolicy {
        initial: Duration::from_millis(100),
        max: Duration::from_millis(350),
        healthy_after: seconds(5),
    });

    let delays: Vec<Duration> = (0..4).map(|_| backoff.next_delay()).collect();

    assert_eq!(delays, [100, 200, 350, 350].map(Duration::from_millis));
}
