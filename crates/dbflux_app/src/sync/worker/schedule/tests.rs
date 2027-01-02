use std::time::{Duration, Instant};

use super::{Schedule, StreamEnd, Wake};

fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// A schedule with its stream open, which then has nothing to do with it.
fn listening(start: Instant) -> Schedule {
    let mut schedule = Schedule::new(start);
    schedule.stream_asked(start);
    schedule.stream_opened(start);
    schedule
}

/// A schedule whose first round ended well at `start`.
fn idle(start: Instant) -> Schedule {
    let mut schedule = listening(start);
    schedule.ran(start, false, false);
    schedule
}

fn next_run(schedule: &mut Schedule, from: Instant) -> Option<Instant> {
    loop {
        match schedule.next()? {
            (at, Wake::Run) => return Some(at),
            (at, Wake::Poll) => schedule.polled(at.max(from)),
            (at, Wake::Look) => schedule.looked(at.max(from)),
            (_, Wake::Join) => schedule.poll_join(None),
            (at, Wake::Listen) => schedule.stream_asked(at),
        }
    }
}

#[test]
fn a_round_is_due_at_start() {
    let start = Instant::now();

    assert_eq!(listening(start).next(), Some((start, Wake::Run)));
}

#[test]
fn after_a_round_the_database_is_checked_every_second_and_a_round_runs_after_30() {
    let start = Instant::now();
    let mut schedule = idle(start);

    assert_eq!(schedule.next(), Some((start + secs(1), Wake::Poll)));
    schedule.polled(start + secs(1));
    assert_eq!(schedule.next(), Some((start + secs(2), Wake::Poll)));
    assert_eq!(next_run(&mut schedule, start), Some(start + secs(30)));
}

#[test]
fn a_round_runs_2_s_after_the_last_write() {
    let start = Instant::now();
    let mut schedule = idle(start);

    schedule.wrote(start + secs(3));
    schedule.wrote(start + secs(4));

    assert_eq!(next_run(&mut schedule, start), Some(start + secs(6)));
}

#[test]
fn writes_that_go_on_wait_at_most_10_s_from_the_first() {
    let start = Instant::now();
    let mut schedule = idle(start);

    for second in 3..=12 {
        schedule.wrote(start + secs(second));
    }

    assert_eq!(next_run(&mut schedule, start), Some(start + secs(13)));
}

#[test]
fn what_is_left_runs_at_once_at_most_10_times_without_progress() {
    let start = Instant::now();
    let mut schedule = listening(start);

    for _ in 0..10 {
        schedule.ran(start, true, false);
        assert_eq!(schedule.next(), Some((start, Wake::Run)));
    }
    schedule.ran(start, true, false);
    assert_eq!(next_run(&mut schedule, start), Some(start + secs(5)));
    schedule.ran(start, true, false);
    assert_eq!(next_run(&mut schedule, start), Some(start + secs(10)));
}

#[test]
fn progress_starts_the_count_of_what_is_left_again() {
    let start = Instant::now();
    let mut schedule = listening(start);

    for round in 0..40 {
        schedule.ran(start, true, round % 10 == 9);
        assert_eq!(schedule.next(), Some((start, Wake::Run)), "round {round}");
    }
}

#[test]
fn a_failure_is_tried_again_after_5_10_20_s_up_to_5_min() {
    let start = Instant::now();
    let mut schedule = idle(start);

    for seconds in [5, 10, 20, 40, 80, 160, 300, 300] {
        schedule.failed(start, None);
        assert_eq!(schedule.next(), Some((start + secs(seconds), Wake::Run)));
    }
}

#[test]
fn what_the_server_asked_is_waited_for() {
    let start = Instant::now();
    let mut schedule = idle(start);

    schedule.failed(start, Some(secs(3000)));
    assert_eq!(schedule.next(), Some((start + secs(3000), Wake::Run)));

    schedule.failed(start, Some(secs(1)));
    assert_eq!(schedule.next(), Some((start + secs(10), Wake::Run)));
}

#[test]
fn a_write_does_not_hurry_the_try_after_a_failure() {
    let start = Instant::now();
    let mut schedule = idle(start);
    schedule.failed(start, None);

    schedule.wrote(start);

    assert_eq!(schedule.next(), Some((start + secs(5), Wake::Run)));
}

#[test]
fn a_round_that_ends_well_starts_the_waits_again() {
    let start = Instant::now();
    let mut schedule = idle(start);
    schedule.failed(start, None);
    schedule.failed(start, None);

    schedule.ran(start, false, false);
    schedule.failed(start, None);

    assert_eq!(schedule.next(), Some((start + secs(5), Wake::Run)));
}

#[test]
fn a_halted_schedule_wakes_for_nothing_until_asked() {
    let start = Instant::now();
    let mut schedule = idle(start);
    schedule.failed(start, None);

    schedule.halt();
    schedule.wrote(start);
    assert_eq!(schedule.next(), None);

    schedule.asked(start + secs(7));
    assert_eq!(schedule.next(), Some((start + secs(7), Wake::Run)));
}

#[test]
fn a_request_of_the_person_tries_at_once_and_starts_the_waits_again() {
    let start = Instant::now();
    let mut schedule = idle(start);
    schedule.failed(start, None);
    schedule.failed(start, None);

    schedule.asked(start);
    assert_eq!(schedule.next(), Some((start, Wake::Run)));
    schedule.failed(start, None);
    assert_eq!(schedule.next(), Some((start + secs(5), Wake::Run)));
}

#[test]
fn a_lock_held_elsewhere_is_tried_every_10_s() {
    let start = Instant::now();
    let mut schedule = listening(start);

    for _ in 0..3 {
        schedule.locked_out(start);
        assert_eq!(schedule.next(), Some((start + secs(10), Wake::Run)));
    }
}

#[test]
fn a_schedule_that_watches_looks_every_10_s_until_asked() {
    let start = Instant::now();
    let mut schedule = listening(start);

    schedule.watch(start);
    assert_eq!(schedule.next(), Some((start + secs(10), Wake::Look)));
    schedule.looked(start + secs(10));
    assert_eq!(schedule.next(), Some((start + secs(20), Wake::Look)));

    schedule.asked(start + secs(11));
    assert_eq!(schedule.next(), Some((start + secs(11), Wake::Run)));
    schedule.ran(start + secs(11), false, false);
    assert_eq!(next_run(&mut schedule, start), Some(start + secs(41)));
}

#[test]
fn a_request_of_the_person_starts_the_count_of_what_is_left_again() {
    let start = Instant::now();
    let mut schedule = listening(start);
    for _ in 0..11 {
        schedule.ran(start, true, false);
    }

    schedule.asked(start);
    schedule.ran(start, true, false);

    assert_eq!(schedule.next(), Some((start, Wake::Run)));
}

#[test]
fn a_flow_that_waits_is_tried_again_with_the_waits_of_a_failure() {
    let start = Instant::now();
    let mut schedule = listening(start);

    for seconds in [5, 10, 20] {
        schedule.flows_wait(start, true);
        schedule.ran(start, false, false);

        assert!(!schedule.flows_are_due(start + secs(seconds - 1)));
        assert!(schedule.flows_are_due(start + secs(seconds)));
        assert_eq!(next_run(&mut schedule, start), Some(start + secs(seconds)));
    }

    schedule.flows_wait(start, false);
    schedule.ran(start, false, false);

    assert!(!schedule.flows_are_due(start + secs(3600)));
    assert_eq!(next_run(&mut schedule, start), Some(start + secs(30)));
}

#[test]
fn a_flow_that_waits_does_not_hurry_the_try_after_a_failure() {
    let start = Instant::now();
    let mut schedule = idle(start);
    schedule.flows_wait(start, true);
    let now = start + secs(6);

    schedule.failed(now, Some(secs(600)));

    assert_eq!(schedule.next(), Some((now + secs(600), Wake::Run)));
}

#[test]
fn a_join_poll_is_kept_through_a_halt_and_goes_before_due_rounds() {
    let start = Instant::now();
    let mut schedule = listening(start);
    schedule.poll_join(Some(start + Duration::from_secs(2)));
    schedule.halt();

    assert_eq!(
        schedule.next(),
        Some((start + Duration::from_secs(2), Wake::Join))
    );
    assert!(!schedule.join_is_due(start));
    schedule.asked(start);
    assert!(schedule.join_is_due(start + Duration::from_secs(5)));
    schedule.poll_join(None);
    assert_eq!(schedule.next(), Some((start, Wake::Run)));
}

/// Of a schedule whose stream is not open.
fn stream_due(schedule: &Schedule) -> Option<Instant> {
    match schedule.next() {
        Some((at, Wake::Listen)) => Some(at),
        _ => None,
    }
}

#[test]
fn a_stream_is_asked_for_once_a_round_ended_well_and_runs_one_when_it_opens() {
    let start = Instant::now();
    let mut schedule = Schedule::new(start);
    assert_eq!(schedule.next(), Some((start, Wake::Run)));
    schedule.ran(start, false, false);
    assert_eq!(schedule.next(), Some((start, Wake::Listen)));

    schedule.stream_asked(start);
    assert_eq!(schedule.next(), Some((start + secs(1), Wake::Poll)));
    schedule.stream_opened(start);

    assert_eq!(schedule.next(), Some((start, Wake::Run)));
}

#[test]
fn a_stream_that_told_something_is_opened_again_at_once_but_2_s_after_the_last() {
    let start = Instant::now();

    for (ended, again) in [(20, 20), (2, 2), (1, 2), (0, 2)] {
        let mut schedule = idle(start);
        schedule.stream_ended(start + secs(ended), StreamEnd::Told);
        schedule.polled(start + secs(60));
        assert_eq!(stream_due(&schedule), Some(start + secs(again)), "{ended}");
    }
}

#[test]
fn a_stream_that_fails_or_ends_at_once_is_asked_for_ever_later() {
    let start = Instant::now();

    for end in [StreamEnd::Failed(None), StreamEnd::Quiet] {
        let mut schedule = idle(start);
        for seconds in [5, 10, 20, 40, 80, 160, 300, 300] {
            schedule.stream_ended(start, end);
            schedule.ran(start + secs(600), false, false);
            assert_eq!(stream_due(&schedule), Some(start + secs(seconds)));
            schedule.stream_asked(start);
        }

        schedule.stream_ended(start + secs(25), StreamEnd::Quiet);
        assert_eq!(stream_due(&schedule), Some(start + secs(25)));
        schedule.stream_asked(start);
        schedule.stream_ended(start, StreamEnd::Failed(Some(secs(70))));
        assert_eq!(stream_due(&schedule), Some(start + secs(70)));
    }
}

#[test]
fn a_stream_does_not_hurry_a_retry_nor_what_makes_no_progress() {
    let start = Instant::now();
    let mut schedule = idle(start);
    schedule.failed(start, Some(secs(50)));
    schedule.stream_ended(start, StreamEnd::Told);
    assert_eq!(schedule.next(), Some((start + secs(50), Wake::Run)));
    schedule.stream_opened(start);
    assert_eq!(schedule.next(), Some((start + secs(50), Wake::Run)));

    let mut schedule = listening(start);
    for _ in 0..11 {
        schedule.ran(start, true, false);
    }
    schedule.stream_opened(start);
    assert_eq!(next_run(&mut schedule, start), Some(start + secs(5)));
}

#[test]
fn a_halted_schedule_opens_no_stream() {
    let start = Instant::now();
    let mut schedule = Schedule::new(start);
    schedule.ran(start, false, false);

    schedule.halt();
    assert_eq!(schedule.next(), None);
    schedule.stream_opened(start);

    assert_eq!(schedule.next(), None);
}

#[test]
fn a_stream_that_is_open_outlives_a_halt() {
    let start = Instant::now();
    let mut schedule = idle(start);

    schedule.halt();
    schedule.account_gone(start);
    schedule.asked(start + secs(5));
    schedule.ran(start + secs(5), false, false);

    assert_eq!(schedule.next(), Some((start + secs(6), Wake::Poll)));
}
