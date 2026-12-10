//! The shutdown sequencer's two promises: a bound per client, and a panic that
//! stays where it happened.

use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use super::*;

/// What the sequencer did to one client: it is a plain value here, so a test can
/// describe a slow, a panicking and a quick client without a database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Quick,
    Slow,
    Panics,
}

/// Records what the sequencer ran, and provides the two steps that do it.
struct Recorder {
    normal: Arc<StdMutex<Vec<Step>>>,
    forced: Arc<StdMutex<Vec<Step>>>,
}

impl Recorder {
    fn new() -> Self {
        Self {
            normal: Arc::new(StdMutex::new(Vec::new())),
            forced: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    fn normal_step(&self) -> impl Fn(Step) -> Teardown + Send + Sync + 'static {
        let runs = Arc::clone(&self.normal);
        move |step: Step| -> Teardown {
            let runs = Arc::clone(&runs);
            Box::pin(async move {
                runs.lock().expect("normal runs").push(step);
                match step {
                    Step::Quick => Ok(()),
                    Step::Slow => {
                        // Longer than the bound the test gives it, so it can only
                        // end by that bound or by the abort.
                        tokio::time::sleep(Duration::from_secs(3600)).await;
                        Ok(())
                    }
                    Step::Panics => panic!("a connection panicked while it was ending"),
                }
            })
        }
    }

    fn forced_step(&self) -> impl Fn(Step) -> Teardown + Send + Sync + 'static {
        let runs = Arc::clone(&self.forced);
        move |step: Step| -> Teardown {
            let runs = Arc::clone(&runs);
            Box::pin(async move {
                runs.lock().expect("forced runs").push(step);
                Ok(())
            })
        }
    }

    fn normal_runs(&self) -> Vec<Step> {
        self.normal.lock().expect("normal runs").clone()
    }

    fn forced_runs(&self) -> Vec<Step> {
        self.forced.lock().expect("forced runs").clone()
    }
}

#[tokio::test]
async fn a_client_that_outlives_its_bound_is_forced_and_the_next_client_still_runs() {
    let recorder = Recorder::new();

    let errors = tear_down_clients(
        vec![
            ("slow".to_string(), Step::Slow),
            ("quick".to_string(), Step::Quick),
        ],
        Duration::from_secs(10),
        Duration::from_millis(50),
        recorder.normal_step(),
        recorder.forced_step(),
    )
    .await;

    assert_eq!(
        recorder.normal_runs(),
        vec![Step::Slow, Step::Quick],
        "every client's own teardown is attempted, in the order given"
    );
    assert_eq!(
        recorder.forced_runs(),
        vec![Step::Slow],
        "the client that ran out of its bound gets the forced step, and it is cancelled there"
    );
    assert_eq!(
        errors.len(),
        1,
        "one failing client is one report: {errors:?}"
    );
    assert!(
        errors[0].starts_with("slow"),
        "the report names the client: {errors:?}"
    );
    assert!(
        errors[0].contains("50ms"),
        "the report says which bound it missed: {errors:?}"
    );
}

#[tokio::test]
async fn a_panicking_teardown_does_not_take_the_other_clients_with_it() {
    let recorder = Recorder::new();

    let errors = tear_down_clients(
        vec![
            ("panics".to_string(), Step::Panics),
            ("quick".to_string(), Step::Quick),
        ],
        Duration::from_secs(10),
        Duration::from_secs(2),
        recorder.normal_step(),
        recorder.forced_step(),
    )
    .await;

    assert_eq!(
        recorder.normal_runs(),
        vec![Step::Panics, Step::Quick],
        "the client after the one that panicked is torn down as usual"
    );
    assert_eq!(
        recorder.forced_runs(),
        vec![Step::Panics],
        "the forced step still runs for the client whose teardown panicked"
    );
    assert_eq!(errors.len(), 1, "the panic is one report: {errors:?}");
    assert!(
        errors[0].starts_with("panics"),
        "the report names the client: {errors:?}"
    );
}

#[tokio::test]
async fn a_client_whose_teardown_fails_is_reported_without_a_forced_step() {
    let forced_runs = Arc::new(StdMutex::new(0_usize));
    let forced_runs_in = Arc::clone(&forced_runs);

    let errors = tear_down_clients(
        vec![("broken".to_string(), ())],
        Duration::from_secs(10),
        Duration::from_secs(2),
        |()| Box::pin(async { Err("the driver refused to disconnect".to_string()) }),
        move |()| {
            let runs = Arc::clone(&forced_runs_in);
            Box::pin(async move {
                *runs.lock().expect("forced runs") += 1;
                Ok(())
            })
        },
    )
    .await;

    assert_eq!(
        errors,
        vec!["broken: the driver refused to disconnect".to_string()]
    );
    assert_eq!(
        *forced_runs.lock().expect("forced runs"),
        0,
        "a teardown that reported its failure is not forced on top of it"
    );
}

#[tokio::test]
async fn a_client_the_overall_bound_never_reaches_is_still_forced_and_reported() {
    let forced_runs = Arc::new(StdMutex::new(Vec::new()));
    let forced_runs_in = Arc::clone(&forced_runs);
    let normal_runs = Arc::new(StdMutex::new(Vec::new()));
    let normal_runs_in = Arc::clone(&normal_runs);

    let errors = tear_down_clients(
        vec![
            ("first".to_string(), Step::Slow),
            ("second".to_string(), Step::Quick),
        ],
        // The whole run is bounded at 40ms, which the first client alone spends.
        Duration::from_millis(40),
        Duration::from_millis(40),
        move |step: Step| {
            let runs = Arc::clone(&normal_runs_in);
            Box::pin(async move {
                runs.lock().expect("normal runs").push(step);
                if step == Step::Slow {
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                }
                Ok(())
            })
        },
        move |step: Step| {
            let runs = Arc::clone(&forced_runs_in);
            Box::pin(async move {
                runs.lock().expect("forced runs").push(step);
                Ok(())
            })
        },
    )
    .await;

    assert_eq!(
        *normal_runs.lock().expect("normal runs"),
        vec![Step::Slow],
        "a client the overall bound no longer reaches is not started"
    );
    assert_eq!(
        *forced_runs.lock().expect("forced runs"),
        vec![Step::Slow, Step::Quick],
        "the forced step never waits, so both clients get it even with no budget left"
    );
    assert_eq!(errors.len(), 2, "both clients are reported: {errors:?}");
    assert!(
        errors[0].starts_with("first") && errors[0].contains("did not finish within"),
        "the first client is reported against the bound it was given: {errors:?}"
    );
    assert!(
        errors[1].starts_with("second") && errors[1].contains("expired"),
        "the second client is reported as never started: {errors:?}"
    );
}

#[tokio::test]
async fn the_per_client_bound_is_two_seconds() {
    // The number is part of what a stop costs an operator, and T10's unit will
    // document it.
    assert_eq!(CLIENT_TEARDOWN_TIMEOUT, Duration::from_secs(2));
}

/// With the production ratio (2 s per client inside 10 s overall, scaled down 20×)
/// six wedged clients spend the overall bound after the fifth. The forced step
/// never blocks, so every one of them still gets it.
#[tokio::test]
async fn six_wedged_clients_all_get_their_forced_step() {
    let recorder = Recorder::new();
    let wedged = || {
        (0..6)
            .map(|index| (format!("client-{index}"), Step::Slow))
            .collect::<Vec<_>>()
    };

    let errors = tear_down_clients(
        wedged(),
        Duration::from_millis(500),
        Duration::from_millis(100),
        recorder.normal_step(),
        recorder.forced_step(),
    )
    .await;

    assert_eq!(
        recorder.forced_runs(),
        vec![Step::Slow; 6],
        "every wedged client is forced, not only the ones the bound still reached"
    );
    assert_eq!(
        errors.len(),
        6,
        "each client that did not end cleanly is reported: {errors:?}"
    );
}
