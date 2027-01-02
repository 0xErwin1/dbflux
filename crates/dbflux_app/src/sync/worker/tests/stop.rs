use std::sync::mpsc;

use dbflux_storage::GateReason;

use super::*;
use crate::sync::worker::{StoppedReason, WorkerGone};

/// A panic closes the queue, which settles it, before it is told as a crash.
fn until_it_ended(worker: &Worker) {
    let ended = worker.ended.recv_timeout(secs(60));
    assert_eq!(ended, Err(mpsc::RecvTimeoutError::Disconnected));
}

struct Panics;

impl EventSink for Panics {
    fn record(&self, _: EventRecord) -> Result<EventRecord, EventSinkError> {
        panic!("the audit log of the test panics");
    }
}

#[test]
fn stop_does_not_wait_for_a_request_that_hangs() {
    let (rig, _laptop, _) = member();
    let (release, hold) = mpsc::channel::<()>();
    let (asked, arrived) = mpsc::channel::<()>();
    let hold = Mutex::new(hold);
    rig.world.before_each_request(move |_| {
        asked.send(()).ok();
        // Returns once the test drops the sender.
        hold.lock().expect("hold").recv().ok();
    });
    let (sender, _events) = mpsc::channel();
    let worker = Worker::start(WorkerConfig {
        database: rig.database.clone(),
        gate: rig.ui.sync_gate(),
        keyring: rig.keyring.clone(),
        secrets: secrets_of(&rig.secrets),
        device_name: "desk".to_owned(),
        audit: rig.audit.clone(),
        events: Box::new(move |event| {
            sender.send(event).ok();
        }),
    })
    .expect("worker");
    arrived.recv_timeout(secs(60)).expect("a request");

    let began = Instant::now();
    let stopped = worker.stop();

    assert!(!stopped);
    assert!(began.elapsed() < secs(30), "{:?}", began.elapsed());
    drop(release);
    rig.world.honest_again();
}

#[test]
fn a_panic_in_a_round_does_not_leave_the_gate_open() {
    let (mut rig, _laptop, _) = up_to_date();
    rig.keyring.panic_from_now();

    rig.sync_now();
    until_it_ended(rig.worker());

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::Crashed));
    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::Stopped));
    assert_eq!(rig.audit.rows().len(), 1);
    assert_eq!(rig.worker().send(Request::SyncNow), Err(WorkerGone));
    rig.stop();
}

#[test]
fn a_worker_that_was_stopped_leaves_the_gate_closed() {
    let (mut rig, _laptop, _) = up_to_date();

    rig.stop();

    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::Stopped));
}

#[test]
fn a_crash_is_audited_before_it_is_told() {
    let (rig, _laptop, _) = member();
    let audit = Arc::clone(&rig.audit);
    let (told, rows) = mpsc::channel();
    let worker = Worker::start(WorkerConfig {
        database: rig.database.clone(),
        gate: rig.ui.sync_gate(),
        keyring: rig.keyring.clone(),
        secrets: secrets_of(&rig.secrets),
        device_name: "desk".to_owned(),
        audit: rig.audit.clone(),
        events: Box::new(move |event| {
            if let SyncEvent::State(state) = event
                && state.status == Status::Stopped(StoppedReason::Crashed)
            {
                told.send(audit.rows().len()).ok();
            }
        }),
    })
    .expect("worker");
    worker.settle();

    rig.keyring.panic_from_now();
    worker.send(Request::SyncNow).expect("running");

    assert_eq!(rows.recv_timeout(secs(60)), Ok(1));
}

#[test]
fn a_crash_is_told_also_when_the_audit_log_panics() {
    let (rig, _laptop, _) = member();
    let worker = Worker::start(WorkerConfig {
        database: rig.database.clone(),
        gate: rig.ui.sync_gate(),
        keyring: rig.keyring.clone(),
        secrets: secrets_of(&rig.secrets),
        device_name: "desk".to_owned(),
        audit: Arc::new(Panics),
        events: Box::new(|_| {}),
    })
    .expect("worker");
    worker.settle();
    rig.keyring.panic_from_now();
    worker.send(Request::SyncNow).expect("running");
    worker.settle();
    until_it_ended(&worker);

    assert_eq!(
        worker.state().status,
        Status::Stopped(StoppedReason::Crashed)
    );
    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::Stopped));
}
