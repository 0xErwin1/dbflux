//! Tests of the operator links: the per-link state and its teardown on every
//! exit, including a panic while the link is served.

use std::time::Duration;

use super::super::DaemonLimits;
use super::super::DaemonServer;
use super::super::tests::daemon_state_with_audit;

/// A panic that unwinds through a link's guard — the way a serving task that
/// panics does — removes the link's state without waiting for a clean return,
/// and the teardown it spawns runs within `shutdown_clients` before the rest.
#[tokio::test]
async fn a_panic_while_a_link_is_served_removes_its_state_and_tears_it_down() {
    let audit_path = dbflux_audit::temp_sqlite_path("daemon_linked_panic.sqlite");
    let audit_service =
        dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");
    let daemon = DaemonServer::new(
        daemon_state_with_audit(audit_service),
        DaemonLimits::new(2, Duration::from_secs(30)),
    );
    let state = daemon.state.for_operator_link(4242, "claude");
    let link_id = daemon.register_linked("claude", 4242, state.clone());
    {
        let linked = daemon.linked.lock().expect("the linked registry");
        assert_eq!(linked.len(), 1, "the link is registered while it is served");
    }

    let guard = super::LinkedGuard {
        daemon: daemon.clone(),
        link_id,
        state: state.clone(),
        finished: false,
    };
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // The guard is on the panicking frame's stack, as `serve_linked`'s is;
        // the named binding owns it, so unwinding drops it.
        let _guard = guard;
        panic!("the link's serving task panicked");
    }));
    std::panic::set_hook(previous_hook);
    assert!(outcome.is_err(), "the test did unwind through the guard");

    {
        let linked = daemon.linked.lock().expect("the linked registry");
        assert!(
            linked.is_empty(),
            "a panicked link leaves no per-link state behind"
        );
    }
    let errors = daemon.shutdown_clients(Duration::from_secs(5)).await;
    assert!(
        errors.is_empty(),
        "the panicked link tears down cleanly: {errors:?}"
    );
    assert!(
        daemon
            .linked_teardowns
            .lock()
            .expect("the teardown registry")
            .is_empty(),
        "the teardown ran within shutdown"
    );
}
