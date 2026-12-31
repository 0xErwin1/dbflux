//! Shutdown-boundary regressions for the MCP connection drain.
//!
//! These cover the two cancellation boundaries of `disconnect_all_with_timeout`:
//! session-factory ownership must survive a cancelled hook phase, and the
//! overall shutdown bound must hold while a synchronous factory shutdown
//! blocks — without pinning the Tokio runtime on exit.

use std::sync::atomic::AtomicUsize;

use dbflux_core::ExecutionSessionFactory;

use super::*;

struct ObservedFactory {
    calls: Arc<AtomicUsize>,
    gate: Option<Arc<(Mutex<bool>, std::sync::Condvar)>>,
    entered_sender: Option<mpsc::Sender<()>>,
}
impl ExecutionSessionFactory for ObservedFactory {
    fn open(&self) -> Result<Arc<dyn dbflux_core::ExecutionSession>, DbError> {
        Err(DbError::NotSupported("probe has no sessions".into()))
    }
    fn shutdown(&self) -> Result<(), DbError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(entered_sender) = &self.entered_sender {
            entered_sender.send(()).map_err(|error| {
                DbError::connection_failed(format!("shutdown observer disconnected: {error}"))
            })?;
        }
        if let Some(gate) = &self.gate {
            let (lock, changed) = &**gate;
            let mut released = lock.lock().map_err(|error| {
                DbError::connection_failed(format!("shutdown gate lock poisoned: {error}"))
            })?;
            while !*released {
                released = changed.wait(released).map_err(|error| {
                    DbError::connection_failed(format!("shutdown gate wait poisoned: {error}"))
                })?;
            }
        }
        Ok(())
    }
}
struct ObservedConnection {
    inner: Arc<dyn Connection>,
    factory: ObservedFactory,
}
impl Connection for ObservedConnection {
    fn metadata(&self) -> &dbflux_core::DriverMetadata {
        self.inner.metadata()
    }
    fn ping(&self) -> Result<(), DbError> {
        self.inner.ping()
    }
    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }
    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        self.inner.execute(request)
    }
    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        self.inner.cancel(handle)
    }
    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        self.inner.schema()
    }
    fn kind(&self) -> DbKind {
        self.inner.kind()
    }
    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        self.inner.schema_loading_strategy()
    }
    fn dialect(&self) -> &dyn SqlDialect {
        self.inner.dialect()
    }
    fn execution_session_factory(&self) -> Option<&dyn ExecutionSessionFactory> {
        Some(&self.factory)
    }
}
fn observed(profile: &ConnectionProfile, calls: Arc<AtomicUsize>) -> ObservedConnection {
    ObservedConnection {
        inner: FakeDriver::new(DbKind::Postgres)
            .connect_arc(profile)
            .expect("fake connects"),
        factory: ObservedFactory {
            calls,
            gate: None,
            entered_sender: None,
        },
    }
}
async fn cache_observed(state: &ServerState, key: String, connection: ObservedConnection) {
    state.connection_cache.write().await.insert(
        key,
        Arc::new(CachedConnection::new(Arc::new(connection), None)),
    );
}
/// Waits, bounded, until `counter` reaches `expected`: the event a worker-thread
/// callback produces, instead of a guess at how long it takes.
async fn wait_for_calls(counter: &AtomicUsize, expected: usize, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while counter.load(Ordering::SeqCst) < expected {
        assert!(
            Instant::now() < deadline,
            "{what} was not shut down within 20s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
fn blocking_profile(trace: &std::path::Path, id: u128) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("blocking", DbConfig::default_postgres());
    profile.id = uuid::Uuid::from_u128(id);
    let mut hook = process_hook(trace, "pre_disconnect", false);
    hook.timeout_ms = None;
    hook.env
        .insert("DBFLUX_MCP_HOOK_TEST_SLEEP_MS".into(), "60000".into());
    let mut hooks = ConnectionHooks::default();
    hooks.pre_disconnect.push(hook);
    profile.hooks = Some(hooks);
    profile
}

/// PreDisconnect hook child that blocks until the test creates the gate file,
/// so the deadline expires while the first profile's hook phase is running.
fn gate_blocking_hook(
    trace: &std::path::Path,
    gate: &std::path::Path,
) -> dbflux_core::ConnectionHook {
    let mut hook = process_hook(trace, "pre_disconnect", false);
    hook.timeout_ms = None;
    hook.env.insert(
        "DBFLUX_MCP_HOOK_TEST_WAIT_FOR_FILE".to_string(),
        gate.to_string_lossy().into_owned(),
    );
    hook
}

/// Connects through the real factory and caches the result under `profile_id`.
async fn connect_and_cache(state: &ServerState, profile_id: &str) {
    let connection = McpConnectionFactory::new(state.clone())
        .connect(profile_id, None)
        .await
        .expect("connection should succeed");
    state
        .connection_cache
        .write()
        .await
        .insert(profile_id.to_string(), connection);
}

/// Registers a 60s detached hook child under `profile_id`, the way a detached
/// PreConnect hook leaves a long-running process behind.
fn register_detached_sleeper(
    state: &ServerState,
    profile: &ConnectionProfile,
    trace: &std::path::Path,
) -> Arc<SharedDetachedProcess> {
    let mut detached_hook = process_hook(trace, "detached", false);
    detached_hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
    detached_hook.timeout_ms = None;
    detached_hook.env.insert(
        "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
        "60000".to_string(),
    );
    let (detached_sender, detached_receiver) = dbflux_core::detached_process_channel();
    ProcessExecutor
        .execute_hook(
            &detached_hook,
            &HookContext::from_profile(profile),
            &CancelToken::new(),
            None,
            None,
            Some(&detached_sender),
        )
        .expect("detached hook should spawn");
    let handle = detached_receiver
        .try_iter()
        .next()
        .expect("detached hook process handle");
    let detached_shared = Arc::new(SharedDetachedProcess::new(handle));
    state
        .detached_processes
        .register(&profile.id.to_string(), vec![Arc::clone(&detached_shared)]);
    detached_shared
}

// S2: several profiles connected, the first blocks its disconnect hook; the
// shutdown stays bounded and the others are still cleaned up without hooks.
struct ShutdownDeadlineFixture {
    state: ServerState,
    blocking_trace: std::path::PathBuf,
    fast_trace: std::path::PathBuf,
    gate: std::path::PathBuf,
    probe_profile: ConnectionProfile,
    session_entered_receiver: mpsc::Receiver<()>,
    shutdown_calls: Arc<AtomicUsize>,
}

/// Three cached profiles: the lexicographically first gets a PreDisconnect
/// hook that blocks on a gate file, the second a fast one, the third an
/// observed session factory.
async fn shutdown_deadline_fixture(directory: &std::path::Path) -> ShutdownDeadlineFixture {
    let blocking_trace = directory.join("blocking-hook.log");
    let fast_trace = directory.join("fast-hook.log");
    let gate = directory.join("release-blocking-hook");

    // `disconnect_all_with_timeout` drains connection ids in lexicographic
    // order, so the blocking hook goes on the profile that sorts first and
    // every later profile must still be cleaned up after the deadline.
    let mut profiles: Vec<ConnectionProfile> = (0..3)
        .map(|index| {
            ConnectionProfile::new(format!("shutdown-{index}"), DbConfig::default_postgres())
        })
        .collect();
    profiles.sort_by_key(|profile| profile.id.to_string());
    let blocking_id = profiles[0].id.to_string();
    let fast_id = profiles[1].id.to_string();
    let probe_profile = profiles[2].clone();

    let mut blocking_hooks = ConnectionHooks::default();
    blocking_hooks
        .pre_disconnect
        .push(gate_blocking_hook(&blocking_trace, &gate));
    profiles[0].hooks = Some(blocking_hooks);

    let mut fast_hooks = ConnectionHooks::default();
    fast_hooks
        .pre_disconnect
        .push(process_hook(&fast_trace, "pre_disconnect", false));
    profiles[1].hooks = Some(fast_hooks);

    let fake_driver = FakeDriver::new(DbKind::Postgres);
    let state = test_state_with_profiles_and_errors(
        "postgres",
        Arc::new(fake_driver.clone()) as Arc<dyn DbDriver>,
        profiles,
        HashMap::new(),
        Box::new(NoopSecretStore),
    );

    for profile_id in [&blocking_id, &fast_id] {
        connect_and_cache(&state, profile_id).await;
    }

    let (session_entered_sender, session_entered_receiver) = mpsc::channel();
    let shutdown_calls = Arc::new(AtomicUsize::new(0));
    cache_observed(
        &state,
        probe_profile.id.to_string(),
        ObservedConnection {
            inner: fake_driver
                .connect_arc(&probe_profile)
                .expect("probe driver connects"),
            factory: ObservedFactory {
                calls: Arc::clone(&shutdown_calls),
                gate: None,
                entered_sender: Some(session_entered_sender),
            },
        },
    )
    .await;

    ShutdownDeadlineFixture {
        state,
        blocking_trace,
        fast_trace,
        gate,
        probe_profile,
        session_entered_receiver,
        shutdown_calls,
    }
}

async fn assert_deadline_cleanup(
    fixture: &ShutdownDeadlineFixture,
    detached_shared: &Arc<SharedDetachedProcess>,
    result: Result<(), String>,
    elapsed: Duration,
    shutdown_timeout: Duration,
) {
    let error = result.expect_err("shutdown should report its deadline");
    assert!(error.contains("shutdown drain exceeded"));
    assert!(
        elapsed < shutdown_timeout + Duration::from_millis(500),
        "shutdown exceeded its deadline: {elapsed:?}"
    );
    assert!(
        fixture
            .state
            .connection_cache
            .read()
            .await
            .connection_ids()
            .is_empty(),
        "all cached connections must be drained once the deadline expires"
    );
    fixture
        .session_entered_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("session factory shutdown must be attempted for the drained probe connection");
    assert_eq!(fixture.shutdown_calls.load(Ordering::SeqCst), 1);
    assert!(
        detached_shared.terminated.load(Ordering::SeqCst),
        "detached process registered under a later profile must be terminated"
    );
    assert!(fixture.state.detached_processes.connection_ids().is_empty());
    let fast_events = std::fs::read_to_string(&fixture.fast_trace).unwrap_or_default();
    assert!(
        fast_events.is_empty(),
        "cleanup after the deadline must not run connection hooks: {fast_events}"
    );
    let blocking_events = std::fs::read_to_string(&fixture.blocking_trace).expect("hook events");
    assert!(
        blocking_events
            .lines()
            .any(|event| event == "pre_disconnect")
    );
}

#[tokio::test]
async fn shutdown_deadline_cleans_remaining_connections_without_hooks() {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let fixture = shutdown_deadline_fixture(temp_dir.path()).await;
    let detached_shared = register_detached_sleeper(
        &fixture.state,
        &fixture.probe_profile,
        &temp_dir.path().join("detached-hook.log"),
    );

    // The blocking hook child writes its phase event as its first action and
    // then blocks on the gate file, so the first profile's PreDisconnect phase
    // cannot finish before the deadline. A child that never starts would fail
    // the fast-trace assertion below, because later profiles would then be
    // disconnected normally.
    let shutdown_timeout = Duration::from_secs(2);
    let started = Instant::now();
    let result =
        DbFluxServer::disconnect_all_with_timeout(fixture.state.clone(), shutdown_timeout).await;
    let elapsed = started.elapsed();

    // Release the gate before any assertion, so a failing assertion cannot
    // leave a blocking child that survived hook cancellation waiting for it.
    std::fs::write(&fixture.gate, b"release").expect("release blocking hook gate");

    assert_deadline_cleanup(
        &fixture,
        &detached_shared,
        result,
        elapsed,
        shutdown_timeout,
    )
    .await;
}

// S1: a blocked factory on one per-database variant must not stop its sibling
// variant from receiving its own shutdown attempt.
#[tokio::test(flavor = "multi_thread")]
async fn blocked_variant_does_not_delay_sibling_variant_shutdown() {
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let profile = ConnectionProfile::new("variant-blocked", DbConfig::default_postgres());
    let state = test_state_with_profiles_and_errors(
        "postgres",
        Arc::new(FakeDriver::new(DbKind::Postgres)),
        vec![profile.clone()],
        HashMap::new(),
        Box::new(NoopSecretStore),
    );
    let (blocked_sender, blocked_receiver) = mpsc::channel();
    let (sibling_sender, sibling_receiver) = mpsc::channel();
    let blocked_calls = Arc::new(AtomicUsize::new(0));
    let sibling_calls = Arc::new(AtomicUsize::new(0));
    let blocked_connection = ObservedConnection {
        inner: FakeDriver::new(DbKind::Postgres)
            .connect_arc(&profile)
            .expect("fake connects"),
        factory: ObservedFactory {
            calls: Arc::clone(&blocked_calls),
            gate: Some(Arc::clone(&gate)),
            entered_sender: Some(blocked_sender),
        },
    };
    cache_observed(&state, profile.id.to_string(), blocked_connection).await;
    let mut sibling_connection = observed(&profile, Arc::clone(&sibling_calls));
    sibling_connection.factory.entered_sender = Some(sibling_sender);
    cache_observed(
        &state,
        format!("{}:sibling", profile.id),
        sibling_connection,
    )
    .await;

    let shutdown_task = tokio::spawn(DbFluxServer::disconnect_all_with_timeout(
        state.clone(),
        Duration::from_secs(5),
    ));
    let sibling_outcome = sibling_receiver.recv_timeout(Duration::from_secs(5));

    // Release the gate before any assertion, so the gated worker can always
    // finish and the test never hangs.
    *gate.0.lock().expect("release lock") = true;
    gate.1.notify_all();
    assert!(
        sibling_outcome.is_ok(),
        "sibling variant shutdown must not wait for a blocked sibling variant"
    );
    let result = shutdown_task.await.expect("shutdown task should complete");
    result.expect("shutdown should complete once the gate is released");
    blocked_receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("blocked variant shutdown attempted after release");
    assert_eq!(blocked_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sibling_calls.load(Ordering::SeqCst), 1);
}

/// Registers a real sleeping child as a detached handle under `connection_key`,
/// so termination outcomes can be exercised without touching OS permissions.
/// The child is this test binary running `mcp_hook_child`, which keeps the
/// test portable to platforms without a `sleep` executable.
fn register_seam_sleeper(
    state: &ServerState,
    trace: &std::path::Path,
    connection_key: &str,
    description: &str,
) -> Arc<SharedDetachedProcess> {
    let child = std::process::Command::new(std::env::current_exe().expect("test executable path"))
        .args(["mcp_hook_child", "--nocapture"])
        .env("DBFLUX_MCP_HOOK_TEST_TRACE", trace)
        .env("DBFLUX_MCP_HOOK_TEST_PHASE", description)
        .env("DBFLUX_MCP_HOOK_TEST_SLEEP_MS", "60000")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("test sleeper child");
    let shared = Arc::new(SharedDetachedProcess::new(DetachedProcessHandle::new(
        child,
        description.to_string(),
        None,
        None,
        None,
        None,
    )));
    state
        .detached_processes
        .register(connection_key, vec![Arc::clone(&shared)]);
    shared
}

/// The forced teardown reports a cleanup failure it could not fix, but not the
/// deadline notices that are the point of its zero bound: an operator must see
/// what was left behind, and must not be told the teardown failed when it
/// worked.
#[tokio::test]
async fn the_forced_teardown_reports_a_cleanup_failure_but_not_a_deadline_notice() {
    let profile = ConnectionProfile::new("forced-report", DbConfig::default_postgres());
    let state = test_state_with_driver(
        "postgres",
        Arc::new(FakeDriver::new(DbKind::Postgres)),
        profile.clone(),
    );
    let connection_id = profile.id.to_string();
    let directory = tempfile::tempdir().expect("tempdir");
    let trace = directory.path().join("short-lived-child.log");

    // A detached handle whose child was reaped outside `std`: the handle's
    // `Child` still believes the process is unwaited, so terminating it fails —
    // its `wait` gets `ECHILD` — which is a real cleanup failure no retry fixes.
    // The pid cannot be recycled into the handle's own `kill` in between: the
    // kernel allocates pids sequentially, so a just-freed number is not handed
    // out again until the whole space wraps, far beyond this test's window.
    let child = std::process::Command::new(std::env::current_exe().expect("test executable path"))
        .args(["mcp_hook_child", "--nocapture"])
        .env("DBFLUX_MCP_HOOK_TEST_TRACE", &trace)
        .env("DBFLUX_MCP_HOOK_TEST_PHASE", "gone")
        .env("DBFLUX_MCP_HOOK_TEST_SLEEP_MS", "0")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn the short-lived child");
    #[expect(
        unsafe_code,
        reason = "libc FFI: `waitpid` reaps the test's own child outside `std`, so the \
                  handle's later `wait` fails with `ECHILD` — the cleanup failure \
                  this test needs"
    )]
    let reaped = unsafe {
        let mut status: libc::c_int = 0;
        libc::waitpid(child.id() as libc::pid_t, std::ptr::addr_of_mut!(status), 0)
    };
    assert_eq!(
        reaped as u32,
        child.id(),
        "reap the short-lived child outside std"
    );
    let handle =
        DetachedProcessHandle::new(child, "already reaped".to_string(), None, None, None, None);
    state.detached_processes.register(
        &connection_id,
        vec![Arc::new(SharedDetachedProcess::new(handle))],
    );

    let reported = DbFluxServer::force_shutdown_client(state).await;

    let error = reported.expect_err("a cleanup failure must not be reported as success");
    assert!(
        error.contains("Failed to terminate detached MCP hook"),
        "the failure names what could not be terminated: {error}"
    );
    assert!(
        !error.contains("shutdown drain exceeded"),
        "a zero-bound deadline notice is the forced teardown working, not a \
         failure: {error}"
    );
}

// S1: the deadline expiry branch and the hook-free cleanup each run one
// termination pass over the same detached handles, and only each handle's
// final outcome may surface — once per handle, with distinct handles kept
// separate even when their error messages are identical.
#[test]
fn deadline_termination_reports_final_outcome_once_per_handle() {
    let profile = ConnectionProfile::new("termination-outcomes", DbConfig::default_postgres());
    let state = test_state_with_driver(
        "postgres",
        Arc::new(FakeDriver::new(DbKind::Postgres)),
        profile.clone(),
    );
    let profile_id = profile.id.to_string();
    let directory = tempfile::tempdir().expect("tempdir");
    let trace = directory.path().join("seam-sleepers.log");
    let transient = register_seam_sleeper(&state, &trace, &profile_id, "transient");
    let persistent_first =
        register_seam_sleeper(&state, &trace, &format!("{profile_id}:first"), "persistent");
    let persistent_second = register_seam_sleeper(
        &state,
        &trace,
        &format!("{profile_id}:second"),
        "persistent",
    );

    let attempts = Arc::new(Mutex::new(HashMap::<String, u32>::new()));
    let terminate = {
        let attempts = Arc::clone(&attempts);
        move |shared: &Arc<SharedDetachedProcess>| -> Result<(), String> {
            let description = lock_detached_process(shared).description.clone();
            let mut attempts = attempts.lock().expect("attempt counter");
            let attempt = attempts
                .entry(description.clone())
                .and_modify(|count| *count += 1)
                .or_insert(1);
            match description.as_str() {
                "transient" if *attempt == 1 => Err("boom".to_string()),
                "transient" => Ok(()),
                _ => Err("boom".to_string()),
            }
        }
    };

    let mut outcomes = TerminationOutcomes::default();
    terminate_detached_process_variants_with_outcomes(
        &state,
        &profile_id,
        &mut outcomes,
        &terminate,
    );
    terminate_detached_process_variants_with_outcomes(
        &state,
        &profile_id,
        &mut outcomes,
        &terminate,
    );

    let final_errors = outcomes.into_final_errors();
    assert_eq!(
        final_errors.len(),
        2,
        "only the final failure per handle may surface: {final_errors:?}"
    );
    assert!(final_errors.iter().any(|error| error.contains(":first")));
    assert!(final_errors.iter().any(|error| error.contains(":second")));

    // Cleanup: really terminate the sleeper children.
    for shared in [&transient, &persistent_first, &persistent_second] {
        terminate_shared_detached_process(shared).expect("test sleeper terminates");
    }
}

#[test]
fn a_later_success_clears_a_prior_failure_across_blocking_merges() {
    let mut outer = TerminationOutcomes::default();
    outer.record_by_handle(7, Some("the first attempt failed".to_string()));
    let mut inner = TerminationOutcomes::default();
    inner.record_by_handle(7, None);

    outer.merge(inner);

    assert!(
        outer.into_final_errors().is_empty(),
        "a successful retry clears the earlier failure"
    );
}

#[test]
fn unprocessed_hooks_stay_reachable_while_one_termination_blocks() {
    let profile = ConnectionProfile::new("reachability", DbConfig::default_postgres());
    let state = test_state_with_driver(
        "postgres",
        Arc::new(FakeDriver::new(DbKind::Postgres)),
        profile.clone(),
    );
    let profile_id = profile.id.to_string();
    let directory = tempfile::tempdir().expect("tempdir");
    let trace = directory.path().join("reachability.log");
    let first = register_seam_sleeper(&state, &trace, &profile_id, "first");
    let second = register_seam_sleeper(&state, &trace, &format!("{profile_id}:second"), "second");
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let worker_state = state.clone();
    let worker_profile = profile_id.clone();
    let worker = std::thread::spawn(move || {
        let mut outcomes = TerminationOutcomes::default();
        let block_first = std::cell::Cell::new(true);
        terminate_detached_process_variants_with_outcomes(
            &worker_state,
            &worker_profile,
            &mut outcomes,
            |_shared| {
                if block_first.replace(false) {
                    started_tx.send(()).expect("test listens");
                    release_rx.recv().expect("test releases");
                }
                Ok(())
            },
        );
        outcomes.into_final_errors()
    });

    started_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("the first termination is blocked");
    let remaining = state
        .detached_processes
        .take_next_variant(&profile_id, &std::collections::HashSet::new());
    let found = remaining.is_some();
    if let Some((key, shared)) = remaining {
        state.detached_processes.register(&key, vec![shared]);
    }
    release_tx.send(()).expect("release the worker");
    let errors = worker.join().expect("the worker finishes");

    assert!(
        found,
        "the unprocessed hook stayed registered while the first blocked"
    );
    assert!(errors.is_empty(), "{errors:?}");
    for shared in [&first, &second] {
        terminate_shared_detached_process(shared).expect("test sleeper terminates");
    }
}

// S1/S2: draining a cache is not equivalent to attempting session teardown.
#[tokio::test]
async fn first_profile_factory_survives_hook_timeout() {
    let directory = tempfile::tempdir().expect("tempdir");
    let trace = directory.path().join("hook.log");
    let first = blocking_profile(&trace, 1);
    let mut later = ConnectionProfile::new("later", DbConfig::default_postgres());
    later.id = uuid::Uuid::from_u128(2);
    let state = test_state_with_profiles_and_errors(
        "postgres",
        Arc::new(FakeDriver::new(DbKind::Postgres)),
        vec![first.clone(), later.clone()],
        HashMap::new(),
        Box::new(NoopSecretStore),
    );
    let first_calls = Arc::new(AtomicUsize::new(0));
    let later_calls = Arc::new(AtomicUsize::new(0));
    cache_observed(
        &state,
        first.id.to_string(),
        observed(&first, first_calls.clone()),
    )
    .await;
    cache_observed(
        &state,
        later.id.to_string(),
        observed(&later, later_calls.clone()),
    )
    .await;
    let result =
        DbFluxServer::disconnect_all_with_timeout(state.clone(), Duration::from_secs(1)).await;
    // Wait until the cancelled hook's process has ended, so a delayed callback
    // cannot hide a call.
    wait_for_hook_processes_to_stop(&trace).await;
    // After the deadline the factories are shut down on worker threads nobody
    // awaits, so the hook process ending says nothing about their callbacks.
    wait_for_calls(&first_calls, 1, "the first profile's factory").await;
    wait_for_calls(&later_calls, 1, "the later profile's factory").await;
    assert_eq!(
        std::fs::read_to_string(trace).expect("hook started"),
        "pre_disconnect\n"
    );
    eprintln!(
        "FIRST={} LATER={} CACHE={:?} RESULT={result:?}",
        first_calls.load(Ordering::SeqCst),
        later_calls.load(Ordering::SeqCst),
        state.connection_cache.read().await.connection_ids()
    );
    assert_eq!(
        first_calls.load(Ordering::SeqCst),
        1,
        "timed-out first profile must still attempt session shutdown"
    );
    assert_eq!(later_calls.load(Ordering::SeqCst), 1);
}

// S1/S2: finite gate tests both the API deadline and runtime exit after
// cancellation.
#[test]
fn blocked_fallback_is_bounded_and_does_not_pin_runtime_exit() {
    let directory = tempfile::tempdir().expect("tempdir");
    let trace = directory.path().join("hook.log");
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let worker_gate = gate.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let worker_calls = calls.clone();
    let (entered_sender, entered_receiver) = mpsc::channel();
    let (result_sender, result_receiver) = mpsc::channel();
    let (exit_sender, exit_receiver) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let result = runtime.block_on(async {
            let first = blocking_profile(&trace, 1);
            let mut later = ConnectionProfile::new("gated", DbConfig::default_postgres());
            later.id = uuid::Uuid::from_u128(2);
            let state = test_state_with_profiles_and_errors(
                "postgres",
                Arc::new(FakeDriver::new(DbKind::Postgres)),
                vec![first.clone(), later.clone()],
                HashMap::new(),
                Box::new(NoopSecretStore),
            );
            let plain = McpConnectionFactory::new(state.clone())
                .connect(&first.id.to_string(), None)
                .await
                .expect("connect");
            state
                .connection_cache
                .write()
                .await
                .insert(first.id.to_string(), plain);
            let mut connection = observed(&later, worker_calls);
            connection.factory.gate = Some(worker_gate);
            connection.factory.entered_sender = Some(entered_sender);
            cache_observed(&state, later.id.to_string(), connection).await;
            let started = Instant::now();
            let result = tokio::time::timeout(
                Duration::from_millis(1500),
                DbFluxServer::disconnect_all_with_timeout(state, Duration::from_secs(1)),
            )
            .await;
            (
                result,
                started.elapsed(),
                std::fs::read_to_string(trace).expect("hook trace"),
            )
        });
        result_sender.send(result).expect("result observer");
        drop(runtime);
        exit_sender.send(()).expect("runtime observer");
    });
    let entered_observed = entered_receiver
        .recv_timeout(Duration::from_secs(5))
        .is_ok();
    let result = result_receiver.recv_timeout(Duration::from_secs(3));
    let exited = exit_receiver
        .recv_timeout(Duration::from_millis(200))
        .is_ok();
    // Release BEFORE any assertions, including on the baseline where fallback
    // never starts.
    *gate.0.lock().expect("release lock") = true;
    gate.1.notify_all();
    worker.join().expect("runtime worker");
    let (result, elapsed, trace) = result.expect("bounded outer observer");
    eprintln!(
        "FACTORY_ENTERED={entered_observed} CALLS={} RESULT={result:?} ELAPSED={elapsed:?} RUNTIME_EXIT_BEFORE_RELEASE={exited}",
        calls.load(Ordering::SeqCst)
    );
    assert_eq!(trace, "pre_disconnect\n");
    assert!(entered_observed, "later factory shutdown must be attempted");
    assert!(
        result.is_ok(),
        "fallback exceeded the overall bound; outer timeout cancelled it"
    );
    assert!(
        exited,
        "cancelled blocking shutdown must not pin runtime exit"
    );
}

// S1 direct regression: no-hooks, two database variants, repeated disconnect,
// unrelated profile.
#[tokio::test]
async fn normal_no_hooks_variants_remain_intact() {
    let profile = ConnectionProfile::new("variants", DbConfig::default_postgres());
    let unrelated = ConnectionProfile::new("unrelated", DbConfig::default_postgres());
    let state = test_state_with_profiles_and_errors(
        "postgres",
        Arc::new(FakeDriver::new(DbKind::Postgres)),
        vec![profile.clone(), unrelated.clone()],
        HashMap::new(),
        Box::new(NoopSecretStore),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    for key in [
        profile.id.to_string(),
        format!("{}:analytics", profile.id),
        format!("{}:reporting", profile.id),
    ] {
        cache_observed(&state, key, observed(&profile, calls.clone())).await;
    }
    let unrelated_calls = Arc::new(AtomicUsize::new(0));
    cache_observed(
        &state,
        unrelated.id.to_string(),
        observed(&unrelated, unrelated_calls.clone()),
    )
    .await;
    DbFluxServer::disconnect_impl(state.clone(), &profile.id.to_string())
        .await
        .expect("normal disconnect");
    DbFluxServer::disconnect_impl(state.clone(), &profile.id.to_string())
        .await
        .expect("idempotent disconnect");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(unrelated_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        state.connection_cache.read().await.connection_ids(),
        vec![unrelated.id.to_string()]
    );
    DbFluxServer::disconnect_all_with_timeout(state.clone(), Duration::from_secs(1))
        .await
        .expect("normal shutdown");
    assert_eq!(unrelated_calls.load(Ordering::SeqCst), 1);
    assert!(
        state
            .connection_cache
            .read()
            .await
            .connection_ids()
            .is_empty()
    );
    eprintln!("NORMAL_VARIANTS=3 UNRELATED=1 REPEATED_DISCONNECT=OK");
}
