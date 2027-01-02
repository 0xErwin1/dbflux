use rmcp::{
    ServerHandler, handler::server::router::tool::ToolRouter, model::*, tool_handler, tool_router,
};
use std::collections::{HashMap, HashSet};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use dbflux_core::access::{AccessHandle, AccessKind, AccessManager};
use dbflux_core::secrecy::SecretString;
use dbflux_core::values::{CompositeValueResolver, ValueCache, ValueRef};
use dbflux_core::{
    CancelToken, Connection, ConnectionOverrides, DetachedProcessHandle, DetachedProcessSender,
    HookContext, HookExecution, HookExecutor, HookKind, HookPhase, HookPhaseOutcome, HookResult,
    HookRunner, LogErr, PipelineInput, ProcessExecutor,
};
use std::time::{Duration, Instant};

use crate::{
    connection_cache::CachedConnection,
    error_messages,
    governance::GovernanceMiddleware,
    state::{PendingSessionShutdown, ServerState, SharedDetachedProcess},
};

mod connect_deadline;
pub use connect_deadline::{
    CancelOnDrop, DRIVER_CONNECT_BUDGET, PendingHop, connect_with_deadline,
};

use crate::execution::{
    CancelTarget, Dispatch, DispatchOutcome, DriverWork, SessionStep, ToolExecution,
};
use connect_deadline::{ConnectDeadlines, run_with_stage_deadline};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

async fn profile_connection_setup_lock(
    state: &ServerState,
    profile_id: &str,
) -> Arc<tokio::sync::Mutex<()>> {
    let mut locks = state.connection_setup_lock.lock().await;
    locks.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = locks.get(profile_id).and_then(std::sync::Weak::upgrade) {
        return lock;
    }

    let lock = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(profile_id.to_string(), Arc::downgrade(&lock));
    lock
}

async fn lock_connection_setup(
    state: &ServerState,
    profile_id: &str,
) -> tokio::sync::OwnedMutexGuard<()> {
    profile_connection_setup_lock(state, profile_id)
        .await
        .lock_owned()
        .await
}

fn profile_for_connection_key(
    profile: &dbflux_core::ConnectionProfile,
    profile_id: &str,
    connection_key: &str,
) -> Result<dbflux_core::ConnectionProfile, String> {
    let mut profile = profile.clone();
    if let Some(database) = connection_key.strip_prefix(&format!("{profile_id}:")) {
        profile.config = profile.config.clone().with_database(database)?;
    } else if connection_key != profile_id {
        return Err(format!(
            "Unexpected connection cache key '{connection_key}'"
        ));
    }
    Ok(profile)
}

/// Resolved secrets from a profile
struct ResolvedSecrets {
    password: Option<SecretString>,
    ssh_secret: Option<SecretString>,
}

struct McpHookExecutor {
    detached: DetachedProcessSender,
}

impl HookExecutor for McpHookExecutor {
    fn execute_hook(
        &self,
        hook: &dbflux_core::ConnectionHook,
        context: &HookContext,
        cancel_token: &CancelToken,
        parent_cancel_token: Option<&CancelToken>,
        _output: Option<&dbflux_core::OutputSender>,
        _detached: Option<&DetachedProcessSender>,
    ) -> Result<HookResult, String> {
        let mut result = ProcessExecutor.execute_hook(
            hook,
            context,
            cancel_token,
            parent_cancel_token,
            None,
            Some(&self.detached),
        )?;

        if result.detached {
            result.detached = false;
            result.exit_code = Some(0);
            result.warnings.clear();
        }

        Ok(result)
    }
}

struct DetachedHookProcess {
    shared: Arc<SharedDetachedProcess>,
    ready_receiver: Option<mpsc::Receiver<Result<(), String>>>,
}

fn lock_detached_process(
    shared: &Arc<SharedDetachedProcess>,
) -> std::sync::MutexGuard<'_, DetachedProcessHandle> {
    match shared.handle.lock() {
        Ok(handle) => handle,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn terminate_shared_detached_process(shared: &Arc<SharedDetachedProcess>) -> Result<(), String> {
    if shared.terminated.load(Ordering::SeqCst) {
        return Ok(());
    }

    let mut handle = lock_detached_process(shared);
    if shared.terminated.load(Ordering::SeqCst) {
        return Ok(());
    }
    if shared.finished.load(Ordering::SeqCst) {
        return Ok(());
    }

    handle.terminate()?;
    shared.terminated.store(true, Ordering::SeqCst);
    shared.finished.store(true, Ordering::SeqCst);
    Ok(())
}

fn report_detached_hook_readiness(
    sender: Option<&mpsc::Sender<Result<(), String>>>,
    result: Result<(), String>,
) {
    if let Some(sender) = sender
        && let Err(error) = sender.send(result)
    {
        log::debug!("Detached MCP hook readiness receiver dropped: {error}");
    }
}

fn spawn_detached_output_reader<R>(
    mut reader: R,
    stream: &'static str,
    ready_signal: Option<String>,
    ready_sender: Option<mpsc::Sender<Result<(), String>>>,
    ready_reported: Arc<AtomicBool>,
) -> std::io::Result<std::thread::JoinHandle<std::io::Result<u64>>>
where
    R: std::io::Read + Send + 'static,
{
    std::thread::Builder::new()
        .name(format!("dbflux-mcp-hook-{stream}"))
        .spawn(move || {
            let mut bytes_read = 0;
            let mut buffer = [0_u8; 4096];
            let mut signal_buffer = Vec::new();

            loop {
                let count = reader.read(&mut buffer)?;
                if count == 0 {
                    break;
                }
                bytes_read += count as u64;

                if let Some(signal) = ready_signal.as_deref().filter(|signal| !signal.is_empty()) {
                    let chunk = buffer.get(..count).ok_or_else(|| {
                        std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "Hook output reader returned an invalid byte count",
                        )
                    })?;
                    signal_buffer.extend_from_slice(chunk);
                    let max_buffer_len = signal.len().saturating_add(1024);
                    if signal_buffer.len() > max_buffer_len {
                        let keep_from = signal_buffer.len() - max_buffer_len;
                        signal_buffer.drain(..keep_from);
                    }
                    if signal_buffer
                        .windows(signal.len())
                        .any(|window| window == signal.as_bytes())
                        && !ready_reported.swap(true, Ordering::SeqCst)
                    {
                        report_detached_hook_readiness(ready_sender.as_ref(), Ok(()));
                    }
                }
            }

            Ok(bytes_read)
        })
}

fn join_detached_output_reader(
    reader: std::thread::JoinHandle<std::io::Result<u64>>,
    stream: &str,
) -> Result<(), String> {
    reader
        .join()
        .map_err(|_| format!("MCP detached hook {stream} reader panicked"))?
        .map(|_| ())
        .map_err(|error| format!("Failed to read MCP detached hook {stream}: {error}"))
}

fn start_detached_hook_process(
    handle: DetachedProcessHandle,
) -> Result<DetachedHookProcess, String> {
    let ready_signal = handle.ready_signal.clone();
    let (ready_sender, ready_receiver) = ready_signal.as_ref().map_or((None, None), |_| {
        let (sender, receiver) = mpsc::channel();
        (Some(sender), Some(receiver))
    });
    let ready_reported = Arc::new(AtomicBool::new(false));
    let shared = Arc::new(SharedDetachedProcess::new(handle));
    let worker_shared = Arc::clone(&shared);
    let worker_ready_reported = Arc::clone(&ready_reported);
    let worker_ready_signal = ready_signal.clone();
    let worker = std::thread::Builder::new()
        .name("dbflux-mcp-hook-process".to_string())
        .spawn(move || {
            if let Err(error) = supervise_detached_hook_process(
                worker_shared.clone(),
                ready_sender,
                worker_ready_signal,
                worker_ready_reported,
            ) {
                log::error!("Unable to supervise detached MCP hook process: {error}");
            }
        });

    if let Err(error) = worker {
        let cleanup = terminate_shared_detached_process(&shared);
        return Err(match cleanup {
            Ok(()) => format!("Unable to start detached MCP hook process supervisor: {error}"),
            Err(cleanup_error) => format!(
                "Unable to start detached MCP hook process supervisor: {error}; {cleanup_error}"
            ),
        });
    }

    Ok(DetachedHookProcess {
        shared,
        ready_receiver,
    })
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn supervise_detached_hook_process(
    shared: Arc<SharedDetachedProcess>,
    ready_sender: Option<mpsc::Sender<Result<(), String>>>,
    ready_signal: Option<String>,
    ready_reported: Arc<AtomicBool>,
) -> Result<(), String> {
    let (stdout, stderr, timeout, description) = {
        let mut handle = lock_detached_process(&shared);
        (
            handle.child.stdout.take(),
            handle.child.stderr.take(),
            handle.timeout,
            handle.description.clone(),
        )
    };

    let stdout_reader = match stdout {
        Some(stdout) => match spawn_detached_output_reader(
            stdout,
            "stdout",
            ready_signal.clone(),
            ready_sender.clone(),
            Arc::clone(&ready_reported),
        ) {
            Ok(reader) => Some(reader),
            Err(error) => {
                let cleanup = terminate_shared_detached_process(&shared);
                return Err(match cleanup {
                    Ok(()) => format!("Unable to start detached hook stdout reader: {error}"),
                    Err(cleanup_error) => format!(
                        "Unable to start detached hook stdout reader: {error}; {cleanup_error}"
                    ),
                });
            }
        },
        None => None,
    };
    let stderr_reader = match stderr {
        Some(stderr) => match spawn_detached_output_reader(
            stderr,
            "stderr",
            ready_signal.clone(),
            ready_sender.clone(),
            Arc::clone(&ready_reported),
        ) {
            Ok(reader) => Some(reader),
            Err(error) => {
                let cleanup = terminate_shared_detached_process(&shared);
                if let Some(reader) = stdout_reader {
                    join_detached_output_reader(reader, "stdout")?;
                }
                return Err(match cleanup {
                    Ok(()) => format!("Unable to start detached hook stderr reader: {error}"),
                    Err(cleanup_error) => format!(
                        "Unable to start detached hook stderr reader: {error}; {cleanup_error}"
                    ),
                });
            }
        },
        None => None,
    };
    let started = Instant::now();
    let mut errors = Vec::new();

    loop {
        if shared.finished.load(Ordering::SeqCst) {
            break;
        }

        let wait_result = {
            let mut handle = lock_detached_process(&shared);
            let wait_result = handle.child.try_wait();
            if matches!(&wait_result, Ok(Some(_))) {
                shared.finished.store(true, Ordering::SeqCst);
            }
            wait_result
        };
        match wait_result {
            Ok(Some(status)) => {
                if !status.success() {
                    errors.push(format!(
                        "Detached MCP hook '{}' exited with status {status}",
                        description
                    ));
                }
                if !ready_reported.load(Ordering::SeqCst)
                    && let Some(signal) = ready_signal.as_deref()
                    && !ready_reported.swap(true, Ordering::SeqCst)
                {
                    report_detached_hook_readiness(
                        ready_sender.as_ref(),
                        Err(format!(
                            "Detached hook process exited before ready signal '{signal}'"
                        )),
                    );
                }
                break;
            }
            Ok(None) => {
                if timeout.is_some_and(|timeout| started.elapsed() >= timeout) {
                    if let Err(error) = terminate_shared_detached_process(&shared) {
                        errors.push(error);
                    }
                    if !ready_reported.load(Ordering::SeqCst)
                        && let Some(signal) = ready_signal.as_deref()
                        && !ready_reported.swap(true, Ordering::SeqCst)
                    {
                        report_detached_hook_readiness(
                            ready_sender.as_ref(),
                            Err(format!(
                                "Detached hook process timed out before ready signal '{signal}'"
                            )),
                        );
                    }
                    log::warn!(
                        "Detached MCP hook '{}' exceeded its timeout and was stopped",
                        description
                    );
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(error) => {
                errors.push(format!("Failed to wait for detached MCP hook: {error}"));
                if let Err(cleanup_error) = terminate_shared_detached_process(&shared) {
                    errors.push(cleanup_error);
                }
                if !ready_reported.load(Ordering::SeqCst)
                    && let Some(signal) = ready_signal.as_deref()
                    && !ready_reported.swap(true, Ordering::SeqCst)
                {
                    report_detached_hook_readiness(
                        ready_sender.as_ref(),
                        Err(format!(
                            "Failed to wait for detached hook before ready signal '{signal}': {error}"
                        )),
                    );
                }
                break;
            }
        }
    }

    if let Some(reader) = stdout_reader
        && let Err(error) = join_detached_output_reader(reader, "stdout")
    {
        errors.push(error);
    }
    if let Some(reader) = stderr_reader
        && let Err(error) = join_detached_output_reader(reader, "stderr")
    {
        errors.push(error);
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

fn terminate_detached_processes(state: &ServerState, connection_id: &str) -> Vec<String> {
    let mut failed_processes = Vec::new();
    let mut errors = Vec::new();
    let mut attempted = std::collections::HashSet::new();
    while let Some(shared) = state
        .detached_processes
        .take_next_exact(connection_id, &attempted)
    {
        attempted.insert(Arc::as_ptr(&shared) as usize);
        if let Err(error) = terminate_shared_detached_process(&shared) {
            errors.push(format!("Failed to terminate detached MCP hook: {error}"));
            failed_processes.push(shared);
        }
    }
    state
        .detached_processes
        .register(connection_id, failed_processes);
    errors
}

/// Runs the session factory shutdowns of claimed connections on a standalone
/// OS thread and reports errors through the returned receiver.
///
/// `ExecutionSessionFactory::shutdown` is synchronous driver code that cannot
/// be cancelled in-process, so the work must run outside the Tokio blocking
/// pool: a detached OS thread never pins Tokio runtime shutdown, and dropping
/// the receiver (the shutdown fallback does) keeps the overall bound while the
/// best-effort shutdown keeps running. What may still be running at deadline
/// or process exit is exactly this best-effort driver teardown.
fn dispatch_session_shutdown(
    entries: Vec<Arc<PendingSessionShutdown>>,
) -> tokio::sync::oneshot::Receiver<Vec<String>> {
    let (result_sender, result_receiver) = tokio::sync::oneshot::channel();
    let claimed: Vec<Arc<CachedConnection>> = entries
        .iter()
        .filter_map(|entry| entry.claim_for_shutdown())
        .collect();

    if claimed.is_empty() {
        report_session_shutdown_result(result_sender, Vec::new());
        return result_receiver;
    }

    let coordinator = std::thread::Builder::new()
        .name("dbflux-mcp-session-shutdown-coordinator".to_string())
        .spawn(move || {
            let errors = coordinate_session_shutdowns(claimed);
            report_session_shutdown_result(result_sender, errors);
        });
    if let Err(spawn_error) = coordinator {
        // The sender was moved into the closure that never ran, so the channel
        // closes and an awaiting disconnect surfaces the failure; the cause is
        // kept visible here.
        log::warn!("Unable to start the session shutdown coordinator: {spawn_error}");
    }
    result_receiver
}

/// Spawns one named worker per claimed connection before waiting on any of
/// them, so a blocked factory cannot delay its sibling variants, then joins
/// every worker and aggregates their errors.
fn coordinate_session_shutdowns(connections: Vec<Arc<CachedConnection>>) -> Vec<String> {
    let mut workers = Vec::new();
    let mut errors = Vec::new();
    for (position, connection) in connections.into_iter().enumerate() {
        let worker_name = format!("dbflux-mcp-session-shutdown-{position}");
        match std::thread::Builder::new()
            .name(worker_name.clone())
            .spawn(move || run_session_factory_shutdown(connection))
        {
            Ok(worker) => workers.push((worker_name, worker)),
            Err(spawn_error) => errors.push(format!(
                "Unable to start session shutdown worker '{worker_name}': {spawn_error}"
            )),
        }
    }

    for (worker_name, worker) in workers {
        match worker.join() {
            Ok(connection_errors) => errors.extend(connection_errors),
            Err(join_error) => errors.push(format!(
                "Session shutdown worker '{worker_name}' failed: {join_error:?}"
            )),
        }
    }
    errors
}

fn report_session_shutdown_result(
    result_sender: tokio::sync::oneshot::Sender<Vec<String>>,
    errors: Vec<String>,
) {
    if let Err(unobserved) = result_sender.send(errors) {
        log::debug!("Session shutdown observer dropped; unobserved errors: {unobserved:?}");
    }
}

fn run_session_factory_shutdown(connection: Arc<CachedConnection>) -> Vec<String> {
    let connection_handle = connection.connection();
    if let Some(factory) = connection_handle.execution_session_factory()
        && let Err(error) = factory.shutdown()
    {
        return vec![error.to_string()];
    }
    Vec::new()
}

/// Final cleanup for one connection id after the shutdown deadline expired.
///
/// Removes the cached variants and attempts session factory shutdown without
/// running any connection hooks: the deadline is already spent, and hooks may
/// block again. Never takes the per-profile setup lock, which a concurrent
/// connect may hold. The session shutdown runs on a detached OS thread and is
/// not awaited, so this stays within the overall shutdown bound.
async fn cleanup_connection_without_hooks(state: &ServerState, connection_id: &str) {
    let retired_connections = {
        let mut cache = state.connection_cache.write().await;
        cache.drain_connection_variants_with_keys(connection_id)
    };
    state
        .detached_processes
        .pending_session_shutdowns()
        .register(&retired_connections);
    let recovered = state
        .detached_processes
        .pending_session_shutdowns()
        .take_variants(connection_id);
    drop(dispatch_session_shutdown(recovered));
}

/// What a bounded teardown found, split by what each line means.
///
/// A deadline that ran out is the teardown working under its bound: the
/// sessions it did not reach take the forced cleanup path instead. A failure
/// says something was left behind. The whole-teardown report folds both into
/// one message; the forced teardown reports only the failures, because there a
/// zero bound makes the notices the expected outcome.
#[derive(Debug, Default)]
struct TeardownFindings {
    lines: Vec<(TeardownLine, String)>,
}

/// One line of a teardown report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TeardownLine {
    /// A deadline ran out; the bound is the point of the call.
    DeadlineNotice,
    /// Something did not clean up.
    Failure,
}

impl TeardownFindings {
    fn notice(&mut self, message: String) {
        self.lines.push((TeardownLine::DeadlineNotice, message));
    }

    fn failure(&mut self, message: String) {
        self.lines.push((TeardownLine::Failure, message));
    }

    fn extend_failures(&mut self, messages: impl IntoIterator<Item = String>) {
        for message in messages {
            self.failure(message);
        }
    }

    fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }

    /// Every line in order, the way a whole teardown reports itself.
    fn joined(&self) -> String {
        self.lines
            .iter()
            .map(|(_, message)| message.as_str())
            .collect::<Vec<&str>>()
            .join("; ")
    }

    /// The lines that are failures rather than deadline notices.
    fn failures(&self) -> Vec<String> {
        self.lines
            .iter()
            .filter(|(kind, _)| *kind == TeardownLine::Failure)
            .map(|(_, message)| message.clone())
            .collect()
    }

    /// The lines that only say a deadline ran out.
    fn notices(&self) -> impl Iterator<Item = &str> {
        self.lines
            .iter()
            .filter(|(kind, _)| *kind == TeardownLine::DeadlineNotice)
            .map(|(_, message)| message.as_str())
    }
}

/// Termination outcomes recorded by the deadline-cleanup attempts. Handles are
/// tracked by identity, not error text, so distinct handles with identical
/// messages stay separate.
#[derive(Default)]
struct TerminationOutcomes {
    /// Latest outcome for every handle seen, including `None` for a success so
    /// a later successful retry can clear an earlier failure after merging.
    by_handle: Vec<(usize, Option<String>)>,
    unkeyed: Vec<String>,
}

impl TerminationOutcomes {
    /// Records the latest outcome for a handle: a later outcome replaces the
    /// previous one, and a success clears a failure so only final failures
    /// surface and a transient first failure is omitted.
    fn record(&mut self, shared: &Arc<SharedDetachedProcess>, error: Option<String>) {
        self.record_by_handle(Arc::as_ptr(shared) as usize, error);
    }

    fn record_by_handle(&mut self, handle: usize, error: Option<String>) {
        if let Some((_, latest)) = self.by_handle.iter_mut().find(|(seen, _)| *seen == handle) {
            *latest = error;
        } else {
            self.by_handle.push((handle, error));
        }
    }

    fn record_unkeyed(&mut self, error: String) {
        self.unkeyed.push(error);
    }

    fn merge(&mut self, other: Self) {
        for (handle, error) in other.by_handle {
            self.record_by_handle(handle, error);
        }
        self.unkeyed.extend(other.unkeyed);
    }

    fn into_final_errors(self) -> Vec<String> {
        let mut errors: Vec<String> = self
            .by_handle
            .into_iter()
            .filter_map(|(_, error)| error)
            .collect();
        errors.extend(self.unkeyed);
        errors
    }
}

/// One termination pass over a profile's detached process variants. Each
/// handle leaves the registry only while its own termination is attempted, so
/// unprocessed hooks stay reachable by a concurrent forced cleanup and a
/// failed handle is put back for retry. Every attempt records its outcome per
/// handle in `outcomes`.
fn terminate_detached_process_variants_with_outcomes<F>(
    state: &ServerState,
    profile_id: &str,
    outcomes: &mut TerminationOutcomes,
    terminate: F,
) where
    F: Fn(&Arc<SharedDetachedProcess>) -> Result<(), String>,
{
    let mut attempted = std::collections::HashSet::new();
    while let Some((connection_id, shared)) = state
        .detached_processes
        .take_next_variant(profile_id, &attempted)
    {
        attempted.insert(Arc::as_ptr(&shared) as usize);
        match terminate(&shared) {
            Ok(()) => outcomes.record(&shared, None),
            Err(error) => {
                outcomes.record(
                    &shared,
                    Some(format!(
                        "Failed to terminate detached MCP hook for '{connection_id}': {error}"
                    )),
                );
                state
                    .detached_processes
                    .register(&connection_id, vec![shared]);
            }
        }
    }
}

/// Terminates a profile's detached hooks off the async worker: a hook stuck in
/// unkillable I/O can block the termination call, and the caller's deadline
/// must still be able to stop waiting for this task.
async fn terminate_detached_process_variants_blocking(
    state: &ServerState,
    profile_id: &str,
    outcomes: &mut TerminationOutcomes,
) {
    let state = state.clone();
    let target = profile_id.to_string();
    let label = profile_id.to_string();
    let (result_sender, result_receiver) = tokio::sync::oneshot::channel();
    let worker = tokio::task::spawn_blocking(move || {
        let mut local = TerminationOutcomes::default();
        terminate_detached_process_variants_with_outcomes(
            &state,
            &target,
            &mut local,
            terminate_shared_detached_process,
        );
        // A cancelled deadline drops the receiver; report late failures
        // instead of losing the hook's error with the closed link.
        if let Err(local) = result_sender.send(local) {
            for error in local.into_final_errors() {
                log::error!(
                    "detached hook termination failed after its teardown deadline: {error}"
                );
            }
        }
    });
    match worker.await {
        Ok(()) => match result_receiver.await {
            Ok(local) => outcomes.merge(local),
            Err(_) => outcomes.record_unkeyed(format!(
                "terminating detached hooks for '{label}' sent no outcome"
            )),
        },
        Err(error) => outcomes.record_unkeyed(format!(
            "terminating detached hooks for '{label}' did not finish cleanly: {error}"
        )),
    }
}

async fn terminate_detached_processes_blocking(
    state: &ServerState,
    connection_id: &str,
) -> Vec<String> {
    let state = state.clone();
    let target = connection_id.to_string();
    let label = connection_id.to_string();
    let (result_sender, result_receiver) = tokio::sync::oneshot::channel();
    let worker = tokio::task::spawn_blocking(move || {
        let errors = terminate_detached_processes(&state, &target);
        // As with the variant pass, a cancelled deadline drops the receiver;
        // report late failures rather than dropping them with the link.
        if let Err(errors) = result_sender.send(errors) {
            for error in errors {
                log::error!(
                    "detached hook termination failed after its teardown deadline: {error}"
                );
            }
        }
    });
    match worker.await {
        Ok(()) => result_receiver.await.unwrap_or_else(|_| {
            vec![format!(
                "terminating detached hooks for '{label}' sent no outcome"
            )]
        }),
        Err(error) => vec![format!(
            "terminating detached hooks for '{label}' did not finish cleanly: {error}"
        )],
    }
}

async fn wait_for_detached_hook_ready(
    receiver: mpsc::Receiver<Result<(), String>>,
    process: Arc<SharedDetachedProcess>,
) -> Result<(), String> {
    let timeout = {
        let handle = lock_detached_process(&process);
        handle.timeout.unwrap_or(Duration::from_secs(15))
    };
    let result = tokio::task::spawn_blocking(move || receiver.recv_timeout(timeout))
        .await
        .map_err(|error| format!("Detached hook readiness task failed: {error}"))?;

    match result {
        Ok(result) => result,
        Err(mpsc::RecvTimeoutError::Timeout) => {
            let cleanup = terminate_shared_detached_process(&process);
            match cleanup {
                Ok(()) => Err(format!(
                    "Detached hook did not emit its ready signal within {}ms",
                    timeout.as_millis()
                )),
                Err(error) => Err(format!(
                    "Detached hook did not emit its ready signal within {}ms; {error}",
                    timeout.as_millis()
                )),
            }
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            Err("Detached hook readiness watcher disconnected unexpectedly".to_string())
        }
    }
}

fn probe_tcp_endpoint(host: &str, port: u16) -> Result<bool, String> {
    let probe_host = if host.eq_ignore_ascii_case("localhost") {
        "127.0.0.1"
    } else {
        host
    };
    let addresses: Vec<_> = (probe_host, port)
        .to_socket_addrs()
        .map_err(|error| format!("Failed to resolve {probe_host}:{port}: {error}"))?
        .collect();
    if addresses.is_empty() {
        return Err(format!("No addresses resolved for {probe_host}:{port}"));
    }
    Ok(addresses
        .into_iter()
        .any(|address| TcpStream::connect_timeout(&address, Duration::from_millis(200)).is_ok()))
}

async fn wait_for_hook_endpoint_ready(host: String, port: u16) -> Result<(), String> {
    let start = Instant::now();
    let timeout = Duration::from_secs(15);
    loop {
        let host_for_probe = host.clone();
        if tokio::task::spawn_blocking(move || probe_tcp_endpoint(&host_for_probe, port))
            .await
            .map_err(|error| format!("Detached hook endpoint probe failed: {error}"))??
        {
            return Ok(());
        }
        if start.elapsed() >= timeout {
            return Err(format!(
                "Detached pre-connect hook reported ready, but {host}:{port} never accepted connections"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn fail_detached_pre_connect_hook(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    connection_id: &str,
    hook_index: usize,
    error: String,
) -> Result<(), String> {
    let cleanup_errors = terminate_detached_processes(state, connection_id);
    record_hook_execution_failure(state, profile, HookPhase::PreConnect, hook_index).await;
    let mut message = format!(
        "{} hook #{} failed: {error}",
        HookPhase::PreConnect.label(),
        hook_index + 1
    );
    if !cleanup_errors.is_empty() {
        message.push_str(&format!("; {}", cleanup_errors.join("; ")));
    }
    Err(message)
}

async fn wait_for_pre_connect_detached_hooks(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    connection_id: &str,
    processes: &mut [DetachedHookProcess],
    hook_indices: &[usize],
    host: Option<String>,
    port: Option<u16>,
) -> Result<(), String> {
    for (position, process) in processes.iter_mut().enumerate() {
        let hook_index = hook_indices.get(position).copied().unwrap_or(position);
        if let Some(receiver) = process.ready_receiver.take()
            && let Err(error) =
                wait_for_detached_hook_ready(receiver, Arc::clone(&process.shared)).await
        {
            return fail_detached_pre_connect_hook(
                state,
                profile,
                connection_id,
                hook_index,
                error,
            )
            .await;
        }

        if let (Some(host), Some(port)) = (host.clone(), port)
            && let Err(error) = wait_for_hook_endpoint_ready(host, port).await
        {
            return fail_detached_pre_connect_hook(
                state,
                profile,
                connection_id,
                hook_index,
                error,
            )
            .await;
        }
    }
    Ok(())
}

async fn validate_connection_hook_phase(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    phase: HookPhase,
) -> Result<Vec<dbflux_core::ConnectionHook>, String> {
    let configured_hooks = profile
        .hooks
        .as_ref()
        .map(|hooks| hooks.phase_hooks(phase))
        .unwrap_or_default();
    if configured_hooks.is_empty() {
        return Ok(Vec::new());
    }

    // A hook is a command. Daemon mode runs none unless the operator enables
    // them (M7), and the refusal names the profile and the phase so an operator
    // who expected the hook to run can see why it did not.
    if !state.hooks_enabled {
        return Err(format!(
            "{} hooks are disabled for this server: profile '{}' has {} configured hook(s) that \
             will not run",
            phase.label(),
            profile.name,
            configured_hooks.len()
        ));
    }

    if let Some((index, _)) = configured_hooks
        .iter()
        .enumerate()
        .find(|(_, hook)| hook.enabled && matches!(&hook.kind, HookKind::Lua { .. }))
    {
        record_hook_execution_failure(state, profile, phase, index).await;
        return Err(format!(
            "{} hook #{} cannot run in the MCP server because Lua hooks require the 'lua' feature",
            phase.label(),
            index + 1
        ));
    }

    if phase == HookPhase::PreConnect
        && let Some((index, _)) = configured_hooks.iter().enumerate().find(|(_, hook)| {
            hook.enabled
                && hook.is_detached()
                && hook.ready_signal.as_deref().is_none_or(str::is_empty)
        })
    {
        record_hook_execution_failure(state, profile, phase, index).await;
        return Err(format!(
            "{} hook #{} must set a ready signal before DBFlux can continue connecting",
            phase.label(),
            index + 1
        ));
    }

    Ok(configured_hooks.to_vec())
}

fn configured_hook_indices(hooks: &[dbflux_core::ConnectionHook]) -> Vec<usize> {
    hooks
        .iter()
        .enumerate()
        .filter(|(_, hook)| hook.enabled)
        .map(|(index, _)| index)
        .collect()
}

fn detached_hook_indices(hooks: &[dbflux_core::ConnectionHook]) -> Vec<usize> {
    hooks
        .iter()
        .enumerate()
        .filter(|(_, hook)| hook.enabled && hook.is_detached())
        .map(|(index, _)| index)
        .collect()
}

struct HookPhaseExecutionMetadata {
    phase: HookPhase,
    configured_indices: Vec<usize>,
    detached_indices: Vec<usize>,
    endpoint: (Option<String>, Option<u16>),
}

async fn execute_connection_hook_phase(
    state: &ServerState,
    connection_id: &str,
    hooks: Vec<dbflux_core::ConnectionHook>,
    context: HookContext,
    phase: HookPhase,
) -> Result<(HookPhaseOutcome, Vec<DetachedProcessHandle>), String> {
    let cancel_token = CancelToken::new();
    let shutdown_cancel_token = state.detached_processes.shutdown_cancel_token();
    let (detached, receiver) = dbflux_core::detached_process_channel();
    let executor = McpHookExecutor { detached };
    let outcome = tokio::task::spawn_blocking(move || {
        HookRunner::run_phase(
            phase,
            &hooks,
            &context,
            &cancel_token,
            Some(&shutdown_cancel_token),
            &executor,
        )
    })
    .await;

    let detached_handles: Vec<_> = receiver.try_iter().collect();
    match outcome {
        Ok(outcome) => Ok((outcome, detached_handles)),
        Err(error) => {
            let mut cleanup_errors = Vec::new();
            let mut failed_processes = Vec::new();
            for handle in detached_handles {
                let shared = Arc::new(SharedDetachedProcess::new(handle));
                if let Err(cleanup_error) = terminate_shared_detached_process(&shared) {
                    cleanup_errors.push(cleanup_error);
                    failed_processes.push(shared);
                }
            }
            state
                .detached_processes
                .register(connection_id, failed_processes);
            let mut message = format!("MCP hook execution task failed: {error}");
            if !cleanup_errors.is_empty() {
                message.push_str(&format!("; {}", cleanup_errors.join("; ")));
            }
            Err(message)
        }
    }
}

async fn start_detached_hook_processes(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    connection_id: &str,
    phase: HookPhase,
    handles: Vec<DetachedProcessHandle>,
    hook_indices: &[usize],
) -> Result<Vec<DetachedHookProcess>, String> {
    let mut processes = Vec::new();
    for (position, handle) in handles.into_iter().enumerate() {
        let hook_index = hook_indices.get(position).copied().unwrap_or(position);
        match start_detached_hook_process(handle) {
            Ok(process) => processes.push(process),
            Err(error) => {
                state.detached_processes.register(
                    connection_id,
                    processes
                        .iter()
                        .map(|process: &DetachedHookProcess| Arc::clone(&process.shared))
                        .collect(),
                );
                let cleanup_errors = terminate_detached_processes(state, connection_id);
                record_hook_execution_failure(state, profile, phase, hook_index).await;
                let mut message = format!(
                    "{} hook #{} failed to start detached supervision: {error}",
                    phase.label(),
                    hook_index + 1
                );
                if !cleanup_errors.is_empty() {
                    message.push_str(&format!("; {}", cleanup_errors.join("; ")));
                }
                return Err(message);
            }
        }
    }
    state.detached_processes.register(
        connection_id,
        processes
            .iter()
            .map(|process| Arc::clone(&process.shared))
            .collect(),
    );
    Ok(processes)
}

async fn wait_for_pre_connect_if_needed(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    connection_id: &str,
    phase: HookPhase,
    processes: &mut [DetachedHookProcess],
    hook_indices: &[usize],
    endpoint: (Option<String>, Option<u16>),
) -> Result<(), String> {
    if phase == HookPhase::PreConnect && !processes.is_empty() {
        wait_for_pre_connect_detached_hooks(
            state,
            profile,
            connection_id,
            processes,
            hook_indices,
            endpoint.0,
            endpoint.1,
        )
        .await
    } else {
        Ok(())
    }
}

async fn finish_connection_hook_phase(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    connection_id: &str,
    outcome: HookPhaseOutcome,
    metadata: &HookPhaseExecutionMetadata,
    processes: &mut [DetachedHookProcess],
) -> Result<(), String> {
    let phase = metadata.phase;
    let executions = match &outcome {
        HookPhaseOutcome::Success { executions }
        | HookPhaseOutcome::Aborted { executions, .. }
        | HookPhaseOutcome::CompletedWithWarnings { executions, .. } => executions,
    };
    record_hook_executions(
        state,
        profile,
        phase,
        executions,
        &metadata.configured_indices,
    )
    .await;

    let warnings = match outcome {
        HookPhaseOutcome::Aborted { executions, .. } => {
            let cleanup_errors = terminate_detached_processes(state, connection_id);
            let executed_index = executions.len().saturating_sub(1);
            let hook_index = metadata
                .configured_indices
                .get(executed_index)
                .copied()
                .unwrap_or(executed_index)
                + 1;
            let mut error = format!("{} hook #{} failed", phase.label(), hook_index);
            if !cleanup_errors.is_empty() {
                error.push_str(&format!("; {}", cleanup_errors.join("; ")));
            }
            return Err(error);
        }
        HookPhaseOutcome::CompletedWithWarnings { warnings, .. } => warnings,
        HookPhaseOutcome::Success { .. } => Vec::new(),
    };

    for _ in warnings {
        log::warn!(
            "MCP connection hook for profile '{}' completed with a warning during {}",
            profile.name,
            phase.label().to_ascii_lowercase()
        );
    }

    wait_for_pre_connect_if_needed(
        state,
        profile,
        connection_id,
        phase,
        processes,
        &metadata.detached_indices,
        metadata.endpoint.clone(),
    )
    .await
}

async fn run_connection_hook_phase(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    connection_id: &str,
    phase: HookPhase,
) -> Result<(), String> {
    let hooks = validate_connection_hook_phase(state, profile, phase).await?;
    if hooks.is_empty() {
        return Ok(());
    }

    let configured_indices = configured_hook_indices(&hooks);
    let detached_indices = detached_hook_indices(&hooks);

    let mut context = HookContext::from_profile(profile);
    context.phase = Some(phase);
    let endpoint = context
        .pre_connect_probe_endpoint()
        .map_or((None, None), |(host, port)| {
            (Some(host.to_string()), Some(port))
        });
    let metadata = HookPhaseExecutionMetadata {
        phase,
        configured_indices,
        detached_indices,
        endpoint,
    };
    let (outcome, detached_handles) =
        execute_connection_hook_phase(state, connection_id, hooks, context, phase).await?;
    let mut processes = start_detached_hook_processes(
        state,
        profile,
        connection_id,
        phase,
        detached_handles,
        &metadata.detached_indices,
    )
    .await?;

    finish_connection_hook_phase(
        state,
        profile,
        connection_id,
        outcome,
        &metadata,
        &mut processes,
    )
    .await
}

async fn record_hook_execution_failure(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    phase: HookPhase,
    hook_index: usize,
) {
    use dbflux_core::observability::types::{
        EventCategory, EventOutcome, EventRecord, EventSeverity,
    };
    use dbflux_core::observability::{EventOrigin, actions};

    let audit_service = {
        let runtime = state.runtime.read().await;
        runtime.audit_service().clone()
    };
    let phase_name = phase.label().to_ascii_lowercase();
    let event = EventRecord::new(
        chrono::Utc::now().timestamp_millis(),
        EventSeverity::Error,
        EventCategory::Hook,
        EventOutcome::Failure,
    )
    .with_typed_action(actions::HOOK_EXECUTE_FAILED)
    .with_origin(EventOrigin::mcp())
    .with_actor_id(&state.client_id)
    .with_connection_context(
        profile.id.to_string(),
        profile.config.database().unwrap_or_default(),
        profile.driver_id(),
    )
    .with_object_ref(
        "connection_hook",
        format!("{phase_name}:{}", hook_index + 1),
    )
    .with_summary(format!(
        "Connection hook failed during {} for profile '{}'",
        phase_name, profile.name
    ))
    .with_details_json(
        serde_json::json!({
            "phase": phase_name,
            "hook_index": hook_index + 1,
        })
        .to_string(),
    )
    .with_error("hook_execution_failed", "Connection hook failed");

    if let Err(error) =
        audit_service.record(dbflux_mcp::server::request_context::with_operator_link_details(event))
    {
        log::warn!("Unable to record MCP connection hook audit event: {error}");
    }
}

async fn record_hook_executions(
    state: &ServerState,
    profile: &dbflux_core::ConnectionProfile,
    phase: HookPhase,
    executions: &[HookExecution],
    configured_indices: &[usize],
) {
    use dbflux_core::observability::types::{
        EventCategory, EventOutcome, EventRecord, EventSeverity,
    };
    use dbflux_core::observability::{EventOrigin, actions};

    let audit_service = {
        let runtime = state.runtime.read().await;
        runtime.audit_service().clone()
    };
    let database = profile.config.database().unwrap_or_default();

    for (position, execution) in executions.iter().enumerate() {
        let index = configured_indices
            .get(position)
            .copied()
            .unwrap_or(position);
        let succeeded = execution.result.as_ref().is_ok_and(HookResult::is_success);
        let phase_name = phase.label().to_ascii_lowercase();
        let event = EventRecord::new(
            chrono::Utc::now().timestamp_millis(),
            if succeeded {
                EventSeverity::Info
            } else {
                EventSeverity::Error
            },
            EventCategory::Hook,
            if succeeded {
                EventOutcome::Success
            } else {
                EventOutcome::Failure
            },
        )
        .with_typed_action(if succeeded {
            actions::HOOK_EXECUTE
        } else {
            actions::HOOK_EXECUTE_FAILED
        })
        .with_origin(EventOrigin::mcp())
        .with_actor_id(&state.client_id)
        .with_connection_context(
            profile.id.to_string(),
            database.clone(),
            profile.driver_id(),
        )
        .with_object_ref("connection_hook", format!("{phase_name}:{}", index + 1))
        .with_summary(format!(
            "Connection hook {} during {} for profile '{}'",
            if succeeded { "completed" } else { "failed" },
            phase_name,
            profile.name
        ))
        .with_details_json(
            serde_json::json!({
                "phase": phase_name,
                "hook_index": index + 1,
            })
            .to_string(),
        );
        let event = if succeeded {
            event
        } else {
            event.with_error("hook_execution_failed", "Connection hook failed")
        };

        if let Err(error) = audit_service
            .record(dbflux_mcp::server::request_context::with_operator_link_details(event))
        {
            log::warn!("Unable to record MCP connection hook audit event: {error}");
        }
    }
}

struct McpAccessManager {
    #[cfg(feature = "aws")]
    ssm_factory: Option<Arc<dbflux_ssm::SsmTunnelFactory>>,
}

impl McpAccessManager {
    #[cfg(feature = "aws")]
    fn new(ssm_factory: Option<Arc<dbflux_ssm::SsmTunnelFactory>>) -> Self {
        Self { ssm_factory }
    }

    #[cfg(not(feature = "aws"))]
    fn new() -> Self {
        Self {}
    }

    #[allow(clippy::result_large_err)]
    async fn open_managed(
        &self,
        provider: &str,
        params: &HashMap<String, String>,
        remote_host: &str,
    ) -> Result<AccessHandle, dbflux_core::DbError> {
        match provider {
            #[cfg(feature = "aws")]
            "aws-ssm" => {
                let ssm = dbflux_core::SsmAccessParams::from_params(params)?;

                let factory = self.ssm_factory.as_ref().ok_or_else(|| {
                    dbflux_core::DbError::connection_failed("SSM tunnel factory not available")
                })?;

                let tunnel =
                    factory.start(&ssm.instance_id, &ssm.region, remote_host, ssm.remote_port)?;
                Ok(AccessHandle::tunnel(tunnel.local_port(), Box::new(tunnel)))
            }
            #[cfg(not(feature = "aws"))]
            _ => {
                let _ = params;
                let _ = remote_host;
                Err(dbflux_core::DbError::connection_failed(
                    "Managed access providers are not available in this build",
                ))
            }
            #[cfg(feature = "aws")]
            other => Err(dbflux_core::DbError::connection_failed(format!(
                "Unknown managed access provider: '{}'. No handler registered.",
                other
            ))),
        }
    }
}

#[async_trait::async_trait]
impl AccessManager for McpAccessManager {
    async fn open(
        &self,
        access_kind: &AccessKind,
        remote_host: &str,
        _remote_port: u16,
    ) -> Result<AccessHandle, dbflux_core::DbError> {
        match access_kind {
            AccessKind::Direct => Ok(AccessHandle::direct()),
            AccessKind::Ssh { .. } => Err(dbflux_core::DbError::connection_failed(
                "SSH tunnels are not supported by the MCP server access manager",
            )),
            AccessKind::Proxy { .. } => Err(dbflux_core::DbError::connection_failed(
                "Proxy tunnels are not supported by the MCP server access manager",
            )),
            AccessKind::Managed { provider, params } => {
                self.open_managed(provider, params, remote_host).await
            }
        }
    }
}

/// What a cached connection keeps alive besides itself.
type Lease = Option<Box<dyn std::any::Any + Send + Sync>>;

/// How a planned hop reaches the driver: as the stream it connects over, or,
/// when a relaxed hop leaves the driver its own sockets, as what the cached
/// connection keeps alive.
fn hand_off(
    dialer: Option<Arc<dyn dbflux_core::StreamDialer>>,
) -> (Option<Arc<dyn dbflux_core::StreamDialer>>, Lease) {
    match dialer {
        Some(dialer) if dialer.driver_uses_own_sockets() => (None, Some(Box::new(dialer))),
        dialer => (dialer, None),
    }
}

struct McpConnectionFactory {
    state: ServerState,
    deadlines: ConnectDeadlines,
}

impl McpConnectionFactory {
    fn new(state: ServerState) -> Self {
        Self {
            state,
            deadlines: ConnectDeadlines::default(),
        }
    }

    #[cfg(test)]
    fn with_deadlines(mut self, deadlines: ConnectDeadlines) -> Self {
        self.deadlines = deadlines;
        self
    }

    async fn connect(
        &self,
        connection_id: &str,
        database: Option<&str>,
    ) -> Result<Arc<CachedConnection>, String> {
        let profile_uuid = connection_id
            .parse::<uuid::Uuid>()
            .map_err(|_| error_messages::invalid_connection_id(connection_id))?;

        let (mut profile, profile_load_error) = {
            let profile_manager = self.state.profile_manager.read().await;
            let profile = profile_manager
                .find_by_id(profile_uuid)
                .cloned()
                .ok_or_else(|| error_messages::connection_not_found(connection_id))?;
            let load_error = profile_manager
                .profile_load_error(profile_uuid)
                .map(str::to_string);
            (profile, load_error)
        };

        if let Some(error) = profile_load_error {
            return Err(error);
        }

        if let Some(driver_defaults) = self.state.driver_settings.get(&profile.driver_id()) {
            let mut merged_settings = driver_defaults.clone();

            if let Some(connection_settings) = profile.connection_settings.take() {
                merged_settings.extend(connection_settings);
            }

            profile.connection_settings = if merged_settings.is_empty() {
                None
            } else {
                Some(merged_settings)
            };
        }

        if let Some(database) = database {
            profile.config = profile.config.clone().with_database(database)?;
        }

        self.state.refuse_unusable_auth_profile(&profile).await?;

        let driver_id = profile.driver_id();
        let available_drivers: Vec<String> = self.state.driver_registry.keys().cloned().collect();
        let driver = self
            .state
            .driver_registry
            .get(&driver_id)
            .cloned()
            .ok_or_else(|| error_messages::driver_not_available(&driver_id, &available_drivers))?;

        let connection_key = database
            .map(|database| format!("{}:{}", connection_id, database))
            .unwrap_or_else(|| connection_id.to_string());
        run_connection_hook_phase(
            &self.state,
            &profile,
            &connection_key,
            HookPhase::PreConnect,
        )
        .await?;

        let profile = self
            .resolve_before_planning(profile, driver.as_ref())
            .await?;

        // A daemon reaches the database through a stream it hands the driver,
        // never through a listener (C6): the hop is taken out of the profile
        // here, before the pipeline could try to open it.
        let (profile, dialer) = self.plan_egress(profile).await?;
        let hop = PendingHop(dialer.clone());

        let connection_result = if profile.uses_pipeline() {
            self.connect_with_pipeline(connection_key.clone(), driver_id, driver, profile, dialer)
                .await
        } else {
            self.connect_direct(connection_key.clone(), driver_id, driver, profile, dialer)
                .await
        };

        match connection_result {
            Ok(connection) => Ok(Arc::new(connection.with_hop(hop.keep()))),
            Err(error) => {
                let cleanup_errors = terminate_detached_processes(&self.state, &connection_key);
                if cleanup_errors.is_empty() {
                    Err(error)
                } else {
                    Err(format!("{error}; {}", cleanup_errors.join("; ")))
                }
            }
        }
    }

    /// A daemon plans the hop for the address the profile resolves to, as the
    /// operator path does: a ref resolved after the plan would replace the
    /// address the hop was opened and audited for.
    async fn resolve_before_planning(
        &self,
        profile: dbflux_core::ConnectionProfile,
        driver: &dyn dbflux_core::DbDriver,
    ) -> Result<dbflux_core::ConnectionProfile, String> {
        let names_more_than_a_password = profile.value_refs.keys().any(|field| field != "password");
        // An SSM tunnel signs in with the profile's session, so the session is
        // checked here, before any tunnel starts.
        let waits_on_auth = names_more_than_a_password || profile.names_managed_access();
        if !self.state.egress.is_daemon() || !waits_on_auth {
            return Ok(profile);
        }
        let pipeline_input = self.state.pipeline_input(profile, driver).await?;
        let cancel = pipeline_input.cancel.clone();
        let (state_tx, state_rx) = dbflux_core::pipeline_state_channel();
        run_with_stage_deadline(
            async move {
                dbflux_core::pipeline::resolve_pipeline_values(pipeline_input, &state_tx).await
            },
            state_rx,
            &self.deadlines,
            &cancel,
        )
        .await?
        .map_err(|error| format!("Pipeline stage '{}': {}", error.stage, error.source))
    }

    /// Asks the daemon's egress transport how the profile reaches its
    /// database. A desktop-style run has none and the driver opens whatever
    /// hop the profile names, as before. A daemon whose transport is missing
    /// refuses a profile that names a hop with `egress_unverifiable`, never
    /// leaving the hop to the driver's own listener.
    async fn plan_egress(
        &self,
        profile: dbflux_core::ConnectionProfile,
    ) -> Result<
        (
            dbflux_core::ConnectionProfile,
            Option<Arc<dyn dbflux_core::StreamDialer>>,
        ),
        String,
    > {
        let transport =
            self.state
                .egress
                .transport_for(&profile)
                .map_err(|failure| match failure {
                    dbflux_core::EgressFailure::Unverifiable(reason) => {
                        format!("egress_unverifiable: {reason}")
                    }
                    other => other.to_string(),
                })?;
        let Some(transport) = transport else {
            return Ok((profile, None));
        };
        let requester = self.state.client_id.clone();
        let cancel = CancelOnDrop(CancelToken::new());
        let token = cancel.0.clone();
        let planning = tokio::task::spawn_blocking(move || {
            transport.plan_cancellable(&profile, &requester, &token)
        });
        let plan = tokio::time::timeout(self.deadlines.driver_connect, planning)
            .await
            .map_err(|_| "Timed out while opening the connection's tunnel or proxy".to_string())?
            .map_err(|error| format!("Blocking task failed while planning the egress: {error}"))?
            .map_err(|failure| failure.to_string())?;
        Ok((plan.profile, plan.dialer))
    }

    async fn connect_with_pipeline(
        &self,
        connection_key: String,
        driver_id: String,
        driver: Arc<dyn dbflux_core::DbDriver>,
        profile: dbflux_core::ConnectionProfile,
        dialer: Option<Arc<dyn dbflux_core::StreamDialer>>,
    ) -> Result<CachedConnection, String> {
        // The keyring password is resolved before the pipeline runs: the pipeline
        // only yields a password when the profile carries a `ValueRef` for it, so a
        // profile that routes through the pipeline (auth profile, access kind, value
        // refs) but stores its password in the OS keyring would otherwise connect
        // with no password at all. The GUI applies the same fallback.
        let keyring_password =
            DbFluxServer::resolve_profile_secrets(&self.state, &profile, driver.as_ref())?.password;
        let planned_address = dialer.as_ref().map(|_| dialled_address(&profile.config));
        let pipeline_input = self.state.pipeline_input(profile, driver.as_ref()).await?;
        let cancel = pipeline_input.cancel.clone();
        let (state_tx, state_rx) = dbflux_core::pipeline_state_channel();
        let pipeline_output = run_with_stage_deadline(
            async move { dbflux_core::run_pipeline(pipeline_input, &state_tx).await },
            state_rx,
            &self.deadlines,
            &cancel,
        )
        .await?
        .map_err(|error| format!("Pipeline stage '{}': {}", error.stage, error.source))?;

        let mut profile = pipeline_output.resolved_profile;
        let access_handle = pipeline_output.access_handle;

        if planned_address.is_some_and(|planned| planned != dialled_address(&profile.config)) {
            return Err(
                "a value ref would replace the address the connection's hop was planned for, so \
                 the connection is refused"
                    .to_string(),
            );
        }

        if access_handle.is_tunneled() {
            driver.redirect_to_tunnel(&mut profile, access_handle.local_port());
        }

        let hook_profile = profile.clone();

        let overrides =
            ConnectionOverrides::new(pipeline_output.resolved_password.or(keyring_password));
        let driver_id_for_error = driver_id.clone();
        let connection_key_for_error = connection_key.clone();

        let (dialer, lease) = hand_off(dialer);

        let mut connection = connect_with_deadline(
            move || {
                match dialer {
                    Some(dialer) => driver.connect_with_transport(
                        &profile,
                        overrides.password.as_ref(),
                        None,
                        dialer,
                    ),
                    None => driver.connect_with_overrides(&profile, &overrides),
                }
                .map_err(|error| {
                    error_messages::connection_error(
                        &connection_key_for_error,
                        &driver_id_for_error,
                        error,
                    )
                })
            },
            self.deadlines.driver_connect,
            &driver_id,
        )
        .await?;

        if let Err(hook_error) = run_connection_hook_phase(
            &self.state,
            &hook_profile,
            &connection_key,
            HookPhase::PostConnect,
        )
        .await
        {
            let cleanup_errors = terminate_detached_processes(&self.state, &connection_key);
            let close_error = tokio::task::spawn_blocking(move || {
                connection.close().err().map(|error| error.to_string())
            })
            .await
            .map_err(|error| {
                format!("Blocking task failed while closing rejected connection: {error}")
            })?;
            drop(access_handle);
            let mut error = match close_error {
                Some(close_error) => {
                    format!("{hook_error}; failed to close rejected connection: {close_error}")
                }
                None => hook_error,
            };
            if !cleanup_errors.is_empty() {
                error.push_str(&format!("; {}", cleanup_errors.join("; ")));
            }
            return Err(error);
        }

        Ok(CachedConnection::new(
            Arc::from(connection),
            Some(Box::new((access_handle, lease))),
        ))
    }

    async fn connect_direct(
        &self,
        connection_key: String,
        driver_id: String,
        driver: Arc<dyn dbflux_core::DbDriver>,
        profile: dbflux_core::ConnectionProfile,
        dialer: Option<Arc<dyn dbflux_core::StreamDialer>>,
    ) -> Result<CachedConnection, String> {
        let resolved_secrets =
            DbFluxServer::resolve_profile_secrets(&self.state, &profile, driver.as_ref())?;
        let password = resolved_secrets.password;
        let ssh_secret = resolved_secrets.ssh_secret;
        let connection_key_for_error = connection_key.clone();
        let driver_id_for_error = driver_id.clone();
        let hook_profile = profile.clone();

        let (dialer, lease) = hand_off(dialer);

        let mut connection = connect_with_deadline(
            move || {
                match dialer {
                    Some(dialer) => driver.connect_with_transport(
                        &profile,
                        password.as_ref(),
                        ssh_secret.as_ref(),
                        dialer,
                    ),
                    None => driver.connect_with_secrets(
                        &profile,
                        password.as_ref(),
                        ssh_secret.as_ref(),
                    ),
                }
                .map_err(|error| {
                    error_messages::connection_error(
                        &connection_key_for_error,
                        &driver_id_for_error,
                        error,
                    )
                })
            },
            self.deadlines.driver_connect,
            &driver_id,
        )
        .await?;

        if let Err(hook_error) = run_connection_hook_phase(
            &self.state,
            &hook_profile,
            &connection_key,
            HookPhase::PostConnect,
        )
        .await
        {
            let cleanup_errors = terminate_detached_processes(&self.state, &connection_key);
            let close_error = tokio::task::spawn_blocking(move || {
                connection.close().err().map(|error| error.to_string())
            })
            .await
            .map_err(|error| {
                format!("Blocking task failed while closing rejected connection: {error}")
            })?;
            let mut error = match close_error {
                Some(close_error) => {
                    format!("{hook_error}; failed to close rejected connection: {close_error}")
                }
                None => hook_error,
            };
            if !cleanup_errors.is_empty() {
                error.push_str(&format!("; {}", cleanup_errors.join("; ")));
            }
            return Err(error);
        }

        Ok(CachedConnection::new(Arc::from(connection), lease))
    }

    async fn connect_and_cache(&self, connection_id: &str) -> Result<Arc<dyn Connection>, String> {
        DbFluxServer::get_or_connect(self.state.clone(), connection_id).await
    }
}

impl ServerState {
    /// Refuses, in a daemon, a connection whose auth profile is unknown or
    /// disabled: connecting without it would fall back to the default AWS
    /// chain of the daemon's user. For agents and operators, before anything
    /// is dialled.
    pub async fn refuse_unusable_auth_profile(
        &self,
        profile: &dbflux_core::ConnectionProfile,
    ) -> Result<(), String> {
        let Some(id) = profile
            .selected_auth_profile_id()
            .filter(|_| self.egress.is_daemon())
        else {
            return Ok(());
        };
        let mut enabled = self.auth_profile_enabled(id).await;
        if enabled.is_none() {
            // It may be in the AWS config since the daemon last read it.
            self.refresh_reflected_auth_profiles().await;
            enabled = self.auth_profile_enabled(id).await;
        }
        if enabled == Some(true) {
            return Ok(());
        }
        Err(format!(
            "connection '{}' names an auth profile that is not an enabled auth profile of this \
             machine; choose another one in the connection's settings",
            profile.name
        ))
    }

    /// Whether the auth profile is enabled; `None` when the daemon lists none
    /// with that id.
    async fn auth_profile_enabled(&self, id: uuid::Uuid) -> Option<bool> {
        let manager = self.auth_profile_manager.read().await;
        let mut found = manager.items.iter().filter(|auth| auth.id == id).peekable();
        found.peek()?;
        Some(found.any(|auth| auth.enabled))
    }

    /// What the connect pipeline needs for `profile`, the same for an agent's
    /// connect and for an operator's.
    pub async fn pipeline_input(
        &self,
        mut profile: dbflux_core::ConnectionProfile,
        driver: &dyn dbflux_core::DbDriver,
    ) -> Result<PipelineInput, String> {
        let selected_auth_profile_id = profile.selected_auth_profile_id();

        let profiles = self.auth_profile_manager.read().await.items.clone();
        let auth_profile = selected_auth_profile_id
            .and_then(|id| profiles.iter().find(|p| p.id == id && p.enabled))
            .cloned();
        let uses_managed_access = matches!(profile.access_kind, Some(AccessKind::Managed { .. }));
        if uses_managed_access && auth_profile.is_none() {
            return Err(
                "Managed access requires an auth profile. Select one in Access > SSM Auth Profile."
                    .to_string(),
            );
        }

        let registered_auth_provider_ids: HashSet<&str> = self
            .auth_provider_registry
            .keys()
            .map(String::as_str)
            .collect();

        let uses_registered_auth_value_sources = profile.value_refs.values().any(|value_ref| {
            matches!(
                value_ref,
                ValueRef::Secret { provider, .. } | ValueRef::Parameter { provider, .. }
                    if registered_auth_provider_ids.contains(provider.as_str())
            )
        });

        if uses_registered_auth_value_sources && auth_profile.is_none() {
            return Err(
                "Value sources requiring auth providers need an auth profile. Select one before connecting."
                    .to_string(),
            );
        }

        let resolve = |auth: dbflux_core::AuthProfile| {
            let provider = self.auth_provider_registry.get(&auth.provider_id).cloned();
            dbflux_core::pipeline::PipelineAuth::resolve(auth, &profiles, provider)
        };
        let generated_password = driver.generated_password(&profile);
        let database_auth = if let Some(auth) = generated_password {
            auth.bind_auth_profile(&mut profile, auth_profile.as_ref(), &profiles)
                .map_err(|error| error.to_string())?
                .map(resolve)
                .transpose()?
        } else {
            None
        };
        let (auth_profile, auth_provider) = auth_profile
            .map(resolve)
            .transpose()?
            .map(|auth| (auth.profile, auth.provider))
            .unzip();

        let mut resolver = CompositeValueResolver::new(Arc::new(ValueCache::new(
            std::time::Duration::from_secs(300),
        )));
        for provider in self.secret_provider_registry.values() {
            resolver.register_secret_provider(Arc::clone(provider));
        }

        #[cfg(feature = "aws")]
        let aws_profile_name = auth_profile
            .as_ref()
            .and_then(|profile| profile.fields.get("profile_name").cloned());

        let access_manager: Arc<dyn AccessManager> = Arc::new(McpAccessManager::new(
            #[cfg(feature = "aws")]
            Some(Arc::new(dbflux_ssm::SsmTunnelFactory::new(
                aws_profile_name,
            ))),
        ));

        Ok(PipelineInput {
            profile,
            auth_provider,
            auth_profile,
            database_auth,
            generated_password,
            resolver,
            access_manager,
            cancel: CancelToken::new(),
        })
    }
}

/// Database context of a live connection, as reported to an agent by `connect`.
///
/// Both parts are empty for a driver that has no concept of databases.
pub(crate) struct DatabaseContext {
    pub(crate) current_database: Option<String>,
    pub(crate) databases: Vec<String>,
}

fn dialled_address(config: &dbflux_core::DbConfig) -> Option<(String, u16)> {
    config
        .host_port()
        .map(|(host, port)| (host.to_string(), port))
}

/// Main DBFlux MCP Server
///
/// Public so embedders (and the transport-level end-to-end tests) can serve the
/// same handler over a transport of their choice. `run_mcp_server` is the stdio
/// entry point; this type is the seam for anything else.
#[derive(Clone)]
pub struct DbFluxServer {
    #[allow(dead_code)] // Used by governance middleware and tools
    pub(crate) state: ServerState,
    #[allow(dead_code)] // Used for policy evaluation
    pub(crate) governance: GovernanceMiddleware,
    pub(crate) tool_router: ToolRouter<DbFluxServer>,
    pub(crate) remote: Option<Arc<crate::remote::RemoteProxy>>,
}

#[tool_router]
impl DbFluxServer {
    pub fn new(state: ServerState) -> Self {
        let governance = GovernanceMiddleware::new(state.clone());
        Self {
            state,
            governance,
            remote: None,
            tool_router: Self::tool_router()
                + Self::connection_router()
                + Self::schema_router()
                + Self::query_router()
                + Self::read_router()
                + Self::root_section_router()
                + Self::write_router()
                + Self::destructive_router()
                + Self::ddl_router()
                + Self::scripts_router()
                + Self::approval_router()
                + Self::audit_router(),
        }
    }

    /// Serves the connections of linked machines beside the local ones.
    pub fn with_remote_connections(
        mut self,
        connections: Arc<dyn crate::remote::RemoteConnections>,
    ) -> Self {
        self.remote = Some(Arc::new(crate::remote::RemoteProxy::new(connections)));
        self
    }

    /// Classify a query based on its SQL content
    #[allow(dead_code)] // May be used by future governance features
    fn classify_query(&self, query: &str) -> dbflux_policy::ExecutionClassification {
        use dbflux_policy::ExecutionClassification;

        let query_upper = query.trim().to_uppercase();

        if query_upper.starts_with("SELECT")
            || query_upper.starts_with("SHOW")
            || query_upper.starts_with("DESCRIBE")
            || query_upper.starts_with("EXPLAIN")
        {
            ExecutionClassification::Read
        } else if query_upper.starts_with("INSERT") || query_upper.starts_with("UPDATE") {
            ExecutionClassification::Write
        } else if query_upper.starts_with("DELETE") || query_upper.starts_with("TRUNCATE") {
            ExecutionClassification::Destructive
        } else if query_upper.starts_with("CREATE INDEX") || query_upper.starts_with("CREATE TABLE")
        {
            ExecutionClassification::AdminSafe
        } else if query_upper.starts_with("DROP TABLE")
            || query_upper.starts_with("DROP DATABASE")
            || query_upper.contains(" DROP COLUMN")
        {
            ExecutionClassification::AdminDestructive
        } else if query_upper.starts_with("CREATE")
            || query_upper.starts_with("ALTER")
            || query_upper.starts_with("GRANT")
            || query_upper.starts_with("REVOKE")
        {
            ExecutionClassification::Admin
        } else {
            // Default to read for unknown queries
            ExecutionClassification::Read
        }
    }

    /// Runs `f` on an isolated session of `connection` for the current tool
    /// execution; `work` decides what a cancel of the MCP request may do.
    ///
    /// The session is opened inside the blocking worker and the dispatch point
    /// is entered right before `f` sends its statement, so a cancel that lands
    /// while the session is still opening stops the call before it sends
    /// anything.
    pub(crate) async fn execute_connection_blocking<F, T>(
        connection: Arc<dyn Connection>,
        work: DriverWork,
        f: F,
    ) -> Result<T, String>
    where
        F: FnOnce(Arc<dyn Connection>) -> Result<T, String> + Send + 'static,
        T: Send + 'static,
    {
        Self::execute_connection_prepared(connection, work, move |session, dispatch| {
            if !dispatch.enter() {
                return SessionStep::Cancelled;
            }
            SessionStep::Ran(f(session))
        })
        .await
    }

    /// Runs `f` on an isolated session of `connection`, like
    /// [`Self::execute_connection_blocking`], for a call that prepares before it
    /// sends.
    ///
    /// `f` enters the dispatch point itself, immediately before the statement
    /// it sends, so a cancel that lands while the session opens or while the
    /// call prepares still sends nothing. `f` must send nothing when the gate
    /// refuses, and answer [`SessionStep::Cancelled`].
    pub(crate) async fn execute_connection_prepared<F, T>(
        connection: Arc<dyn Connection>,
        work: DriverWork,
        f: F,
    ) -> Result<T, String>
    where
        F: FnOnce(Arc<dyn Connection>, Dispatch) -> SessionStep<T> + Send + 'static,
        T: Send + 'static,
    {
        #[cfg(feature = "telemetry")]
        let evidence = crate::telemetry_usage::OPERATION
            .try_with(Clone::clone)
            .ok()
            .flatten();
        let root = connection.clone();
        let target = CancelTarget::shared(connection);
        let worker = {
            let target = target.clone();
            #[cfg(feature = "telemetry")]
            let evidence = evidence.clone();
            move |dispatch: Dispatch| {
                // The blocking thread does not inherit this task's locals, so the
                // call's telemetry is carried into the worker explicitly.
                let run_on_session = || {
                    let mut scope = match dbflux_core::ExecutionSessionScope::new(root.clone()) {
                        Ok(scope) => scope,
                        Err(error) => return DispatchOutcome::Ran(Err(error.to_string())),
                    };
                    let session = scope.connection();
                    if !Arc::ptr_eq(&session, &root) {
                        target.set_owned_session(session);
                    }
                    match f(scope.connection(), dispatch) {
                        SessionStep::Ran(result) => DispatchOutcome::Ran(
                            scope
                                .finish(result.map_err(dbflux_core::DbError::query_failed))
                                .map_err(|error| error.to_string()),
                        ),
                        SessionStep::Cancelled => {
                            let cleanup_error = scope
                                .finish::<()>(Ok(()))
                                .err()
                                .map(|error| error.to_string());
                            DispatchOutcome::NotDispatched { cleanup_error }
                        }
                    }
                };
                #[cfg(feature = "telemetry")]
                return crate::telemetry_usage::OPERATION.sync_scope(evidence, run_on_session);
                #[cfg(not(feature = "telemetry"))]
                run_on_session()
            }
        };

        let answer: Result<Result<T, String>, String> =
            crate::execution::run_dispatching(target, work, worker).await;
        answer.and_then(|result| result)
    }

    /// Get or establish a connection for the given connection_id
    ///
    /// Reuse cached connections when available to avoid dropping the last driver
    /// handle at the end of each request. PostgreSQL in particular can block while
    /// tearing down the final client handle, which prevents the MCP response from
    /// being sent back to the caller.
    #[allow(dead_code)] // Used by tool implementations
    pub(crate) async fn get_or_connect(
        state: ServerState,
        connection_id: &str,
    ) -> Result<Arc<dyn Connection>, String> {
        Self::get_or_connect_cached(state, connection_id, None).await
    }

    /// Resolve secrets from a profile using keyring
    fn resolve_profile_secrets(
        state: &ServerState,
        profile: &dbflux_core::ConnectionProfile,
        driver: &dyn dbflux_core::DbDriver,
    ) -> Result<ResolvedSecrets, String> {
        let password = if profile.save_password && driver.generated_password(profile).is_none() {
            let stored = dbflux_core::keyring_password_for_connect(
                profile,
                driver.requires_password(),
                state.secret_manager.get_password(profile),
            )
            .map_err(|error| format!("Profile '{}': {error}", profile.name))?;
            match stored {
                Some(pw) => {
                    log::debug!(
                        "Resolved password from keyring for profile '{}' (id={})",
                        profile.name,
                        profile.id
                    );
                    Some(pw)
                }
                None => {
                    log::warn!(
                        "No password found in keyring for profile '{}' (id={}, save_password={}). \
                         Connection may fail with authentication error.",
                        profile.name,
                        profile.id,
                        profile.save_password
                    );
                    None
                }
            }
        } else {
            log::debug!(
                "Profile '{}' has save_password=false, skipping keyring lookup",
                profile.name
            );
            None
        };

        let ssh_secret = if profile.config.has_ssh_tunnel() {
            match state.secret_manager.get_ssh_password(profile) {
                Some(ssh) => {
                    log::debug!(
                        "Resolved SSH password from keyring for profile '{}'",
                        profile.name
                    );
                    Some(ssh)
                }
                None => {
                    log::warn!(
                        "No SSH password found in keyring for profile '{}' (has_ssh_tunnel=true). \
                         SSH tunnel connection may fail.",
                        profile.name
                    );
                    None
                }
            }
        } else {
            None
        };

        Ok(ResolvedSecrets {
            password,
            ssh_secret,
        })
    }

    /// Get the current database for a connection from the cache
    pub(crate) async fn get_current_database(
        state: &ServerState,
        connection_id: &str,
    ) -> Result<Option<String>, String> {
        let cache = state.connection_cache.read().await;

        if let Some(conn) = cache.get(connection_id) {
            let connection = conn.connection();
            let db = tokio::task::spawn_blocking(move || connection.active_database())
                .await
                .map_err(|e| format!("Blocking task failed: {}", e))?;
            return Ok(db);
        }

        drop(cache);

        Self::profile_database(state, connection_id).await
    }

    /// Get the database a connection's profile is configured for
    async fn profile_database(
        state: &ServerState,
        connection_id: &str,
    ) -> Result<Option<String>, String> {
        let profile_uuid = connection_id
            .parse::<uuid::Uuid>()
            .map_err(|_| error_messages::invalid_connection_id(connection_id))?;

        let profile_manager = state.profile_manager.read().await;
        let profile = profile_manager
            .find_by_id(profile_uuid)
            .ok_or_else(|| error_messages::connection_not_found(connection_id))?;

        Ok(profile.config.database())
    }

    /// Resolve the database a live connection is on and the databases it can reach.
    ///
    /// The current database comes from the connection's active database, then
    /// from the listed database flagged as current, then from the profile. A
    /// failed lookup is logged and leaves its part empty, because the
    /// connection itself is already established.
    pub(crate) async fn database_context(
        state: &ServerState,
        connection_id: &str,
        connection: Arc<dyn Connection>,
    ) -> DatabaseContext {
        let lookup = tokio::task::spawn_blocking(move || {
            (connection.active_database(), connection.list_databases())
        })
        .await
        .log_err_with("Database context lookup task failed");

        let (active_database, listed) = match lookup {
            Some((active_database, listed)) => (
                active_database,
                listed
                    .log_err_with("Failed to list databases after connecting")
                    .unwrap_or_default(),
            ),
            None => (None, Vec::new()),
        };

        let listed_current = listed
            .iter()
            .find(|database| database.is_current)
            .map(|database| database.name.clone());

        let current_database = match active_database.or(listed_current) {
            Some(database) => Some(database),
            None => Self::profile_database(state, connection_id)
                .await
                .log_err_with("Failed to read the profile database after connecting")
                .flatten(),
        };

        DatabaseContext {
            current_database,
            databases: listed.into_iter().map(|database| database.name).collect(),
        }
    }

    /// Connect to a different database using the same profile
    ///
    /// Reuse cached per-database connections for the same reason as `get_or_connect`.
    pub(crate) async fn connect_with_database(
        state: ServerState,
        connection_id: &str,
        database: &str,
    ) -> Result<Arc<dyn Connection>, String> {
        Self::get_or_connect_cached(state, connection_id, Some(database)).await
    }

    pub(crate) async fn disconnect_impl(
        state: ServerState,
        connection_id: &str,
    ) -> Result<(), String> {
        let _setup_guard = lock_connection_setup(&state, connection_id).await;
        let retired_connections = {
            let mut cache = state.connection_cache.write().await;
            cache.drain_connection_variants_with_keys(connection_id)
        };
        // Publish the drained entries before running hooks, so a shutdown
        // cancelled past its deadline can still recover and shut them down.
        state
            .detached_processes
            .pending_session_shutdowns()
            .register(&retired_connections);
        let mut outcomes = TerminationOutcomes::default();
        terminate_detached_process_variants_blocking(&state, connection_id, &mut outcomes).await;
        let mut errors = outcomes.into_final_errors();
        if retired_connections.is_empty() {
            return if errors.is_empty() {
                Ok(())
            } else {
                Err(errors.join("; "))
            };
        }

        let profile = if let Ok(profile_id) = connection_id.parse::<uuid::Uuid>() {
            let profile_manager = state.profile_manager.read().await;
            profile_manager.find_by_id(profile_id).cloned()
        } else {
            None
        };

        for (connection_key, _) in &retired_connections {
            if let Some(profile) = profile.as_ref() {
                match profile_for_connection_key(profile, connection_id, connection_key) {
                    Ok(variant_profile) => {
                        if let Err(error) = run_connection_hook_phase(
                            &state,
                            &variant_profile,
                            connection_key,
                            HookPhase::PreDisconnect,
                        )
                        .await
                        {
                            errors.push(error);
                        }
                    }
                    Err(error) => errors.push(error),
                }
            }
        }

        let teardown_keys: Vec<String> = retired_connections
            .iter()
            .map(|(connection_key, _)| connection_key.clone())
            .collect();
        let pending_entries = state
            .detached_processes
            .pending_session_shutdowns()
            .take_keys(&teardown_keys);
        match dispatch_session_shutdown(pending_entries).await {
            Ok(teardown_errors) => errors.extend(teardown_errors),
            Err(_) => {
                errors.push("Session shutdown result channel closed unexpectedly".to_string())
            }
        }

        for (connection_key, _) in &retired_connections {
            if let Some(profile) = profile.as_ref() {
                match profile_for_connection_key(profile, connection_id, connection_key) {
                    Ok(variant_profile) => {
                        if let Err(error) = run_connection_hook_phase(
                            &state,
                            &variant_profile,
                            connection_key,
                            HookPhase::PostDisconnect,
                        )
                        .await
                        {
                            errors.push(error);
                        }
                    }
                    Err(error) => errors.push(error),
                }
            }
            errors.extend(terminate_detached_processes_blocking(&state, connection_key).await);
        }
        let mut last_outcomes = TerminationOutcomes::default();
        terminate_detached_process_variants_blocking(&state, connection_id, &mut last_outcomes)
            .await;
        errors.extend(last_outcomes.into_final_errors());

        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    /// Ends everything one client's sessions own when the daemon itself stops.
    ///
    /// Running hooks are cancelled first, so a command a copied profile started
    /// cannot outlive the process that owns it; then the sessions are disconnected
    /// and their hook processes awaited, bounded by the drain timeout.
    pub async fn shutdown_client(state: ServerState) -> Result<(), String> {
        // Set first, under the cache lock: a connect that is already inside a driver
        // either cached its session before this (the drain below sees it) or sees the
        // flag and closes what it opened.
        state.begin_closing().await;
        state.detached_processes.cancel_running_hooks();
        Self::disconnect_all(state.clone()).await?;
        // Re-list after the drain: a session that reached the cache just before the
        // flag was set, or that a hook phase cached again, is still closed.
        Self::disconnect_all(state).await
    }

    /// Ends what a client still owns when its own teardown ran out of its bound.
    ///
    /// Nothing here can block on a session that will not answer: the hooks are
    /// cancelled and every session is dropped with the cleanup a deadline expiry
    /// already runs, without the disconnect hooks that could hang the same way.
    pub async fn force_shutdown_client(state: ServerState) -> Result<(), String> {
        // A teardown that panicked may not have got as far as setting the flag.
        state.begin_closing().await;
        state.detached_processes.cancel_running_hooks();
        match Self::disconnect_all_findings(state, Duration::ZERO).await {
            Ok(()) => Ok(()),
            Err(findings) => {
                // A zero bound is the point: every session takes the fallback
                // path and reports its deadline notice. That is this teardown
                // working, not failing, so a notice is not handed back as an
                // error. A real cleanup failure is different: it says something
                // was left behind, and the shutdown that forced the teardown
                // must report it instead of logging it away.
                for notice in findings.notices() {
                    log::debug!("the forced teardown of a client reported: {notice}");
                }
                let failures = findings.failures();
                if failures.is_empty() {
                    Ok(())
                } else {
                    Err(failures.join("; "))
                }
            }
        }
    }

    pub(crate) async fn disconnect_all(state: ServerState) -> Result<(), String> {
        Self::disconnect_all_with_timeout(state, SHUTDOWN_DRAIN_TIMEOUT).await
    }

    pub(crate) async fn disconnect_all_with_timeout(
        state: ServerState,
        timeout: Duration,
    ) -> Result<(), String> {
        Self::disconnect_all_findings(state, timeout)
            .await
            .map_err(|findings| findings.joined())
    }

    /// Drains and cleans up every session, reporting what the bounded teardown
    /// found with deadline notices and cleanup failures kept apart.
    ///
    /// [`disconnect_all_with_timeout`] folds both into one message, which is
    /// what a whole-teardown report wants; [`force_shutdown_client`] runs at a
    /// zero bound, where the notices are expected and only the failures are
    /// errors.
    async fn disconnect_all_findings(
        state: ServerState,
        timeout: Duration,
    ) -> Result<(), TeardownFindings> {
        let deadline = Instant::now() + timeout;
        let mut connection_ids = {
            let cache = state.connection_cache.read().await;
            cache.connection_ids()
        };
        connection_ids.extend(state.detached_processes.connection_ids());
        connection_ids.sort_unstable();
        connection_ids.dedup();

        let mut findings = TeardownFindings::default();
        let mut termination_outcomes = TerminationOutcomes::default();
        let mut deferred_termination = Vec::new();
        for connection_id in connection_ids {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                findings.notice(format!(
                    "{connection_id}: shutdown drain exceeded {}ms",
                    timeout.as_millis()
                ));
                state.detached_processes.cancel_running_hooks();
                cleanup_connection_without_hooks(&state, &connection_id).await;
                deferred_termination.push(connection_id);
                continue;
            }

            match tokio::time::timeout(
                remaining,
                Self::disconnect_impl(state.clone(), &connection_id),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => findings.failure(format!("{connection_id}: {error}")),
                Err(_) => {
                    findings.notice(format!(
                        "{connection_id}: shutdown drain exceeded {}ms",
                        timeout.as_millis()
                    ));
                    state.detached_processes.cancel_running_hooks();
                    cleanup_connection_without_hooks(&state, &connection_id).await;
                    deferred_termination.push(connection_id);
                }
            }
        }

        let leftover_entries = state
            .detached_processes
            .pending_session_shutdowns()
            .take_all();
        drop(dispatch_session_shutdown(leftover_entries));

        for connection_id in deferred_termination {
            terminate_detached_process_variants_blocking(
                &state,
                &connection_id,
                &mut termination_outcomes,
            )
            .await;
        }
        let remaining_process_ids = state.detached_processes.connection_ids();
        for connection_id in remaining_process_ids {
            terminate_detached_process_variants_blocking(
                &state,
                &connection_id,
                &mut termination_outcomes,
            )
            .await;
        }
        findings.extend_failures(termination_outcomes.into_final_errors());

        if findings.is_empty() {
            Ok(())
        } else {
            Err(findings)
        }
    }

    async fn get_or_connect_cached(
        state: ServerState,
        connection_id: &str,
        database: Option<&str>,
    ) -> Result<Arc<dyn Connection>, String> {
        state.refuse_if_closing()?;

        let cache_key = database
            .map(|database| format!("{}:{}", connection_id, database))
            .unwrap_or_else(|| connection_id.to_string());

        {
            let cache = state.connection_cache.read().await;
            if let Some(connection) = cache.get(&cache_key)
                && connection.hop_failure().is_none()
            {
                return Ok(connection.connection());
            }
        }

        let _setup_guard = lock_connection_setup(&state, connection_id).await;

        // The client may have started closing while this waited for the lock.
        state.refuse_if_closing()?;

        Self::retire_dead_hop(&state, &cache_key).await?;

        {
            let cache = state.connection_cache.read().await;
            if let Some(connection) = cache.get(&cache_key) {
                return Ok(connection.connection());
            }
        }

        let connection = McpConnectionFactory::new(state.clone())
            .connect(connection_id, database)
            .await?;

        let mut cache = state.connection_cache.write().await;
        if state.is_closing() {
            // The daemon started stopping while this connect was inside a driver. The
            // session must not survive the teardown it raced with, and nothing else
            // holds this connection, so it is closed here.
            drop(cache);
            Self::close_unshared_session(connection).await?;
            return Err(state.closing_refusal());
        }
        if let Some(existing) = cache.get(&cache_key) {
            return Ok(existing.connection());
        }

        let trait_object = connection.connection();
        cache.insert(cache_key, connection);
        Ok(trait_object)
    }

    /// Drops a cached connection whose tunnel ended and says why, so this call
    /// fails with that and the next one connects again.
    async fn retire_dead_hop(state: &ServerState, cache_key: &str) -> Result<(), String> {
        let mut cache = state.connection_cache.write().await;
        let Some(reason) = cache.get(cache_key).and_then(|cached| cached.hop_failure()) else {
            return Ok(());
        };
        let stale = cache.take(cache_key);
        drop(cache);
        log::warn!("a cached connection was dropped: {reason}");
        let cleanup_errors = terminate_detached_processes(state, cache_key);
        drop(stale);
        if cleanup_errors.is_empty() {
            Err(reason)
        } else {
            Err(format!("{reason}; {}", cleanup_errors.join("; ")))
        }
    }

    /// Closes a session that was opened while its client was being torn down.
    ///
    /// The connection is not cached and nothing else holds it, so `Arc::get_mut`
    /// still applies and the driver's own `close` runs instead of the connection
    /// being dropped unclosed.
    async fn close_unshared_session(mut connection: Arc<CachedConnection>) -> Result<(), String> {
        tokio::task::spawn_blocking(move || match Arc::get_mut(&mut connection) {
            Some(cached) => cached
                .close()
                .map_err(|error| format!("closing the refused session failed: {error}")),
            None => Err("the refused session is still shared".to_string()),
        })
        .await
        .map_err(|error| format!("closing the refused session failed: {error}"))?
    }

    pub(crate) async fn connect_cached(
        state: ServerState,
        connection_id: &str,
    ) -> Result<Arc<dyn Connection>, String> {
        McpConnectionFactory::new(state)
            .connect_and_cache(connection_id)
            .await
    }
}

impl DbFluxServer {
    /// A call on a linked machine's connection goes there; every other one to
    /// the local handlers.
    async fn dispatch(
        &self,
        request: CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        if let Some(result) = self.machine_call(&request, &context.ct).await {
            return result;
        }

        let tool_call = rmcp::handler::server::tool::ToolCallContext::new(self, request, context);
        self.tool_router.call(tool_call).await
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for DbFluxServer {
    /// Lists the tools this connection offers; an agent stream on an
    /// operator's link hides the approval tools, which it can never call.
    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let mut tools = self.tool_router.list_all();
        if self.state.is_operator_link() {
            tools.retain(|tool| {
                !matches!(tool.name.as_ref(), "approve_execution" | "reject_execution")
            });
        }
        Ok(ListToolsResult {
            tools,
            meta: None,
            next_cursor: None,
        })
    }

    /// Dispatches a tool call with its arguments in scope, so governance can
    /// queue a call that needs approval and match it to an approval later.
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: rmcp::service::RequestContext<rmcp::RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let arguments = serde_json::Value::Object(request.arguments.clone().unwrap_or_default());
        let execution = ToolExecution::new(context.ct.child_token());
        let call = crate::governance::TOOL_CALL_ARGUMENTS
            .scope(arguments, execution.scope(self.dispatch(request, context)));
        #[cfg(feature = "telemetry")]
        let call = crate::telemetry_usage::scope_call(call);
        call.await
    }

    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(
            "DBFlux MCP Server - AI-powered database client with governance controls.\n\
             \n\
             Supports multiple database types:\n\
             • PostgreSQL, MySQL/MariaDB\n\
             • MongoDB, Redis, DynamoDB\n\
             • SQLite\n\
             \n\
             All operations are subject to role-based access control and audit logging.\n\
             \n\
             Approvals: a policy can require a person to approve a call. Such a call does not \
             run; it returns a normal (non-error) result whose structured content has code \
             \"approval_required\", a \"pending_id\" and \"wait_tool\". Then: (1) tell the user \
             that pending execution <pending_id> is waiting for their approval in DBFlux \
             (Workspace > Pending Approvals); (2) never call approve_execution or \
             reject_execution, which are always denied to MCP clients; (3) call \
             wait_for_approval with the pending_id instead of polling get_pending_execution: it \
             waits a bounded time (default 60 s, max 120 s) and returns status \"approved\", \
             \"rejected\" (with the user's reason), \"expired\" or \"still_pending\"; on \
             \"still_pending\" call it again (an agent that can run a background command may instead \
             run the \"watch_command\" from the result: it prints one JSON line and exits when \
             the request is decided); (4) when it is \"approved\", repeat the identical \
             call (same tool, same arguments) and it runs once. A rejected or expired call, or one \
             repeated with different arguments, is queued again instead of running.",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "aws")]
    mod access;
    mod auth_profile;
    mod client_isolation;
    mod daemon_hooks;
    mod execution_cancellation;
    mod relaxed_refs;
    #[cfg(unix)]
    mod shutdown;

    use dbflux_core::secrecy::{ExposeSecret, SecretString};
    use dbflux_core::{
        ConnectionHooks, ConnectionOverrides, ConnectionProfile, DbConfig, DbDriver, DbError,
        DbKind, FormValues, HookFailureMode, HookKind, NoopSecretStore, QueryHandle, QueryRequest,
        SchemaLoadingStrategy, SchemaSnapshot, SqlDialect, ValueRef,
    };
    // Only the unix-only drain tests read a query result.
    #[cfg(unix)]
    use dbflux_core::QueryResult;
    use dbflux_mcp::McpRuntime;
    use dbflux_test_support::FakeDriver;
    use std::io::Write;
    use std::sync::{Arc, Mutex};
    use std::time::Instant;
    use tokio::sync::RwLock;

    #[derive(Debug, Clone)]
    struct ConnectInvocation {
        profile: ConnectionProfile,
        password: Option<String>,
    }

    /// What a connection made over a provided stream was handed.
    struct TransportedConnection {
        profile: ConnectionProfile,
        password: Option<String>,
        route: String,
    }

    #[derive(Clone)]
    struct RecordingDriver {
        inner: FakeDriver,
        invocations: Arc<Mutex<Vec<ConnectInvocation>>>,
        transported: Arc<Mutex<Vec<TransportedConnection>>>,
        /// The profiles of the connections made without pipeline overrides.
        direct: Arc<Mutex<Vec<ConnectionProfile>>>,
        event_trace: Option<std::path::PathBuf>,
        connect_delay: Option<Duration>,
        connect_gate: Option<ConnectGate>,
    }

    /// A gate that holds a driver connect inside `record_connection` until the
    /// test releases it, so a test can synchronize on the connect being in
    /// progress instead of sleeping and hoping the delay was long enough.
    #[derive(Clone)]
    struct ConnectGate {
        entered: Arc<tokio::sync::watch::Sender<bool>>,
        release: Arc<(Mutex<bool>, std::sync::Condvar)>,
    }

    impl ConnectGate {
        /// The gate, and the receiver its entry is observed through.
        fn new() -> (Self, tokio::sync::watch::Receiver<bool>) {
            let (entered, entered_receiver) = tokio::sync::watch::channel(false);
            (
                Self {
                    entered: Arc::new(entered),
                    release: Arc::new((Mutex::new(false), std::sync::Condvar::new())),
                },
                entered_receiver,
            )
        }

        /// Releases the connect the gate is holding.
        fn release(&self) {
            let (lock, changed) = &*self.release;
            let mut released = lock.lock().expect("connect gate lock");
            *released = true;
            drop(released);
            changed.notify_all();
        }
    }

    impl RecordingDriver {
        fn new(inner: FakeDriver) -> Self {
            Self {
                inner,
                invocations: Arc::new(Mutex::new(Vec::new())),
                event_trace: None,
                connect_delay: None,
                connect_gate: None,
                transported: Arc::default(),
                direct: Arc::default(),
            }
        }

        fn with_connect_delay(mut self, delay: Duration) -> Self {
            self.connect_delay = Some(delay);
            self
        }

        fn with_connect_gate(mut self, gate: ConnectGate) -> Self {
            self.connect_gate = Some(gate);
            self
        }

        fn with_event_trace(mut self, path: std::path::PathBuf) -> Self {
            self.event_trace = Some(path);
            self
        }

        fn record_connection(&self) {
            if let Some(gate) = &self.connect_gate {
                // `send_replace` stores the value even when no one watches: what
                // matters is that a watcher never misses the entry, and it cannot
                // fail, so there is no result to discard.
                gate.entered.send_replace(true);
                let (lock, changed) = &*gate.release;
                let mut released = lock.lock().expect("connect gate lock");
                while !*released {
                    released = changed.wait(released).expect("connect gate wait");
                }
            }
            if let Some(delay) = self.connect_delay {
                std::thread::sleep(delay);
            }
            if let Some(path) = &self.event_trace {
                use std::io::Write;

                let mut trace = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .expect("open hook event trace");
                writeln!(trace, "driver").expect("record driver connection");
            }
        }

        fn invocations(&self) -> Vec<ConnectInvocation> {
            self.invocations
                .lock()
                .expect("recording driver mutex poisoned")
                .clone()
        }
    }

    impl DbDriver for RecordingDriver {
        fn kind(&self) -> DbKind {
            self.inner.kind()
        }

        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            self.inner.metadata()
        }

        fn driver_key(&self) -> dbflux_core::DriverKey {
            self.inner.driver_key()
        }

        fn form_definition(&self) -> &dbflux_core::DriverFormDef {
            self.inner.form_definition()
        }

        fn build_config(&self, values: &FormValues) -> Result<DbConfig, dbflux_core::DbError> {
            self.inner.build_config(values)
        }

        fn extract_values(&self, config: &DbConfig) -> FormValues {
            self.inner.extract_values(config)
        }

        fn connect_with_secrets(
            &self,
            profile: &ConnectionProfile,
            password: Option<&SecretString>,
            ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn Connection>, dbflux_core::DbError> {
            self.record_connection();
            if let Ok(mut direct) = self.direct.lock() {
                direct.push(profile.clone());
            }
            self.inner
                .connect_with_secrets(profile, password, ssh_secret)
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test recording driver: mutex poisoning makes the fixture's recorded \
                state untrustworthy, so aborting the test is intentional"
        )]
        fn connect_with_transport(
            &self,
            profile: &ConnectionProfile,
            password: Option<&SecretString>,
            ssh_secret: Option<&SecretString>,
            transport: Arc<dyn dbflux_core::StreamDialer>,
        ) -> Result<Box<dyn Connection>, dbflux_core::DbError> {
            self.record_connection();
            self.transported
                .lock()
                .expect("recording driver mutex poisoned")
                .push(TransportedConnection {
                    profile: profile.clone(),
                    password: password.map(|value| value.expose_secret().to_string()),
                    route: transport.route().via,
                });
            self.inner
                .connect_with_secrets(profile, password, ssh_secret)
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test recording driver: mutex poisoning makes the fixture's recorded \
                state untrustworthy, so aborting the test is intentional"
        )]
        fn connect_with_overrides(
            &self,
            profile: &ConnectionProfile,
            overrides: &ConnectionOverrides,
        ) -> Result<Box<dyn Connection>, dbflux_core::DbError> {
            self.record_connection();
            self.invocations
                .lock()
                .expect("recording driver mutex poisoned")
                .push(ConnectInvocation {
                    profile: profile.clone(),
                    password: overrides
                        .password
                        .as_ref()
                        .map(|value| value.expose_secret().to_string()),
                });

            self.inner.connect_with_overrides(profile, overrides)
        }

        fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), dbflux_core::DbError> {
            self.inner.test_connection(profile)
        }
    }

    /// In-memory secret store so tests can exercise the keyring-backed
    /// resolution paths without touching the OS keyring.
    #[derive(Default)]
    struct InMemorySecretStore {
        secrets: Mutex<HashMap<String, String>>,
    }

    impl dbflux_core::SecretStore for InMemorySecretStore {
        fn is_available(&self) -> bool {
            true
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test in-memory secret store: mutex poisoning makes the fixture's \
                secret map untrustworthy, so aborting the test is intentional"
        )]
        fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, dbflux_core::DbError> {
            Ok(self
                .secrets
                .lock()
                .expect("secret store mutex poisoned")
                .get(secret_ref)
                .map(|value| SecretString::from(value.clone())))
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test in-memory secret store: mutex poisoning makes the fixture's \
                secret map untrustworthy, so aborting the test is intentional"
        )]
        fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), dbflux_core::DbError> {
            self.secrets
                .lock()
                .expect("secret store mutex poisoned")
                .insert(secret_ref.to_string(), value.expose_secret().to_string());
            Ok(())
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test in-memory secret store: mutex poisoning makes the fixture's \
                secret map untrustworthy, so aborting the test is intentional"
        )]
        fn delete(&self, secret_ref: &str) -> Result<(), dbflux_core::DbError> {
            self.secrets
                .lock()
                .expect("secret store mutex poisoned")
                .remove(secret_ref);
            Ok(())
        }
    }

    fn test_state_with_driver(
        driver_id: &str,
        driver: Arc<dyn DbDriver>,
        profile: ConnectionProfile,
    ) -> ServerState {
        test_state_with_profiles_and_errors(
            driver_id,
            driver,
            vec![profile],
            HashMap::new(),
            Box::new(NoopSecretStore),
        )
    }

    fn test_state_with_driver_and_store(
        driver_id: &str,
        driver: Arc<dyn DbDriver>,
        profile: ConnectionProfile,
        secret_store: Box<dyn dbflux_core::SecretStore>,
    ) -> ServerState {
        test_state_with_profiles_and_errors(
            driver_id,
            driver,
            vec![profile],
            HashMap::new(),
            secret_store,
        )
    }

    fn test_state_with_profiles_and_errors(
        driver_id: &str,
        driver: Arc<dyn DbDriver>,
        profiles: Vec<ConnectionProfile>,
        profile_load_errors: HashMap<uuid::Uuid, String>,
        secret_store: Box<dyn dbflux_core::SecretStore>,
    ) -> ServerState {
        let audit_path = dbflux_audit::temp_sqlite_path("server_test_audit.sqlite");
        let audit_service = dbflux_audit::AuditService::new_sqlite(&audit_path)
            .expect("failed to create test audit service");

        let profile_manager =
            dbflux_core::ProfileManager::with_profiles_and_errors(profiles, profile_load_errors);

        ServerState {
            client_id: "test-client".to_string(),
            runtime: Arc::new(RwLock::new(McpRuntime::new(
                audit_service,
                Arc::new(dbflux_approval::InMemoryPendingExecutionStore::default()),
            ))),
            profile_manager: Arc::new(RwLock::new(profile_manager)),
            auth_profile_manager: Arc::new(RwLock::new(dbflux_core::AuthProfileManager::default())),
            driver_registry: Arc::new(HashMap::from([(driver_id.to_string(), driver)])),
            auth_provider_registry: Arc::new(HashMap::new()),
            secret_provider_registry: Arc::new(HashMap::new()),
            driver_settings: Arc::new(HashMap::new()),
            connection_cache: Arc::new(
                RwLock::new(crate::connection_cache::ConnectionCache::new()),
            ),
            connection_setup_lock: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            detached_processes: Arc::new(crate::state::DetachedProcessRegistry::new()),
            closing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            secret_manager: Arc::new(dbflux_core::SecretManager::new(secret_store)),
            mcp_enabled_by_default: true,
            hooks_enabled: true,
            egress: dbflux_core::EgressMode::Local,
            profile_store_path: None,
        }
    }

    fn process_hook(
        trace: &std::path::Path,
        phase: &str,
        fail: bool,
    ) -> dbflux_core::ConnectionHook {
        let mut env = HashMap::from([
            (
                "DBFLUX_MCP_HOOK_TEST_TRACE".to_string(),
                trace.to_string_lossy().into_owned(),
            ),
            ("DBFLUX_MCP_HOOK_TEST_PHASE".to_string(), phase.to_string()),
            (
                "PATH".to_string(),
                std::env::var("PATH").expect("test process PATH"),
            ),
        ]);
        if fail {
            env.insert("DBFLUX_MCP_HOOK_TEST_FAIL".to_string(), "1".to_string());
        }

        dbflux_core::ConnectionHook {
            enabled: true,
            kind: HookKind::Command {
                command: std::env::current_exe()
                    .expect("test executable path")
                    .to_string_lossy()
                    .into_owned(),
                args: vec!["mcp_hook_child".to_string(), "--nocapture".to_string()],
            },
            cwd: None,
            env,
            inherit_env: false,
            env_denylist: Vec::new(),
            timeout_ms: Some(10_000),
            execution_mode: dbflux_core::HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Disconnect,
        }
    }

    fn pipeline_profile_with_hooks(hooks: ConnectionHooks) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("hooked-pg", DbConfig::default_postgres());
        profile
            .value_refs
            .insert("host".to_string(), ValueRef::literal("hook-test.example"));
        profile.hooks = Some(hooks);
        profile
    }

    /// Where the hook child of `trace` records its process id.
    fn hook_pid_file(trace: &std::path::Path) -> std::path::PathBuf {
        let mut name = trace.as_os_str().to_owned();
        name.push(".pids");
        std::path::PathBuf::from(name)
    }

    /// The pids the hook children of `trace` recorded so far.
    fn recorded_hook_pids(trace: &std::path::Path) -> Vec<u32> {
        std::fs::read_to_string(hook_pid_file(trace))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.trim().parse().ok())
            .collect()
    }

    fn process_is_running(pid: u32) -> bool {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(std::process::Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }

    /// Waits until every hook child of `trace` that got as far as recording its
    /// pid has ended, which is the event a stop produces. A fixed sleep proved the same thing only by hoping the
    /// process would have completed inside it.
    async fn wait_for_hook_processes_to_stop(trace: &std::path::Path) {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let pids = recorded_hook_pids(trace);
            // A child stopped before its test body ran never recorded a pid, and
            // is as stopped as one that did.
            if !pids.iter().any(|pid| process_is_running(*pid)) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "a hook process was still running 20s after it was stopped: {pids:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[test]
    fn mcp_hook_child() {
        let Ok(trace_path) = std::env::var("DBFLUX_MCP_HOOK_TEST_TRACE") else {
            return;
        };
        let phase = std::env::var("DBFLUX_MCP_HOOK_TEST_PHASE").expect("hook phase");
        {
            // The pid goes to its own file so the phase trace the tests compare
            // stays exactly the phases.
            use std::io::Write;

            let mut pids = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(hook_pid_file(std::path::Path::new(&trace_path)))
                .expect("open hook pid file");
            // One write per line: `writeln!` on a file issues the number and
            // the newline as separate writes, and two hook children appending
            // at once interleave them into one unparsable "pidpid" line.
            pids.write_all(format!("{}\n", std::process::id()).as_bytes())
                .expect("record hook pid");
        }
        let mut trace = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(trace_path)
            .expect("open hook event trace");
        let phase = if std::env::var_os("DBFLUX_MCP_HOOK_TEST_RECORD_DATABASE").is_some() {
            format!(
                "{phase}:{}",
                std::env::var("DBFLUX_DATABASE").expect("hook database context")
            )
        } else {
            phase
        };
        writeln!(trace, "{phase}").expect("record hook event");
        if let Ok(ready_signal) = std::env::var("DBFLUX_MCP_HOOK_TEST_READY_SIGNAL") {
            println!("{ready_signal}");
            std::io::stdout()
                .flush()
                .expect("flush hook readiness signal");
        }
        if let Ok(sleep_ms) = std::env::var("DBFLUX_MCP_HOOK_TEST_SLEEP_MS") {
            std::thread::sleep(Duration::from_millis(
                sleep_ms.parse().expect("test sleep duration"),
            ));
            let mut trace = std::fs::OpenOptions::new()
                .append(true)
                .open(std::env::var("DBFLUX_MCP_HOOK_TEST_TRACE").expect("hook trace path"))
                .expect("reopen hook event trace");
            writeln!(trace, "complete").expect("record hook completion");
        }
        if let Ok(gate_path) = std::env::var("DBFLUX_MCP_HOOK_TEST_WAIT_FOR_FILE") {
            // Block until the test creates the gate file, so a hook can be held
            // open for a deterministic duration instead of a fixed sleep.
            let gate = std::path::PathBuf::from(gate_path);
            let give_up_at = Instant::now() + Duration::from_secs(120);
            while !gate.exists() && Instant::now() < give_up_at {
                std::thread::sleep(Duration::from_millis(10));
            }
            let mut trace = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(std::env::var("DBFLUX_MCP_HOOK_TEST_TRACE").expect("hook trace path"))
                .expect("reopen hook event trace");
            writeln!(trace, "complete").expect("record hook completion");
        }
        if let Ok(secret) = std::env::var("DBFLUX_MCP_HOOK_TEST_SECRET") {
            eprintln!("{secret}");
        }
        if std::env::var_os("DBFLUX_MCP_HOOK_TEST_FAIL").is_some() {
            std::process::exit(1);
        }
    }

    #[tokio::test]
    async fn connection_factory_runs_connect_hooks_around_driver_connect() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        hooks
            .pre_connect
            .push(process_hook(&trace, "pre_connect", false));
        hooks
            .post_connect
            .push(process_hook(&trace, "post_connect", false));
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .expect("connection should succeed");

        let events = std::fs::read_to_string(trace).expect("hook and driver events");
        assert_eq!(
            events.lines().collect::<Vec<_>>(),
            ["pre_connect", "driver", "post_connect"]
        );

        let runtime = state.runtime.read().await;
        let filter = dbflux_audit::query::AuditQueryFilter {
            category: Some("hook".to_string()),
            object_type: Some("connection_hook".to_string()),
            ..Default::default()
        };
        let audit_events = runtime
            .audit_service()
            .query_extended(&filter)
            .expect("hook audit events");
        assert_eq!(audit_events.len(), 2);
        assert!(audit_events.iter().all(|event| {
            event.action.as_deref() == Some("hook_execute")
                && event.outcome.as_deref() == Some("success")
        }));
        let audit_json = serde_json::to_string(&audit_events).expect("serialize hook audit events");
        assert!(!audit_json.contains("DBFLUX_MCP_HOOK_TEST_TRACE"));
        assert!(audit_json.contains("hook_index"));
    }

    fn short_connect_deadlines() -> ConnectDeadlines {
        ConnectDeadlines {
            stage: Duration::from_millis(500),
            login: Duration::from_millis(500),
            driver_connect: Duration::from_millis(100),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pipeline_connect_times_out_naming_the_driver_stage_and_closes_late_connection() {
        let inner = FakeDriver::new(DbKind::Postgres);
        let driver =
            RecordingDriver::new(inner.clone()).with_connect_delay(Duration::from_millis(300));
        let profile = pipeline_profile_with_hooks(ConnectionHooks::default());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", Arc::new(driver), profile);

        let error = McpConnectionFactory::new(state)
            .with_deadlines(short_connect_deadlines())
            .connect(&connection_id, None)
            .await
            .err()
            .expect("a slow driver connect must time out");

        assert_eq!(
            error,
            "Connection timed out after 100ms while Connecting (postgres)"
        );
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            while inner.stats().close_calls == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(closed.is_ok(), "the late connection must be closed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn direct_connect_times_out_naming_the_driver_stage() {
        let inner = FakeDriver::new(DbKind::Postgres);
        let driver =
            RecordingDriver::new(inner.clone()).with_connect_delay(Duration::from_millis(300));
        let profile = ConnectionProfile::new("slow-direct", DbConfig::default_postgres());
        assert!(!profile.uses_pipeline());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", Arc::new(driver), profile);

        let error = McpConnectionFactory::new(state)
            .with_deadlines(short_connect_deadlines())
            .connect(&connection_id, None)
            .await
            .err()
            .expect("a slow driver connect must time out");

        assert_eq!(
            error,
            "Connection timed out after 100ms while Connecting (postgres)"
        );
    }

    #[tokio::test]
    async fn direct_connection_factory_runs_connect_hooks_around_driver_connect() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        hooks
            .pre_connect
            .push(process_hook(&trace, "pre_connect", false));
        hooks
            .post_connect
            .push(process_hook(&trace, "post_connect", false));
        let mut profile = ConnectionProfile::new("direct-hooked-pg", DbConfig::default_postgres());
        profile.hooks = Some(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .expect("direct connection should succeed");

        let events = std::fs::read_to_string(trace).expect("hook and driver events");
        assert_eq!(
            events.lines().collect::<Vec<_>>(),
            ["pre_connect", "driver", "post_connect"]
        );
    }

    #[tokio::test]
    async fn pre_connect_hook_failure_prevents_driver_connect() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        let mut disabled_hook = process_hook(&trace, "pre_connect", false);
        disabled_hook.enabled = false;
        hooks.pre_connect.push(disabled_hook);
        let mut failing_hook = process_hook(&trace, "pre_connect", true);
        failing_hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SECRET".to_string(),
            "private-hook-output".to_string(),
        );
        hooks.pre_connect.push(failing_hook);
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        let error = DbFluxServer::get_or_connect(state.clone(), &connection_id)
            .await
            .err()
            .expect("failed PreConnect hook must abort connection");

        assert!(error.contains("Pre-connect hook #2 failed"));
        assert!(!error.contains("private-hook-output"));
        assert!(!error.contains("mcp_hook_child"));
        assert!(driver.invocations().is_empty());
        assert!(
            state
                .connection_cache
                .read()
                .await
                .get(&connection_id)
                .is_none()
        );

        let runtime = state.runtime.read().await;
        let filter = dbflux_audit::query::AuditQueryFilter {
            category: Some("hook".to_string()),
            object_type: Some("connection_hook".to_string()),
            ..Default::default()
        };
        let audit_events = runtime
            .audit_service()
            .query_extended(&filter)
            .expect("failed PreConnect audit event");
        assert!(audit_events.iter().any(|event| {
            event.object_id.as_deref() == Some("pre-connect:2")
                && event.action.as_deref() == Some("hook_execute_failed")
        }));
    }

    #[tokio::test]
    async fn unsupported_lua_hook_error_names_phase_and_hook() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        let mut disabled = process_hook(&trace, "pre_connect", false);
        disabled.enabled = false;
        hooks.pre_connect.push(disabled);
        hooks.pre_connect.push(dbflux_core::ConnectionHook {
            enabled: true,
            kind: HookKind::Lua {
                source: dbflux_core::ScriptSource::Inline {
                    content: String::new(),
                },
                capabilities: dbflux_core::LuaCapabilities::default(),
            },
            cwd: None,
            env: HashMap::new(),
            inherit_env: false,
            env_denylist: Vec::new(),
            timeout_ms: None,
            execution_mode: dbflux_core::HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: HookFailureMode::Disconnect,
        });
        hooks
            .pre_connect
            .push(process_hook(&trace, "pre_connect", false));
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        let error = DbFluxServer::get_or_connect(state.clone(), &connection_id)
            .await
            .err()
            .expect("unsupported Lua hook must abort connection");

        assert!(error.contains("Pre-connect hook #2"));
        assert!(error.contains("Lua hooks require"));
        assert!(driver.invocations().is_empty());
        assert!(
            !trace.exists(),
            "later hooks must not run after Lua rejection"
        );

        let runtime = state.runtime.read().await;
        let filter = dbflux_audit::query::AuditQueryFilter {
            category: Some("hook".to_string()),
            object_type: Some("connection_hook".to_string()),
            ..Default::default()
        };
        let audit_events = runtime
            .audit_service()
            .query_extended(&filter)
            .expect("Lua rejection audit event");
        assert_eq!(audit_events.len(), 1);
        assert_eq!(audit_events[0].object_id.as_deref(), Some("pre-connect:2"));
        assert_eq!(
            audit_events[0].action.as_deref(),
            Some("hook_execute_failed")
        );
    }

    #[tokio::test]
    async fn profile_hook_load_error_only_blocks_that_profile_before_pre_connect() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut unavailable = ConnectionProfile::new("invalid-hooks", DbConfig::default_postgres());
        let mut hooks = ConnectionHooks::default();
        hooks
            .pre_connect
            .push(process_hook(&trace, "pre_connect", false));
        unavailable.hooks = Some(hooks);
        let unavailable_id = unavailable.id;
        let available = ConnectionProfile::new("valid-profile", DbConfig::default_postgres());
        let available_id = available.id;
        let state = test_state_with_profiles_and_errors(
            "postgres",
            driver_handle,
            vec![unavailable, available],
            HashMap::from([(
                unavailable_id,
                "invalid persisted hook configuration".to_string(),
            )]),
            Box::new(NoopSecretStore),
        );

        let error = McpConnectionFactory::new(state.clone())
            .connect(&unavailable_id.to_string(), None)
            .await
            .err()
            .expect("invalid profile must remain unavailable");
        assert_eq!(error, "invalid persisted hook configuration");
        assert!(driver.invocations().is_empty());
        assert!(
            !trace.exists(),
            "PreConnect must not run for invalid profile"
        );

        McpConnectionFactory::new(state)
            .connect(&available_id.to_string(), None)
            .await
            .expect("unrelated valid profile should remain connectable");
        assert_eq!(
            std::fs::read_to_string(trace)
                .expect("driver trace")
                .lines()
                .collect::<Vec<_>>(),
            ["driver"]
        );
    }

    #[tokio::test]
    async fn detached_pre_connect_requires_a_nonempty_ready_signal() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;

        for ready_signal in [None, Some(String::new())] {
            let mut hook = process_hook(&trace, "pre_connect", false);
            hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
            hook.ready_signal = ready_signal;
            let mut hooks = ConnectionHooks::default();
            hooks.pre_connect.push(hook);
            let profile = pipeline_profile_with_hooks(hooks);
            let connection_id = profile.id.to_string();
            let state = test_state_with_driver("postgres", driver_handle.clone(), profile);

            let error = McpConnectionFactory::new(state)
                .connect(&connection_id, None)
                .await
                .err()
                .expect("detached PreConnect hook without a signal must fail");

            assert!(error.contains("Pre-connect hook #1"));
            assert!(error.contains("ready signal"));
        }

        assert!(driver.invocations().is_empty());
        assert!(
            !trace.exists(),
            "invalid detached hooks must be rejected before spawning"
        );
    }

    #[tokio::test]
    async fn detached_pre_connect_pipeline_skips_original_endpoint_probe() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let mut hook = process_hook(&trace, "pre_connect", false);
        hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        hook.ready_signal = Some("HOOK_READY".to_string());
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_READY_SIGNAL".to_string(),
            "HOOK_READY".to_string(),
        );
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "10000".to_string(),
        );
        let mut hooks = ConnectionHooks::default();
        hooks.pre_connect.push(hook);
        let mut profile = pipeline_profile_with_hooks(hooks);
        profile
            .value_refs
            .insert("host".to_string(), ValueRef::literal("127.0.0.1"));
        if let DbConfig::Postgres { host, .. } = &mut profile.config {
            *host = "invalid host".to_string();
        }
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);
        let connection = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .expect("pipeline connect should not probe the unresolved profile endpoint");
        state
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);
        DbFluxServer::disconnect_impl(state, &connection_id)
            .await
            .expect("disconnect should stop the detached hook");

        let events = std::fs::read_to_string(trace).expect("hook and driver events");
        assert!(events.lines().any(|event| event == "pre_connect"));
        assert!(events.lines().any(|event| event == "driver"));
        assert!(!events.lines().any(|event| event == "complete"));
    }

    /// Replacing a credential closes the sessions of every agent on that
    /// connection and leaves the other connections and agents alone.
    #[cfg(unix)]
    #[tokio::test]
    async fn closing_a_connections_sessions_reaches_every_agent_that_holds_one() {
        let profile = ConnectionProfile::new("shared", DbConfig::default_postgres());
        let other = ConnectionProfile::new("other", DbConfig::default_postgres());
        let (shared_id, other_id) = (profile.id.to_string(), other.id.to_string());
        let driver = Arc::new(FakeDriver::new(DbKind::Postgres)) as Arc<dyn DbDriver>;
        let shared = test_state_with_profiles_and_errors(
            "postgres",
            driver,
            vec![profile, other],
            HashMap::new(),
            Box::new(NoopSecretStore),
        );
        let agent_a = shared.for_client("agent-a");
        let agent_b = shared.for_client("agent-b");
        let agent_idle = shared.for_client("agent-idle");
        for (agent, id) in [
            (&agent_a, &shared_id),
            (&agent_b, &shared_id),
            (&agent_b, &other_id),
        ] {
            let connection = McpConnectionFactory::new(agent.clone())
                .connect(id, None)
                .await
                .expect("connect");
            agent
                .connection_cache
                .write()
                .await
                .insert(id.clone(), connection);
        }

        let (closed, failures) = crate::daemon::close_sessions_on(
            vec![
                ("agent-a".to_string(), agent_a.clone()),
                ("agent-b".to_string(), agent_b.clone()),
                ("agent-idle".to_string(), agent_idle),
            ],
            &shared_id,
        )
        .await;

        assert_eq!((closed, failures.as_slice()), (2, [].as_slice()));
        for agent in [&agent_a, &agent_b] {
            assert!(
                agent
                    .connection_cache
                    .read()
                    .await
                    .get(&shared_id)
                    .is_none()
            );
        }
        assert!(
            agent_b
                .connection_cache
                .read()
                .await
                .get(&other_id)
                .is_some(),
            "another connection of the same agent keeps its session"
        );
    }

    #[tokio::test]
    async fn detached_process_termination_skips_a_reaped_child() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let profile = ConnectionProfile::new("detached-exit", DbConfig::default_postgres());
        let mut context = HookContext::from_profile(&profile);
        context.phase = Some(HookPhase::PreConnect);
        let mut hook = process_hook(&trace, "pre_connect", false);
        hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "50".to_string(),
        );

        let (sender, receiver) = dbflux_core::detached_process_channel();
        let cancel_token = CancelToken::new();
        ProcessExecutor
            .execute_hook(&hook, &context, &cancel_token, None, None, Some(&sender))
            .expect("detached hook should spawn");
        let handle = receiver.try_iter().next().expect("detached process handle");
        let process = start_detached_hook_process(handle).expect("start process supervisor");
        let shared = Arc::clone(&process.shared);

        tokio::time::timeout(Duration::from_secs(5), async {
            while !shared.finished.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("supervisor should reap the hook process");

        assert!(!shared.terminated.load(Ordering::SeqCst));
        terminate_shared_detached_process(&shared).expect("reaped process is already stopped");
        assert!(!shared.terminated.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn detached_pre_connect_waits_for_signal_and_endpoint_and_disconnect_stops_process() {
        use std::net::TcpListener;

        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let probe = TcpListener::bind(("127.0.0.1", 0)).expect("reserve endpoint port");
        let port = probe.local_addr().expect("endpoint address").port();
        drop(probe);

        // Set before the listener binds, so the connect can only see it set if
        // it waited for the endpoint. Setting it after the bind would race the
        // server's probe, which can succeed as soon as the socket listens.
        // Timing the connect instead failed under load: the setup below eats
        // into the endpoint's delay.
        let endpoint_binding = Arc::new(AtomicBool::new(false));
        let endpoint = std::thread::spawn({
            let endpoint_binding = Arc::clone(&endpoint_binding);
            move || {
                std::thread::sleep(Duration::from_millis(250));
                endpoint_binding.store(true, Ordering::SeqCst);
                let listener = TcpListener::bind(("127.0.0.1", port)).expect("bind hook endpoint");
                listener.accept().expect("accept readiness probe");
            }
        });

        let mut hook = process_hook(&trace, "pre_connect", false);
        hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        hook.ready_signal = Some("HOOK_READY".to_string());
        hook.timeout_ms = Some(5_000);
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_READY_SIGNAL".to_string(),
            "HOOK_READY".to_string(),
        );
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "1500".to_string(),
        );
        let mut hooks = ConnectionHooks::default();
        hooks.pre_connect.push(hook);
        let mut profile = ConnectionProfile::new("detached-hook", DbConfig::default_postgres());
        profile.hooks = Some(hooks);
        if let DbConfig::Postgres {
            host,
            port: config_port,
            ..
        } = &mut profile.config
        {
            *host = "127.0.0.1".to_string();
            *config_port = port;
        }
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);
        let connection = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .expect("hook signal and endpoint should permit connection");

        assert!(
            endpoint_binding.load(Ordering::SeqCst),
            "the connect must wait until the hook endpoint is listening"
        );
        endpoint.join().expect("endpoint listener thread");
        state
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);
        DbFluxServer::disconnect_impl(state.clone(), &connection_id)
            .await
            .expect("disconnect should stop detached hook");
        wait_for_hook_processes_to_stop(&trace).await;

        let events = std::fs::read_to_string(trace).expect("hook events");
        assert!(events.lines().any(|event| event == "pre_connect"));
        assert!(!events.lines().any(|event| event == "complete"));
        assert!(state.detached_processes.connection_ids().is_empty());
    }

    /// A detached pre-connect hook that reports ready on `HOOK_READY`, lives
    /// `sleep_ms` and then writes `complete` to `trace`.
    fn detached_pre_connect_hook(
        trace: &std::path::Path,
        sleep_ms: u64,
    ) -> dbflux_core::ConnectionHook {
        let mut hook = process_hook(trace, "pre_connect", false);
        hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        hook.ready_signal = Some("HOOK_READY".to_string());
        hook.timeout_ms = Some(5_000);
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_READY_SIGNAL".to_string(),
            "HOOK_READY".to_string(),
        );
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            sleep_ms.to_string(),
        );
        hook
    }

    fn profile_with_pre_connect_hook(
        hook: dbflux_core::ConnectionHook,
        endpoint_port: u16,
    ) -> ConnectionProfile {
        let mut hooks = ConnectionHooks::default();
        hooks.pre_connect.push(hook);
        let mut profile = ConnectionProfile::new("detached-hook", DbConfig::default_postgres());
        // The pre-connect machinery probes the profile's host and port before
        // the fake driver runs; pointing it at a listener the test owns keeps a
        // clean machine — nothing on localhost:5432 — behaving like one that
        // happens to run a database there.
        if let DbConfig::Postgres { host, port, .. } = &mut profile.config {
            *host = "127.0.0.1".to_string();
            *port = endpoint_port;
        }
        profile.hooks = Some(hooks);
        profile
    }

    fn complete_events(trace: &std::path::Path) -> usize {
        std::fs::read_to_string(trace)
            .unwrap_or_default()
            .lines()
            .filter(|event| *event == "complete")
            .count()
    }

    /// One agent's disconnect must not reach another agent's detached processes
    /// (C2'): the processes belong to the sessions the kernel-attested identity
    /// opened, not to the profile they happen to share.
    #[tokio::test]
    async fn one_agents_disconnect_does_not_kill_another_agents_detached_hook() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        // The listener the pre-connect endpoint probe targets, alive for the
        // whole test so both of B's connects find it listening.
        let endpoint =
            std::net::TcpListener::bind(("127.0.0.1", 0)).expect("bind the hook endpoint");
        let endpoint_port = endpoint.local_addr().expect("hook endpoint address").port();
        let profile =
            profile_with_pre_connect_hook(detached_pre_connect_hook(&trace, 3_000), endpoint_port);
        let connection_id = profile.id.to_string();

        let shared = test_state_with_driver("postgres", driver_handle, profile);
        let agent_a = shared.for_client("agent-a");
        let agent_b = shared.for_client("agent-b");

        // B connects through its own state; its detached hook keeps running.
        let connection = McpConnectionFactory::new(agent_b.clone())
            .connect(&connection_id, None)
            .await
            .expect("the ready signal permits the connection");
        agent_b
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);

        // A has no session at all, so its disconnect must be a no-op for B.
        DbFluxServer::disconnect_impl(agent_a.clone(), &connection_id)
            .await
            .expect("A's disconnect has nothing of its own to stop");
        // The hook finishes 3 s after it starts; a loaded runner can take
        // longer to get a core, so wait for the event instead of a fixed sleep.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while complete_events(&trace) == 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        assert!(
            agent_b
                .connection_cache
                .read()
                .await
                .get(&connection_id)
                .is_some(),
            "B keeps the session it opened"
        );
        assert_eq!(
            complete_events(&trace),
            1,
            "B's detached hook ran to completion despite A's disconnect"
        );

        // The control, per client: B's own disconnect does stop its process.
        let connection = McpConnectionFactory::new(agent_b.clone())
            .connect(&connection_id, None)
            .await
            .expect("a second detached hook reports ready");
        agent_b
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);
        DbFluxServer::disconnect_impl(agent_b.clone(), &connection_id)
            .await
            .expect("B's own disconnect stops its detached hook");
        wait_for_hook_processes_to_stop(&trace).await;

        assert_eq!(
            complete_events(&trace),
            1,
            "B's own disconnect stopped the second process before it completed"
        );
        assert!(
            agent_b
                .connection_cache
                .read()
                .await
                .get(&connection_id)
                .is_none(),
            "B's own disconnect retired B's session"
        );
        assert!(
            agent_b.detached_processes.connection_ids().is_empty(),
            "B's own disconnect left no detached process behind"
        );
    }

    /// The pending-session-shutdown set is per agent too: the cleanup a deadline
    /// expiry runs for one agent must not claim another agent's sessions (C2').
    #[tokio::test]
    async fn one_agents_cleanup_does_not_claim_another_agents_pending_sessions() {
        let driver = FakeDriver::new(DbKind::Postgres);
        let profile = ConnectionProfile::new("pending-sessions", DbConfig::default_postgres());
        let profile_id = profile.id.to_string();
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let shared = test_state_with_driver("postgres", driver_handle, profile);
        let agent_a = shared.for_client("agent-a");
        let agent_b = shared.for_client("agent-b");

        let connection = McpConnectionFactory::new(agent_b.clone())
            .connect(&profile_id, None)
            .await
            .expect("B connects to the profile");
        agent_b
            .connection_cache
            .write()
            .await
            .insert(profile_id.clone(), connection);
        let retired = {
            let mut cache = agent_b.connection_cache.write().await;
            cache.drain_connection_variants_with_keys(&profile_id)
        };
        assert_eq!(retired.len(), 1, "B had one session to retire");
        agent_b
            .detached_processes
            .pending_session_shutdowns()
            .register(&retired);

        // The deadline path for A, which has no session of its own.
        cleanup_connection_without_hooks(&agent_a, &profile_id).await;

        let still_pending = agent_b
            .detached_processes
            .pending_session_shutdowns()
            .take_variants(&profile_id);
        assert_eq!(
            still_pending.len(),
            1,
            "B's pending session shutdowns stay B's while A cleans up the same profile"
        );
    }

    #[tokio::test]
    async fn detached_pre_connect_timeout_names_hook_and_prevents_connection() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut hook = process_hook(&trace, "pre_connect", false);
        hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        hook.ready_signal = Some("READY".to_string());
        hook.timeout_ms = Some(50);
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "500".to_string(),
        );
        let mut hooks = ConnectionHooks::default();
        hooks.pre_connect.push(hook);
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        let error = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .err()
            .expect("a missing readiness signal must fail PreConnect");

        assert!(error.contains("Pre-connect hook #1 failed"));
        assert!(error.contains("ready signal"));
        assert!(driver.invocations().is_empty());
        let events = std::fs::read_to_string(trace).expect("hook events");
        assert!(events.lines().any(|event| event == "pre_connect"));
        assert!(!events.lines().any(|event| event == "driver"));
        assert!(!events.lines().any(|event| event == "complete"));
        assert!(state.detached_processes.connection_ids().is_empty());
    }

    #[tokio::test]
    async fn detached_post_connect_process_is_stopped_when_a_later_hook_fails() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut detached_hook = process_hook(&trace, "post_connect", false);
        detached_hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        detached_hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "1200".to_string(),
        );
        // The child prints this after it recorded its pid.
        detached_hook.ready_signal = Some("HOOK_READY".to_string());
        detached_hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_READY_SIGNAL".to_string(),
            "HOOK_READY".to_string(),
        );
        let mut hooks = ConnectionHooks::default();
        hooks.post_connect.push(detached_hook);
        hooks
            .post_connect
            .push(process_hook(&trace, "post_connect", true));
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        let error = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .err()
            .expect("the later PostConnect hook must fail");
        assert!(error.contains("Post-connect hook #2 failed"));
        assert_eq!(driver.invocations().len(), 1);
        assert!(
            !recorded_hook_pids(&trace).is_empty(),
            "the detached child had started before the later hook failed"
        );
        wait_for_hook_processes_to_stop(&trace).await;

        let events = std::fs::read_to_string(trace).expect("hook events");
        assert!(!events.lines().any(|event| event == "complete"));
        assert!(state.detached_processes.connection_ids().is_empty());
    }

    #[tokio::test]
    async fn detached_pre_connect_process_stops_when_driver_connection_fails() {
        use std::net::TcpListener;

        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = RecordingDriver::new(
            FakeDriver::new(DbKind::Postgres).with_connect_error("expected connection failure"),
        )
        .with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("reserve endpoint port");
        let port = listener.local_addr().expect("endpoint address").port();
        let endpoint = std::thread::spawn(move || {
            listener.accept().expect("accept readiness probe");
        });

        let mut hook = process_hook(&trace, "pre_connect", false);
        hook.execution_mode = dbflux_core::HookExecutionMode::Detached;
        hook.ready_signal = Some("HOOK_READY".to_string());
        hook.timeout_ms = Some(5_000);
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_READY_SIGNAL".to_string(),
            "HOOK_READY".to_string(),
        );
        hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "1500".to_string(),
        );
        let mut hooks = ConnectionHooks::default();
        hooks.pre_connect.push(hook);
        let mut profile = ConnectionProfile::new("failing-connect", DbConfig::default_postgres());
        profile.hooks = Some(hooks);
        if let DbConfig::Postgres {
            host,
            port: config_port,
            ..
        } = &mut profile.config
        {
            *host = "127.0.0.1".to_string();
            *config_port = port;
        }
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        let error = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .err()
            .expect("driver connection failure should be returned");
        assert!(error.contains("expected connection failure"));

        endpoint.join().expect("endpoint listener thread");
        assert!(state.detached_processes.connection_ids().is_empty());
        wait_for_hook_processes_to_stop(&trace).await;
        let events = std::fs::read_to_string(trace).expect("hook events");
        assert!(events.lines().any(|event| event == "pre_connect"));
        assert!(events.lines().any(|event| event == "driver"));
        assert!(!events.lines().any(|event| event == "complete"));
    }

    #[tokio::test]
    async fn post_connect_hook_failure_does_not_cache_connection() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        hooks
            .post_connect
            .push(process_hook(&trace, "post_connect", true));
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        for expected_attempt in 1..=2 {
            let error = DbFluxServer::get_or_connect(state.clone(), &connection_id)
                .await
                .err()
                .expect("failed PostConnect hook must reject connection");
            assert!(error.to_ascii_lowercase().contains("post-connect"));
            assert!(
                state
                    .connection_cache
                    .read()
                    .await
                    .get(&connection_id)
                    .is_none()
            );
            assert_eq!(driver.invocations().len(), expected_attempt);
        }
    }

    #[tokio::test]
    async fn disconnect_runs_post_hook_and_removes_cache_after_pre_hook_failure() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        hooks
            .pre_disconnect
            .push(process_hook(&trace, "pre_disconnect", true));
        hooks
            .post_disconnect
            .push(process_hook(&trace, "post_disconnect", false));
        let profile = pipeline_profile_with_hooks(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);
        let connection = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .expect("connection should succeed");
        state
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);

        let error = DbFluxServer::disconnect_impl(state.clone(), &connection_id)
            .await
            .expect_err("PreDisconnect failure should be reported after teardown");

        assert!(error.contains("Pre-disconnect hook #1 failed"));
        assert!(
            state
                .connection_cache
                .read()
                .await
                .get(&connection_id)
                .is_none()
        );
        let events = std::fs::read_to_string(trace).expect("hook and driver events");
        assert_eq!(
            events.lines().collect::<Vec<_>>(),
            ["driver", "pre_disconnect", "post_disconnect"]
        );

        let runtime = state.runtime.read().await;
        let filter = dbflux_audit::query::AuditQueryFilter {
            category: Some("hook".to_string()),
            object_type: Some("connection_hook".to_string()),
            ..Default::default()
        };
        let audit_events = runtime
            .audit_service()
            .query_extended(&filter)
            .expect("disconnect hook audit events");
        assert_eq!(audit_events.len(), 2);
        assert!(audit_events.iter().any(|event| {
            event.action.as_deref() == Some("hook_execute_failed")
                && event.outcome.as_deref() == Some("failure")
        }));
        assert!(audit_events.iter().any(|event| {
            event.action.as_deref() == Some("hook_execute")
                && event.outcome.as_deref() == Some("success")
        }));
    }

    #[tokio::test]
    async fn disconnect_runs_hooks_for_each_database_variant() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = Arc::new(FakeDriver::new(DbKind::Postgres)) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        let mut pre_disconnect = process_hook(&trace, "pre_disconnect", false);
        pre_disconnect.env.insert(
            "DBFLUX_MCP_HOOK_TEST_RECORD_DATABASE".to_string(),
            "1".to_string(),
        );
        hooks.pre_disconnect.push(pre_disconnect);
        let mut post_disconnect = process_hook(&trace, "post_disconnect", false);
        post_disconnect.env.insert(
            "DBFLUX_MCP_HOOK_TEST_RECORD_DATABASE".to_string(),
            "1".to_string(),
        );
        hooks.post_disconnect.push(post_disconnect);
        let profile = pipeline_profile_with_hooks(hooks);
        let profile_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver, profile);

        for database in ["analytics", "reporting"] {
            let connection = McpConnectionFactory::new(state.clone())
                .connect(&profile_id, Some(database))
                .await
                .expect("database connection should succeed");
            state
                .connection_cache
                .write()
                .await
                .insert(format!("{profile_id}:{database}"), connection);
        }

        DbFluxServer::disconnect_impl(state.clone(), &profile_id)
            .await
            .expect("both database variants should disconnect");

        let events = std::fs::read_to_string(trace).expect("disconnect hook events");
        assert_eq!(
            events.lines().collect::<Vec<_>>(),
            [
                "pre_disconnect:analytics",
                "pre_disconnect:reporting",
                "post_disconnect:analytics",
                "post_disconnect:reporting"
            ]
        );
        assert!(
            state
                .connection_cache
                .read()
                .await
                .connection_ids()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn connection_setup_locks_are_scoped_per_profile() {
        let driver = Arc::new(FakeDriver::new(DbKind::Postgres)) as Arc<dyn DbDriver>;
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let state = test_state_with_driver("postgres", driver, profile);

        let first = profile_connection_setup_lock(&state, "profile-a").await;
        let same_profile = profile_connection_setup_lock(&state, "profile-a").await;
        let other_profile = profile_connection_setup_lock(&state, "profile-b").await;

        assert!(Arc::ptr_eq(&first, &same_profile));
        assert!(!Arc::ptr_eq(&first, &other_profile));
    }

    #[tokio::test]
    async fn server_shutdown_disconnects_every_cached_connection() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver =
            RecordingDriver::new(FakeDriver::new(DbKind::Postgres)).with_event_trace(trace.clone());
        let driver_handle = Arc::new(driver) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        hooks
            .pre_disconnect
            .push(process_hook(&trace, "pre_disconnect", false));
        hooks
            .post_disconnect
            .push(process_hook(&trace, "post_disconnect", false));
        let mut profile = ConnectionProfile::new("shutdown-hooked", DbConfig::default_postgres());
        profile.hooks = Some(hooks);
        let profile_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);
        let connection = McpConnectionFactory::new(state.clone())
            .connect(&profile_id, None)
            .await
            .expect("connection should succeed");
        state
            .connection_cache
            .write()
            .await
            .insert(profile_id.clone(), connection);

        DbFluxServer::disconnect_all(state.clone())
            .await
            .expect("shutdown should drain cached connections");

        assert!(
            state
                .connection_cache
                .read()
                .await
                .connection_ids()
                .is_empty()
        );
        let events = std::fs::read_to_string(trace).expect("shutdown hook events");
        assert_eq!(
            events.lines().collect::<Vec<_>>(),
            ["driver", "pre_disconnect", "post_disconnect"]
        );
    }

    #[tokio::test]
    async fn shutdown_deadline_cancels_blocking_hooks_and_terminates_detached_processes() {
        let temp_dir = tempfile::tempdir().expect("tempdir");
        let trace = temp_dir.path().join("hook-events.log");
        let driver = Arc::new(FakeDriver::new(DbKind::Postgres)) as Arc<dyn DbDriver>;
        let mut hooks = ConnectionHooks::default();
        let mut blocking_hook = process_hook(&trace, "pre_disconnect", false);
        blocking_hook.timeout_ms = None;
        blocking_hook.env.insert(
            "DBFLUX_MCP_HOOK_TEST_SLEEP_MS".to_string(),
            "60000".to_string(),
        );
        hooks.pre_disconnect.push(blocking_hook);
        let mut profile = ConnectionProfile::new("shutdown-deadline", DbConfig::default_postgres());
        profile.hooks = Some(hooks);
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver, profile.clone());
        let connection = McpConnectionFactory::new(state.clone())
            .connect(&connection_id, None)
            .await
            .expect("connection should succeed");
        state
            .connection_cache
            .write()
            .await
            .insert(connection_id.clone(), connection);

        let mut detached_hook = process_hook(&trace, "detached", false);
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
                &HookContext::from_profile(&profile),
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
        let shared = Arc::new(SharedDetachedProcess::new(handle));
        state
            .detached_processes
            .register(&connection_id, vec![Arc::clone(&shared)]);

        let startup_deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let started = std::fs::read_to_string(&trace)
                .map(|events| events.lines().any(|event| event == "detached"))
                .unwrap_or(false);
            if started {
                break;
            }
            assert!(
                Instant::now() < startup_deadline,
                "detached hook did not record its startup event"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let shutdown_timeout = Duration::from_secs(1);
        let started = Instant::now();
        let result =
            DbFluxServer::disconnect_all_with_timeout(state.clone(), shutdown_timeout).await;

        let error = result.expect_err("shutdown should report its deadline");
        assert!(error.contains("shutdown drain exceeded"));
        assert!(started.elapsed() < shutdown_timeout + Duration::from_millis(500));
        assert!(shared.terminated.load(Ordering::SeqCst));
        assert!(state.detached_processes.connection_ids().is_empty());
        assert!(
            state
                .connection_cache
                .read()
                .await
                .connection_ids()
                .is_empty()
        );
        let events = std::fs::read_to_string(trace).expect("hook events");
        assert!(events.lines().any(|event| event == "pre_disconnect"));
        assert!(!events.lines().any(|event| event == "complete"));
    }

    #[tokio::test]
    async fn server_handler_exposes_tools_from_all_sub_routers() {
        let driver = Arc::new(FakeDriver::new(DbKind::Postgres)) as Arc<dyn DbDriver>;
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let state = test_state_with_driver("postgres", driver, profile);

        let server = DbFluxServer::new(state);
        let tools = server.tool_router.list_all();

        assert!(!tools.is_empty(), "combined tool router must not be empty");
        for tool in tools {
            assert!(
                ServerHandler::get_tool(&server, &tool.name).is_some(),
                "tool '{}' must be exposed through the ServerHandler",
                tool.name
            );
        }
    }

    #[tokio::test]
    async fn mcp_connection_factory_uses_pipeline_resolved_values_and_database_override() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;

        let mut profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        profile.value_refs.insert(
            "host".to_string(),
            ValueRef::literal("pipeline.example.internal"),
        );
        profile.value_refs.insert(
            "password".to_string(),
            ValueRef::literal("pipeline-password"),
        );

        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        let connection = McpConnectionFactory::new(state)
            .connect(&connection_id, Some("analytics"))
            .await
            .expect("pipeline-backed connection should succeed");

        let invocations = driver.invocations();
        assert_eq!(invocations.len(), 1, "expected a single driver connection");

        let invocation = &invocations[0];
        match &invocation.profile.config {
            DbConfig::Postgres { host, database, .. } => {
                assert_eq!(host, "pipeline.example.internal");
                assert_eq!(database, "analytics");
            }
            other => panic!("expected postgres config, got {other:?}"),
        }

        assert_eq!(
            invocation.password.as_deref(),
            Some("pipeline-password"),
            "pipeline should pass resolved password as an override"
        );
        assert_eq!(
            connection.connection().active_database().as_deref(),
            Some("analytics")
        );
    }

    /// An auth provider whose session is gone and which cannot sign in here.
    struct SignedOutProvider;

    impl dbflux_core::auth::AuthProvider for SignedOutProvider {
        fn provider_id(&self) -> &'static str {
            "signed-out"
        }

        fn display_name(&self) -> &'static str {
            "Signed out"
        }

        async fn validate_session(
            &self,
            _profile: &dbflux_core::AuthProfile,
        ) -> Result<dbflux_core::AuthSessionState, dbflux_core::DbError> {
            Ok(dbflux_core::AuthSessionState::Expired)
        }

        async fn login(
            &self,
            profile: &dbflux_core::AuthProfile,
        ) -> Result<dbflux_core::AuthSession, dbflux_core::DbError> {
            Err(dbflux_core::DbError::LoginRequired {
                profile_name: profile.name.clone(),
            })
        }

        async fn resolve_credentials(
            &self,
            _profile: &dbflux_core::AuthProfile,
        ) -> Result<dbflux_core::auth::ResolvedCredentials, dbflux_core::DbError> {
            panic!("no credentials are resolved without a session")
        }
    }

    #[tokio::test]
    async fn an_agent_is_told_at_once_that_the_operator_has_to_log_in() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let auth = dbflux_core::AuthProfile::new("team-sso", "signed-out", Default::default());
        let mut profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        profile.auth_profile_id = Some(auth.id);
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", Arc::new(driver.clone()), profile);
        state.auth_profile_manager.write().await.items.push(auth);
        state.auth_provider_registry = Arc::new(HashMap::from([(
            "signed-out".to_string(),
            Arc::new(SignedOutProvider) as Arc<dyn dbflux_core::DynAuthProvider>,
        )]));

        let error = McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .err()
            .expect("the connect fails without a session");

        assert!(
            error.contains("Login required for auth profile 'team-sso'"),
            "{error}"
        );
        assert!(
            error.contains("operator of this machine has to sign in"),
            "{error}"
        );
        assert!(driver.invocations().is_empty());
    }

    /// A dialer that is never asked to dial: the driver under test only
    /// records that it was given one.
    struct NamedHop;

    impl dbflux_core::StreamDialer for NamedHop {
        fn dial(
            &self,
            _host: &str,
            _port: u16,
        ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
            Err(dbflux_core::DbError::NotSupported(
                "not dialled".to_string(),
            ))
        }

        fn route(&self) -> dbflux_core::TransportRoute {
            dbflux_core::TransportRoute {
                kind: dbflux_core::TransportKind::Proxy,
                via: "SOCKS5 proxy proxy.internal:1080".to_string(),
            }
        }
    }

    /// An egress transport that takes the proxy out of a profile and records
    /// who asked, or refuses.
    struct StubEgress {
        refusal: Option<dbflux_core::EgressFailure>,
        requesters: Mutex<Vec<String>>,
    }

    impl StubEgress {
        fn taking_the_proxy_out() -> Arc<Self> {
            Arc::new(Self {
                refusal: None,
                requesters: Mutex::new(Vec::new()),
            })
        }

        fn refusing(failure: dbflux_core::EgressFailure) -> Arc<Self> {
            Arc::new(Self {
                refusal: Some(failure),
                requesters: Mutex::new(Vec::new()),
            })
        }
    }

    impl dbflux_core::EgressTransport for StubEgress {
        #[expect(
            clippy::unwrap_in_result,
            reason = "test stub: mutex poisoning makes the fixture's recorded state \
                untrustworthy, so aborting the test is intentional"
        )]
        fn plan(
            &self,
            profile: &ConnectionProfile,
            requester: &str,
        ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
            self.requesters
                .lock()
                .expect("requesters")
                .push(requester.to_string());
            if let Some(failure) = &self.refusal {
                return Err(failure.clone());
            }
            let mut direct = profile.clone();
            direct.proxy_profile_id = None;
            direct.access_kind = None;
            Ok(dbflux_core::EgressPlan {
                profile: direct,
                dialer: Some(Arc::new(NamedHop)),
            })
        }
    }

    fn proxied_profile() -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("proxied-pg", DbConfig::default_postgres());
        let proxy_id = uuid::Uuid::new_v4();
        profile.proxy_profile_id = Some(proxy_id);
        profile.access_kind = Some(AccessKind::Proxy {
            proxy_profile_id: proxy_id,
        });
        profile
    }

    fn install_egress(state: &mut ServerState, transport: Arc<StubEgress>) {
        state.egress = dbflux_core::EgressMode::Daemon(Some(transport));
    }

    #[tokio::test]
    async fn a_daemon_egress_transport_gives_the_pipeline_path_a_stream_and_a_profile_without_the_hop()
     {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut profile = proxied_profile();
        profile.value_refs.insert(
            "password".to_string(),
            ValueRef::literal("pipeline-password"),
        );
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", driver_handle, profile);
        let transport = StubEgress::taking_the_proxy_out();
        install_egress(&mut state, transport.clone());
        let client_id = state.client_id.clone();

        McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .expect("the transported connection succeeds");

        let transported = driver.transported.lock().expect("transported");
        assert_eq!(transported.len(), 1, "connected over the provided stream");
        assert_eq!(transported[0].route, "SOCKS5 proxy proxy.internal:1080");
        assert_eq!(transported[0].profile.proxy_profile_id, None);
        assert_eq!(transported[0].profile.access_kind, None);
        assert_eq!(
            transported[0].password.as_deref(),
            Some("pipeline-password"),
            "the pipeline's resolved password still reaches the driver"
        );
        assert!(
            driver.invocations().is_empty(),
            "the driver opens no connection of its own"
        );
        assert_eq!(
            transport.requesters.lock().expect("requesters").as_slice(),
            [client_id],
            "the hop is audited for the client that asked"
        );
    }

    #[tokio::test]
    async fn a_daemon_egress_transport_also_serves_a_profile_without_a_pipeline() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut profile = ConnectionProfile::new("tunnelled-pg", DbConfig::default_postgres());
        profile.save_password = false;
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", driver_handle, profile);
        install_egress(&mut state, StubEgress::taking_the_proxy_out());

        McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .expect("the transported connection succeeds");

        assert_eq!(driver.transported.lock().expect("transported").len(), 1);
        assert!(driver.invocations().is_empty());
    }

    /// A relaxed hop behind a local port: the driver keeps its own sockets.
    struct ForwardedHop(Arc<()>);

    impl dbflux_core::StreamDialer for ForwardedHop {
        fn dial(
            &self,
            _host: &str,
            _port: u16,
        ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
            Err(dbflux_core::DbError::connection_failed("never dialled"))
        }

        fn route(&self) -> dbflux_core::TransportRoute {
            dbflux_core::TransportRoute {
                kind: dbflux_core::TransportKind::Proxy,
                via: format!("forwarded {}", Arc::strong_count(&self.0)),
            }
        }

        fn driver_uses_own_sockets(&self) -> bool {
            true
        }
    }

    struct ForwardingEgress(Arc<()>);

    impl dbflux_core::EgressTransport for ForwardingEgress {
        fn plan(
            &self,
            profile: &ConnectionProfile,
            _requester: &str,
        ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
            let mut direct = profile.clone();
            direct.proxy_profile_id = None;
            direct.access_kind = None;
            Ok(dbflux_core::EgressPlan {
                profile: direct,
                dialer: Some(Arc::new(ForwardedHop(Arc::clone(&self.0)))),
            })
        }
    }

    #[tokio::test]
    async fn a_forwarded_hop_leaves_the_driver_its_own_sockets_and_lives_with_the_connection() {
        for pipeline in [false, true] {
            let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
            let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
            let mut profile = proxied_profile();
            if pipeline {
                profile
                    .value_refs
                    .insert("password".to_string(), ValueRef::literal("secret"));
            } else {
                profile.proxy_profile_id = None;
                profile.access_kind = None;
                profile.save_password = false;
            }
            let connection_id = profile.id.to_string();
            let mut state = test_state_with_driver("postgres", driver_handle, profile);
            let held = Arc::new(());
            state.egress = dbflux_core::EgressMode::Daemon(Some(Arc::new(ForwardingEgress(
                Arc::clone(&held),
            ))));

            let connection = McpConnectionFactory::new(state)
                .connect(&connection_id, None)
                .await
                .expect("connected");

            assert!(driver.transported.lock().expect("transported").is_empty());
            let while_connected = Arc::strong_count(&held);
            drop(connection);
            assert_eq!(
                Arc::strong_count(&held),
                while_connected - 1,
                "the connection held the hop, pipeline: {pipeline}"
            );
        }
    }

    /// What a watched hop was told, and whether it ended on its own.
    #[derive(Default)]
    struct HopWatch {
        closed: std::sync::atomic::AtomicUsize,
        dead: std::sync::atomic::AtomicBool,
        planned: std::sync::atomic::AtomicUsize,
    }

    struct WatchedHop(Arc<HopWatch>);

    impl dbflux_core::StreamDialer for WatchedHop {
        fn dial(
            &self,
            _host: &str,
            _port: u16,
        ) -> Result<dbflux_core::ProvidedStream, dbflux_core::DbError> {
            Err(dbflux_core::DbError::connection_failed("never dialled"))
        }

        fn route(&self) -> dbflux_core::TransportRoute {
            dbflux_core::TransportRoute {
                kind: dbflux_core::TransportKind::SsmTunnel,
                via: "SSM tunnel".to_string(),
            }
        }

        fn failure(&self) -> Option<String> {
            self.0
                .dead
                .load(std::sync::atomic::Ordering::SeqCst)
                .then(|| "the SSM tunnel ended".to_string())
        }

        fn close(&self) {
            self.0
                .closed
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    struct WatchedEgress(Arc<HopWatch>);

    impl dbflux_core::EgressTransport for WatchedEgress {
        fn plan(
            &self,
            profile: &ConnectionProfile,
            _requester: &str,
        ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
            self.0
                .planned
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut direct = profile.clone();
            direct.access_kind = None;
            direct.proxy_profile_id = None;
            Ok(dbflux_core::EgressPlan {
                profile: direct,
                dialer: Some(Arc::new(WatchedHop(Arc::clone(&self.0)))),
            })
        }
    }

    fn watched(state: &mut ServerState) -> Arc<HopWatch> {
        let watch = Arc::new(HopWatch::default());
        state.egress =
            dbflux_core::EgressMode::Daemon(Some(Arc::new(WatchedEgress(Arc::clone(&watch)))));
        watch
    }

    #[tokio::test]
    async fn an_agent_without_a_session_is_refused_before_any_tunnel_starts() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let auth = dbflux_core::AuthProfile::new("team-sso", "signed-out", Default::default());
        let mut profile = ConnectionProfile::new("ssm-pg", DbConfig::default_postgres());
        profile.access_kind = Some(AccessKind::Managed {
            provider: "aws-ssm".to_string(),
            params: HashMap::from([("auth_profile_id".to_string(), auth.id.to_string())]),
        });
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", Arc::new(driver.clone()), profile);
        state.auth_profile_manager.write().await.items.push(auth);
        state.auth_provider_registry = Arc::new(HashMap::from([(
            "signed-out".to_string(),
            Arc::new(SignedOutProvider) as Arc<dyn dbflux_core::DynAuthProvider>,
        )]));
        let watch = watched(&mut state);

        let error = McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .err()
            .expect("the connect fails without a session");

        assert!(
            error.contains("Login required for auth profile 'team-sso'"),
            "{error}"
        );
        assert_eq!(watch.planned.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(driver.transported.lock().expect("transported").is_empty());
    }

    #[tokio::test]
    async fn a_connect_that_fails_behind_a_hop_ends_it() {
        let driver = RecordingDriver::new(
            FakeDriver::new(DbKind::Postgres).with_connect_error("the database said no"),
        );
        let profile = proxied_profile();
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", Arc::new(driver), profile);
        let watch = watched(&mut state);

        let result = McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await;

        assert!(result.is_err());
        assert_eq!(watch.closed.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_dead_hop_is_reported_once_and_the_next_call_reconnects() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let mut profile = proxied_profile();
        profile.save_password = false;
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", Arc::new(driver), profile);
        let watch = watched(&mut state);

        DbFluxServer::get_or_connect(state.clone(), &connection_id)
            .await
            .expect("connected");
        assert_eq!(watch.closed.load(std::sync::atomic::Ordering::SeqCst), 0);
        watch.dead.store(true, std::sync::atomic::Ordering::SeqCst);

        let error = DbFluxServer::get_or_connect(state.clone(), &connection_id)
            .await
            .err()
            .expect("the dead hop is reported");

        assert!(error.contains("the SSM tunnel ended"), "{error}");
        watch.dead.store(false, std::sync::atomic::Ordering::SeqCst);
        DbFluxServer::get_or_connect(state, &connection_id)
            .await
            .expect("reconnected");
        assert_eq!(watch.planned.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// The longest a test waits for a hop to start or to be cancelled.
    const HOP_TEST_LIMIT: Duration = Duration::from_secs(10);

    /// A hop whose opening waits until it is cancelled.
    struct SlowEgress {
        started: Arc<tokio::sync::Notify>,
        cancelled: std::sync::mpsc::Sender<()>,
    }

    impl dbflux_core::EgressTransport for SlowEgress {
        fn plan(
            &self,
            _profile: &ConnectionProfile,
            _requester: &str,
        ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
            panic!("an agent connect plans with a cancel token")
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test stub: a test that stopped listening must abort"
        )]
        fn plan_cancellable(
            &self,
            _profile: &ConnectionProfile,
            _requester: &str,
            cancel: &dbflux_core::CancelToken,
        ) -> Result<dbflux_core::EgressPlan, dbflux_core::EgressFailure> {
            self.started.notify_one();
            let deadline = Instant::now() + HOP_TEST_LIMIT;
            while !cancel.is_cancelled() && Instant::now() < deadline {
                std::thread::yield_now();
            }
            if cancel.is_cancelled() {
                self.cancelled.send(()).expect("the test listens");
            }
            Err(dbflux_core::EgressFailure::Failed("cancelled".to_string()))
        }
    }

    #[tokio::test]
    async fn an_abandoned_connect_cancels_the_hop_that_is_still_opening() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let profile = proxied_profile();
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", Arc::new(driver), profile);
        let started = Arc::new(tokio::sync::Notify::new());
        let (cancelled, seen) = std::sync::mpsc::channel();
        state.egress = dbflux_core::EgressMode::Daemon(Some(Arc::new(SlowEgress {
            started: Arc::clone(&started),
            cancelled,
        })));
        let connecting = tokio::spawn(async move {
            McpConnectionFactory::new(state)
                .connect(&connection_id, None)
                .await
                .map(drop)
        });
        tokio::time::timeout(HOP_TEST_LIMIT, started.notified())
            .await
            .expect("the hop never started opening with a cancel token");

        connecting.abort();

        tokio::task::spawn_blocking(move || seen.recv_timeout(HOP_TEST_LIMIT))
            .await
            .expect("join")
            .expect("the opening hop is cancelled");
    }

    #[tokio::test]
    async fn a_refused_hop_is_the_connect_error_and_the_driver_never_connects() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let profile = proxied_profile();
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", driver_handle, profile);
        install_egress(
            &mut state,
            StubEgress::refusing(dbflux_core::EgressFailure::Unverifiable(
                "the proxy cannot be verified".to_string(),
            )),
        );

        let error = McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .err()
            .expect("a refused hop refuses the connection");

        assert!(error.contains("the proxy cannot be verified"), "{error}");
        assert!(driver.transported.lock().expect("transported").is_empty());
        assert!(driver.invocations().is_empty());
    }

    #[tokio::test]
    async fn a_daemon_without_a_transport_refuses_a_profile_that_names_a_hop_and_the_driver_never_connects()
     {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let profile = proxied_profile();
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", driver_handle, profile);
        state.egress = dbflux_core::EgressMode::Daemon(None);

        let error = McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .err()
            .expect("a daemon that cannot plan the hop refuses the profile");

        assert!(error.contains("egress_unverifiable"), "{error}");
        assert!(
            driver.transported.lock().expect("transported").is_empty()
                && driver.invocations().is_empty(),
            "the driver was not left to open the hop itself"
        );
    }

    #[tokio::test]
    async fn a_daemon_without_a_transport_still_connects_a_profile_with_no_hop() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut profile = ConnectionProfile::new("plain-pg", DbConfig::default_postgres());
        profile.save_password = false;
        let connection_id = profile.id.to_string();
        let mut state = test_state_with_driver("postgres", driver_handle, profile);
        state.egress = dbflux_core::EgressMode::Daemon(None);

        McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .expect("a direct profile does not need a transport");
    }

    #[tokio::test]
    async fn without_an_egress_transport_the_profile_reaches_the_driver_unchanged() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;
        let mut profile = ConnectionProfile::new("plain-pg", DbConfig::default_postgres());
        profile.save_password = false;
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver("postgres", driver_handle, profile);

        McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .expect("a plain connection succeeds");

        assert!(
            driver.transported.lock().expect("transported").is_empty(),
            "the driver connected on its own, as it does outside a daemon"
        );
    }

    #[tokio::test]
    async fn mcp_connection_factory_falls_back_to_keyring_password_on_pipeline_path() {
        let driver = RecordingDriver::new(FakeDriver::new(DbKind::Postgres));
        let driver_handle = Arc::new(driver.clone()) as Arc<dyn DbDriver>;

        // A pipeline profile whose only ValueRef is the host: the pipeline resolves
        // no password, so the keyring value is the only credential available.
        let mut profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        profile.save_password = true;
        profile.value_refs.insert(
            "host".to_string(),
            ValueRef::literal("pipeline.example.internal"),
        );
        assert!(profile.uses_pipeline());

        let store = InMemorySecretStore::default();
        dbflux_core::SecretStore::set(
            &store,
            &profile.secret_ref(),
            &SecretString::from("keyring-password".to_string()),
        )
        .expect("in-memory secret store write should succeed");

        let connection_id = profile.id.to_string();
        let state =
            test_state_with_driver_and_store("postgres", driver_handle, profile, Box::new(store));

        McpConnectionFactory::new(state)
            .connect(&connection_id, None)
            .await
            .expect("pipeline-backed connection should succeed");

        let invocations = driver.invocations();
        assert_eq!(invocations.len(), 1, "expected a single driver connection");
        assert_eq!(
            invocations[0].password.as_deref(),
            Some("keyring-password"),
            "pipeline path must fall back to the keyring password when the \
             pipeline resolves none"
        );
    }

    fn relational_schema_with_databases(databases: &[(&str, bool)]) -> dbflux_core::SchemaSnapshot {
        dbflux_core::SchemaSnapshot::relational(dbflux_core::RelationalSchema {
            databases: databases
                .iter()
                .map(|(name, is_current)| dbflux_core::DatabaseInfo {
                    name: (*name).to_string(),
                    is_current: *is_current,
                })
                .collect(),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn connect_reports_the_active_database_and_the_database_names() {
        let driver =
            FakeDriver::new(DbKind::Postgres).with_schema(relational_schema_with_databases(&[
                ("postgres", false),
                ("analytics", true),
            ]));
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let response = DbFluxServer::connect_impl(state, &connection_id)
            .await
            .expect("connect should succeed");

        assert_eq!(response["success"], serde_json::json!(true));
        assert_eq!(
            response["message"],
            serde_json::json!(format!("Connected to {connection_id}"))
        );
        assert_eq!(
            response["current_database"],
            serde_json::json!("postgres"),
            "the connection's active database wins over the listing's is_current flag"
        );
        assert_eq!(
            response["databases"],
            serde_json::json!(["postgres", "analytics"])
        );
    }

    #[tokio::test]
    async fn connect_falls_back_to_the_listed_current_database() {
        let driver =
            FakeDriver::new(DbKind::MySQL).with_schema(relational_schema_with_databases(&[
                ("information_schema", false),
                ("app", true),
            ]));
        let profile = ConnectionProfile::new("test-mysql", DbConfig::default_mysql());
        assert_eq!(
            profile.config.database(),
            None,
            "the profile must name no database for the fallback to be exercised"
        );

        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let connection = DbFluxServer::get_or_connect(state.clone(), &connection_id)
            .await
            .expect("connect should succeed");
        assert_eq!(connection.active_database(), None);

        let response = DbFluxServer::connect_impl(state, &connection_id)
            .await
            .expect("connect should succeed");

        assert_eq!(response["current_database"], serde_json::json!("app"));
        assert_eq!(
            response["databases"],
            serde_json::json!(["information_schema", "app"])
        );
    }

    fn relational_schema_with_table_and_view() -> dbflux_core::SchemaSnapshot {
        let mut snapshot =
            dbflux_test_support::fixtures::relational_schema_with_table("app", "public", "users");

        if let dbflux_core::DataStructure::Relational(relational) = &mut snapshot.structure
            && let Some(schema) = relational.schemas.first_mut()
        {
            schema.views.push(dbflux_core::ViewInfo {
                name: "active_users".to_string(),
                schema: Some("public".to_string()),
            });
        }

        snapshot
    }

    #[tokio::test]
    async fn list_tables_returns_one_object_per_table_and_view_by_default() {
        let driver =
            FakeDriver::new(DbKind::Postgres).with_schema(relational_schema_with_table_and_view());
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let response = DbFluxServer::list_tables_impl(state, &connection_id, None, None, false)
            .await
            .expect("list_tables should succeed");

        assert_eq!(
            response,
            serde_json::json!({
                "tables": [
                    { "name": "users", "schema": "public", "kind": "Table" },
                    { "name": "active_users", "schema": "public", "kind": "View" },
                ]
            })
        );
    }

    #[tokio::test]
    async fn list_tables_names_only_returns_table_and_view_names() {
        let driver =
            FakeDriver::new(DbKind::Postgres).with_schema(relational_schema_with_table_and_view());
        let profile = ConnectionProfile::new("test-pg", DbConfig::default_postgres());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let response = DbFluxServer::list_tables_impl(state, &connection_id, None, None, true)
            .await
            .expect("list_tables should succeed");

        assert_eq!(
            response,
            serde_json::json!({ "tables": ["users", "active_users"] })
        );
    }

    fn key_value_schema_with_keyspaces() -> dbflux_core::SchemaSnapshot {
        let keyspace = |db_index, key_count| dbflux_core::KeySpaceInfo {
            db_index,
            key_count,
            memory_bytes: None,
            avg_ttl_seconds: None,
        };

        dbflux_core::SchemaSnapshot::key_value(dbflux_core::KeyValueSchema {
            keyspaces: vec![keyspace(0, Some(12)), keyspace(3, None)],
            current_keyspace: Some(0),
        })
    }

    #[tokio::test]
    async fn list_tables_returns_one_object_per_keyspace_by_default() {
        let driver = FakeDriver::new(DbKind::Redis).with_schema(key_value_schema_with_keyspaces());
        let profile = ConnectionProfile::new("test-redis", DbConfig::default_redis());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let response = DbFluxServer::list_tables_impl(state, &connection_id, None, None, false)
            .await
            .expect("list_tables should succeed");

        assert_eq!(
            response,
            serde_json::json!({
                "tables": [
                    { "db_index": 0, "key_count": 12, "kind": "Keyspace" },
                    { "db_index": 3, "key_count": null, "kind": "Keyspace" },
                ]
            })
        );
    }

    #[tokio::test]
    async fn list_tables_names_only_names_keyspaces_like_the_rest_of_the_app() {
        let driver = FakeDriver::new(DbKind::Redis).with_schema(key_value_schema_with_keyspaces());
        let profile = ConnectionProfile::new("test-redis", DbConfig::default_redis());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let response = DbFluxServer::list_tables_impl(state, &connection_id, None, None, true)
            .await
            .expect("list_tables should succeed");

        assert_eq!(response, serde_json::json!({ "tables": ["db0", "db3"] }));
    }

    #[tokio::test]
    async fn connect_omits_the_database_context_without_a_database_concept() {
        let driver = FakeDriver::new(DbKind::DynamoDB);
        let profile = ConnectionProfile::new("test-dynamodb", DbConfig::default_dynamodb());
        let connection_id = profile.id.to_string();
        let state = test_state_with_driver(&profile.driver_id(), Arc::new(driver), profile);

        let response = DbFluxServer::connect_impl(state, &connection_id)
            .await
            .expect("connect should succeed");

        let fields = response
            .as_object()
            .expect("connect should return a JSON object");

        assert_eq!(response["success"], serde_json::json!(true));
        assert!(!fields.contains_key("current_database"), "got {response}");
        assert!(!fields.contains_key("databases"), "got {response}");
    }
}
