//! Tearing down the clients a daemon served (C3, C11).
//!
//! A client's sessions outlive its connection on purpose: a reconnecting agent
//! returns to the sessions it opened. Nothing else ends them, so when the daemon
//! itself stops it has to end them itself, and it has to do that without letting
//! one client hold the process open.
//!
//! Three rules make that safe, and each of them is what the tests here pin:
//!
//! - Every client gets its own bound ([`CLIENT_TEARDOWN_TIMEOUT`]) inside the
//!   caller's overall bound, so a wedged client cannot eat the budget of the ones
//!   after it.
//! - A client that runs out of its bound — or that the overall bound never reaches
//!   — still gets the forced step: its hooks cancelled and its sessions dropped
//!   without running the hooks that would block. That step never waits on a
//!   session, so it runs for every client, even after the budget is spent.
//! - Each step runs in its own task, so a panic in one client's teardown is
//!   reported and the next client is still torn down.

use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

/// How long one client's teardown may take before the daemon forces it.
///
/// Long enough that a `disconnect` which is finishing gets to finish, short enough
/// that one unresponsive database connection cannot keep a service unit from
/// stopping.
pub(crate) const CLIENT_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// One teardown step, boxed so the sequencer can run it in its own task.
pub(crate) type Teardown = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// Tears down every client, one at a time, each within `per_client` and all of
/// them within `overall`.
///
/// Returns one message per client that did not end cleanly, each prefixed with
/// the client id, so the caller can log and audit them.
pub(crate) async fn tear_down_clients<Client, Normal, Forced>(
    clients: Vec<(String, Client)>,
    overall: Duration,
    per_client: Duration,
    normal: Normal,
    forced: Forced,
) -> Vec<String>
where
    Client: Clone + Send + 'static,
    Normal: Fn(Client) -> Teardown + Send + Sync + 'static,
    Forced: Fn(Client) -> Teardown + Send + Sync + 'static,
{
    let deadline = Instant::now() + overall;
    let mut errors = Vec::new();

    for (client_id, client) in clients {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let mut forced_needed = remaining.is_zero();

        if forced_needed {
            errors.push(format!(
                "{client_id}: the shutdown bound of {}ms expired before its teardown started",
                overall.as_millis()
            ));
        } else {
            let bound = per_client.min(remaining);
            match run_bounded(normal(client.clone()), bound).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => errors.push(format!("{client_id}: {error}")),
                Err(reason) => {
                    errors.push(format!("{client_id}: {reason}"));
                    forced_needed = true;
                }
            }
        }

        if !forced_needed {
            continue;
        }

        // The forced step only cancels hooks and drops sessions with no timeout, so
        // it cannot wait on a database that will not answer: it runs for every client
        // the bounded teardown did not finish, or never reached, even when the overall
        // budget is gone. Its own bound is the per-client one, as a guard against a
        // forced step that turns out to block anyway.
        if let Err(reason) = run_bounded(forced(client), per_client).await {
            errors.push(format!(
                "{client_id}: the forced teardown also failed: {reason}"
            ));
        }
    }

    errors
}

/// Runs one teardown step in its own task, bounded.
///
/// A step that panics comes back as an `Err` here instead of unwinding through the
/// caller, and a step that outlives its bound is aborted rather than left running
/// behind a shutdown that has already moved on.
async fn run_bounded(step: Teardown, bound: Duration) -> Result<Result<(), String>, String> {
    let mut task = tokio::spawn(step);
    match tokio::time::timeout(bound, &mut task).await {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(join_error)) => Err(format!(
            "its teardown did not finish cleanly ({join_error})"
        )),
        Err(_) => {
            task.abort();
            Err(format!(
                "its teardown did not finish within {}ms",
                bound.as_millis()
            ))
        }
    }
}

#[cfg(test)]
mod tests;
