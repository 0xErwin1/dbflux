//! The tasks serving accepted connections.

use std::sync::Mutex as StdMutex;
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;

/// The tasks serving accepted connections (C3, C11).
///
/// A daemon's connections live until their peer leaves, so nothing ends them when
/// the daemon decides to stop: they are aborted here, before the client state they
/// may still be using is torn down. A task that already ended is forgotten when the
/// next one is remembered, so the registry stays the size of the live connections.
#[derive(Default)]
pub(super) struct ConnectionTasks {
    handles: StdMutex<Vec<JoinHandle<()>>>,
}

impl ConnectionTasks {
    /// Keeps a connection's task, dropping the handles of connections that ended.
    pub(super) fn remember(&self, handle: JoinHandle<()>) {
        let mut handles = match self.handles.lock() {
            Ok(handles) => handles,
            Err(poisoned) => poisoned.into_inner(),
        };
        handles.retain(|existing| !existing.is_finished());
        handles.push(handle);
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        let handles = match self.handles.lock() {
            Ok(handles) => handles,
            Err(poisoned) => poisoned.into_inner(),
        };
        handles.len()
    }

    /// Aborts every connection, then waits for each one, bounded.
    pub(super) async fn stop_all(&self, timeout: Duration) -> Vec<String> {
        let handles: Vec<JoinHandle<()>> = {
            let mut handles = match self.handles.lock() {
                Ok(handles) => handles,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::take(&mut *handles)
        };

        for handle in &handles {
            handle.abort();
        }

        let deadline = Instant::now() + timeout;
        let mut errors = Vec::new();
        for (index, handle) in handles.into_iter().enumerate() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, handle).await {
                Ok(Ok(())) => {}
                // Aborting is how a connection is stopped, so a task that ends as
                // cancelled is the expected outcome.
                Ok(Err(join_error)) if join_error.is_cancelled() => {}
                Ok(Err(join_error)) => errors.push(format!(
                    "connection {index} failed while it was being stopped: {join_error}"
                )),
                Err(_) => errors.push(format!(
                    "connection {index} did not stop within {}ms",
                    timeout.as_millis()
                )),
            }
        }
        errors
    }
}
