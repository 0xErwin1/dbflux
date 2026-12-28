//! Stopping the operator channel: the connection tasks, and the statements
//! they were still running (C3, C11).

use std::sync::Arc;
use std::time::Duration;

use super::sessions::OperatorSession;
use super::{OperatorServer, lock_or_recover};

impl OperatorServer {
    /// Stops every operator connection task, bounded.
    ///
    /// The driver's own cancel is sent first for every live statement —
    /// aborting a task wrapper cannot stop a blocking driver call — and what
    /// could not be stopped is named in the report, because a detached driver
    /// call outliving the teardown is a fact an operator must be able to see.
    pub async fn stop_connections(&self, timeout: Duration) -> Vec<String> {
        // First, so no `aws` process outlives the daemon and each login's
        // result is audited while the state is still there.
        let mut reports = self.sso_logins.stop_all(timeout).await;
        reports.extend(self.cancel_in_flight_statements(None).await);
        reports.extend(self.connections.stop_all(timeout).await);
        reports
    }

    /// Sends every live statement's driver cancel, best effort, and names the
    /// work that could not be reached. `connection` scopes the sweep to one
    /// protocol connection's sessions; `None` is the whole daemon.
    pub(super) async fn cancel_in_flight_statements(&self, connection: Option<u64>) -> Vec<String> {
        let sessions: Vec<(String, Arc<OperatorSession>)> = lock_or_recover(&self.sessions)
            .iter()
            .filter(|(_, session)| {
                connection.is_none_or(|owner| session.owner == owner) && session.in_flight() > 0
            })
            .map(|(id, session)| (id.clone(), Arc::clone(session)))
            .collect();

        let mut reports = Vec::new();
        for (session_id, session) in sessions {
            if let Some(report) = cancel_session_statements(&session_id, &session).await {
                reports.push(report);
            }
        }
        reports
    }
}

/// Asks one session's driver to cancel, and names what it could not reach.
async fn cancel_session_statements(session_id: &str, session: &OperatorSession) -> Option<String> {
    let statement_count = session.in_flight();
    match session.connection.try_lock() {
        Ok(slot) => match slot.as_ref() {
            Some(connection) => {
                let connection = Arc::clone(connection);
                match tokio::task::spawn_blocking(move || {
                    connection.cancel_active().map_err(Box::new)
                })
                .await
                {
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(format!(
                        "operator session {session_id}: the driver could not cancel its \
                         {statement_count} statement(s): {error}"
                    )),
                    Err(error) => Some(format!(
                        "operator session {session_id}: the cancel did not finish: {error}"
                    )),
                }
            }
            // A statement is between starting and connected: nothing is
            // dispatched yet, and aborting its task leaves the blocking call
            // detached.
            None => Some(format!(
                "operator session {session_id} still had {statement_count} statement(s) \
                 opening their connection; they were aborted and their driver calls detached"
            )),
        },
        // A statement holds the slot while it opens the connection.
        Err(_) => Some(format!(
            "operator session {session_id} still had {statement_count} statement(s) \
             connecting; they were aborted and their driver calls detached"
        )),
    }
}
