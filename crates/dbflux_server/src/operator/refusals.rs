//! The operator socket's bounded refusal audit (C11): a peer that retries in
//! a loop writes a bounded number of rows per window, and the suppressed
//! rest is reported as one aggregated row when the window closes.

use dbflux_ipc::daemon_socket::DaemonListener;

use super::audit::{self, RefusalRecord};
use super::{OperatorServer, lock_or_recover};

impl OperatorServer {
    pub(super) async fn record_refusal(
        &self,
        peer_uid: u32,
        reason: &'static str,
        listener: &DaemonListener,
    ) {
        let decision =
            lock_or_recover(&self.refusals).decide(peer_uid, reason, std::time::Instant::now());
        let socket_path = listener.socket_path();
        match decision {
            RefusalRecord::Suppressed => {}
            RefusalRecord::Row => {
                self.write_peer_refusal(peer_uid, socket_path, reason).await;
            }
            RefusalRecord::RowAndSuppressed(closed) => {
                audit::write(
                    &self.state,
                    audit::suppressed_refusal_event(peer_uid, socket_path, reason, &closed),
                    "unable to record the suppressed operator refusals",
                )
                .await;
                self.write_peer_refusal(peer_uid, socket_path, reason).await;
            }
        }
    }

    async fn write_peer_refusal(
        &self,
        peer_uid: u32,
        socket_path: &std::path::Path,
        reason: &'static str,
    ) {
        audit::write(
            &self.state,
            audit::peer_refusal_event(
                peer_uid,
                socket_path,
                reason,
                format!(
                    "Refused an operator connection from uid {peer_uid} on {}",
                    socket_path.display()
                ),
            ),
            "unable to record the refused operator connection",
        )
        .await;
    }

    /// Writes the row for one frame that broke the protocol, within the
    /// uid's allowance for that rule. The row lands before the refusal is sent,
    /// so a peer that was told it broke the protocol has a row.
    pub(super) async fn record_violation(
        &self,
        identity: super::ConnectionIdentity,
        reason: &'static str,
        detail: &str,
    ) {
        let decision = lock_or_recover(&self.violations).decide(
            identity.uid,
            reason,
            std::time::Instant::now(),
        );
        const FAILURE: &str = "unable to record the operator protocol violation";
        match decision {
            RefusalRecord::Suppressed => return,
            RefusalRecord::Row => {}
            RefusalRecord::RowAndSuppressed(closed) => {
                audit::write(
                    &self.state,
                    audit::suppressed_violation_event(identity.uid, reason, &closed),
                    FAILURE,
                )
                .await;
            }
        }
        audit::write(
            &self.state,
            audit::protocol_violation_event(identity.uid, identity.connection_id, reason, detail),
            FAILURE,
        )
        .await;
    }

    /// Writes the suppressed refusal counts the allowance is still holding,
    /// for the flush the daemon runs when it stops.
    pub async fn flush_refusals(&self, socket_path: &std::path::Path) {
        let pending = lock_or_recover(&self.refusals).flush();
        for suppressed in pending {
            audit::write(
                &self.state,
                audit::suppressed_refusal_event(
                    suppressed.uid,
                    socket_path,
                    suppressed.reason,
                    &suppressed.closed,
                ),
                "unable to record the suppressed operator refusals",
            )
            .await;
        }
        let pending = lock_or_recover(&self.violations).flush();
        for suppressed in pending {
            audit::write(
                &self.state,
                audit::suppressed_violation_event(
                    suppressed.uid,
                    suppressed.reason,
                    &suppressed.closed,
                ),
                "unable to record the suppressed operator protocol violations",
            )
            .await;
        }
    }
}
