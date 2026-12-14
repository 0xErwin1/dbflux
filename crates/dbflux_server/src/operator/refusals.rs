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
    }
}
