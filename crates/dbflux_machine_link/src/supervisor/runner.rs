//! The supervisor's loop.

use std::sync::{Arc, PoisonError};

use dbflux_ipc::daemon_socket::OperatorOp;
use tokio::sync::{broadcast, watch};

use super::{ClientSlot, LinkConfig, LinkDeps};
use crate::backoff::Backoff;
use crate::client::{ClientError, OperatorClient};
use crate::connector::{ExitReport, Failure, Transport, TransportProcess, classify_exit};
use crate::events::LinkEvent;
use crate::pin::{PinProblem, VerifiedPin};
use crate::record::MachineRecord;
use crate::state::{LinkState, UnreachableReason};
use crate::unlock::StoreView;

pub(super) struct Runner {
    pub(super) machine: MachineRecord,
    pub(super) deps: LinkDeps,
    pub(super) config: LinkConfig,
    pub(super) state: watch::Sender<LinkState>,
    pub(super) client: ClientSlot,
    pub(super) events: broadcast::Sender<LinkEvent>,
    pub(super) store: Arc<watch::Sender<Option<StoreView>>>,
    pub(super) shutdown: watch::Receiver<bool>,
}

/// How one attempt ended.
enum Outcome {
    /// Wait out the backoff and try again.
    Retry(UnreachableReason),
    /// The link must not retry; its final state is already published.
    Halt,
    Shutdown,
}

/// How a connected session ended.
enum SessionEnd {
    Closed(String),
    Shutdown,
}

pub(super) async fn run(mut runner: Runner) {
    let mut backoff = Backoff::new(runner.config.backoff);

    loop {
        runner.publish(LinkState::Connecting {
            attempt: backoff.failures().saturating_add(1),
        });

        match runner.attempt(&mut backoff).await {
            Outcome::Shutdown => break,
            Outcome::Halt => return,
            Outcome::Retry(reason) => {
                let delay = backoff.next_delay();
                runner.publish(LinkState::Unreachable {
                    reason,
                    attempt: backoff.failures(),
                    retry_in: delay,
                });
                if runner.sleep_or_shutdown(delay).await {
                    break;
                }
            }
        }
    }
    runner.publish(LinkState::Stopped);
}

impl Runner {
    fn publish(&self, state: LinkState) {
        self.state.send_replace(state);
    }

    fn set_client(&self, client: Option<Arc<OperatorClient>>) {
        *self.client.lock().unwrap_or_else(PoisonError::into_inner) = client;
    }

    /// Sleeps for `delay`; returns whether the link was shut down meanwhile.
    async fn sleep_or_shutdown(&mut self, delay: std::time::Duration) -> bool {
        tokio::select! {
            () = self.deps.clock.sleep(delay) => false,
            _ = self.shutdown.wait_for(|stop| *stop) => true,
        }
    }

    fn is_shut_down(&self) -> bool {
        *self.shutdown.borrow()
    }

    async fn attempt(&mut self, backoff: &mut Backoff) -> Outcome {
        if self.is_shut_down() {
            return Outcome::Shutdown;
        }
        // Held until the attempt ends: `ssh` reads this file, and dropping it
        // removes it.
        let pin = match self.verify_pin().await {
            Ok(pin) => pin,
            Err(problem) => {
                self.publish(LinkState::PinMismatch(problem));
                return Outcome::Halt;
            }
        };

        // Verification can take seconds; a shutdown that arrived meanwhile must
        // not start an SSH process that is then only dropped.
        if self.is_shut_down() {
            return Outcome::Shutdown;
        }

        let transport = match self.deps.connector.open(&self.machine, pin.path()).await {
            Ok(transport) => transport,
            Err(reason) => return Outcome::Retry(UnreachableReason::Spawn(reason)),
        };
        let Transport {
            reader,
            writer,
            process,
        } = transport;

        let connecting = OperatorClient::connect_subscribed(reader, writer, &self.config.client);
        let connected = tokio::select! {
            result = connecting => result,
            _ = self.shutdown.wait_for(|stop| *stop) => return Outcome::Shutdown,
        };
        let (client, hello, frames) = match connected {
            Ok(connected) => connected,
            Err(error) => return self.handshake_failed(error, process).await,
        };

        let client = Arc::new(client);
        self.set_client(Some(client.clone()));
        self.publish(LinkState::Connected {
            server_version: hello.server_version,
            capabilities: hello.capabilities,
            server_id: hello.server_id,
            egress_mode: hello.egress_mode,
        });

        let since = self.deps.clock.now();
        let pump = super::pump::spawn(
            client.clone(),
            frames,
            self.events.clone(),
            self.store.clone(),
        );
        let end = self.serve(&client).await;
        pump.abort();
        self.store.send_replace(None);
        self.set_client(None);
        drop(client);

        if self.deps.clock.now().saturating_duration_since(since) >= backoff.policy().healthy_after
        {
            backoff.reset();
        }
        match end {
            SessionEnd::Shutdown => Outcome::Shutdown,
            SessionEnd::Closed(reason) => {
                drop(process);
                Outcome::Retry(UnreachableReason::ConnectionLost(reason))
            }
        }
    }

    async fn verify_pin(&self) -> Result<VerifiedPin, PinProblem> {
        let pins = self.deps.pins.clone();
        let machine = self.machine.clone();
        // The keyring call can block for seconds.
        tokio::task::spawn_blocking(move || pins.verify(&machine))
            .await
            .map_err(|error| PinProblem::FileUnreadable(error.to_string()))?
    }

    /// A handshake that did not complete. When the stream ended, `ssh` is the
    /// one that knows why; otherwise the server answered something wrong.
    async fn handshake_failed(
        &self,
        error: ClientError,
        process: Box<dyn TransportProcess>,
    ) -> Outcome {
        if !matches!(error, ClientError::Io(_)) {
            drop(process);
            return Outcome::Retry(UnreachableReason::Handshake(error.to_string()));
        }

        let report: Option<ExitReport> = process.finish().await;
        match report.as_ref().map(classify_exit) {
            Some(Failure::Pin(problem)) => {
                self.publish(LinkState::PinMismatch(problem));
                Outcome::Halt
            }
            Some(Failure::Unreachable(reason)) => Outcome::Retry(reason),
            None => Outcome::Retry(UnreachableReason::Handshake(error.to_string())),
        }
    }

    /// Holds a connected session until it ends, probing it while it is quiet.
    async fn serve(&mut self, client: &OperatorClient) -> SessionEnd {
        loop {
            let quiet = async {
                match self.config.keepalive_interval {
                    Some(interval) => self.deps.clock.sleep(interval).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                reason = client.closed() => return SessionEnd::Closed(reason),
                _ = self.shutdown.wait_for(|stop| *stop) => return SessionEnd::Shutdown,
                () = quiet => {}
            }

            // One probe per busy stretch: dropping a timed-out probe would
            // leave an abandoned slot, and enough of those close the client
            // while a user request still has budget left.
            let mut probe = Box::pin(client.request(OperatorOp::ListPendingApprovals));
            loop {
                let timeout = tokio::time::sleep(self.config.keepalive_timeout);
                let lost = tokio::select! {
                    result = &mut probe => {
                        match result {
                            Ok(_) => break,
                            Err(error) => return SessionEnd::Closed(error.to_string()),
                        }
                    }
                    // The server answers one request at a time, so the probe may
                    // be queued behind a slow request that is still within its
                    // own timeout; that connection is busy, not lost. The probe
                    // counts itself among the waiting requests.
                    () = timeout => {
                        client.waiting_requests() <= 1
                    }
                    reason = client.closed() => return SessionEnd::Closed(reason),
                    _ = self.shutdown.wait_for(|stop| *stop) => return SessionEnd::Shutdown,
                };
                if lost {
                    // The reader takes a request out of the waiting count
                    // before it hands over the reply, so a reply that landed at
                    // the deadline can look like a lost one. Give it a moment
                    // to arrive before closing a session the server answered.
                    match tokio::time::timeout(REPLY_GRACE, &mut probe).await {
                        Ok(Ok(_)) => break,
                        Ok(Err(error)) => return SessionEnd::Closed(error.to_string()),
                        Err(_) => {
                            return SessionEnd::Closed("the server stopped answering".to_string());
                        }
                    }
                }
            }
        }
    }
}

/// How long a probe that just timed out may still be answered.
const REPLY_GRACE: std::time::Duration = std::time::Duration::from_millis(250);
