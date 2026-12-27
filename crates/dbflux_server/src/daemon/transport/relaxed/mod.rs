//! The daemon's transport in relaxed egress mode.
//!
//! The hop is the strict one, with the same proxy row, pinned bastion key,
//! carried files and audit row. What changes is what the driver receives: a
//! driver that takes the hop's stream connects as its profile names, and one
//! that cannot gets a local forwarding port over that same hop, as on a
//! desktop. Any local user can connect to such a port.

#[cfg(test)]
pub(super) mod tests;

use std::io::{self, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use dbflux_core::daemon_egress::listener_target;
use dbflux_core::{
    CancelToken, ConnectionProfile, DaemonEgressMode, DbError, EgressFailure, EgressPlan,
    EgressTransport, ProvidedStream, StreamDialer, TransportKind, TransportRoute,
};
use dbflux_tunnel_core::{
    ForwardingConnection, Tunnel, TunnelConnector, adaptive_sleep, blocking_write_all,
};

use super::DaemonTransports;

const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// [`DaemonTransports`] under relaxed egress.
pub(crate) struct RelaxedTransports(DaemonTransports);

impl RelaxedTransports {
    pub(crate) fn new(strict: DaemonTransports) -> Self {
        Self(strict)
    }

    /// Hands the planned hop to the driver the way it can take it.
    fn hand_over(&self, mut plan: EgressPlan) -> Result<EgressPlan, EgressFailure> {
        let Some(hop) = plan.dialer.take() else {
            return Ok(plan);
        };
        let driver_id = plan.profile.driver_id();
        let driver = self.0.drivers.get(&driver_id).ok_or_else(|| {
            EgressFailure::Unverifiable(format!(
                "the driver '{driver_id}' is not available on this daemon"
            ))
        })?;

        let port = if driver.takes_provided_stream(&plan.profile) {
            plan.dialer = Some(Arc::new(RelaxedDialer(hop)));
            return Ok(plan);
        } else if hop.route().kind == TransportKind::Direct {
            // No hop to forward: the dialer only keeps the carried files.
            None
        } else {
            let (host, port) = listener_target(&plan.profile.config)
                .map(|(host, port)| (host.to_string(), port))
                .ok_or_else(|| unforwardable(&driver_id))?;
            let tunnel = Tunnel::start(Forward(Arc::clone(&hop)), host, port, "Relaxed hop")
                .map_err(|error| EgressFailure::Failed(error.to_string()))?;
            driver.redirect_to_tunnel(&mut plan.profile, tunnel.local_port());
            if !points_at(&plan.profile, tunnel.local_port()) {
                return Err(unforwardable(&driver_id));
            }
            Some(tunnel)
        };

        plan.dialer = Some(Arc::new(OwnSockets {
            _listener: port,
            hop,
        }));
        Ok(plan)
    }
}

impl EgressTransport for RelaxedTransports {
    fn plan(
        &self,
        profile: &ConnectionProfile,
        requester: &str,
    ) -> Result<EgressPlan, EgressFailure> {
        self.plan_cancellable(profile, requester, &CancelToken::new())
    }

    fn plan_cancellable(
        &self,
        profile: &ConnectionProfile,
        requester: &str,
        cancel: &CancelToken,
    ) -> Result<EgressPlan, EgressFailure> {
        let plan = self
            .0
            .plan_in(DaemonEgressMode::Relaxed, profile, requester, cancel)?;
        self.hand_over(plan)
    }
}

fn points_at(profile: &ConnectionProfile, port: u16) -> bool {
    profile.config.host_port() == Some(("127.0.0.1", port))
}

fn unforwardable(driver_id: &str) -> EgressFailure {
    EgressFailure::Unverifiable(format!(
        "the driver '{driver_id}' takes no provided stream, and this profile names no single \
         host and port a local forwarding port could stand in for; use host and port fields"
    ))
}

/// A hop whose driver verifies TLS only when the profile asks for it.
struct RelaxedDialer(Arc<dyn StreamDialer>);

impl StreamDialer for RelaxedDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.0.dial(host, port)
    }

    fn route(&self) -> TransportRoute {
        self.0.route()
    }

    fn requires_verified_tls(&self) -> bool {
        false
    }

    fn failure(&self) -> Option<String> {
        self.0.failure()
    }

    fn close(&self) {
        self.0.close();
    }
}

/// What a connection keeps alive when its driver opens its own sockets: the
/// forwarding port, when it has one, and the hop behind it.
struct OwnSockets {
    // Declared before `hop`, so the port closes before the hop does.
    _listener: Option<Tunnel>,
    hop: Arc<dyn StreamDialer>,
}

impl StreamDialer for OwnSockets {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.hop.dial(host, port)
    }

    fn route(&self) -> TransportRoute {
        self.hop.route()
    }

    fn requires_verified_tls(&self) -> bool {
        false
    }

    fn driver_uses_own_sockets(&self) -> bool {
        true
    }

    fn failure(&self) -> Option<String> {
        self.hop.failure()
    }

    fn close(&self) {
        self.hop.close();
    }
}

/// Forwards each client of a local port over a stream of the hop.
struct Forward(Arc<dyn StreamDialer>);

impl TunnelConnector for Forward {
    fn test_connection(&self, remote_host: &str, remote_port: u16) -> Result<(), DbError> {
        self.0.dial(remote_host, remote_port).map(drop)
    }

    fn run_tunnel_loop(
        self,
        listener: TcpListener,
        remote_host: String,
        remote_port: u16,
        shutdown: Arc<AtomicBool>,
    ) {
        let mut connections: Vec<ForwardingConnection<ProvidedStream>> = Vec::new();
        while !shutdown.load(Ordering::SeqCst) {
            let mut activity = false;
            match listener.accept() {
                Ok((client, _)) => match self.open(client, &remote_host, remote_port) {
                    Ok(connection) => {
                        connections.push(connection);
                        activity = true;
                    }
                    Err(error) => log::warn!("unable to forward a client over the hop: {error}"),
                },
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => {
                    log::error!("the forwarding port failed: {error}");
                    break;
                }
            }
            for connection in &mut connections {
                activity |= connection.poll(write_to_hop, blocking_write_all);
            }
            connections.retain(|connection| !connection.closed);
            adaptive_sleep(activity, !connections.is_empty());
        }
    }
}

impl Forward {
    fn open(
        &self,
        client: TcpStream,
        host: &str,
        port: u16,
    ) -> Result<ForwardingConnection<ProvidedStream>, String> {
        let remote = self.0.dial(host, port).map_err(|error| error.to_string())?;
        let connection = remote
            .set_write_timeout(Some(WRITE_TIMEOUT))
            .and_then(|()| remote.set_nonblocking(true))
            .and_then(|()| client.set_write_timeout(Some(WRITE_TIMEOUT)))
            .and_then(|()| ForwardingConnection::new(client, remote));
        connection.map_err(|error| format!("cannot set up the forwarded client: {error}"))
    }
}

fn write_to_hop(stream: &mut ProvidedStream, data: &[u8]) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    let written = stream.write_all(data);
    stream.set_nonblocking(true)?;
    written
}
