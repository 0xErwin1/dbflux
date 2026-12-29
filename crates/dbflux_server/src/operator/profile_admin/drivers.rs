//! `list_drivers`: the drivers this daemon serves in its egress mode.

use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig};
use dbflux_ipc::daemon_socket::ServedDriver;

use crate::operator::OperatorServer;

impl OperatorServer {
    /// The registered drivers that serve some connection, by id.
    pub(super) fn served_drivers(&self) -> Vec<ServedDriver> {
        let mut served: Vec<ServedDriver> = self
            .state
            .driver_registry
            .iter()
            .filter(|(id, driver)| {
                // Neither answer depends on the settings, only on the driver.
                let mut probe = ConnectionProfile::new("", DbConfig::default_postgres());
                probe.set_driver_id(id.as_str());
                match self.egress_mode {
                    DaemonEgressMode::Strict => {
                        crate::daemon::egress::check_available(&probe).is_ok()
                    }
                    DaemonEgressMode::Relaxed => driver
                        .daemon_egress_refusal(&probe, self.egress_mode)
                        .is_none(),
                }
            })
            .map(|(id, driver)| ServedDriver {
                id: id.clone(),
                metadata: driver.metadata().clone(),
            })
            .collect();
        served.sort_by(|left, right| left.id.cmp(&right.id));
        served
    }
}
