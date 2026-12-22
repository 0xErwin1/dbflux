//! The driver over the Hrana client: how a profile reaches its server, and
//! what a connection makes of what the server answers.

mod egress;
mod remote;

use dbflux_core::{ConnectionProfile, DbConfig};

pub(super) fn profile(url: &str, egress_tls: Option<&str>) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "turso",
        DbConfig::Turso {
            url: url.to_string(),
        },
    );
    if let Some(value) = egress_tls {
        profile.connection_settings = Some(
            [(
                crate::STRICT_EGRESS_TLS_SETTING.to_string(),
                value.to_string(),
            )]
            .into(),
        );
    }
    profile
}
