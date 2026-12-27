//! The one line that lists what travels with the connection.

use dbflux_machine_link::CopyPreview;

/// Files are left out: each has its own row under the line.
pub(super) fn travels_line(preview: &CopyPreview, auth_profile: Option<&str>) -> String {
    let mut parts = vec![dbflux_i18n::t!("machines.copy.travel.connection")];
    if preview.password {
        parts.push(dbflux_i18n::t!("machines.copy.travel.password"));
    }
    if preview.tunnel.is_some() {
        parts.push(dbflux_i18n::t!("machines.copy.travel.tunnel"));
    }
    if preview.ssm {
        parts.push(dbflux_i18n::t!("machines.copy.travel.ssm"));
    }
    if preview.proxy.is_some() {
        parts.push(dbflux_i18n::t!("machines.copy.travel.proxy"));
    }
    if let Some(name) = auth_profile {
        parts.push(dbflux_i18n::t!(
            "machines.copy.travel.auth_profile",
            name = name
        ));
    }
    parts.join(", ")
}
