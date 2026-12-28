//! What the copy dialog says of the selected machine's egress mode, and the
//! preflight that stops a copy the machine would refuse (13).

use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon};
use dbflux_components::tokens::Heights;
use dbflux_core::DaemonEgressMode;
use dbflux_machine_link::TlsLine;
use gpui::prelude::*;
use gpui::{AnyElement, App};
use gpui_component::ActiveTheme;

use super::destination::Destination;
use super::{CopyConnectionDialog, Load};
use crate::machines::model::EgressKind;

/// The mode the dialog judges a machine by: a server that reports none is
/// older, and older servers are strict.
pub(super) fn machine_mode(destination: Option<&Destination>) -> DaemonEgressMode {
    destination
        .and_then(|destination| destination.egress_mode)
        .map_or(DaemonEgressMode::Strict, EgressKind::mode)
}

/// What the TLS row warns about; nothing when the mode verifies the server.
pub(super) fn tls_warning(tls: &TlsLine, mode: DaemonEgressMode) -> Option<String> {
    let ssl_mode = tls.mode.clone();
    (!tls.verified).then(|| match mode {
        DaemonEgressMode::Strict => {
            dbflux_i18n::t!("machines.copy.tls_unverified", mode = ssl_mode)
        }
        DaemonEgressMode::Relaxed => {
            dbflux_i18n::t!("machines.copy.tls_relaxed", mode = ssl_mode)
        }
    })
}

impl CopyConnectionDialog {
    /// Why `destination` would refuse this connection and what can be done, or
    /// `None` when it would take it or this build does not know the driver.
    pub(crate) fn egress_refusal(&self, destination: &Destination, cx: &App) -> Option<String> {
        let Load::Ready(loaded) = &self.load else {
            return None;
        };
        let profile = &loaded.source.profile;
        let driver = self.app_state.read(cx).driver_for_profile(profile)?;
        let mode = machine_mode(Some(destination));
        let reason = driver.daemon_egress_refusal(profile, mode)?;
        let reason = reason.trim_end_matches('.');
        let relaxed_would_take = mode == DaemonEgressMode::Strict
            && driver
                .daemon_egress_refusal(profile, DaemonEgressMode::Relaxed)
                .is_none();

        Some(if relaxed_would_take {
            dbflux_i18n::t!(
                "machines.copy.egress_refused_strict",
                machine = destination.name.clone(),
                reason = reason
            )
        } else {
            dbflux_i18n::t!(
                "machines.copy.egress_refused",
                machine = destination.name.clone(),
                reason = reason
            )
        })
    }

    pub(super) fn auth_profile_unsupported_box(
        &self,
        destination: &Destination,
        cx: &App,
    ) -> AnyElement {
        BannerBlock::new(
            BannerVariant::Danger,
            dbflux_i18n::t!(
                "machines.copy.auth_unsupported_title",
                machine = destination.name.clone()
            ),
        )
        .id("copy-machine-auth-profile-unsupported")
        .with_icon(
            Icon::new(AppIcon::CircleX)
                .size(Heights::ICON_SM)
                .color(cx.theme().danger),
        )
        .with_body(dbflux_i18n::t!("machines.copy.auth_unsupported_body"))
        .into_any_element()
    }

    pub(super) fn managed_access_unsupported_box(
        &self,
        destination: &Destination,
        cx: &App,
    ) -> AnyElement {
        BannerBlock::new(
            BannerVariant::Danger,
            dbflux_i18n::t!(
                "machines.copy.managed_unsupported_title",
                machine = destination.name.clone()
            ),
        )
        .id("copy-machine-managed-access-unsupported")
        .with_icon(
            Icon::new(AppIcon::CircleX)
                .size(Heights::ICON_SM)
                .color(cx.theme().danger),
        )
        .with_body(dbflux_i18n::t!("machines.copy.auth_unsupported_body"))
        .into_any_element()
    }

    pub(super) fn egress_refusal_box(
        &self,
        destination: &Destination,
        body: String,
        cx: &App,
    ) -> AnyElement {
        BannerBlock::new(
            BannerVariant::Danger,
            dbflux_i18n::t!(
                "machines.copy.egress_refused_title",
                machine = destination.name.clone()
            ),
        )
        .id("copy-machine-egress-refusal")
        .with_icon(
            Icon::new(AppIcon::CircleX)
                .size(Heights::ICON_SM)
                .color(cx.theme().danger),
        )
        .with_body(body)
        .into_any_element()
    }
}
