//! The line under the SSL mode that says the server is not being verified.

use dbflux_core::access::AccessKind;
use dbflux_core::{ServerVerification, tls_notice};
use gpui::prelude::*;
use gpui::*;

use super::ConnectionManagerWindow;
use crate::settings::layout;

#[cfg(test)]
mod tests;

impl ConnectionManagerWindow {
    pub(super) fn render_tls_notice(&self, cx: &App) -> Option<AnyElement> {
        let text: SharedString = self.tls_notice_text(cx)?.into();

        Some(
            div()
                .id("cm-ssl-mode-notice")
                .role(Role::Label)
                .aria_label(text.clone())
                .child(layout::help_text(text))
                .into_any_element(),
        )
    }

    fn tls_notice_text(&self, cx: &App) -> Option<String> {
        if !self.form_names_the_server(cx) {
            return None;
        }

        let modes = self.form.selected_driver.as_ref()?.metadata().ssl_modes?;
        let host = self.form.driver_inputs.get("host")?.read(cx).value();
        let notice = tls_notice(modes, &self.form.selected_ssl_mode, &host)?;
        let mode = notice.verifying_mode;

        Some(match notice.selected {
            ServerVerification::Unencrypted => {
                dbflux_i18n::t!("connection_manager.tls_notice.unencrypted", mode = mode)
            }
            ServerVerification::Certificate => dbflux_i18n::t!(
                "connection_manager.tls_notice.host_name_not_verified",
                mode = mode
            ),
            _ => dbflux_i18n::t!("connection_manager.tls_notice.not_verified", mode = mode),
        })
    }

    /// Whether the host and SSL mode on screen are what the driver will use.
    /// A URI carries its own, a value source resolves the host at connect time,
    /// and a tunnel or proxy makes the driver dial a local forwarding port.
    fn form_names_the_server(&self, cx: &App) -> bool {
        let uses_uri = self
            .form
            .checkbox_states
            .get("use_uri")
            .copied()
            .unwrap_or(false);
        let direct = !self.access.ssh_enabled
            && self.access.selected_proxy_id.is_none()
            && !self.is_ssm_selected()
            && matches!(self.access.access_kind, None | Some(AccessKind::Direct));

        !uses_uri && direct && self.form.host_value_source_selector.read(cx).is_literal(cx)
    }
}
