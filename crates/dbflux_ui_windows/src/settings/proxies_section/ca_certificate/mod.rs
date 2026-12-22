//! The CA certificate row of the proxy form and the check of its file.

use super::{ProxiesSection, ProxyFocus, ProxyFormField};
use crate::settings::layout;
use crate::settings::section_trait::SectionFocusEvent;
use dbflux_app::proxy::{ProxyCaError, load_proxy_ca_certificates};
use dbflux_components::controls::{Button, InputEvent, InputState};
use dbflux_components::icons::AppIcon;
use dbflux_core::{LogErr, ProxyKind};
use gpui::prelude::*;
use gpui::*;

/// What the CA certificate row of the form holds.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(in crate::settings) enum CaCertificateRow {
    /// The protocol is not HTTPS.
    Hidden,
    Empty,
    Filled,
}

/// The CA path input and the subscription that checks what is typed into it.
pub(super) fn new_input(
    window: &mut Window,
    cx: &mut Context<ProxiesSection>,
) -> (Entity<InputState>, Subscription) {
    let input = cx.new(|cx| {
        InputState::new(window, cx).placeholder(dbflux_i18n::t!(
            "settings.proxies.placeholder_ca_certificate"
        ))
    });

    let events =
        cx.subscribe_in(
            &input,
            window,
            |this, _, event: &InputEvent, window, cx| match event {
                InputEvent::Change => this.ca_certificate_changed(window, cx),
                InputEvent::Blur if this.switching_input => this.switching_input = false,
                InputEvent::Blur => cx.emit(SectionFocusEvent::RequestFocusReturn),
                _ => {}
            },
        );

    (input, events)
}

impl ProxiesSection {
    pub(in crate::settings) fn set_ca_certificate_path(
        &mut self,
        path: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.input_proxy_ca_certificate
            .update(cx, |state, cx| state.set_value(path, window, cx));
        self.ca_certificate_changed(window, cx);
    }

    pub(in crate::settings) fn clear_ca_certificate(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.set_ca_certificate_path("", window, cx);
        self.proxy_focus = ProxyFocus::Form;
        self.proxy_form_field = ProxyFormField::BrowseCaCertificate;
    }

    pub(in crate::settings) fn browse_ca_certificate(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let title = dbflux_i18n::t!("settings.proxies.select_ca_certificate_title");
        let all_files = dbflux_i18n::t!("connection_manager.import.filter.all");
        let editing = self.editing_proxy_id;

        cx.spawn_in(window, async move |this, cx| {
            let Some(file) = rfd::AsyncFileDialog::new()
                .set_title(title)
                .add_filter("PEM", &["pem", "crt"])
                .add_filter(all_files, &["*"])
                .pick_file()
                .await
            else {
                return;
            };
            let path = file.path().display().to_string();

            this.update_in(cx, |this, window, cx| {
                // The dialog outlives a switch to another proxy.
                if this.editing_proxy_id == editing {
                    this.set_ca_certificate_path(&path, window, cx);
                }
            })
            .log_err();
        })
        .detach();
    }

    /// The path a save would keep: `None` unless the proxy is HTTPS.
    pub(in crate::settings) fn ca_certificate_to_save(&self, cx: &App) -> Option<String> {
        let value = self.input_proxy_ca_certificate.read(cx).value();
        let path = value.trim();

        (self.proxy_kind == ProxyKind::Https && !path.is_empty()).then(|| path.to_string())
    }

    pub(in crate::settings) fn ca_certificate_changed(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.save_after_ca_check = false;
        self.check_ca_certificate(window, cx);
    }

    /// Reads the CA file off the UI thread and records why it cannot be used.
    pub(in crate::settings) fn check_ca_certificate(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let path = self
            .input_proxy_ca_certificate
            .read(cx)
            .value()
            .trim()
            .to_string();
        self.ca_certificate_filled = !path.is_empty();
        cx.notify();

        if path.is_empty() {
            self.ca_certificate_problem = None;
            self.ca_certificate_check = None;
            return;
        }

        self.ca_certificate_check = Some(cx.spawn_in(window, async move |this, cx| {
            let checked = cx
                .background_executor()
                .spawn(async move { load_proxy_ca_certificates(&path).map(drop) })
                .await;

            this.update_in(cx, |this, window, cx| {
                this.ca_certificate_problem = checked.err().map(ca_certificate_message);
                let save = std::mem::take(&mut this.save_after_ca_check);
                if save && this.ca_certificate_problem.is_none() {
                    this.commit_proxy(window, cx);
                }
                cx.notify();
            })
            .log_err();
        }));
    }

    pub(in crate::settings) fn ca_certificate_row(&self) -> CaCertificateRow {
        match (self.proxy_kind, self.ca_certificate_filled) {
            (ProxyKind::Https, true) => CaCertificateRow::Filled,
            (ProxyKind::Https, false) => CaCertificateRow::Empty,
            _ => CaCertificateRow::Hidden,
        }
    }

    pub(in crate::settings) fn render_ca_certificate_row(&self, cx: &mut Context<Self>) -> Div {
        let label = dbflux_i18n::t!("settings.proxies.field.ca_certificate");
        let help = self
            .ca_certificate_problem
            .is_none()
            .then(|| dbflux_i18n::t!("settings.proxies.hint.ca_certificate").into());

        let browse = Button::new(
            "browse-proxy-ca-certificate",
            dbflux_i18n::t!("settings.proxies.action.browse_ca_certificate"),
        )
        .secondary()
        .icon(AppIcon::Folder)
        .icon_only()
        .focused(self.is_cursor_on(ProxyFormField::BrowseCaCertificate))
        .on_click(cx.listener(|this, _, window, cx| {
            this.browse_ca_certificate(window, cx);
        }));

        let clear = (self.ca_certificate_row() == CaCertificateRow::Filled).then(|| {
            Button::new(
                "clear-proxy-ca-certificate",
                dbflux_i18n::t!("settings.proxies.action.clear_ca_certificate"),
            )
            .secondary()
            .icon(AppIcon::CircleX)
            .icon_only()
            .focused(self.is_cursor_on(ProxyFormField::ClearCaCertificate))
            .on_click(cx.listener(|this, _, window, cx| {
                this.clear_ca_certificate(window, cx);
            }))
        });

        let controls = layout::inline_controls()
            .items_start()
            .child(self.render_proxy_input(
                &self.input_proxy_ca_certificate,
                ProxyFormField::CaCertificate,
                label.clone(),
                None,
                true,
                None,
                cx,
            ))
            .child(browse)
            .children(clear);

        layout::form_row(label, controls, help)
    }
}

fn ca_certificate_message(error: ProxyCaError) -> String {
    match error {
        ProxyCaError::NoCertificate => {
            dbflux_i18n::t!("settings.proxies.error.ca_no_certificate")
        }
        ProxyCaError::Unreadable(reason) => {
            dbflux_i18n::t!("settings.proxies.error.ca_unreadable", reason = reason)
        }
    }
}

#[cfg(test)]
mod tests;
