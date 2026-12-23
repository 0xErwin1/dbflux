//! The text field of the proxy detail form.

use super::{ProxiesSection, ProxyFocus, ProxyFormField};
use crate::settings::layout;
use dbflux_components::controls::{Input, InputState};
use gpui::prelude::*;
use gpui::*;

impl ProxiesSection {
    /// Text field of the detail form, framed for the keyboard cursor.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn render_proxy_input(
        &self,
        input: &Entity<InputState>,
        field: ProxyFormField,
        label: String,
        width: Option<Rems>,
        mono: bool,
        suffix: Option<AnyElement>,
        cx: &mut Context<Self>,
    ) -> Div {
        let element_id = format!("proxy-{}", proxy_field_id(field));

        let mut control = Input::new(input)
            .id(SharedString::from(element_id))
            .aria_label(label)
            .secret(field == ProxyFormField::Password);

        if let Some(suffix) = suffix {
            control = control.suffix(suffix);
        }

        if field == ProxyFormField::CaCertificate {
            control = control.error(self.ca_certificate_problem.clone());
        }

        layout::field_frame(self.is_cursor_on(field), width, mono, control, cx).on_mouse_down(
            MouseButton::Left,
            cx.listener(move |this, _, window, cx| {
                this.switching_input = true;
                this.proxy_focus = ProxyFocus::Form;
                this.proxy_form_field = field;
                this.proxy_focus_current_field(window, cx);
                cx.notify();
            }),
        )
    }
}

/// Element-id suffix of a detail form field.
fn proxy_field_id(field: ProxyFormField) -> &'static str {
    match field {
        ProxyFormField::Name => "name",
        ProxyFormField::Host => "host",
        ProxyFormField::Port => "port",
        ProxyFormField::Username => "username",
        ProxyFormField::Password => "password",
        ProxyFormField::NoProxy => "no-proxy",
        ProxyFormField::CaCertificate => "ca-certificate",
        _ => "control",
    }
}
