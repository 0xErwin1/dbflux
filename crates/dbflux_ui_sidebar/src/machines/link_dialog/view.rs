//! Drawing of the link wizard, one function per step.

use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{Modal, modal_field, modal_hint, modal_lead, modal_value_field};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Spinner, Text};
use dbflux_components::tokens::{FontSizes, ModalMetrics, Spacing};
use gpui::prelude::*;
use gpui::{
    AnyElement, ClickEvent, ClipboardItem, Context, FontWeight, SharedString, Window, div, px,
};

use super::{LinkMachineDialog, Step};
use crate::machines::failure::{Failure, FormField};

/// What the user compares against, printed on the server's console.
const FINGERPRINT_COMMAND: &str = "ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub";

const DIALOG_WIDTH: f32 = 600.0;

impl LinkMachineDialog {
    fn address(&self, cx: &Context<Self>) -> String {
        match &self.machine {
            Some(record) => format!("{}:{}", record.host(), record.port()),
            None => format!(
                "{}:{}",
                self.host.read(cx).value().trim(),
                self.port.read(cx).value().trim()
            ),
        }
    }

    fn host_name(&self, cx: &Context<Self>) -> String {
        match &self.machine {
            Some(record) => record.host().to_string(),
            None => self.host.read(cx).value().trim().to_string(),
        }
    }

    fn error_of(&self, field: FormField) -> Option<String> {
        self.field_errors.get(&field).cloned()
    }

    fn field(
        &self,
        field: FormField,
        id: &'static str,
        label: String,
        state: &gpui::Entity<dbflux_components::controls::InputState>,
        cx: &Context<Self>,
    ) -> Div {
        let input = Input::new(state)
            .id(id)
            .aria_label(label.clone())
            .w_full()
            .error(self.error_of(field));
        modal_field(label, input, cx)
    }

    fn machine_form(&self, cx: &mut Context<Self>) -> Div {
        let identity = self
            .field(
                FormField::IdentityFile,
                "link-machine-identity",
                dbflux_i18n::t!("machines.link.identity"),
                &self.identity,
                cx,
            )
            .child(modal_hint(
                dbflux_i18n::t!("machines.link.identity_hint"),
                cx,
            ));

        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(
                div()
                    .flex()
                    .gap(Spacing::SM)
                    .child(
                        self.field(
                            FormField::Name,
                            "link-machine-name",
                            dbflux_i18n::t!("machines.link.name"),
                            &self.name,
                            cx,
                        )
                        .flex_1(),
                    )
                    .child(
                        self.field(
                            FormField::Port,
                            "link-machine-port",
                            dbflux_i18n::t!("machines.link.port"),
                            &self.port,
                            cx,
                        )
                        .w(px(120.0)),
                    ),
            )
            .child(self.field(
                FormField::Host,
                "link-machine-host",
                dbflux_i18n::t!("machines.link.host"),
                &self.host,
                cx,
            ))
            .child(self.field(
                FormField::User,
                "link-machine-user",
                dbflux_i18n::t!("machines.link.user"),
                &self.user,
                cx,
            ))
            .child(identity)
            .child(self.field(
                FormField::Socket,
                "link-machine-socket",
                dbflux_i18n::t!("machines.link.socket"),
                &self.socket,
                cx,
            ))
            .child(modal_hint(dbflux_i18n::t!("machines.link.bridge_note"), cx))
    }

    fn fetching(&self, cx: &mut Context<Self>) -> Div {
        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(
                div()
                    .flex()
                    .items_start()
                    .gap(Spacing::SM)
                    .child(Spinner::live())
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap(Spacing::XS)
                            .child(
                                Text::body(dbflux_i18n::t!(
                                    "machines.host_key.fetching_title",
                                    address = self.address(cx)
                                ))
                                .font_weight(FontWeight::SEMIBOLD),
                            )
                            .child(
                                Text::body(dbflux_i18n::t!("machines.host_key.fetching_body"))
                                    .muted_foreground(),
                            ),
                    ),
            )
            .child(modal_hint(
                dbflux_i18n::t!("machines.host_key.fetching_note"),
                cx,
            ))
    }

    fn copy_button(id: &'static str, label: String, text: &'static str) -> impl IntoElement {
        Button::new(id, label)
            .ghost()
            .inline()
            .icon(AppIcon::Copy)
            .icon_only()
            .on_click(move |_: &ClickEvent, _, cx| {
                cx.write_to_clipboard(ClipboardItem::new_string(text.to_string()));
            })
    }

    fn host_key_step(&self, cx: &mut Context<Self>) -> Div {
        let copy = Self::copy_button(
            "link-machine-copy-command",
            dbflux_i18n::t!("machines.host_key.copy_command"),
            FINGERPRINT_COMMAND,
        )
        .into_any_element();
        let typed = Input::new(&self.typed)
            .id("link-machine-typed")
            .aria_label(dbflux_i18n::t!("machines.host_key.typed_label"))
            .w_full()
            .error(self.typed_error.clone());

        div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(modal_lead(dbflux_i18n::t!("machines.host_key.intro"), cx))
            .child(modal_field(
                dbflux_i18n::t!("machines.host_key.console_label"),
                modal_value_field(Some(FINGERPRINT_COMMAND.into()), "", Some(copy), cx),
                cx,
            ))
            .child(modal_field(
                dbflux_i18n::t!("machines.host_key.presented", address = self.address(cx)),
                modal_value_field(Some(self.presented.clone().into()), "", None, cx),
                cx,
            ))
            .child(
                BannerBlock::new(
                    BannerVariant::Warning,
                    dbflux_i18n::t!("machines.host_key.warning_title"),
                )
                .with_body(dbflux_i18n::t!("machines.host_key.warning_body")),
            )
            .child(modal_field(
                dbflux_i18n::t!("machines.host_key.typed_label"),
                typed,
                cx,
            ))
            .child(modal_hint(dbflux_i18n::t!("machines.host_key.note"), cx))
    }

    fn banner(failure: &Failure) -> AnyElement {
        let mut banner =
            BannerBlock::new(BannerVariant::Danger, dbflux_i18n::t!(failure.title_key))
                .with_pre(failure.detail.clone());
        if let Some(guidance) = failure.guidance_key {
            banner = banner.with_body(dbflux_i18n::t!(guidance));
        }
        banner.into_any_element()
    }

    fn stepper(&self) -> Div {
        let chip = |number: u8, label: String, active: bool| {
            let text = Text::body(format!("{number}  {label}"))
                .font_size(FontSizes::SM)
                .font_weight(if active {
                    FontWeight::SEMIBOLD
                } else {
                    FontWeight::NORMAL
                });
            div().child(if active {
                text
            } else {
                text.muted_foreground()
            })
        };
        let on_form = self.step == Step::Machine;
        div()
            .flex()
            .items_center()
            .gap(Spacing::LG)
            .child(chip(
                1,
                dbflux_i18n::t!("machines.link.step_machine"),
                on_form,
            ))
            .child(chip(
                2,
                dbflux_i18n::t!("machines.link.step_host_key"),
                !on_form,
            ))
    }

    fn footer(&self, cx: &mut Context<Self>) -> Div {
        let cancel = Button::new(
            "link-machine-cancel",
            dbflux_i18n::t!("machines.link.cancel"),
        )
        .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx)));
        let read = |label: String, cx: &mut Context<Self>| {
            Button::new("link-machine-read-key", label)
                .primary()
                .icon(AppIcon::KeyRound)
                .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.read_host_key(cx)))
        };
        let row = div().flex().items_center().gap(ModalMetrics::FOOTER_GAP);

        match self.step {
            Step::Machine => row
                .child(cancel)
                .child(read(dbflux_i18n::t!("machines.link.read_key"), cx)),
            Step::Fetching => row.child(cancel),
            Step::ScanFailed => row
                .child(cancel)
                .child(read(dbflux_i18n::t!("machines.link.read_key"), cx)),
            Step::HostKey => row
                .child(
                    Button::new(
                        "link-machine-back",
                        dbflux_i18n::t!("machines.host_key.back"),
                    )
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.back(cx))),
                )
                .child(
                    Button::new("link-machine-pin", dbflux_i18n::t!("machines.host_key.pin"))
                        .primary()
                        .icon(AppIcon::FingerprintPattern)
                        .disabled(self.busy || self.pending.is_none())
                        .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.confirm(cx))),
                ),
        }
    }
}

use gpui::Div;

impl Render for LinkMachineDialog {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.visible {
            return div().into_any_element();
        }
        self.focus.apply_pending(window, cx);

        let title: SharedString = match self.step {
            Step::Machine => dbflux_i18n::t!("machines.link.title").into(),
            _ => dbflux_i18n::t!("machines.host_key.title", host = self.host_name(cx)).into(),
        };
        let content = match self.step {
            Step::Machine => self.machine_form(cx),
            Step::Fetching => self.fetching(cx),
            Step::HostKey => self.host_key_step(cx),
            Step::ScanFailed => div(),
        };
        let banner = self.banner.as_ref().map(Self::banner);

        let body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(self.stepper())
            .children(banner)
            .child(content);

        Modal::new(title)
            .id("link-machine-dialog")
            .body(body)
            .footer(self.footer(cx))
            .icon(AppIcon::Server)
            .width(px(DIALOG_WIDTH))
            .focus_handle(self.focus.handle())
            .on_close({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.cancel(cx)).ok();
                }
            })
            .on_confirm({
                let entity = cx.entity().downgrade();
                move |_, cx| {
                    entity.update(cx, |this, cx| this.confirm(cx)).ok();
                }
            })
            .into_any_element()
    }
}
