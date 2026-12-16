//! Drawing of the link wizard, one function per step.

use dbflux_components::composites::{RailItem, render_wizard_stepper};
use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{Modal, ModalVariant, modal_field, modal_lead, modal_value_field};
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Spinner, Text};
use dbflux_components::tokens::{ModalMetrics, Spacing};
use gpui::prelude::*;
use gpui::{
    AnyElement, App, ClickEvent, ClipboardItem, Context, FontWeight, SharedString, Window, div, px,
};
use gpui_component::ActiveTheme;

use super::{LinkMachineDialog, Step};
use crate::machines::escape_hint;
use crate::machines::failure::{Failure, FailureIcon, FailureTone, FormField};

/// What the user compares against, printed on the server's console.
const FINGERPRINT_COMMAND: &str = "ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub";

const DIALOG_WIDTH: f32 = 600.0;

/// The glyph before a form field's value (02): what the field holds.
pub(super) fn field_icon(field: FormField) -> Option<AppIcon> {
    match field {
        FormField::Host => Some(AppIcon::Server),
        FormField::User => Some(AppIcon::Terminal),
        FormField::IdentityFile => Some(AppIcon::KeyRound),
        FormField::Socket => Some(AppIcon::Plug),
        FormField::Name | FormField::Port => None,
    }
}

/// Whether a field holds a path or an address, which reads in mono (02).
pub(super) fn field_is_mono(field: FormField) -> bool {
    matches!(field, FormField::Socket)
}

/// The dialog's title glyph: a link for the machine, a fingerprint for its key.
pub(super) fn title_icon(step: Step) -> AppIcon {
    match step {
        Step::Machine => AppIcon::Link,
        Step::Fetching | Step::HostKey | Step::ScanFailed => AppIcon::FingerprintPattern,
    }
}

/// The primary button's glyph: on towards the key, then confirm the pin.
pub(super) fn primary_icon(step: Step) -> AppIcon {
    match step {
        Step::HostKey => AppIcon::Check,
        Step::Machine | Step::Fetching | Step::ScanFailed => AppIcon::ArrowRight,
    }
}

/// The two steps of the wizard as the stepper draws them: the machine step is
/// done once its key is being fetched or shown.
pub(super) fn stepper_items(step: Step) -> [RailItem; 2] {
    let on_form = step == Step::Machine;
    [
        RailItem {
            label: dbflux_i18n::t!("machines.link.step_machine").into(),
            completed: !on_form,
            current: on_form,
        },
        RailItem {
            label: dbflux_i18n::t!("machines.link.step_host_key").into(),
            completed: false,
            current: !on_form,
        },
    ]
}

pub(super) fn banner_variant(tone: FailureTone) -> BannerVariant {
    match tone {
        FailureTone::Danger => BannerVariant::Danger,
        FailureTone::Warning => BannerVariant::Warning,
    }
}

pub(super) fn banner_icon(icon: FailureIcon) -> AppIcon {
    match icon {
        FailureIcon::Alert => AppIcon::TriangleAlert,
        FailureIcon::Rejected => AppIcon::CircleX,
        FailureIcon::Lock => AppIcon::Lock,
        FailureIcon::Key => AppIcon::KeyRound,
    }
}

/// A 12 px muted note under a form with its glyph in front (02).
fn hint_line(icon: AppIcon, text: impl Into<SharedString>, cx: &App) -> AnyElement {
    let muted = cx.theme().muted_foreground;

    div()
        .flex()
        .items_start()
        .gap(Spacing::SM)
        .text_size(ModalMetrics::FIELD_LABEL_FONT)
        .text_color(muted)
        .child(Icon::new(icon).small().color(muted))
        .child(div().flex_1().min_w_0().child(text.into()))
        .into_any_element()
}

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
        let muted = cx.theme().muted_foreground;
        let mut input = Input::new(state)
            .id(id)
            .aria_label(label.clone())
            .w_full()
            .error(self.error_of(field));
        if let Some(icon) = field_icon(field) {
            input = input.prefix(Icon::new(icon).small().color(muted));
        }
        if field == FormField::IdentityFile {
            input = input.suffix(Icon::new(AppIcon::ChevronDown).small().color(muted));
        }
        let control = div()
            .w_full()
            .when(field_is_mono(field), |control| {
                control.font_family(dbflux_components::fonts::editor_family(cx))
            })
            .child(input);
        modal_field(label, control, cx)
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
            .child(hint_line(
                AppIcon::Info,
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
            .child(hint_line(
                AppIcon::Lock,
                dbflux_i18n::t!("machines.link.bridge_note"),
                cx,
            ))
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
            .child(hint_line(
                AppIcon::Lock,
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
        let theme = cx.theme();
        let (muted, warning) = (theme.muted_foreground, theme.warning);
        let typed = div()
            .w_full()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .child(
                Input::new(&self.typed)
                    .id("link-machine-typed")
                    .aria_label(dbflux_i18n::t!("machines.host_key.typed_label"))
                    .w_full()
                    .prefix(Icon::new(AppIcon::FingerprintPattern).small().color(muted))
                    .error(self.typed_error.clone()),
            );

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
                .with_icon(
                    Icon::new(AppIcon::Shield)
                        .size(dbflux_components::tokens::Heights::ICON_SM)
                        .color(warning),
                )
                .with_body(dbflux_i18n::t!("machines.host_key.warning_body")),
            )
            .child(modal_field(
                dbflux_i18n::t!("machines.host_key.typed_label"),
                typed,
                cx,
            ))
            .child(hint_line(
                AppIcon::Lock,
                dbflux_i18n::t!("machines.host_key.note"),
                cx,
            ))
    }

    /// The failure as 07 draws it: a title and one body, the core's message
    /// as a sentence followed by what to do next.
    fn banner(failure: &Failure, cx: &App) -> AnyElement {
        let theme = cx.theme();
        let tone = match failure.tone {
            FailureTone::Danger => theme.danger,
            FailureTone::Warning => theme.warning,
        };
        let mut banner = BannerBlock::new(
            banner_variant(failure.tone),
            dbflux_i18n::t!(failure.title_key),
        )
        .with_icon(
            Icon::new(banner_icon(failure.icon))
                .size(dbflux_components::tokens::Heights::ICON_SM)
                .color(tone),
        );
        if let Some(body) = failure.body() {
            banner = banner.with_body(body);
        }
        banner.into_any_element()
    }

    fn stepper(&self, cx: &App) -> AnyElement {
        render_wizard_stepper(&stepper_items(self.step), cx).into_any_element()
    }

    fn footer(&self, cx: &mut Context<Self>) -> Div {
        let cancel = Button::new(
            "link-machine-cancel",
            dbflux_i18n::t!("machines.link.cancel"),
        )
        .when_some(escape_hint(cx), Button::kbd)
        .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.cancel(cx)));
        let read = |label: String, cx: &mut Context<Self>| {
            Button::new("link-machine-read-key", label)
                .primary()
                .icon(primary_icon(Step::Machine))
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
                        .icon(primary_icon(Step::HostKey))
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

        let danger = self
            .banner
            .as_ref()
            .is_some_and(|failure| failure.tone == FailureTone::Danger);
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
        let banner = self
            .banner
            .as_ref()
            .map(|failure| Self::banner(failure, cx));

        let body = div()
            .flex()
            .flex_col()
            .gap(ModalMetrics::BODY_GAP)
            .child(self.stepper(cx))
            .children(banner)
            .child(content);

        Modal::new(title)
            .id("link-machine-dialog")
            .body(body)
            .footer(self.footer(cx))
            .icon(title_icon(self.step))
            .variant(if danger {
                ModalVariant::Danger
            } else {
                ModalVariant::Default
            })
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
