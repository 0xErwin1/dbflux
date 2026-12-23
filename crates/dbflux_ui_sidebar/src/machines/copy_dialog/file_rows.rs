//! Drawing of the key and certificate files: each row's choice, the path on
//! the machine, and the box for a file the machine refused.

use dbflux_components::controls::Input;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{
    BannerBlock, BannerVariant, Icon, SegmentedControl, SegmentedItem, Text,
};
use dbflux_components::tokens::{ChromeColors, Heights, ModalMetrics, Spacing, ui};
use dbflux_core::CarriedFileKind;
use dbflux_machine_link::{FileLine, FileProblem};
use gpui::prelude::*;
use gpui::{AnyElement, Context, KeyDownEvent, Role, SharedString, Window, div, px};
use gpui_component::ActiveTheme;

use super::CopyConnectionDialog;
use super::files::RowState;
use super::refusal_text::{file_in_sentence_key, file_title_key};
use super::view::lead_sentence;

const COPY_CHOICE: &str = "copy";
const MACHINE_CHOICE: &str = "machine";

impl CopyConnectionDialog {
    pub(super) fn file_row(
        &self,
        file: &FileLine,
        machine: &str,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let kind = file.kind;
        let row_id = format!("copy-machine-file-{}", kind.secret_name());
        let state = self.row_state(kind, cx);
        let theme = cx.theme();
        let (icon, color) = match state {
            RowState::Copied => (AppIcon::Check, theme.success),
            RowState::MachineFile | RowState::NoPath => {
                (AppIcon::Server, ChromeColors::tint(theme))
            }
            RowState::CannotCopy(_) => (AppIcon::CircleSlash, theme.danger),
            RowState::NotAbsolute | RowState::Refused => (AppIcon::CircleX, theme.danger),
        };
        let foreground = theme.foreground;
        let anchor = self
            .files
            .control(kind)
            .map(|control| control.anchor.clone());

        div()
            .id(SharedString::from(row_id.clone()))
            .anchor_scroll(anchor)
            .flex()
            .items_start()
            .gap(Spacing::SM)
            .child(
                div()
                    .flex_none()
                    .mt(px(7.0))
                    .child(Icon::new(icon).size(Heights::ICON_SM).color(color)),
            )
            .child(
                div()
                    .flex_none()
                    .mt(px(5.0))
                    .w(ui(168.0))
                    .child(Text::body(dbflux_i18n::t!(file_title_key(kind))).color(foreground)),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XS)
                    .children(self.file_choice(kind, window, cx))
                    .children(self.file_detail(file, &state, &row_id, machine, window, cx)),
            )
            .into_any_element()
    }

    fn file_choice(
        &self,
        kind: CarriedFileKind,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let focus = self.files.control(kind)?.choice_focus.clone();
        let group = format!("copy-machine-file-choice-{}", kind.secret_name());
        let on_machine = self.files.chosen.contains(&kind);
        let entity = cx.entity().downgrade();

        let control = SegmentedControl::new(
            vec![
                SegmentedItem::new(COPY_CHOICE, dbflux_i18n::t!("machines.copy.file.mode_copy")),
                SegmentedItem::new(
                    MACHINE_CHOICE,
                    dbflux_i18n::t!("machines.copy.file.mode_machine"),
                ),
            ],
            if on_machine {
                MACHINE_CHOICE
            } else {
                COPY_CHOICE
            },
            move |selected, _, cx| {
                let on_machine = selected.as_ref() == MACHINE_CHOICE;
                entity
                    .update(cx, |this, cx| this.choose_file(kind, on_machine, cx))
                    .ok();
            },
        )
        .group(group.clone())
        .aria_label(dbflux_i18n::t!(file_title_key(kind)))
        .focused(focus.is_focused(window))
        .disabled(self.sending);

        Some(
            div()
                .id(SharedString::from(group))
                .flex()
                .self_start()
                .track_focus(&focus.tab_index(0).tab_stop(true))
                .on_key_down(cx.listener(move |this, event: &KeyDownEvent, _, cx| {
                    let on_machine = match event.keystroke.key.as_str() {
                        "left" => false,
                        "right" => true,
                        _ => return,
                    };
                    this.choose_file(kind, on_machine, cx);
                    cx.stop_propagation();
                }))
                .child(control)
                .into_any_element(),
        )
    }

    fn file_detail(
        &self,
        file: &FileLine,
        state: &RowState,
        row_id: &str,
        machine: &str,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        match state {
            RowState::Copied => vec![mono_sentence(
                &dbflux_i18n::t!("machines.copy.file.copied"),
                &dbflux_i18n::t!("machines.copy.file_line", path = file.path.clone()),
                window,
                cx,
            )],
            RowState::CannotCopy(problem) => {
                let path = file.path.clone();
                let reason = match problem {
                    FileProblem::Unreadable { .. } => {
                        dbflux_i18n::t!("machines.copy.file.unreadable", path = path)
                    }
                    FileProblem::TooLarge { .. } => {
                        dbflux_i18n::t!("machines.copy.file.too_large", path = path)
                    }
                    FileProblem::NotPem => {
                        dbflux_i18n::t!("machines.copy.file.not_pem", path = path)
                    }
                };
                vec![
                    div()
                        .id(SharedString::from(format!("{row_id}-problem")))
                        .role(Role::Alert)
                        .child(mono_sentence(
                            &dbflux_i18n::t!("machines.copy.file.cannot_copy"),
                            &reason,
                            window,
                            cx,
                        ))
                        .into_any_element(),
                ]
            }
            _ => self.machine_file_detail(file.kind, state, row_id, machine, window, cx),
        }
    }

    fn machine_file_detail(
        &self,
        kind: CarriedFileKind,
        state: &RowState,
        row_id: &str,
        machine: &str,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let Some(control) = self.files.control(kind) else {
            return Vec::new();
        };
        let theme = cx.theme();
        let (danger, warning, muted) = (theme.danger, theme.warning, theme.muted_foreground);
        let label = dbflux_i18n::t!(
            "machines.copy.file.path_label",
            file = dbflux_i18n::t!(file_in_sentence_key(kind)),
            machine = machine
        );
        let input = div()
            .border_1()
            .border_color(match state {
                RowState::NotAbsolute | RowState::Refused => danger,
                _ => gpui::transparent_black(),
            })
            .font_family(dbflux_components::fonts::editor_family(cx))
            .child(
                Input::new(&control.path)
                    .id(SharedString::from(format!(
                        "copy-machine-file-path-{}",
                        kind.secret_name()
                    )))
                    .aria_label(label)
                    .small()
                    .w_full(),
            )
            .into_any_element();

        let problem = match state {
            RowState::NoPath => Some(("problem", dbflux_i18n::t!("machines.copy.file.no_path"))),
            RowState::NotAbsolute => Some((
                "problem",
                dbflux_i18n::t!("machines.copy.file.not_absolute", machine = machine),
            )),
            RowState::Refused => Some((
                "refused",
                dbflux_i18n::t!("machines.copy.file.refused", machine = machine),
            )),
            _ => None,
        };
        let status = match problem {
            Some((suffix, text)) => div()
                .id(SharedString::from(format!("{row_id}-{suffix}")))
                .role(Role::Alert)
                .text_size(ModalMetrics::FIELD_LABEL_FONT)
                .text_color(if *state == RowState::NoPath {
                    warning
                } else {
                    danger
                })
                .child(text)
                .into_any_element(),
            None => mono_sentence(
                &dbflux_i18n::t!("machines.copy.file.not_copied"),
                &dbflux_i18n::t!("machines.copy.file.reads_own", machine = machine),
                window,
                cx,
            ),
        };
        let rules = if kind.is_private_key() {
            "machines.copy.file.rules_key"
        } else {
            "machines.copy.file.rules_certificate"
        };
        let rules = div()
            .text_size(ModalMetrics::FIELD_LABEL_FONT)
            .text_color(muted)
            .child(dbflux_i18n::t!(rules))
            .into_any_element();

        vec![input, status, rules]
    }

    /// Why a connection with a proxy CA was not sent to an older server.
    pub(super) fn proxy_ca_unsupported_box(&self, machine: &str, cx: &gpui::App) -> AnyElement {
        let banner = BannerBlock::new(
            BannerVariant::Danger,
            dbflux_i18n::t!(
                "machines.copy.file.proxy_ca_unsupported_title",
                machine = machine
            ),
        )
        .id("copy-machine-proxy-ca-unsupported")
        .with_icon(
            Icon::new(AppIcon::CircleX)
                .size(Heights::ICON_SM)
                .color(cx.theme().danger),
        )
        .with_body(dbflux_i18n::t!(
            "machines.copy.file.proxy_ca_unsupported_body",
            machine = machine
        ));
        div()
            .id("copy-machine-proxy-ca-unsupported-box")
            .anchor_scroll(Some(self.files.box_anchor.clone()))
            .child(banner)
            .into_any_element()
    }

    /// The machine's refusal of a file, with its own words.
    pub(super) fn refused_file_box(
        &self,
        kind: Option<CarriedFileKind>,
        code: &str,
        message: &str,
        machine: &str,
        cx: &gpui::App,
    ) -> AnyElement {
        let title = match kind {
            Some(kind) => dbflux_i18n::t!(
                "machines.copy.file.refused_title",
                machine = machine,
                file = dbflux_i18n::t!(file_in_sentence_key(kind))
            ),
            None => dbflux_i18n::t!(
                "machines.copy.file.refused_title_unnamed",
                machine = machine
            ),
        };
        let banner = BannerBlock::new(BannerVariant::Danger, title)
            .id("copy-machine-file-refused")
            .with_icon(
                Icon::new(AppIcon::CircleX)
                    .size(Heights::ICON_SM)
                    .color(cx.theme().danger),
            )
            .with_body(dbflux_i18n::t!(
                "machines.copy.file.refused_body",
                machine = machine
            ))
            .with_pre(format!("{code}: {message}"));
        div()
            .id("copy-machine-file-refused-box")
            .anchor_scroll(Some(self.files.box_anchor.clone()))
            .child(banner)
            .into_any_element()
    }
}

/// A muted line in the editor's face, led by its strong first words.
fn mono_sentence(lead: &str, rest: &str, window: &Window, cx: &gpui::App) -> AnyElement {
    let family = dbflux_components::fonts::editor_family(cx);
    div()
        .text_size(ModalMetrics::FIELD_LABEL_FONT)
        .child(lead_sentence(lead, rest, Some(family), window, cx))
        .into_any_element()
}
