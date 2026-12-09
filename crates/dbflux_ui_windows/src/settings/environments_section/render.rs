use super::{EnvironmentRow, EnvironmentsField, EnvironmentsSection, reference_key};
use crate::environment_labels::{environment_name, tone_label};
use crate::settings::layout;
use crate::tokens::{FormMetrics, SettingsMetrics};
use dbflux_components::controls::{Button, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{
    Badge, BadgeTone, Chamfer, EnvTag, Icon, Text, environment_tone_badge, focus_underline,
    status_diamond,
};
use dbflux_components::tokens::{ChamferCut, ChromeColors, Spacing, ui};
use dbflux_core::{EnvironmentDefinition, EnvironmentRef, EnvironmentTone};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

const TAG_COLUMN: Rems = ui(96.0);
const TONE_COLUMN: Rems = ui(150.0);
const RULE_COLUMN: Rems = ui(290.0);
const ACTION_COLUMN: Rems = ui(36.0);
const ROW_HEIGHT: Rems = ui(48.0);
const NAME_FIELD_WIDTH: Rems = ui(280.0);
const TONE_CHIP_HEIGHT: Rems = ui(28.0);
const TONE_CHIP_FONT: Rems = ui(12.5);
const TONE_CHIP_DIAMOND: Rems = ui(7.0);
const TONE_CHIP_WASH_ALPHA: f32 = 0.13;

impl EnvironmentsSection {
    pub(super) fn render_page(&mut self, cx: &mut Context<Self>) -> impl IntoElement {
        let body = div()
            .flex()
            .flex_col()
            .child(self.render_built_in_section(cx))
            .child(self.render_custom_section(cx))
            .child(self.render_add_section(cx));

        div()
            .key_context(dbflux_components::key_contexts::SETTINGS_SECTION)
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .overflow_hidden()
            .child(layout::single_form_section_shell(
                div()
                    .flex_shrink_0()
                    .pb(SettingsMetrics::PAGE_HEAD_PADDING_BOTTOM - Spacing::SM)
                    .border_b_1()
                    .border_color(cx.theme().border)
                    .child(dbflux_components::composites::page_header(
                        dbflux_i18n::t!("settings.environments.title"),
                        dbflux_i18n::t!("settings.environments.subtitle"),
                        cx,
                    )),
                body,
            ))
    }

    fn is_cursor_on(&self, field: EnvironmentsField) -> bool {
        self.content_focused && self.form_field == field && !self.editing_field
    }

    fn definition_of(&self, reference: EnvironmentRef, cx: &App) -> Option<EnvironmentDefinition> {
        self.app_state
            .read(cx)
            .environment_catalog()
            .definition(reference)
            .cloned()
    }

    fn column_header(cx: &App) -> Div {
        let caption = |text: String| {
            Text::body(text)
                .font_size(FormMetrics::HELP_FONT)
                .muted_foreground()
        };

        div()
            .flex()
            .items_center()
            .gap(Spacing::LG)
            .h(ui(28.0))
            .border_b_1()
            .border_color(cx.theme().border)
            .child(
                div()
                    .w(TAG_COLUMN)
                    .child(caption(dbflux_i18n::t!("settings.environments.column_tag"))),
            )
            .child(div().flex_1().min_w_0().child(caption(dbflux_i18n::t!(
                "settings.environments.column_name"
            ))))
            .child(div().w(TONE_COLUMN).child(caption(dbflux_i18n::t!(
                "settings.environments.column_tone"
            ))))
            .child(div().w(RULE_COLUMN).child(caption(dbflux_i18n::t!(
                "settings.environments.column_rule"
            ))))
            .child(div().w(ACTION_COLUMN))
    }

    fn tone_cell(tone: EnvironmentTone, cx: &App) -> Div {
        let color = environment_tone_badge(tone).text_color(cx.theme());

        div()
            .w(TONE_COLUMN)
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(status_diamond(color, TONE_CHIP_DIAMOND))
            .child(Text::body(tone_label(tone)).muted_foreground())
    }

    fn data_row(cx: &App) -> Div {
        div()
            .flex()
            .items_center()
            .gap(Spacing::LG)
            .h(ROW_HEIGHT)
            .border_b_1()
            .border_color(cx.theme().border.opacity(0.5))
    }

    fn render_built_in_section(&mut self, cx: &mut Context<Self>) -> Div {
        let rows: Vec<AnyElement> = self
            .built_in_rows()
            .filter_map(|(index, row)| {
                let definition = self.definition_of(row.reference, cx)?;
                Some(self.render_built_in_row(index, row, &definition, cx))
            })
            .collect();

        div()
            .flex()
            .flex_col()
            .child(dbflux_components::composites::section_header(
                dbflux_i18n::t!("settings.environments.built_in"),
                Some(AppIcon::Layers.into()),
                cx,
            ))
            .child(Self::column_header(cx))
            .children(rows)
    }

    fn render_built_in_row(
        &self,
        index: usize,
        row: &EnvironmentRow,
        definition: &EnvironmentDefinition,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let key = reference_key(row.reference);
        let locked = dbflux_i18n::t!("settings.environments.built_in_locked");

        Self::data_row(cx)
            .child(
                div()
                    .w(TAG_COLUMN)
                    .flex()
                    .items_center()
                    .child(EnvTag::for_definition(definition)),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(Text::body(environment_name(definition)))
                    .child(Badge::new(
                        dbflux_i18n::t!("settings.environments.built_in_badge"),
                        BadgeTone::Neutral,
                    )),
            )
            .child(Self::tone_cell(definition.tone, cx))
            .child(self.rule_cell(
                self.is_cursor_on(EnvironmentsField::BuiltInRule(index)),
                row,
                cx,
            ))
            .child(
                div()
                    .id(SharedString::from(format!("env-locked-{key}")))
                    .role(Role::Image)
                    .aria_label(locked)
                    .w(ACTION_COLUMN)
                    .flex()
                    .justify_center()
                    .child(
                        Icon::new(AppIcon::Lock)
                            .size(ui(14.0))
                            .color(cx.theme().muted_foreground),
                    ),
            )
            .into_any_element()
    }

    fn rule_cell(&self, cursor: bool, row: &EnvironmentRow, cx: &App) -> Div {
        div()
            .w(RULE_COLUMN)
            .child(layout::cursor_ring(cursor, row.rule_dropdown.clone(), cx))
    }

    fn render_custom_section(&mut self, cx: &mut Context<Self>) -> Div {
        let rows: Vec<AnyElement> = self
            .custom_rows()
            .filter_map(|(index, row)| {
                let definition = self.definition_of(row.reference, cx)?;
                Some(self.render_custom_row(index, row, &definition, cx))
            })
            .collect();
        let empty = rows.is_empty();

        div()
            .flex()
            .flex_col()
            .child(dbflux_components::composites::section_header(
                dbflux_i18n::t!("settings.environments.custom"),
                Some(AppIcon::Tag.into()),
                cx,
            ))
            .when(empty, |section| section.child(self.render_empty_custom(cx)))
            .when(!empty, |section| {
                section.child(Self::column_header(cx)).children(rows)
            })
    }

    fn render_empty_custom(&self, cx: &App) -> Div {
        let strong = ChromeColors::strong(cx.theme());

        div()
            .flex()
            .flex_col()
            .items_center()
            .justify_center()
            .gap(FormMetrics::INLINE_GAP)
            .py(Spacing::XL)
            .child(
                Icon::new(AppIcon::Tag)
                    .size(ui(24.0))
                    .color(cx.theme().muted_foreground),
            )
            .child(
                Text::body(dbflux_i18n::t!("settings.environments.empty_title"))
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(strong),
            )
            .child(div().max_w(ui(420.0)).child(
                Text::body(dbflux_i18n::t!("settings.environments.empty_body")).muted_foreground(),
            ))
    }

    fn render_custom_row(
        &self,
        index: usize,
        row: &EnvironmentRow,
        definition: &EnvironmentDefinition,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let Some(id) = row.custom_id() else {
            return div().into_any_element();
        };
        let key = reference_key(row.reference);

        let name_field = row.name_input.as_ref().map(|input| {
            layout::field_frame(
                self.is_cursor_on(EnvironmentsField::CustomName(index)),
                None,
                false,
                Input::new(input)
                    .id(SharedString::from(format!("env-name-{key}")))
                    .aria_label(dbflux_i18n::t!("settings.environments.name_aria")),
                cx,
            )
        });

        let tone_field = row.tone_dropdown.clone().map(|dropdown| {
            div().w(TONE_COLUMN).child(layout::cursor_ring(
                self.is_cursor_on(EnvironmentsField::CustomTone(index)),
                dropdown,
                cx,
            ))
        });

        let delete = layout::cursor_ring(
            self.is_cursor_on(EnvironmentsField::CustomDelete(index)),
            Button::new(SharedString::from(format!("env-delete-{key}")), "")
                .ghost()
                .icon(AppIcon::X)
                .icon_only()
                .aria_label(dbflux_i18n::t!("settings.environments.delete"))
                .tooltip(dbflux_i18n::t!("settings.environments.delete"))
                .on_click(cx.listener(move |this, _, window, cx| {
                    this.form_field = EnvironmentsField::CustomDelete(index);
                    this.delete_environment(id, window, cx);
                })),
            cx,
        );

        let notice = self
            .row_notice
            .as_ref()
            .filter(|notice| notice.id == id)
            .map(|notice| {
                let danger = cx.theme().danger;

                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .px(Spacing::MD)
                    .py(Spacing::SM)
                    .my(Spacing::XS)
                    .bg(danger.opacity(0.1))
                    .child(Icon::new(AppIcon::CircleAlert).size(ui(14.0)).color(danger))
                    .child(
                        Text::body(notice.headline.clone())
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(ChromeColors::strong(cx.theme())),
                    )
                    .when_some(notice.detail.clone(), |line, detail| {
                        line.child(Text::body(detail).muted_foreground())
                    })
            });

        div()
            .flex()
            .flex_col()
            .child(
                Self::data_row(cx)
                    .child(
                        div()
                            .w(TAG_COLUMN)
                            .flex()
                            .items_center()
                            .child(EnvTag::for_definition(definition)),
                    )
                    .child(div().flex_1().min_w_0().children(name_field))
                    .children(tone_field)
                    .child(self.rule_cell(
                        self.is_cursor_on(EnvironmentsField::CustomRule(index)),
                        row,
                        cx,
                    ))
                    .child(div().w(ACTION_COLUMN).flex().justify_center().child(delete)),
            )
            .children(notice)
            .into_any_element()
    }

    fn render_add_section(&mut self, cx: &mut Context<Self>) -> Div {
        let name_field = layout::field_frame(
            self.is_cursor_on(EnvironmentsField::NewName),
            Some(NAME_FIELD_WIDTH),
            false,
            Input::new(&self.new_name)
                .id("env-new-name")
                .aria_label(dbflux_i18n::t!("settings.environments.name_label")),
            cx,
        );
        let name_help = self.new_name_error.clone();
        let danger = cx.theme().danger;

        let name_control = div()
            .flex()
            .flex_col()
            .gap(FormMetrics::HELP_GAP)
            .child(name_field)
            .child(match name_help {
                Some(message) => Text::body(message)
                    .font_size(FormMetrics::HELP_FONT)
                    .text_color(danger),
                None => layout::help_text(dbflux_i18n::t!("settings.environments.name_help")),
            });

        let tone_control = div()
            .flex()
            .flex_col()
            .gap(FormMetrics::HELP_GAP)
            .child(
                layout::cursor_ring(
                    self.is_cursor_on(EnvironmentsField::NewTone),
                    div().flex().items_center().gap(Spacing::SM).children(
                        EnvironmentTone::ALL
                            .into_iter()
                            .map(|tone| self.render_tone_chip(tone, cx)),
                    ),
                    cx,
                )
                .self_start(),
            )
            .child(layout::help_text(dbflux_i18n::t!(
                "settings.environments.tone_help"
            )));

        let rule_control = div()
            .flex()
            .flex_col()
            .gap(FormMetrics::HELP_GAP)
            .child(div().w(RULE_COLUMN).child(layout::cursor_ring(
                self.is_cursor_on(EnvironmentsField::NewRule),
                self.new_rule_dropdown.clone(),
                cx,
            )))
            .child(layout::help_text(dbflux_i18n::t!(
                "settings.environments.rule_help"
            )));

        let add_button = layout::cursor_ring(
            self.is_cursor_on(EnvironmentsField::AddButton),
            Button::new(
                "env-add",
                dbflux_i18n::t!("settings.environments.add_button"),
            )
            .primary()
            .icon(AppIcon::Plus)
            .on_click(cx.listener(|this, _, window, cx| {
                this.add_environment(window, cx);
            })),
            cx,
        )
        .self_start();

        div()
            .flex()
            .flex_col()
            .child(dbflux_components::composites::section_header(
                dbflux_i18n::t!("settings.environments.add_title"),
                Some(AppIcon::Plus.into()),
                cx,
            ))
            .child(layout::form_row(
                dbflux_i18n::t!("settings.environments.name_label"),
                name_control,
                None,
            ))
            .child(layout::form_row(
                dbflux_i18n::t!("settings.environments.tone_label"),
                tone_control,
                None,
            ))
            .child(layout::form_row(
                dbflux_i18n::t!("settings.environments.rule_label"),
                rule_control,
                None,
            ))
            .child(div().flex().pt(Spacing::SM).child(add_button))
    }

    /// One tone of the add form, washed in its tone while selected.
    fn render_tone_chip(&self, tone: EnvironmentTone, cx: &mut Context<Self>) -> AnyElement {
        let theme = cx.theme();
        let selected = self.new_tone == tone;
        let color = environment_tone_badge(tone).text_color(theme);
        let label = tone_label(tone);

        let shape = if selected {
            Chamfer::new(ChamferCut::KEYCAP).fill(color.opacity(TONE_CHIP_WASH_ALPHA))
        } else {
            Chamfer::new(ChamferCut::KEYCAP)
                .fill(theme.secondary)
                .fill_hover(theme.border)
                .interactive(SharedString::from(format!(
                    "env-new-tone-{}-shape",
                    tone.as_str()
                )))
        };

        div()
            .id(SharedString::from(format!(
                "env-new-tone-{}",
                tone.as_str()
            )))
            .role(Role::RadioButton)
            .aria_label(label.clone())
            .relative()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .h(TONE_CHIP_HEIGHT)
            .px(Spacing::MD)
            .cursor_pointer()
            .text_size(TONE_CHIP_FONT)
            .font_weight(FontWeight::SEMIBOLD)
            .text_color(if selected {
                color
            } else {
                theme.muted_foreground
            })
            .child(shape)
            .child(status_diamond(color, TONE_CHIP_DIAMOND))
            .child(label)
            .when(
                selected && self.is_cursor_on(EnvironmentsField::NewTone),
                |chip| chip.child(focus_underline(ChromeColors::tint(theme))),
            )
            .on_click(cx.listener(move |this, _, _, cx| this.set_new_tone(tone, cx)))
            .into_any_element()
    }
}
