//! The constraint form of the inspector.

use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::controls::{Button, Checkbox, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::Icon;
use dbflux_components::tokens::{ChromeColors, FontSizes, SchemaInspectorMetrics, Spacing, ui};
use dbflux_schema_viz::designer::PendingMarker;
use dbflux_ui_base::keymap::shortcut_label;

use super::super::form::{ConstraintForm, FormField};
use super::super::gating::ColumnControl;
use super::super::keyboard::CHOOSER_KINDS;
use super::super::model::{ColumnRow, ConstraintClass, ConstraintRow, TableModel};
use super::super::state::{CellField, RowTarget};
use super::{EditInspector, key_hint, section_label};
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::edit::{marker_chip, marker_color, marker_label};
use crate::schema_viz::inspector::SchemaInspectorEvent;

impl EditInspector {
    pub(super) fn render_form(
        &mut self,
        model: &TableModel,
        form: &ConstraintForm,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let document = self.document.upgrade();
        let (tables, local_columns, ref_columns) = match &document {
            Some(document) => {
                let doc = document.read(cx);
                let tables = doc.form_tables();
                let local = doc.form_table_columns(&model.table);
                let referenced = form
                    .ref_table
                    .as_ref()
                    .map(|table| doc.form_table_columns(table))
                    .unwrap_or_default();
                (tables, local, referenced)
            }
            None => (Vec::new(), Vec::new(), Vec::new()),
        };
        let labels: Vec<String> = tables
            .iter()
            .map(|table| match &table.schema {
                Some(schema) => format!("{schema}.{}", table.name),
                None => table.name.clone(),
            })
            .collect();
        let selected_table = form
            .ref_table
            .as_ref()
            .and_then(|table| tables.iter().position(|candidate| candidate == table));
        self.sync_dropdowns(form, &labels, selected_table, cx);

        let focus = form.focus;
        let field = |id: &'static str, label: String, target: FormField, body: AnyElement| {
            div()
                .id(id)
                .flex()
                .flex_col()
                .gap(Spacing::XS)
                .p(Spacing::XS)
                .border_1()
                .border_color(if focus == target {
                    ChromeColors::tint(theme)
                } else {
                    gpui::transparent_black()
                })
                .child(
                    div()
                        .text_size(SchemaInspectorMetrics::LABEL_FONT)
                        .text_color(theme.muted_foreground)
                        .child(label),
                )
                .child(body)
        };

        let chips = |prefix: &'static str,
                     columns: &[(String, String, bool)],
                     picked: &[String],
                     field: FormField,
                     cx: &mut Context<Self>|
         -> AnyElement {
            div()
                .flex()
                .flex_wrap()
                .gap(Spacing::XS)
                .children(
                    columns
                        .iter()
                        .enumerate()
                        .map(|(index, (name, type_name, _))| {
                            let chosen = picked.iter().position(|candidate| candidate == name);
                            let name = name.clone();
                            let mut chip = Button::new(
                                format!("{prefix}-{index}"),
                                match chosen {
                                    Some(position) if picked.len() > 1 => {
                                        format!("{} · {name}", position + 1)
                                    }
                                    _ => name.clone(),
                                },
                            )
                            .tooltip(type_name.clone())
                            .tab_stop(false);
                            if chosen.is_some() {
                                chip = chip.primary();
                            }
                            chip.on_click(cx.listener(move |this, _, _, cx| {
                                let name = name.clone();
                                this.update_document(cx, |document, cx| {
                                    document.form_focus_field(field, cx);
                                    match field {
                                        FormField::Columns => {
                                            document.form_toggle_column(&name, cx)
                                        }
                                        _ => document.form_toggle_ref_column(&name, cx),
                                    }
                                });
                            }))
                        }),
                )
                .into_any_element()
        };

        let name_body = match &self.name_input {
            Some(input) => Input::new(input).small().w_full().into_any_element(),
            None => div().into_any_element(),
        };
        let mut fields: Vec<Stateful<Div>> = vec![field(
            "schema-inspector-form-name",
            dbflux_i18n::t!("document.schema_viz.edit.inspector.form.name"),
            FormField::Name,
            name_body,
        )];

        if matches!(
            form.class,
            ConstraintClass::ForeignKey | ConstraintClass::Unique
        ) {
            fields.push(field(
                "schema-inspector-form-columns",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.columns"),
                FormField::Columns,
                chips(
                    "schema-inspector-form-column",
                    &local_columns,
                    &form.columns,
                    FormField::Columns,
                    cx,
                ),
            ));
        }
        if form.class == ConstraintClass::ForeignKey {
            fields.push(field(
                "schema-inspector-form-table-field",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.ref_table"),
                FormField::RefTable,
                self.ref_table.clone().into_any_element(),
            ));
            fields.push(field(
                "schema-inspector-form-ref-columns",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.ref_columns"),
                FormField::RefColumns,
                chips(
                    "schema-inspector-form-ref-column",
                    &ref_columns,
                    &form.ref_columns,
                    FormField::RefColumns,
                    cx,
                ),
            ));
            fields.push(field(
                "schema-inspector-form-on-delete-field",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.on_delete"),
                FormField::OnDelete,
                self.on_delete.clone().into_any_element(),
            ));
            fields.push(field(
                "schema-inspector-form-on-update-field",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.on_update"),
                FormField::OnUpdate,
                self.on_update.clone().into_any_element(),
            ));
        }
        if form.class == ConstraintClass::Check
            && let Some(input) = &self.expression_input
        {
            fields.push(field(
                "schema-inspector-form-expression",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.expression"),
                FormField::Expression,
                Input::new(input).small().w_full().into_any_element(),
            ));
        }

        let verdict = form.verdict.clone().map(|verdict| {
            let (icon, color) = if verdict.accepted {
                (AppIcon::CircleCheck, theme.success)
            } else {
                (AppIcon::CircleAlert, theme.danger)
            };
            div()
                .id("schema-inspector-form-verdict")
                .flex()
                .items_center()
                .gap(Spacing::XS)
                .p(Spacing::XS)
                .bg(color.opacity(0.08))
                .text_size(FontSizes::XS)
                .text_color(color)
                .child(
                    Icon::new(icon)
                        .size(SchemaInspectorMetrics::ICON)
                        .color(color),
                )
                .child(verdict.message)
        });

        let title = match form.class {
            ConstraintClass::ForeignKey => {
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.title_foreign_key")
            }
            ConstraintClass::Unique => {
                dbflux_i18n::t!("document.schema_viz.edit.inspector.form.title_unique")
            }
            _ => dbflux_i18n::t!("document.schema_viz.edit.inspector.form.title_check"),
        };

        let stage_label = if form.existing.is_some() {
            dbflux_i18n::t!("document.schema_viz.edit.inspector.form.stage_change")
        } else {
            dbflux_i18n::t!("document.schema_viz.edit.inspector.form.stage_add")
        };
        let mut stage = Button::new("schema-inspector-form-stage", stage_label)
            .primary()
            .icon(AppIcon::Check)
            .tab_stop(false);
        if form.accepted() {
            stage = stage.on_click(cx.listener(|this, _, _, cx| {
                this.update_document(cx, |document, cx| document.stage_form(cx));
            }));
        } else {
            stage = stage.disabled(true);
        }
        let drop_existing = form.existing.is_some().then(|| {
            Button::new(
                "schema-inspector-form-drop",
                dbflux_i18n::t!("document.schema_viz.edit.inspector.drop"),
            )
            .danger()
            .icon(AppIcon::Delete)
            .tab_stop(false)
            .on_click(cx.listener(|this, _, _, cx| {
                this.update_document(cx, |document, cx| document.drop_form_constraint(cx));
            }))
        });
        let mut cancel = Button::new(
            "schema-inspector-form-cancel",
            dbflux_i18n::t!("document.schema_viz.edit.discard.cancel"),
        )
        .tab_stop(false);
        if let Some(hint) = shortcut_label(ContextId::SchemaInspector, Command::Cancel) {
            cancel = cancel.kbd(hint);
        }
        let cancel = cancel.on_click(cx.listener(|this, _, _, cx| {
            this.update_document(cx, |document, cx| document.cancel_form(cx));
        }));

        div()
            .id("schema-inspector-form")
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .gap(Spacing::SM)
            .px(SchemaInspectorMetrics::PADDING_X)
            .py(SchemaInspectorMetrics::PADDING_Y)
            .overflow_y_scroll()
            .child(
                div()
                    .font_weight(FontWeight::BOLD)
                    .text_color(ChromeColors::strong(theme))
                    .child(title),
            )
            .children(fields)
            .child(
                div()
                    .font_family(dbflux_components::fonts::editor_family(cx))
                    .text_size(SchemaInspectorMetrics::ROW_FONT)
                    .text_color(theme.muted_foreground)
                    .child(form.preview()),
            )
            .children(verdict)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .children(drop_existing)
                    .child(div().flex_1())
                    .child(cancel)
                    .child(stage),
            )
    }
}
