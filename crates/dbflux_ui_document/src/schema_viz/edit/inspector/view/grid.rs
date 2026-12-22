//! The header, the columns grid and the constraints list of the inspector.

use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::controls::{Button, Checkbox, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon, Kbd};
use dbflux_components::tokens::{ChromeColors, FontSizes, SchemaInspectorMetrics, Spacing, ui};
use dbflux_schema_viz::designer::PendingMarker;
use dbflux_ui_base::keymap::{effective_keymap, key_sequence_display_parts, shortcut_label};

use super::super::form::{ConstraintForm, FormField};
use super::super::gating::ColumnControl;
use super::super::keyboard::CHOOSER_KINDS;
use super::super::model::{ColumnRow, ConstraintClass, ConstraintRow, TableModel};
use super::super::state::{CellField, RowTarget};
use super::{EditInspector, key_hint, section_label};
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::edit::{
    leading_marker, marker_chip, marker_color, marker_label, marker_wash,
};
use crate::schema_viz::inspector::SchemaInspectorEvent;

/// The fixed columns of the columns grid, as the inspector pane (460 px) can
/// hold them; the name takes what is left and ellipsizes only below its
/// minimum, with the whole name in the tooltip. The type column holds
/// `DOUBLE PRECISION` whole; a longer type ellipsizes with its tooltip.
const COLUMN_TYPE_WIDTH: Rems = ui(124.0);
const COLUMN_NULL_WIDTH: Rems = ui(28.0);
const COLUMN_DEFAULT_WIDTH: Rems = ui(60.0);
const COLUMN_KEY_WIDTH: Rems = ui(30.0);
const COLUMN_ACTIONS_WIDTH: Rems = ui(64.0);
const COLUMN_NAME_MIN_WIDTH: Rems = ui(80.0);

impl EditInspector {
    pub(super) fn render_header(
        &self,
        model: &TableModel,
        show_schema: bool,
        editing: Option<&super::super::state::CellEdit>,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Div {
        let name = match (&model.table.schema, show_schema) {
            (Some(schema), true) => format!("{schema}.{}", model.table.name),
            _ => model.table.name.clone(),
        };
        let renaming_table = editing.is_some_and(|edit| edit.field == CellField::TableName)
            && self.cell_input.is_some();
        div()
            .flex()
            .flex_shrink_0()
            .flex_col()
            .border_b_1()
            .border_color(theme.border)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(SchemaInspectorMetrics::HEADER_GAP)
                    .h(SchemaInspectorMetrics::HEADER_HEIGHT)
                    .px(SchemaInspectorMetrics::HEADER_PADDING_X)
                    .child(
                        Icon::new(AppIcon::Table)
                            .size(SchemaInspectorMetrics::HEADER_ICON)
                            .color(ChromeColors::tint(theme)),
                    )
                    .child(self.render_table_name(model, name, editing, theme, cx))
                    .when(model.changes > 0, |row| {
                        row.child(
                            marker_chip(
                                crate::labels::schema_edit_changes(model.changes),
                                ChromeColors::tint(theme),
                            )
                            .id("schema-inspector-changes-chip")
                            .debug_selector(|| "schema-inspector-changes-chip".to_string()),
                        )
                    })
                    .when(!renaming_table, |row| row.child(div().flex_1()))
                    .child(
                        Button::new(
                            "schema-inspector-close",
                            dbflux_i18n::t!("document.data.row_inspector.action.close"),
                        )
                        .icon(AppIcon::CircleX)
                        .icon_only()
                        .tab_stop(false)
                        .on_click(cx.listener(|_, _, _, cx| cx.emit(SchemaInspectorEvent::Close))),
                    ),
            )
            .when_some(
                editing
                    .filter(|edit| edit.field == CellField::TableName)
                    .and_then(|edit| edit.error.clone()),
                |header, error| {
                    header.child(
                        div()
                            .id("schema-inspector-table-name-error")
                            .px(SchemaInspectorMetrics::HEADER_PADDING_X)
                            .pb(Spacing::SM)
                            .text_size(SchemaInspectorMetrics::LABEL_FONT)
                            .text_color(theme.danger)
                            .child(error),
                    )
                },
            )
            .child(
                div()
                    .px(SchemaInspectorMetrics::HEADER_PADDING_X)
                    .pb(Spacing::SM)
                    .text_size(SchemaInspectorMetrics::SUMMARY_FONT)
                    .text_color(theme.muted_foreground)
                    .child(dbflux_i18n::t!(
                        "document.schema_viz.edit.inspector.summary",
                        columns =
                            crate::labels::schema_inspector_columns(model.live_column_count()),
                        constraints = crate::labels::schema_inspector_constraints(
                            model.live_constraint_count()
                        )
                    )),
            )
    }

    /// The table's name in the header. A table created in this changeset has a
    /// name the user can change: pressing it (or `r` in the inspector) opens
    /// an input there; an existing table's name is plain text.
    fn render_table_name(
        &self,
        model: &TableModel,
        name: String,
        editing: Option<&super::super::state::CellEdit>,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let cell = div()
            .id("schema-inspector-table-name")
            .debug_selector(|| "schema-inspector-table-name".to_string())
            .min_w_0();
        let open = editing.filter(|edit| edit.field == CellField::TableName);
        if let (Some(_), Some(input)) = (open, self.cell_input.as_ref()) {
            return cell.flex_1().child(Input::new(input).small().w_full());
        }

        let cell = cell
            .flex_initial()
            .truncate()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .font_weight(FontWeight::BOLD)
            .text_color(ChromeColors::strong(theme))
            .child(name);
        if !model.is_new_table {
            return cell;
        }
        cell.on_click(cx.listener(|this, _, _, cx| {
            this.update_document(cx, |document, cx| document.begin_table_name_edit(cx));
        }))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a row is drawn from the cursor, the open edit, the pending drop and the theme at once"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn render_grids(
        &mut self,
        model: &TableModel,
        row_cursor: usize,
        cell_cursor: usize,
        focused: bool,
        editing: Option<&super::super::state::CellEdit>,
        confirm: Option<&RowTarget>,
        chooser: Option<usize>,
        document: &Entity<SchemaVizDocument>,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let columns: Vec<AnyElement> = model
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let cursor_cell = (focused && index == row_cursor).then_some(cell_cursor);
                self.render_column_row(
                    index,
                    column,
                    cursor_cell,
                    editing,
                    confirm,
                    document,
                    theme,
                    cx,
                )
            })
            .collect();
        let constraints: Vec<AnyElement> = model
            .constraints
            .iter()
            .enumerate()
            .map(|(index, row)| {
                let selected = focused && model.columns.len() + index == row_cursor;
                self.render_constraint_row(index, row, selected, confirm, document, theme, cx)
            })
            .collect();

        let add_column_gate = document
            .read(cx)
            .add_column_gate(document.read(cx).edit_access(cx));
        let mut add_column = Button::new(
            "schema-inspector-add-column",
            dbflux_i18n::t!("document.schema_viz.edit.bar.add_column"),
        )
        .icon(AppIcon::Plus)
        .tab_stop(false);
        if let Some(hint) = key_hint(Command::SchemaAddColumn) {
            add_column = add_column.kbd(hint);
        }
        let add_column = match add_column_gate {
            Ok(()) => add_column.on_click(cx.listener(|this, _, _, cx| {
                this.update_document(cx, |document, cx| document.add_column(cx));
            })),
            Err(reason) => add_column.disabled(true).tooltip(reason),
        };
        let add_column = div()
            .debug_selector(|| "schema-inspector-add-column-box".to_string())
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.update_document(cx, |document, cx| {
                        document.commit_cell_edit(cx);
                    });
                }),
            )
            .child(add_column);

        let mut add_constraint = Button::new(
            "schema-inspector-add-constraint",
            dbflux_i18n::t!("document.schema_viz.edit.inspector.add_constraint"),
        )
        .icon(AppIcon::Plus)
        .tab_stop(false);
        if let Some(hint) = key_hint(Command::SchemaAddConstraint) {
            add_constraint = add_constraint.kbd(hint);
        }
        let constraints_locked = document.read(cx).add_constraint_gate(cx).err();
        let add_constraint = match &constraints_locked {
            None => add_constraint.on_click(cx.listener(|this, _, _, cx| {
                this.update_document(cx, |document, cx| document.open_chooser(cx));
            })),
            Some(reason) => add_constraint.disabled(true).tooltip(reason.clone()),
        };
        let add_constraint = div()
            .debug_selector(|| "schema-inspector-add-constraint-box".to_string())
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.update_document(cx, |document, cx| {
                        document.commit_cell_edit(cx);
                    });
                }),
            )
            .child(add_constraint);
        let locked_banner = document.read(cx).constraints_locked_text(cx).map(|text| {
            div()
                .id("schema-inspector-constraints-locked")
                .debug_selector(|| "schema-inspector-constraints-locked".to_string())
                .child(
                    BannerBlock::new(BannerVariant::Warning, text).with_icon(
                        div()
                            .debug_selector(|| "schema-inspector-constraints-lock-icon".to_string())
                            .child(Icon::new(AppIcon::Lock).size(SchemaInspectorMetrics::ICON)),
                    ),
                )
        });

        let chooser_row = chooser.map(|selected| {
            div()
                .id("schema-inspector-chooser")
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .children(CHOOSER_KINDS.iter().enumerate().map(|(index, class)| {
                    let class = *class;
                    let mut button = Button::new(
                        format!("schema-inspector-choose-{}", class.slug()),
                        class.label(),
                    )
                    .tab_stop(false)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.update_document(cx, |document, cx| {
                            document.choose_constraint(class, cx);
                        });
                    }));
                    if index == selected {
                        button = button.primary();
                    }
                    button
                }))
        });

        div()
            .id("schema-edit-inspector-body")
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .gap(SchemaInspectorMetrics::GAP)
            .px(SchemaInspectorMetrics::PADDING_X)
            .py(SchemaInspectorMetrics::PADDING_Y)
            .overflow_y_scroll()
            .child(self.section_header(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.columns"),
                model.live_column_count(),
                add_column,
                theme,
            ))
            .child(self.grid_header(theme))
            .child(div().flex().flex_col().children(columns))
            .child(self.section_header(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.constraints"),
                model.live_constraint_count(),
                add_constraint,
                theme,
            ))
            .children(locked_banner)
            .children(chooser_row)
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XS)
                    .children(constraints),
            )
    }

    /// 03's footer: what staging means and the key that goes back to the
    /// canvas, pinned under the scrolling body.
    pub(super) fn render_footer(&self, theme: &gpui_component::Theme) -> Stateful<Div> {
        let hint = effective_keymap()
            .keys_for_command(ContextId::SchemaInspector, Command::FocusLeft)
            .and_then(|keys| key_sequence_display_parts(keys).into_iter().next());
        div()
            .id("schema-inspector-footer")
            .debug_selector(|| "schema-inspector-footer".to_string())
            .flex_shrink_0()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .px(SchemaInspectorMetrics::PADDING_X)
            .py(Spacing::SM)
            .border_t_1()
            .border_color(theme.border)
            .text_size(SchemaInspectorMetrics::LABEL_FONT)
            .text_color(theme.muted_foreground)
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(dbflux_i18n::t!("document.schema_viz.edit.inspector.footer")),
            )
            .when_some(hint, |footer, parts| {
                footer.child(
                    div()
                        .debug_selector(|| "schema-inspector-footer-hint".to_string())
                        .flex_shrink_0()
                        .flex()
                        .items_center()
                        .gap(Spacing::XS)
                        .child(Kbd::chord(parts))
                        .child(dbflux_i18n::t!(
                            "document.schema_viz.edit.inspector.footer_canvas"
                        )),
                )
            })
    }

    fn section_header(
        &self,
        label: String,
        count: usize,
        action: impl IntoElement,
        theme: &gpui_component::Theme,
    ) -> Div {
        div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(section_label(label))
            .child(marker_chip(count.to_string(), theme.muted_foreground))
            .child(div().flex_1())
            .child(action)
    }

    fn grid_header(&self, theme: &gpui_component::Theme) -> Div {
        let cell = |label: String, width: Option<Rems>| {
            let base = div()
                .text_size(SchemaInspectorMetrics::LABEL_FONT)
                .text_color(theme.muted_foreground)
                .child(label);
            match width {
                Some(width) => base.w(width).flex_shrink_0(),
                None => base.flex_1().min_w_0(),
            }
        };
        div()
            .flex()
            .items_center()
            .gap(Spacing::XS)
            .child(cell(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.col.name"),
                None,
            ))
            .child(cell(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.col.type"),
                Some(COLUMN_TYPE_WIDTH),
            ))
            .child(cell(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.col.nullable"),
                Some(COLUMN_NULL_WIDTH),
            ))
            .child(cell(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.col.default"),
                Some(COLUMN_DEFAULT_WIDTH),
            ))
            .child(cell(
                dbflux_i18n::t!("document.schema_viz.edit.inspector.col.key"),
                Some(COLUMN_KEY_WIDTH),
            ))
            .child(div().w(COLUMN_ACTIONS_WIDTH).flex_shrink_0())
    }

    /// A text cell: its value, or the editor while it is open. A gated cell
    /// keeps its place, muted, with the reason in its tooltip.
    #[expect(
        clippy::too_many_arguments,
        reason = "a row is drawn from the cursor, the open edit, the pending drop and the theme at once"
    )]
    fn render_text_cell(
        &self,
        index: usize,
        column: &ColumnRow,
        field: CellField,
        value: String,
        under_cursor: bool,
        editing: Option<&super::super::state::CellEdit>,
        gate: Result<(), String>,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let id = format!("schema-inspector-edit-{index}-{}", field.slug());
        let open = editing.filter(|edit| edit.column == column.name && edit.field == field);
        let width = match field {
            CellField::Name => None,
            CellField::Type => Some(COLUMN_TYPE_WIDTH),
            _ => Some(COLUMN_DEFAULT_WIDTH),
        };
        let selector = id.clone();
        let cell = div()
            .id(SharedString::from(id.clone()))
            .debug_selector(move || selector.clone());
        let cell = match width {
            Some(width) => cell.w(width).flex_shrink_0(),
            None => cell.flex_1().min_w(COLUMN_NAME_MIN_WIDTH),
        };

        if let (Some(_), Some(input)) = (open, self.cell_input.as_ref()) {
            return cell.child(Input::new(input).small().w_full());
        }

        let name = column.name.clone();
        let empty = value.is_empty();
        let shown = if empty && field == CellField::Default {
            dbflux_i18n::t!("document.schema_viz.edit.inspector.none")
        } else {
            value
        };
        let cell = cell
            .truncate()
            .px(Spacing::XS)
            .font_family(dbflux_components::fonts::editor_family(cx))
            .text_size(SchemaInspectorMetrics::ROW_FONT)
            .text_color(if empty || gate.is_err() || column.dropped {
                theme.muted_foreground
            } else {
                ChromeColors::strong(theme)
            })
            .when(column.dropped, |cell| cell.line_through())
            .when(under_cursor, |cell| {
                cell.border_1().border_color(ChromeColors::tint(theme))
            })
            .child(shown.clone());
        // The cell ellipsizes only when it must; the tooltip has the whole
        // text. A gated cell says why instead: an element takes one tooltip.
        let whole_text = move |window: &mut Window, cx: &mut App| {
            gpui_component::tooltip::Tooltip::new(shown.clone()).build(window, cx)
        };

        match gate {
            Ok(()) if !column.dropped => cell
                .tooltip(whole_text)
                .on_mouse_down(
                    MouseButton::Left,
                    cx.listener(|this, _, _, cx| {
                        this.update_document(cx, |document, cx| {
                            document.commit_cell_edit(cx);
                        });
                    }),
                )
                .on_click(cx.listener(move |this, _, _, cx| {
                    let name = name.clone();
                    this.update_document(cx, |document, cx| {
                        document.begin_cell_edit(&name, field, cx);
                    });
                })),
            Err(reason) => cell.tooltip(move |window, cx| {
                gpui_component::tooltip::Tooltip::new(reason.clone()).build(window, cx)
            }),
            Ok(()) => cell.tooltip(whole_text),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a row is drawn from the cursor, the open edit, the pending drop and the theme at once"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_column_row(
        &mut self,
        index: usize,
        column: &ColumnRow,
        cursor_cell: Option<usize>,
        editing: Option<&super::super::state::CellEdit>,
        confirm: Option<&RowTarget>,
        document: &Entity<SchemaVizDocument>,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let under = |field: CellField| cursor_cell == Some(field.index());
        let (rename_gate, alter_gate, drop_gate) = {
            let doc = document.read(cx);
            (
                doc.column_gate(column, ColumnControl::Rename, cx),
                doc.column_gate(column, ColumnControl::Alter, cx),
                doc.column_gate(column, ColumnControl::Drop, cx),
            )
        };
        let key_gate = document.read(cx).key_gate(cx);

        let name_cell = self.render_text_cell(
            index,
            column,
            CellField::Name,
            column.name.clone(),
            under(CellField::Name),
            editing,
            rename_gate,
            theme,
            cx,
        );
        let type_cell = self.render_text_cell(
            index,
            column,
            CellField::Type,
            column.type_name.clone(),
            under(CellField::Type),
            editing,
            alter_gate.clone(),
            theme,
            cx,
        );
        let default_cell = self.render_text_cell(
            index,
            column,
            CellField::Default,
            column.default.clone().unwrap_or_default(),
            under(CellField::Default),
            editing,
            alter_gate.clone(),
            theme,
            cx,
        );

        let name = column.name.clone();
        let null_box = Checkbox::new(format!("schema-inspector-null-{index}"))
            .checked(column.nullable)
            .aria_label(dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.col.nullable"
            ))
            .disabled(alter_gate.is_err() || column.dropped)
            .on_click({
                let document = document.downgrade();
                let name = name.clone();
                move |_, _, cx| {
                    if let Some(document) = document.upgrade() {
                        document.update(cx, |document, cx| {
                            document.toggle_column_nullable(&name, cx)
                        });
                    }
                }
            });

        let key_label = column
            .key_position
            .map(|position| position.to_string())
            .unwrap_or_default();
        let key_button = div()
            .id(SharedString::from(format!("schema-inspector-key-{index}")))
            .w(COLUMN_KEY_WIDTH)
            .flex_shrink_0()
            .flex()
            .items_center()
            .gap(Spacing::XS)
            .px(Spacing::XS)
            .text_size(SchemaInspectorMetrics::ROW_FONT)
            .when(under(CellField::Key), |cell| {
                cell.border_1().border_color(ChromeColors::tint(theme))
            })
            .child(
                Icon::new(AppIcon::KeyRound)
                    .size(SchemaInspectorMetrics::ICON)
                    .color(if column.key_position.is_some() {
                        ChromeColors::tint(theme)
                    } else {
                        theme.muted_foreground.opacity(0.4)
                    }),
            )
            .child(key_label);
        let key_button = match key_gate {
            Ok(()) if !column.dropped => key_button.on_click({
                let name = name.clone();
                cx.listener(move |this, _, _, cx| {
                    let name = name.clone();
                    this.update_document(cx, |document, cx| document.toggle_column_key(&name, cx));
                })
            }),
            Err(reason) => key_button.tooltip(move |window, cx| {
                gpui_component::tooltip::Tooltip::new(reason.clone()).build(window, cx)
            }),
            Ok(()) => key_button,
        };

        let changed = !column.markers.is_empty();
        let revert = changed.then(|| {
            let name = name.clone();
            Button::new(
                format!("schema-inspector-revert-{index}"),
                dbflux_i18n::t!("document.schema_viz.edit.inspector.revert"),
            )
            .icon(AppIcon::RotateCcw)
            .icon_only()
            .tab_stop(false)
            .on_click(cx.listener(move |this, _, _, cx| {
                let name = name.clone();
                this.update_document(cx, |document, cx| document.revert_column(&name, cx));
            }))
        });
        let drop_button = (!column.dropped).then(|| {
            let target = RowTarget::Column(name.clone());
            let button = Button::new(
                format!("schema-inspector-drop-{index}"),
                dbflux_i18n::t!("document.schema_viz.edit.inspector.drop"),
            )
            .icon(AppIcon::Delete)
            .icon_only()
            .tab_stop(false);
            match drop_gate {
                Ok(()) => button.on_click(cx.listener(move |this, _, _, cx| {
                    let target = target.clone();
                    this.update_document(cx, |document, cx| document.request_drop(target, cx));
                })),
                Err(reason) => button.disabled(true).tooltip(reason),
            }
        });

        let markers: Vec<AnyElement> = column
            .markers
            .iter()
            .map(|marker| {
                marker_chip(marker_label(*marker), marker_color(*marker, theme)).into_any_element()
            })
            .collect();
        let note = if column.dropped {
            Some(dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.drop_note"
            ))
        } else {
            column.renamed_from.as_ref().map(|from| {
                dbflux_i18n::t!("document.schema_viz.edit.marker.renamed_from", from = from)
            })
        };
        let confirming = confirm == Some(&RowTarget::Column(column.name.clone()));

        let wash = leading_marker(&column.markers).map(|marker| marker_wash(marker, theme));

        div()
            .id(SharedString::from(format!("schema-inspector-row-{index}")))
            .flex()
            .flex_col()
            .py(Spacing::XS)
            .when_some(wash, |row, color| row.bg(color))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::XS)
                    .child(name_cell)
                    .child(type_cell)
                    .child(div().w(COLUMN_NULL_WIDTH).flex_shrink_0().child(null_box))
                    .child(default_cell)
                    .child(key_button)
                    .child(
                        div()
                            .debug_selector(move || format!("schema-inspector-actions-{index}"))
                            .flex()
                            .w(COLUMN_ACTIONS_WIDTH)
                            .flex_shrink_0()
                            .children(revert.map(|button| {
                                div()
                                    .debug_selector(move || {
                                        format!("schema-inspector-revert-box-{index}")
                                    })
                                    .child(button)
                            }))
                            .children(drop_button.map(|button| {
                                div()
                                    .debug_selector(move || {
                                        format!("schema-inspector-drop-box-{index}")
                                    })
                                    .child(button)
                            })),
                    ),
            )
            .when(!markers.is_empty() || note.is_some(), |row| {
                row.child(
                    div()
                        .flex()
                        .items_center()
                        .gap(Spacing::XS)
                        .text_size(SchemaInspectorMetrics::LABEL_FONT)
                        .text_color(theme.muted_foreground)
                        .children(markers)
                        .children(note),
                )
            })
            .when_some(column.issue.clone(), |row, reason| {
                row.child(
                    div()
                        .id(SharedString::from(format!(
                            "schema-inspector-column-issue-{index}"
                        )))
                        .debug_selector(move || format!("schema-inspector-column-issue-{index}"))
                        .w_full()
                        .text_size(SchemaInspectorMetrics::LABEL_FONT)
                        .text_color(theme.danger)
                        .child(reason),
                )
            })
            .when_some(
                editing
                    .filter(|edit| edit.column == column.name)
                    .and_then(|edit| edit.error.clone()),
                |row, error| {
                    row.child(
                        div()
                            .id(SharedString::from(format!(
                                "schema-inspector-row-error-{index}"
                            )))
                            .w_full()
                            .text_size(SchemaInspectorMetrics::LABEL_FONT)
                            .text_color(theme.danger)
                            .child(error),
                    )
                },
            )
            .when(confirming, |row| {
                row.child(self.render_drop_confirm(theme, cx))
            })
            .into_any_element()
    }

    pub(super) fn render_drop_confirm(
        &self,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Div {
        div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .text_size(SchemaInspectorMetrics::ROW_FONT)
            .text_color(theme.danger)
            .child(dbflux_i18n::t!(
                "document.schema_viz.edit.inspector.drop_confirm"
            ))
            .child(
                Button::new(
                    "schema-inspector-drop-cancel",
                    dbflux_i18n::t!("document.schema_viz.edit.discard.cancel"),
                )
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.update_document(cx, |document, cx| document.cancel_drop_row(cx));
                })),
            )
            .child(
                Button::new(
                    "schema-inspector-drop-confirm",
                    dbflux_i18n::t!("document.schema_viz.edit.inspector.drop"),
                )
                .danger()
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.update_document(cx, |document, cx| document.confirm_drop_row(cx));
                })),
            )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a row is drawn from the cursor, the open edit, the pending drop and the theme at once"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_constraint_row(
        &self,
        index: usize,
        row: &ConstraintRow,
        selected: bool,
        confirm: Option<&RowTarget>,
        document: &Entity<SchemaVizDocument>,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let class = row.class;
        let name = row.name.clone();
        let dropped = row.dropped();
        let (gate, edit_gate) = {
            let is_new = row.marker == Some(PendingMarker::New);
            let doc = document.read(cx);
            let table_new = doc
                .inspector_model()
                .is_some_and(|model| model.is_new_table);
            let is_new = is_new || table_new;
            (
                doc.constraint_gate(class, false, true, is_new, cx),
                doc.constraint_gate(class, true, true, is_new, cx),
            )
        };
        let markers: Vec<AnyElement> = row
            .marker
            .iter()
            .map(|marker| {
                marker_chip(marker_label(*marker), marker_color(*marker, theme)).into_any_element()
            })
            .collect();

        let editable = !dropped && class != ConstraintClass::PrimaryKey && edit_gate.is_ok();
        let detail = div()
            .id(SharedString::from(format!(
                "schema-inspector-edit-constraint-{index}"
            )))
            .flex_1()
            .min_w_0()
            .truncate()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .text_size(SchemaInspectorMetrics::ROW_FONT)
            .text_color(ChromeColors::strong(theme))
            .when(dropped, |cell| cell.line_through())
            .child(row.detail.clone());
        let detail = if editable {
            let name = name.clone();
            detail.on_click(cx.listener(move |this, _, _, cx| {
                let name = name.clone();
                this.update_document(cx, |document, cx| {
                    document.open_constraint_form(class, Some(&name), cx);
                });
            }))
        } else {
            detail
        };

        let revert = row.marker.is_some().then(|| {
            let name = name.clone();
            Button::new(
                format!("schema-inspector-revert-constraint-{index}"),
                dbflux_i18n::t!("document.schema_viz.edit.inspector.revert"),
            )
            .icon(AppIcon::RotateCcw)
            .icon_only()
            .tab_stop(false)
            .on_click(cx.listener(move |this, _, _, cx| {
                let name = name.clone();
                this.update_document(cx, |document, cx| {
                    document.revert_constraint(class, &name, cx)
                });
            }))
        });
        let drop_button = (!dropped).then(|| {
            let target = RowTarget::Constraint(class, name.clone());
            let button = Button::new(
                format!("schema-inspector-drop-constraint-{index}"),
                dbflux_i18n::t!("document.schema_viz.edit.inspector.drop"),
            )
            .icon(AppIcon::Delete)
            .icon_only()
            .tab_stop(false);
            match gate {
                Ok(()) => button.on_click(cx.listener(move |this, _, _, cx| {
                    let target = target.clone();
                    this.update_document(cx, |document, cx| document.request_drop(target, cx));
                })),
                Err(reason) => button.disabled(true).tooltip(reason),
            }
        });
        let confirming = confirm == Some(&RowTarget::Constraint(class, name.clone()));

        div()
            .id(SharedString::from(format!(
                "schema-inspector-constraint-{index}"
            )))
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .p(Spacing::XS)
            .when_some(
                row.marker.map(|marker| marker_wash(marker, theme)),
                |card, color| card.bg(color),
            )
            .border_1()
            .border_color(if selected {
                ChromeColors::tint(theme)
            } else if row.issue.is_some() {
                theme.danger
            } else {
                theme.border
            })
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(
                        div()
                            .text_size(SchemaInspectorMetrics::LABEL_FONT)
                            .text_color(theme.muted_foreground)
                            .child(class.label()),
                    )
                    .child(
                        div()
                            .flex_1()
                            .truncate()
                            .text_size(SchemaInspectorMetrics::ROW_FONT)
                            .text_color(ChromeColors::strong(theme))
                            .child(row.name.clone()),
                    )
                    .children(markers)
                    .children(revert)
                    .children(drop_button),
            )
            .child(detail)
            .when_some(row.issue.clone(), |card, reason| {
                card.child(
                    div()
                        .id(SharedString::from(format!(
                            "schema-inspector-constraint-issue-{index}"
                        )))
                        .debug_selector(move || {
                            format!("schema-inspector-constraint-issue-{index}")
                        })
                        .w_full()
                        .text_size(SchemaInspectorMetrics::LABEL_FONT)
                        .text_color(theme.danger)
                        .child(reason),
                )
            })
            .when_some(row.was.clone(), |card, was| {
                card.child(
                    div()
                        .text_size(SchemaInspectorMetrics::LABEL_FONT)
                        .text_color(theme.muted_foreground)
                        .child(dbflux_i18n::t!(
                            "document.schema_viz.edit.marker.was",
                            value = was
                        )),
                )
            })
            .when(confirming, |card| {
                card.child(self.render_drop_confirm(theme, cx))
            })
            .into_any_element()
    }

    // ── The constraint form ───────────────────────────────────────────────
}
