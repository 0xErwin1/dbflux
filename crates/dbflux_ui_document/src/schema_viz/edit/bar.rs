//! What Edit mode draws around the canvas: the View / Edit switch, the edit
//! bar under the toolbar, the notice for a connection that cannot be edited,
//! the empty-schema state and the tooltip of a foreign key in progress.

use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::Icon;
use dbflux_components::tokens::{ChromeColors, DocumentMetrics, FontSizes, SchemaMetrics, Spacing};
use dbflux_schema_viz::designer::PendingMarker;
use dbflux_ui_base::keymap::shortcut_label;

use super::EditUnavailable;
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::toolbar::ToggleItem;

const MODE_VIEW_ID: &str = "schema-viz-mode-view";
pub(in crate::schema_viz) const MODE_EDIT_ID: &str = "schema-viz-mode-edit";
pub(in crate::schema_viz) const REVIEW_ID: &str = "schema-edit-review";
pub(in crate::schema_viz) const ERRORS_ID: &str = "schema-edit-errors";

/// The keycap of a command: a single letter is drawn as the capital the
/// artboards show, a chord keeps its words (`Shift D`, `Ctrl ↵`).
fn key_hint(command: Command) -> Option<SharedString> {
    shortcut_label(ContextId::SchemaViz, command).map(|label| {
        if label.chars().count() == 1 {
            SharedString::from(label.to_uppercase())
        } else {
            label
        }
    })
}

/// The colour a pending marker is drawn in: new is green, dropped red, and
/// every kind of change the accent.
pub(in crate::schema_viz) fn marker_color(
    marker: PendingMarker,
    theme: &gpui_component::Theme,
) -> Hsla {
    match marker {
        PendingMarker::New => theme.success,
        PendingMarker::Dropped => theme.danger,
        PendingMarker::Renamed | PendingMarker::Changed => ChromeColors::tint(theme),
    }
}

/// The marker a row is tinted by when it carries several: a drop outranks a
/// new row, which outranks a rename, which outranks any other change.
pub(in crate::schema_viz) fn leading_marker(markers: &[PendingMarker]) -> Option<PendingMarker> {
    [
        PendingMarker::Dropped,
        PendingMarker::New,
        PendingMarker::Renamed,
        PendingMarker::Changed,
    ]
    .into_iter()
    .find(|candidate| markers.contains(candidate))
}

/// The wash behind a row of a changed table, in the leading marker's color:
/// the same tint on the diagram's rows and the inspector's.
pub(in crate::schema_viz) fn marker_wash(
    marker: PendingMarker,
    theme: &gpui_component::Theme,
) -> Hsla {
    marker_color(marker, theme).opacity(0.09)
}

pub(in crate::schema_viz) fn marker_label(marker: PendingMarker) -> String {
    match marker {
        PendingMarker::New => dbflux_i18n::t!("document.schema_viz.edit.marker.new"),
        PendingMarker::Dropped => dbflux_i18n::t!("document.schema_viz.edit.marker.dropped"),
        PendingMarker::Changed => dbflux_i18n::t!("document.schema_viz.edit.marker.changed"),
        PendingMarker::Renamed => dbflux_i18n::t!("document.schema_viz.edit.marker.renamed"),
    }
}

/// A small tinted label: `NEW`, a change count, `RESTRICT was CASCADE`.
pub(in crate::schema_viz) fn marker_chip(label: impl Into<SharedString>, color: Hsla) -> Div {
    div()
        .flex()
        .flex_shrink_0()
        .items_center()
        .px(Spacing::XXS)
        .py(px(1.0))
        .bg(color.opacity(0.16))
        .text_color(color)
        .text_size(SchemaMetrics::INDEX_LABEL_FONT)
        .font_weight(FontWeight::BOLD)
        .child(label.into())
}

impl SchemaVizDocument {
    /// The View / Edit segments. Edit is unavailable, with the reason in its
    /// tooltip, while the connection cannot be edited.
    pub(in crate::schema_viz) fn mode_switch_items(&self, cx: &App) -> [ToggleItem; 2] {
        let editing = self.edit.editing;
        let unavailable = if editing {
            None
        } else {
            self.edit_access(cx).err().map(EditUnavailable::reason)
        };

        [
            ToggleItem {
                id: MODE_VIEW_ID,
                label: dbflux_i18n::t!("document.schema_viz.toolbar.mode_view"),
                active: !editing,
                icon: None,
                unavailable: None,
            },
            ToggleItem {
                id: MODE_EDIT_ID,
                label: dbflux_i18n::t!("document.schema_viz.toolbar.mode_edit"),
                active: editing,
                icon: Some(AppIcon::Pencil),
                unavailable,
            },
        ]
    }

    /// The reason the diagram cannot be edited, as a strip under the toolbar.
    pub(in crate::schema_viz) fn render_edit_notice(&self, cx: &App) -> Option<Stateful<Div>> {
        if self.edit.editing {
            return None;
        }
        let unavailable = self.edit_access(cx).err().filter(|u| u.shows_notice())?;
        let theme = cx.theme();

        Some(
            div()
                .id("schema-edit-unavailable")
                .flex()
                .flex_shrink_0()
                .items_center()
                .gap(Spacing::SM)
                .px(Spacing::MD)
                .py(Spacing::XS)
                .bg(theme.warning.opacity(0.08))
                .border_b_1()
                .border_color(theme.border)
                .text_size(FontSizes::XS)
                .text_color(theme.muted_foreground)
                .child(
                    Icon::new(AppIcon::TriangleAlert)
                        .size(SchemaMetrics::HEADER_ICON)
                        .color(theme.warning),
                )
                .child(unavailable.reason()),
        )
    }

    fn edit_action_button(
        &self,
        id: &'static str,
        label: String,
        icon: AppIcon,
        command: Command,
        gate: Result<(), String>,
        cx: &mut Context<Self>,
    ) -> Button {
        let gate = if self.review.is_applying() {
            Err(dbflux_i18n::t!("document.schema_viz.edit.review.locked"))
        } else {
            gate
        };
        let mut button = Button::new(id, label).icon(icon).tab_stop(false);
        if let Some(hint) = key_hint(command) {
            button = button.kbd(hint);
        }
        match gate {
            Ok(()) => button.on_click(cx.listener(move |this, _, window, cx| {
                this.dispatch_command(command, window, cx);
            })),
            Err(reason) => button.disabled(true).tooltip(reason),
        }
    }

    /// The second toolbar row of Edit mode: what can be added, how much is
    /// pending, and Discard.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(in crate::schema_viz) fn render_edit_bar(
        &self,
        cx: &mut Context<Self>,
    ) -> Option<Stateful<Div>> {
        if !self.edit.editing {
            return None;
        }
        let theme = cx.theme().clone();
        let muted = theme.muted_foreground;

        let bar = div()
            .id("schema-edit-bar")
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(DocumentMetrics::GAP)
            .w_full()
            .h(SchemaMetrics::TOOLBAR_HEIGHT)
            .px(DocumentMetrics::PADDING_X)
            .border_b_1()
            .border_color(theme.border)
            .bg(theme.popover)
            .text_size(SchemaMetrics::ZOOM_FONT)
            .text_color(muted);

        if self.edit.loading || self.edit.designer.is_none() {
            return Some(
                bar.child(Icon::new(AppIcon::Loader).size(SchemaMetrics::HEADER_ICON))
                    .child(dbflux_i18n::t!("document.schema_viz.edit.bar.loading")),
            );
        }

        let pending = self.edit.summary.pending;
        if self.edit.confirm_discard {
            let mut cancel = Button::new(
                "schema-edit-discard-cancel",
                dbflux_i18n::t!("document.schema_viz.edit.discard.cancel"),
            )
            .tab_stop(false)
            .on_click(cx.listener(|this, _, _, cx| this.cancel_discard(cx)));
            if let Some(hint) = key_hint(Command::Cancel) {
                cancel = cancel.kbd(hint);
            }
            let mut confirm = Button::new(
                "schema-edit-discard-confirm",
                dbflux_i18n::t!("document.schema_viz.edit.discard.confirm_button"),
            )
            .danger()
            .tab_stop(false)
            .on_click(cx.listener(|this, _, _, cx| this.discard_changes(cx)));
            if let Some(hint) = key_hint(Command::Execute) {
                confirm = confirm.kbd(hint);
            }

            return Some(
                bar.text_color(ChromeColors::strong(&theme))
                    .child(crate::labels::schema_edit_discard_confirm(pending))
                    .child(cancel)
                    .child(confirm),
            );
        }

        let caps = self.edit_access(cx);
        let add_table = self.edit_action_button(
            "schema-edit-add-table",
            dbflux_i18n::t!("document.schema_viz.edit.bar.add_table"),
            AppIcon::Plus,
            Command::SchemaAddTable,
            self.add_table_gate(caps),
            cx,
        );
        let add_column = self.edit_action_button(
            "schema-edit-add-column",
            dbflux_i18n::t!("document.schema_viz.edit.bar.add_column"),
            AppIcon::Plus,
            Command::SchemaAddColumn,
            self.add_column_gate(caps),
            cx,
        );
        let foreign_key = self.edit_action_button(
            "schema-edit-foreign-key",
            dbflux_i18n::t!("document.schema_viz.edit.bar.foreign_key"),
            AppIcon::Link2,
            Command::SchemaForeignKey,
            self.foreign_key_gate(caps),
            cx,
        );
        let discard = self.edit_action_button(
            "schema-edit-discard",
            dbflux_i18n::t!("document.schema_viz.edit.bar.discard"),
            AppIcon::RotateCcw,
            Command::SchemaDiscardChanges,
            if pending > 0 {
                Ok(())
            } else {
                Err(dbflux_i18n::t!("document.schema_viz.edit.bar.no_pending"))
            },
            cx,
        );

        let mut review = Button::new(
            REVIEW_ID,
            dbflux_i18n::t!("document.schema_viz.edit.bar.review"),
        )
        .icon(AppIcon::ScrollText)
        .primary()
        .tab_stop(false);
        if pending > 0 {
            review = review.kbd(pending.to_string());
        }
        let review = match self.review_button_gate(cx) {
            Ok(()) => review.on_click(cx.listener(|this, _, window, cx| {
                this.dispatch_command(Command::SchemaReviewChanges, window, cx);
            })),
            Err(reason) => review.disabled(true).tooltip(reason),
        };

        let accent = ChromeColors::tint(&theme);
        let summary = if pending == 0 {
            div()
                .flex()
                .flex_shrink_0()
                .items_center()
                .gap(Spacing::XS)
                .child(Icon::new(AppIcon::Check).size(SchemaMetrics::HEADER_ICON))
                .child(dbflux_i18n::t!("document.schema_viz.edit.bar.no_pending"))
        } else {
            div()
                .flex()
                .flex_shrink_0()
                .items_center()
                .gap(Spacing::XS)
                .child(div().flex_shrink_0().text_color(accent).child("\u{25c6}"))
                .child(
                    div()
                        .text_color(accent)
                        .font_weight(FontWeight::BOLD)
                        .child(crate::labels::schema_edit_pending_changes(pending)),
                )
                .child(format!(
                    "\u{b7} {}",
                    crate::labels::schema_edit_tables(self.edit.summary.tables_touched)
                ))
        };
        let errors = self.edit.summary.errors;

        Some(
            bar.child(add_table)
                .child(add_column)
                .child(foreign_key)
                .child(summary)
                .when(errors > 0, |bar| {
                    bar.child(self.render_error_chip(errors, &theme, cx))
                })
                .child(div().flex_1())
                .child(discard)
                .child(review),
        )
    }

    /// "1 error" in the edit bar: the reasons are its tooltip, one per line,
    /// and a click selects the next table with a problem.
    fn render_error_chip(
        &self,
        errors: usize,
        theme: &gpui_component::Theme,
        cx: &mut Context<Self>,
    ) -> Button {
        let mut reasons = self.edit.summary.error_lines();
        reasons.push(dbflux_i18n::t!("document.schema_viz.edit.bar.errors_hint"));
        Button::new(ERRORS_ID, crate::labels::schema_edit_errors(errors))
            .ghost()
            .icon(AppIcon::CircleAlert)
            .text_color(theme.danger)
            .tab_stop(false)
            .tooltip(reasons.join("\n"))
            .on_click(cx.listener(|this, _, _, cx| {
                this.select_next_invalid_table(cx);
            }))
    }

    /// Selects the table with a problem after the selected one (the first when
    /// the selected table has none), centers it and opens its inspector on the
    /// foreign key that no longer holds. Each activation moves one table on.
    pub(in crate::schema_viz) fn select_next_invalid_table(
        &mut self,
        cx: &mut Context<Self>,
    ) -> bool {
        let current = self.selected_table_ref();
        let Some(table) = self.edit.summary.next_invalid_table(current.as_ref()) else {
            return false;
        };
        let Some(node) = self.node_for_table(&table) else {
            return false;
        };
        self.selected_node = Some(node);
        self.center_on_node(node);
        self.open_schema_inspector(node, cx);
        if let Some(model) = self.inspector_model()
            && let Some(position) = model.constraints.iter().position(|row| row.issue.is_some())
        {
            self.edit.inspector.row = model.columns.len() + position;
        }
        cx.notify();
        true
    }

    /// The canvas of a schema with no tables: the one action that makes sense.
    pub(in crate::schema_viz) fn render_empty_schema(
        &self,
        cx: &mut Context<Self>,
    ) -> Option<Stateful<Div>> {
        let empty = self
            .layout
            .as_ref()
            .is_none_or(|layout| layout.nodes.is_empty());
        if !empty {
            return None;
        }
        let theme = cx.theme().clone();

        let create =
            (self.is_editing() && self.add_table_gate(self.edit_access(cx)).is_ok()).then(|| {
                let mut button = Button::new(
                    "schema-edit-create-first-table",
                    dbflux_i18n::t!("document.schema_viz.edit.empty.create_first"),
                )
                .primary()
                .icon(AppIcon::Plus)
                .tab_stop(false);
                if let Some(hint) = key_hint(Command::SchemaAddTable) {
                    button = button.kbd(hint);
                }
                button.on_click(cx.listener(|this, _, _, cx| this.add_table(cx)))
            });

        Some(
            div()
                .id("schema-edit-empty")
                .absolute()
                .top_0()
                .left_0()
                .size_full()
                .flex()
                .flex_col()
                .items_center()
                .justify_center()
                .gap(Spacing::MD)
                .text_size(FontSizes::SM)
                .text_color(theme.muted_foreground)
                .child(dbflux_i18n::t!("document.schema_viz.edit.empty.title"))
                .children(create),
        )
    }

    /// The tooltip of the foreign key being created: where it goes, whether
    /// the designer takes it, and how to finish or cancel.
    pub(in crate::schema_viz) fn render_fk_tooltip(&self, cx: &App) -> Option<Div> {
        let tooltip = self.fk_tooltip()?;
        let theme = cx.theme();

        let card = div()
            .id("schema-edit-fk-tooltip")
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .px(Spacing::MD)
            .py(Spacing::SM)
            .bg(theme.popover)
            .border_1()
            .border_color(theme.border)
            .shadow_lg()
            .text_size(FontSizes::XS)
            .text_color(ChromeColors::strong(theme))
            .when(!tooltip.title.is_empty(), |card| {
                card.child(
                    div()
                        .font_family(dbflux_components::fonts::editor_family(cx))
                        .child(tooltip.title.clone()),
                )
            })
            .when_some(tooltip.verdict.clone(), |card, verdict| {
                let (icon, color) = if verdict.accepted {
                    (AppIcon::CircleCheck, theme.success)
                } else {
                    (AppIcon::CircleAlert, theme.danger)
                };
                card.child(
                    div()
                        .flex()
                        .items_center()
                        .gap(Spacing::XS)
                        .text_color(color)
                        .child(
                            Icon::new(icon)
                                .size(SchemaMetrics::HEADER_ICON)
                                .color(color),
                        )
                        .child(verdict.message),
                )
            })
            .child(
                div()
                    .text_color(theme.muted_foreground)
                    .child(tooltip.hint.clone()),
            );

        Some(match tooltip.pointer {
            Some(pointer) => div()
                .absolute()
                .left(pointer.x + px(14.0))
                .top(pointer.y + px(14.0))
                .child(card),
            None => div()
                .absolute()
                .bottom(Spacing::LG)
                .left_0()
                .w_full()
                .flex()
                .justify_center()
                .child(card),
        })
    }
}
