//! The Review panel under the canvas: header with the grouping switch, the
//! numbered rows with their DDL, and the footer with the transaction note and
//! the Apply… button.

use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Badge, BadgeTone, BannerBlock, BannerVariant, Icon, Text};
use dbflux_components::tokens::{
    ChromeColors, DocumentMetrics, FontSizes, Heights, SchemaMetrics, Spacing,
};
use dbflux_ui_base::keymap::shortcut_label;

use super::failure::ApplyFailureReport;
use super::model::{
    Blocked, ReviewGroup, ReviewModel, ReviewRow, RowKind, WholeTable, driver_plan_summary,
    single_line, terminated,
};
use super::text::sentence;
use super::{ReviewGrouping, ReviewPhase, ReviewReady, ReviewScroll};
use crate::schema_diff::apply_session::split_refusal;
use crate::schema_diff::diff_source::RiskBadge;
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::edit::marker_chip;
use crate::schema_viz::toolbar::{ToggleItem, segmented_toggle};

pub(in crate::schema_viz) const GROUP_TABLE_ID: &str = "schema-review-group-table";
pub(in crate::schema_viz) const GROUP_ORDER_ID: &str = "schema-review-group-order";
/// The most of the document the panel takes; it is as tall as its rows need
/// below that and scrolls above it, so the canvas keeps the rest.
const PANEL_MAX_HEIGHT: f32 = 0.45;

fn badge_tone(badge: RiskBadge) -> BadgeTone {
    match badge {
        RiskBadge::Safe => BadgeTone::Success,
        RiskBadge::Warning => BadgeTone::Warning,
        RiskBadge::Destructive => BadgeTone::Danger,
    }
}

/// Why Apply is unavailable, as the panel and the toast say it. `display`
/// words a reason as the diagram does (the schema left out when it has one).
pub(in crate::schema_viz) fn blocked_text(
    blocked: &Blocked,
    display: &dyn Fn(&str) -> String,
) -> String {
    match blocked {
        Blocked::Unsupported { first_reason, .. } => dbflux_i18n::t!(
            "document.schema_viz.edit.review.blocked.unsupported",
            reason = sentence(&display(first_reason)).as_str()
        ),
        Blocked::Changeset(reason) if reason.is_empty() => {
            dbflux_i18n::t!("document.schema_viz.edit.bar.no_pending")
        }
        Blocked::Changeset(reason) => dbflux_i18n::t!(
            "document.schema_viz.edit.review.blocked.changeset",
            reason = sentence(&display(split_refusal(reason).0)).as_str()
        ),
    }
}

/// The sentence of the refusal callout: the reason as a sentence of its own,
/// then who refused it and that nothing ran.
fn refusal_body(reason: &str, display: &dyn Fn(&str) -> String) -> String {
    format!(
        "{} {}",
        sentence(&display(reason)),
        dbflux_i18n::t!("document.schema_viz.edit.review.blocked.summary")
    )
}

/// The refusal that belongs to the whole changeset: what happened, the
/// specific reason in a sentence, and the driver's own chain apart from it.
fn render_changeset_refusal(refusal: &str, display: &dyn Fn(&str) -> String) -> AnyElement {
    let (reason, details) = split_refusal(refusal);
    let mut banner = BannerBlock::new(
        BannerVariant::Danger,
        dbflux_i18n::t!("document.schema_viz.edit.review.blocked.title"),
    )
    .with_icon(Icon::new(AppIcon::CircleX).size(Heights::ICON_SM))
    .with_body(refusal_body(reason, display));
    if let Some(details) = details {
        banner = banner.with_pre(format!(
            "{}\n{details}",
            dbflux_i18n::t!("document.schema_viz.edit.review.blocked.details")
        ));
    }
    div()
        .id("schema-review-refusal")
        .debug_selector(|| "schema-review-refusal".to_string())
        .w_full()
        .pb(Spacing::XS)
        .child(banner)
        .into_any_element()
}

/// An apply that stopped part-way, as a callout in the body like the refusal:
/// the driver's reason in a sentence, and the tables by what happened to them.
fn render_apply_failure(
    report: &ApplyFailureReport,
    display: &dyn Fn(&str) -> String,
) -> AnyElement {
    let mut banner = BannerBlock::new(
        BannerVariant::Danger,
        dbflux_i18n::t!("document.schema_viz.edit.review.failure.title"),
    )
    .with_icon(Icon::new(AppIcon::CircleX).size(Heights::ICON_SM))
    .with_body(format!(
        "{} {}",
        sentence(&display(&report.reason)),
        dbflux_i18n::t!("document.schema_viz.edit.review.failed_kept")
    ));
    let tables = &report.tables;
    let list = |names: &[String]| {
        if names.is_empty() {
            dbflux_i18n::t!("document.schema_viz.edit.review.failure.none")
        } else {
            names.join(", ")
        }
    };
    banner = banner.with_pre(format!(
        "{}\n{}\n{}",
        dbflux_i18n::t!(
            "document.schema_viz.edit.review.failure.applied",
            tables = list(&tables.applied)
        ),
        dbflux_i18n::t!(
            "document.schema_viz.edit.review.failure.failed",
            tables = list(&tables.failed)
        ),
        dbflux_i18n::t!(
            "document.schema_viz.edit.review.failure.not_attempted",
            tables = list(&tables.not_attempted)
        ),
    ));
    div()
        .id("schema-review-failure")
        .debug_selector(|| "schema-review-failure".to_string())
        .w_full()
        .pb(Spacing::XS)
        .child(banner)
        .into_any_element()
}

/// The refusal of individual changes: the reason is on each row, so the
/// callout only says what to do, in the style of the changeset's refusal.
fn render_unsupported_callout() -> AnyElement {
    let banner = BannerBlock::new(
        BannerVariant::Danger,
        dbflux_i18n::t!("document.schema_viz.edit.review.blocked.unsupported_title"),
    )
    .with_icon(Icon::new(AppIcon::CircleX).size(Heights::ICON_SM))
    .with_body(dbflux_i18n::t!(
        "document.schema_viz.edit.review.blocked.unsupported_body"
    ));
    div()
        .id("schema-review-unsupported")
        .debug_selector(|| "schema-review-unsupported".to_string())
        .w_full()
        .pb(Spacing::XS)
        .child(banner)
        .into_any_element()
}

/// The rows in the order the panel draws them, as indexes into the model.
pub(in crate::schema_viz) fn display_order(
    model: &ReviewModel,
    grouping: ReviewGrouping,
) -> Vec<usize> {
    match grouping {
        ReviewGrouping::ApplyOrder => (0..model.rows().len()).collect(),
        ReviewGrouping::Table => model
            .groups()
            .into_iter()
            .flat_map(|group| group.rows)
            .collect(),
    }
}

impl SchemaVizDocument {
    pub(in crate::schema_viz) fn render_review_panel(
        &self,
        cx: &mut Context<Self>,
    ) -> Option<Stateful<Div>> {
        if !self.review.open {
            return None;
        }
        let theme = cx.theme().clone();

        let panel = div()
            .id("schema-review-panel")
            .debug_selector(|| "schema-review-panel".to_string())
            .flex()
            .flex_col()
            .flex_shrink_0()
            .w_full()
            .max_h(relative(PANEL_MAX_HEIGHT))
            .border_t_1()
            .border_color(theme.border)
            .bg(theme.popover)
            .text_size(FontSizes::XS)
            .text_color(theme.muted_foreground)
            .child(self.render_review_header(cx));

        let Some(ready) = self.review.ready.as_ref() else {
            let message = match self.review.phase {
                ReviewPhase::Applying => dbflux_i18n::t!("document.schema_viz.edit.review.locked"),
                _ => dbflux_i18n::t!("document.schema_viz.edit.review.preparing"),
            };
            return Some(panel.child(self.review_message(message, true, cx)));
        };

        Some(
            panel
                .child(self.render_review_body(ready, cx))
                .child(self.render_review_footer(ready, cx)),
        )
    }

    fn review_message(&self, message: String, loading: bool, cx: &App) -> Div {
        let theme = cx.theme();
        div()
            .flex_1()
            .flex()
            .items_center()
            .justify_center()
            .gap(Spacing::SM)
            .when(loading, |row| {
                row.child(Icon::new(AppIcon::Loader).size(SchemaMetrics::HEADER_ICON))
            })
            .text_color(theme.muted_foreground)
            .child(message)
    }

    fn render_review_header(&self, cx: &mut Context<Self>) -> Div {
        let theme = cx.theme().clone();
        let ready = self.review.ready.as_ref();

        let summary = ready.map(|ready| {
            let model = &ready.model;
            let tables = crate::labels::schema_edit_tables(model.table_count());
            let apply = dbflux_i18n::t!(
                "document.schema_viz.edit.review.to_apply",
                count = model.to_apply_count()
            );
            if model.unsupported_count() == 0 {
                dbflux_i18n::t!(
                    "document.schema_viz.edit.review.summary",
                    tables = tables,
                    apply = apply
                )
            } else {
                dbflux_i18n::t!(
                    "document.schema_viz.edit.review.summary_unsupported",
                    tables = tables,
                    apply = apply,
                    unsupported = dbflux_i18n::t!(
                        "document.schema_viz.edit.review.unsupported",
                        count = model.unsupported_count()
                    )
                )
            }
        });

        let grouping = self.review.grouping;
        let switch = segmented_toggle(
            [
                ToggleItem {
                    id: GROUP_TABLE_ID,
                    label: dbflux_i18n::t!("document.schema_viz.edit.review.group_table"),
                    active: grouping == ReviewGrouping::Table,
                    icon: None,
                    unavailable: None,
                },
                ToggleItem {
                    id: GROUP_ORDER_ID,
                    label: dbflux_i18n::t!("document.schema_viz.edit.review.group_order"),
                    active: grouping == ReviewGrouping::ApplyOrder,
                    icon: None,
                    unavailable: None,
                },
            ],
            cx.listener(|this, id: &SharedString, _, cx| {
                let wanted = if id.as_ref() == GROUP_ORDER_ID {
                    ReviewGrouping::ApplyOrder
                } else {
                    ReviewGrouping::Table
                };
                if this.review.grouping != wanted {
                    this.toggle_review_grouping(cx);
                }
            }),
            &theme,
        );

        let mut close = Button::new(
            "schema-review-close",
            dbflux_i18n::t!("document.schema_viz.edit.review.close"),
        )
        .icon(AppIcon::X)
        .icon_only()
        .tab_stop(false)
        .disabled(self.review.is_applying())
        .on_click(cx.listener(|this, _, _, cx| this.close_review(cx)));
        if let Some(hint) = shortcut_label(ContextId::SchemaViz, Command::Cancel) {
            close = close.kbd(hint);
        }

        div()
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(DocumentMetrics::GAP)
            .w_full()
            .h(SchemaMetrics::TOOLBAR_HEIGHT)
            .px(DocumentMetrics::PADDING_X)
            .border_b_1()
            .border_color(theme.border)
            .child(
                div()
                    .font_weight(FontWeight::BOLD)
                    .text_size(FontSizes::SM)
                    .text_color(ChromeColors::strong(&theme))
                    .child(dbflux_i18n::t!("document.schema_viz.edit.review.title")),
            )
            .when_some(ready, |header, ready| {
                header.child(marker_chip(
                    crate::labels::schema_review_changes(ready.model.rows().len()),
                    ChromeColors::tint(&theme),
                ))
            })
            .children(summary)
            .child(div().flex_1())
            .child(dbflux_i18n::t!("document.schema_viz.edit.review.group_by"))
            .child(switch)
            .child(close)
    }

    fn render_review_body(&self, ready: &ReviewReady, cx: &mut Context<Self>) -> Stateful<Div> {
        let theme = cx.theme().clone();
        let model = &ready.model;
        let grouping = self.review.grouping;
        let order = display_order(model, grouping);
        let cursor_row = order
            .get(self.review.cursor)
            .copied()
            .filter(|_| self.review.focused);

        let mut children: Vec<AnyElement> = Vec::new();
        let pending_scroll = self.review.take_scroll();
        let mut scroll_child = None;

        if let Some(Blocked::Changeset(refusal)) = ready.blocked()
            && !refusal.is_empty()
        {
            children.push(render_changeset_refusal(&refusal, &|text| {
                self.diagram_text(text)
            }));
        }

        if let Some(report) = &self.review.failure {
            children.push(render_apply_failure(report, &|text| {
                self.diagram_text(text)
            }));
        }

        if let Some(Blocked::Unsupported { .. }) = ready.blocked() {
            children.push(render_unsupported_callout());
        }

        children.push(
            div()
                .id("schema-review-note")
                .debug_selector(|| "schema-review-note".to_string())
                .pb(Spacing::XS)
                .whitespace_nowrap()
                .truncate()
                .child(dbflux_i18n::t!("document.schema_viz.edit.review.note"))
                .into_any_element(),
        );

        if model.is_empty() {
            children.push(
                div()
                    .child(dbflux_i18n::t!("document.schema_viz.edit.bar.no_pending"))
                    .into_any_element(),
            );
        }

        let mut push_row =
            |children: &mut Vec<AnyElement>, index: usize, cx: &mut Context<Self>| {
                let row = model.rows().get(index);
                let wanted = match &pending_scroll {
                    Some(ReviewScroll::Cursor) => Some(index) == cursor_row,
                    Some(ReviewScroll::PlanOf(table)) => {
                        row.is_some_and(|row| row.driver_plan.is_some() && &row.table == table)
                    }
                    None => false,
                };
                if wanted && scroll_child.is_none() {
                    scroll_child = Some(children.len());
                }
                children.push(
                    self.render_review_row(index, model, Some(index) == cursor_row, cx)
                        .into_any_element(),
                );
            };
        match grouping {
            ReviewGrouping::ApplyOrder => {
                for index in 0..model.rows().len() {
                    push_row(&mut children, index, cx);
                }
            }
            ReviewGrouping::Table => {
                for group in model.groups() {
                    children.push(self.render_review_group_header(&group, model, cx));
                    for index in group.rows {
                        push_row(&mut children, index, cx);
                    }
                }
            }
        }
        if let Some(child) = scroll_child {
            self.review.scroll.scroll_to_item(child);
        }

        div()
            .id("schema-review-rows")
            .debug_selector(|| "schema-review-rows".to_string())
            .flex_initial()
            .min_h_0()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .px(DocumentMetrics::PADDING_X)
            .py(Spacing::SM)
            .overflow_y_scroll()
            .track_scroll(&self.review.scroll)
            .bg(theme.background)
            .children(children)
    }

    fn render_review_group_header(
        &self,
        group: &ReviewGroup,
        model: &ReviewModel,
        cx: &App,
    ) -> AnyElement {
        let theme = cx.theme();
        let refused = group
            .rows
            .iter()
            .filter(|index| {
                model
                    .rows()
                    .get(**index)
                    .is_some_and(|row| row.refusal.is_some())
            })
            .count();
        let changes = crate::labels::schema_review_changes(group.rows.len());
        let count = if refused == 0 {
            changes
        } else {
            dbflux_i18n::t!(
                "document.schema_viz.edit.review.group_unsupported",
                changes = changes,
                unsupported = dbflux_i18n::t!(
                    "document.schema_viz.edit.review.unsupported",
                    count = refused
                )
            )
        };
        let name = model.table_label(&group.table);

        div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .pt(Spacing::SM)
            .text_color(ChromeColors::strong(theme))
            .child(
                Icon::new(AppIcon::Table)
                    .size(SchemaMetrics::HEADER_ICON)
                    .color(theme.muted_foreground),
            )
            .child(
                div()
                    .font_family(dbflux_components::fonts::editor_family(cx))
                    .font_weight(FontWeight::BOLD)
                    .child(name),
            )
            .when_some(group.whole_table, |header, whole| {
                let (label, color) = match whole {
                    WholeTable::Create => (
                        dbflux_i18n::t!("document.schema_viz.edit.review.new_table"),
                        theme.success,
                    ),
                    WholeTable::Drop => (
                        dbflux_i18n::t!("document.schema_viz.edit.review.drop_table"),
                        theme.danger,
                    ),
                };
                header.child(marker_chip(label, color))
            })
            .child(div().text_color(theme.muted_foreground).child(count))
            .into_any_element()
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_review_row(
        &self,
        index: usize,
        model: &ReviewModel,
        at_cursor: bool,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let theme = cx.theme().clone();
        let Some(row) = model.rows().get(index) else {
            return div().id(SharedString::from(format!("schema-review-row-{index}")));
        };
        let ReviewRow {
            description,
            statements,
            refusal,
            ..
        } = row;

        let family = dbflux_components::fonts::editor_family(cx);
        let number = row
            .order
            .map_or_else(|| "—".to_string(), |order| order.to_string());
        let badge = if refusal.is_some() {
            Badge::new(
                dbflux_i18n::t!("document.schema_diff.status.unsupported"),
                BadgeTone::Neutral,
            )
        } else {
            Badge::new(row.badge().label(), badge_tone(row.badge()))
        };

        let ddl = statements.iter().map(|statement| {
            div()
                .font_family(family.clone())
                .text_size(SchemaMetrics::ROW_FONT)
                .text_color(theme.muted_foreground)
                .whitespace_nowrap()
                .truncate()
                .child(single_line(&terminated(statement)))
        });

        let plan = row
            .driver_plan
            .as_ref()
            .map(|steps| self.render_driver_plan(index, model, row, steps, cx));

        let notes = div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .when(row.kind == RowKind::Dependent, |notes| {
                notes.child(
                    div()
                        .text_color(theme.muted_foreground)
                        .child(dbflux_i18n::t!(
                            "document.schema_viz.edit.review.dependent.why"
                        )),
                )
            })
            .when(row.shares_rebuild, |notes| {
                notes.child(dbflux_i18n::t!(
                    "document.schema_viz.edit.review.rebuild_shared"
                ))
            })
            .children(
                row.notes
                    .iter()
                    .map(|note| div().text_color(theme.muted_foreground).child(note.clone())),
            )
            .when_some(refusal.clone(), |notes, reason| {
                notes.child(
                    div()
                        .text_color(theme.danger)
                        .child(sentence(&self.diagram_text(&reason))),
                )
            });

        let hover = theme.secondary;
        div()
            .id(SharedString::from(format!("schema-review-row-{index}")))
            .debug_selector(move || format!("schema-review-row-{index}"))
            .relative()
            .flex()
            .gap(Spacing::SM)
            .py(Spacing::XS)
            // The cursor bar sits in the left padding, clear of the number.
            .pl(Spacing::MD)
            .pr(Spacing::XS)
            .cursor_pointer()
            .hover(move |row| row.bg(hover))
            .when(at_cursor, |row| {
                row.bg(theme.accent).child(
                    div()
                        .id("schema-review-cursor")
                        .debug_selector(|| "schema-review-cursor".to_string())
                        .absolute()
                        .left_0()
                        .top_0()
                        .bottom_0()
                        .w(Spacing::XXS)
                        .bg(ChromeColors::tint(&theme)),
                )
            })
            .on_click(cx.listener(move |this, _, _, cx| this.jump_to_review_row(index, cx)))
            .child(
                div()
                    .debug_selector(move || format!("schema-review-number-{index}"))
                    .flex_shrink_0()
                    .w(SchemaMetrics::ZOOM_WIDTH / 2.0)
                    .font_family(family.clone())
                    .text_color(theme.muted_foreground)
                    .child(number),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .gap(Spacing::XS)
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap(Spacing::SM)
                            .child(badge)
                            .child(Text::body(description.clone()))
                            .when(row.kind == RowKind::Dependent, |line| {
                                line.child(marker_chip(
                                    dbflux_i18n::t!(
                                        "document.schema_viz.edit.review.dependent.badge"
                                    ),
                                    theme.muted_foreground,
                                ))
                            }),
                    )
                    .children(ddl)
                    .children(plan)
                    .child(notes),
            )
    }

    /// What a row says about a table the driver rebuilds itself: one line,
    /// and the driver's illustrative steps behind a toggle, closed until the
    /// user asks for them.
    fn render_driver_plan(
        &self,
        index: usize,
        model: &ReviewModel,
        row: &ReviewRow,
        steps: &[String],
        cx: &mut Context<Self>,
    ) -> Div {
        let theme = cx.theme().clone();
        let family = dbflux_components::fonts::editor_family(cx);
        let open = self.review.plan_is_open(&row.table);
        let table = row.table.clone();

        let toggle = Button::new(
            format!("schema-review-plan-{index}"),
            if open {
                dbflux_i18n::t!("document.schema_viz.edit.review.driver_plan.hide")
            } else {
                dbflux_i18n::t!("document.schema_viz.edit.review.driver_plan.show")
            },
        )
        .icon(if open {
            AppIcon::ChevronDown
        } else {
            AppIcon::ChevronRight
        })
        .tab_stop(false)
        .on_click(cx.listener(move |this, _, _, cx| {
            // The row jumps to its change on a click; the toggle is not part
            // of that click.
            cx.stop_propagation();
            this.toggle_driver_plan(&table, cx);
        }));
        let toggle = div()
            .debug_selector(move || format!("schema-review-plan-toggle-{index}"))
            .flex_shrink_0()
            .child(toggle);

        div()
            .flex()
            .flex_col()
            .gap(Spacing::XS)
            .child(
                div()
                    .id(SharedString::from(format!(
                        "schema-review-plan-line-{index}"
                    )))
                    .debug_selector(move || format!("schema-review-plan-line-{index}"))
                    .flex()
                    .items_center()
                    .gap(Spacing::SM)
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_color(theme.muted_foreground)
                            .child(driver_plan_summary(
                                &model.table_label(&row.table),
                                steps.len(),
                            )),
                    )
                    .child(toggle),
            )
            .when(open && !row.driver_plan_notes.is_empty(), |plan| {
                plan.child(
                    div()
                        .debug_selector(move || format!("schema-review-plan-notes-{index}"))
                        .flex()
                        .flex_col()
                        .text_color(theme.muted_foreground)
                        .children(
                            row.driver_plan_notes
                                .iter()
                                .map(|note| div().child(note.clone())),
                        ),
                )
            })
            .when(open, |plan| {
                plan.child(
                    div()
                        .id(SharedString::from(format!(
                            "schema-review-plan-steps-{index}"
                        )))
                        .debug_selector(move || format!("schema-review-plan-steps-{index}"))
                        .flex()
                        .flex_col()
                        .children(steps.iter().map(|step| {
                            div()
                                .font_family(family.clone())
                                .text_size(SchemaMetrics::ROW_FONT)
                                .text_color(theme.muted_foreground)
                                .whitespace_nowrap()
                                .truncate()
                                .child(single_line(step))
                        })),
                )
            })
    }

    fn render_review_footer(&self, ready: &ReviewReady, cx: &mut Context<Self>) -> Stateful<Div> {
        let theme = cx.theme().clone();
        let model = &ready.model;
        let blocked = ready.blocked();
        let applying = self.review.is_applying();
        let destructive = model.destructive_count();

        // One line: what happens if a statement fails and, next to it, how
        // many changes ask for confirmation. The driver's own notes sit under
        // the rows they belong to.
        let (note, color) = if applying {
            (
                dbflux_i18n::t!(
                    "document.schema_viz.edit.review.applying",
                    count = ready.statement_count
                ),
                theme.muted_foreground,
            )
        } else if let Some(blocked) = &blocked {
            // The refusal is the callout in the body; the footer keeps one
            // muted line and the button's tooltip.
            let text = match blocked {
                Blocked::Changeset(reason) if reason.is_empty() => {
                    blocked_text(blocked, &|text| self.diagram_text(text))
                }
                _ => dbflux_i18n::t!("document.schema_viz.edit.review.blocked.footer"),
            };
            (text, theme.muted_foreground)
        } else {
            let atomic = if ready.atomic {
                dbflux_i18n::t!("document.schema_viz.edit.review.atomic")
            } else {
                dbflux_i18n::t!("document.schema_viz.edit.review.not_atomic")
            };
            let text = if destructive > 0 {
                format!(
                    "{atomic} · {}",
                    crate::labels::schema_review_destructive(destructive)
                )
            } else {
                atomic
            };
            (text, theme.muted_foreground)
        };

        let mut apply = Button::new(
            "schema-review-apply",
            dbflux_i18n::t!("document.schema_viz.edit.review.apply"),
        )
        .primary()
        .tab_stop(false);
        if let Some(hint) = shortcut_label(ContextId::SchemaViz, Command::SchemaReviewChanges) {
            apply = apply.kbd(hint);
        }
        let apply = match (&blocked, applying) {
            (_, true) => apply.disabled(true),
            (Some(blocked), false) => apply
                .disabled(true)
                .tooltip(blocked_text(blocked, &|text| self.diagram_text(text))),
            (None, false) => apply.on_click(cx.listener(|this, _, window, cx| {
                this.request_review_apply(window, cx);
            })),
        };

        div()
            .id("schema-review-footer")
            .debug_selector(|| "schema-review-footer".to_string())
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(DocumentMetrics::GAP)
            .w_full()
            .px(DocumentMetrics::PADDING_X)
            .py(Spacing::SM)
            .border_t_1()
            .border_color(theme.border)
            .child(
                div()
                    .id("schema-review-footer-note")
                    .debug_selector(|| "schema-review-footer-note".to_string())
                    .flex_1()
                    .min_w_0()
                    .whitespace_nowrap()
                    .truncate()
                    .text_color(color)
                    .child(note),
            )
            .child(apply)
    }
}

#[cfg(test)]
mod tests {
    use super::refusal_body;
    use crate::schema_viz::edit::review::text::without_schema_prefix;

    #[test]
    fn the_refusal_is_a_sentence_from_the_driver_without_the_schema() {
        let body = refusal_body(
            "main.orders can't be altered as requested: SQLite cannot rebuild a table with a CHECK on main.orders",
            &|text| without_schema_prefix(text, "main"),
        );
        assert_eq!(
            body,
            "Orders can't be altered as requested: SQLite cannot rebuild a table with a CHECK on orders. The driver refused part of this changeset. Nothing was run."
        );
        assert!(!body.contains("main."), "{body}");
        assert!(
            !body.contains("database"),
            "the driver refused it, not the database: {body}"
        );
    }
}
