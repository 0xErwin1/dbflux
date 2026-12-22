//! Drawing of the machine half of the approvals view (05): the merged list
//! rows and source chips, and the detail of a call a machine holds.

use dbflux_components::controls::{Button, ButtonVariant, Input};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{
    Badge, BadgeTone, BannerBlock, BannerVariant, Icon, Status, StatusIndicator, Text,
};
use dbflux_components::tokens::{ApprovalsMetrics, ChromeColors, DocumentMetrics, TreeMetrics};
use dbflux_core::keymap_types::{Command, ContextId};
use dbflux_machine_link::Decision;
use dbflux_ui_base::keymap::shortcut_label;
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::scroll::ScrollableElement;

use super::{DetailState, MachineSource, MergedRow, Note, Origin, RowKey, SourceFilter};
use crate::governance::McpApprovalsView;

/// `5 s`, `4 min`, `2 h`: how long ago, in the largest whole unit.
fn age_text(milliseconds: i64) -> String {
    let seconds = (milliseconds.max(0) / 1_000) as u64;
    let (key, count) = match seconds {
        0..=59 => ("machines.age.seconds", seconds),
        60..=3_599 => ("machines.age.minutes", seconds / 60),
        3_600..=86_399 => ("machines.age.hours", seconds / 3_600),
        _ => ("machines.age.days", seconds / 86_400),
    };
    dbflux_i18n::t!(key, count = count)
}

impl McpApprovalsView {
    fn row_element_id(key: &RowKey) -> SharedString {
        match key {
            RowKey::Local(id) => SharedString::from(format!("pending-{id}")),
            RowKey::Machine {
                machine_id,
                pending_id,
            } => SharedString::from(format!("pending-{machine_id}-{pending_id}")),
        }
    }

    /// One row of the merged list: the tool and its classification, where
    /// the call waits, what it targets and who asked.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(in crate::governance) fn render_merged_row(
        &self,
        row: &MergedRow,
        now_ms: i64,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);
        let is_selected = self.selected_key().as_ref() == Some(&row.key);
        let hover = theme.list_hover;
        let key = row.key.clone();
        let (muted, warning) = (theme.muted_foreground, theme.warning);

        let classification = super::classification_of(&row.classification);
        let badge = match classification {
            Some(classification) => Badge::new(
                Self::classification_display(classification),
                Self::classification_tone(classification),
            ),
            None => Badge::new(row.classification.clone(), BadgeTone::Neutral),
        };

        let origin_tag =
            div()
                .flex()
                .items_center()
                .gap(ApprovalsMetrics::VALUE_ICON_GAP)
                .text_size(ApprovalsMetrics::META_FONT)
                .text_color(if row.stale { warning } else { muted })
                .child(
                    Icon::new(if row.machine_name.is_some() {
                        AppIcon::Server
                    } else {
                        AppIcon::Laptop
                    })
                    .size(ApprovalsMetrics::VALUE_ICON)
                    .color(if row.stale { warning } else { tint }),
                )
                .child(row.machine_name.clone().unwrap_or_else(|| {
                    dbflux_i18n::t!("document.governance.machine.this_computer")
                }));

        let timing = if row.stale {
            dbflux_i18n::t!(
                "document.governance.machine.last_seen",
                ago = age_text(now_ms - row.created_at_epoch_ms)
            )
        } else if row.fresh {
            dbflux_i18n::t!(
                "document.governance.machine.arrived",
                ago = age_text(now_ms - row.created_at_epoch_ms)
            )
        } else {
            Self::waiting_label(row.created_at_epoch_ms, now_ms)
        };

        div()
            .id(Self::row_element_id(&row.key))
            .relative()
            .flex()
            .flex_col()
            .gap(ApprovalsMetrics::ROW_GAP)
            .px(ApprovalsMetrics::LIST_PADDING_X)
            .py(ApprovalsMetrics::LIST_PADDING_Y)
            .border_b_1()
            .border_color(theme.table_row_border)
            .cursor_pointer()
            .when(is_selected, |row| {
                row.bg(tint.opacity(ApprovalsMetrics::SELECTED_ALPHA))
                    .child(
                        div()
                            .absolute()
                            .left_0()
                            .top_0()
                            .bottom_0()
                            .w(TreeMetrics::SELECTION_BAR)
                            .bg(tint),
                    )
            })
            .when(!is_selected, |row| row.hover(move |row| row.bg(hover)))
            .on_click(cx.listener(move |this, _, window, cx| {
                this.select_key(&key, cx);
                this.focus_handle.focus(window, cx);
                cx.notify();
            }))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(DocumentMetrics::GAP)
                    .child(
                        Icon::new(AppIcon::Bot)
                            .size(ApprovalsMetrics::ROW_ICON)
                            .color(tint),
                    )
                    .child(
                        Self::pending_tool_text(row.tool_id.clone())
                            .color(ChromeColors::strong(theme))
                            .font_weight(FontWeight::BOLD),
                    )
                    .child(div().flex_1())
                    .when(row.fresh, |line| {
                        line.child(Badge::new(
                            dbflux_i18n::t!("document.governance.machine.new"),
                            BadgeTone::Accent,
                        ))
                    })
                    .child(badge),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(DocumentMetrics::GAP)
                    .child(origin_tag)
                    .child(
                        div()
                            .min_w_0()
                            .truncate()
                            .font_family(dbflux_components::fonts::editor_family(cx))
                            .text_size(DocumentMetrics::TABLE_META_FONT)
                            .text_color(theme.foreground)
                            .child(format!("· {}", row.connection)),
                    )
                    .when_some(row.environment.clone(), |line, environment| {
                        line.child(super::detail::environment_tag(&environment))
                    }),
            )
            .child(
                div()
                    .text_size(ApprovalsMetrics::META_FONT)
                    .text_color(theme.muted_foreground)
                    .truncate()
                    .child(format!("{} · {timing}", row.actor)),
            )
    }

    /// The chips that narrow the list to one source. Each carries the state
    /// of its link: a green diamond while the source answers, a warning
    /// triangle when a machine cannot be reached.
    pub(in crate::governance) fn render_source_chips(
        &self,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);
        let (muted, danger, hover) = (theme.muted_foreground, theme.danger, theme.list_hover);
        let strong = ChromeColors::strong(theme);
        let chip =
            |id: SharedString, label: String, active: bool, up: bool, filter: SourceFilter| {
                let mark: AnyElement = if up {
                    StatusIndicator::new(Status::Connected).into_any_element()
                } else {
                    Icon::new(AppIcon::TriangleAlert)
                        .size(ApprovalsMetrics::VALUE_ICON)
                        .color(danger)
                        .into_any_element()
                };
                div()
                    .id(id)
                    .role(Role::Button)
                    .aria_label(label.clone())
                    .flex()
                    .items_center()
                    .gap(ApprovalsMetrics::VALUE_ICON_GAP)
                    .px(ApprovalsMetrics::HINT_GAP)
                    .py(ApprovalsMetrics::HINT_GAP)
                    .cursor_pointer()
                    .text_size(ApprovalsMetrics::META_FONT)
                    .text_color(match (up, active) {
                        (false, _) => danger,
                        (true, true) => strong,
                        (true, false) => muted,
                    })
                    .when(active, |chip| {
                        chip.bg(tint.opacity(ApprovalsMetrics::SELECTED_ALPHA))
                    })
                    .when(!active, |chip| chip.hover(move |chip| chip.bg(hover)))
                    .child(mark)
                    .child(label)
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.set_filter(filter.clone(), cx);
                    }))
                    .into_any_element()
            };

        let mut chips = vec![chip(
            SharedString::from("approvals-filter-local"),
            dbflux_i18n::t!("document.governance.machine.this_computer"),
            self.machines.filter == SourceFilter::Only(Origin::ThisComputer),
            true,
            SourceFilter::Only(Origin::ThisComputer),
        )];
        for source in &self.machines.sources {
            let label = if source.reachable() {
                source.name.clone()
            } else {
                dbflux_i18n::t!(
                    "document.governance.machine.chip_unreachable",
                    machine = source.name.clone()
                )
            };
            let filter = SourceFilter::Only(Origin::Machine {
                id: source.id.clone(),
            });
            chips.push(chip(
                SharedString::from(format!("approvals-filter-{}", source.id)),
                label,
                self.machines.filter == filter,
                source.reachable(),
                filter,
            ));
        }
        div()
            .flex()
            .flex_wrap()
            .gap(ApprovalsMetrics::LIST_PADDING_Y)
            .px(ApprovalsMetrics::LIST_PADDING_X)
            .pb(ApprovalsMetrics::LIST_PADDING_Y)
            .children(chips)
    }

    /// The count line over the list: how many wait, and which machine is out
    /// of reach.
    pub(in crate::governance) fn pending_header_text(&self, count: usize) -> String {
        let down: Vec<&MachineSource> = self
            .machines
            .sources
            .iter()
            .filter(|source| !source.reachable())
            .collect();
        match down.as_slice() {
            [] => dbflux_i18n::t!("document.governance.pending_count", count = count),
            [only] => dbflux_i18n::t!(
                "document.governance.machine.pending_one_down",
                count = count,
                machine = only.name.clone()
            ),
            many => dbflux_i18n::t!(
                "document.governance.machine.pending_many_down",
                count = count,
                machines = many.len()
            ),
        }
    }

    /// What the chip under the title says: the list is live, not polled.
    pub(in crate::governance) fn live_text(&self) -> Option<String> {
        let count = self.machines.linked();
        (count > 0).then(|| {
            if count == 1 {
                dbflux_i18n::t!("document.governance.machine.live_one")
            } else {
                dbflux_i18n::t!("document.governance.machine.live_other", count = count)
            }
        })
    }

    /// The detail of the selected call of a machine.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(in crate::governance) fn render_machine_detail(
        &self,
        now_ms: i64,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let _ = now_ms;
        let Some(source) = self.machines.selected_source() else {
            return div().into_any_element();
        };
        let Some(pending_id) = self.machines.selected_pending_id() else {
            return div().into_any_element();
        };
        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);
        let machine = source.name.clone();
        let note = source.notes.get(pending_id).cloned();
        let summary = source
            .book
            .items()
            .iter()
            .find(|item| item.pending_id == pending_id)
            .cloned();
        let state = source.details.get(pending_id);
        let tool = match (&summary, state) {
            (Some(summary), _) => summary.tool_id.clone(),
            (None, Some(DetailState::Loaded(detail))) => detail.approval.tool_id.clone(),
            _ => String::new(),
        };

        let (status_text, status_tone) = match &note {
            Some(Note::NotAudited { decision, .. }) => (
                match decision {
                    Decision::Approve => {
                        dbflux_i18n::t!("document.governance.machine.status_approved")
                    }
                    Decision::Reject => {
                        dbflux_i18n::t!("document.governance.machine.status_rejected")
                    }
                },
                BadgeTone::Warning,
            ),
            Some(Note::Gone) => (
                dbflux_i18n::t!("document.governance.machine.status_elsewhere"),
                BadgeTone::Neutral,
            ),
            None => (
                dbflux_i18n::t!("document.governance.status.pending"),
                BadgeTone::Accent,
            ),
        };

        let banner: Option<AnyElement> = match (&note, &source.reach) {
            (Some(Note::NotAudited { decision, message }), _) => {
                let body_key = match decision {
                    Decision::Approve => "document.governance.machine.not_audited_approve",
                    Decision::Reject => "document.governance.machine.not_audited_reject",
                };
                Some(
                    BannerBlock::new(
                        BannerVariant::Warning,
                        dbflux_i18n::t!("document.governance.machine.not_audited_title"),
                    )
                    .id("approval-not-audited")
                    .with_body(format!(
                        "{} {message}",
                        dbflux_i18n::t!(body_key, machine = machine.clone(), tool = tool.clone())
                    ))
                    .with_pre(dbflux_i18n::t!(
                        "document.governance.machine.not_audited_note",
                        machine = machine.clone()
                    ))
                    .into_any_element(),
                )
            }
            (Some(Note::Gone), _) => Some(
                BannerBlock::new(
                    BannerVariant::Info,
                    dbflux_i18n::t!("document.governance.machine.gone_title"),
                )
                .id("approval-gone")
                .with_body(dbflux_i18n::t!(
                    "document.governance.machine.gone_body",
                    tool = tool.clone(),
                    machine = machine.clone()
                ))
                .into_any_element(),
            ),
            (None, super::Reach::Down { detail, .. }) => Some(
                BannerBlock::new(
                    BannerVariant::Warning,
                    dbflux_i18n::t!(
                        "document.governance.machine.unreachable_title",
                        machine = machine.clone()
                    ),
                )
                .id("approval-machine-unreachable")
                .with_body(dbflux_i18n::t!(
                    "document.governance.machine.unreachable_body",
                    detail = detail.clone(),
                    machine = machine.clone()
                ))
                .into_any_element(),
            ),
            (None, super::Reach::Connected { .. }) => None,
        };

        let body: AnyElement = match state {
            Some(DetailState::Loaded(detail)) => self.machine_detail_body(source, detail, cx),
            Some(DetailState::Failed(error)) => BannerBlock::new(
                BannerVariant::Danger,
                dbflux_i18n::t!(
                    "document.governance.machine.detail_failed",
                    machine = machine.clone()
                ),
            )
            .with_pre(error.clone())
            .into_any_element(),
            Some(DetailState::Loading) | None => Text::caption(dbflux_i18n::t!(
                "document.governance.machine.detail_loading",
                machine = machine.clone()
            ))
            .into_any_element(),
        };

        let decidable =
            source.reachable() && note.is_none() && matches!(state, Some(DetailState::Loaded(_)));
        let exec = pending_id.to_string();

        div()
            .flex_1()
            .min_w_0()
            .h_full()
            .flex()
            .flex_col()
            .child(
                div()
                    .flex()
                    .flex_shrink_0()
                    .items_center()
                    .gap(ApprovalsMetrics::TITLE_GAP)
                    .h(ApprovalsMetrics::TITLE_HEIGHT)
                    .px(ApprovalsMetrics::DETAIL_PADDING_X)
                    .border_b_1()
                    .border_color(theme.border)
                    .child(
                        Icon::new(AppIcon::Bot)
                            .size(ApprovalsMetrics::TITLE_ICON)
                            .color(tint),
                    )
                    .child(
                        div()
                            .font_family(dbflux_components::fonts::editor_family(cx))
                            .text_size(ApprovalsMetrics::TITLE_FONT)
                            .font_weight(FontWeight::BOLD)
                            .text_color(ChromeColors::strong(theme))
                            .child(tool),
                    )
                    .child(Badge::new(status_text, status_tone))
                    .child(div().flex_1())
                    .child(
                        div()
                            .font_family(dbflux_components::fonts::editor_family(cx))
                            .text_size(ApprovalsMetrics::META_FONT)
                            .text_color(theme.muted_foreground)
                            .child(dbflux_i18n::t!("document.governance.exec_id", id = exec)),
                    ),
            )
            .child(
                div()
                    .id("mcp-approval-detail")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scrollbar()
                    .flex()
                    .flex_col()
                    .gap(ApprovalsMetrics::SECTION_GAP)
                    .px(ApprovalsMetrics::DETAIL_PADDING_X)
                    .py(ApprovalsMetrics::SECTION_GAP)
                    .when_some(banner, |detail, banner| detail.child(banner))
                    .child(body),
            )
            .child(self.render_decision_footer(decidable, true, cx))
            .into_any_element()
    }

    /// The reason field and the decision buttons, shared by the call of this
    /// computer and the call of a machine. A machine's call adds the line
    /// that says what Approve does there.
    pub(in crate::governance) fn render_decision_footer(
        &self,
        enabled: bool,
        machine_call: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let theme = cx.theme();
        let approve_label = if machine_call {
            dbflux_i18n::t!("document.governance.machine.approve")
        } else {
            dbflux_i18n::t!("document.governance.approve")
        };
        div()
            .flex()
            .flex_col()
            .flex_shrink_0()
            .border_t_1()
            .border_color(theme.border)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap(ApprovalsMetrics::TITLE_GAP)
                    .px(ApprovalsMetrics::DETAIL_PADDING_X)
                    .py(ApprovalsMetrics::FOOTER_PADDING_Y)
                    .child(
                        div().flex_1().min_w_0().child(
                            Input::new(&self.reject_reason)
                                .id("approval-reject-reason")
                                .w_full()
                                .placeholder(dbflux_i18n::t!(
                                    "document.governance.reject_reason_placeholder"
                                ))
                                .prefix(
                                    Icon::new(AppIcon::Pencil)
                                        .size(ApprovalsMetrics::VALUE_ICON)
                                        .color(theme.muted_foreground),
                                ),
                        ),
                    )
                    .child(
                        Button::new(
                            "mcp-approval-reject",
                            dbflux_i18n::t!("document.governance.reject"),
                        )
                        .danger()
                        .icon(AppIcon::CircleX)
                        .disabled(!enabled)
                        .when_some(
                            shortcut_label(ContextId::McpApprovals, Command::RejectExecution),
                            |button, keys| button.kbd(keys),
                        )
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.reject_selected(window, cx);
                        })),
                    )
                    .child(
                        Button::new("mcp-approval-approve", approve_label)
                            .variant(ButtonVariant::Primary)
                            .icon(AppIcon::Check)
                            .disabled(!enabled)
                            .when_some(
                                shortcut_label(ContextId::McpApprovals, Command::ApproveExecution),
                                |button, keys| button.kbd(keys),
                            )
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.approve_selected(window, cx);
                            })),
                    ),
            )
            .when(machine_call, |footer| {
                footer.child(
                    div()
                        .flex()
                        .justify_end()
                        .px(ApprovalsMetrics::DETAIL_PADDING_X)
                        .pb(ApprovalsMetrics::FOOTER_PADDING_Y)
                        .text_size(ApprovalsMetrics::META_FONT)
                        .text_color(theme.muted_foreground)
                        .child(dbflux_i18n::t!("document.governance.machine.approve_hint")),
                )
            })
    }
}
