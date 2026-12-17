//! What a linked machine did to a result, said where the result is read.
//!
//! The machine, not the editor, decides how many rows of one result it keeps:
//! it stops at a row or byte cap, and it may be unable to keep the pages past
//! the first. Each of those is a notice in the result's footer, and the
//! footer also says which rows are being fetched while the next page loads.
//! Everything here reads the notes the connection put on the result
//! (`metadata_extra`), so a result a local connection produced says nothing
//! about a machine.

use dbflux_components::components::data_table::ROW_NUMBER_WIDTH;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{BannerBlock, BannerVariant, Icon};
use dbflux_components::tokens::{Radii, Spacing, ui};
use dbflux_driver_remote::{
    CURSOR_UNAVAILABLE_KEY, HARD_CAP_CAUSE_KEY, HARD_CAP_ROWS_KEY, MACHINE_KEY, MAX_RETAINED_BYTES,
};
use gpui::prelude::*;
use gpui::{AnyElement, App, Context, SharedString, div, px};
use gpui_component::ActiveTheme;

use super::DataGridPanel;

/// What the machine did to the result in view, with its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RemoteResultNotice {
    /// The machine stopped at its row cap, or its database stopped the result
    /// there.
    StoppedAtRows { machine: String, rows: u64 },
    /// The machine stopped at its byte cap, before the row cap.
    StoppedAtBytes { machine: String },
    /// The rows past the first page are gone.
    FirstPageOnly {
        machine: String,
        rows: usize,
        reason: String,
    },
}

impl RemoteResultNotice {
    pub(super) fn text(&self) -> String {
        match self {
            Self::StoppedAtRows { machine, rows } => dbflux_i18n::t!(
                "machines.result.footer.stopped_at_rows",
                machine = machine.clone(),
                rows = group_thousands(*rows)
            ),
            Self::StoppedAtBytes { machine } => dbflux_i18n::t!(
                "machines.result.footer.stopped_at_bytes",
                machine = machine.clone(),
                size = format!("{} MiB", MAX_RETAINED_BYTES / (1024 * 1024))
            ),
            Self::FirstPageOnly {
                machine,
                rows,
                reason,
            } => dbflux_i18n::t!(
                "machines.result.footer.first_page_only",
                machine = machine.clone(),
                rows = group_thousands(*rows as u64),
                reason = reason.replace('_', " ")
            ),
        }
    }

    fn id(&self) -> &'static str {
        match self {
            Self::StoppedAtRows { .. } | Self::StoppedAtBytes { .. } => "result-footer-hard-cap",
            Self::FirstPageOnly { .. } => "result-footer-first-page-only",
        }
    }
}

/// How many placeholder rows the loading state draws.
const SKELETON_ROWS: usize = 3;

/// How much of its column each placeholder bar fills, so the rows do not read
/// as one repeated shape.
const SKELETON_FILL: [f32; 3] = [0.7, 0.5, 0.85];

/// `10000` as `10,000`: the footer groups digits the way the artboard does.
fn group_thousands(value: u64) -> String {
    let digits = value.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

impl DataGridPanel {
    /// The machine this result came from, when a linked machine produced it.
    pub(super) fn result_machine(&self) -> Option<String> {
        self.result
            .metadata_extra
            .as_ref()?
            .get(MACHINE_KEY)?
            .as_str()
            .map(str::to_string)
    }

    /// What the machine did to this result, if it did something.
    ///
    /// The cause is what the machine reported: a cut counts as a byte cut only
    /// when it says `bytes`.
    pub(super) fn remote_result_notice(&self) -> Option<RemoteResultNotice> {
        let extra = self.result.metadata_extra.as_ref()?;
        let machine = self.result_machine()?;

        if let Some(rows) = extra.get(HARD_CAP_ROWS_KEY).and_then(|rows| rows.as_u64()) {
            let by_bytes = extra
                .get(HARD_CAP_CAUSE_KEY)
                .and_then(|cause| cause.as_str())
                == Some("bytes");
            return Some(if by_bytes {
                RemoteResultNotice::StoppedAtBytes { machine }
            } else {
                RemoteResultNotice::StoppedAtRows { machine, rows }
            });
        }

        let reason = extra
            .get(CURSOR_UNAVAILABLE_KEY)
            .and_then(|reason| reason.as_str())?;
        Some(RemoteResultNotice::FirstPageOnly {
            machine,
            rows: self.result.rows.len(),
            reason: reason.to_string(),
        })
    }

    /// The notice as the footer draws it: the warning banner, in the middle.
    pub(super) fn render_remote_result_notice(&self) -> Option<AnyElement> {
        let notice = self.remote_result_notice()?;

        Some(
            div()
                .flex()
                .flex_initial()
                .min_w_0()
                .overflow_hidden()
                .justify_center()
                .child(BannerBlock::new(BannerVariant::Warning, notice.text()).id(notice.id()))
                .into_any_element(),
        )
    }

    /// The rows being fetched, while the next page of a machine's result
    /// loads: the loader and the range, from the machine.
    pub(super) fn remote_next_rows_label(&self, cx: &App) -> Option<String> {
        if !self.limited_rows.loading_next {
            return None;
        }
        let machine = self.result_machine()?;
        let loaded = self.loaded_row_count() as u64;
        let step = self.app_state.read(cx).general_settings().editor_row_limit as u64;

        Some(dbflux_i18n::t!(
            "machines.result.footer.loading_rows",
            machine = machine,
            from = group_thousands(loaded + 1),
            to = group_thousands(loaded + step.max(1))
        ))
    }

    /// The rows the next page will fill, as bars the width of the columns
    /// they will fill, under the last loaded row. Only a machine's result
    /// shows them, and only while its next page loads.
    pub(super) fn render_remote_loading_rows(&self, cx: &Context<Self>) -> Option<AnyElement> {
        if !self.limited_rows.loading_next || self.result_machine().is_none() {
            return None;
        }
        let widths: Vec<f32> = self
            .grid_table
            .table_state
            .as_ref()
            .map(|state| state.read(cx).column_widths().to_vec())
            .unwrap_or_default();
        let fill = cx.theme().secondary;
        let bar = move |width: f32| div().h(ui(10.0)).w(px(width)).rounded(Radii::SM).bg(fill);

        let rows = (0..SKELETON_ROWS).map(|row| {
            div()
                .flex()
                .items_center()
                .h(ui(29.0))
                .child(
                    div()
                        .flex()
                        .flex_none()
                        .justify_end()
                        .pr(Spacing::MD)
                        .w(ROW_NUMBER_WIDTH)
                        .child(bar(22.0)),
                )
                .children(widths.iter().map(move |width| {
                    let inner = (width - 24.0).max(8.0);
                    let fill = SKELETON_FILL.get(row).copied().unwrap_or(0.7);
                    div()
                        .flex_none()
                        .px(Spacing::MD)
                        .w(px(*width))
                        .child(bar(inner * fill))
                }))
        });

        Some(
            div()
                .id("result-loading-rows")
                .debug_selector(|| "result-loading-rows".to_string())
                .flex()
                .flex_col()
                .flex_none()
                .overflow_hidden()
                .children(rows)
                .into_any_element(),
        )
    }

    pub(super) fn render_remote_next_rows(&self, label: String, cx: &Context<Self>) -> AnyElement {
        div()
            .id("result-footer-loading-rows")
            .debug_selector(|| "result-footer-loading-rows".to_string())
            .flex()
            .flex_initial()
            .min_w_0()
            .items_center()
            .justify_center()
            .gap(Spacing::SM)
            .child(
                Icon::new(AppIcon::Loader)
                    .size(ui(12.0))
                    .color(cx.theme().muted_foreground),
            )
            .child(SharedString::from(label))
            .into_any_element()
    }
}

#[cfg(test)]
mod tests;
