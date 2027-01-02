//! Keeping an open chart in step with its stored definition.
//!
//! Each part of the definition (name, kind, columns, data source) follows the
//! stored chart on its own, unless the document holds an unsaved edit of it.

use dbflux_components::chart::{BindingSpec, resolve_source};
use dbflux_components::saved_chart::{SavedChart, SavedChartSource};
use dbflux_core::QueryResult;
use gpui::Context;
use uuid::Uuid;

use super::{ChartDocument, ExecState};
use crate::handle::DocumentEvent;
use crate::types::DocumentState;

#[cfg(test)]
mod tests;

impl ChartDocument {
    /// Takes `saved` as the stored definition of the document just opened
    /// from it.
    pub(super) fn adopt_saved(&mut self, saved: &SavedChart, cx: &mut Context<Self>) {
        let kind = saved.chart_spec.kind;
        self.chart_shell
            .update(cx, |shell, cx| shell.set_chart_kind(kind, cx));
        self.stored = Some(Box::new(saved.clone()));
    }

    /// Selects the stored columns when nothing else is selected and `result`
    /// has them; otherwise the shell keeps detecting them.
    pub(super) fn apply_stored_bindings(&mut self, result: &QueryResult, cx: &mut Context<Self>) {
        let Some(bindings) = self.stored.as_ref().map(|chart| chart.bindings.clone()) else {
            return;
        };
        let columns = result.columns.len();
        let fits = !bindings.y.is_empty()
            && bindings.x < columns
            && bindings.y.iter().all(|column| *column < columns);

        self.chart_shell.update(cx, |shell, cx| {
            if fits && shell.chart_manual_selection.is_none() {
                shell.apply_bindings(bindings, cx);
            }
        });
    }

    /// Follows a change made outside and runs a new query once. A dashboard
    /// does both for its panels, within its limit of concurrent runs.
    pub(super) fn on_saved_charts_changed(&mut self, ids: &[Uuid], cx: &mut Context<Self>) {
        if !self.embedded && self.follow_saved_chart(ids, cx) {
            self.mark_pending_reexecute(cx);
        }
    }

    /// Brings the document up to the stored chart after it changed outside, and
    /// returns whether its data has to be read again. A deleted chart leaves
    /// the document as it is, as a delete in the app does.
    pub(crate) fn follow_saved_chart(&mut self, ids: &[Uuid], cx: &mut Context<Self>) -> bool {
        let Some(id) = self.saved_chart_id.filter(|id| ids.contains(id)) else {
            return false;
        };
        let Some(new) = self
            .app_state
            .read(cx)
            .saved_charts
            .chart_by_id(id)
            .cloned()
        else {
            return false;
        };
        let Some(old) = self.stored.replace(Box::new(new.clone())) else {
            return false;
        };

        self.follow_name(&old, &new, cx);
        self.follow_kind(&old, &new, cx);
        self.follow_bindings(&old, &new, cx);
        let source_changed = self.follow_source(&old, &new, cx);
        cx.notify();

        source_changed && self.is_connected(cx)
    }

    fn is_connected(&self, cx: &Context<Self>) -> bool {
        self.profile_id
            .is_some_and(|id| self.app_state.read(cx).connections().contains_key(&id))
    }

    fn follow_name(&mut self, old: &SavedChart, new: &SavedChart, cx: &mut Context<Self>) {
        if new.name == old.name || self.title != old.name {
            return;
        }

        self.title = new.name.clone();
        cx.emit(DocumentEvent::MetaChanged);
    }

    fn follow_kind(&mut self, old: &SavedChart, new: &SavedChart, cx: &mut Context<Self>) {
        let kind = new.chart_spec.kind;
        if kind == old.chart_spec.kind || self.chart_kind(cx) != old.chart_spec.kind {
            return;
        }

        self.chart_shell
            .update(cx, |shell, cx| shell.set_chart_kind(kind, cx));
    }

    fn follow_bindings(&mut self, old: &SavedChart, new: &SavedChart, cx: &mut Context<Self>) {
        if new.bindings == old.bindings || self.has_edited_bindings(&old.bindings, cx) {
            return;
        }

        self.chart_shell.update(cx, |shell, cx| {
            shell.chart_manual_selection = None;
            shell.chart_view = None;
            shell.chart_view_observer = None;
            cx.notify();
        });
        if let Some(result) = self.last_result.clone() {
            self.apply_stored_bindings(&result, cx);
        }
        self.rebuild_chart_view(cx);
    }

    fn has_edited_bindings(&self, stored: &BindingSpec, cx: &Context<Self>) -> bool {
        self.chart_shell
            .read(cx)
            .chart_manual_selection
            .as_ref()
            .is_some_and(|shown| {
                shown.x_col != stored.x
                    || shown.y_cols != stored.y
                    || shown.group_by != stored.group_by
            })
    }

    fn follow_source(
        &mut self,
        old: &SavedChart,
        new: &SavedChart,
        cx: &mut Context<Self>,
    ) -> bool {
        if new.source == old.source || self.source_edited {
            return false;
        }

        if let SavedChartSource::Query { query } = &new.source {
            self.query = query.clone();
        }

        // A result that arrived and was not drawn yet belongs to the old source.
        // Its task is over, so there is nothing left to cancel.
        if let Some(outdated) = self.pending_result.take() {
            self.runner.complete_primary(outdated.task_id, cx);
            self.finish_without_result(cx);
        } else {
            self.runner.abandon_primary(cx);
        }
        self.data_source = resolve_source(&new.source);
        self.instance_metric_buffer = None;

        true
    }

    /// Ends the run whose result was dropped, unless the run of the new source
    /// takes its place and ends it.
    fn finish_without_result(&mut self, cx: &mut Context<Self>) {
        if self.is_connected(cx) {
            return;
        }

        self.exec_state = ExecState::Idle;
        self.state = DocumentState::Clean;
        cx.emit(DocumentEvent::ExecutionFinished);
    }
}
