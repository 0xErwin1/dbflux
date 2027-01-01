//! Review and Apply of the schema designer.
//!
//! Ctrl+Enter or the edit bar's Review changes opens a panel under the
//! canvas. It lists every pending change of the designer as one changeset:
//! the planner's apply order, the DDL of each change, the foreign keys the
//! planner adds around other work, and what the driver refuses. Apply runs
//! that changeset through the apply session the schema diff uses, behind the
//! same policy re-check and hard confirmation.
//!
//! The changeset is built from the designer's own `before` snapshot, never
//! from the baseline the diff compares (whose check text is rewritten for
//! renamed columns). A refused change blocks Apply: the rest of the set is only
//! coherent without it, so the user reverts or edits it first.

pub(in crate::schema_viz) mod failure;
pub(in crate::schema_viz) mod model;
pub(in crate::schema_viz) mod panel;
pub(in crate::schema_viz) mod text;

#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::sync::Arc;

use gpui::*;

use dbflux_app::keymap::Command;
use dbflux_components::modals::MutationConfirmOutcome;
use dbflux_core::{
    Connection, DbError, ExecutionClassification, MutationPolicy, ReadOnlyReason, TableChange,
    TableCreationMetadata, TableInfo, TableRef,
};
use dbflux_schema_viz::designer::DesignError;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};

pub(super) use self::model::{Blocked, ReviewModel, ReviewOptions, ReviewTarget};
use crate::handle::DocumentEvent;
use crate::schema_diff::apply::DdlApplyDeps;
use crate::schema_diff::apply_session::{
    ApplyScope, ApprovalRequest, ChangesetSelection, PolicyGate, PreparedApply, applied_toast,
    environment_allows_apply, error_toast, execute_prepared, highest_classification, policy_gate,
    prepare_changeset, report_apply_audit_gaps, report_apply_failure, route_to_approval,
};
use crate::schema_diff::changeset::analyze_changeset;
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::edit::inspector::TableModel;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum ReviewGrouping {
    #[default]
    Table,
    ApplyOrder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) enum ReviewPhase {
    #[default]
    Idle,
    /// The changeset is being built, or the schema is being reloaded first.
    Preparing,
    Ready,
    /// Statements are running; the diagram is locked.
    Applying,
}

/// A prepared changeset as the panel shows it.
pub(super) struct ReviewReady {
    pub(super) model: ReviewModel,
    /// A failure leaves nothing applied.
    pub(super) atomic: bool,
    pub(super) statement_count: usize,
    pub(super) preview: String,
    /// The changeset cannot be built at all (a rename conflict).
    error: Option<String>,
}

impl ReviewReady {
    fn refused(message: String) -> Self {
        Self {
            model: ReviewModel::default(),
            atomic: true,
            statement_count: 0,
            preview: String::new(),
            error: Some(message),
        }
    }

    #[cfg(test)]
    pub(super) fn with_error(mut self, message: &str) -> Self {
        self.error = Some(message.to_string());
        self
    }

    pub(super) fn blocked(&self) -> Option<Blocked> {
        match &self.error {
            Some(message) => Some(Blocked::Changeset(message.clone())),
            None => self.model.blocked(),
        }
    }
}

/// What the review list brings into view when it next renders.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum ReviewScroll {
    /// The row under the cursor.
    Cursor,
    /// The row of the table whose driver plan was toggled.
    PlanOf(TableRef),
}

#[derive(Default)]
pub(in crate::schema_viz) struct ReviewState {
    pub(in crate::schema_viz) open: bool,
    pub(super) grouping: ReviewGrouping,
    /// Position in the displayed rows.
    pub(super) cursor: usize,
    /// The keyboard is in the panel: the cursor shows only then. Opening the
    /// panel and moving the cursor give it the keyboard; the inspector and a
    /// click on the canvas take it away.
    pub(in crate::schema_viz) focused: bool,
    pub(super) phase: ReviewPhase,
    pub(super) ready: Option<ReviewReady>,
    prepared: Option<PreparedApply>,
    /// The connection the changeset was prepared against; a reconnect since
    /// then invalidates it, as it does for the schema diff.
    prepared_connection: Option<usize>,
    ticket: u64,
    /// What a failed apply reported, kept until the next apply.
    pub(super) failure: Option<failure::ApplyFailureReport>,
    /// A partly applied changeset changed the database since the designer's
    /// `before` was read, so it has to be read again before the next Review.
    pub(super) before_stale: bool,
    confirming: bool,
    pub(super) scroll: ScrollHandle,
    /// Where the list scrolls on its next render, once. The render reads it
    /// through `&self`, hence the cell. Without it the list would snap back to
    /// the cursor on every frame and the mouse wheel could not move it.
    pending_scroll: RefCell<Option<ReviewScroll>>,
    /// Tables whose driver plan is expanded in the list.
    plans_open: Vec<TableRef>,
    #[cfg(test)]
    pub(super) prepare_count: usize,
}

impl ReviewState {
    pub(in crate::schema_viz) fn is_applying(&self) -> bool {
        self.phase == ReviewPhase::Applying
    }

    /// Drops what was built for a changeset that no longer exists.
    fn forget_prepared(&mut self) {
        self.ticket += 1;
        self.ready = None;
        self.prepared = None;
        self.prepared_connection = None;
        self.confirming = false;
    }

    /// Asks for `target` to be scrolled into view by the next render, once.
    pub(super) fn scroll_to(&self, target: ReviewScroll) {
        *self.pending_scroll.borrow_mut() = Some(target);
    }

    /// The scroll the next render owes, cleared by reading it.
    pub(super) fn take_scroll(&self) -> Option<ReviewScroll> {
        self.pending_scroll.borrow_mut().take()
    }

    pub(in crate::schema_viz) fn plan_is_open(&self, table: &TableRef) -> bool {
        self.plans_open.contains(table)
    }

    fn reset(&mut self) {
        self.plans_open.clear();
        self.forget_prepared();
        self.open = false;
        self.phase = ReviewPhase::Idle;
        self.cursor = 0;
        self.focused = false;
        self.failure = None;
    }
}

/// Builds the review of `changes` against `before`, and the units an apply
/// would run. Nothing is prepared while anything is refused.
pub(super) fn build_review(
    connection: &Arc<dyn Connection>,
    deps: DdlApplyDeps,
    before: &[TableInfo],
    changes: Vec<TableChange>,
    creation_metadata: Vec<TableCreationMetadata>,
    show_schema: bool,
) -> (ReviewReady, Option<PreparedApply>) {
    let analysis = analyze_changeset(connection.as_ref(), before, &changes, &creation_metadata);

    let mut prepared = None;
    let mut prepare_error = None;
    if !analysis.is_refused() {
        let selection = ChangesetSelection {
            changes: changes.clone(),
            creation_metadata,
            copy_schema: None,
        };
        match prepare_changeset(connection, deps, before, &selection) {
            Ok(units) => prepared = Some(units),
            Err(error) => prepare_error = Some(error),
        }
    }

    let managed = prepared
        .as_ref()
        .map(PreparedApply::managed_previews)
        .unwrap_or_default();
    let notes = prepared.as_ref().map(managed_notes).unwrap_or_default();
    let options = ReviewOptions {
        show_schema,
        managed_notes: notes.0,
        plan_notes: notes.1,
    };
    let model = ReviewModel::build(
        &changes,
        &analysis,
        &managed,
        prepare_error.as_ref(),
        &options,
    );
    let preview = prepared
        .as_ref()
        .map(|units| model::confirm_preview(&units.executable_preview(), &model))
        .unwrap_or_default();
    let ready = ReviewReady {
        statement_count: model.statement_count(),
        atomic: prepared.as_ref().is_none_or(|units| units.atomic),
        preview,
        model,
        error: None,
    };
    (ready, prepared)
}

/// What the driver says about each table it rebuilds itself, under that
/// table. A note several tables share (the planner's generic ones) is said
/// once, under the first table that carries it. The note that the changeset
/// is not atomic is not a unit's: the footer says it.
fn managed_notes(prepared: &PreparedApply) -> TableNotes {
    let mut for_user = Vec::new();
    let mut for_plan = Vec::new();
    for (table, warnings) in prepared.managed_warnings() {
        let (plan, user): (Vec<String>, Vec<String>) = warnings
            .into_iter()
            .partition(|warning| text::is_planner_wording(warning));
        for_user.push((table.clone(), user));
        for_plan.push((table, plan));
    }
    (share_notes_once(for_user), for_plan)
}

/// What the driver says per table it rebuilds: for the user, and for the plan.
type TableNotes = (Vec<(TableRef, Vec<String>)>, Vec<(TableRef, Vec<String>)>);

/// Keeps each distinct note under the first table that has it.
pub(super) fn share_notes_once(
    per_table: Vec<(TableRef, Vec<String>)>,
) -> Vec<(TableRef, Vec<String>)> {
    let mut said: Vec<String> = Vec::new();
    per_table
        .into_iter()
        .map(|(table, warnings)| {
            let mut notes = Vec::new();
            for warning in warnings {
                if !said.contains(&warning) {
                    said.push(warning.clone());
                    notes.push(warning);
                }
            }
            (table, notes)
        })
        .collect()
}

impl SchemaVizDocument {
    /// Why the changes cannot be reviewed right now.
    fn review_gate(&self, cx: &App) -> Result<(), String> {
        self.edit_access(cx)
            .map_err(|unavailable| unavailable.reason())?;
        if !self.is_editing() {
            return Err(dbflux_i18n::t!("document.schema_viz.edit.toast.no_pending"));
        }
        if self.edit.summary.errors > 0 {
            return Err(dbflux_i18n::t!(
                "document.schema_viz.edit.bar.review_invalid"
            ));
        }
        if self.edit.summary.pending == 0 {
            return Err(dbflux_i18n::t!("document.schema_viz.edit.toast.no_pending"));
        }
        if self.edit.fk.is_some() {
            return Err(dbflux_i18n::t!(
                "document.schema_viz.edit.bar.review_invalid"
            ));
        }
        Ok(())
    }

    /// The edit bar's Review changes, with the reason it is unavailable.
    pub(super) fn review_button_gate(&self, cx: &App) -> Result<(), String> {
        if self.review.is_applying() {
            return Err(dbflux_i18n::t!("document.schema_viz.edit.review.locked"));
        }
        self.review_gate(cx)
    }

    pub(super) fn open_review(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.review.open {
            return;
        }
        if let Err(reason) = self.review_button_gate(cx) {
            self.toast(reason, true, cx);
            return;
        }
        self.review.open = true;
        self.review.cursor = 0;
        self.review.scroll_to(ReviewScroll::Cursor);
        self.review.focused = true;
        self.review.failure = None;
        self.edit.inspector.focused = false;
        self.focus_handle.focus(window, cx);
        self.start_review(cx);
        cx.notify();
    }

    /// Leaving Edit: closes the panel and withdraws a pending confirmation.
    /// An apply already running is left to finish.
    pub(super) fn close_review_for_view(&mut self, cx: &mut Context<Self>) {
        if self.review.is_applying() {
            return;
        }
        self.confirm_modal.update(cx, |modal, cx| modal.close(cx));
        self.close_review(cx);
    }

    pub(super) fn close_review(&mut self, cx: &mut Context<Self>) {
        if !self.review.open || self.review.is_applying() {
            return;
        }
        self.review.reset();
        cx.notify();
    }

    /// Opens or closes the driver's plan of `table` in the list.
    pub(super) fn toggle_driver_plan(&mut self, table: &TableRef, cx: &mut Context<Self>) {
        let plans = &mut self.review.plans_open;
        match plans.iter().position(|open| open == table) {
            Some(position) => {
                plans.remove(position);
            }
            None => plans.push(table.clone()),
        }
        self.review.scroll_to(ReviewScroll::PlanOf(table.clone()));
        cx.notify();
    }

    /// The table under the Review cursor, when its row carries a driver plan.
    fn cursor_plan_table(&self) -> Option<TableRef> {
        let ready = self.review.ready.as_ref()?;
        let order = panel::display_order(&ready.model, self.review.grouping);
        let row = ready.model.rows().get(*order.get(self.review.cursor)?)?;
        row.driver_plan.as_ref().map(|_| row.table.clone())
    }

    pub(super) fn toggle_review_grouping(&mut self, cx: &mut Context<Self>) {
        if !self.review.open {
            return;
        }
        self.review.grouping = match self.review.grouping {
            ReviewGrouping::Table => ReviewGrouping::ApplyOrder,
            ReviewGrouping::ApplyOrder => ReviewGrouping::Table,
        };
        self.review.cursor = 0;
        self.review.scroll_to(ReviewScroll::Cursor);
        cx.notify();
    }

    /// The change set changed (or the panel just opened): build it again.
    pub(super) fn invalidate_review(&mut self, cx: &mut Context<Self>) {
        if self.review.is_applying() {
            return;
        }
        self.review.forget_prepared();
        if self.review.open {
            self.review.phase = ReviewPhase::Preparing;
            self.start_review(cx);
        } else {
            self.review.phase = ReviewPhase::Idle;
        }
    }

    fn start_review(&mut self, cx: &mut Context<Self>) {
        if self.review.before_stale {
            self.refresh_before(cx);
        } else {
            self.prepare_review(cx);
        }
    }

    fn review_deps(&self, connection: &Arc<dyn Connection>, cx: &App) -> DdlApplyDeps {
        DdlApplyDeps {
            connection: Arc::clone(connection),
            database: self
                .database
                .clone()
                .filter(|database| !database.is_empty()),
            event_sink: Some(Arc::new(self.app_state.read(cx).audit_service().clone())),
            connection_id: self.profile_id.to_string(),
            driver_id: connection.metadata().id.clone(),
            policy: MutationPolicy::Allowed,
            read_only_reason: None,
            notices: Default::default(),
        }
    }

    fn prepare_review(&mut self, cx: &mut Context<Self>) {
        let Some(designer) = &self.edit.designer else {
            return;
        };
        let Some(connection) = self.edit_connection(cx) else {
            self.review.reset();
            self.toast(
                dbflux_i18n::t!("document.schema_viz.error.connection_unavailable"),
                true,
                cx,
            );
            return;
        };

        let before = designer.before().to_vec();
        let creation_metadata = designer.creation_metadata();
        let changes = designer.changes();
        let deps = self.review_deps(&connection, cx);
        let show_schema = self.shows_schema_prefix();

        self.review.forget_prepared();
        self.review.prepared_connection = Some(connection_identity(&connection));
        self.review.phase = ReviewPhase::Preparing;
        #[cfg(test)]
        {
            self.review.prepare_count += 1;
        }
        let ticket = self.review.ticket;

        let changes = match changes {
            Ok(changes) => changes,
            Err(error) => {
                self.review.ready = Some(ReviewReady::refused(error.to_string()));
                self.review.phase = ReviewPhase::Ready;
                cx.notify();
                return;
            }
        };

        let task = cx.background_executor().spawn(async move {
            build_review(
                &connection,
                deps,
                &before,
                changes,
                creation_metadata,
                show_schema,
            )
        });
        cx.spawn(async move |entity, cx| {
            let (ready, prepared) = task.await;
            cx.update(|cx| {
                let Some(entity) = entity.upgrade() else {
                    return;
                };
                entity.update(cx, |document, cx| {
                    document.finish_review_prepare(ticket, ready, prepared, cx);
                });
            });
        })
        .detach();
        cx.notify();
    }

    fn finish_review_prepare(
        &mut self,
        ticket: u64,
        ready: ReviewReady,
        prepared: Option<PreparedApply>,
        cx: &mut Context<Self>,
    ) {
        if ticket != self.review.ticket || !self.review.open {
            return;
        }
        self.review.ready = Some(ready);
        self.review.prepared = prepared;
        self.review.phase = ReviewPhase::Ready;
        cx.notify();
    }

    // ── Reading the database again after a partly applied changeset ─────────

    /// Reads the tables the designer knows again, and re-anchors the designer
    /// on them. A failed read leaves `before_stale` set, so the next Review
    /// tries again before it builds anything.
    pub(super) fn refresh_before(&mut self, cx: &mut Context<Self>) {
        let Some(designer) = &self.edit.designer else {
            return;
        };
        let (Some(connection), Some(database)) = (self.edit_connection(cx), self.detail_database())
        else {
            self.finish_refresh_failed(
                dbflux_i18n::t!("document.schema_viz.error.connection_unavailable"),
                cx,
            );
            return;
        };

        let mut wanted: Vec<TableRef> = Vec::new();
        let mut tolerated: Vec<TableRef> = Vec::new();
        for info in designer.before() {
            wanted.push(TableRef {
                schema: info.schema.clone(),
                name: info.name.clone(),
            });
        }
        let desired = designer.desired_tables();
        for info in &desired {
            let table = TableRef {
                schema: info.schema.clone(),
                name: info.name.clone(),
            };
            if designer.is_new_table(&table) {
                tolerated.push(table.clone());
            }
            if !wanted.contains(&table) {
                wanted.push(table);
            }
        }
        // A table the user dropped, or one that is new, may well be gone or
        // not there yet; a driver is free to say so with any error. A desired
        // table that came from the database must still be there.
        for table in &wanted {
            let still_desired = desired
                .iter()
                .any(|info| info.schema == table.schema && info.name == table.name);
            if !still_desired && !tolerated.contains(table) {
                tolerated.push(table.clone());
            }
        }

        let show_schema = self.shows_schema_prefix();
        self.review.forget_prepared();
        self.review.phase = ReviewPhase::Preparing;
        let ticket = self.review.ticket;

        let task = cx.background_executor().spawn(async move {
            let mut fresh = Vec::new();
            for table in &wanted {
                match connection.table_details(&database, table.schema.as_deref(), &table.name) {
                    Ok(info) => fresh.push(info),
                    Err(_) if tolerated.contains(table) => {}
                    Err(DbError::ObjectNotFound(_)) => {
                        return Err(vanished_message(table, show_schema));
                    }
                    Err(error) => return Err(format!("{}: {error}", table.name)),
                }
            }
            Ok(fresh)
        });
        cx.spawn(async move |entity, cx| {
            let result = task.await;
            cx.update(|cx| {
                let Some(entity) = entity.upgrade() else {
                    return;
                };
                entity.update(cx, |document, cx| {
                    document.finish_refresh(ticket, result, cx);
                });
            });
        })
        .detach();
        cx.notify();
    }

    fn finish_refresh(
        &mut self,
        ticket: u64,
        result: Result<Vec<TableInfo>, String>,
        cx: &mut Context<Self>,
    ) {
        if ticket != self.review.ticket {
            return;
        }
        let show_schema = self.shows_schema_prefix();
        let rebased = result.and_then(|fresh| {
            let designer = self.edit.designer.as_mut().ok_or_else(String::new)?;
            designer.rebase(fresh).map_err(|error| match error {
                DesignError::TableVanished { table } => vanished_message(&table, show_schema),
                other if show_schema => other.to_string(),
                other => other.without_schema().to_string(),
            })
        });
        match rebased {
            Ok(()) => {
                self.review.before_stale = false;
                self.review.phase = ReviewPhase::Idle;
                let selected = self.selected_table_ref();
                self.refresh_edit_view(selected.as_ref(), cx);
                self.clamp_inspector_cursor();
                cx.notify();
            }
            Err(message) => self.finish_refresh_failed(message, cx),
        }
    }

    fn finish_refresh_failed(&mut self, message: String, cx: &mut Context<Self>) {
        self.review.before_stale = true;
        self.review.forget_prepared();
        self.review.phase = ReviewPhase::Ready;
        report_error(
            UserFacingError::new(
                ErrorKind::Driver,
                dbflux_i18n::t!(
                    "document.schema_viz.edit.toast.refresh_failed",
                    error = message
                ),
            ),
            cx,
        );
        self.review.ready = Some(ReviewReady::refused(dbflux_i18n::t!(
            "document.schema_viz.edit.toast.refresh_failed",
            error = message
        )));
        cx.notify();
    }

    // ── Apply ───────────────────────────────────────────────────────────────

    fn review_policy(&self, cx: &App) -> Option<(MutationPolicy, Option<ReadOnlyReason>)> {
        self.app_state
            .read(cx)
            .connections()
            .get(&self.profile_id)
            .map(|connected| (connected.mutation_policy, connected.read_only_reason))
    }

    /// The Apply… button: re-checks the policy, then asks for confirmation or
    /// queues the changeset for approval.
    pub(super) fn request_review_apply(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.review.open || self.review.phase != ReviewPhase::Ready {
            return;
        }
        let Some(ready) = &self.review.ready else {
            return;
        };
        if let Some(blocked) = ready.blocked() {
            let message = panel::blocked_text(&blocked, &|text| self.diagram_text(text));
            self.toast(message, true, cx);
            return;
        }

        if !self.prepared_for_current_connection(cx) {
            self.toast(
                dbflux_i18n::t!("document.schema_viz.edit.toast.connection_changed"),
                true,
                cx,
            );
            self.invalidate_review(cx);
            return;
        }
        let Some((policy, reason)) = self.review_policy(cx) else {
            self.toast(
                dbflux_i18n::t!("document.schema_viz.error.connection_unavailable"),
                true,
                cx,
            );
            return;
        };
        let staged = ready.model.staged_count();
        match policy_gate(policy, reason) {
            PolicyGate::ReadOnly(message) => {
                self.pending_toast = Some(error_toast(message));
                cx.notify();
            }
            PolicyGate::ApprovalRequired => self.queue_review_for_approval(cx),
            PolicyGate::Proceed => {
                let scope = ApplyScope::new(
                    staged,
                    self.database.as_deref(),
                    ready.model.destructive_count() > 0,
                );
                let request = scope.confirm_request(ready.preview.clone());
                self.review.confirming = true;
                self.confirm_modal
                    .update(cx, |modal, cx| modal.open(request, window, cx));
                cx.notify();
            }
        }
    }

    fn prepared_for_current_connection(&self, cx: &App) -> bool {
        match (self.review.prepared_connection, self.edit_connection(cx)) {
            (Some(prepared), Some(current)) => prepared == connection_identity(&current),
            _ => false,
        }
    }

    fn queue_review_for_approval(&mut self, cx: &mut Context<Self>) {
        let Some(ready) = &self.review.ready else {
            return;
        };
        let request = ApprovalRequest {
            profile_id: self.profile_id,
            database: self.database.as_deref(),
            change_count: ready.model.staged_count(),
            classification: highest_classification(ready.model.highest_risk()),
        };
        let toast = route_to_approval(&self.app_state, &request, cx);
        self.pending_toast = Some(toast);
        cx.notify();
    }

    pub(in crate::schema_viz) fn on_review_confirm_outcome(
        &mut self,
        outcome: MutationConfirmOutcome,
        cx: &mut Context<Self>,
    ) {
        if !std::mem::take(&mut self.review.confirming) {
            return;
        }
        if matches!(outcome, MutationConfirmOutcome::Confirmed) {
            self.run_review_apply(cx);
        }
    }

    /// Runs the confirmed changeset on the background executor. The policy is
    /// checked again, since the connection may have changed since the panel
    /// was prepared, and nothing runs unless the prepared changeset is still
    /// the one that was confirmed.
    fn run_review_apply(&mut self, cx: &mut Context<Self>) {
        if !self.review.open || self.review.phase != ReviewPhase::Ready {
            return;
        }
        match self.review_policy(cx) {
            None => {
                self.toast(
                    dbflux_i18n::t!("document.schema_viz.error.connection_unavailable"),
                    true,
                    cx,
                );
                return;
            }
            Some((policy, reason)) => match policy_gate(policy, reason) {
                PolicyGate::Proceed => {}
                PolicyGate::ReadOnly(message) => {
                    self.pending_toast = Some(error_toast(message));
                    cx.notify();
                    return;
                }
                PolicyGate::ApprovalRequired => {
                    self.queue_review_for_approval(cx);
                    return;
                }
            },
        }
        if !self.prepared_for_current_connection(cx) {
            self.toast(
                dbflux_i18n::t!("document.schema_viz.edit.toast.connection_changed"),
                true,
                cx,
            );
            self.invalidate_review(cx);
            return;
        }
        let classification = self
            .review
            .ready
            .as_ref()
            .map(|ready| highest_classification(ready.model.highest_risk()))
            .unwrap_or(ExecutionClassification::AdminDestructive);
        if !environment_allows_apply(&self.app_state, self.profile_id, classification, cx) {
            self.invalidate_review(cx);
            return;
        }
        let Some(prepared) = self.review.prepared.take() else {
            self.toast(
                dbflux_i18n::t!(
                    "document.schema_diff.toast.ddl_build_failed",
                    error = "the confirmed preview is no longer available"
                ),
                true,
                cx,
            );
            return;
        };

        self.review.phase = ReviewPhase::Applying;
        self.review.failure = None;
        self.review.ticket += 1;
        let ticket = self.review.ticket;

        let task = cx
            .background_executor()
            .spawn(async move { execute_prepared(prepared) });
        cx.spawn(async move |entity, cx| {
            let result = task.await;
            if let Err(failure) = &result {
                report_apply_failure(failure, cx);
            }
            report_apply_audit_gaps(&result, cx);
            cx.update(|cx| {
                let Some(entity) = entity.upgrade() else {
                    return;
                };
                entity.update(cx, |document, cx| {
                    document.finish_review_apply(ticket, result, cx);
                });
            });
        })
        .detach();
        cx.notify();
    }

    fn finish_review_apply(
        &mut self,
        ticket: u64,
        result: Result<
            crate::schema_diff::apply_session::ApplyRunOutcome,
            Box<crate::schema_diff::apply_session::ApplyRunFailure>,
        >,
        cx: &mut Context<Self>,
    ) {
        if ticket != self.review.ticket || !self.review.is_applying() {
            return;
        }
        // Whatever ran changed tables the cached details describe, so they go
        // the way the SQL editor drops them after DDL.
        self.drop_cached_table_details(cx);
        // Success or a partial failure, statements may have run: the sidebar
        // and the palette list tables the connection no longer has otherwise.
        cx.emit(DocumentEvent::SchemaChanged {
            profile_id: self.profile_id,
            database: self.database.clone(),
        });
        match result {
            Ok(outcome) => {
                self.pending_toast = Some(applied_toast(&outcome));
                self.reload_after_apply(cx);
            }
            Err(failure) => {
                // The toast was raised where the failure was caught.
                let show_schema = self.shows_schema_prefix();
                self.review.failure = Some(failure::ApplyFailureReport::from_run(
                    &failure,
                    |table| match (&table.schema, show_schema) {
                        (Some(schema), true) => format!("{schema}.{}", table.name),
                        _ => table.name.clone(),
                    },
                ));
                self.review.before_stale = true;
                self.review.phase = ReviewPhase::Preparing;
                self.review.forget_prepared();
                self.refresh_before(cx);
            }
        }
        cx.notify();
    }

    /// Drops the connection's cached table details after statements ran, and
    /// tells the app so the views that read them draw the current ones.
    fn drop_cached_table_details(&mut self, cx: &mut Context<Self>) {
        let profile_id = self.profile_id;
        self.app_state.update(cx, |state, cx| {
            state.clear_table_details(profile_id);
            cx.emit(dbflux_ui_base::AppStateChanged);
        });
    }

    /// The database now holds what the designer described: reads it back,
    /// rebuilds the designer from fresh details, and stays in Edit with
    /// nothing pending.
    fn reload_after_apply(&mut self, cx: &mut Context<Self>) {
        self.save_layout_for_reload();
        self.edit.designer = None;
        self.edit.summary = Default::default();
        self.edit.fk = None;
        self.edit.confirm_discard = false;
        self.edit.generation += 1;
        self.edit.loading = true;
        self.edit.reload_pending = true;
        self.review.reset();
        self.review.before_stale = false;
        self.reset_inspector();
        self.node_position_overrides.clear();
        self.selected_node = None;

        let connection = self.edit_connection(cx);
        self.spawn_loading(
            self.profile_id,
            self.database.clone(),
            self.mode.clone(),
            connection,
            cx,
        );
        cx.notify();
    }

    // ── Keyboard ────────────────────────────────────────────────────────────

    /// The commands of the Review panel: Ctrl+Enter opens it and, with it
    /// open, applies; J / K move between rows, G switches the grouping and
    /// Escape closes it. While statements run, edits and Escape do nothing.
    pub(super) fn dispatch_review_command(
        &mut self,
        command: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        if self.review.is_applying() {
            return matches!(
                command,
                Command::SchemaAddTable
                    | Command::SchemaAddColumn
                    | Command::SchemaForeignKey
                    | Command::SchemaDiscardChanges
                    | Command::SchemaAddConstraint
                    | Command::SchemaToggleEdit
                    | Command::SchemaReviewChanges
                    | Command::SchemaApplyChanges
                    | Command::SchemaReviewGroupBy
                    | Command::Undo
                    | Command::Cancel
                    | Command::Execute
            )
            .then_some(true);
        }

        if !self.is_editing() {
            return None;
        }

        match command {
            Command::SchemaReviewChanges => {
                if self.review.open {
                    self.request_review_apply(window, cx);
                } else {
                    self.open_review(window, cx);
                }
                Some(true)
            }
            Command::SchemaApplyChanges => {
                if self.review.open {
                    self.request_review_apply(window, cx);
                } else {
                    self.open_review(window, cx);
                }
                Some(true)
            }
            Command::SchemaReviewGroupBy => {
                self.toggle_review_grouping(cx);
                Some(true)
            }
            Command::Execute
                if self.review.open
                    && self.review.focused
                    && !self.review.is_applying()
                    && !self.edit.confirm_discard =>
            {
                self.activate_review_cursor(cx);
                Some(true)
            }
            Command::PanDown | Command::PanUp if self.review.open => {
                let delta = if command == Command::PanDown { 1 } else { -1 };
                self.move_review_cursor(delta, cx);
                Some(true)
            }
            // Right opens the plan of the row under the cursor and Left closes
            // it, as in a tree; on any other row the keys pan the canvas.
            Command::PanRight | Command::PanLeft
                if self.review.open
                    && self.review.focused
                    && self.cursor_plan_table().is_some() =>
            {
                if let Some(table) = self.cursor_plan_table() {
                    let open = self.review.plan_is_open(&table);
                    if open == (command == Command::PanLeft) {
                        self.toggle_driver_plan(&table, cx);
                    }
                }
                Some(true)
            }
            Command::Cancel if self.review.open && self.inspector_context().is_none() => {
                self.close_review(cx);
                Some(true)
            }
            _ => None,
        }
    }

    fn move_review_cursor(&mut self, delta: isize, cx: &mut Context<Self>) {
        let rows = self
            .review
            .ready
            .as_ref()
            .map_or(0, |ready| ready.model.rows().len());
        if rows == 0 {
            return;
        }
        let next = (self.review.cursor as isize + delta).clamp(0, rows as isize - 1) as usize;
        self.review.cursor = next;
        self.review.scroll_to(ReviewScroll::Cursor);
        self.review.focused = true;
        cx.notify();
    }

    /// Enter on the row under the cursor.
    fn activate_review_cursor(&mut self, cx: &mut Context<Self>) {
        let Some(ready) = self.review.ready.as_ref() else {
            return;
        };
        let order = panel::display_order(&ready.model, self.review.grouping);
        if let Some(index) = order.get(self.review.cursor).copied() {
            self.jump_to_review_row(index, cx);
        }
    }

    /// Takes the user from a row of the Review to where the change is made:
    /// its table is selected and centered on the canvas, and its inspector
    /// opens on the column or constraint the change targets (the table's own
    /// header for a new table). The keyboard goes with it, so the Review stops
    /// showing its cursor.
    pub(super) fn jump_to_review_row(&mut self, index: usize, cx: &mut Context<Self>) {
        if self.review.is_applying() {
            return;
        }
        let Some(ready) = self.review.ready.as_ref() else {
            return;
        };
        let Some(row) = ready.model.rows().get(index) else {
            return;
        };
        let (table, target) = (row.table.clone(), row.target.clone());
        if let Some(position) = panel::display_order(&ready.model, self.review.grouping)
            .iter()
            .position(|shown| *shown == index)
        {
            self.review.cursor = position;
            self.review.scroll_to(ReviewScroll::Cursor);
        }
        let Some(node) = self.node_for_table(&table) else {
            return;
        };

        self.selected_node = Some(node);
        self.center_on_node(node);
        self.open_schema_inspector(node, cx);

        let row = self
            .inspector_model()
            .map_or(0, |model| inspector_row_for(&model, &target));
        let inspector = &mut self.edit.inspector;
        inspector.editing = None;
        inspector.chooser = None;
        inspector.confirm_drop = None;
        inspector.form = None;
        inspector.text_serial += 1;
        inspector.cell = 0;
        inspector.row = row;
        self.review.focused = false;
        self.edit.inspector.focused = true;
        self.edit.inspector.pending_focus = true;
        cx.notify();
    }
}

/// The inspector row a review target points at; the table's header (the first
/// row) when the target is the table or is not listed.
fn inspector_row_for(model: &TableModel, target: &ReviewTarget) -> usize {
    match target {
        ReviewTarget::Table => 0,
        ReviewTarget::Column(name) => model
            .columns
            .iter()
            .position(|column| &column.name == name)
            .unwrap_or(0),
        ReviewTarget::Constraint(class, name) => model
            .constraints
            .iter()
            .position(|row| {
                row.class == *class && name.as_ref().is_none_or(|name| &row.name == name)
            })
            .map_or(0, |position| model.columns.len() + position),
    }
}

fn connection_identity(connection: &Arc<dyn Connection>) -> usize {
    Arc::as_ptr(connection) as *const () as usize
}

fn vanished_message(table: &TableRef, show_schema: bool) -> String {
    let label = match (&table.schema, show_schema) {
        (Some(schema), true) => format!("{schema}.{}", table.name),
        _ => table.name.clone(),
    };
    dbflux_i18n::t!(
        "document.schema_viz.edit.toast.table_vanished",
        table = label
    )
}
