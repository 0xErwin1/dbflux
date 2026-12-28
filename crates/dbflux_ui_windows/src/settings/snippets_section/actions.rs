use super::{
    FormValues, PendingSnippetAction, SnippetFocus, SnippetFormErrors, SnippetFormField,
    SnippetsSection, Submission, language_items, language_label, report_load_failed,
};
use dbflux_components::modals::{ConfirmRequest, ModalVariant};
use dbflux_core::observability::EventSeverity;
use dbflux_core::{SnippetParseError, SnippetParseErrorKind, parse_snippet};
use dbflux_storage::error::StorageError;
use dbflux_storage::{GateReason, SnippetDraft, SnippetError, SnippetRecord};
use dbflux_ui_base::toast::{Toast, now_hms};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::*;

/// Message for a body the snippet parser rejected, with its position and the
/// offending source.
pub(super) fn parse_error_message(error: &SnippetParseError) -> String {
    let line = error.line;
    let column = error.column;
    let excerpt = error.excerpt.as_str();

    match error.kind {
        SnippetParseErrorKind::UnclosedPlaceholder => dbflux_i18n::t!(
            "settings.snippets.validation.parse.unclosed_placeholder",
            line = line,
            column = column,
            excerpt = excerpt
        ),
        SnippetParseErrorKind::NestedPlaceholder => dbflux_i18n::t!(
            "settings.snippets.validation.parse.nested_placeholder",
            line = line,
            column = column,
            excerpt = excerpt
        ),
        SnippetParseErrorKind::UnsupportedChoice => dbflux_i18n::t!(
            "settings.snippets.validation.parse.unsupported_choice",
            line = line,
            column = column,
            excerpt = excerpt
        ),
        SnippetParseErrorKind::UnsupportedVariable => dbflux_i18n::t!(
            "settings.snippets.validation.parse.unsupported_variable",
            line = line,
            column = column,
            excerpt = excerpt
        ),
        SnippetParseErrorKind::InvalidPlaceholder => dbflux_i18n::t!(
            "settings.snippets.validation.parse.invalid_placeholder",
            line = line,
            column = column,
            excerpt = excerpt
        ),
    }
}

/// The errors Save shows for `values`, before anything reaches the store.
pub(super) fn validate_form(values: &FormValues) -> SnippetFormErrors {
    let mut errors = SnippetFormErrors::default();

    if values.name.trim().is_empty() {
        errors.name = Some(dbflux_i18n::t!(
            "settings.snippets.validation.name_required"
        ));
    }

    if values.prefix.trim().is_empty() {
        errors.prefix = Some(dbflux_i18n::t!(
            "settings.snippets.validation.prefix_required"
        ));
    }

    if values.body.trim().is_empty() {
        errors.body = Some(dbflux_i18n::t!(
            "settings.snippets.validation.body_required"
        ));
    } else if let Err(error) = parse_snippet(&values.body) {
        errors.body = Some(parse_error_message(&error));
    }

    errors
}

/// What a write of the snippet `name` that the sync gate refused tells.
pub(super) fn read_only_notice(reason: GateReason, name: &str) -> UserFacingError {
    let (title, body) = match reason {
        GateReason::Offline => (
            dbflux_i18n::t!("settings.snippets.read_only.offline_title", name = name),
            dbflux_i18n::t!("settings.snippets.read_only.offline_body"),
        ),
        GateReason::ReadOnlyAccount => (
            dbflux_i18n::t!("settings.snippets.read_only.account_title", name = name),
            dbflux_i18n::t!("settings.snippets.read_only.account_body"),
        ),
        GateReason::NotStarted | GateReason::Stopped | GateReason::OtherProcess => (
            dbflux_i18n::t!("settings.snippets.read_only.stopped_title", name = name),
            dbflux_i18n::t!("settings.snippets.read_only.stopped_body"),
        ),
    };

    UserFacingError::new(ErrorKind::User, title)
        .with_severity(EventSeverity::Warn)
        .with_suggested_action(body)
}

/// Puts `record` in `snippets`: over the entry with its id, or after the
/// others when it is new.
pub(super) fn upsert_record(snippets: &mut Vec<SnippetRecord>, record: SnippetRecord) {
    match snippets.iter_mut().find(|snippet| snippet.id == record.id) {
        Some(existing) => *existing = record,
        None => snippets.push(record),
    }
}

impl SnippetsSection {
    /// Shows the manager's cached list. A cache that is not loaded keeps the
    /// list as it is (empty on a fresh section) and, when the last attempt to
    /// load it failed, asks for a new one in the background.
    pub(super) fn reload_snippets(&mut self, cx: &mut Context<Self>) {
        if self.app_state.read(cx).snippets.is_loaded() {
            self.snippets = self.app_state.read(cx).snippets.all();
        } else {
            dbflux_ui_base::snippets::ensure_loaded(&self.app_state, cx, report_load_failed);
        }

        self.sync_list_index();
        cx.notify();
    }

    /// The cache landed: lists it, and opens the first snippet when the form
    /// holds nothing yet, as the constructor does.
    pub(super) fn snippets_warmed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let nothing_open = self.editing_id.is_none() && !self.new_form_open;
        self.reload_snippets(cx);

        if !nothing_open {
            return;
        }

        if let Some(first_id) = self.snippets.first().map(|snippet| snippet.id.clone()) {
            self.select_snippet(&first_id, window, cx);
            self.focus = SnippetFocus::List;
        }
    }

    fn sync_list_index(&mut self) {
        self.list_idx = self
            .editing_id
            .as_ref()
            .and_then(|id| self.snippets.iter().position(|snippet| &snippet.id == id));
    }

    pub(super) fn form_values(&self, cx: &App) -> FormValues {
        FormValues {
            name: self.input_name.read(cx).value().to_string(),
            prefix: self.input_prefix.read(cx).value().to_string(),
            body: self.input_body.read(cx).value().to_string(),
        }
    }

    fn form_language(&self, cx: &App) -> String {
        self.language_dropdown
            .read(cx)
            .selected_value()
            .map(|value| value.to_string())
            .unwrap_or_else(|| super::SQL_LANGUAGE_ID.to_string())
    }

    fn set_language(&self, language: &str, cx: &mut Context<Self>) {
        let items = language_items(Some(language));
        let index = items
            .iter()
            .position(|item| item.value.as_ref() == language);

        self.language_dropdown.update(cx, |dropdown, cx| {
            dropdown.set_items(items, cx);
            dropdown.set_selected_index(index.or(Some(0)), cx);
        });
    }

    fn write_form(
        &mut self,
        values: &FormValues,
        language: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.form_fills += 1;
        self.input_name.update(cx, |input, cx| {
            input.set_value(values.name.as_str(), window, cx)
        });
        self.input_prefix.update(cx, |input, cx| {
            input.set_value(values.prefix.as_str(), window, cx)
        });
        self.input_body.update(cx, |input, cx| {
            input.set_value(values.body.as_str(), window, cx)
        });
        self.refresh_placeholder_chips(cx);
        self.set_language(language, cx);
        self.errors = SnippetFormErrors::default();
        self.form_field = SnippetFormField::Name;
        self.editing_field = false;
    }

    pub(super) fn select_snippet(&mut self, id: &str, window: &mut Window, cx: &mut Context<Self>) {
        let Some(record) = self
            .snippets
            .iter()
            .find(|snippet| snippet.id == id)
            .cloned()
        else {
            return;
        };

        self.editing_id = Some(record.id.clone());
        self.opened = Some(record.clone());
        self.new_form_open = false;
        self.return_to_id = None;
        self.write_form(
            &FormValues {
                name: record.name.clone(),
                prefix: record.prefix.clone(),
                body: record.body.clone(),
            },
            &record.language,
            window,
            cx,
        );
        self.sync_list_index();
        self.pending_scroll_idx = self.list_idx;
        cx.notify();
    }

    pub(super) fn select_index(
        &mut self,
        index: usize,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let Some(id) = self.snippets.get(index).map(|snippet| snippet.id.clone()) {
            self.request_form_action(PendingSnippetAction::Select(id), window, cx);
        }
    }

    /// Runs a form change the user asked for: straight away when the form
    /// holds no unsaved edits, after confirming the discard when it does.
    pub(super) fn request_form_action(
        &mut self,
        action: PendingSnippetAction,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if matches!(action, PendingSnippetAction::New) && self.read_only_reason(cx).is_some() {
            return;
        }

        if self.has_unsaved_changes(cx) {
            self.pending_discard_action = Some(action);
            cx.notify();
            return;
        }

        self.apply_form_action(action, window, cx);
    }

    fn apply_form_action(
        &mut self,
        action: PendingSnippetAction,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.pending_discard_action = None;

        match action {
            PendingSnippetAction::Select(id) => self.select_snippet(&id, window, cx),
            PendingSnippetAction::New => self.begin_new_snippet(window, cx),
        }
    }

    pub(super) fn confirm_discard_changes(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(action) = self.pending_discard_action.take() else {
            return;
        };

        self.apply_form_action(action, window, cx);
    }

    pub(super) fn cancel_discard_changes(&mut self, cx: &mut Context<Self>) {
        self.pending_discard_action = None;
        cx.notify();
    }

    /// Opens the discard confirmation while a discard is pending, only when
    /// the request changed so later renders do not steal focus back.
    pub(super) fn open_discard_confirmation(&mut self, cx: &mut Context<Self>) {
        let Some(action) = self.pending_discard_action.clone() else {
            return;
        };

        let target = match action {
            PendingSnippetAction::Select(id) => self
                .snippets
                .iter()
                .find(|snippet| snippet.id == id)
                .map(|snippet| snippet.name.clone()),
            PendingSnippetAction::New => Some(dbflux_i18n::t!("settings.snippets.list.new")),
        };
        let Some(target) = target else {
            self.pending_discard_action = None;
            return;
        };

        let body = dbflux_i18n::t!("settings.discard.body", section = target);
        let needs_open = !self.discard_confirm.read(cx).is_visible()
            || self.discard_confirm.read(cx).current_body() != Some(body.as_str());

        if needs_open {
            self.discard_confirm.update(cx, |confirm, cx| {
                confirm.open(
                    ConfirmRequest {
                        title: dbflux_i18n::t!("settings.discard.title"),
                        body,
                        variant: ModalVariant::Default,
                        confirm_label: dbflux_i18n::t!("settings.discard.confirm"),
                    },
                    cx,
                );
            });
        }
    }

    fn clear_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.editing_id = None;
        self.opened = None;
        self.list_idx = None;
        self.write_form(&FormValues::default(), super::SQL_LANGUAGE_ID, window, cx);
        cx.notify();
    }

    /// Opens a blank form. Cancel goes back to the snippet that was open.
    pub(in crate::settings) fn begin_new_snippet(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.editing_id.is_some() {
            self.return_to_id = self.editing_id.clone();
        }

        self.clear_form(window, cx);
        self.new_form_open = true;
    }

    pub(super) fn cancel_new_snippet(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let target = self
            .return_to_id
            .take()
            .filter(|id| self.snippets.iter().any(|snippet| &snippet.id == id))
            .or_else(|| self.snippets.first().map(|snippet| snippet.id.clone()));

        match target {
            Some(id) => self.select_snippet(&id, window, cx),
            None => {
                self.clear_form(window, cx);
                self.new_form_open = false;
            }
        }
    }

    pub(super) fn has_unsaved_changes(&self, cx: &App) -> bool {
        let values = self.form_values(cx);

        match &self.opened {
            Some(saved) => {
                values.name != saved.name
                    || values.prefix != saved.prefix
                    || values.body != saved.body
                    || self.form_language(cx) != saved.language
            }
            None => {
                self.new_form_open
                    && (!values.name.trim().is_empty()
                        || !values.prefix.trim().is_empty()
                        || !values.body.trim().is_empty())
            }
        }
    }

    /// Clears the error of `field` once its text no longer is what was
    /// validated.
    pub(super) fn drop_stale_error(&mut self, field: SnippetFormField, cx: &mut Context<Self>) {
        let current = self.form_values(cx);

        match field {
            SnippetFormField::Name if current.name != self.error_values.name => {
                self.errors.name = None;
            }
            SnippetFormField::Prefix if current.prefix != self.error_values.prefix => {
                self.errors.prefix = None;
            }
            SnippetFormField::Body if current.body != self.error_values.body => {
                self.errors.body = None;
            }
            _ => {}
        }
    }

    fn show_errors(
        &mut self,
        errors: SnippetFormErrors,
        values: FormValues,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let first = errors.first_field();
        self.errors = errors;
        self.error_values = values;

        if let Some(field) = first {
            self.focus = SnippetFocus::Form;
            self.form_field = field;
            self.focus_form_field(window, cx);
        }

        cx.notify();
    }

    pub(super) fn save_snippet(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.new_form_open && self.editing_id.is_none() {
            return;
        }

        // A save is already being written: this one is dropped without a
        // word, so the same snippet is never written twice.
        if self.write_in_flight {
            return;
        }

        let values = self.form_values(cx);
        let errors = validate_form(&values);

        if !errors.is_empty() {
            self.show_errors(errors, values, window, cx);
            return;
        }

        let draft = SnippetDraft {
            name: values.name.trim().to_string(),
            prefix: values.prefix.trim().to_string(),
            language: self.form_language(cx),
            body: values.body.clone(),
        };
        let submission = Submission {
            values,
            language: draft.language.clone(),
            editing_id: self.editing_id.clone(),
            form_fills: self.form_fills,
        };
        let on_done =
            Self::write_completion(
                window,
                cx,
                move |section, result, window, cx| match result {
                    Ok(record) => section.finish_save(record, &submission, window, cx),
                    Err(error) => section.report_save_error(error, &submission, window, cx),
                },
            );

        self.write_in_flight = true;
        match self.opened.clone() {
            Some(previous) => dbflux_ui_base::snippets::update_snippet(
                &self.app_state,
                previous,
                draft,
                cx,
                on_done,
            ),
            None => dbflux_ui_base::snippets::create_snippet(&self.app_state, draft, cx, on_done),
        }
    }

    /// Builds the callback a background write calls with its result: it
    /// reaches the section through a weak handle, so a section or window that
    /// is gone by then only means the write's outcome has nobody to show it.
    fn write_completion<T: 'static>(
        window: &Window,
        cx: &Context<Self>,
        finish: impl FnOnce(&mut Self, T, &mut Window, &mut Context<Self>) + 'static,
    ) -> impl FnOnce(T, &mut App) + 'static {
        let section = cx.weak_entity();
        let window_handle = window.window_handle();

        move |result, cx| {
            window_handle
                .update(cx, |_, window, cx| {
                    section
                        .update(cx, |section, cx| {
                            section.write_in_flight = false;
                            finish(section, result, window, cx);
                        })
                        .ok();
                })
                .ok();
        }
    }

    fn finish_save(
        &mut self,
        record: SnippetRecord,
        submission: &Submission,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        // The write committed, so the list holds its record even when the
        // refresh below cannot read the store back.
        upsert_record(&mut self.snippets, record.clone());
        self.reload_snippets(cx);
        if self.editing_id.as_ref() == Some(&record.id) && self.form_fills == submission.form_fills
        {
            self.opened = Some(record.clone());
        }

        // The list and the toast always follow the write. The form and the
        // selection only move on when the user left the form as it was
        // submitted; otherwise what they typed or opened since stays.
        if self.form_is_as_submitted(submission, cx) {
            self.select_snippet(&record.id, window, cx);
            self.focus = SnippetFocus::Form;
        }

        Toast::success(dbflux_i18n::t!("settings.snippets.toast.saved"))
            .meta_right(now_hms())
            .push(cx);
    }

    fn form_is_as_submitted(&self, submission: &Submission, cx: &App) -> bool {
        self.editing_id == submission.editing_id
            && self.form_values(cx) == submission.values
            && self.form_language(cx) == submission.language
    }

    fn report_save_error(
        &mut self,
        error: SnippetError,
        submission: &Submission,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let mut errors = SnippetFormErrors::default();

        match error {
            SnippetError::DuplicatePrefix { language, prefix } => {
                errors.prefix = Some(dbflux_i18n::t!(
                    "settings.snippets.validation.duplicate_prefix",
                    language = language_label(&language),
                    prefix = prefix
                ));
            }
            SnippetError::EmptyName => {
                errors.name = Some(dbflux_i18n::t!(
                    "settings.snippets.validation.name_required"
                ));
            }
            SnippetError::EmptyPrefix => {
                errors.prefix = Some(dbflux_i18n::t!(
                    "settings.snippets.validation.prefix_required"
                ));
            }
            SnippetError::EmptyBody => {
                errors.body = Some(dbflux_i18n::t!(
                    "settings.snippets.validation.body_required"
                ));
            }
            SnippetError::Changed(_) => {
                self.report_stale(dbflux_i18n::t!("settings.snippets.error.changed"), cx);
                return;
            }
            SnippetError::NotFound(_) => {
                self.report_stale(dbflux_i18n::t!("settings.snippets.error.gone"), cx);
                return;
            }
            SnippetError::Storage(StorageError::SyncGateClosed { reason }) => {
                // A new snippet has no stored name, so it goes by the typed one.
                let name = submission
                    .editing_id
                    .as_deref()
                    .and_then(|id| self.listed_name(id))
                    .unwrap_or(&submission.values.name);
                report_error(read_only_notice(reason, name), cx);
                return;
            }
            other => {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Storage,
                        dbflux_i18n::t!("settings.snippets.error.save"),
                    )
                    .with_cause(other.to_string()),
                    cx,
                );
                return;
            }
        }

        self.show_late_errors(errors, submission, window, cx);
    }

    /// The form started from a record that is not the stored one any more:
    /// says so, leaves the form as it is and lists what is stored now.
    fn report_stale(&mut self, message: String, cx: &mut Context<Self>) {
        report_error(UserFacingError::new(ErrorKind::Storage, message), cx);
        dbflux_ui_base::snippets::reload(&self.app_state, cx, report_load_failed);
    }

    /// Shows the inline errors of a write that was rejected after it was
    /// submitted. An error stays on the form only while the snippet it was
    /// about is still open and the field still holds the rejected text; a
    /// form the user already changed is left alone. A rejection that has no
    /// form left to land on is reported instead, so it is never silent.
    fn show_late_errors(
        &mut self,
        mut errors: SnippetFormErrors,
        submission: &Submission,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let rejection = errors
            .name
            .clone()
            .or_else(|| errors.prefix.clone())
            .or_else(|| errors.body.clone());

        if self.editing_id != submission.editing_id {
            self.report_rejection(rejection, cx);
            return;
        }

        let current = self.form_values(cx);
        if current.name != submission.values.name {
            errors.name = None;
        }
        if current.prefix != submission.values.prefix {
            errors.prefix = None;
        }
        if current.body != submission.values.body {
            errors.body = None;
        }
        if errors.is_empty() {
            self.report_rejection(rejection, cx);
            return;
        }

        if self.form_is_as_submitted(submission, cx) {
            self.show_errors(errors, submission.values.clone(), window, cx);
            return;
        }

        self.errors = errors;
        self.error_values = submission.values.clone();
        cx.notify();
    }

    fn report_rejection(&self, message: Option<String>, cx: &mut Context<Self>) {
        if let Some(message) = message {
            report_error(UserFacingError::new(ErrorKind::Storage, message), cx);
        }
    }

    /// The name the list shows for snippet `id`.
    fn listed_name(&self, id: &str) -> Option<&str> {
        self.snippets
            .iter()
            .find(|snippet| snippet.id == id)
            .map(|snippet| snippet.name.as_str())
    }

    pub(super) fn request_delete_snippet(&mut self, id: String, cx: &mut Context<Self>) {
        let of_the_user = self
            .snippets
            .iter()
            .any(|snippet| snippet.id == id && snippet.builtin_key.is_none());
        if of_the_user && self.read_only_reason(cx).is_some() {
            return;
        }

        self.pending_delete_id = Some(id);
        cx.notify();
    }

    pub(super) fn cancel_delete_snippet(&mut self, cx: &mut Context<Self>) {
        self.pending_delete_id = None;
        cx.notify();
    }

    pub(super) fn confirm_delete_snippet(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(id) = self.pending_delete_id.take() else {
            return;
        };

        // Another write is being stored: the confirmation is dropped without
        // a word.
        if self.write_in_flight {
            cx.notify();
            return;
        }

        let deleted_id = id.clone();
        let on_done = Self::write_completion(window, cx, move |section, result, window, cx| {
            section.finish_delete(&deleted_id, result, window, cx)
        });

        self.write_in_flight = true;
        dbflux_ui_base::snippets::delete_snippet(&self.app_state, id, cx, on_done);
        cx.notify();
    }

    fn finish_delete(
        &mut self,
        id: &str,
        result: Result<bool, SnippetError>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if let Err(error) = result {
            let told = match error {
                SnippetError::Storage(StorageError::SyncGateClosed { reason }) => {
                    read_only_notice(reason, self.listed_name(id).unwrap_or_default())
                }
                error => UserFacingError::new(
                    ErrorKind::Storage,
                    dbflux_i18n::t!("settings.snippets.error.delete"),
                )
                .with_cause(error.to_string()),
            };
            report_error(told, cx);
            return;
        }

        self.reload_snippets(cx);

        if self.editing_id.as_deref() == Some(id) {
            self.new_form_open = false;
            self.return_to_id = None;
            self.clear_form(window, cx);
        }

        Toast::success(dbflux_i18n::t!("settings.snippets.toast.deleted"))
            .meta_right(now_hms())
            .push(cx);
        cx.notify();
    }

    /// Opens the delete confirmation while a delete is pending. Opening only
    /// when the request changed keeps later renders from stealing focus back.
    pub(super) fn open_delete_confirmation(&mut self, cx: &mut Context<Self>) {
        let Some(id) = self.pending_delete_id.clone() else {
            return;
        };
        let Some(name) = self
            .snippets
            .iter()
            .find(|snippet| snippet.id == id)
            .map(|snippet| snippet.name.clone())
        else {
            self.pending_delete_id = None;
            return;
        };

        let body = dbflux_i18n::t!("settings.snippets.delete.message", name = name);
        let needs_open = !self.delete_confirm.read(cx).is_visible()
            || self.delete_confirm.read(cx).current_body() != Some(body.as_str());

        if needs_open {
            self.delete_confirm.update(cx, |confirm, cx| {
                confirm.open(
                    ConfirmRequest {
                        title: dbflux_i18n::t!("settings.snippets.delete.title"),
                        body,
                        variant: ModalVariant::Danger,
                        confirm_label: dbflux_i18n::t!("settings.snippets.action.delete"),
                    },
                    cx,
                );
            });
        }
    }

    pub(super) fn focus_form_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.editing_field = true;

        match self.form_field {
            SnippetFormField::Name => {
                self.input_name
                    .update(cx, |state, cx| state.focus(window, cx));
            }
            SnippetFormField::Prefix => {
                self.input_prefix
                    .update(cx, |state, cx| state.focus(window, cx));
            }
            SnippetFormField::Body => {
                self.input_body
                    .update(cx, |state, cx| state.focus(window, cx));
            }
            _ => self.editing_field = false,
        }
    }

    pub(super) fn activate_form_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.form_field {
            SnippetFormField::ReadOnlyHelp => {
                self.read_only_help
                    .update(cx, |help, cx| help.toggle_pinned(window, cx));
            }
            SnippetFormField::Name | SnippetFormField::Prefix | SnippetFormField::Body => {
                self.focus_form_field(window, cx);
            }
            SnippetFormField::Language if self.form_read_only(cx).is_none() => {
                self.language_dropdown
                    .update(cx, |dropdown, cx| dropdown.toggle_open(cx));
            }
            SnippetFormField::SaveButton => self.save_snippet(window, cx),
            SnippetFormField::DeleteButton => {
                if let Some(id) = self.editing_id.clone() {
                    self.request_delete_snippet(id, cx);
                }
            }
            SnippetFormField::CancelButton => self.cancel_new_snippet(window, cx),
            SnippetFormField::Language => {}
        }
    }
}
