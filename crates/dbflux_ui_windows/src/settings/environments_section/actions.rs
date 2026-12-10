use super::{EnvironmentsField, EnvironmentsSection, RowNotice, rule_row, tone_row};
use crate::environment_labels::environment_name;
use dbflux_core::{EnvironmentCatalog, EnvironmentRef, EnvironmentRule, EnvironmentTone};
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::environments::{EnvironmentDeleteOutcome, KeptReason};
use dbflux_ui_base::AppStateChanged;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::*;
use uuid::Uuid;

/// Why a name was not accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NameError {
    Required,
    Taken,
}

/// Trims `name` and checks it against every environment name, ignoring case.
/// `own` is the environment being renamed, which may keep its name.
pub(super) fn validate_name(
    catalog: &EnvironmentCatalog,
    name: &str,
    own: Option<Uuid>,
) -> Result<String, NameError> {
    let name = name.trim();

    if name.is_empty() {
        return Err(NameError::Required);
    }

    let taken = catalog.definitions().iter().any(|definition| {
        own.is_none_or(|id| definition.reference != EnvironmentRef::Custom(id))
            && environment_name(definition).to_lowercase() == name.to_lowercase()
    });

    if taken {
        return Err(NameError::Taken);
    }

    Ok(name.to_string())
}

fn name_error_message(error: NameError, name: &str) -> String {
    match error {
        NameError::Required => dbflux_i18n::t!("settings.environments.name_required"),
        NameError::Taken => dbflux_i18n::t!("settings.environments.name_taken", name = name),
    }
}

fn report_save_failed(error: &StorageError, cx: &mut App) {
    report_error(
        UserFacingError::new(
            ErrorKind::Storage,
            dbflux_i18n::t!("settings.environments.save_failed", error = error),
        )
        .with_cause(error.to_string()),
        cx,
    );
}

fn report_delete_failed(error: &StorageError, cx: &mut App) {
    report_error(
        UserFacingError::new(
            ErrorKind::Storage,
            dbflux_i18n::t!("settings.environments.delete_failed", error = error),
        )
        .with_cause(error.to_string()),
        cx,
    );
}

impl EnvironmentsSection {
    /// Tells the rest of the app the catalog changed, so the sidebar rows and
    /// tab tags that show an environment refresh, as other settings writers
    /// do.
    fn notify_catalog_changed(&self, cx: &mut Context<Self>) {
        self.app_state.update(cx, |_, cx| cx.emit(AppStateChanged));
    }

    /// A rule was picked in the dropdown of `reference`. A failed write puts
    /// the dropdown back on the rule the catalog still has.
    pub(super) fn rule_picked(
        &mut self,
        reference: EnvironmentRef,
        row: usize,
        cx: &mut Context<Self>,
    ) {
        let rule = EnvironmentRule::ALL.get(row).copied().unwrap_or_default();

        if self
            .app_state
            .read(cx)
            .environment_catalog()
            .rule_for(reference)
            == rule
        {
            return;
        }

        let result = self
            .app_state
            .update(cx, |state, _| state.save_environment_rule(reference, rule));

        match result {
            Ok(true) => self.notify_catalog_changed(cx),
            Ok(false) => {}
            Err(error) => {
                report_save_failed(&error, cx);
                self.restore_rule_dropdown(reference, cx);
            }
        }

        cx.notify();
    }

    fn restore_rule_dropdown(&mut self, reference: EnvironmentRef, cx: &mut Context<Self>) {
        let stored = self
            .app_state
            .read(cx)
            .environment_catalog()
            .rule_for(reference);

        if let Some(row) = self.rows.iter().find(|row| row.reference == reference) {
            row.rule_dropdown.update(cx, |dropdown, cx| {
                dropdown.set_selected_index(Some(rule_row(stored)), cx);
            });
        }
    }

    /// A tone was picked in the dropdown of the custom environment `id`.
    pub(super) fn tone_picked(&mut self, id: Uuid, row: usize, cx: &mut Context<Self>) {
        let Some(tone) = EnvironmentTone::ALL.get(row).copied() else {
            return;
        };
        let reference = EnvironmentRef::Custom(id);
        let Some(definition) = self
            .app_state
            .read(cx)
            .environment_catalog()
            .definition(reference)
            .cloned()
        else {
            return;
        };

        if definition.tone == tone {
            return;
        }

        let result = self.app_state.update(cx, |state, _| {
            state.save_custom_environment(
                id,
                definition.name.clone().unwrap_or_default(),
                tone,
                definition.rule,
            )
        });

        if let Err(error) = result {
            report_save_failed(&error, cx);

            if let Some(dropdown) = self
                .rows
                .iter()
                .find(|row| row.reference == reference)
                .and_then(|row| row.tone_dropdown.clone())
            {
                dropdown.update(cx, |dropdown, cx| {
                    dropdown.set_selected_index(Some(tone_row(definition.tone)), cx);
                });
            }
        } else {
            self.notify_catalog_changed(cx);
        }

        cx.notify();
    }

    /// Stores the name typed in the row of `id`. A name that is empty or
    /// already used is not stored: the field goes back to the stored name and
    /// the row says why.
    pub(super) fn rename_from_input(
        &mut self,
        id: Uuid,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let reference = EnvironmentRef::Custom(id);
        let Some(input) = self
            .rows
            .iter()
            .find(|row| row.reference == reference)
            .and_then(|row| row.name_input.clone())
        else {
            return;
        };
        let Some(definition) = self
            .app_state
            .read(cx)
            .environment_catalog()
            .definition(reference)
            .cloned()
        else {
            return;
        };

        let typed = input.read(cx).value().to_string();
        let stored = definition.name.clone().unwrap_or_default();

        if typed == stored {
            return;
        }

        let validated = validate_name(
            self.app_state.read(cx).environment_catalog(),
            &typed,
            Some(id),
        );

        match validated {
            Ok(name) if name == stored => {
                input.update(cx, |input, cx| input.set_value(name, window, cx));
            }
            Ok(name) => {
                let result = self.app_state.update(cx, |state, _| {
                    state.save_custom_environment(
                        id,
                        name.clone(),
                        definition.tone,
                        definition.rule,
                    )
                });

                match result {
                    Ok(()) => {
                        input.update(cx, |input, cx| input.set_value(name, window, cx));
                        self.drop_notice_of(id);
                        self.notify_catalog_changed(cx);
                    }
                    Err(error) => {
                        report_save_failed(&error, cx);
                        input.update(cx, |input, cx| input.set_value(stored, window, cx));
                    }
                }
            }
            Err(error) => {
                self.row_notice = Some(RowNotice {
                    id,
                    headline: name_error_message(error, typed.trim()),
                    detail: None,
                });
                input.update(cx, |input, cx| input.set_value(stored, window, cx));
            }
        }

        cx.notify();
    }

    fn drop_notice_of(&mut self, id: Uuid) {
        if self
            .row_notice
            .as_ref()
            .is_some_and(|notice| notice.id == id)
        {
            self.row_notice = None;
        }
    }

    /// Deletes the custom environment `id`, unless connections still use it:
    /// then it stays and its row says how many do.
    pub(super) fn delete_environment(
        &mut self,
        id: Uuid,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let name = self
            .app_state
            .read(cx)
            .environment_catalog()
            .definition(EnvironmentRef::Custom(id))
            .map(environment_name)
            .unwrap_or_default();

        let outcome = self
            .app_state
            .update(cx, |state, _| state.delete_custom_environment(id));

        match outcome {
            Ok(EnvironmentDeleteOutcome::Kept(KeptReason::AssignedToProfiles(count))) => {
                self.row_notice = Some(RowNotice {
                    id,
                    headline: used_by_message(&name, count),
                    detail: Some(dbflux_i18n::t!("settings.environments.used_hint")),
                });
            }
            Ok(EnvironmentDeleteOutcome::Kept(KeptReason::BuiltIn)) => {}
            Ok(EnvironmentDeleteOutcome::Deleted | EnvironmentDeleteOutcome::NotFound) => {
                self.row_notice = None;
                self.rebuild_rows(window, cx);
                self.notify_catalog_changed(cx);
            }
            Err(error) => report_delete_failed(&error, cx),
        }

        cx.notify();
    }

    /// Adds the environment the form describes. A name that is empty or
    /// already used is refused under the name field.
    pub(super) fn add_environment(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let typed = self.new_name.read(cx).value().to_string();
        let validated = validate_name(self.app_state.read(cx).environment_catalog(), &typed, None);

        let name = match validated {
            Ok(name) => name,
            Err(error) => {
                self.new_name_error = Some(name_error_message(error, typed.trim()));
                self.form_field = EnvironmentsField::NewName;
                cx.notify();
                return;
            }
        };

        let (tone, rule) = (self.new_tone, self.new_rule);
        let result = self.app_state.update(cx, |state, _| {
            state.save_custom_environment(Uuid::new_v4(), name, tone, rule)
        });

        match result {
            Ok(()) => {
                self.new_name
                    .update(cx, |input, cx| input.set_value("", window, cx));
                self.new_rule = EnvironmentRule::None;
                self.new_rule_dropdown.update(cx, |dropdown, cx| {
                    dropdown.set_selected_index(Some(0), cx);
                });
                self.new_name_error = None;
                self.rebuild_rows(window, cx);
                self.notify_catalog_changed(cx);
            }
            Err(error) => report_save_failed(&error, cx),
        }

        cx.notify();
    }

    /// Picks the tone of the add form.
    pub(super) fn set_new_tone(&mut self, tone: EnvironmentTone, cx: &mut Context<Self>) {
        self.new_tone = tone;
        self.form_field = EnvironmentsField::NewTone;
        cx.notify();
    }

    /// Steps the add form's tone left or right, stopping at either end.
    pub(super) fn step_new_tone(&mut self, forward: bool, cx: &mut Context<Self>) {
        let current = tone_row(self.new_tone);
        let next = if forward {
            (current + 1).min(EnvironmentTone::ALL.len() - 1)
        } else {
            current.saturating_sub(1)
        };

        if let Some(tone) = EnvironmentTone::ALL.get(next).copied() {
            self.set_new_tone(tone, cx);
        }
    }

    /// Gives keyboard focus to the input under the cursor.
    pub(super) fn focus_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let input = match self.form_field {
            EnvironmentsField::NewName => Some(self.new_name.clone()),
            EnvironmentsField::CustomName(index) => {
                self.rows.get(index).and_then(|row| row.name_input.clone())
            }
            _ => None,
        };

        self.editing_field = input.is_some();

        if let Some(input) = input {
            input.update(cx, |input, cx| input.focus(window, cx));
        }
    }

    /// Enter on the field under the cursor.
    pub(super) fn activate_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.form_field {
            EnvironmentsField::NewName | EnvironmentsField::CustomName(_) => {
                self.focus_field(window, cx);
            }
            EnvironmentsField::BuiltInRule(_)
            | EnvironmentsField::CustomRule(_)
            | EnvironmentsField::CustomTone(_)
            | EnvironmentsField::NewRule => {
                if let Some(dropdown) = self.dropdown_of_cursor() {
                    dropdown.update(cx, |dropdown, cx| dropdown.open(cx));
                }
            }
            EnvironmentsField::CustomDelete(index) => {
                if let Some(id) = self.rows.get(index).and_then(|row| row.custom_id()) {
                    self.delete_environment(id, window, cx);
                }
            }
            EnvironmentsField::NewTone => self.step_new_tone(true, cx),
            EnvironmentsField::AddButton => self.add_environment(window, cx),
        }
    }

    fn dropdown_of_cursor(&self) -> Option<Entity<dbflux_components::controls::Dropdown>> {
        self.dropdown_of(self.form_field)
    }

    /// Keeps the cursor on a stop that exists after the rows changed.
    pub(super) fn validate_form_field(&mut self) {
        <Self as super::FormSection>::validate_form_field(self);
    }
}

fn used_by_message(name: &str, count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("settings.environments.used_by_one", name = name)
    } else {
        dbflux_i18n::t!(
            "settings.environments.used_by_many",
            name = name,
            count = count
        )
    }
}
