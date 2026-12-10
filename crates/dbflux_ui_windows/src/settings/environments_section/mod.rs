//! Settings > Environments: the built-in environments with their safety rule,
//! the custom environments (name, tone, rule, delete) and the form that adds
//! one. Every change is written through `AppState` (storage first, then the
//! catalog the execution gates read), so there is nothing to save.

mod actions;
mod keys;
mod render;

use super::SettingsSection;
use super::SettingsSectionId;
use super::form_section::FormSection;
use super::section_trait::SectionFocusEvent;
use dbflux_components::controls::{Dropdown, DropdownItem, DropdownSelectionChanged};
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_core::{EnvironmentRef, EnvironmentRule, EnvironmentTone};
use dbflux_ui_base::AppStateEntity;
use gpui::prelude::*;
use gpui::*;
use uuid::Uuid;

use crate::environment_labels::{rule_hint, rule_label, tone_label};

#[cfg(test)]
mod tests;

/// Tone the add form starts on.
const DEFAULT_NEW_TONE: EnvironmentTone = EnvironmentTone::Warning;

/// The page is one form ring; the trait wants a list and a form area, and
/// both are the page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EnvironmentsFocus {
    Page,
}

/// A stop of the form ring. Row indexes are positions in
/// [`EnvironmentsSection::rows`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EnvironmentsField {
    BuiltInRule(usize),
    CustomName(usize),
    CustomTone(usize),
    CustomRule(usize),
    CustomDelete(usize),
    NewName,
    NewTone,
    NewRule,
    AddButton,
}

/// One environment row and the controls it owns.
pub(super) struct EnvironmentRow {
    pub(super) reference: EnvironmentRef,
    pub(super) rule_dropdown: Entity<Dropdown>,
    /// Name input and tone dropdown, which only custom environments have.
    pub(super) name_input: Option<Entity<InputState>>,
    pub(super) tone_dropdown: Option<Entity<Dropdown>>,
}

impl EnvironmentRow {
    pub(super) fn custom_id(&self) -> Option<Uuid> {
        match self.reference {
            EnvironmentRef::Custom(id) => Some(id),
            EnvironmentRef::BuiltIn(_) => None,
        }
    }
}

/// A message shown under a custom row: a delete that was refused, or a name
/// that was not accepted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RowNotice {
    pub(super) id: Uuid,
    pub(super) headline: String,
    pub(super) detail: Option<String>,
}

pub(super) struct EnvironmentsSection {
    pub(super) app_state: Entity<AppStateEntity>,
    /// Built-in environments first, then the custom ones, as the catalog
    /// lists them.
    pub(super) rows: Vec<EnvironmentRow>,
    pub(super) row_notice: Option<RowNotice>,
    pub(super) new_name: Entity<InputState>,
    pub(super) new_tone: EnvironmentTone,
    pub(super) new_rule: EnvironmentRule,
    pub(super) new_rule_dropdown: Entity<Dropdown>,
    /// Error under the add form's name field.
    pub(super) new_name_error: Option<String>,
    pub(super) form_field: EnvironmentsField,
    pub(super) editing_field: bool,
    pub(super) content_focused: bool,
    pub(super) switching_input: bool,
    /// Subscriptions of the controls in `rows`; replaced with them.
    row_subscriptions: Vec<Subscription>,
    _subscriptions: Vec<Subscription>,
}

/// Dropdown rows of a safety rule: every rule, "No rule" first.
pub(super) fn rule_items() -> Vec<DropdownItem> {
    EnvironmentRule::ALL
        .into_iter()
        .map(|rule| DropdownItem::with_value(rule_label(rule), rule.as_str()).hint(rule_hint(rule)))
        .collect()
}

pub(super) fn rule_row(rule: EnvironmentRule) -> usize {
    EnvironmentRule::ALL
        .iter()
        .position(|candidate| *candidate == rule)
        .unwrap_or(0)
}

pub(super) fn tone_items() -> Vec<DropdownItem> {
    EnvironmentTone::ALL
        .into_iter()
        .map(|tone| DropdownItem::with_value(tone_label(tone), tone.as_str()))
        .collect()
}

pub(super) fn tone_row(tone: EnvironmentTone) -> usize {
    EnvironmentTone::ALL
        .iter()
        .position(|candidate| *candidate == tone)
        .unwrap_or(0)
}

/// Element id suffix of an environment: the built-in id or the UUID.
pub(super) fn reference_key(reference: EnvironmentRef) -> String {
    match reference {
        EnvironmentRef::BuiltIn(environment) => environment.as_str().to_string(),
        EnvironmentRef::Custom(id) => id.to_string(),
    }
}

impl EnvironmentsSection {
    pub(super) fn new(
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let new_name = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(dbflux_i18n::t!("settings.environments.name_placeholder"))
        });
        let new_rule_dropdown = cx.new(|_cx| {
            Dropdown::new("env-new-rule")
                .items(rule_items())
                .selected_index(Some(0))
                .aria_label(dbflux_i18n::t!("settings.environments.rule_label"))
        });

        let new_name_subscription = cx.subscribe(&new_name, |this, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::Change) && this.new_name_error.take().is_some() {
                cx.notify();
            }
        });
        let new_rule_subscription = cx.subscribe(
            &new_rule_dropdown,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.new_rule = EnvironmentRule::ALL
                    .get(event.index)
                    .copied()
                    .unwrap_or_default();
                this.form_field = EnvironmentsField::NewRule;
                cx.notify();
            },
        );

        let mut section = Self {
            app_state,
            rows: Vec::new(),
            row_notice: None,
            new_name,
            new_tone: DEFAULT_NEW_TONE,
            new_rule: EnvironmentRule::None,
            new_rule_dropdown,
            new_name_error: None,
            form_field: EnvironmentsField::BuiltInRule(0),
            editing_field: false,
            content_focused: false,
            switching_input: false,
            row_subscriptions: Vec::new(),
            _subscriptions: vec![new_name_subscription, new_rule_subscription],
        };

        section.rebuild_rows(window, cx);
        section
    }

    /// Builds the row controls from the catalog `AppState` holds now.
    pub(super) fn rebuild_rows(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let definitions = self
            .app_state
            .read(cx)
            .environment_catalog()
            .definitions()
            .to_vec();

        self.rows.clear();
        self.row_subscriptions.clear();

        for definition in definitions {
            let reference = definition.reference;
            let key = reference_key(reference);

            let rule_dropdown = cx.new(|_cx| {
                Dropdown::new(SharedString::from(format!("env-rule-{key}")))
                    .items(rule_items())
                    .selected_index(Some(rule_row(definition.rule)))
            });
            self.row_subscriptions.push(cx.subscribe(
                &rule_dropdown,
                move |this, _, event: &DropdownSelectionChanged, cx| {
                    this.rule_picked(reference, event.index, cx);
                },
            ));

            let (name_input, tone_dropdown) = match reference {
                EnvironmentRef::BuiltIn(_) => (None, None),
                EnvironmentRef::Custom(id) => {
                    let name = definition.name.clone().unwrap_or_default();
                    let name_input = cx.new(|cx| {
                        InputState::new(window, cx)
                            .placeholder(dbflux_i18n::t!("settings.environments.name_placeholder"))
                            .default_value(name)
                    });
                    self.row_subscriptions.push(cx.subscribe_in(
                        &name_input,
                        window,
                        move |this, _, event: &InputEvent, window, cx| {
                            if matches!(event, InputEvent::Blur | InputEvent::PressEnter { .. }) {
                                this.rename_from_input(id, window, cx);
                            }
                        },
                    ));

                    let tone_dropdown = cx.new(|_cx| {
                        Dropdown::new(SharedString::from(format!("env-tone-{key}")))
                            .items(tone_items())
                            .selected_index(Some(tone_row(definition.tone)))
                    });
                    self.row_subscriptions.push(cx.subscribe(
                        &tone_dropdown,
                        move |this, _, event: &DropdownSelectionChanged, cx| {
                            this.tone_picked(id, event.index, cx);
                        },
                    ));

                    (Some(name_input), Some(tone_dropdown))
                }
            };

            self.rows.push(EnvironmentRow {
                reference,
                rule_dropdown,
                name_input,
                tone_dropdown,
            });
        }

        self.validate_form_field();
        cx.notify();
    }

    pub(super) fn custom_rows(&self) -> impl Iterator<Item = (usize, &EnvironmentRow)> {
        self.rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.custom_id().is_some())
    }

    pub(super) fn built_in_rows(&self) -> impl Iterator<Item = (usize, &EnvironmentRow)> {
        self.rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.custom_id().is_none())
    }

    /// The open dropdown under the cursor, which takes the menu keys.
    pub(super) fn open_dropdown(&self, cx: &App) -> Option<Entity<Dropdown>> {
        self.dropdown_of(self.form_field)
            .filter(|dropdown| dropdown.read(cx).is_open())
    }

    fn dropdown_of(&self, field: EnvironmentsField) -> Option<Entity<Dropdown>> {
        match field {
            EnvironmentsField::BuiltInRule(index) | EnvironmentsField::CustomRule(index) => {
                self.rows.get(index).map(|row| row.rule_dropdown.clone())
            }
            EnvironmentsField::CustomTone(index) => self
                .rows
                .get(index)
                .and_then(|row| row.tone_dropdown.clone()),
            EnvironmentsField::NewRule => Some(self.new_rule_dropdown.clone()),
            _ => None,
        }
    }
}

impl FormSection for EnvironmentsSection {
    type Focus = EnvironmentsFocus;
    type FormField = EnvironmentsField;

    fn focus_area(&self) -> Self::Focus {
        EnvironmentsFocus::Page
    }

    fn set_focus_area(&mut self, _focus: Self::Focus) {}

    fn form_field(&self) -> Self::FormField {
        self.form_field
    }

    fn set_form_field(&mut self, field: Self::FormField) {
        self.form_field = field;
    }

    fn editing_field(&self) -> bool {
        self.editing_field
    }

    fn set_editing_field(&mut self, editing: bool) {
        self.editing_field = editing;
    }

    fn switching_input(&self) -> bool {
        self.switching_input
    }

    fn set_switching_input(&mut self, switching: bool) {
        self.switching_input = switching;
    }

    fn content_focused(&self) -> bool {
        self.content_focused
    }

    fn list_focus() -> Self::Focus {
        EnvironmentsFocus::Page
    }

    fn form_focus() -> Self::Focus {
        EnvironmentsFocus::Page
    }

    fn first_form_field() -> Self::FormField {
        EnvironmentsField::BuiltInRule(0)
    }

    fn form_rows(&self) -> Vec<Vec<Self::FormField>> {
        let mut rows: Vec<Vec<EnvironmentsField>> = self
            .built_in_rows()
            .map(|(index, _)| vec![EnvironmentsField::BuiltInRule(index)])
            .collect();

        rows.extend(self.custom_rows().map(|(index, _)| {
            vec![
                EnvironmentsField::CustomName(index),
                EnvironmentsField::CustomTone(index),
                EnvironmentsField::CustomRule(index),
                EnvironmentsField::CustomDelete(index),
            ]
        }));

        rows.push(vec![EnvironmentsField::NewName]);
        rows.push(vec![EnvironmentsField::NewTone]);
        rows.push(vec![EnvironmentsField::NewRule]);
        rows.push(vec![EnvironmentsField::AddButton]);

        rows
    }

    fn is_input_field(field: Self::FormField) -> bool {
        matches!(
            field,
            EnvironmentsField::CustomName(_) | EnvironmentsField::NewName
        )
    }

    fn focus_current_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.focus_field(window, cx);
    }

    fn activate_current_field(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.activate_field(window, cx);
    }
}

impl SettingsSection for EnvironmentsSection {
    fn section_id(&self) -> SettingsSectionId {
        SettingsSectionId::Environments
    }

    fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        EnvironmentsSection::handle_key_event(self, event, window, cx);
    }

    fn focus_in(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = true;
        cx.notify();
    }

    fn focus_out(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = false;
        self.editing_field = false;
        cx.notify();
    }
}

impl EventEmitter<SectionFocusEvent> for EnvironmentsSection {}

impl Render for EnvironmentsSection {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.render_page(cx)
    }
}
