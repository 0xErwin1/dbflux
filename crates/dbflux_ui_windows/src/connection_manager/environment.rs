//! Environment chips and the safety rule override of the Main tab: which
//! chips the row offers, how the roving cursor moves over them, and which
//! rules the override dropdown lists.

use dbflux_components::controls::{DropdownItem, DropdownSelectionChanged};
use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef, EnvironmentRule};
use gpui::{App, Context};
use uuid::Uuid;

use super::{ConnectionManagerWindow, FormFocus};
use crate::environment_labels::{environment_name, rule_hint, rule_label};

/// One chip of the environment row.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum EnvironmentChip {
    BuiltIn(ConnectionEnvironment),
    Custom(Uuid),
    /// Clears the environment.
    None,
}

impl EnvironmentChip {
    /// The chip a form with these values shows as selected.
    pub(super) fn of_form(
        environment: Option<ConnectionEnvironment>,
        custom_environment_id: Option<Uuid>,
    ) -> Self {
        match (custom_environment_id, environment) {
            (Some(id), _) => Self::Custom(id),
            (None, Some(environment)) => Self::BuiltIn(environment),
            (None, None) => Self::None,
        }
    }

    /// The form values picking this chip sets: the built-in environment and
    /// the custom environment, of which at most one is set.
    pub(super) fn form_values(self) -> (Option<ConnectionEnvironment>, Option<Uuid>) {
        match self {
            Self::BuiltIn(environment) => (Some(environment), None),
            Self::Custom(id) => (None, Some(id)),
            Self::None => (None, None),
        }
    }

    pub(super) fn reference(self) -> Option<EnvironmentRef> {
        match self {
            Self::BuiltIn(environment) => Some(EnvironmentRef::BuiltIn(environment)),
            Self::Custom(id) => Some(EnvironmentRef::Custom(id)),
            Self::None => None,
        }
    }
}

/// The chips of the environment row, in display order: the built-in
/// environments, the custom ones in the order they were added, then the chip
/// that clears the environment.
pub(super) fn environment_chips(catalog: &EnvironmentCatalog) -> Vec<EnvironmentChip> {
    let mut chips = vec![
        EnvironmentChip::BuiltIn(ConnectionEnvironment::Production),
        EnvironmentChip::BuiltIn(ConnectionEnvironment::Staging),
        EnvironmentChip::BuiltIn(ConnectionEnvironment::Development),
    ];

    chips.extend(catalog.definitions().iter().filter_map(
        |definition| match definition.reference {
            EnvironmentRef::Custom(id) => Some(EnvironmentChip::Custom(id)),
            EnvironmentRef::BuiltIn(_) => None,
        },
    ));
    chips.push(EnvironmentChip::None);

    chips
}

/// Index of `current` among `chips`. A chip the catalog no longer lists (a
/// deleted custom environment) falls back to the chip that clears the
/// environment, which is always last.
pub(super) fn environment_chip_index(chips: &[EnvironmentChip], current: EnvironmentChip) -> usize {
    chips
        .iter()
        .position(|chip| *chip == current)
        .unwrap_or_else(|| chips.len().saturating_sub(1))
}

/// The chip the roving cursor lands on after one step left or right from
/// `index`, wrapping at both ends.
pub(super) fn step_environment_chip(count: usize, index: usize, forward: bool) -> usize {
    if count == 0 {
        return 0;
    }

    if forward {
        (index + 1) % count
    } else {
        (index + count - 1) % count
    }
}

/// The rules the override dropdown lists after "Use environment rule". Every
/// rule except "No rule" is a valid tightening: the connection rule combines
/// with the environment's per statement, and "Use environment rule" already
/// means no override.
pub(super) const OVERRIDE_RULES: [EnvironmentRule; 5] = [
    EnvironmentRule::WarnOnly,
    EnvironmentRule::TypedConfirmation,
    EnvironmentRule::RequireApproval,
    EnvironmentRule::BlockDestructive,
    EnvironmentRule::ReadOnly,
];

/// The override a dropdown row stands for; row 0 is "Use environment rule".
pub(super) fn override_for_row(row: usize) -> Option<EnvironmentRule> {
    row.checked_sub(1)
        .and_then(|index| OVERRIDE_RULES.get(index).copied())
}

/// The dropdown row showing `rule`. A stored `None` override, which nothing
/// writes, shows as "Use environment rule" as well.
pub(super) fn override_row(rule: Option<EnvironmentRule>) -> usize {
    rule.and_then(|rule| {
        OVERRIDE_RULES
            .iter()
            .position(|candidate| *candidate == rule)
    })
    .map_or(0, |index| index + 1)
}

impl ConnectionManagerWindow {
    /// Dropdown rows of the safety rule: "Use environment rule", then every
    /// rule of [`OVERRIDE_RULES`].
    pub(super) fn safety_rule_items() -> Vec<DropdownItem> {
        std::iter::once(DropdownItem::with_value(
            dbflux_i18n::t!("connection_manager.safety_rule.inherit"),
            "inherit",
        ))
        .chain(OVERRIDE_RULES.into_iter().map(|rule| {
            DropdownItem::with_value(rule_label(rule), rule.as_str()).hint(rule_hint(rule))
        }))
        .collect()
    }

    pub(super) fn environment_chips(&self, cx: &App) -> Vec<EnvironmentChip> {
        environment_chips(self.app_state.read(cx).environment_catalog())
    }

    pub(super) fn selected_environment_chip(&self) -> EnvironmentChip {
        EnvironmentChip::of_form(self.form.environment, self.form.custom_environment_id)
    }

    pub(super) fn select_environment_chip(&mut self, chip: EnvironmentChip) {
        let (environment, custom_environment_id) = chip.form_values();

        self.form.environment = environment;
        self.form.custom_environment_id = custom_environment_id;
        self.form.environment_cursor = None;
    }

    /// Records the override the dropdown row stands for.
    pub(super) fn handle_safety_rule_selection(
        &mut self,
        event: &DropdownSelectionChanged,
        cx: &mut Context<Self>,
    ) {
        self.form.environment_rule_override = override_for_row(event.index);
        self.form_focus = FormFocus::SafetyRule;
        cx.notify();
    }

    /// Shows the form's override in the dropdown, for a form loaded from a
    /// saved profile.
    pub(super) fn sync_safety_rule_dropdown(&self, cx: &mut Context<Self>) {
        let row = override_row(self.form.environment_rule_override);

        self.form.safety_rule_dropdown.update(cx, |dropdown, cx| {
            dropdown.set_selected_index(Some(row), cx);
        });
    }

    /// Help line under the safety rule: what the selected environment's rule
    /// is, and that the connection rule adds to it.
    pub(super) fn safety_rule_help(&self, cx: &App) -> String {
        let catalog = self.app_state.read(cx).environment_catalog();
        let definition = self
            .selected_environment_chip()
            .reference()
            .and_then(|reference| catalog.definition(reference));

        match definition {
            None => dbflux_i18n::t!("connection_manager.safety_rule.help_no_environment"),
            Some(definition) if definition.rule == EnvironmentRule::None => {
                dbflux_i18n::t!(
                    "connection_manager.safety_rule.help_no_rule",
                    environment = environment_name(definition)
                )
            }
            Some(definition) => dbflux_i18n::t!(
                "connection_manager.safety_rule.help",
                environment = environment_name(definition),
                rule = rule_label(definition.rule)
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::EnvironmentTone;

    fn catalog_with(custom: &[Uuid]) -> EnvironmentCatalog {
        let mut catalog = EnvironmentCatalog::default();
        for (index, id) in custom.iter().enumerate() {
            catalog.upsert_custom(
                *id,
                format!("custom {index}"),
                EnvironmentTone::Success,
                EnvironmentRule::None,
            );
        }
        catalog
    }

    #[test]
    fn chips_list_built_ins_then_custom_environments_then_the_clear_chip() {
        let (first, second) = (Uuid::new_v4(), Uuid::new_v4());

        let chips = environment_chips(&catalog_with(&[first, second]));

        assert_eq!(
            chips,
            vec![
                EnvironmentChip::BuiltIn(ConnectionEnvironment::Production),
                EnvironmentChip::BuiltIn(ConnectionEnvironment::Staging),
                EnvironmentChip::BuiltIn(ConnectionEnvironment::Development),
                EnvironmentChip::Custom(first),
                EnvironmentChip::Custom(second),
                EnvironmentChip::None,
            ]
        );
    }

    #[test]
    fn without_custom_environments_the_row_keeps_its_four_chips() {
        assert_eq!(environment_chips(&EnvironmentCatalog::default()).len(), 4);
    }

    #[test]
    fn the_selected_chip_follows_the_form_values() {
        let id = Uuid::new_v4();
        let chips = environment_chips(&catalog_with(&[id]));

        assert_eq!(
            environment_chip_index(
                &chips,
                EnvironmentChip::of_form(Some(ConnectionEnvironment::Development), None)
            ),
            2
        );
        assert_eq!(
            environment_chip_index(&chips, EnvironmentChip::of_form(None, Some(id))),
            3
        );
        assert_eq!(
            environment_chip_index(&chips, EnvironmentChip::of_form(None, None)),
            4
        );
        assert_eq!(
            environment_chip_index(&chips, EnvironmentChip::Custom(Uuid::new_v4())),
            4,
            "a custom environment the catalog lost shows the clear chip"
        );
    }

    #[test]
    fn picking_a_chip_sets_one_environment_and_clears_the_other() {
        let id = Uuid::new_v4();

        assert_eq!(EnvironmentChip::Custom(id).form_values(), (None, Some(id)));
        assert_eq!(
            EnvironmentChip::BuiltIn(ConnectionEnvironment::Staging).form_values(),
            (Some(ConnectionEnvironment::Staging), None)
        );
        assert_eq!(EnvironmentChip::None.form_values(), (None, None));
    }

    #[test]
    fn the_cursor_roves_both_ways_and_wraps() {
        assert_eq!(step_environment_chip(5, 0, true), 1);
        assert_eq!(step_environment_chip(5, 1, false), 0);
        assert_eq!(step_environment_chip(5, 4, true), 0);
        assert_eq!(step_environment_chip(5, 0, false), 4);
    }

    #[test]
    fn the_safety_rule_rows_carry_the_rule_hints() {
        let items = ConnectionManagerWindow::safety_rule_items();

        assert_eq!(items[0].hint, None, "the inherit row has no hint");
        for (item, rule) in items[1..].iter().zip(OVERRIDE_RULES) {
            assert_eq!(
                item.hint.as_ref().map(|hint| hint.to_string()),
                Some(crate::environment_labels::rule_hint(rule)),
                "{rule:?}"
            );
        }
    }

    #[test]
    fn the_override_dropdown_offers_every_rule_but_no_rule() {
        assert!(!OVERRIDE_RULES.contains(&EnvironmentRule::None));
        assert_eq!(OVERRIDE_RULES.len(), EnvironmentRule::ALL.len() - 1);
        for rule in EnvironmentRule::ALL {
            if rule != EnvironmentRule::None {
                assert!(OVERRIDE_RULES.contains(&rule), "{rule:?} is offered");
            }
        }
    }

    #[test]
    fn override_rows_round_trip_and_row_zero_is_no_override() {
        assert_eq!(override_for_row(0), None);
        assert_eq!(override_row(None), 0);

        for (index, rule) in OVERRIDE_RULES.into_iter().enumerate() {
            assert_eq!(override_for_row(index + 1), Some(rule));
            assert_eq!(override_row(Some(rule)), index + 1);
        }

        assert_eq!(override_for_row(OVERRIDE_RULES.len() + 1), None);
        assert_eq!(override_row(Some(EnvironmentRule::None)), 0);
    }
}
