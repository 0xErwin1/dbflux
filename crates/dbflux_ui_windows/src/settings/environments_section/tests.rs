// Explicit imports: a parent glob would make `#[test]` resolve to
// `gpui::test`, whose expansion recurses without bound.
use super::actions::{NameError, validate_name};
use super::{EnvironmentsField, EnvironmentsSection, rule_items};
use crate::settings::form_section::FormSection as _;
use dbflux_core::{
    ConnectionEnvironment, ConnectionProfile, DbConfig, EnvironmentCatalog, EnvironmentRef,
    EnvironmentRule, EnvironmentTone,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{
    AppContext as _, Entity, ParentElement as _, TestAppContext, VisualTestContext, Window,
};
use std::cell::RefCell;
use std::rc::Rc;
use uuid::Uuid;

struct Harness {
    app_state: Entity<AppStateEntity>,
    section: Entity<EnvironmentsSection>,
}

struct SectionView {
    section: Entity<EnvironmentsSection>,
}

impl gpui::Render for SectionView {
    fn render(
        &mut self,
        _window: &mut Window,
        _cx: &mut gpui::Context<Self>,
    ) -> impl gpui::IntoElement {
        gpui::div().child(self.section.clone())
    }
}

fn open(cx: &mut TestAppContext) -> (Harness, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let slot = Rc::new(RefCell::new(None));
    let (_view, window) = cx.add_window_view({
        let app_state = app_state.clone();
        let slot = slot.clone();
        move |window, cx| {
            let section = cx.new(|cx| EnvironmentsSection::new(app_state.clone(), window, cx));
            slot.borrow_mut().replace(section.clone());
            SectionView { section }
        }
    });
    window.run_until_parked();

    let section = slot.borrow().clone().expect("section built");
    (Harness { app_state, section }, window)
}

impl Harness {
    fn catalog(&self, window: &mut VisualTestContext) -> EnvironmentCatalog {
        window.update(|_, cx| self.app_state.read(cx).environment_catalog().clone())
    }

    /// The catalog as storage holds it, which is what the next start loads.
    fn stored(&self, window: &mut VisualTestContext) -> EnvironmentCatalog {
        window.update(|_, cx| {
            dbflux_app::config_loader::load_environment_catalog(
                self.app_state.read(cx).storage_runtime(),
            )
            .expect("load the stored catalog")
        })
    }

    fn add(&self, name: &str, window: &mut VisualTestContext) {
        window.update(|window, cx| {
            self.section.update(cx, |section, cx| {
                section
                    .new_name
                    .update(cx, |input, cx| input.set_value(name, window, cx));
                section.add_environment(window, cx);
            })
        });
        window.run_until_parked();
    }

    fn custom_id(&self, name: &str, window: &mut VisualTestContext) -> Uuid {
        let catalog = self.catalog(window);

        catalog
            .definitions()
            .iter()
            .find_map(|definition| match definition.reference {
                EnvironmentRef::Custom(id) if definition.name.as_deref() == Some(name) => Some(id),
                _ => None,
            })
            .expect("the custom environment exists")
    }
}

const PRODUCTION: EnvironmentRef = EnvironmentRef::BuiltIn(ConnectionEnvironment::Production);

fn row_of(rule: EnvironmentRule) -> usize {
    EnvironmentRule::ALL
        .iter()
        .position(|candidate| *candidate == rule)
        .expect("a known rule")
}

#[test]
fn names_are_trimmed_and_checked_against_every_environment_ignoring_case() {
    let mut catalog = EnvironmentCatalog::default();
    let qa = Uuid::new_v4();
    catalog.upsert_custom(
        qa,
        "QA".to_string(),
        EnvironmentTone::Success,
        EnvironmentRule::None,
    );

    assert_eq!(
        validate_name(&catalog, "  Sandbox  ", None),
        Ok("Sandbox".to_string())
    );
    assert_eq!(
        validate_name(&catalog, "   ", None),
        Err(NameError::Required)
    );
    assert_eq!(validate_name(&catalog, "qa", None), Err(NameError::Taken));
    assert_eq!(
        validate_name(&catalog, "PRODUCTION", None),
        Err(NameError::Taken),
        "a built-in name is taken too"
    );
    assert_eq!(
        validate_name(&catalog, "qa", Some(qa)),
        Ok("qa".to_string()),
        "an environment may keep its own name"
    );
}

#[gpui::test]
fn the_page_lists_the_built_in_environments_and_no_custom_ones_at_first(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    let (built_in, custom) = window.update(|_, cx| {
        let section = harness.section.read(cx);
        (
            section.built_in_rows().count(),
            section.custom_rows().count(),
        )
    });

    assert_eq!((built_in, custom), (3, 0));
}

#[gpui::test]
fn adding_a_custom_environment_stores_it_and_clears_the_form(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.set_new_tone(EnvironmentTone::Success, cx);
            section.new_rule = EnvironmentRule::RequireApproval;
        })
    });
    window.run_until_parked();
    harness.add("  QA  ", window);

    let id = harness.custom_id("QA", window);
    let definition = harness
        .catalog(window)
        .definition(EnvironmentRef::Custom(id))
        .cloned()
        .expect("the catalog has it");
    assert_eq!(definition.tone, EnvironmentTone::Success);
    assert_eq!(definition.rule, EnvironmentRule::RequireApproval);
    assert_eq!(
        harness.stored(window),
        harness.catalog(window),
        "storage and the catalog agree"
    );

    let (custom_rows, typed, error) = window.update(|_, cx| {
        let section = harness.section.read(cx);
        (
            section.custom_rows().count(),
            section.new_name.read(cx).value().to_string(),
            section.new_name_error.clone(),
        )
    });
    assert_eq!(custom_rows, 1, "the page lists the new environment");
    assert_eq!(typed, "", "the name field is cleared");
    assert_eq!(error, None);
}

#[gpui::test]
fn a_blank_or_used_name_is_refused_under_the_field_and_writes_nothing(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    harness.add("   ", window);
    let blank = window.update(|_, cx| harness.section.read(cx).new_name_error.clone());
    assert_eq!(blank.as_deref(), Some("Enter a name for the environment."));

    harness.add("production", window);
    let used = window.update(|_, cx| harness.section.read(cx).new_name_error.clone());
    assert_eq!(
        used.as_deref(),
        Some("An environment named production already exists.")
    );

    assert_eq!(harness.catalog(window), EnvironmentCatalog::default());
    assert_eq!(harness.stored(window), EnvironmentCatalog::default());
}

#[gpui::test]
fn picking_a_rule_for_a_built_in_environment_is_stored(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.rule_picked(PRODUCTION, row_of(EnvironmentRule::TypedConfirmation), cx);
        })
    });

    assert_eq!(
        harness.catalog(window).rule_for(PRODUCTION),
        EnvironmentRule::TypedConfirmation
    );
    assert_eq!(
        harness.stored(window).rule_for(PRODUCTION),
        EnvironmentRule::TypedConfirmation
    );
    assert_eq!(
        harness
            .catalog(window)
            .rule_for(EnvironmentRef::BuiltIn(ConnectionEnvironment::Staging)),
        EnvironmentRule::None
    );
}

#[gpui::test]
fn the_rule_and_tone_of_a_custom_environment_are_stored(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);
    let id = harness.custom_id("QA", window);

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.rule_picked(
                EnvironmentRef::Custom(id),
                row_of(EnvironmentRule::BlockDestructive),
                cx,
            );
            section.tone_picked(
                id,
                EnvironmentTone::ALL
                    .iter()
                    .position(|tone| *tone == EnvironmentTone::Danger)
                    .expect("a known tone"),
                cx,
            );
        })
    });

    let stored = harness.stored(window);
    let definition = stored
        .definition(EnvironmentRef::Custom(id))
        .cloned()
        .expect("stored");
    assert_eq!(definition.rule, EnvironmentRule::BlockDestructive);
    assert_eq!(definition.tone, EnvironmentTone::Danger);
    assert_eq!(definition.name.as_deref(), Some("QA"), "the name is kept");
    assert_eq!(stored, harness.catalog(window));
}

#[gpui::test]
fn renaming_stores_the_new_name_and_a_used_name_goes_back(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);
    harness.add("Sandbox", window);
    let qa = harness.custom_id("QA", window);

    let type_name = |name: &'static str, window: &mut VisualTestContext| {
        window.update(|window, cx| {
            harness.section.update(cx, |section, cx| {
                let input = section
                    .rows
                    .iter()
                    .find(|row| row.custom_id() == Some(qa))
                    .and_then(|row| row.name_input.clone())
                    .expect("the QA row has a name field");
                input.update(cx, |input, cx| input.set_value(name, window, cx));
                section.rename_from_input(qa, window, cx);
            })
        });
    };

    type_name("  QA west ", window);
    assert_eq!(
        harness
            .stored(window)
            .definition(EnvironmentRef::Custom(qa))
            .and_then(|definition| definition.name.clone())
            .as_deref(),
        Some("QA west")
    );

    type_name("sandbox", window);
    assert_eq!(
        harness
            .stored(window)
            .definition(EnvironmentRef::Custom(qa))
            .and_then(|definition| definition.name.clone())
            .as_deref(),
        Some("QA west"),
        "a name another environment uses is not stored"
    );
    let (notice, shown) = window.update(|_, cx| {
        let section = harness.section.read(cx);
        let input = section
            .rows
            .iter()
            .find(|row| row.custom_id() == Some(qa))
            .and_then(|row| row.name_input.clone())
            .expect("name field");
        (
            section.row_notice.clone(),
            input.read(cx).value().to_string(),
        )
    });
    assert_eq!(
        notice.map(|notice| notice.headline).as_deref(),
        Some("An environment named sandbox already exists.")
    );
    assert_eq!(shown, "QA west", "the field shows the stored name again");
}

#[gpui::test]
fn a_rule_tone_or_name_save_notifies_the_app_state(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);
    let id = harness.custom_id("QA", window);

    let notifications = Rc::new(RefCell::new(0usize));
    let counter = notifications.clone();
    let _subscription = window.update(|_, cx| {
        cx.subscribe(
            &harness.app_state,
            move |_, _: &dbflux_ui_base::AppStateChanged, _| {
                *counter.borrow_mut() += 1;
            },
        )
    });

    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.rule_picked(
                EnvironmentRef::Custom(id),
                row_of(EnvironmentRule::WarnOnly),
                cx,
            );
        })
    });
    window.update(|_, cx| {
        harness.section.update(cx, |section, cx| {
            section.tone_picked(
                id,
                EnvironmentTone::ALL
                    .iter()
                    .position(|tone| *tone == EnvironmentTone::Danger)
                    .expect("a known tone"),
                cx,
            );
        })
    });
    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            let input = section
                .rows
                .iter()
                .find(|row| row.custom_id() == Some(id))
                .and_then(|row| row.name_input.clone())
                .expect("the QA row has a name field");
            input.update(cx, |input, cx| input.set_value("QA west", window, cx));
            section.rename_from_input(id, window, cx);
        })
    });

    assert_eq!(
        *notifications.borrow(),
        3,
        "every save notifies the AppState entity, so sidebar rows and tab tags refresh"
    );
}

#[gpui::test]
fn deleting_an_unused_custom_environment_removes_it(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);
    let id = harness.custom_id("QA", window);

    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.delete_environment(id, window, cx))
    });
    window.run_until_parked();

    assert_eq!(harness.catalog(window), EnvironmentCatalog::default());
    assert_eq!(harness.stored(window), EnvironmentCatalog::default());
    let custom_rows = window.update(|_, cx| harness.section.read(cx).custom_rows().count());
    assert_eq!(custom_rows, 0, "the page shows the empty state again");
}

#[gpui::test]
fn deleting_an_environment_that_connections_use_is_refused_with_the_count(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);
    let id = harness.custom_id("QA", window);

    let profiles: Vec<ConnectionProfile> = (0..3)
        .map(|index| {
            let mut profile =
                ConnectionProfile::new(format!("qa-{index}"), DbConfig::default_postgres());
            profile.custom_environment_id = Some(id);
            profile
        })
        .collect();
    window.update(|_, cx| {
        dbflux_app::config_loader::save_profiles(
            harness.app_state.read(cx).storage_runtime(),
            &profiles,
        )
        .expect("save the profiles");
    });

    window.update(|window, cx| {
        harness
            .section
            .update(cx, |section, cx| section.delete_environment(id, window, cx))
    });
    window.run_until_parked();

    let notice = window.update(|_, cx| harness.section.read(cx).row_notice.clone());
    let notice = notice.expect("the row says why");
    assert_eq!(notice.id, id);
    assert_eq!(notice.headline, "QA is used by 3 connections.");
    assert_eq!(
        notice.detail.as_deref(),
        Some("Move them to another environment before you delete it.")
    );
    assert!(
        harness
            .catalog(window)
            .definition(EnvironmentRef::Custom(id))
            .is_some(),
        "the environment stays"
    );
    assert!(
        harness
            .stored(window)
            .definition(EnvironmentRef::Custom(id))
            .is_some()
    );
}

#[gpui::test]
fn the_form_ring_walks_built_ins_custom_cells_and_the_add_form(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);

    let rows = window.update(|_, cx| harness.section.read(cx).form_rows());

    assert_eq!(
        rows,
        vec![
            vec![EnvironmentsField::BuiltInRule(0)],
            vec![EnvironmentsField::BuiltInRule(1)],
            vec![EnvironmentsField::BuiltInRule(2)],
            vec![
                EnvironmentsField::CustomName(3),
                EnvironmentsField::CustomTone(3),
                EnvironmentsField::CustomRule(3),
                EnvironmentsField::CustomDelete(3),
            ],
            vec![EnvironmentsField::NewName],
            vec![EnvironmentsField::NewTone],
            vec![EnvironmentsField::NewRule],
            vec![EnvironmentsField::AddButton],
        ]
    );
}

#[gpui::test]
fn enter_on_delete_and_add_runs_them_from_the_ring(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);
    harness.add("QA", window);
    let id = harness.custom_id("QA", window);
    let _ = id;

    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section.form_field = EnvironmentsField::CustomDelete(3);
            section.activate_current_field(window, cx);
        })
    });
    window.run_until_parked();
    assert_eq!(
        harness.catalog(window),
        EnvironmentCatalog::default(),
        "Enter on the delete cell deletes"
    );

    window.update(|window, cx| {
        harness.section.update(cx, |section, cx| {
            section
                .new_name
                .update(cx, |input, cx| input.set_value("Demo", window, cx));
            section.form_field = EnvironmentsField::AddButton;
            section.activate_current_field(window, cx);
        })
    });
    window.run_until_parked();
    harness.custom_id("Demo", window);
}

#[gpui::test]
fn left_and_right_step_the_new_environment_tone_and_stop_at_the_ends(cx: &mut TestAppContext) {
    let (harness, window) = open(cx);

    let tone_after = |forward: bool, window: &mut VisualTestContext| {
        window.update(|_, cx| {
            harness.section.update(cx, |section, cx| {
                section.step_new_tone(forward, cx);
                section.new_tone
            })
        })
    };

    assert_eq!(tone_after(true, window), EnvironmentTone::Danger);
    assert_eq!(
        tone_after(true, window),
        EnvironmentTone::Danger,
        "the last tone"
    );
    for _ in 0..5 {
        tone_after(false, window);
    }
    assert_eq!(
        tone_after(false, window),
        EnvironmentTone::Neutral,
        "the first tone"
    );
}

#[::core::prelude::v1::test]
fn every_rule_row_carries_its_hint() {
    let items = rule_items();

    assert_eq!(items.len(), EnvironmentRule::ALL.len());
    for (item, rule) in items.iter().zip(EnvironmentRule::ALL) {
        assert_eq!(
            item.hint.as_ref().map(|hint| hint.to_string()),
            Some(crate::environment_labels::rule_hint(rule)),
            "{rule:?}"
        );
    }
}
