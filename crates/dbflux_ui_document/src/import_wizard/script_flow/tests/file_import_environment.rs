//! The environment safety rules on the file and folder import: a rule that
//! stops a class the chosen mapping modes imply keeps every write away from
//! the connection and returns the wizard to its configure step.

use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef, EnvironmentRule};
use dbflux_transfer::TableMappingMode;
use dbflux_transfer::manifest::ManifestTable;

use super::support::{FakeKind, Opened, ScriptFake, open_wizard};
use crate::import_wizard::{TableImportConfig, WizardStep};

fn configured<'a>(
    cx: &'a mut gpui::TestAppContext,
    fake: std::sync::Arc<ScriptFake>,
    rule: Option<EnvironmentRule>,
    mode: TableMappingMode,
) -> Opened<'a> {
    let opened = open_wizard(cx, fake, false);
    let table = ManifestTable {
        schema: None,
        name: "people".to_string(),
        file: "people.csv".to_string(),
        format: "csv".to_string(),
        columns: Vec::new(),
        row_count: 0,
        fk_order_index: 0,
        options: dbflux_export::FormatOptions::default(),
    };
    opened.wizard.update(opened.window, |this, cx| {
        let mut config = TableImportConfig::new(&table, true, Vec::new());
        config.mapping_mode = mode;
        this.manifest_dir = Some(std::env::temp_dir().join("dbflux-no-such-import-folder"));
        this.build_rows(vec![config], cx);
        this.step = WizardStep::Configure;
    });
    opened.window.update(|_, cx| {
        let wizard = opened.wizard.read(cx);
        let (app_state, profile_id) = (
            wizard.app_state.clone(),
            wizard.profile_id.expect("profile"),
        );
        app_state.update(cx, |state, _| {
            let mut catalog = EnvironmentCatalog::default();
            if let Some(rule) = rule {
                catalog.set_rule(
                    EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                    rule,
                );
            }
            state.set_environment_catalog(catalog);
            if let Some(connected) = state.connections_mut().get_mut(&profile_id) {
                connected.profile.environment = Some(ConnectionEnvironment::Production);
            }
        });
    });
    opened
}

fn start(opened: &mut Opened<'_>) -> (WizardStep, bool) {
    opened
        .wizard
        .update(opened.window, |this, cx| this.start_import(cx));
    opened.window.run_until_parked();
    opened.window.update(|_, cx| {
        let wizard = opened.wizard.read(cx);
        (wizard.step, wizard.running)
    })
}

#[gpui::test]
fn a_read_only_environment_refuses_the_import(cx: &mut gpui::TestAppContext) {
    let fake = ScriptFake::new(FakeKind::SQL);
    let mut opened = configured(
        cx,
        fake.clone(),
        Some(EnvironmentRule::ReadOnly),
        TableMappingMode::Existing,
    );

    let (step, running) = start(&mut opened);

    assert_eq!(step, WizardStep::Configure);
    assert!(!running);
    assert!(fake.executed().is_empty(), "{:?}", fake.executed());
}

#[gpui::test]
fn block_destructive_refuses_a_truncating_import_but_not_an_appending_one(
    cx: &mut gpui::TestAppContext,
) {
    let fake = ScriptFake::new(FakeKind::SQL);
    let mut opened = configured(
        cx,
        fake.clone(),
        Some(EnvironmentRule::BlockDestructive),
        TableMappingMode::Truncate,
    );
    let (step, running) = start(&mut opened);
    assert_eq!(step, WizardStep::Configure);
    assert!(!running);
    assert!(fake.executed().is_empty());

    let mut opened = configured(
        cx,
        ScriptFake::new(FakeKind::SQL),
        Some(EnvironmentRule::BlockDestructive),
        TableMappingMode::Existing,
    );
    let (step, _) = start(&mut opened);
    assert_ne!(step, WizardStep::Configure, "an append is not destructive");
}

#[gpui::test]
fn typed_confirmation_and_approval_refuse_the_import(cx: &mut gpui::TestAppContext) {
    for rule in [
        EnvironmentRule::TypedConfirmation,
        EnvironmentRule::RequireApproval,
    ] {
        let mut opened = configured(
            cx,
            ScriptFake::new(FakeKind::SQL),
            Some(rule),
            TableMappingMode::Existing,
        );
        let (step, running) = start(&mut opened);
        assert_eq!(step, WizardStep::Configure, "{rule:?}");
        assert!(!running, "{rule:?}");
    }
}

#[gpui::test]
fn no_rule_lets_the_import_start(cx: &mut gpui::TestAppContext) {
    let mut opened = configured(
        cx,
        ScriptFake::new(FakeKind::SQL),
        None,
        TableMappingMode::Truncate,
    );
    let (step, _) = start(&mut opened);
    assert_ne!(step, WizardStep::Configure);
}
