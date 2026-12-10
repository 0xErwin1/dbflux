//! The environment safety rules on "Run script": a rule that stops the
//! script's classes keeps every statement from reaching the connection.

use std::sync::Arc;

use dbflux_core::{ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef, EnvironmentRule};

use super::support::{
    FakeKind, Opened, SCRIPT, Scratch, ScriptFake, WRITE_SCRIPT, open_wizard, pick,
};

/// A wizard on Confirm with `script` picked, on a production profile whose
/// environment carries `rule`.
fn on_confirm<'a>(
    cx: &'a mut gpui::TestAppContext,
    fake: Arc<ScriptFake>,
    scratch: &Scratch,
    script: &str,
    rule: EnvironmentRule,
) -> Opened<'a> {
    let mut opened = open_wizard(cx, fake, false);
    opened.window.update(|_, cx| {
        let wizard = opened.wizard.read(cx);
        let (app_state, profile_id) = (
            wizard.app_state.clone(),
            wizard.profile_id.expect("profile"),
        );
        app_state.update(cx, |state, _| {
            let mut catalog = EnvironmentCatalog::default();
            catalog.set_rule(
                EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                rule,
            );
            state.set_environment_catalog(catalog);
            if let Some(connected) = state.connections_mut().get_mut(&profile_id) {
                connected.profile.environment = Some(ConnectionEnvironment::Production);
            }
        });
    });
    pick(&mut opened, scratch.write("shop.sql", script.as_bytes()));
    opened
        .wizard
        .update(opened.window, |this, cx| this.continue_script(cx));

    opened
}

fn run_script(opened: &mut Opened<'_>) {
    opened
        .wizard
        .update(opened.window, |this, cx| this.run_script_confirmed(cx));
    opened.window.run_until_parked();
}

#[gpui::test]
fn a_read_only_environment_keeps_the_script_from_running(cx: &mut gpui::TestAppContext) {
    let scratch = Scratch::new("env-read-only");
    let fake = ScriptFake::new(FakeKind::SQL);
    let mut opened = on_confirm(
        cx,
        fake.clone(),
        &scratch,
        WRITE_SCRIPT,
        EnvironmentRule::ReadOnly,
    );

    run_script(&mut opened);

    assert!(fake.executed().is_empty(), "{:?}", fake.executed());
}

#[gpui::test]
fn block_destructive_refuses_a_script_with_a_delete_even_beside_a_create(
    cx: &mut gpui::TestAppContext,
) {
    let scratch = Scratch::new("env-destructive");
    let fake = ScriptFake::new(FakeKind::SQL);
    let mut opened = on_confirm(
        cx,
        fake.clone(),
        &scratch,
        SCRIPT,
        EnvironmentRule::BlockDestructive,
    );

    run_script(&mut opened);

    assert!(fake.executed().is_empty(), "{:?}", fake.executed());
}

#[gpui::test]
fn typed_confirmation_and_approval_refuse_where_the_wizard_has_no_such_path(
    cx: &mut gpui::TestAppContext,
) {
    for rule in [
        EnvironmentRule::TypedConfirmation,
        EnvironmentRule::RequireApproval,
    ] {
        let scratch = Scratch::new("env-no-path");
        let fake = ScriptFake::new(FakeKind::SQL);
        let mut opened = on_confirm(cx, fake.clone(), &scratch, WRITE_SCRIPT, rule);

        run_script(&mut opened);

        assert!(
            fake.executed().is_empty(),
            "{rule:?}: {:?}",
            fake.executed()
        );
    }
}

#[gpui::test]
fn a_warn_only_environment_runs_the_script(cx: &mut gpui::TestAppContext) {
    let scratch = Scratch::new("env-warn");
    let fake = ScriptFake::new(FakeKind::SQL);
    let mut opened = on_confirm(
        cx,
        fake.clone(),
        &scratch,
        WRITE_SCRIPT,
        EnvironmentRule::WarnOnly,
    );

    run_script(&mut opened);

    assert!(
        !fake.executed().is_empty(),
        "the script runs after the warning"
    );
}
