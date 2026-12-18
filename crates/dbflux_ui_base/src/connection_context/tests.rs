use bolt::primitives::BadgeTone;
use dbflux_app::machine_links::MachineHealth;
use dbflux_core::{
    ConnectionEnvironment, EnvironmentDefinition, EnvironmentRef, EnvironmentRule, EnvironmentTone,
};
use gpui::{
    Context, IntoElement, ParentElement as _, Render, Styled as _, TestAppContext, Window, div, px,
};

use super::{
    connection_accessible_name, is_production, machine_segment, machine_tooltip, production_ring,
    production_tooltip,
};

fn definition(environment: ConnectionEnvironment) -> EnvironmentDefinition {
    EnvironmentDefinition {
        reference: EnvironmentRef::BuiltIn(environment),
        name: None,
        tone: EnvironmentTone::Danger,
        rule: EnvironmentRule::TypedConfirmation,
    }
}

#[test]
fn only_the_built_in_production_environment_is_production() {
    assert!(is_production(&definition(
        ConnectionEnvironment::Production
    )));
    assert!(!is_production(&definition(ConnectionEnvironment::Staging)));
    assert!(!is_production(&definition(
        ConnectionEnvironment::Development
    )));

    let custom = EnvironmentDefinition {
        reference: EnvironmentRef::Custom(uuid::Uuid::nil()),
        name: Some("Production".to_string()),
        tone: EnvironmentTone::Danger,
        rule: EnvironmentRule::TypedConfirmation,
    };
    assert!(!is_production(&custom));
}

#[test]
fn a_healthy_machine_is_a_muted_segment_with_the_old_banner_text_as_tooltip() {
    let segment = machine_segment("vps-agents", MachineHealth::Normal);

    assert_eq!(segment.text, "vps-agents");
    assert_eq!(segment.tone, BadgeTone::Neutral);
    assert_eq!(
        segment.tooltip.as_deref(),
        Some(
            "Runs on vps-agents. Queries, schema and results travel over SSH from vps-agents. \
             Nothing runs on this computer."
        )
    );
}

#[test]
fn an_unreachable_machine_turns_red_and_a_locked_one_amber() {
    let unreachable = machine_segment("vps-agents", MachineHealth::Unreachable);
    let locked = machine_segment("vps-agents", MachineHealth::KeyringLocked);

    assert_eq!(unreachable.text, "vps-agents · unreachable");
    assert_eq!(unreachable.tone, BadgeTone::Danger);
    assert_eq!(locked.text, "vps-agents · locked");
    assert_eq!(locked.tone, BadgeTone::Warning);
    assert_eq!(
        unreachable.tooltip,
        machine_segment("vps-agents", MachineHealth::Normal).tooltip
    );
}

#[test]
fn the_production_tooltip_is_the_old_banner_text() {
    assert_eq!(
        production_tooltip(),
        "Production connection. Dangerous statements ask for confirmation before they run."
    );
    assert!(machine_tooltip("a").starts_with("Runs on a."));
}

#[test]
fn the_chip_is_named_by_connection_environment_and_machine() {
    let production = definition(ConnectionEnvironment::Production);

    assert_eq!(
        connection_accessible_name("shop-prod", Some(&production), Some("vps-agents")),
        "shop-prod, Production, on vps-agents"
    );
    assert_eq!(
        connection_accessible_name("shop-prod", Some(&production), None),
        "shop-prod, Production"
    );
    assert_eq!(
        connection_accessible_name("shop-dev", None, None),
        "shop-dev"
    );

    let custom = EnvironmentDefinition {
        reference: EnvironmentRef::Custom(uuid::Uuid::nil()),
        name: Some("Sandbox".to_string()),
        tone: EnvironmentTone::Info,
        rule: EnvironmentRule::None,
    };
    assert_eq!(
        connection_accessible_name("lab", Some(&custom), Some("box")),
        "lab, Sandbox, on box"
    );
}

struct Host;

impl Render for Host {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .relative()
            .w(px(120.0))
            .h(px(30.0))
            .child(production_ring("test-production-ring", cx))
    }
}

#[gpui::test]
fn the_ring_covers_its_host_chip(cx: &mut TestAppContext) {
    cx.update(gpui_component::init);
    let (_, window) = cx.add_window_view(|_, _| Host);
    window.run_until_parked();

    let ring = window
        .debug_bounds("test-production-ring")
        .expect("the ring is laid out");

    assert_eq!(ring.size.width, px(120.0));
    assert_eq!(ring.size.height, px(30.0));
}
