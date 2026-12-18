//! What a connection chip says about where and how a connection runs, shared
//! by the editor's context bar and the status bar so both read the same.
//!
//! Neither chip has an informational bar: the machine is a quiet segment of
//! the chip, a production connection carries a 1 px ring beside its badge,
//! and the longer explanations live in tooltips.

use bolt::controls::LabelSegment;
use bolt::primitives::BadgeTone;
use dbflux_app::machine_links::MachineHealth;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Chamfer, ChamferRing, environment_label};
use dbflux_components::tokens::ChamferCut;
use dbflux_core::{ConnectionEnvironment, EnvironmentDefinition, EnvironmentRef};
use gpui::prelude::*;
use gpui::{AnyElement, App, Hsla, div, px};
use gpui_component::ActiveTheme;

/// Whether the environment is the built-in production one, the only one that
/// draws the ring.
pub fn is_production(definition: &EnvironmentDefinition) -> bool {
    definition.reference == EnvironmentRef::BuiltIn(ConnectionEnvironment::Production)
}

/// The machine segment of a connection chip: its icon and name, muted, and
/// the state word with the sidebar's colour (red unreachable, amber locked)
/// only while the machine has a problem.
pub fn machine_segment(machine: &str, health: MachineHealth) -> LabelSegment {
    let (text, tone) = match health {
        MachineHealth::Normal => (machine.to_string(), BadgeTone::Neutral),
        MachineHealth::Unreachable => (
            format!(
                "{machine} · {}",
                dbflux_i18n::t!("machines.editor.state.unreachable")
            ),
            BadgeTone::Danger,
        ),
        MachineHealth::KeyringLocked => (
            format!(
                "{machine} · {}",
                dbflux_i18n::t!("machines.editor.state.keyring_locked")
            ),
            BadgeTone::Warning,
        ),
    };

    LabelSegment::new(AppIcon::Server, text)
        .tone(tone)
        .tooltip(machine_tooltip(machine))
}

/// Where the statements run, and that nothing runs on this computer.
pub fn machine_tooltip(machine: &str) -> String {
    format!(
        "{} {}",
        dbflux_i18n::t!("machines.editor.runs_on", machine = machine),
        dbflux_i18n::t!("machines.editor.runs_on_detail", machine = machine)
    )
}

/// What the production badge stands for.
pub fn production_tooltip() -> String {
    format!(
        "{} {}",
        dbflux_i18n::t!("document.code.context_bar.production.title"),
        dbflux_i18n::t!("document.code.context_bar.production.body")
    )
}

/// The name a screen reader announces for a connection chip: the connection,
/// its environment and the machine it runs on, "shop-prod, Production, on
/// vps-agents".
pub fn connection_accessible_name(
    connection: &str,
    environment: Option<&EnvironmentDefinition>,
    machine: Option<&str>,
) -> String {
    let environment = environment.map(|definition| match &definition.reference {
        EnvironmentRef::BuiltIn(built_in) => environment_label(*built_in),
        EnvironmentRef::Custom(_) => definition.name.clone().unwrap_or_default(),
    });
    let machine =
        machine.map(|machine| dbflux_i18n::t!("machines.editor.on_machine", machine = machine));

    std::iter::once(connection.to_string())
        .chain(environment.filter(|name| !name.is_empty()))
        .chain(machine)
        .collect::<Vec<_>>()
        .join(", ")
}

/// The ring of a production connection chip: 1 px of the danger tone along
/// the chip's outline. Absolute, so the host chip must be `relative`; `id`
/// is the selector tests find it by.
pub fn production_ring(id: &'static str, cx: &App) -> AnyElement {
    let color: Hsla = cx.theme().danger.opacity(0.25);
    let ring = ChamferRing {
        color,
        thickness: px(1.0),
        offset: px(-1.0),
        focus_visible: false,
    };

    div()
        .absolute()
        .top_0()
        .left_0()
        .size_full()
        .debug_selector(move || id.to_string())
        .child(Chamfer::new(ChamferCut::CONTROL).ring(ring))
        .into_any_element()
}

#[cfg(test)]
mod tests;
