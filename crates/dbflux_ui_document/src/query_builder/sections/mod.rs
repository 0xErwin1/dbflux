use dbflux_components::composites::control_shell;
use dbflux_components::controls::Dropdown;
use dbflux_components::tokens::{ChamferCut, Heights};
use gpui::{App, Div, Entity, ParentElement as _, Styled as _, div};

pub(crate) mod assignments;
pub(crate) mod columns;
pub(crate) mod execution;
pub(crate) mod filters;
pub(crate) mod group_by;
pub(crate) mod joins;
pub(crate) mod sort;

/// The select field shape around a toolbar-style dropdown, as tall as the
/// completion fields it shares a row with. The dropdown sets the same
/// [`Dropdown::trigger_height`], and the padding keeps its hover fill off the
/// cut corners.
pub(crate) fn compact_select(dropdown: Entity<Dropdown>, cx: &App) -> Div {
    control_shell(div().w_full().child(dropdown), cx)
        .h(Heights::ROW_COMPACT)
        .px(ChamferCut::CONTROL)
}
