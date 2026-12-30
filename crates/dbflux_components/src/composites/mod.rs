mod breadcrumb;
// Moved to `bolt`; re-exported as the module at its old path so every
// `composites::control_shell` / `composites::header` / `composites::list_row`
// and `activity_rail` path keeps compiling.
pub use bolt::composites::{activity_rail, control_shell, header, list_row};
mod master_detail_list;
mod notification_center;
mod rail_nav;
mod refresh_split_button;
mod wizard_rail;

#[cfg(test)]
mod tests;

/// Installs the icons bolt's title-bar controls draw: the app's own search
/// and bell glyphs. `theme::init` calls it.
pub fn install_shell_icons(cx: &mut gpui::App) {
    cx.set_global(ShellIcons {
        search: crate::icons::AppIcon::Search.into(),
        bell: crate::icons::AppIcon::Bell.into(),
    });
}

/// Gives the context menu of inputs and code editors the look of the app's own
/// menus. `theme::init` calls it.
pub fn install_popup_menu_look(cx: &mut gpui::App) {
    bolt::composites::install_popup_menu_look(|action| popup_menu_icon(action).map(Into::into), cx);
}

/// The icon of an input's context menu row, by the action it runs.
fn popup_menu_icon(action: &dyn gpui::Action) -> Option<crate::icons::AppIcon> {
    use crate::icons::AppIcon;
    use gpui_component::input::{Copy, Cut, GoToDefinition, Paste, SelectAll, ToggleCodeActions};

    let action = action.as_any();

    if action.is::<GoToDefinition>() {
        Some(AppIcon::ArrowRight)
    } else if action.is::<ToggleCodeActions>() {
        Some(AppIcon::Zap)
    } else if action.is::<Cut>() {
        Some(AppIcon::Scissors)
    } else if action.is::<Copy>() {
        Some(AppIcon::Copy)
    } else if action.is::<Paste>() {
        Some(AppIcon::Clipboard)
    } else if action.is::<SelectAll>() {
        Some(AppIcon::TextSelect)
    } else {
        None
    }
}

// The generic composites moved to `bolt`; re-exported at these paths so call
// sites keep compiling.
pub use bolt::composites::{
    ACTIVITY_RAIL_KEY_CONTEXT, ActivityRail, BellUrgency, COMMAND_SEARCH_KEY_CONTEXT,
    CommandSearch, NotificationBell, RailButtonColors, RailEntry, RailPlacement, ShellIcons,
    StatusChip, rail_button_colors,
};
pub use bolt::composites::{
    BackAction, ChildAction, FlyoutPlacement, FlyoutSide, FlyoutSpec, HOVER_CLOSE_GRACE,
    HOVER_OPEN_DELAY, HoverIntent, HoverTick, LevelMetrics, MenuCursor, MenuNav, MenuNode,
    MenuTreeEvent, MenuTreeLayout, in_corridor, level_height, place_flyout, render_menu_tree,
};
pub use bolt::composites::{
    EmptyState, EmptyStateAction, Island, IslandInspection, ListRow, MenuItem, SplitButton,
    StripReveal, docked_island_frame, document_tab, document_tab_bar, document_tab_title,
    field_row, field_row_vertical, field_row_vertical_with_desc, field_row_with_desc,
    field_row_with_label_width, inline_tab, inline_tab_bar, inspect_island, island_edge_ring,
    island_fill, menu_frame, menu_row, render_menu_container, render_menu_header, render_menu_item,
    render_menu_items, render_menu_overlay, render_separator, result_tab, result_tab_bar,
    scroll_strip,
};
pub use bolt::composites::{SplitAxis, Splitter};

pub use bolt::composites::{Help, PopoverState};

/// The "?" of help on demand, with the application's icon.
pub fn help(
    id: impl Into<gpui::ElementId>,
    state: gpui::Entity<PopoverState>,
    label: impl Into<gpui::SharedString>,
    text: impl Into<gpui::SharedString>,
) -> Help {
    Help::new(
        id,
        state,
        crate::icons::AppIcon::CircleQuestionMark,
        label,
        text,
    )
}

/// [`page_header`] with an element right after the title, such as a "?".
pub fn page_header_with_adornment(
    title: impl Into<gpui::SharedString>,
    description: impl Into<gpui::SharedString>,
    adornment: impl gpui::IntoElement,
) -> gpui::Div {
    use crate::primitives::Text;
    use crate::tokens::{HeaderMetrics, Spacing};
    use gpui::{ParentElement as _, Styled as _, div};

    div()
        .flex()
        .flex_col()
        .gap(HeaderMetrics::SECTION_GAP)
        .px(HeaderMetrics::SECTION_PADDING_X)
        .pt(HeaderMetrics::SECTION_PADDING_TOP)
        .pb(HeaderMetrics::SECTION_PADDING_BOTTOM)
        .child(
            div()
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .child(Text::title(title.into()))
                .child(adornment),
        )
        .child(Text::body(description.into()).muted_foreground())
}

pub use breadcrumb::{Breadcrumb, BreadcrumbSegment};
pub use control_shell::control_shell;
pub use header::{
    collapsible_bar, page_header, page_header_with_action, panel_header, panel_header_with_actions,
    section_header,
};
pub use master_detail_list::{
    MasterDetailAction, MasterDetailActionKind, MasterDetailItem, MasterDetailListConfig, RowKind,
    master_detail_row_kind, render_master_detail_list,
};
pub use notification_center::{
    NotificationFilterChip, NotificationGroupSection, NotificationIconTone, NotificationPopover,
    NotificationRow,
};
pub use rail_nav::{
    RailHandler, RailMark, RailMenuEntry, RailMoveHandler, RailNav, RailOutcome, RailOwner,
    RailRow, RailTarget, rail_command, rail_scroll_area, render_rail_menu,
};
pub use refresh_split_button::{refresh_policy_label, refresh_split_button};
pub use wizard_rail::{
    RailItem, WIZARD_MODAL_HEIGHT_FRACTION, WIZARD_MODAL_WIDTH, render_wizard_progress_bar,
    render_wizard_rail, render_wizard_stepper, wizard_progress_fraction,
};
