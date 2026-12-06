use gpui::prelude::*;
use gpui::*;

use dbflux_schema_viz::layout::LayoutFormat;

use super::SchemaVizDocument;
use dbflux_app::keymap::Command;
use dbflux_components::diagram::{self, FIT_MAX_ZOOM};
use dbflux_components::icons::AppIcon;
use dbflux_components::tokens::Spacing;

/// Actions for the schema viz context menu.
#[derive(Debug, Clone)]
pub(super) enum SchemaVizMenuAction {
    Separator,
    ZoomIn,
    ZoomOut,
    ResetView,
    FitToView,
    LayoutSubmenu,
    Arrange,
    CopyAsSubmenu,
    /// Carries whether the Types toggle is on, for its check mark.
    ShowTypes(bool),
    /// Carries whether the Indexes toggle is on, for its check mark.
    ShowIndexes(bool),
    FocusOnTable,
    InspectTable,
    // Submenu actions
    LayoutLeftRight,
    LayoutSnowflake,
    LayoutCompact,
    CopyAsDbml,
    CopyAsSql,
}

/// The toolbar's Types and Indexes toggles, as the context menu shows them.
#[derive(Debug, Clone, Copy)]
pub(super) struct ViewToggles {
    pub(super) show_types: bool,
    pub(super) show_indexes: bool,
}

/// Context menu state following the app's standard pattern (see sidebar::ContextMenuState).
pub(super) struct SchemaVizContextMenuState {
    pub(super) selected_index: usize,
    pub(super) actions: Vec<SchemaVizMenuAction>,
    pub(super) parent_stack: Vec<(Vec<SchemaVizMenuAction>, usize)>,
    pub(super) position: Point<Pixels>,
}

impl SchemaVizMenuAction {
    /// The id the keyboard coverage registry knows this menu entry by.
    #[cfg(test)]
    pub(super) fn coverage_id(&self) -> Option<&'static str> {
        match self {
            Self::ResetView => Some("reset-view"),
            Self::FitToView => Some("fit"),
            Self::Arrange => Some("arrange"),
            Self::CopyAsSubmenu => Some("copy-as"),
            Self::ShowTypes(_) => Some("show-types"),
            Self::ShowIndexes(_) => Some("show-indexes"),
            _ => None,
        }
    }

    /// Converts this action to a MenuItem for rendering.
    pub(super) fn to_menu_item(&self) -> dbflux_components::composites::MenuItem {
        use dbflux_components::composites::MenuItem;

        match self {
            SchemaVizMenuAction::Separator => MenuItem::separator(),
            SchemaVizMenuAction::ZoomIn => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.zoom_in"))
                    .icon(AppIcon::ZoomIn)
            }
            SchemaVizMenuAction::ZoomOut => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.zoom_out"))
                    .icon(AppIcon::ZoomOut)
            }
            SchemaVizMenuAction::ResetView => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.reset_view"))
                    .icon(AppIcon::RefreshCcw)
            }
            SchemaVizMenuAction::FitToView => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.fit"))
                    .icon(AppIcon::Maximize2)
            }
            SchemaVizMenuAction::LayoutSubmenu => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.layout"))
                    .icon(AppIcon::Layers)
                    .submenu()
            }
            SchemaVizMenuAction::Arrange => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.arrange"))
                    .icon(AppIcon::Grid3x3)
            }
            SchemaVizMenuAction::ShowTypes(on) => {
                let item = MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.show_types"));
                if *on { item.icon(AppIcon::Check) } else { item }
            }
            SchemaVizMenuAction::ShowIndexes(on) => {
                let item = MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.show_indexes"));
                if *on { item.icon(AppIcon::Check) } else { item }
            }
            SchemaVizMenuAction::CopyAsSubmenu => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.copy_as"))
                    .icon(AppIcon::Database)
                    .submenu()
            }
            SchemaVizMenuAction::FocusOnTable => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.focus_table"))
                    .icon(AppIcon::Maximize2)
            }
            SchemaVizMenuAction::InspectTable => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.inspect_schema"))
                    .icon(AppIcon::Table)
            }
            SchemaVizMenuAction::LayoutLeftRight => {
                MenuItem::new(SchemaVizDocument::layout_label(LayoutFormat::LeftRight))
                    .icon(AppIcon::ArrowLeftRight)
            }
            SchemaVizMenuAction::LayoutSnowflake => {
                MenuItem::new(SchemaVizDocument::layout_label(LayoutFormat::Snowflake))
                    .icon(AppIcon::Snowflake)
            }
            SchemaVizMenuAction::LayoutCompact => {
                MenuItem::new(SchemaVizDocument::layout_label(LayoutFormat::Compact))
                    .icon(AppIcon::Grid3x3)
            }
            SchemaVizMenuAction::CopyAsDbml => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.copy_as_dbml"))
                    .icon(AppIcon::Copy)
            }
            SchemaVizMenuAction::CopyAsSql => {
                MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.copy_as_sql"))
                    .icon(AppIcon::Code)
            }
        }
    }

    /// Builds the MenuItem list from an action list (1:1 mapping).
    pub(super) fn to_menu_items(actions: &[Self]) -> Vec<dbflux_components::composites::MenuItem> {
        actions.iter().map(|a| a.to_menu_item()).collect()
    }
}

impl SchemaVizContextMenuState {
    pub(super) fn new(
        position: Point<Pixels>,
        has_selected_node: bool,
        toggles: ViewToggles,
    ) -> Self {
        let actions = Self::build_main_actions(has_selected_node, toggles);
        Self {
            selected_index: 0,
            actions,
            parent_stack: Vec::new(),
            position,
        }
    }

    /// The camera and layout actions, the Types and Indexes toggles of the
    /// toolbar, then the selected table's actions.
    pub(super) fn build_main_actions(
        has_selected_node: bool,
        toggles: ViewToggles,
    ) -> Vec<SchemaVizMenuAction> {
        let mut actions = vec![
            SchemaVizMenuAction::ZoomIn,
            SchemaVizMenuAction::ZoomOut,
            SchemaVizMenuAction::ResetView,
            SchemaVizMenuAction::FitToView,
            SchemaVizMenuAction::Separator,
            SchemaVizMenuAction::LayoutSubmenu,
            SchemaVizMenuAction::Arrange,
            SchemaVizMenuAction::CopyAsSubmenu,
            SchemaVizMenuAction::Separator,
            SchemaVizMenuAction::ShowTypes(toggles.show_types),
            SchemaVizMenuAction::ShowIndexes(toggles.show_indexes),
        ];

        if has_selected_node {
            actions.push(SchemaVizMenuAction::Separator);
            actions.push(SchemaVizMenuAction::InspectTable);
            actions.push(SchemaVizMenuAction::FocusOnTable);
        }

        actions
    }

    pub(super) fn build_layout_actions() -> Vec<SchemaVizMenuAction> {
        vec![
            SchemaVizMenuAction::LayoutLeftRight,
            SchemaVizMenuAction::LayoutSnowflake,
            SchemaVizMenuAction::LayoutCompact,
        ]
    }

    pub(super) fn build_copy_as_actions() -> Vec<SchemaVizMenuAction> {
        vec![
            SchemaVizMenuAction::CopyAsDbml,
            SchemaVizMenuAction::CopyAsSql,
        ]
    }

    /// Returns rendered menu items for the current level.
    pub(super) fn menu_items(&self) -> Vec<dbflux_components::composites::MenuItem> {
        SchemaVizMenuAction::to_menu_items(&self.actions)
    }

    /// Returns rendered menu items for the parent level (if in submenu).
    pub(super) fn parent_menu_items(&self) -> Option<Vec<dbflux_components::composites::MenuItem>> {
        self.parent_stack
            .last()
            .map(|(actions, _)| SchemaVizMenuAction::to_menu_items(actions))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "selected_index is assigned only values in 0..count below (decrement or count - 1) and count > 0 after the early return"
    )]
    pub(super) fn navigate_up(&mut self) -> bool {
        let count = self.actions.len();
        if count == 0 {
            return false;
        }
        for _ in 0..count {
            if self.selected_index > 0 {
                self.selected_index -= 1;
            } else {
                self.selected_index = count - 1;
            }
            if !matches!(
                self.actions[self.selected_index],
                SchemaVizMenuAction::Separator
            ) {
                return true;
            }
        }
        false
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "selected_index is assigned only values in 0..count below (increment or 0) and count > 0 after the early return"
    )]
    pub(super) fn navigate_down(&mut self) -> bool {
        let count = self.actions.len();
        if count == 0 {
            return false;
        }
        for _ in 0..count {
            if self.selected_index < count - 1 {
                self.selected_index += 1;
            } else {
                self.selected_index = 0;
            }
            if !matches!(
                self.actions[self.selected_index],
                SchemaVizMenuAction::Separator
            ) {
                return true;
            }
        }
        false
    }

    pub(super) fn go_into_submenu(&mut self) -> bool {
        let action = match self.actions.get(self.selected_index) {
            Some(a) => a.clone(),
            None => return false,
        };

        let sub_actions = match action {
            SchemaVizMenuAction::LayoutSubmenu => Self::build_layout_actions(),
            SchemaVizMenuAction::CopyAsSubmenu => Self::build_copy_as_actions(),
            _ => return false,
        };

        let current_actions = std::mem::take(&mut self.actions);
        let current_index = self.selected_index;

        self.parent_stack.push((current_actions, current_index));
        self.actions = sub_actions;
        self.selected_index = 0;
        true
    }

    pub(super) fn go_back(&mut self) -> bool {
        if let Some((parent_actions, parent_index)) = self.parent_stack.pop() {
            self.actions = parent_actions;
            self.selected_index = parent_index;
            true
        } else {
            false
        }
    }
}

impl SchemaVizDocument {
    /// Opens the context menu at the given position.
    pub(super) fn open_context_menu(&mut self, position: Point<Pixels>, cx: &mut Context<Self>) {
        self.context_menu = Some(SchemaVizContextMenuState::new(
            position,
            self.selected_node.is_some(),
            ViewToggles {
                show_types: self.show_types,
                show_indexes: self.show_indexes,
            },
        ));
        cx.notify();
    }

    /// Closes the context menu and schedules focus restoration for the next render.
    pub(super) fn close_context_menu(&mut self, cx: &mut Context<Self>) {
        if self.context_menu.take().is_some() {
            self.pending_focus_restore = true;
            cx.notify();
        }
    }

    /// Navigates the open context menu: up/down move the highlight, select
    /// enters a submenu or runs the highlighted action, and back leaves a
    /// submenu or closes the menu.
    pub(super) fn dispatch_menu_command(&mut self, cmd: Command, cx: &mut Context<Self>) {
        match cmd {
            Command::MenuUp => {
                if let Some(menu) = self.context_menu.as_mut() {
                    menu.navigate_up();
                }
                cx.notify();
            }
            Command::MenuDown => {
                if let Some(menu) = self.context_menu.as_mut() {
                    menu.navigate_down();
                }
                cx.notify();
            }
            Command::MenuSelect => {
                let action = self
                    .context_menu
                    .as_ref()
                    .and_then(|m| m.actions.get(m.selected_index).cloned());
                match action {
                    Some(SchemaVizMenuAction::LayoutSubmenu)
                    | Some(SchemaVizMenuAction::CopyAsSubmenu) => {
                        if let Some(menu) = self.context_menu.as_mut() {
                            menu.go_into_submenu();
                        }
                        cx.notify();
                    }
                    _ => {
                        let selected_index = self
                            .context_menu
                            .as_ref()
                            .map(|m| m.selected_index)
                            .unwrap_or(0);
                        self.context_menu_execute_at(selected_index, cx);
                    }
                }
            }
            Command::MenuBack => {
                let went_back = self
                    .context_menu
                    .as_mut()
                    .is_some_and(|menu| menu.go_back());
                if went_back {
                    cx.notify();
                } else {
                    self.close_context_menu(cx);
                }
            }
            _ => {}
        }
    }

    pub(super) fn context_menu_execute_at(&mut self, index: usize, cx: &mut Context<Self>) {
        #[expect(
            clippy::indexing_slicing,
            reason = "index >= menu.actions.len() returns early, so both menu.actions[index] accesses are in bounds"
        )]
        let action = match self.context_menu.as_mut() {
            Some(menu) => {
                if index >= menu.actions.len() {
                    return;
                }
                // Skip separators
                if matches!(menu.actions[index], SchemaVizMenuAction::Separator) {
                    return;
                }
                menu.selected_index = index;
                menu.actions[index].clone()
            }
            None => return,
        };

        match action {
            SchemaVizMenuAction::LayoutSubmenu | SchemaVizMenuAction::CopyAsSubmenu => {
                if let Some(menu) = self.context_menu.as_mut() {
                    menu.go_into_submenu();
                }
                cx.notify();
            }
            SchemaVizMenuAction::ZoomIn => {
                self.zoom = diagram::zoom_in(self.zoom);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::ZoomOut => {
                self.zoom = diagram::zoom_out(self.zoom);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::ResetView => {
                self.reset_view();
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::FitToView => {
                self.fit_to_view(FIT_MAX_ZOOM);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::Arrange => {
                self.arrange();
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::ShowTypes(on) => {
                self.context_menu = None;
                self.set_show_types(!on, cx);
            }
            SchemaVizMenuAction::ShowIndexes(on) => {
                self.context_menu = None;
                self.set_show_indexes(!on, cx);
            }
            SchemaVizMenuAction::FocusOnTable => {
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::InspectTable => {
                if let Some(node_idx) = self.selected_node {
                    self.open_schema_inspector(node_idx, cx);
                }
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::LayoutLeftRight => {
                self.set_layout_format(LayoutFormat::LeftRight, cx);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::LayoutSnowflake => {
                self.set_layout_format(LayoutFormat::Snowflake, cx);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::LayoutCompact => {
                self.set_layout_format(LayoutFormat::Compact, cx);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::CopyAsDbml => {
                self.export_dbml(cx);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::CopyAsSql => {
                self.copy_as_sql(cx);
                self.context_menu = None;
                cx.notify();
            }
            SchemaVizMenuAction::Separator => {}
        }
    }

    /// Renders the context menu using the app's standard context_menu component.
    pub(super) fn render_context_menu(&self, cx: &mut Context<Self>) -> Option<impl IntoElement> {
        use dbflux_components::composites as ctx;

        let menu = self.context_menu.as_ref()?;
        let entity = cx.entity().clone();

        let menu_x = menu.position.x;
        let menu_y = menu.position.y;
        let selected = menu.selected_index;

        let in_submenu = !menu.parent_stack.is_empty();

        // Layout constants (must match the sidebar pattern)
        let menu_container_padding = Spacing::XS;
        let menu_item_height = px(28.0);
        let menu_width = px(160.0);
        let menu_gap = Spacing::XS;

        let submenu_y_offset = if let Some((_, parent_selected)) = menu.parent_stack.last() {
            menu_container_padding + (menu_item_height * (*parent_selected as f32))
        } else {
            px(0.0)
        };

        // Build menu items from actions (same pattern as sidebar's to_menu_items)
        let items = menu.menu_items();

        let dismiss_entity = entity.clone();
        let overlay = ctx::render_menu_overlay("schema-viz-menu-overlay", move |_, cx| {
            dismiss_entity.update(cx, |this, cx| this.close_context_menu(cx));
        });

        let parent_menu = menu.parent_menu_items().map(|parent_items| {
            let parent_selected = menu.parent_stack.last().map(|(_, idx)| *idx).unwrap_or(0);
            let parent_click = entity.clone();
            let parent_hover = entity.clone();
            div()
                .absolute()
                .top(menu_y)
                .left(menu_x)
                .child(ctx::render_menu_items(
                    "schema-viz-parent-menu",
                    &parent_items,
                    Some(parent_selected),
                    move |idx, cx| {
                        parent_click.update(cx, |this, cx| {
                            if let Some(menu) = this.context_menu.as_mut() {
                                menu.go_back();
                            }
                            this.context_menu_execute_at(idx, cx);
                        });
                    },
                    move |idx, cx| {
                        parent_hover.update(cx, |this, cx| {
                            if let Some(menu) = this.context_menu.as_mut() {
                                menu.selected_index = idx;
                                cx.notify();
                            }
                        });
                    },
                    cx,
                ))
        });

        let click_entity = entity.clone();
        let hover_entity = entity.clone();

        let current_menu = div()
            .absolute()
            .top(menu_y + submenu_y_offset)
            .left(if in_submenu {
                menu_x + menu_width + menu_gap
            } else {
                menu_x
            })
            .child(ctx::render_menu_items(
                "schema-viz-menu",
                &items,
                Some(selected),
                move |idx, cx| {
                    click_entity.update(cx, |this, cx| this.context_menu_execute_at(idx, cx));
                },
                move |idx, cx| {
                    hover_entity.update(cx, |this, cx| {
                        if let Some(menu) = this.context_menu.as_mut() {
                            menu.selected_index = idx;
                            cx.notify();
                        }
                    });
                },
                cx,
            ));

        Some(
            div()
                .absolute()
                .top_0()
                .left_0()
                .size_full()
                .child(overlay)
                .when_some(parent_menu, |d, m| d.child(m))
                .child(current_menu),
        )
    }
}
