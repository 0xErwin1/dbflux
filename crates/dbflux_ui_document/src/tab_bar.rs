use std::cell::Cell;
use std::rc::Rc;

use super::tab_manager::TabManager;
use super::types::{DocumentId, DocumentMetaSnapshot, DocumentState};
use dbflux_components::composites::{MenuItem, document_tab, document_tab_bar, document_tab_title};
use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{EnvTag, Icon, Status, StatusIndicator};
use dbflux_components::tokens::{ChromeColors, TabMetrics};
use dbflux_core::EnvironmentDefinition;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::AppStateGlobal;
use gpui::prelude::FluentBuilder;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::tooltip::Tooltip;
use uuid::Uuid;

#[allow(dead_code)]
pub struct TabBar {
    tab_manager: Entity<TabManager>,
    focus_handle: FocusHandle,

    context_menu: Option<TabContextMenu>,

    /// Center X of the active tab, updated each render via canvas measurement.
    active_tab_center_x: Rc<Cell<Pixels>>,

    // Drag state (for future drag & drop support)
    dragging_tab: Option<DocumentId>,
    drop_target_index: Option<usize>,
}

#[allow(dead_code)]
#[derive(Clone)]
pub struct TabContextMenu {
    pub tab_id: DocumentId,
    pub tab_index: usize,
    /// X position from the mouse click (window-absolute).
    pub position_x: Pixels,
    pub selected_index: usize,
}

pub const TAB_MENU_CLOSE: usize = 0;
pub const TAB_MENU_CLOSE_OTHERS: usize = 1;
pub const TAB_MENU_CLOSE_ALL: usize = 2;
#[allow(dead_code)]
pub const TAB_MENU_SEPARATOR: usize = 3;
pub const TAB_MENU_CLOSE_LEFT: usize = 4;
pub const TAB_MENU_CLOSE_RIGHT: usize = 5;

impl TabBar {
    pub fn new(tab_manager: Entity<TabManager>, cx: &mut Context<Self>) -> Self {
        // The tags follow the environment catalog and each profile's
        // environment, so a change in the app state redraws the bar.
        if let Some(app_state) = cx.try_global::<AppStateGlobal>().map(|g| g.entity.clone()) {
            cx.observe(&app_state, |_, _, cx| cx.notify()).detach();
        }

        Self {
            tab_manager,
            focus_handle: cx.focus_handle(),
            context_menu: None,
            active_tab_center_x: Rc::new(Cell::new(px(0.0))),
            dragging_tab: None,
            drop_target_index: None,
        }
    }

    pub fn context_menu_state(&self) -> Option<&TabContextMenu> {
        self.context_menu.as_ref()
    }

    pub fn close_context_menu(&mut self, cx: &mut Context<Self>) {
        self.context_menu = None;
        cx.notify();
    }

    pub fn context_menu_hover_at(&mut self, index: usize, cx: &mut Context<Self>) {
        if let Some(ref mut menu) = self.context_menu
            && menu.selected_index != index
        {
            menu.selected_index = index;
            cx.notify();
        }
    }

    pub fn context_menu_execute_at(&mut self, action_index: usize, cx: &mut Context<Self>) {
        let Some(menu) = self.context_menu.take() else {
            return;
        };

        let tab_id = menu.tab_id;

        match action_index {
            TAB_MENU_CLOSE => cx.emit(TabBarEvent::CloseTab(tab_id)),
            TAB_MENU_CLOSE_OTHERS => cx.emit(TabBarEvent::CloseOtherTabs(tab_id)),
            TAB_MENU_CLOSE_ALL => cx.emit(TabBarEvent::CloseAllTabs),
            TAB_MENU_CLOSE_LEFT => cx.emit(TabBarEvent::CloseTabsToLeft(tab_id)),
            TAB_MENU_CLOSE_RIGHT => cx.emit(TabBarEvent::CloseTabsToRight(tab_id)),
            _ => {}
        }

        cx.notify();
    }

    pub fn build_tab_menu_items() -> Vec<MenuItem> {
        vec![
            MenuItem::new(dbflux_i18n::t!("document.tabs.menu.close")).icon(AppIcon::X),
            MenuItem::new(dbflux_i18n::t!("document.tabs.menu.close_others")).icon(AppIcon::X),
            MenuItem::new(dbflux_i18n::t!("document.tabs.menu.close_all")).icon(AppIcon::X),
            MenuItem::separator(),
            MenuItem::new(dbflux_i18n::t!("document.tabs.menu.close_left"))
                .icon(AppIcon::ChevronLeft),
            MenuItem::new(dbflux_i18n::t!("document.tabs.menu.close_right"))
                .icon(AppIcon::ChevronRight),
        ]
    }

    pub fn has_context_menu_open(&self) -> bool {
        self.context_menu.is_some()
    }

    /// Requests a close for one tab through the tab bar's single close route.
    ///
    /// The close button, a middle-click, and the context menu's Close item all
    /// emit `TabBarEvent::CloseTab`, so the workspace applies one close policy
    /// to every gesture instead of removing the tab from the bar directly.
    pub fn request_close(&mut self, id: DocumentId, cx: &mut Context<Self>) {
        cx.emit(TabBarEvent::CloseTab(id));
    }

    /// Commits the input the active document still holds in an open editor,
    /// before a right-click on a tab opens the tab menu.
    ///
    /// The click moves focus out of the document, and an inline editor that
    /// loses focus drops what was typed into it before any menu item can run.
    /// Every item of this menu closes tabs, the active one included, so the
    /// value is committed first and the close it leads to asks about it. Input
    /// the document cannot commit stays where it is, and the close refuses it.
    fn commit_active_pending_input(&mut self, cx: &mut Context<Self>) {
        self.tab_manager.update(cx, |manager, cx| {
            if let Some(tab) = manager.active_id().and_then(|id| manager.document(id)) {
                tab.as_pane().commit_pending_input(cx);
            }
        });
    }

    pub fn open_context_menu_for_active(&mut self, cx: &mut Context<Self>) {
        let manager = self.tab_manager.read(cx);
        let Some(active_id) = manager.active_id() else {
            return;
        };

        let active_index = manager
            .documents()
            .iter()
            .position(|d| d.id() == active_id)
            .unwrap_or(0);

        self.context_menu = Some(TabContextMenu {
            tab_id: active_id,
            tab_index: active_index,
            position_x: self.active_tab_center_x.get(),
            selected_index: 0,
        });
        cx.notify();
    }

    pub fn context_menu_select_next(&mut self, cx: &mut Context<Self>) {
        let Some(ref mut menu) = self.context_menu else {
            return;
        };

        let items = Self::build_tab_menu_items();
        menu.selected_index = next_actionable_index(menu.selected_index, &items);
        cx.notify();
    }

    pub fn context_menu_select_prev(&mut self, cx: &mut Context<Self>) {
        let Some(ref mut menu) = self.context_menu else {
            return;
        };

        let items = Self::build_tab_menu_items();
        menu.selected_index = prev_actionable_index(menu.selected_index, &items);
        cx.notify();
    }

    pub fn context_menu_execute(&mut self, cx: &mut Context<Self>) {
        let Some(menu) = &self.context_menu else {
            return;
        };

        self.context_menu_execute_at(menu.selected_index, cx);
    }
}

/// Returns the next non-separator index after `current`, or `current` if at the end.
#[expect(
    clippy::indexing_slicing,
    reason = "items[idx] is reached only while the loop condition holds idx < items.len()"
)]
pub fn next_actionable_index(current: usize, items: &[MenuItem]) -> usize {
    let mut idx = current + 1;
    while idx < items.len() {
        if !items[idx].is_separator {
            return idx;
        }
        idx += 1;
    }
    current
}

/// Returns the previous non-separator index before `current`, or `current` if at the start.
// current is the context menu's selected_index: 0 on open, then written by
// next/prev_actionable_index and by context_menu_hover_at with a rendered row
// index, so it stays below items.len(). This helper does not re-check that
// bound; current == items.len() still works, a larger value panics at
// items[idx].
#[expect(
    clippy::indexing_slicing,
    reason = "current is the menu's selected_index: 0 on open, then a next/prev_actionable_index result or a context_menu_hover_at index taken from the rendered build_tab_menu_items() rows, all below items.len(); this helper does not re-check the upper bound"
)]
pub fn prev_actionable_index(current: usize, items: &[MenuItem]) -> usize {
    if current == 0 {
        return current;
    }

    let mut idx = current - 1;
    loop {
        if !items[idx].is_separator {
            return idx;
        }
        if idx == 0 {
            return current;
        }
        idx -= 1;
    }
}

/// The environment of the connection a document belongs to, resolved through
/// the app state's catalog. `None` without a connection, a profile, an
/// environment, or a catalog entry.
fn environment_of(
    state: &dbflux_app::AppState,
    connection_id: Option<Uuid>,
) -> Option<EnvironmentDefinition> {
    let profile = state
        .profiles()
        .iter()
        .find(|profile| Some(profile.id) == connection_id)?;

    state
        .environment_catalog()
        .definition(profile.environment_ref()?)
        .cloned()
}

fn connection_environment(connection_id: Option<Uuid>, cx: &App) -> Option<EnvironmentDefinition> {
    let app_state: &Entity<AppStateEntity> = &cx.try_global::<AppStateGlobal>()?.entity;

    environment_of(app_state.read(cx), connection_id)
}

impl Render for TabBar {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let manager = self.tab_manager.read(cx);
        let active_id = manager.active_id();
        let drop_target_index = self.drop_target_index;

        let tab_data: Vec<_> = manager
            .documents()
            .iter()
            .map(|doc| {
                let meta = doc.meta_snapshot(cx);
                let environment = connection_environment(meta.connection_id, cx);
                (
                    meta,
                    doc.change_summary(cx),
                    doc.tab_tooltip(cx),
                    environment,
                )
            })
            .collect();

        let mut tabs: Vec<AnyElement> = Vec::with_capacity(tab_data.len());
        for (idx, (meta, change_summary, tooltip, environment)) in tab_data.into_iter().enumerate()
        {
            tabs.push(
                self.render_tab(
                    meta,
                    change_summary,
                    tooltip,
                    environment,
                    idx,
                    active_id,
                    drop_target_index,
                    cx,
                )
                .into_any_element(),
            );
        }

        let new_tab_btn = self.render_new_tab_button(cx).into_any_element();

        document_tab_bar(cx).id("tab-bar").w_full().min_w_0().child(
            div()
                .id("document-tab-list")
                .role(Role::TabList)
                .flex()
                .min_w_0()
                .items_center()
                .overflow_x_scroll()
                .gap(TabMetrics::DOCUMENT_BAR_GAP)
                .children(tabs)
                .child(new_tab_btn),
        )
    }
}

impl TabBar {
    #[allow(clippy::too_many_arguments)]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_tab(
        &self,
        meta: DocumentMetaSnapshot,
        change_summary: Option<String>,
        tooltip: Option<SharedString>,
        environment: Option<EnvironmentDefinition>,
        idx: usize,
        active_id: Option<DocumentId>,
        drop_target_index: Option<usize>,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let id = meta.id;
        let is_active = active_id == Some(id);
        let is_executing = meta.state == DocumentState::Executing;
        let is_dirty = meta.state == DocumentState::Modified;
        let is_drop_target = drop_target_index == Some(idx);

        let title = meta.title.clone();

        let tab_manager = self.tab_manager.clone();

        let icon = tab_icon(meta.icon);

        let center_x = self.active_tab_center_x.clone();

        let theme = cx.theme();
        let tint = ChromeColors::tint(theme);
        let icon_color = if is_active {
            tint
        } else {
            theme.muted_foreground
        };
        let title_element = if is_active {
            document_tab_title(title.as_str(), true, cx)
        } else {
            document_tab_title(title.as_str(), false, cx).font_weight(FontWeight::NORMAL)
        };
        let hover_group: SharedString = format!("tab-group-{}", id.0).into();

        document_tab(
            ElementId::Name(format!("tab-{}", id.0).into()),
            is_active,
            cx,
        )
        .group(hover_group.clone())
        .debug_selector(|| format!("tab-{}", id.0))
        .role(Role::Tab)
        .aria_selected(is_active)
        .min_w(TabMetrics::DOCUMENT_TAB_MIN_WIDTH)
        .max_w(TabMetrics::DOCUMENT_TAB_MAX_WIDTH)
        .when(is_active, |el| {
            el.child(
                canvas(
                    move |bounds: Bounds<Pixels>, _, _| {
                        center_x.set(bounds.center().x);
                    },
                    |_, _, _, _| {},
                )
                .absolute()
                .size_full(),
            )
        })
        .when(is_drop_target, |el| el.border_l_2().border_color(tint))
        .when_some(tooltip, |el, tooltip| {
            el.tooltip(move |window, cx| Tooltip::new(tooltip.clone()).build(window, cx))
        })
        // Click to activate
        .on_click({
            let tab_manager = tab_manager.clone();
            cx.listener(move |_this, _event, _window, cx| {
                tab_manager.update(cx, |mgr, cx| {
                    mgr.activate(id, cx);
                });
            })
        })
        // Middle-click to close: routed through the workspace, like every
        // other close gesture, so pending edits are persisted first.
        .on_mouse_down(
            MouseButton::Middle,
            cx.listener(move |this, _event, _window, cx| {
                this.request_close(id, cx);
            }),
        )
        // Right-click for context menu
        .on_mouse_down(
            MouseButton::Right,
            cx.listener(move |this, event: &MouseDownEvent, _window, cx| {
                this.commit_active_pending_input(cx);
                this.context_menu = Some(TabContextMenu {
                    tab_id: id,
                    tab_index: idx,
                    position_x: event.position.x,
                    selected_index: 0,
                });
                cx.notify();
            }),
        )
        .child(Icon::new(icon).size(TabMetrics::ICON).color(icon_color))
        .child(div().flex_1().min_w_0().truncate().child(title_element))
        .when_some(environment, |el, definition| {
            el.child(
                div()
                    .id(ElementId::Name(format!("tab-environment-{}", id.0).into()))
                    .debug_selector(|| format!("tab-environment-{}", id.0))
                    .flex_shrink_0()
                    .child(EnvTag::for_definition(&definition)),
            )
        })
        // Dirty indicator: a tint diamond when the document has unsaved
        // changes. Shows the change summary in a tooltip on hover.
        .when(is_dirty, |el| {
            let tooltip_text: SharedString = change_summary
                .unwrap_or_else(|| dbflux_i18n::t!("document.tabs.unsaved_changes"))
                .into();

            el.child(
                div()
                    .id(ElementId::Name(format!("dirty-dot-{}", id.0).into()))
                    .flex_shrink_0()
                    .child(StatusIndicator::new(Status::Busy).compact())
                    .tooltip(move |window, cx| {
                        Tooltip::new(tooltip_text.clone()).build(window, cx)
                    }),
            )
        })
        // Spinner or close button. Inactive tabs show the close button only
        // while hovered.
        .child(self.render_tab_action(
            id,
            is_executing,
            is_active,
            hover_group,
            &title,
            cx,
        ))
    }

    fn render_tab_action(
        &self,
        id: DocumentId,
        is_executing: bool,
        is_active: bool,
        hover_group: SharedString,
        title: &str,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        if is_executing {
            return Icon::new(AppIcon::Loader)
                .size(TabMetrics::CLOSE_ICON)
                .color(ChromeColors::tint(cx.theme()))
                .into_any_element();
        }

        let hover = cx.theme().secondary;

        div()
            .id(ElementId::Name(format!("tab-close-{}", id.0).into()))
            .debug_selector(|| format!("tab-close-{}", id.0))
            .role(Role::Button)
            .aria_label(dbflux_i18n::t!("document.tabs.close_named", title = title))
            .flex()
            .items_center()
            .justify_center()
            .cursor_pointer()
            .hover(move |el| el.bg(hover))
            .when(!is_active, |el| {
                el.invisible()
                    .group_hover(hover_group, |style| style.visible())
            })
            .child(
                Icon::new(AppIcon::CircleX)
                    .size(TabMetrics::CLOSE_ICON)
                    .muted(),
            )
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
            .on_click(cx.listener(move |this, _event, _window, cx| {
                cx.stop_propagation();
                this.request_close(id, cx);
            }))
            .into_any_element()
    }

    fn render_new_tab_button(&self, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .ml(TabMetrics::NEW_TAB_MARGIN_LEFT)
            .flex()
            .flex_shrink_0()
            .items_center()
            .child(
                Button::new("new-tab-btn", dbflux_i18n::t!("document.tabs.new"))
                    .ghost()
                    .icon(AppIcon::Plus)
                    .icon_size(TabMetrics::ICON)
                    .icon_only()
                    .on_click(cx.listener(|_this, _event, _window, cx| {
                        cx.emit(TabBarEvent::NewTabRequested);
                    })),
            )
    }
}

impl EventEmitter<TabBarEvent> for TabBar {}

#[derive(Clone, Debug)]
pub enum TabBarEvent {
    NewTabRequested,
    CloseTab(DocumentId),
    CloseOtherTabs(DocumentId),
    CloseAllTabs,
    CloseTabsToLeft(DocumentId),
    CloseTabsToRight(DocumentId),
}

#[cfg(test)]
mod tests {
    use super::environment_of;
    use super::{
        TAB_MENU_CLOSE, TAB_MENU_CLOSE_ALL, TAB_MENU_CLOSE_LEFT, TAB_MENU_CLOSE_OTHERS,
        TAB_MENU_CLOSE_RIGHT, TAB_MENU_SEPARATOR, TabBar, TabBarEvent, next_actionable_index,
        prev_actionable_index,
    };
    use crate::code::CodeDocument;
    use crate::tab_manager::Tab;
    use crate::tab_manager::TabManager;
    use crate::types::DocumentId;
    use dbflux_components::composites::document_tab_title;
    use dbflux_components::primitives::TextVariant;
    use dbflux_components::theme;
    use dbflux_components::typography::AppFonts;
    use dbflux_core::QueryLanguage;
    use dbflux_storage::bootstrap::StorageRuntime;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
    use gpui::{
        AccessibilityFrame, AppContext as _, FontWeight, FrameObserver, Role, TestAppContext,
        VisualTestContext,
    };
    use gpui_component::theme::Theme;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};

    #[test]
    fn build_tab_menu_items_returns_correct_structure() {
        let items = TabBar::build_tab_menu_items();

        assert_eq!(items.len(), 6);
        assert_eq!(
            items[TAB_MENU_CLOSE].label.as_ref(),
            dbflux_i18n::t!("document.tabs.menu.close", locale = "en")
        );
        assert_eq!(
            items[TAB_MENU_CLOSE_OTHERS].label.as_ref(),
            dbflux_i18n::t!("document.tabs.menu.close_others", locale = "en")
        );
        assert_eq!(
            items[TAB_MENU_CLOSE_ALL].label.as_ref(),
            dbflux_i18n::t!("document.tabs.menu.close_all", locale = "en")
        );
        assert!(items[TAB_MENU_SEPARATOR].is_separator);
        assert_eq!(
            items[TAB_MENU_CLOSE_LEFT].label.as_ref(),
            dbflux_i18n::t!("document.tabs.menu.close_left", locale = "en")
        );
        assert_eq!(
            items[TAB_MENU_CLOSE_RIGHT].label.as_ref(),
            dbflux_i18n::t!("document.tabs.menu.close_right", locale = "en")
        );
    }

    #[test]
    fn tab_menu_keys_resolve_in_both_locales() {
        let keys = [
            "document.tabs.menu.close",
            "document.tabs.menu.close_others",
            "document.tabs.menu.close_all",
            "document.tabs.menu.close_left",
            "document.tabs.menu.close_right",
            "document.tabs.unsaved_changes",
        ];

        for key in keys {
            for locale in ["en", "es"] {
                let value = dbflux_i18n::t!(key, locale = locale);
                assert!(!value.is_empty(), "{locale}.{key} resolved empty");
                assert_ne!(value, key, "{locale}.{key} resolved to the raw key");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{locale}.{key} resolved to the missing-translation sentinel"
                );
            }
        }
    }

    #[test]
    fn tab_menu_close_differs_between_locales() {
        let english = dbflux_i18n::t!("document.tabs.menu.close", locale = "en");
        let spanish = dbflux_i18n::t!("document.tabs.menu.close", locale = "es");

        assert_ne!(english, spanish);
    }

    #[test]
    fn build_tab_menu_items_have_icons() {
        let items = TabBar::build_tab_menu_items();

        for (idx, item) in items.iter().enumerate() {
            if item.is_separator {
                assert!(item.icon.is_none(), "separator should have no icon");
            } else {
                assert!(item.icon.is_some(), "item {} should have an icon", idx);
            }
        }
    }

    #[test]
    fn no_tab_menu_items_are_danger_or_submenu() {
        let items = TabBar::build_tab_menu_items();

        for item in &items {
            assert!(!item.is_danger);
            assert!(!item.has_submenu);
        }
    }

    #[test]
    fn next_actionable_skips_separator() {
        let items = TabBar::build_tab_menu_items();

        // 0 -> 1 -> 2 -> 4 (skip separator at 3) -> 5
        assert_eq!(next_actionable_index(0, &items), 1);
        assert_eq!(next_actionable_index(1, &items), 2);
        assert_eq!(next_actionable_index(2, &items), 4);
        assert_eq!(next_actionable_index(4, &items), 5);
    }

    #[test]
    fn next_actionable_stays_at_end() {
        let items = TabBar::build_tab_menu_items();
        assert_eq!(next_actionable_index(5, &items), 5);
    }

    #[test]
    fn prev_actionable_skips_separator() {
        let items = TabBar::build_tab_menu_items();

        // 5 -> 4 -> 2 (skip separator at 3) -> 1 -> 0
        assert_eq!(prev_actionable_index(5, &items), 4);
        assert_eq!(prev_actionable_index(4, &items), 2);
        assert_eq!(prev_actionable_index(2, &items), 1);
        assert_eq!(prev_actionable_index(1, &items), 0);
    }

    #[test]
    fn prev_actionable_stays_at_start() {
        let items = TabBar::build_tab_menu_items();
        assert_eq!(prev_actionable_index(0, &items), 0);
    }

    #[gpui::test]
    fn tab_titles_are_strong_when_active_and_muted_otherwise(cx: &mut TestAppContext) {
        cx.update(theme::init);

        let (active, inactive) = cx.update(|cx| {
            (
                document_tab_title("query.sql", true, cx).inspect(),
                document_tab_title("table/users", false, cx).inspect(),
            )
        });

        for inspection in [active, inactive] {
            assert_eq!(inspection.variant, TextVariant::Body);
            assert_eq!(inspection.family, AppFonts::INTERFACE);
        }

        assert!(active.has_custom_color_override);
        assert_eq!(active.weight_override, Some(FontWeight::SEMIBOLD));
        assert!(inactive.uses_muted_foreground_override);
    }

    /// The close button, a middle-click, and the context menu all emit the same
    /// `TabBarEvent::CloseTab`, so the workspace applies one close policy to
    /// every gesture instead of the bar removing tabs directly.
    #[gpui::test]
    fn every_close_gesture_requests_close_through_one_event(cx: &mut TestAppContext) {
        cx.update(theme::init);

        let manager = cx.update(|cx| cx.new(|_| TabManager::new()));
        let bar = cx.update(|cx| cx.new(|cx| TabBar::new(manager, cx)));
        let id = DocumentId::new();

        let events: Rc<RefCell<Vec<TabBarEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = events.clone();
        cx.update(|cx| {
            cx.subscribe(&bar, move |_, event: &TabBarEvent, _| {
                sink.borrow_mut().push(event.clone());
            })
            .detach();
        });

        cx.update(|cx| {
            bar.update(cx, |bar, cx| bar.request_close(id, cx));
        });
        cx.run_until_parked();

        let recorded = events.borrow().clone();
        assert!(
            matches!(recorded.as_slice(), [TabBarEvent::CloseTab(got)] if *got == id),
            "every close gesture shares one close request, got {recorded:?}"
        );
    }

    /// Keeps the latest rendered accessibility frame of the window it observes.
    #[derive(Default)]
    struct FrameCapture(Mutex<Option<AccessibilityFrame>>);

    impl FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    /// Document tabs are exposed as tabs inside one tab list, and only the
    /// active tab reports itself selected.
    #[gpui::test]
    fn tabs_are_exposed_as_selectable_tabs_in_a_tab_list(cx: &mut TestAppContext) {
        cx.update(gpui_component::init);
        cx.update(theme::init);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });

        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });
        let manager = cx.update(|cx| cx.new(|_| TabManager::new()));

        let capture = Arc::new(FrameCapture::default());
        let (_bar, window) = cx.add_window_view({
            let manager = manager.clone();
            let capture = capture.clone();
            move |window, cx| {
                window.observe_frames(&capture);
                TabBar::new(manager, cx)
            }
        });

        let open_tab = |window: &mut VisualTestContext| {
            let app_state = app_state.clone();
            let manager = manager.clone();
            window.update(|window, cx| {
                let document = cx.new(|cx| {
                    CodeDocument::new_with_language(app_state, None, QueryLanguage::Sql, window, cx)
                });
                let document_id = document.read(cx).id();
                let pane = CodeDocument::into_pane(document, cx);
                manager.update(cx, |manager, cx| {
                    manager.open(Tab::Pane(Box::new(pane)), cx)
                });
                document_id
            })
        };
        let background = open_tab(window);
        let active = open_tab(window);

        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");
        let node = |id: &str| {
            frame
                .nodes()
                .find(|(_, node)| node.id() == id)
                .and_then(|(_, node)| frame.accessibility_node(node))
                .unwrap_or_else(|| panic!("no accessible node {id}"))
        };

        assert_eq!(node("document-tab-list").role(), Role::TabList);

        for (id, selected) in [(active, true), (background, false)] {
            let tab = node(&format!("tab-{}", id.0));
            assert_eq!(tab.role(), Role::Tab);
            assert_eq!(tab.is_selected(), Some(selected), "tab {id:?}");
        }

        // The close button draws only an icon, so it is named after the tab it
        // closes.
        let tab_title =
            dbflux_components::accessibility::accessible_name(&frame, &format!("tab-{}", active.0))
                .expect("the tab is named by its title");
        let close = node(&format!("tab-close-{}", active.0));

        assert_eq!(close.role(), Role::Button);
        assert_eq!(
            close.label(),
            Some(
                dbflux_i18n::t!("document.tabs.close_named", title = tab_title)
                    .to_string()
                    .as_str()
            )
        );
    }

    /// A tab shows the tag of its connection's environment, in the tone the
    /// catalog gives it; a tab without a connection environment shows none.
    #[gpui::test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn a_tab_shows_the_environment_tag_of_its_connection(cx: &mut TestAppContext) {
        use dbflux_core::{ConnectionEnvironment, EnvironmentRule, EnvironmentTone};
        use dbflux_ui_base::AppStateGlobal;

        cx.update(gpui_component::init);
        cx.update(theme::init);
        cx.update(|cx| {
            let host = cx.new(|_| ToastHost::new());
            cx.set_global(ToastGlobal { host });
        });

        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    StorageRuntime::in_memory().expect("isolated storage runtime"),
                )
                .expect("test storage setup")
            })
        });
        let custom_id = uuid::Uuid::from_u128(7);
        let (production, custom, plain) = cx.update(|cx| {
            cx.set_global(AppStateGlobal {
                entity: app_state.clone(),
            });
            app_state.update(cx, |state, _| {
                let make = |name: &str| {
                    dbflux_core::ConnectionProfile::new(
                        name,
                        dbflux_core::DbConfig::default_postgres(),
                    )
                };
                let mut production = make("prod");
                production.environment = Some(ConnectionEnvironment::Production);
                let mut custom = make("qa");
                custom.custom_environment_id = Some(custom_id);
                let plain = make("plain");
                let ids = (production.id, custom.id, plain.id);
                state.profiles_mut().extend([production, custom, plain]);

                let mut catalog = state.environment_catalog().clone();
                catalog.upsert_custom(
                    custom_id,
                    "qa-eu".into(),
                    EnvironmentTone::Success,
                    EnvironmentRule::None,
                );
                state.set_environment_catalog(catalog);
                ids
            })
        });

        let manager = cx.update(|cx| cx.new(|_| TabManager::new()));
        let (_bar, window) = cx.add_window_view({
            let manager = manager.clone();
            move |_, cx| TabBar::new(manager, cx)
        });

        let open_tab = |window: &mut VisualTestContext, connection: uuid::Uuid| {
            let app_state = app_state.clone();
            let manager = manager.clone();
            window.update(|window, cx| {
                let document = cx.new(|cx| {
                    CodeDocument::new_with_language(
                        app_state,
                        Some(connection),
                        QueryLanguage::Sql,
                        window,
                        cx,
                    )
                });
                let document_id = document.read(cx).id();
                let pane = CodeDocument::into_pane(document, cx);
                manager.update(cx, |manager, cx| {
                    manager.open(Tab::Pane(Box::new(pane)), cx)
                });
                document_id
            })
        };
        let production_tab = open_tab(window, production);
        let custom_tab = open_tab(window, custom);
        let plain_tab = open_tab(window, plain);
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let mut tag = |id: DocumentId| {
            let selector: &'static str = Box::leak(format!("tab-environment-{}", id.0).into());
            window.debug_bounds(selector)
        };
        assert!(tag(production_tab).is_some(), "a production tab is tagged");
        assert!(
            tag(custom_tab).is_some(),
            "a custom environment tab is tagged"
        );
        assert!(
            tag(plain_tab).is_none(),
            "a tab without an environment is not"
        );

        let app_state_clone = app_state.clone();
        let resolved = window.update(|_, cx| {
            environment_of(app_state_clone.read(cx), Some(custom))
                .map(|definition| (definition.name, definition.tone))
        });
        assert_eq!(
            resolved,
            Some((Some("qa-eu".into()), EnvironmentTone::Success))
        );
        assert_eq!(
            window.update(|_, cx| environment_of(app_state.read(cx), None)),
            None,
            "a document without a connection has no environment"
        );
    }
}

/// The icon a tab shows for its document kind, matching the icon the sidebar
/// gives the same object (a collection's box, a key-value database's key).
fn tab_icon(icon: super::types::DocumentIcon) -> AppIcon {
    use super::types::DocumentIcon;

    match icon {
        DocumentIcon::Sql => AppIcon::Code,
        DocumentIcon::Table => AppIcon::Table,
        DocumentIcon::Redis => AppIcon::KeyRound,
        DocumentIcon::RedisKey => AppIcon::Hash,
        DocumentIcon::Terminal => AppIcon::SquareTerminal,
        DocumentIcon::Mongo => AppIcon::Database,
        DocumentIcon::Collection => AppIcon::Box,
        DocumentIcon::Script => AppIcon::ScrollText,
        DocumentIcon::Audit => AppIcon::ScrollText,
        DocumentIcon::SchemaViz => AppIcon::Layers,
        DocumentIcon::Chart => AppIcon::ChartSpline,
        DocumentIcon::Dashboard => AppIcon::ChartSpline,
        DocumentIcon::Buckets => AppIcon::Box,
        DocumentIcon::ObjectBrowser => AppIcon::Folder,
        DocumentIcon::DumpAnalysis => AppIcon::HardDrive,
        DocumentIcon::McpApprovals => AppIcon::Bot,
        DocumentIcon::Migrate => AppIcon::ArrowUpDown,
        DocumentIcon::SecretStore => AppIcon::Lock,
        DocumentIcon::Secret => AppIcon::KeyRound,
    }
}

#[cfg(test)]
mod tab_icon_tests {
    use super::tab_icon;
    use crate::types::DocumentIcon;
    use dbflux_components::icons::AppIcon;

    #[test]
    fn collection_and_key_value_tabs_use_their_sidebar_icons() {
        assert_eq!(tab_icon(DocumentIcon::Collection), AppIcon::Box);
        assert_eq!(tab_icon(DocumentIcon::Redis), AppIcon::KeyRound);
        assert_eq!(tab_icon(DocumentIcon::SchemaViz), AppIcon::Layers);
    }
}
