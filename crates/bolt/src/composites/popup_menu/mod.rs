//! The menu look for the popup menus gpui-component opens on its own, such as
//! the context menu of an input or a code editor.

use std::rc::Rc;

use gpui::prelude::*;
use gpui::{Action, AnyElement, App, Div, SharedString, Stateful};
use gpui_component::menu::{PopupMenuLook, PopupMenuRow};

use super::menu_item::{MenuItem, menu_chrome, menu_row_visual, render_separator};
use crate::icon::IconSource;
use crate::tokens::MenuMetrics;

/// macOS and Windows open a system menu, which draws no element.
#[cfg(all(test, not(any(target_os = "macos", target_os = "windows"))))]
mod tests;

/// Draws gpui-component's popup menus with the frame and rows of
/// [`super::menu_frame`] and [`super::menu_row`]. `icon` names the leading
/// icon of the row that runs an action.
///
/// macOS and Windows open the context menu of an input as a menu of the
/// system, which this does not reach.
pub fn install_popup_menu_look(icon: fn(&dyn Action) -> Option<IconSource>, cx: &mut App) {
    cx.set_global(PopupMenuLook {
        frame,
        row: Rc::new(move |row, cx| render_row(row, icon, cx)),
    });
}

fn frame(panel: Stateful<Div>, cx: &App) -> Stateful<Div> {
    menu_chrome(panel, cx).min_w(MenuMetrics::SUBMENU_WIDTH)
}

fn render_row(
    row: PopupMenuRow,
    icon: fn(&dyn Action) -> Option<IconSource>,
    cx: &App,
) -> AnyElement {
    let PopupMenuRow::Item {
        index,
        label,
        action,
        shortcut,
        checked,
        disabled,
        danger,
        selected,
    } = row
    else {
        return render_separator(cx).into_any_element();
    };

    let item = MenuItem {
        icon: action.and_then(icon),
        is_danger: danger,
        disabled,
        shortcut,
        checked,
        ..MenuItem::new(label)
    };
    let id = SharedString::from(format!("popup-menu-row-{index}"));

    menu_row_visual(id, &item, selected, false, cx).into_any_element()
}
