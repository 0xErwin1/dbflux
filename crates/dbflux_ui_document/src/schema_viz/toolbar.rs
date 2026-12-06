use gpui::prelude::*;
use gpui::*;

use dbflux_schema_viz::layout::LayoutFormat;

use super::SchemaVizDocument;
use dbflux_components::composites::{MenuItem, menu_frame, menu_row};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Chamfer, Icon};
use dbflux_components::tokens::{
    ChamferCut, ChromeColors, Fields, FontSizes, SchemaMetrics, Spacing,
};

/// Minimum width of the toolbar menus.
pub(super) const SCHEMA_MENU_WIDTH: Pixels = px(160.0);

/// One segment of a toggle track.
pub(super) struct ToggleItem {
    pub(super) id: &'static str,
    pub(super) label: String,
    pub(super) active: bool,
    pub(super) icon: Option<AppIcon>,
    /// Why the segment cannot be used. An unavailable segment draws muted,
    /// takes no click and says why in its tooltip.
    pub(super) unavailable: Option<String>,
}

/// Independent on/off toggles drawn as a segmented track (the Types and
/// Indexes switches of P1Schema): every active item shows the raised thumb.
///
/// Each item is a switch named by its own label and carrying its on/off state,
/// so assistive technology and UI automation can tell the two apart and read
/// whether the diagram is showing that group.
pub(super) fn toggle_group<const N: usize>(
    items: [(&'static str, String, bool); N],
    on_toggle: impl Fn(&SharedString, &mut Window, &mut App) + 'static,
    theme: &gpui_component::Theme,
) -> impl IntoElement {
    segmented_toggle(
        items.into_iter().map(|(id, label, active)| ToggleItem {
            id,
            label,
            active,
            icon: None,
            unavailable: None,
        }),
        on_toggle,
        theme,
    )
}

/// The track of [`toggle_group`] for items that may carry an icon or be
/// unavailable (the View / Edit switch).
pub(super) fn segmented_toggle(
    items: impl IntoIterator<Item = ToggleItem>,
    on_toggle: impl Fn(&SharedString, &mut Window, &mut App) + 'static,
    theme: &gpui_component::Theme,
) -> impl IntoElement {
    let on_toggle = std::rc::Rc::new(on_toggle);

    let segments = items.into_iter().map(|item| {
        let on_toggle = on_toggle.clone();
        let ToggleItem {
            id,
            label,
            active,
            icon,
            unavailable,
        } = item;
        let id = SharedString::from(id);
        let clicked = id.clone();
        let accessible_label = SharedString::from(label.clone());

        let thumb = if active {
            Chamfer::new(ChamferCut::KEYCAP).fill(theme.secondary)
        } else if unavailable.is_some() {
            Chamfer::new(ChamferCut::KEYCAP).fill(theme.background)
        } else {
            Chamfer::new(ChamferCut::KEYCAP)
                .fill_hover(theme.accent)
                .interactive(SharedString::from(format!("{id}-thumb")))
        };
        let muted = unavailable.is_some();

        div()
            .id(id)
            .role(Role::Switch)
            .aria_label(accessible_label)
            .aria_toggled(if active {
                Toggled::True
            } else {
                Toggled::False
            })
            .relative()
            .flex()
            .items_center()
            .gap(Spacing::XS)
            .h(SEGMENT_HEIGHT)
            .px(Fields::SEGMENT_PADDING_X)
            .text_color(if active {
                ChromeColors::strong(theme)
            } else {
                theme.muted_foreground
            })
            .when(muted, |segment| segment.opacity(0.5))
            .when(!muted, |segment| {
                segment
                    .cursor_pointer()
                    .on_click(move |_, window, cx| on_toggle(&clicked, window, cx))
            })
            .when_some(unavailable, |segment, reason| {
                segment.tooltip(move |window, cx| {
                    gpui_component::tooltip::Tooltip::new(reason.clone()).build(window, cx)
                })
            })
            .child(thumb)
            .when_some(icon, |segment, icon| {
                segment.child(Icon::new(icon).size(SchemaMetrics::HEADER_ICON))
            })
            .child(label)
    });

    div()
        .relative()
        .flex()
        .flex_none()
        .items_center()
        .p(Fields::SEGMENT_TRACK_PADDING)
        .text_size(FontSizes::XS)
        .child(
            Chamfer::new(ChamferCut::CONTROL)
                .fill(theme.background)
                .border(theme.border),
        )
        .children(segments)
}

/// Height of a toggle segment (the 24 px segments of P1Schema).
pub(super) const SEGMENT_HEIGHT: Rems = SchemaMetrics::TOGGLE_HEIGHT;

impl SchemaVizDocument {
    pub(crate) fn layout_label(format: LayoutFormat) -> String {
        match format {
            LayoutFormat::LeftRight => dbflux_i18n::t!("document.schema_viz.layout.left_right"),
            LayoutFormat::Snowflake => dbflux_i18n::t!("document.schema_viz.layout.snowflake"),
            LayoutFormat::Compact => dbflux_i18n::t!("document.schema_viz.layout.compact"),
        }
    }

    pub(super) fn render_layout_menu(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let items = [
            LayoutFormat::LeftRight,
            LayoutFormat::Snowflake,
            LayoutFormat::Compact,
        ]
        .into_iter()
        .map(|format| {
            let mut item = MenuItem::new(Self::layout_label(format));
            if self.layout_format == format {
                item = item.icon(AppIcon::Check);
            }

            menu_row(
                SharedString::from(format!("schema-layout-{format:?}")),
                &item,
                self.layout_format == format,
                cx,
            )
            .on_click(cx.listener(move |this, _, _, cx| {
                this.set_layout_format(format, cx);
                this.layout_menu_open = false;
                cx.notify();
            }))
            .into_any_element()
        })
        .collect::<Vec<_>>();

        self.build_dropdown_menu(items, cx)
    }

    pub(super) fn render_export_menu(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let items = vec![
            menu_row(
                "schema-export-dbml",
                &MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.copy_as_dbml"))
                    .icon(AppIcon::Copy),
                false,
                cx,
            )
            .on_click(cx.listener(|this, _, _, cx| {
                this.export_dbml(cx);
                this.export_menu_open = false;
                cx.notify();
            }))
            .into_any_element(),
            menu_row(
                "schema-export-sql",
                &MenuItem::new(dbflux_i18n::t!("document.schema_viz.menu.copy_as_sql"))
                    .icon(AppIcon::Copy),
                false,
                cx,
            )
            .on_click(cx.listener(|this, _, _, cx| {
                this.copy_as_sql(cx);
                this.export_menu_open = false;
                cx.notify();
            }))
            .into_any_element(),
        ];

        self.build_dropdown_menu(items, cx)
    }

    pub(super) fn build_dropdown_menu(
        &self,
        items: Vec<AnyElement>,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        deferred(
            menu_frame(cx)
                .absolute()
                .top_full()
                .mt(Spacing::XS)
                .left_0()
                .min_w(SCHEMA_MENU_WIDTH)
                .occlude()
                .on_mouse_down_out(cx.listener(|this, _, _, cx| {
                    this.layout_menu_open = false;
                    this.export_menu_open = false;
                    cx.notify();
                }))
                .children(items),
        )
        .with_priority(2)
    }
}
