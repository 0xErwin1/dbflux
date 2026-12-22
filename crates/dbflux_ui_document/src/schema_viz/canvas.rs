use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use super::edit::MODE_EDIT_ID;
use super::toolbar::segmented_toggle;
use super::{SchemaVizDocument, toggle_group};
use dbflux_app::keymap::ContextId;
use dbflux_components::controls::Button;
use dbflux_components::diagram::{self, FIT_MAX_ZOOM, snap_to_lattice};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Chamfer, ChamferRing, Icon};
use dbflux_components::tokens::{
    ChamferCut, ChromeColors, DocumentMetrics, Fields, FontSizes, SchemaMetrics, Spacing,
};
use dbflux_ui_base::keymap::{RunCommand, effective_keymap, run_command};

/// The dot grid over the whole viewport. It follows the pan and zoom of the
/// diagram but is painted from the viewport's own bounds, so no part of the
/// canvas is left bare however far the diagram is panned.
fn viewport_dot_grid(color: Hsla, pan: Point<Pixels>, zoom: f32) -> AnyElement {
    canvas(
        |_bounds, _, _cx| {},
        move |bounds, _, window, _cx| {
            let step = diagram::GRID_LATTICE * zoom;
            if step < 4.0 {
                return;
            }
            let dot = SchemaMetrics::DOT * zoom;
            let pan_x: f32 = pan.x.into();
            let pan_y: f32 = pan.y.into();
            let width: f32 = bounds.size.width.into();
            let height: f32 = bounds.size.height.into();
            let mut x = pan_x.rem_euclid(step);
            while x <= width {
                let mut y = pan_y.rem_euclid(step);
                while y <= height {
                    let center = bounds.origin + point(px(x), px(y));
                    window.paint_quad(fill(Bounds::centered_at(center, size(dot, dot)), color));
                    y += step;
                }
                x += step;
            }
        },
    )
    .absolute()
    .size_full()
    .into_any_element()
}

impl SchemaVizDocument {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn render_diagram(&self, window: &mut Window, cx: &mut Context<Self>) -> Div {
        let zoom = self.zoom;
        let pan = self.diagram_pan(window);

        let theme = cx.theme().clone();
        let background = theme.background;
        let border = theme.border;
        let muted_foreground = theme.muted_foreground;

        let diagram_canvas = match &self.layout {
            Some(layout) => {
                let mut canvas_children: Vec<AnyElement> = Vec::new();

                let (edges, edge_chips) = self.render_edges_overlay(layout, &theme);
                if let Some(edges) = edges {
                    canvas_children.push(edges.into_any_element());
                }
                for node_div in self.render_nodes(layout, &theme, cx) {
                    canvas_children.push(node_div.into_any_element());
                }
                canvas_children.extend(edge_chips);

                diagram::diagram_surface(gpui::transparent_black(), pan, zoom, canvas_children)
            }
            None => div()
                .size_full()
                .bg(background)
                .child(self.render_error(&dbflux_i18n::t!("document.schema_viz.error.no_layout"))),
        };

        // Toolbar (P1Schema): zoom out, the zoom readout (click resets the
        // view), zoom in, Fit, Arrange, the layout select, Export, then the
        // table and relation counter and the Types / Indexes toggles.
        let n_tables = self.layout.as_ref().map(|l| l.nodes.len()).unwrap_or(0);
        let n_relations = self.layout.as_ref().map(|l| l.edges.len()).unwrap_or(0);
        let counter_label = dbflux_i18n::t!(
            "document.schema_viz.toolbar.counter",
            tables = n_tables,
            relations = n_relations
        );

        let layout_select = {
            let mut shape = Chamfer::new(ChamferCut::CONTROL)
                .fill(theme.secondary)
                .fill_hover(theme.secondary_hover)
                .border(border)
                .interactive("schema-layout-select-shape");

            if self.layout_menu_open {
                shape = shape.ring(ChamferRing::outline(ChromeColors::tint(&theme)));
            }

            div()
                .relative()
                .flex_shrink_0()
                .child(
                    div()
                        .id("schema-layout-select")
                        .relative()
                        .flex()
                        .items_center()
                        .gap(Fields::GAP)
                        .w(SchemaMetrics::LAYOUT_WIDTH)
                        .h(Fields::HEIGHT)
                        .px(Fields::PADDING_X)
                        .cursor_pointer()
                        .text_size(Fields::TEXT)
                        .text_color(ChromeColors::strong(&theme))
                        .child(shape)
                        .child(
                            Icon::new(AppIcon::ArrowLeftRight)
                                .size(Fields::LEADING_ICON)
                                .color(muted_foreground),
                        )
                        .child(
                            div()
                                .flex_1()
                                .truncate()
                                .child(Self::layout_label(self.layout_format)),
                        )
                        .child(
                            Icon::new(AppIcon::ChevronDown)
                                .size(Fields::CHEVRON)
                                .color(muted_foreground),
                        )
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.layout_menu_open = !this.layout_menu_open;
                            this.export_menu_open = false;
                            cx.notify();
                        })),
                )
                .when(self.layout_menu_open, |d| {
                    d.child(self.render_layout_menu(cx))
                })
        };

        let export_control = div()
            .relative()
            .flex_shrink_0()
            .child(
                Button::new(
                    "schema-export",
                    dbflux_i18n::t!("document.schema_viz.toolbar.export"),
                )
                .icon(AppIcon::FileDown)
                .trailing_icon(AppIcon::ChevronDown)
                .selected(self.export_menu_open)
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.export_menu_open = !this.export_menu_open;
                    this.layout_menu_open = false;
                    cx.notify();
                })),
            )
            .when(self.export_menu_open, |d| {
                d.child(self.render_export_menu(cx))
            });

        let show_types = self.show_types;
        let show_indexes = self.show_indexes;
        let toggles = toggle_group(
            [
                (
                    "schema-viz-show-types",
                    dbflux_i18n::t!("document.schema_viz.toolbar.types"),
                    show_types,
                ),
                (
                    "schema-viz-show-indexes",
                    dbflux_i18n::t!("document.schema_viz.toolbar.indexes"),
                    show_indexes,
                ),
            ],
            cx.listener(|this, id: &SharedString, _, cx| {
                if id.as_ref() == "schema-viz-show-types" {
                    let next = !this.show_types;
                    this.set_show_types(next, cx);
                } else {
                    let next = !this.show_indexes;
                    this.set_show_indexes(next, cx);
                }
            }),
            &theme,
        );

        let mode_switch = segmented_toggle(
            self.mode_switch_items(cx),
            cx.listener(|this, id: &SharedString, _, cx| {
                this.set_edit_mode(id.as_ref() == MODE_EDIT_ID, cx);
            }),
            &theme,
        );

        let zoom_controls = div()
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(DocumentMetrics::GAP)
            .w_full()
            .h(SchemaMetrics::TOOLBAR_HEIGHT)
            .px(DocumentMetrics::PADDING_X)
            .border_b_1()
            .border_color(border)
            .child(
                Button::new(
                    "schema-zoom-out",
                    dbflux_i18n::t!("document.schema_viz.toolbar.zoom_out"),
                )
                .icon(AppIcon::ZoomOut)
                .icon_only()
                .disabled(!diagram::can_zoom_out(self.zoom))
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.zoom = diagram::zoom_out(this.zoom);
                    cx.notify();
                })),
            )
            .child(
                div()
                    .id("schema-zoom-reset")
                    .w(SchemaMetrics::ZOOM_WIDTH)
                    .flex()
                    .justify_center()
                    .cursor_pointer()
                    .font_family(dbflux_components::fonts::editor_family(cx))
                    .text_size(SchemaMetrics::ZOOM_FONT)
                    .text_color(theme.foreground)
                    .tooltip(|window, cx| {
                        gpui_component::tooltip::Tooltip::new(dbflux_i18n::t!(
                            "document.schema_viz.toolbar.reset"
                        ))
                        .build(window, cx)
                    })
                    .on_click(cx.listener(|this, _, _, cx| {
                        this.reset_view();
                        cx.notify();
                    }))
                    .child(format!("{:.0}%", zoom * 100.0)),
            )
            .child(
                Button::new(
                    "schema-zoom-in",
                    dbflux_i18n::t!("document.schema_viz.toolbar.zoom_in"),
                )
                .icon(AppIcon::ZoomIn)
                .icon_only()
                .disabled(!diagram::can_zoom_in(self.zoom))
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.zoom = diagram::zoom_in(this.zoom);
                    cx.notify();
                })),
            )
            .child(
                Button::new(
                    "schema-fit",
                    dbflux_i18n::t!("document.schema_viz.toolbar.fit"),
                )
                .icon(AppIcon::Maximize2)
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.fit_to_view(FIT_MAX_ZOOM);
                    cx.notify();
                })),
            )
            .child(
                Button::new(
                    "schema-arrange",
                    dbflux_i18n::t!("document.schema_viz.toolbar.arrange"),
                )
                .icon(AppIcon::Grid3x3)
                .tab_stop(false)
                .on_click(cx.listener(|this, _, _, cx| {
                    this.arrange();
                    cx.notify();
                })),
            )
            .child(layout_select)
            .child(export_control)
            .child(div().flex_1())
            .child(
                div()
                    .flex_shrink_0()
                    .text_size(SchemaMetrics::ZOOM_FONT)
                    .text_color(muted_foreground)
                    .child(counter_label),
            )
            .child(toggles)
            .child(mode_switch);

        // The viewport handles all pointer and scroll events.
        // It is `relative()` so child `absolute()` elements are anchored to it.
        // `overflow_hidden` clips elements outside the visible area.
        let viewport = div()
            .id("schema-viz-viewport")
            .debug_selector(|| "schema-viz-viewport".to_string())
            .flex_1()
            .relative()
            .overflow_hidden()
            .bg(background)
            .track_focus(&self.focus_handle)
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, event: &MouseDownEvent, window, cx| {
                    this.take_keyboard_for_canvas(window, cx);
                    if event.click_count == 1 && this.dragging_node.is_none() {
                        this.is_panning = true;
                        this.pan_start = event.position;
                    }
                }),
            )
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, window, cx| {
                // Track mouse position in panel-local coordinates for keyboard-opened menus
                this.last_mouse_position = Point::new(
                    event.position.x - this.panel_origin.x,
                    event.position.y - this.panel_origin.y,
                );

                if this.edit.fk.is_some() {
                    let local = this.viewport_local_position(event.position);
                    let graph_point = this.graph_point(local, window);
                    this.move_fk_drag(local, graph_point, cx);
                    return;
                }

                if let Some(node_idx) = this.dragging_node {
                    let local_position = this.viewport_local_position(event.position);
                    let pan = this.diagram_pan(window);
                    let (new_graph_x, new_graph_y) = diagram::dragged_node_position(
                        local_position,
                        this.drag_offset,
                        pan,
                        this.zoom,
                    );
                    this.node_position_overrides.insert(
                        node_idx,
                        Point::new(snap_to_lattice(new_graph_x), snap_to_lattice(new_graph_y)),
                    );
                    cx.notify();
                    return;
                }
                if !this.is_panning {
                    return;
                }
                let dx = event.position.x - this.pan_start.x;
                let dy = event.position.y - this.pan_start.y;
                if dx.abs() > px(0.5) || dy.abs() > px(0.5) {
                    this.pan_offset = Point::new(this.pan_offset.x + dx, this.pan_offset.y + dy);
                    this.pan_start = event.position;
                    cx.notify();
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    this.is_panning = false;
                    this.dragging_node = None;
                    this.finish_fk_drag(cx);
                }),
            )
            .on_scroll(cx.listener(|this, event: &ScrollEvent, window, cx| {
                let mouse = this.viewport_local_position(event.position);
                let delta = event.delta.pixel_delta(px(1.0)).y;
                let pan = this.diagram_pan(window);

                let Some((new_zoom, new_pan)) = diagram::wheel_zoom(mouse, pan, this.zoom, delta)
                else {
                    return;
                };

                this.pan_offset = new_pan;
                this.zoom = new_zoom;
                cx.notify();
            }))
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(|this, event: &MouseDownEvent, _, cx| {
                    // Convert window-absolute position to panel-local
                    let local = Point::new(
                        event.position.x - this.panel_origin.x,
                        event.position.y - this.panel_origin.y,
                    );
                    this.open_context_menu(local, cx);
                }),
            )
            // The diagram's keys arrive as keymap commands in the SchemaViz and
            // ContextMenu contexts (see `active_context`). A diagram command
            // stays here even when it does nothing right now, so the
            // workspace never takes focus away from the diagram; a command
            // only the Global context binds (the palette, tab switching) goes
            // on to the workspace.
            .on_action(cx.listener(|this, action: &RunCommand, window, cx| {
                let Some(command) = run_command(action) else {
                    return;
                };

                if this.dispatch_command(command, window, cx) {
                    return;
                }

                let keymap = effective_keymap();
                let owned_here = [ContextId::SchemaViz, ContextId::ContextMenu]
                    .into_iter()
                    .filter_map(|context| keymap.layer(context))
                    .any(|layer| layer.ordered_bindings().any(|(_, bound)| bound == command));

                if !owned_here {
                    cx.propagate();
                }
            }))
            // Keys no binding takes stop here too, so nothing typed on the
            // diagram reaches the workspace.
            .on_key_down(cx.listener(|_this, _event: &KeyDownEvent, _window, cx| {
                cx.stop_propagation();
            }))
            .child({
                let entity_for_viewport = cx.entity().clone();
                diagram::measure_bounds(move |bounds, cx| {
                    entity_for_viewport.update(cx, |this, cx| {
                        if this.viewport_origin != bounds.origin {
                            this.viewport_origin = bounds.origin;
                            cx.notify();
                        }
                        this.viewport_size = bounds.size;
                        this.apply_pending_fit(cx);
                    });
                })
            })
            .child(viewport_dot_grid(border, pan, zoom))
            .child(diagram_canvas)
            .children(self.render_empty_schema(cx))
            .children(self.render_fk_tooltip(cx));

        let cap_warning = self.table_cap_warning.then(|| {
            div()
                .px(Spacing::MD)
                .py(Spacing::XS)
                .bg(ChromeColors::tint(&theme).opacity(0.08))
                .border_b_1()
                .border_color(theme.border)
                .text_size(FontSizes::XS)
                .text_color(theme.muted_foreground)
                .child(dbflux_i18n::t!("document.schema_viz.status.table_cap"))
        });

        // Clone entity before rendering to avoid borrow conflicts with canvas below.
        let entity_for_origin = cx.entity().clone();

        let edit_bar = self.render_edit_bar(cx);
        let edit_notice = self.render_edit_notice(cx);

        // Context menu overlay (rendered via app's standard component)
        let review_panel = self.render_review_panel(cx);
        let table_picker = self.render_table_picker(cx);
        let context_menu = self.render_context_menu(cx);

        // Track panel origin for context menu positioning (same pattern as
        // DataGridPanel and AuditDocument). event.position from mouse events
        // is window-absolute; the menu renders inside this div, so we need
        // to subtract panel_origin to get local coordinates.
        let origin_tracker = diagram::measure_bounds(move |bounds, cx| {
            entity_for_origin.update(cx, |this, _cx| {
                this.panel_origin = bounds.origin;
            });
        });

        div()
            .relative()
            .size_full()
            .flex()
            .flex_col()
            .bg(background)
            .child(origin_tracker)
            .child(zoom_controls)
            .children(edit_bar)
            .children(edit_notice)
            .children(cap_warning)
            .child(viewport)
            .children(review_panel)
            .child(self.confirm_modal.clone())
            .children(table_picker)
            .when_some(context_menu, |d, menu| d.child(menu))
    }
}
