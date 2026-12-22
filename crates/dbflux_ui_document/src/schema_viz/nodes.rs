use gpui::prelude::*;
use gpui::*;

use dbflux_schema_viz::layout::{
    LayoutResult, NODE_BODY_BOTTOM_PX, NODE_BODY_TOP_PX, NODE_HEADER_PX, NODE_INDEX_HEADER_PX,
    NODE_INDEX_ROW_PX, NODE_ROW_PX, NodeLayout,
};

use super::SchemaVizDocument;
use super::edit::{
    FkRowRole, leading_marker, marker_chip, marker_color, marker_label, marker_wash,
};
use dbflux_components::diagram::{self, NodeCard};
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Chamfer, ChamferRing, Icon};
use dbflux_components::tokens::{ChamferCut, ChromeColors, SchemaMetrics, Spacing, SyntaxColors};
use dbflux_core::TableRef;
use dbflux_schema_viz::designer::PendingMarker;
use petgraph::graph::NodeIndex;

/// Longest type name shown in a column row before it is cut short.
///
/// The row reserves a fixed slot for it, and the types that overflow it are the
/// loud ones — `timestamp with time zone`, `character varying(255)` — whose first
/// characters already identify them.
pub(super) const TYPE_NAME_CHARS: usize = dbflux_schema_viz::layout::NODE_TYPE_MAX_CHARS;

/// An outline stroked along the edge of the element it is placed in, which it
/// fills.
///
/// A div border does not show on the diagram: gpui's `paint_quad` splits a
/// border-only quad into edge strips and intersects the content mask, already
/// in transformed space, with strips still in local space, so under the
/// diagram's pan transform every strip is clipped away. A stroked path is not
/// split, and it is what the other controls' focus ring uses.
fn outline_ring(color: Hsla, cut: Pixels) -> Chamfer {
    Chamfer::new(cut).ring(ChamferRing::outline(color))
}

/// A dashed 1 px outline along the edge of the element it is placed in, drawn
/// as short filled quads: a dashed div border is a border-only quad, which does
/// not show on the diagram (see [`outline_ring`]).
fn dashed_outline(color: Hsla) -> impl IntoElement {
    const DASH: f32 = 3.0;
    const GAP: f32 = 3.0;

    canvas(
        |_, _, _| {},
        move |bounds, _, window, _| {
            let width: f32 = bounds.size.width.into();
            let height: f32 = bounds.size.height.into();
            let mut dash = |x: f32, y: f32, w: f32, h: f32| {
                window.paint_quad(fill(
                    Bounds::new(bounds.origin + point(px(x), px(y)), size(px(w), px(h))),
                    color,
                ));
            };

            let mut x = 0.0;
            while x < width {
                let length = DASH.min(width - x);
                dash(x, 0.0, length, 1.0);
                dash(x, height - 1.0, length, 1.0);
                x += DASH + GAP;
            }
            let mut y = 0.0;
            while y < height {
                let length = DASH.min(height - y);
                dash(0.0, y, 1.0, length);
                dash(width - 1.0, y, 1.0, length);
                y += DASH + GAP;
            }
        },
    )
    .absolute()
    .size_full()
}

/// Height of a foreign key's anchor inside its table card: the centre of the
/// column's row, or the top of the body when the column is not listed.
pub(super) fn row_anchor_y(
    columns: &[dbflux_schema_viz::graph::ColumnSummary],
    column_name: Option<&String>,
) -> f32 {
    let body_top = NODE_HEADER_PX + NODE_BODY_TOP_PX;

    column_name
        .and_then(|name| columns.iter().position(|column| &column.name == name))
        .map_or(body_top, |index| {
            body_top + index as f32 * NODE_ROW_PX + NODE_ROW_PX / 2.0
        })
}

/// Shortens a column type to fit its row slot, keeping the tail visible.
pub(super) fn truncate_type_name(type_name: &str) -> String {
    if type_name.chars().count() <= TYPE_NAME_CHARS {
        return type_name.to_owned();
    }
    let head: String = type_name.chars().take(TYPE_NAME_CHARS - 1).collect();
    format!("{head}…")
}

impl SchemaVizDocument {
    /// Whether table names carry their schema. A diagram whose tables all live
    /// in one schema is that schema's own diagram, so the prefix says nothing.
    pub(super) fn shows_schema_prefix(&self) -> bool {
        self.graph.as_ref().is_some_and(graph_spans_schemas)
    }

    pub(super) fn render_nodes(
        &self,
        layout: &LayoutResult,
        theme: &gpui_component::theme::Theme,
        cx: &mut Context<Self>,
    ) -> Vec<Div> {
        let Some(graph) = &self.graph else {
            return Vec::new();
        };

        let dragging_node = self.dragging_node;

        graph
            .nodes()
            .filter_map(|(idx, node)| {
                let node_layout = layout.nodes.get(&idx)?;
                Some(self.render_node(node, node_layout, idx, theme, dragging_node, cx))
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn render_node(
        &self,
        node: &dbflux_schema_viz::graph::TableNode,
        layout: &NodeLayout,
        node_idx: petgraph::graph::NodeIndex,
        theme: &gpui_component::theme::Theme,
        dragging_node: Option<petgraph::graph::NodeIndex>,
        cx: &mut Context<Self>,
    ) -> Div {
        let width = layout.width;

        let position_override = self.node_position_overrides.get(&node_idx);
        let (node_left, node_top) =
            position_override.map_or((layout.x, layout.y), |pos| (pos.x, pos.y));

        let is_selected = self.selected_node.as_ref() == Some(&node_idx);

        let tint = ChromeColors::tint(theme);
        let muted_fg = theme.muted_foreground;

        let is_dragging = dragging_node == Some(node_idx);

        let node_idx_clone = node_idx;

        let table_name = match (&node.id.schema, self.shows_schema_prefix()) {
            (Some(schema), true) => format!("{}.{}", schema, node.id.name),
            _ => node.id.name.clone(),
        };

        let table_ref = TableRef {
            schema: node.id.schema.clone(),
            name: node.id.name.clone(),
        };
        let has_session = self.edit.designer.is_some();
        let table_marker = has_session
            .then(|| self.edit.summary.table_marker(&table_ref))
            .flatten();
        let invalid = has_session && self.edit.summary.is_invalid(&table_ref);
        let changed_columns = if has_session {
            self.edit.summary.changes_in(&table_ref)
        } else {
            0
        };

        let node_header = diagram::node_header_at_zoom(
            AppIcon::Table,
            table_name,
            is_selected,
            NODE_HEADER_PX,
            self.zoom,
            theme,
            cx,
        )
        .when(
            table_marker == Some(PendingMarker::New) || changed_columns > 0,
            |header| {
                let (color, selector) = (
                    marker_color(
                        if table_marker == Some(PendingMarker::New) {
                            PendingMarker::New
                        } else {
                            PendingMarker::Changed
                        },
                        theme,
                    ),
                    format!("schema-node-diamond-{}", node_idx.index()),
                );
                // 02 puts a diamond before the title of every table the changeset
                // touches, in the marker's color. It sits in the header's side
                // padding, clear of the icon.
                header.child(
                    div()
                        .debug_selector(move || selector.clone())
                        .absolute()
                        .left(px(1.0))
                        .top_0()
                        .h_full()
                        .flex()
                        .items_center()
                        .text_color(color)
                        .text_size(SchemaMetrics::INDEX_LABEL_FONT)
                        .child("\u{25c6}"),
                )
            },
        )
        .when(table_marker == Some(PendingMarker::New), |header| {
            header.child(marker_chip(
                marker_label(PendingMarker::New),
                marker_color(PendingMarker::New, theme),
            ))
        })
        .when(changed_columns > 0, |header| {
            header.child(marker_chip(
                changed_columns.to_string(),
                marker_color(PendingMarker::Changed, theme),
            ))
        });

        let mut col_rows: Vec<AnyElement> = node
            .columns
            .iter()
            .map(|col| {
                self.render_column_row(node_idx, &table_ref, col, theme, cx)
                    .into_any_element()
            })
            .collect();
        if is_selected && self.is_editing() && self.add_column_row_available(cx) {
            col_rows.push(self.render_add_column_row(node_idx, theme, cx));
        }

        // Indexes section (only when show_indexes is true and there are indexes)
        let show_indexes = self.show_indexes;
        let index_color = SyntaxColors::for_current(cx).number;
        let indexes_section = if show_indexes && !node.indexes.is_empty() {
            let index_rows: Vec<_> = node
                .indexes
                .iter()
                .map(|idx| {
                    let label = format!("{} ({})", idx.name, idx.columns.join(", "));

                    div()
                        .flex()
                        .items_center()
                        .h(px(NODE_INDEX_ROW_PX))
                        .gap(SchemaMetrics::ROW_GAP)
                        .overflow_hidden()
                        .font_family(dbflux_components::fonts::editor_family(cx))
                        .text_size(SchemaMetrics::ROW_FONT)
                        .text_color(muted_fg)
                        .child(
                            Icon::new(AppIcon::Hash)
                                .size(SchemaMetrics::ROW_ICON)
                                .color(index_color),
                        )
                        .child(div().flex_1().min_w_0().truncate().child(label))
                        .when(idx.unique, |d| {
                            d.child(
                                Icon::new(AppIcon::KeyRound)
                                    .size(SchemaMetrics::ROW_ICON)
                                    .color(tint),
                            )
                        })
                })
                .collect::<Vec<_>>();

            Some(
                div()
                    .flex()
                    .flex_col()
                    .relative()
                    .px(SchemaMetrics::CARD_PADDING_X)
                    .pt(px(1.0))
                    .child(
                        dbflux_components::diagram::node_separator_for_zoom(
                            theme.border,
                            self.zoom,
                        )
                        .top_0(),
                    )
                    .child(
                        div()
                            .h(px(NODE_INDEX_HEADER_PX))
                            .flex()
                            .items_center()
                            .child(
                                dbflux_components::primitives::Text::label(dbflux_i18n::t!(
                                    "document.schema_viz.node.indexes"
                                ))
                                .font_size(SchemaMetrics::INDEX_LABEL_FONT),
                            ),
                    )
                    .children(index_rows),
            )
        } else {
            None
        };

        // A selected table shows selection the way the board draws it: its
        // header takes the tinted fill and its edge the tint, with no focus
        // ring, which stays reserved for keyboard focus.
        let mut card = NodeCard::new(node_left, node_top, width)
            .selected(is_selected)
            .dragging(is_dragging)
            .header(node_header)
            .body(diagram::node_body(col_rows).pb(px(NODE_BODY_BOTTOM_PX)));
        if let Some(section) = indexes_section {
            card = card.footer(section);
        }

        // A new table is ringed green and an invalid one red, over the
        // selection edge.
        let ring = if invalid {
            Some(theme.danger)
        } else if table_marker == Some(PendingMarker::New) {
            Some(theme.success)
        } else {
            None
        };

        card.build(theme)
            .debug_selector(move || format!("schema-node-{}", node_idx_clone.index()))
            .when_some(ring, |card, color| {
                card.child(
                    div()
                        .debug_selector(move || {
                            format!("schema-node-ring-{}", node_idx_clone.index())
                        })
                        .absolute()
                        .inset_0()
                        .child(outline_ring(color, ChamferCut::INPUT)),
                )
            })
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.take_keyboard_for_canvas(window, cx);
                    if event.click_count >= 2 {
                        this.selected_node = Some(node_idx_clone);
                        this.open_schema_inspector(node_idx_clone, cx);
                        return;
                    }
                    if event.click_count == 1 {
                        this.selected_node = Some(node_idx_clone);
                        this.open_schema_inspector(node_idx_clone, cx);
                        this.dragging_node = Some(node_idx_clone);
                        this.is_panning = false;
                        let zoom = this.zoom;
                        let node_x = this
                            .node_position_overrides
                            .get(&node_idx_clone)
                            .map(|p| p.x)
                            .or_else(|| {
                                this.layout
                                    .as_ref()
                                    .and_then(|l| l.nodes.get(&node_idx_clone))
                                    .map(|n| n.x)
                            })
                            .unwrap_or(0.0);
                        let node_y = this
                            .node_position_overrides
                            .get(&node_idx_clone)
                            .map(|p| p.y)
                            .or_else(|| {
                                this.layout
                                    .as_ref()
                                    .and_then(|l| l.nodes.get(&node_idx_clone))
                                    .map(|n| n.y)
                            })
                            .unwrap_or(0.0);
                        let pan = this.diagram_pan(window);
                        let pan_x: f32 = pan.x.into();
                        let pan_y: f32 = pan.y.into();
                        let node_screen_x = px(node_x * zoom + pan_x);
                        let node_screen_y = px(node_y * zoom + pan_y);
                        let local_position = this.viewport_local_position(event.position);
                        this.drag_offset = Point::new(
                            local_position.x - node_screen_x,
                            local_position.y - node_screen_y,
                        );
                        this.node_position_overrides
                            .insert(node_idx_clone, Point::new(node_x, node_y));
                    }
                }),
            )
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(move |this, event: &MouseDownEvent, _, cx| {
                    // Always retarget the selection to the node under the cursor
                    // before opening the menu so the menu actions apply to the
                    // table the user actually right-clicked on (not a stale
                    // previously-selected table).
                    this.selected_node = Some(node_idx_clone);
                    let local = Point::new(
                        event.position.x - this.panel_origin.x,
                        event.position.y - this.panel_origin.y,
                    );
                    this.open_context_menu(local, cx);
                    cx.stop_propagation();
                }),
            )
    }
    /// 03's dashed row at the end of the selected table: the pointer's
    /// `a`.
    fn render_add_column_row(
        &self,
        node_idx: NodeIndex,
        theme: &gpui_component::theme::Theme,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let selector = format!("schema-node-add-column-{}", node_idx.index());
        div()
            .id(SharedString::from(selector.clone()))
            .debug_selector(move || selector.clone())
            .relative()
            .flex()
            .items_center()
            .gap(SchemaMetrics::ROW_GAP)
            .h(px(NODE_ROW_PX - 4.0))
            .mt(Spacing::XS)
            .px(Spacing::SM)
            .child(dashed_outline(theme.input))
            .text_size(SchemaMetrics::ROW_FONT)
            .text_color(theme.muted_foreground)
            .cursor_pointer()
            .child(
                Icon::new(AppIcon::Plus)
                    .size(SchemaMetrics::ROW_ICON)
                    .color(theme.muted_foreground),
            )
            .child(
                div()
                    .flex_1()
                    .child(dbflux_i18n::t!("document.schema_viz.edit.bar.add_column")),
            )
            .when_some(
                dbflux_ui_base::keymap::shortcut_label(
                    dbflux_app::keymap::ContextId::SchemaViz,
                    dbflux_app::keymap::Command::SchemaAddColumn,
                ),
                |row, hint| row.child(dbflux_components::primitives::Kbd::new(hint)),
            )
            // A press on the row is not the start of dragging the node.
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
            .on_click(cx.listener(|this, _, _, cx| this.add_column(cx)))
            .into_any_element()
    }

    /// One column of a table card: its key icon, name and type, the pending
    /// marker of the column and, in Edit mode, the start of a foreign key.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render_column_row(
        &self,
        node_idx: NodeIndex,
        table: &TableRef,
        col: &dbflux_schema_viz::graph::ColumnSummary,
        theme: &gpui_component::theme::Theme,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        let tint = ChromeColors::tint(theme);
        let strong = ChromeColors::strong(theme);
        let muted_fg = theme.muted_foreground;
        let show_types = self.show_types;

        let key_icon = if col.is_pk {
            Some((AppIcon::KeyRound, theme.warning))
        } else if col.is_fk {
            Some((AppIcon::Link2, theme.info))
        } else {
            None
        };

        let has_session = self.edit.designer.is_some();
        let markers = if has_session {
            self.edit.summary.markers.column(table, &col.name)
        } else {
            Vec::new()
        };
        let marker = leading_marker(&markers);
        let dropped = marker == Some(PendingMarker::Dropped);
        let renamed_from = has_session
            .then(|| self.edit.summary.renamed_from(table, &col.name))
            .flatten()
            .map(str::to_owned);
        let role = self.fk_row_role(node_idx, &col.name);

        let wash = match (role, marker) {
            (Some(FkRowRole::Target { accepted: false }), _) => Some(theme.danger.opacity(0.12)),
            (Some(_), _) => Some(tint.opacity(0.12)),
            (None, Some(marker)) => Some(marker_wash(marker, theme)),
            (None, None) => None,
        };
        let has_issue = has_session && self.edit.summary.column_issue(table, &col.name).is_some();
        let ring = match role {
            Some(FkRowRole::Target { accepted: false }) => Some(theme.danger),
            Some(_) => Some(tint),
            None if has_issue => Some(theme.danger),
            None => None,
        };
        let ring_selector = format!("schema-cell-ring-{}-{}", node_idx.index(), col.name);

        let column_name = col.name.clone();
        div()
            .id(SharedString::from(format!(
                "schema-col-{}-{}",
                node_idx.index(),
                col.name
            )))
            .debug_selector({
                let selector = format!("schema-col-{}-{}", node_idx.index(), col.name);
                move || selector.clone()
            })
            .relative()
            .flex()
            .items_center()
            .h(px(NODE_ROW_PX))
            .gap(SchemaMetrics::ROW_GAP)
            .overflow_hidden()
            .font_family(dbflux_components::fonts::editor_family(cx))
            .text_size(SchemaMetrics::ROW_FONT)
            .when_some(wash, |row, color| row.bg(color))
            .when_some(ring, |row, color| {
                row.child(
                    div()
                        .debug_selector(move || ring_selector.clone())
                        .absolute()
                        .inset_0()
                        .child(outline_ring(color, px(0.0))),
                )
            })
            .when_some(marker, |row, marker| {
                row.child(
                    div()
                        .absolute()
                        .left(px(1.0))
                        .top(px(9.0))
                        .size(Spacing::XXS)
                        .bg(marker_color(marker, theme)),
                )
            })
            .child(match key_icon {
                Some((icon, color)) => Icon::new(icon)
                    .size(SchemaMetrics::ROW_ICON)
                    .color(color)
                    .into_any_element(),
                None => div()
                    .flex_shrink_0()
                    .w(SchemaMetrics::ROW_ICON)
                    .into_any_element(),
            })
            .child({
                let name_selector = format!("schema-col-name-{}-{}", node_idx.index(), col.name);
                let name = div()
                    .debug_selector(move || name_selector.clone())
                    .text_color(if dropped { muted_fg } else { strong })
                    .when(dropped, |name| name.line_through());
                // A renamed column keeps its whole new name; the old one, which
                // follows it, is what gives way when the row is short.
                if renamed_from.is_some() {
                    name.flex_shrink_0().whitespace_nowrap()
                } else {
                    name.flex_1().min_w_0().truncate()
                }
                .child(col.name.clone())
            })
            .when_some(renamed_from, |row, from| {
                let from_selector = format!("schema-col-from-{}-{}", node_idx.index(), col.name);
                row.child(
                    div()
                        .debug_selector(move || from_selector.clone())
                        .flex_1()
                        .min_w_0()
                        .truncate()
                        .text_color(muted_fg)
                        .text_size(SchemaMetrics::INDEX_LABEL_FONT)
                        .child(dbflux_i18n::t!(
                            "document.schema_viz.edit.marker.renamed_from",
                            from = from
                        )),
                )
            })
            .when(show_types, |row| {
                row.child({
                    let shown = truncate_type_name(&col.type_name);
                    let cut = shown != col.type_name;
                    let whole = col.type_name.clone();
                    div()
                        .id(SharedString::from(format!(
                            "schema-type-{}-{}",
                            node_idx.index(),
                            col.name
                        )))
                        .flex_shrink_0()
                        .whitespace_nowrap()
                        .pr(Spacing::XXS)
                        .text_color(muted_fg)
                        .when(dropped, |ty| ty.line_through())
                        .when(cut, |ty| {
                            ty.tooltip(move |window, cx| {
                                gpui_component::tooltip::Tooltip::new(whole.clone())
                                    .build(window, cx)
                            })
                        })
                        .child(shown)
                })
            })
            .when(self.is_editing(), |row| {
                row.cursor_crosshair().on_mouse_down(
                    MouseButton::Left,
                    cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                        if event.click_count != 1 {
                            return;
                        }
                        let local = this.viewport_local_position(event.position);
                        let graph_point = this.graph_point(local, window);
                        if this.begin_fk_drag(node_idx, column_name.clone(), local, graph_point, cx)
                        {
                            this.selected_node = Some(node_idx);
                            cx.stop_propagation();
                        }
                    }),
                )
            })
    }
}

/// Whether the tables of `graph` live in more than one schema.
pub(super) fn graph_spans_schemas(graph: &dbflux_schema_viz::graph::SchemaGraph) -> bool {
    let mut schemas = graph.nodes().map(|(_, node)| node.id.schema.as_ref());
    match schemas.next() {
        Some(first) => schemas.any(|schema| schema != first),
        None => false,
    }
}
