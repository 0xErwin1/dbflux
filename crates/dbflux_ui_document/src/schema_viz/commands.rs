use gpui::prelude::*;
use gpui::*;

use dbflux_schema_viz::layout::LayoutFormat;

use super::{SchemaVizDocument, inspector};
use crate::handle::DocumentEvent;
use dbflux_app::keymap::Command;
use dbflux_components::diagram::{self, snap_to_lattice};
use dbflux_diagram::Direction;

impl SchemaVizDocument {
    /// Dispatches a keymap command, from the diagram's own key handler or
    /// from the workspace. Returns true if the command was handled.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub fn dispatch_command(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        if self.context_menu.is_some()
            && matches!(
                cmd,
                Command::MenuUp | Command::MenuDown | Command::MenuSelect | Command::MenuBack
            )
        {
            self.dispatch_menu_command(cmd, cx);
            return true;
        }

        if self.table_picker.is_some() && self.dispatch_to_table_picker(cmd, cx) {
            return true;
        }

        if cmd == Command::SchemaFindTable {
            return self.open_table_picker(window, cx);
        }

        if let Some(handled) = self.dispatch_edit_command(cmd, window, cx) {
            return handled;
        }

        match cmd {
            Command::Execute => {
                let Some(selected) = self.selected_node else {
                    return false;
                };
                self.open_schema_inspector(selected, cx);
                true
            }
            Command::FocusRight => {
                if self.selected_node.is_none() {
                    return false;
                }
                if self.is_editing() {
                    self.focus_inspector(cx);
                } else if let Some(selected) = self.selected_node {
                    self.open_schema_inspector(selected, cx);
                }
                true
            }
            Command::Cancel => {
                if self.context_menu.is_some() {
                    self.close_context_menu(cx);
                    self.focus_handle.focus(window, cx);
                    return true;
                }
                if self.selected_node.is_some() {
                    self.selected_node = None;
                    self.close_orphaned_inspector(cx);
                    cx.notify();
                    return true;
                }
                false
            }
            Command::OpenContextMenu => {
                let menu_pos = if self.last_mouse_position != Point::default() {
                    self.last_mouse_position
                } else {
                    Point::new(px(400.0), px(300.0))
                };
                self.open_context_menu(menu_pos, cx);
                true
            }
            Command::ZoomIn => {
                self.zoom = diagram::zoom_in(self.zoom);
                cx.notify();
                true
            }
            Command::ZoomOut => {
                self.zoom = diagram::zoom_out(self.zoom);
                cx.notify();
                true
            }
            Command::LayoutLeftRight => {
                self.set_layout_format(LayoutFormat::LeftRight, cx);
                true
            }
            Command::LayoutSnowflake => {
                self.set_layout_format(LayoutFormat::Snowflake, cx);
                true
            }
            Command::LayoutCompact => {
                self.set_layout_format(LayoutFormat::Compact, cx);
                true
            }
            Command::PanLeft => {
                self.pan_by(50.0, 0.0, cx);
                true
            }
            Command::PanRight => {
                self.pan_by(-50.0, 0.0, cx);
                true
            }
            Command::PanUp => {
                self.pan_by(0.0, 50.0, cx);
                true
            }
            Command::PanDown => {
                self.pan_by(0.0, -50.0, cx);
                true
            }
            Command::SelectTableLeft => {
                self.select_table_towards(Direction::Left, cx);
                true
            }
            Command::SelectTableRight => {
                self.select_table_towards(Direction::Right, cx);
                true
            }
            Command::SelectTableUp => {
                self.select_table_towards(Direction::Up, cx);
                true
            }
            Command::SelectTableDown => {
                self.select_table_towards(Direction::Down, cx);
                true
            }
            Command::MoveTableLeft => {
                self.move_selected_table(-20.0, 0.0, cx);
                true
            }
            Command::MoveTableRight => {
                self.move_selected_table(20.0, 0.0, cx);
                true
            }
            Command::MoveTableUp => {
                self.move_selected_table(0.0, -20.0, cx);
                true
            }
            Command::MoveTableDown => {
                self.move_selected_table(0.0, 20.0, cx);
                true
            }
            _ => false,
        }
    }

    /// Moves the camera by the given screen-space offset.
    pub(super) fn pan_by(&mut self, dx: f32, dy: f32, cx: &mut Context<Self>) {
        let pan_x: f32 = self.pan_offset.x.into();
        let pan_y: f32 = self.pan_offset.y.into();
        self.pan_offset = Point::new(px(pan_x + dx), px(pan_y + dy));
        cx.notify();
    }

    /// Selects the nearest table in `direction` and centers on it.
    ///
    /// With nothing selected yet, it starts from the spatial edge the
    /// direction points away from: the first table for Right and Down, the
    /// last for Left and Up.
    pub(super) fn select_table_towards(&mut self, direction: Direction, cx: &mut Context<Self>) {
        if let Some(next) = self.find_next_node(direction) {
            self.selected_node = Some(next);
            self.center_on_node(next);
            self.follow_selection_in_inspector(next, cx);
            cx.notify();
            return;
        }

        if self.selected_node.is_some() {
            return;
        }

        let sorted = self.spatial_sorted_nodes();
        let start = match direction {
            Direction::Right | Direction::Down => sorted.first().copied(),
            Direction::Left | Direction::Up => sorted.last().copied(),
        };

        if let Some(node) = start {
            self.selected_node = Some(node);
            self.center_on_node(node);
            self.follow_selection_in_inspector(node, cx);
            cx.notify();
        }
    }

    /// Moves an open schema inspector to the newly selected table, so the
    /// details panel follows keyboard selection. A closed rail stays closed.
    pub(super) fn follow_selection_in_inspector(
        &mut self,
        node_idx: petgraph::graph::NodeIndex,
        cx: &mut Context<Self>,
    ) {
        if self.schema_inspector_title.is_some() {
            self.open_schema_inspector(node_idx, cx);
        }
    }

    /// Nudges the selected table by the given graph-space offset, snapping
    /// the result onto the diagram lattice.
    pub(super) fn move_selected_table(&mut self, dx: f32, dy: f32, cx: &mut Context<Self>) {
        let Some(selected) = self.selected_node else {
            return;
        };

        let current_pos = self
            .node_position_overrides
            .get(&selected)
            .copied()
            .or_else(|| {
                self.layout
                    .as_ref()
                    .and_then(|l| l.nodes.get(&selected))
                    .map(|n| Point::new(n.x, n.y))
            })
            .unwrap_or(Point::new(0.0, 0.0));

        self.node_position_overrides.insert(
            selected,
            Point::new(
                snap_to_lattice(current_pos.x + dx),
                snap_to_lattice(current_pos.y + dy),
            ),
        );
        cx.notify();
    }

    /// Executes the action at the given index in the current context menu.
    /// Builds (or reuses) a `SchemaInspector` for the given table node and
    /// emits a `DocumentEvent::OpenInspector` so the workspace mounts it in
    /// the right-side rail.
    pub(super) fn open_schema_inspector(
        &mut self,
        node_idx: petgraph::graph::NodeIndex,
        cx: &mut Context<Self>,
    ) {
        if self.is_editing() {
            self.open_edit_inspector(node_idx, cx);
            return;
        }
        let Some(graph) = self.graph.as_ref() else {
            return;
        };
        let Some(snapshot) = inspector::snapshot_for_node(graph, node_idx) else {
            return;
        };

        let title = snapshot.qualified_name();

        let content = match self.schema_inspector_content.clone() {
            Some(existing) => {
                existing.update(cx, |c, cx| c.open(snapshot, cx));
                existing
            }
            None => {
                let new_content = cx.new(|cx| inspector::SchemaInspector::new(snapshot, cx));
                self._schema_inspector_subscription = Some(cx.subscribe(
                    &new_content,
                    |this, _, event: &inspector::SchemaInspectorEvent, cx| match event {
                        inspector::SchemaInspectorEvent::Close => {
                            this.mark_inspector_closed();
                            cx.emit(DocumentEvent::CloseInspector);
                        }
                    },
                ));
                self.schema_inspector_content = Some(new_content.clone());
                new_content
            }
        };

        let title = SharedString::from(title);
        self.schema_inspector_title = Some(title.clone());

        cx.emit(DocumentEvent::OpenInspector {
            title,
            content: content.into(),
            content_has_header: true,
        });
    }

    /// Re-mounts this tab's schema inspector when the tab becomes active, so
    /// the shared rail shows it again after the user returns. Nothing is sent
    /// when the tab has no inspector open: the workspace already hid the rail.
    pub fn set_active_tab(&mut self, active: bool, cx: &mut Context<Self>) {
        if !active {
            return;
        }

        let mounted: Option<AnyView> = if self.is_editing() {
            self.edit.inspector.content.clone().map(Into::into)
        } else {
            self.schema_inspector_content.clone().map(Into::into)
        };
        let (Some(title), Some(content)) = (self.schema_inspector_title.clone(), mounted) else {
            return;
        };

        cx.emit(DocumentEvent::OpenInspector {
            title,
            content,
            content_has_header: true,
        });
    }

    /// Forgets the mounted schema inspector after the user dismissed the
    /// workspace rail, so the next activation leaves the rail closed.
    pub fn mark_inspector_closed(&mut self) {
        self.schema_inspector_title = None;
        self.edit.inspector.focused = false;
    }
}
