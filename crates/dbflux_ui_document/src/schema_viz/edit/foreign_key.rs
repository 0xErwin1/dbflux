//! Creating a foreign key on the canvas, by pointer or by keyboard.
//!
//! The pointer drags from a column to a target column; the keyboard picks the
//! source column of the selected table (`f`), then a target column. Both
//! interactions ask the designer whether the key would be accepted, by trying
//! it on a copy, so the tooltip shows exactly what the designer would say and
//! a refused key is never staged.

use std::collections::HashMap;

use gpui::*;
use petgraph::graph::NodeIndex;

use dbflux_app::keymap::Command;
use dbflux_core::{ForeignKeyInfo, TableRef};
use dbflux_diagram::routing::{NodeBounds, OrthogonalRoute, RoutePoint};
use dbflux_schema_viz::designer::{DesignError, DesignOperation};
use dbflux_schema_viz::layout::NODE_HEADER_PX;

use super::review::text::sentence;
use super::{EditCaps, EditUnavailable};
use crate::schema_viz::SchemaVizDocument;
use crate::schema_viz::nodes::row_anchor_y;
use dbflux_schema_viz::layout::{NODE_BODY_TOP_PX, NODE_ROW_PX};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ColumnRef {
    pub(in crate::schema_viz) node: NodeIndex,
    pub(in crate::schema_viz) column: String,
}

/// The designer's answer for a proposed key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct FkVerdict {
    pub(in crate::schema_viz) accepted: bool,
    pub(in crate::schema_viz) message: String,
}

pub(in crate::schema_viz) enum FkInteraction {
    Drag {
        source: ColumnRef,
        /// Pointer in viewport coordinates, for the tooltip.
        pointer: Point<Pixels>,
        /// Pointer in graph coordinates, for the in-progress edge.
        graph_pointer: (f32, f32),
        target: Option<ColumnRef>,
        verdict: Option<FkVerdict>,
    },
    Pick {
        node: NodeIndex,
        source_cursor: usize,
        locked: bool,
        target_cursor: usize,
        verdict: Option<FkVerdict>,
    },
}

/// How a column row takes part in the interaction in progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::schema_viz) enum FkRowRole {
    Source,
    Target { accepted: bool },
}

/// What the tooltip of the interaction in progress shows.
pub(in crate::schema_viz) struct FkTooltip {
    pub(in crate::schema_viz) title: String,
    pub(in crate::schema_viz) verdict: Option<FkVerdict>,
    pub(in crate::schema_viz) hint: String,
    /// Near the pointer for a drag, at the foot of the canvas for the picker.
    pub(in crate::schema_viz) pointer: Option<Point<Pixels>>,
}

impl SchemaVizDocument {
    pub(in crate::schema_viz) fn foreign_key_gate_for(
        &self,
        table: &TableRef,
        caps: Result<EditCaps, EditUnavailable>,
    ) -> Result<(), String> {
        let caps = caps.map_err(EditUnavailable::reason)?;
        if self.is_new_table(table) || caps.can_add_foreign_key_to_existing() {
            Ok(())
        } else {
            Err(dbflux_i18n::t!(
                "document.schema_viz.edit.unavailable.constraints_existing"
            ))
        }
    }

    pub(in crate::schema_viz) fn foreign_key_gate(
        &self,
        caps: Result<EditCaps, EditUnavailable>,
    ) -> Result<(), String> {
        let table = self
            .selected_table_ref()
            .ok_or_else(|| dbflux_i18n::t!("document.schema_viz.edit.unavailable.select_table"))?;
        self.foreign_key_gate_for(&table, caps)
    }

    /// The columns of a node a key can start from: the ones that are not
    /// dropped.
    fn fk_columns(&self, node: NodeIndex) -> Vec<String> {
        let (Some(graph), Some(table)) = (&self.graph, self.node_table_ref(node)) else {
            return Vec::new();
        };
        let dropped = self.edit.summary.markers.dropped_columns(&table);
        graph
            .node_weight(node)
            .map(|weight| {
                weight
                    .columns
                    .iter()
                    .filter(|column| !dropped.contains(&column.name.as_str()))
                    .map(|column| column.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Every column of every table, in canvas order, for the keyboard picker.
    fn fk_candidates(&self) -> Vec<ColumnRef> {
        let Some(graph) = &self.graph else {
            return Vec::new();
        };
        graph
            .nodes()
            .flat_map(|(node, _)| {
                self.fk_columns(node)
                    .into_iter()
                    .map(move |column| ColumnRef { node, column })
            })
            .collect()
    }

    /// The column under a point of graph space.
    pub(in crate::schema_viz) fn column_at(&self, point: (f32, f32)) -> Option<ColumnRef> {
        let graph = self.graph.as_ref()?;
        graph.nodes().find_map(|(node, weight)| {
            let (x, y, width, height) = self.node_rect(node)?;
            let inside =
                point.0 >= x && point.0 <= x + width && point.1 >= y && point.1 < y + height;
            if !inside {
                return None;
            }
            let row = (point.1 - y - NODE_HEADER_PX - NODE_BODY_TOP_PX) / NODE_ROW_PX;
            if row < 0.0 {
                return None;
            }
            let column = weight.columns.get(row as usize)?;
            self.fk_columns(node)
                .contains(&column.name)
                .then(|| ColumnRef {
                    node,
                    column: column.name.clone(),
                })
        })
    }

    pub(in crate::schema_viz) fn begin_fk_drag(
        &mut self,
        node: NodeIndex,
        column: String,
        pointer: Point<Pixels>,
        graph_pointer: (f32, f32),
        cx: &mut Context<Self>,
    ) -> bool {
        if !self.is_editing() || self.edit.fk.is_some() || self.edit.confirm_discard {
            return false;
        }
        let Some(table) = self.node_table_ref(node) else {
            return false;
        };
        if self
            .foreign_key_gate_for(&table, self.edit_access(cx))
            .is_err()
            || !self.fk_columns(node).contains(&column)
        {
            return false;
        }

        self.edit.fk = Some(FkInteraction::Drag {
            source: ColumnRef { node, column },
            pointer,
            graph_pointer,
            target: None,
            verdict: None,
        });
        cx.notify();
        true
    }

    pub(in crate::schema_viz) fn move_fk_drag(
        &mut self,
        pointer: Point<Pixels>,
        graph_pointer: (f32, f32),
        cx: &mut Context<Self>,
    ) {
        let hovered = self.column_at(graph_pointer);
        let Some(FkInteraction::Drag { source, target, .. }) = &self.edit.fk else {
            return;
        };
        let source = source.clone();
        let changed = *target != hovered;
        let verdict = match (&hovered, changed) {
            (Some(hovered), true) if *hovered != source => self.evaluate_fk(&source, hovered),
            _ => None,
        };

        if let Some(FkInteraction::Drag {
            pointer: stored_pointer,
            graph_pointer: stored_graph,
            target,
            verdict: stored_verdict,
            ..
        }) = &mut self.edit.fk
        {
            *stored_pointer = pointer;
            *stored_graph = graph_pointer;
            if changed {
                *target = hovered;
                *stored_verdict = verdict;
            }
        }
        cx.notify();
    }

    /// Releases the drag: an accepted key is staged, a refused or missing
    /// target stages nothing.
    pub(in crate::schema_viz) fn finish_fk_drag(&mut self, cx: &mut Context<Self>) {
        let Some(FkInteraction::Drag {
            source,
            target,
            verdict,
            ..
        }) = self.edit.fk.take()
        else {
            return;
        };
        if let (Some(target), Some(verdict)) = (target, verdict)
            && verdict.accepted
        {
            self.apply_fk(&source, &target, cx);
        }
        cx.notify();
    }

    pub(in crate::schema_viz) fn cancel_fk(&mut self, cx: &mut Context<Self>) {
        if self.edit.fk.take().is_some() {
            cx.notify();
        }
    }

    /// `f`: starts the keyboard picker on the selected table.
    pub(in crate::schema_viz) fn begin_fk_pick(&mut self, cx: &mut Context<Self>) {
        if let Err(reason) = self.foreign_key_gate(self.edit_access(cx)) {
            self.toast(reason, true, cx);
            return;
        }
        let Some(node) = self.selected_node else {
            return;
        };
        if self.fk_columns(node).is_empty() {
            return;
        }
        self.edit.fk = Some(FkInteraction::Pick {
            node,
            source_cursor: 0,
            locked: false,
            target_cursor: 0,
            verdict: None,
        });
        cx.notify();
    }

    fn pick_step(&mut self, delta: isize, cx: &mut Context<Self>) {
        let Some(FkInteraction::Pick {
            node,
            source_cursor,
            locked,
            target_cursor,
            ..
        }) = &self.edit.fk
        else {
            return;
        };
        let (node, locked) = (*node, *locked);
        let length = if locked {
            self.fk_candidates().len()
        } else {
            self.fk_columns(node).len()
        };
        if length == 0 {
            return;
        }
        let current = if locked {
            *target_cursor
        } else {
            *source_cursor
        };
        let next = (current as isize + delta).rem_euclid(length as isize) as usize;

        if let Some(FkInteraction::Pick {
            source_cursor,
            target_cursor,
            ..
        }) = &mut self.edit.fk
        {
            if locked {
                *target_cursor = next;
            } else {
                *source_cursor = next;
            }
        }
        self.refresh_pick_verdict();
        cx.notify();
    }

    fn pick_proposal(&self) -> Option<(ColumnRef, ColumnRef)> {
        let Some(FkInteraction::Pick {
            node,
            source_cursor,
            locked: true,
            target_cursor,
            ..
        }) = &self.edit.fk
        else {
            return None;
        };
        let column = self.fk_columns(*node).get(*source_cursor)?.clone();
        let target = self.fk_candidates().get(*target_cursor)?.clone();
        Some((
            ColumnRef {
                node: *node,
                column,
            },
            target,
        ))
    }

    fn refresh_pick_verdict(&mut self) {
        let verdict = self
            .pick_proposal()
            .and_then(|(source, target)| self.evaluate_fk(&source, &target));
        if let Some(FkInteraction::Pick {
            verdict: stored, ..
        }) = &mut self.edit.fk
        {
            *stored = verdict;
        }
    }

    /// Enter: locks the source column, then creates the key.
    fn pick_confirm(&mut self, cx: &mut Context<Self>) {
        let Some(FkInteraction::Pick { locked, .. }) = &self.edit.fk else {
            return;
        };
        if !*locked {
            if let Some(FkInteraction::Pick { locked, .. }) = &mut self.edit.fk {
                *locked = true;
            }
            self.refresh_pick_verdict();
            cx.notify();
            return;
        }

        let Some((source, target)) = self.pick_proposal() else {
            return;
        };
        let accepted = self
            .evaluate_fk(&source, &target)
            .is_some_and(|verdict| verdict.accepted);
        if accepted {
            self.edit.fk = None;
            self.apply_fk(&source, &target, cx);
        }
    }

    pub(in crate::schema_viz) fn dispatch_foreign_key_command(
        &mut self,
        command: Command,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        let picking = matches!(self.edit.fk, Some(FkInteraction::Pick { .. }));
        match command {
            Command::Cancel | Command::SchemaForeignKey => self.cancel_fk(cx),
            Command::PanUp | Command::SelectTableUp if picking => self.pick_step(-1, cx),
            Command::PanDown | Command::SelectTableDown if picking => self.pick_step(1, cx),
            Command::Execute if picking => self.pick_confirm(cx),
            Command::SchemaToggleEdit
            | Command::SchemaAddTable
            | Command::SchemaAddColumn
            | Command::SchemaDiscardChanges
            | Command::Undo => {}
            _ => return None,
        }
        Some(true)
    }

    fn fk_operation(
        &self,
        source: &ColumnRef,
        target: &ColumnRef,
    ) -> Option<(TableRef, ForeignKeyInfo)> {
        let graph = self.graph.as_ref()?;
        let from = graph.node_weight(source.node)?;
        let to = graph.node_weight(target.node)?;
        let table = TableRef {
            schema: from.id.schema.clone(),
            name: from.id.name.clone(),
        };

        let taken: Vec<String> = self
            .edit
            .designer
            .as_ref()?
            .desired_tables()
            .iter()
            .filter(|candidate| candidate.schema == table.schema && candidate.name == table.name)
            .flat_map(|candidate| {
                let keys = candidate
                    .foreign_keys
                    .iter()
                    .flatten()
                    .map(|key| key.name.clone());
                let constraints = candidate
                    .constraints
                    .iter()
                    .flatten()
                    .map(|constraint| constraint.name.clone());
                keys.chain(constraints).collect::<Vec<_>>()
            })
            .collect();
        let name = super::unique_name(&format!("{}_{}_fkey", table.name, source.column), &taken);

        Some((
            table,
            ForeignKeyInfo {
                name,
                columns: vec![source.column.clone()],
                referenced_table: to.id.name.clone(),
                referenced_schema: to.id.schema.clone(),
                referenced_columns: vec![target.column.clone()],
                on_delete: None,
                on_update: None,
            },
        ))
    }

    /// Whether the designer would take this key, tried on a copy.
    fn evaluate_fk(&self, source: &ColumnRef, target: &ColumnRef) -> Option<FkVerdict> {
        let designer = self.edit.designer.as_ref()?;
        let graph = self.graph.as_ref()?;
        let (table, foreign_key) = self.fk_operation(source, target)?;
        let from = graph
            .node_weight(source.node)?
            .columns
            .iter()
            .find(|column| column.name == source.column)?;
        let to = graph
            .node_weight(target.node)?
            .columns
            .iter()
            .find(|column| column.name == target.column)?;

        let mut probe = designer.clone();
        Some(
            match probe.apply(DesignOperation::AddForeignKey { table, foreign_key }) {
                Ok(()) => FkVerdict {
                    accepted: true,
                    message: dbflux_i18n::t!(
                        if to.is_pk {
                            "document.schema_viz.edit.fk.ok_primary_key"
                        } else {
                            "document.schema_viz.edit.fk.ok_unique"
                        },
                        from = from.type_name,
                        to = to.type_name,
                        column = target.column
                    ),
                },
                Err(error) => FkVerdict {
                    accepted: false,
                    message: refusal_message(&error),
                },
            },
        )
    }

    fn apply_fk(&mut self, source: &ColumnRef, target: &ColumnRef, cx: &mut Context<Self>) {
        let Some((table, foreign_key)) = self.fk_operation(source, target) else {
            return;
        };
        self.designer_apply(
            DesignOperation::AddForeignKey {
                table: table.clone(),
                foreign_key,
            },
            Some(table),
            cx,
        );
    }

    pub(in crate::schema_viz) fn fk_row_role(
        &self,
        node: NodeIndex,
        column: &str,
    ) -> Option<FkRowRole> {
        let (source, target, verdict) = match self.edit.fk.as_ref()? {
            FkInteraction::Drag {
                source,
                target,
                verdict,
                ..
            } => (Some(source.clone()), target.clone(), verdict.as_ref()),
            FkInteraction::Pick {
                node: source_node,
                source_cursor,
                verdict,
                ..
            } => {
                let source = self
                    .fk_columns(*source_node)
                    .get(*source_cursor)
                    .map(|column| ColumnRef {
                        node: *source_node,
                        column: column.clone(),
                    });
                (
                    source,
                    self.pick_proposal().map(|(_, target)| target),
                    verdict.as_ref(),
                )
            }
        };

        let is = |reference: &Option<ColumnRef>| {
            reference
                .as_ref()
                .is_some_and(|reference| reference.node == node && reference.column == column)
        };
        if is(&source) {
            Some(FkRowRole::Source)
        } else if is(&target) {
            Some(FkRowRole::Target {
                accepted: verdict.is_none_or(|verdict| verdict.accepted),
            })
        } else {
            None
        }
    }

    pub(in crate::schema_viz) fn fk_tooltip(&self) -> Option<FkTooltip> {
        let qualified = |reference: &ColumnRef| {
            self.node_table_ref(reference.node)
                .map(|table| format!("{}.{}", table.name, reference.column))
        };

        match self.edit.fk.as_ref()? {
            FkInteraction::Drag {
                source,
                pointer,
                target,
                verdict,
                ..
            } => Some(FkTooltip {
                title: join_title(qualified(source), target.as_ref().and_then(qualified)),
                verdict: verdict.clone(),
                hint: dbflux_i18n::t!("document.schema_viz.edit.fk.hint_drag"),
                pointer: Some(*pointer),
            }),
            FkInteraction::Pick {
                node,
                source_cursor,
                locked,
                verdict,
                ..
            } => {
                let source = self
                    .fk_columns(*node)
                    .get(*source_cursor)
                    .map(|column| ColumnRef {
                        node: *node,
                        column: column.clone(),
                    });
                let target = self.pick_proposal().map(|(_, target)| target);
                Some(FkTooltip {
                    title: join_title(
                        source.as_ref().and_then(qualified),
                        target.as_ref().and_then(qualified),
                    ),
                    verdict: verdict.clone(),
                    hint: if *locked {
                        dbflux_i18n::t!("document.schema_viz.edit.fk.hint_target")
                    } else {
                        dbflux_i18n::t!("document.schema_viz.edit.fk.hint_source")
                    },
                    pointer: None,
                })
            }
        }
    }

    /// The dashed edge of the interaction in progress: from the source column
    /// to the pointer, or to the picked target column.
    pub(in crate::schema_viz) fn fk_preview_route(
        &self,
        bounds: &HashMap<NodeIndex, NodeBounds>,
    ) -> Option<OrthogonalRoute> {
        let graph = self.graph.as_ref()?;
        let (source, end) = match self.edit.fk.as_ref()? {
            FkInteraction::Drag {
                source,
                graph_pointer,
                ..
            } => (source.clone(), *graph_pointer),
            FkInteraction::Pick {
                node,
                source_cursor,
                ..
            } => {
                let column = self.fk_columns(*node).get(*source_cursor)?.clone();
                let source = ColumnRef {
                    node: *node,
                    column,
                };
                let (_, target) = self.pick_proposal()?;
                let target_bounds = bounds.get(&target.node)?;
                let target_weight = graph.node_weight(target.node)?;
                let anchor_y =
                    target_bounds.y + row_anchor_y(&target_weight.columns, Some(&target.column));
                let source_bounds = bounds.get(&source.node)?;
                let facing_x = if target_bounds.x + target_bounds.width / 2.0
                    >= source_bounds.x + source_bounds.width / 2.0
                {
                    target_bounds.x
                } else {
                    target_bounds.x + target_bounds.width
                };
                (source, (facing_x, anchor_y))
            }
        };

        let source_bounds = bounds.get(&source.node)?;
        let source_weight = graph.node_weight(source.node)?;
        let start_y = source_bounds.y + row_anchor_y(&source_weight.columns, Some(&source.column));
        let start_x = if end.0 >= source_bounds.x + source_bounds.width / 2.0 {
            source_bounds.x + source_bounds.width
        } else {
            source_bounds.x
        };
        let middle = (start_x + end.0) / 2.0;

        Some(OrthogonalRoute {
            points: vec![
                RoutePoint {
                    x: start_x,
                    y: start_y,
                },
                RoutePoint {
                    x: middle,
                    y: start_y,
                },
                RoutePoint {
                    x: middle,
                    y: end.1,
                },
                RoutePoint { x: end.0, y: end.1 },
            ],
        })
    }
}

fn join_title(source: Option<String>, target: Option<String>) -> String {
    match (source, target) {
        (Some(source), Some(target)) => format!("{source} → {target}"),
        (Some(source), None) => source,
        _ => String::new(),
    }
}

pub(in crate::schema_viz) fn refusal_message(error: &DesignError) -> String {
    match error {
        DesignError::ForeignKeyTypeMismatch {
            column_type,
            referenced_type,
            ..
        } => dbflux_i18n::t!(
            "document.schema_viz.edit.fk.err_type",
            from = column_type,
            to = referenced_type
        ),
        DesignError::ForeignKeyTargetNotUnique { table, columns } => dbflux_i18n::t!(
            "document.schema_viz.edit.fk.err_not_unique",
            table = table,
            column = columns.join(", ")
        ),
        DesignError::NoColumns { .. } => {
            dbflux_i18n::t!("document.schema_viz.edit.fk.err_no_columns")
        }
        DesignError::ForeignKeyColumnCountMismatch { local, referenced } => dbflux_i18n::t!(
            "document.schema_viz.edit.fk.err_count_mismatch",
            local = column_count(*local),
            referenced = referenced
        ),
        other => sentence(&other.to_string()),
    }
}

fn column_count(count: usize) -> String {
    if count == 1 {
        dbflux_i18n::t!("document.schema_viz.edit.fk.count_columns_one")
    } else {
        dbflux_i18n::t!(
            "document.schema_viz.edit.fk.count_columns_many",
            count = count
        )
    }
}
