use gpui::prelude::*;
use gpui::*;

use dbflux_core::observability::actions as audit_actions;
use dbflux_core::observability::{
    AuditAction, EventCategory, EventOrigin, EventOutcome, EventRecord, EventSeverity,
};
use dbflux_core::{Connection, TaskKind, TaskTarget};
use std::sync::Arc;
use uuid::Uuid;

use super::{FetchedSchemaBulk, LoadStatus, LoadedSchemaData, SchemaVizDocument, SchemaVizMode};

impl SchemaVizDocument {
    /// Emits an audit event for schema visualization operations.
    pub(super) fn emit_audit_event(
        &self,
        severity: EventSeverity,
        outcome: EventOutcome,
        action: AuditAction,
        summary: &str,
        details: serde_json::Value,
        cx: &App,
    ) {
        let now_ms = dbflux_core::chrono::Utc::now().timestamp_millis();
        let object_id = self
            .database
            .as_ref()
            .map(|d| format!("{}/{}", self.profile_id, d))
            .unwrap_or_else(|| self.profile_id.to_string());

        let event = EventRecord::config(
            now_ms,
            severity,
            outcome,
            summary,
            "schema_diagram",
            object_id,
        )
        .with_typed_action(action)
        .with_origin(EventOrigin::local())
        .with_actor_id("local")
        .with_connection_context(
            self.profile_id.to_string(),
            self.database.as_deref().unwrap_or(""),
            "",
        );

        let event = event.with_details_json(details.to_string());

        if let Err(e) = self.app_state.read(cx).audit_service().record(event) {
            log::error!("CRITICAL: schema_viz audit event failed to record: {}", e);
        }
    }

    /// What the task row names: the database, else the focal table; "global"
    /// only for a whole-database diagram that has no database to name.
    pub(super) fn task_scope_label(database: &Option<String>, mode: &SchemaVizMode) -> String {
        database
            .clone()
            .or_else(|| match mode {
                SchemaVizMode::Focused { table, .. } => Some(table.clone()),
                SchemaVizMode::Global => None,
            })
            .unwrap_or_else(|| dbflux_i18n::t!("document.schema_viz.task.global_scope"))
    }

    /// Spawns the background loading task for schema data.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn spawn_loading(
        &mut self,
        profile_id: Uuid,
        database: Option<String>,
        mode: SchemaVizMode,
        connection: Option<Arc<dyn Connection>>,
        cx: &mut Context<Self>,
    ) {
        // Register the task with the TasksPanel before spawning
        let (task_id, cancel_token) = {
            let database_label = Self::task_scope_label(&database, &mode);
            let description =
                dbflux_i18n::t!("document.schema_viz.task.load", database = database_label);
            let target = TaskTarget {
                profile_id,
                database: database.clone(),
            };
            self.app_state.update(cx, |state, _cx| {
                state.start_task_for_target(TaskKind::LoadSchema, description, Some(target))
            })
        };

        // Store cancel token so it can be triggered from cancel_loading()
        let cancel_token = Arc::new(cancel_token);
        self.cancel_token = Some(cancel_token.clone());

        let task = cx.background_executor().spawn(async move {
            match connection {
                Some(connection) => {
                    Self::load_focused_schema_blocking(database, mode, &connection, cancel_token)
                }
                None => Err(dbflux_i18n::t!(
                    "document.schema_viz.error.connection_unavailable"
                )),
            }
        });

        // The load runs on a background task and can outlive its tab, or its
        // window. The future only ever upgrades a weak handle, after the await:
        // holding a strong one across it would keep the document — and the app
        // state — alive until the load finishes.
        let app_state = self.app_state.downgrade();
        cx.spawn(async move |entity, cx| {
            let load_result = task.await;

            // Determine if cancelled by checking if error message is "Cancelled"
            let is_cancelled = load_result
                .as_ref()
                .err()
                .map(|e| e == "Cancelled")
                .unwrap_or(false);

            cx.update(|cx| {
                let (Some(entity), Some(app_state)) = (entity.upgrade(), app_state.upgrade())
                else {
                    // The tab or the app state went away while the schema was
                    // loading: nothing is left to update.
                    log::debug!("Schema diagram load finished after its document was released");
                    return;
                };

                entity.update(cx, |doc, cx| {
                    match load_result {
                        Ok(result) => {
                            let LoadedSchemaData {
                                tables,
                                graph,
                                layout,
                                capped,
                                tables_loaded,
                                bulk,
                                complete: metadata_complete,
                            } = result;
                            #[cfg(not(feature = "telemetry"))]
                            let _metadata_complete = metadata_complete;
                            let (focal_table, focal_schema) = match &doc.mode {
                                SchemaVizMode::Focused { table, schema } => {
                                    (table.clone(), schema.clone())
                                }
                                SchemaVizMode::Global => ("".to_string(), None),
                            };
                            let mode_str = match &doc.mode {
                                SchemaVizMode::Focused { .. } => "focused",
                                SchemaVizMode::Global => "global",
                            };
                            let table_count = tables.len();
                            let edge_count = graph.edge_count();
                            let layout_format = format!("{:?}", doc.layout_format);

                            let details = serde_json::json!({
                                "mode": mode_str,
                                "table": focal_table,
                                "schema": focal_schema,
                                "database": doc.database,
                                "table_count": table_count,
                                "edge_count": edge_count,
                                "layout_format": layout_format,
                                "tables_loaded": tables_loaded,
                            });
                            doc.emit_audit_event(
                                EventSeverity::Info,
                                EventOutcome::Success,
                                audit_actions::SCHEMA_VIZ_OPEN,
                                "Opened schema diagram",
                                details,
                                cx,
                            );

                            // Seed the connection manager's per-schema caches
                            // with the unfiltered bulk result, so the sidebar's
                            // Indexes and Foreign Keys folders are warm and a
                            // later consumer does not refetch. A failed bulk
                            // seam arrives as `None` and leaves its cache key
                            // empty rather than caching a stand-in.
                            app_state.update(cx, |state, cx| {
                                for FetchedSchemaBulk {
                                    database,
                                    schema,
                                    columns,
                                    indexes,
                                    foreign_keys,
                                } in bulk
                                {
                                    if let Some(columns) = columns {
                                        state.set_schema_columns(
                                            doc.profile_id,
                                            database.clone(),
                                            schema.clone(),
                                            columns,
                                        );
                                    }
                                    if let Some(indexes) = indexes {
                                        state.set_schema_indexes(
                                            doc.profile_id,
                                            database.clone(),
                                            schema.clone(),
                                            indexes,
                                        );
                                    }
                                    if let Some(foreign_keys) = foreign_keys {
                                        state.set_schema_foreign_keys(
                                            doc.profile_id,
                                            database,
                                            schema,
                                            foreign_keys,
                                        );
                                    }
                                }

                                state.complete_task(task_id);
                                cx.emit(dbflux_ui_base::AppStateChanged);
                            });

                            let viewport_width = 800.0;
                            let viewport_height = 600.0;
                            let initial_pan = if let Some(focal_node) =
                                graph.nodes().find(|(_, n)| {
                                    n.id.name == focal_table
                                        && n.id.schema.as_ref() == focal_schema.as_ref()
                                }) {
                                if let Some(focal_layout) = layout.nodes.get(&focal_node.0) {
                                    let focal_center_x = focal_layout.x + focal_layout.width / 2.0;
                                    let focal_center_y = focal_layout.y + focal_layout.height / 2.0;
                                    let viewport_center_x = viewport_width / 2.0;
                                    let viewport_center_y = viewport_height / 2.0;
                                    Some(Point::new(
                                        px(viewport_center_x - focal_center_x * doc.zoom),
                                        px(viewport_center_y - focal_center_y * doc.zoom),
                                    ))
                                } else {
                                    None
                                }
                            } else {
                                None
                            };
                            doc.tables = tables;
                            doc.graph = Some(graph);
                            doc.layout = Some(layout);
                            doc.load_status = LoadStatus::Ready;
                            #[cfg(feature = "telemetry")]
                            if metadata_complete
                                && !doc
                                    .cancel_token
                                    .as_ref()
                                    .is_some_and(|token| token.is_cancelled())
                                && let Some(ticket) = doc.usage_ticket.take()
                                && let Err(error) = ticket.record(
                                    dbflux_core::observability::usage::UsageFeature::SchemaInspect,
                                )
                            {
                                log::warn!("Schema inspection usage recording failed: {error:?}");
                            }
                            doc.table_cap_warning = capped;
                            match initial_pan {
                                Some(pan) => doc.pan_offset = pan,
                                None => doc.pending_fit = true,
                            }
                            doc.close_orphaned_inspector(cx);
                            doc.rebuild_designer_after_reload(cx);
                        }
                        Err(msg) => {
                            let mode_str = match &doc.mode {
                                SchemaVizMode::Focused { .. } => "focused",
                                SchemaVizMode::Global => "global",
                            };

                            // Emit cancel or error audit event
                            if is_cancelled {
                                let details = serde_json::json!({
                                    "mode": mode_str,
                                    "database": doc.database,
                                    "reason": "cancelled",
                                });
                                doc.emit_audit_event(
                                    EventSeverity::Warn,
                                    EventOutcome::Failure,
                                    audit_actions::SCHEMA_VIZ_CANCEL,
                                    "Schema diagram loading cancelled",
                                    details,
                                    cx,
                                );

                                // Cancel the task in the TasksPanel
                                app_state.update(cx, |state, cx| {
                                    state.cancel_task(task_id);
                                    cx.emit(dbflux_ui_base::AppStateChanged);
                                });
                            } else {
                                let details = serde_json::json!({
                                    "mode": mode_str,
                                    "error": msg,
                                    "database": doc.database,
                                });
                                doc.emit_audit_event(
                                    EventSeverity::Error,
                                    EventOutcome::Failure,
                                    audit_actions::SCHEMA_VIZ_ERROR,
                                    "Schema diagram load error",
                                    details,
                                    cx,
                                );

                                // Fail the task in the TasksPanel
                                app_state.update(cx, |state, cx| {
                                    state.fail_task(task_id, msg.clone());
                                    cx.emit(dbflux_ui_base::AppStateChanged);
                                });
                            }
                            doc.abandon_designer_reload();
                            doc.load_status = LoadStatus::Error(msg);
                        }
                    }
                    cx.notify();
                })
            });
        })
        .detach();
    }
}
