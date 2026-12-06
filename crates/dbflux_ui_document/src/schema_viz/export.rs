use gpui::prelude::*;
use gpui::*;

use dbflux_core::observability::actions as audit_actions;
use dbflux_core::observability::{EventOutcome, EventSeverity};

use super::SchemaVizDocument;
use dbflux_ui_base::toast::PendingToast;

impl SchemaVizDocument {
    /// Export the current schema graph as DBML to clipboard.
    pub fn export_dbml(&mut self, cx: &mut Context<Self>) {
        let graph = match &self.graph {
            Some(g) => g,
            None => return,
        };

        let scope = dbflux_schema_viz::DbmlScope::Subgraph;
        let dbml_result = dbflux_schema_viz::to_dbml(graph, scope);

        match dbml_result {
            Ok(dbml_text) => {
                cx.write_to_clipboard(ClipboardItem::new_string(dbml_text));

                self.pending_toast = Some(PendingToast {
                    message: dbflux_i18n::t!("document.schema_viz.toast.dbml_copied"),
                    is_error: false,
                });

                // Emit audit event
                let details = serde_json::json!({
                    "scope": "Subgraph",
                    "table_count": graph.node_count(),
                    "edge_count": graph.edge_count(),
                });
                self.emit_audit_event(
                    EventSeverity::Info,
                    EventOutcome::Success,
                    audit_actions::SCHEMA_VIZ_EXPORT_DBML,
                    "Exported schema to DBML",
                    details,
                    cx,
                );
            }
            Err(e) => {
                log::error!("DBML export failed: {}", e);

                self.pending_toast = Some(PendingToast {
                    message: dbflux_i18n::t!("document.schema_viz.toast.dbml_failed", error = e),
                    is_error: true,
                });

                // Emit error audit event
                let details = serde_json::json!({
                    "error": e,
                });
                self.emit_audit_event(
                    EventSeverity::Error,
                    EventOutcome::Failure,
                    audit_actions::SCHEMA_VIZ_EXPORT_DBML,
                    "DBML export failed",
                    details,
                    cx,
                );
            }
        }
    }

    /// Copy the current schema graph as SQL DDL to clipboard.
    pub fn copy_as_sql(&mut self, cx: &mut Context<Self>) {
        let graph = match &self.graph {
            Some(g) => g,
            None => return,
        };

        let scope = dbflux_schema_viz::SqlScope::Subgraph;
        let sql_result = dbflux_schema_viz::to_sql(graph, scope);

        match sql_result {
            Ok(sql_text) => {
                cx.write_to_clipboard(ClipboardItem::new_string(sql_text.clone()));

                self.pending_toast = Some(PendingToast {
                    message: dbflux_i18n::t!("document.schema_viz.toast.sql_copied"),
                    is_error: false,
                });

                let details = serde_json::json!({
                    "scope": "Subgraph",
                    "table_count": graph.node_count(),
                    "edge_count": graph.edge_count(),
                    "sql_length": sql_text.len(),
                });
                self.emit_audit_event(
                    EventSeverity::Info,
                    EventOutcome::Success,
                    audit_actions::SCHEMA_VIZ_EXPORT_SQL,
                    "Exported schema as SQL",
                    details,
                    cx,
                );
            }
            Err(e) => {
                log::error!("SQL export failed: {}", e);

                self.pending_toast = Some(PendingToast {
                    message: dbflux_i18n::t!("document.schema_viz.toast.sql_failed", error = e),
                    is_error: true,
                });

                let details = serde_json::json!({ "error": e });
                self.emit_audit_event(
                    EventSeverity::Error,
                    EventOutcome::Failure,
                    audit_actions::SCHEMA_VIZ_EXPORT_SQL,
                    "SQL export failed",
                    details,
                    cx,
                );
            }
        }
    }
}
