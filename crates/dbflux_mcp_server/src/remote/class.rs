//! The class a forwarded call is judged by on this desktop.

use dbflux_policy::ExecutionClassification;
use serde_json::{Map, Value};

use crate::tools::ddl::{AlterTableParams, classify_alter_operations};

/// The tool id a forwarded call is authorized as and its class, which are those
/// of the local handler of `tool`. `None` for a tool that has no known class,
/// or arguments that do not tell it: such a call is refused.
pub(super) fn classify(
    tool: &str,
    arguments: &Map<String, Value>,
) -> Option<(&'static str, ExecutionClassification)> {
    use ExecutionClassification::{Admin, AdminDestructive, Destructive, Metadata, Read, Write};

    let judged = match tool {
        "connect" => ("connect", Metadata),
        "disconnect" => ("disconnect", Metadata),
        "get_connection_info" => ("get_connection_info", Metadata),
        "list_databases" => ("list_databases", Metadata),
        "list_schemas" => ("list_schemas", Metadata),
        "list_tables" | "list_collections" => ("list_tables", Metadata),
        "describe_object" => ("describe_object", Metadata),
        "list_root_sections" => ("list_root_sections", Metadata),
        "list_root_section_items" => ("list_root_section_items", Metadata),
        "select_data" => ("select_data", Read),
        "count_records" => ("count_records", Read),
        "aggregate_data" => ("aggregate_data", Read),
        "explain_query" => ("explain_query", Read),
        "preview_mutation" => ("preview_mutation", Read),
        "insert_record" => ("insert_record", Write),
        "update_records" => ("update_records", Write),
        "upsert_record" => ("upsert_record", Write),
        "delete_records" => ("delete_records", Destructive),
        "truncate_table" => ("truncate_table", Destructive),
        "create_table" => ("create_table", Admin),
        "create_index" => ("create_index", Admin),
        "create_type" => ("create_type", Admin),
        "drop_table" => ("drop_table", AdminDestructive),
        "drop_database" => ("drop_database", AdminDestructive),
        "drop_index" => ("drop_index", AdminDestructive),
        // The class of an action is declared by the driver of the connection,
        // which only the machine has.
        "run_root_section_action" => ("run_root_section_action", AdminDestructive),
        "alter_table" => {
            let params: AlterTableParams =
                serde_json::from_value(Value::Object(arguments.clone())).ok()?;
            ("alter_table", classify_alter_operations(&params.operations))
        }
        _ => return None,
    };

    Some(judged)
}
