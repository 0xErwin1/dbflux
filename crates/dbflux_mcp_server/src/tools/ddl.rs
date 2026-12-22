//! DDL operation tools for MCP server.
//!
//! Provides type-safe parameter structs for data definition operations:
//! - `create_table`: Create a new table with columns and constraints
//! - `alter_table`: Modify table structure (add/drop/alter columns, constraints)
//! - `create_index`: Create an index on one or more columns
//! - `drop_index`: Remove an index
//! - `create_type`: Create custom types (PostgreSQL only)
//! - `drop_table`: Drop a table (requires confirmation)
//! - `drop_database`: Drop a database (requires confirmation)
//!
//! Operations are classified per-tool and per-alter action risk level.

use crate::{
    DbFluxServer,
    execution::SessionStep,
    helper::{IntoErrorData, *},
    state::ServerState,
};
use dbflux_core::{
    AddForeignKeyRequest, CodeGenCapabilities, ColumnSnapshot, Connection, CreateTypeRequest,
    DbKind, DropForeignKeyRequest, QueryRequest, SchemaChange, TableRef, TypeAttributeDefinition,
    TypeDefinition, Value,
};
use rmcp::{
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ErrorData},
    schemars::JsonSchema,
    tool, tool_router,
};
use serde::Deserialize;
use std::collections::HashSet;

fn default_true() -> Option<bool> {
    Some(true)
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ColumnDef {
    #[schemars(description = "Column name")]
    pub name: String,

    #[schemars(description = "Column type (e.g., 'integer', 'varchar(255)', 'timestamp')")]
    pub r#type: String,

    pub nullable: Option<bool>,

    pub primary_key: Option<bool>,

    pub auto_increment: Option<bool>,

    pub default: Option<serde_json::Value>,

    pub references: Option<ForeignKeyRef>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ForeignKeyRef {
    pub table: String,

    pub column: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateTableParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Table name to create")]
    pub table: String,

    #[schemars(description = "Column definitions")]
    pub columns: Vec<ColumnDef>,

    #[schemars(description = "Columns for composite primary key (if not defined per-column)")]
    pub primary_key: Option<Vec<String>>,

    #[schemars(default = "default_true")]
    pub if_not_exists: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct AlterOperation {
    #[schemars(
        description = "Action type: add_column, drop_column, rename_column, alter_column, add_constraint, drop_constraint"
    )]
    pub action: String,

    pub column: Option<String>,

    pub definition: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct AlterTableParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Table name to alter")]
    pub table: String,

    #[schemars(description = "Alter operations to perform")]
    pub operations: Vec<AlterOperation>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateIndexParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Table name")]
    pub table: String,

    #[schemars(description = "Columns to include in the index")]
    pub columns: Vec<String>,

    #[schemars(description = "Index name (auto-generated if not provided)")]
    pub index_name: Option<String>,

    pub unique: Option<bool>,

    pub if_not_exists: Option<bool>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DropIndexParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    pub table: Option<String>,

    #[schemars(description = "Index name to drop")]
    pub index_name: String,

    pub if_exists: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct TypeAttribute {
    pub name: String,

    pub r#type: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CreateTypeParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Type name")]
    pub name: String,

    #[schemars(description = "Type: enum, composite, or domain")]
    pub r#type: String,

    #[schemars(description = "Values for enum type")]
    pub values: Option<Vec<String>>,

    #[schemars(description = "Attributes for composite type")]
    pub attributes: Option<Vec<TypeAttribute>>,

    #[schemars(description = "Base type for domain type")]
    pub base_type: Option<String>,

    pub if_not_exists: Option<bool>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DropTableParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Table name to drop")]
    pub table: String,

    pub cascade: Option<bool>,

    pub if_exists: Option<bool>,

    #[schemars(description = "Confirmation string - must match table name exactly")]
    pub confirm: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DropDatabaseParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Database name to drop")]
    pub database: String,

    pub if_exists: Option<bool>,

    #[schemars(description = "Confirmation string - must match database name exactly")]
    pub confirm: String,
}

#[derive(Debug, Clone)]
struct CreateTypeRequestParams {
    connection_id: String,
    name: String,
    type_type: String,
    values: Option<Vec<String>>,
    attributes: Option<Vec<TypeAttribute>>,
    base_type: Option<String>,
    if_not_exists: bool,
}

const DROP_TABLE_CONFIRMATION_ERROR: &str = "Confirmation string must match table name exactly";
const DROP_DATABASE_CONFIRMATION_ERROR: &str =
    "Confirmation string must match database name exactly";
const CREATE_TYPE_POSTGRES_ONLY_ERROR: &str =
    "CREATE TYPE is only supported for PostgreSQL connections";
const POSTGRES_DUPLICATE_OBJECT_SQLSTATE: &str = "42710";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreateTypeKind {
    Enum,
    Composite,
    Domain,
}

impl CreateTypeKind {
    fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "enum" => Ok(Self::Enum),
            "composite" => Ok(Self::Composite),
            "domain" => Ok(Self::Domain),
            other => Err(format!(
                "Unsupported type '{}'. Expected one of: enum, composite, domain",
                other
            )),
        }
    }
}

fn is_simple_postgres_identifier(identifier: &str) -> bool {
    let mut chars = identifier.chars();
    let Some(first) = chars.next() else {
        return false;
    };

    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }

    chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '$')
}

fn validate_postgres_type_name(name: &str) -> Result<(), String> {
    let trimmed = name.trim();

    if trimmed.contains('"') {
        return Err(
            "Quoted PostgreSQL type names are not supported; use unquoted name or schema.name"
                .to_string(),
        );
    }

    let parts: Vec<&str> = trimmed.split('.').map(str::trim).collect();
    if parts.len() > 2
        || parts
            .iter()
            .any(|part| !is_simple_postgres_identifier(part))
    {
        return Err(
            "Type name must be an unquoted PostgreSQL identifier or schema-qualified pair"
                .to_string(),
        );
    }

    Ok(())
}

fn validate_postgres_type_expression(expression: &str, field_name: &str) -> Result<(), String> {
    let trimmed = expression.trim();

    if trimmed.is_empty() {
        return Err(format!("{} must be a non-empty string", field_name));
    }

    if trimmed.contains('"') {
        return Err(format!(
            "{} does not support quoted PostgreSQL identifiers",
            field_name
        ));
    }

    if trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains(';')
        || trimmed.contains("--")
        || trimmed.contains("/*")
        || trimmed.contains("*/")
    {
        return Err(format!(
            "{} contains unsupported PostgreSQL type syntax",
            field_name
        ));
    }

    let chars: Vec<char> = trimmed.chars().collect();
    let mut paren_depth = 0usize;
    let mut saw_identifier = false;
    let mut index = 0usize;

    while index < chars.len() {
        #[expect(
            clippy::indexing_slicing,
            reason = "the loop condition `index < chars.len()` bounds this index; index only \
                advances by fixed steps below"
        )]
        let ch = chars[index];
        match ch {
            'A'..='Z' | 'a'..='z' | '_' => saw_identifier = true,
            '0'..='9' | ' ' | '\t' | '\n' | '\r' | '.' | ',' => {}
            '(' => paren_depth += 1,
            ')' => {
                if paren_depth == 0 {
                    return Err(format!("{} has unbalanced parentheses", field_name));
                }
                paren_depth -= 1;
            }
            '[' => {
                if chars.get(index + 1) != Some(&']') {
                    return Err(format!("{} contains unsupported array syntax", field_name));
                }
                index += 1;
            }
            _ => {
                return Err(format!(
                    "{} contains unsupported character '{}'",
                    field_name, ch
                ));
            }
        }

        index += 1;
    }

    if paren_depth != 0 {
        return Err(format!("{} has unbalanced parentheses", field_name));
    }

    if !saw_identifier {
        return Err(format!(
            "{} must include a PostgreSQL type name",
            field_name
        ));
    }

    Ok(())
}

fn is_postgres_duplicate_type_error(error: &str) -> bool {
    let normalized = error.to_ascii_lowercase();

    normalized.contains(POSTGRES_DUPLICATE_OBJECT_SQLSTATE)
        || normalized.contains("duplicate_object")
        || normalized.contains("already exists")
}

fn normalize_table_ref(name: &str) -> TableRef {
    let trimmed = name.trim();

    if let Some((schema, type_name)) = trimmed.split_once('.') {
        TableRef::with_schema(schema.trim(), type_name.trim())
    } else {
        TableRef::new(trimmed)
    }
}

fn normalize_type_expression(expression: &str) -> String {
    expression.trim().to_string()
}

fn normalize_identifier(identifier: &str) -> String {
    identifier.trim().to_string()
}

fn validate_unique_trimmed_values(values: &[String], field_name: &str) -> Result<(), String> {
    let mut seen = HashSet::new();

    for value in values {
        let normalized = value.trim();
        if !seen.insert(normalized.to_string()) {
            return Err(format!("{} must be unique", field_name));
        }
    }

    Ok(())
}

/// Map a single ALTER TABLE operation onto the transport-neutral
/// `SchemaAlterKind` ladder shared with `dbflux_core`'s schema diff. Unknown
/// actions have no `SchemaAlterKind` equivalent and fall back to `Admin`
/// directly, matching the pre-existing default classification.
fn schema_alter_kind_for_op(op: &AlterOperation) -> Option<dbflux_policy::SchemaAlterKind> {
    use dbflux_policy::SchemaAlterKind;

    let action_upper = op.action.to_uppercase();
    match action_upper.as_str() {
        "ADD_COLUMN" | "ADD COLUMN" => Some(SchemaAlterKind::AddColumn {
            safe: is_add_column_safe(op),
        }),
        "DROP_COLUMN" | "DROP COLUMN" => Some(SchemaAlterKind::DropColumn),
        "RENAME_COLUMN" | "RENAME COLUMN" => Some(SchemaAlterKind::RenameColumn),
        "ALTER_COLUMN" | "ALTER COLUMN" => Some(SchemaAlterKind::AlterColumn),
        "ADD_CONSTRAINT" | "ADD CONSTRAINT" => Some(SchemaAlterKind::AddConstraint),
        "DROP_CONSTRAINT" | "DROP CONSTRAINT" => Some(SchemaAlterKind::DropConstraint),
        _ => None,
    }
}

/// Classify ALTER TABLE operations based on their risk level.
///
/// Returns the highest (most restrictive) classification among all operations.
pub fn classify_alter_operations(
    operations: &[AlterOperation],
) -> dbflux_policy::ExecutionClassification {
    use dbflux_policy::{ExecutionClassification, classify_schema_alter};

    let classifications: Vec<ExecutionClassification> = operations
        .iter()
        .map(|op| match schema_alter_kind_for_op(op) {
            Some(kind) => classify_schema_alter(kind),
            None => ExecutionClassification::Admin,
        })
        .collect();

    // Return the highest classification, defaulting to AdminSafe if empty
    classifications
        .into_iter()
        .fold(ExecutionClassification::AdminSafe, |acc, c| acc.max(c))
}

/// Check if ADD_COLUMN operation is safe (nullable or has default).
fn is_add_column_safe(op: &AlterOperation) -> bool {
    if let Some(ref def) = op.definition {
        let nullable = def
            .get("nullable")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        // A `default` key holding JSON `null` means "no default", matching
        // the diff-side classifier (`SchemaChange::ColumnAdded`'s
        // `default_value: Option<String>`), so it must not count as "has
        // default" the way a real value would.
        let has_default = def.get("default").is_some_and(|v| !v.is_null());
        nullable || has_default
    } else {
        true // No definition means using driver defaults (usually nullable)
    }
}

fn normalize_foreign_key_constraint_type(definition: &serde_json::Value) -> Option<String> {
    definition
        .get("type")
        .and_then(|value| value.as_str())
        .map(|value| value.to_uppercase().replace(' ', "_"))
}

fn json_array_to_strings(
    definition: &serde_json::Value,
    field: &str,
    error_message: &'static str,
) -> Result<Vec<String>, String> {
    let values = definition
        .get(field)
        .and_then(|value| value.as_array())
        .ok_or_else(|| error_message.to_string())?;

    Ok(values
        .iter()
        .filter_map(|value| value.as_str())
        .map(ToOwned::to_owned)
        .collect())
}

fn generate_add_foreign_key_sql(
    code_generator: &dyn dbflux_core::CodeGenerator,
    table: &TableRef,
    constraint_name: &str,
    definition: &serde_json::Value,
) -> Result<Option<String>, String> {
    if normalize_foreign_key_constraint_type(definition).as_deref() != Some("FOREIGN_KEY") {
        return Ok(None);
    }

    let columns = json_array_to_strings(
        definition,
        "columns",
        "FOREIGN KEY constraint requires columns array",
    )?;

    let ref_table_raw = definition
        .get("ref_table")
        .and_then(|value| value.as_str())
        .ok_or_else(|| "FOREIGN KEY constraint requires ref_table".to_string())?;

    let ref_table = TableRef::from_qualified(ref_table_raw);
    let ref_columns = json_array_to_strings(
        definition,
        "ref_columns",
        "FOREIGN KEY constraint requires ref_columns array",
    )?;

    let request = AddForeignKeyRequest {
        constraint_name,
        table_name: &table.name,
        schema_name: table.schema.as_deref(),
        columns: &columns,
        ref_table: &ref_table.name,
        ref_schema: definition
            .get("ref_schema")
            .and_then(|value| value.as_str())
            .or(ref_table.schema.as_deref()),
        ref_columns: &ref_columns,
        on_delete: definition.get("on_delete").and_then(|value| value.as_str()),
        on_update: definition.get("on_update").and_then(|value| value.as_str()),
    };

    Ok(code_generator.generate_add_foreign_key(&request))
}

fn generate_drop_foreign_key_sql(
    code_generator: &dyn dbflux_core::CodeGenerator,
    table: &TableRef,
    constraint_name: &str,
    definition: Option<&serde_json::Value>,
) -> Option<String> {
    let definition = definition?;

    if normalize_foreign_key_constraint_type(definition).as_deref() != Some("FOREIGN_KEY") {
        return None;
    }

    let request = DropForeignKeyRequest {
        constraint_name,
        table_name: &table.name,
        schema_name: table.schema.as_deref(),
    };

    code_generator.generate_drop_foreign_key(&request)
}

pub fn validate_drop_table_params(params: &DropTableParams) -> Result<(), ErrorData> {
    if params.confirm != params.table {
        return Err(ErrorData::invalid_params(
            DROP_TABLE_CONFIRMATION_ERROR,
            None,
        ));
    }
    Ok(())
}

pub fn validate_drop_database_params(params: &DropDatabaseParams) -> Result<(), ErrorData> {
    if params.confirm != params.database {
        return Err(ErrorData::invalid_params(
            DROP_DATABASE_CONFIRMATION_ERROR,
            None,
        ));
    }
    Ok(())
}

pub fn validate_create_type_params(params: &CreateTypeParams) -> Result<(), String> {
    if params.name.trim().is_empty() {
        return Err("Type name is required".to_string());
    }

    validate_postgres_type_name(&params.name)?;

    let kind = CreateTypeKind::parse(&params.r#type)?;

    match kind {
        CreateTypeKind::Enum => {
            let values = params
                .values
                .as_ref()
                .ok_or_else(|| "Enum type requires values".to_string())?;

            if values.is_empty() {
                return Err("Enum type requires at least one value".to_string());
            }

            if values.iter().any(|value| value.trim().is_empty()) {
                return Err("Enum values must be non-empty strings".to_string());
            }

            validate_unique_trimmed_values(values, "Enum values")?;

            if params.attributes.is_some() {
                return Err("Enum type does not accept attributes".to_string());
            }

            if params.base_type.is_some() {
                return Err("Enum type does not accept base_type".to_string());
            }
        }
        CreateTypeKind::Composite => {
            let attributes = params
                .attributes
                .as_ref()
                .ok_or_else(|| "Composite type requires attributes".to_string())?;

            if attributes.is_empty() {
                return Err("Composite type requires at least one attribute".to_string());
            }

            if attributes.iter().any(|attribute| {
                attribute.name.trim().is_empty() || attribute.r#type.trim().is_empty()
            }) {
                return Err("Composite attributes require non-empty name and type".to_string());
            }

            let attribute_names = attributes
                .iter()
                .map(|attribute| attribute.name.clone())
                .collect::<Vec<_>>();
            validate_unique_trimmed_values(&attribute_names, "Composite attribute names")?;

            for attribute in attributes {
                validate_postgres_type_expression(
                    &attribute.r#type,
                    &format!("Composite attribute '{}' type", attribute.name),
                )?;
            }

            if params.values.is_some() {
                return Err("Composite type does not accept enum values".to_string());
            }

            if params.base_type.is_some() {
                return Err("Composite type does not accept base_type".to_string());
            }
        }
        CreateTypeKind::Domain => {
            let base_type = params
                .base_type
                .as_deref()
                .ok_or_else(|| "Domain type requires base_type".to_string())?;

            if base_type.trim().is_empty() {
                return Err("Domain base_type must be a non-empty string".to_string());
            }

            validate_postgres_type_expression(base_type, "Domain base_type")?;

            if params.values.is_some() {
                return Err("Domain type does not accept enum values".to_string());
            }

            if params.attributes.is_some() {
                return Err("Domain type does not accept attributes".to_string());
            }
        }
    }

    Ok(())
}

fn build_create_type_definition(
    type_type: &str,
    values: Option<&[String]>,
    attributes: Option<&[crate::tools::TypeAttribute]>,
    base_type: Option<&str>,
) -> Result<TypeDefinition, String> {
    match CreateTypeKind::parse(type_type)? {
        CreateTypeKind::Enum => Ok(TypeDefinition::Enum {
            values: values
                .unwrap_or_default()
                .iter()
                .map(|value| normalize_identifier(value))
                .collect(),
        }),
        CreateTypeKind::Composite => Ok(TypeDefinition::Composite {
            attributes: attributes
                .unwrap_or_default()
                .iter()
                .map(|attribute| TypeAttributeDefinition {
                    name: normalize_identifier(&attribute.name),
                    type_name: normalize_type_expression(&attribute.r#type),
                })
                .collect(),
        }),
        CreateTypeKind::Domain => Ok(TypeDefinition::Domain {
            base_type: normalize_type_expression(base_type.unwrap_or_default()),
        }),
    }
}

fn build_postgres_custom_type_kind_sql(type_ref: &TableRef) -> String {
    let type_name = type_ref.name.replace('\'', "''");

    let schema_filter = match type_ref.schema.as_deref() {
        Some(schema) => format!("n.nspname = '{}'", schema.replace('\'', "''")),
        None => "n.nspname = current_schema()".to_string(),
    };

    format!(
        "SELECT CASE\n    WHEN t.typtype = 'e' THEN 'enum'\n    WHEN t.typtype = 'd' THEN 'domain'\n    WHEN t.typtype = 'c' AND c.relkind = 'c' THEN 'composite'\n    ELSE NULL\nEND AS type_kind\nFROM pg_catalog.pg_type t\nJOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace\nLEFT JOIN pg_catalog.pg_class c ON c.oid = t.typrelid\nWHERE t.typname = '{}'\n  AND {}\n  AND (\n        t.typtype IN ('e', 'd')\n     OR (t.typtype = 'c' AND c.relkind = 'c')\n  )\nLIMIT 1",
        type_name, schema_filter
    )
}

fn parse_custom_type_kind_result(
    result: &dbflux_core::QueryResult,
) -> Result<Option<CreateTypeKind>, String> {
    let Some(value) = result.rows.first().and_then(|row| row.first()) else {
        return Ok(None);
    };

    match value {
        Value::Text(type_kind) => CreateTypeKind::parse(type_kind).map(Some),
        Value::Null => Ok(None),
        other => Err(format!(
            "CREATE TYPE existence check returned unsupported value: {}",
            other
        )),
    }
}

async fn lookup_postgres_custom_type_kind(
    connection: std::sync::Arc<dyn Connection>,
    type_ref: &TableRef,
) -> Result<Option<CreateTypeKind>, String> {
    let sql = build_postgres_custom_type_kind_sql(type_ref);
    let request = QueryRequest::new(sql);

    DbFluxServer::execute_connection_blocking(
        connection,
        crate::execution::DriverWork::Cancellable,
        move |connection| {
            connection
                .execute(&request)
                .map_err(|e| format!("Create type existence check error: {}", e))
        },
    )
    .await
    .and_then(|result| {
        #[cfg(feature = "telemetry")]
        observe_query_result(&result);
        parse_custom_type_kind_result(&result)
    })
}

fn validate_column_types(
    columns: &[ColumnDef],
    dialect: &dyn dbflux_core::SqlDialect,
) -> Result<(), String> {
    for col in columns {
        dbflux_core::validate_dialect_column_type(&col.r#type, "column type", dialect)
            .map_err(|rejection| rejection.reason)?;
    }

    Ok(())
}

fn non_empty(s: String) -> Option<String> {
    if s.is_empty() { None } else { Some(s) }
}

fn planner_eligible_alter_operations(operations: &[AlterOperation]) -> bool {
    !operations.is_empty()
        && operations.iter().all(|operation| {
            matches!(
                operation.action.to_uppercase().as_str(),
                "ALTER_COLUMN" | "ALTER COLUMN" | "DROP_COLUMN" | "DROP COLUMN"
            )
        })
}

/// Resolves ALTER TABLE operations into the plan the driver executes.
///
/// Everything here reads metadata or builds a plan, so a cancel that lands
/// during it can still stop the call before anything is written.
fn prepare_alter(
    connection: &dyn Connection,
    table: TableRef,
    operations: &[AlterOperation],
) -> Result<Box<dyn dbflux_core::PreparedTableAlter>, String> {
    let table_details = connection
        .table_details("", table.schema.as_deref(), &table.name)
        .map_err(|error| format!("ALTER TABLE metadata lookup failed: {error}"))?;
    let columns = table_details
        .columns
        .ok_or_else(|| "ALTER TABLE metadata lookup returned no column details".to_string())?;
    let request = selected_table_alter_request(table, operations, &columns, connection.dialect())?;
    let planner = connection
        .table_alter_planner()
        .ok_or_else(|| "ALTER TABLE planner is no longer available".to_string())?;
    planner
        .prepare(&request)
        .map_err(|error| format!("ALTER TABLE preparation failed: {error}"))
}

fn column_snapshot(column: &dbflux_core::ColumnInfo) -> ColumnSnapshot {
    ColumnSnapshot {
        name: column.name.clone(),
        type_name: column.type_name.clone(),
        nullable: column.nullable,
        is_primary_key: column.is_primary_key,
        default_value: column.default_value.clone(),
    }
}

fn selected_table_alter_request(
    table: TableRef,
    operations: &[AlterOperation],
    columns: &[dbflux_core::ColumnInfo],
    dialect: &dyn dbflux_core::SqlDialect,
) -> Result<dbflux_core::TableAlterRequest, String> {
    let mut selected = Vec::with_capacity(operations.len());

    for (operation_index, operation) in operations.iter().enumerate() {
        let column_name = operation
            .column
            .as_deref()
            .ok_or_else(|| format!("operation {operation_index} requires a column name"))?;
        let before = columns
            .iter()
            .find(|column| column.name == column_name)
            .map(column_snapshot)
            .ok_or_else(|| format!("column {column_name} does not exist"))?;

        match operation.action.to_uppercase().as_str() {
            "DROP_COLUMN" | "DROP COLUMN" => {
                selected.push(SchemaChange::ColumnRemoved(before));
            }
            "ALTER_COLUMN" | "ALTER COLUMN" => {
                let definition = operation.definition.as_ref().ok_or_else(|| {
                    format!("ALTER_COLUMN at operation {operation_index} requires definition")
                })?;
                if !definition.is_object() {
                    return Err(format!(
                        "ALTER_COLUMN at operation {operation_index} requires an object definition"
                    ));
                }

                let mut changed = false;
                if let Some(value) = definition.get("type") {
                    let type_name = value.as_str().ok_or_else(|| {
                        format!("ALTER_COLUMN type at operation {operation_index} must be a string")
                    })?;
                    dbflux_core::validate_dialect_column_type(type_name, "column type", dialect)
                        .map_err(|rejection| rejection.reason)?;
                    let after = ColumnSnapshot {
                        type_name: type_name.to_string(),
                        ..before.clone()
                    };
                    selected.push(SchemaChange::ColumnTypeChanged {
                        before: before.clone(),
                        after,
                    });
                    changed = true;
                }
                if let Some(value) = definition.get("nullable") {
                    let nullable = value.as_bool().ok_or_else(|| {
                        format!(
                            "ALTER_COLUMN nullable at operation {operation_index} must be a boolean"
                        )
                    })?;
                    selected.push(SchemaChange::NullabilityChanged {
                        column: before.name.clone(),
                        before: before.nullable,
                        after: nullable,
                    });
                    changed = true;
                }
                if let Some(value) = definition.get("default") {
                    selected.push(SchemaChange::DefaultChanged {
                        column: before.name.clone(),
                        before: before.default_value.clone(),
                        after: if value.is_null() {
                            None
                        } else {
                            Some(json_to_sql_literal(value, dialect))
                        },
                    });
                    changed = true;
                }
                if !changed {
                    return Err(format!(
                        "ALTER_COLUMN at operation {operation_index} requires type, nullable, or default"
                    ));
                }
            }
            _ => unreachable!("planner eligibility checked before normalization"),
        }
    }

    dbflux_core::normalize_selected_table_alter(table, &selected).map_err(|error| error.reason)
}

fn planner_alter_response(
    table: &str,
    operations: &[AlterOperation],
    preview: dbflux_core::TableAlterPreview,
    outcome: dbflux_core::TableAlterOutcome,
) -> serde_json::Value {
    let route = match preview.route {
        dbflux_core::TableAlterRoute::Native => "native",
        dbflux_core::TableAlterRoute::Rebuild => "rebuild",
    };
    let operations = operations
        .iter()
        .map(|operation| serde_json::json!({"action": operation.action, "success": true}))
        .collect::<Vec<_>>();

    serde_json::json!({
        "altered": true,
        "table": table,
        "atomic": outcome.table_atomic,
        "driver_managed": preview.driver_managed,
        "statement_count": outcome.statement_count,
        "operations": operations,
        "illustrative_preview": {
            "route": route,
            "statements": preview.statements,
            "warnings": preview.warnings,
            "table_atomic": preview.table_atomic,
        },
    })
}

/// Build the SQL statement(s) for a single ALTER TABLE operation.
///
/// Returns `Ok(Vec<String>)` where each element is one statement to execute.
/// ALTER_COLUMN may return multiple statements (TYPE, NOT NULL, SET/DROP DEFAULT).
/// All other operations return a single-element Vec.
/// Returns `Err(String)` for unsupported actions or missing required fields.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn build_alter_op_sql(
    op: &AlterOperation,
    table_quoted: &str,
    dialect: &dyn dbflux_core::SqlDialect,
    code_generator: &dyn dbflux_core::CodeGenerator,
    table_ref: &TableRef,
) -> Result<Vec<String>, String> {
    let action_upper = op.action.to_uppercase();
    match action_upper.as_str() {
        "ADD_COLUMN" | "ADD COLUMN" => {
            let def = op
                .definition
                .as_ref()
                .ok_or_else(|| "ADD_COLUMN requires definition".to_string())?;
            let col_name = op.column.as_deref().unwrap_or("");
            let col_type = def.get("type").and_then(|v| v.as_str()).unwrap_or("TEXT");
            dbflux_core::validate_dialect_column_type(col_type, "column type", dialect)
                .map_err(|rejection| rejection.reason)?;

            let request = dbflux_core::AddColumnRequest {
                table_name: &table_ref.name,
                schema_name: table_ref.schema.as_deref(),
                column_name: col_name,
                type_name: col_type,
                nullable: true,
                default: None,
            };

            code_generator
                .generate_add_column(&request)
                .map_err(|rejection| rejection.reason)
        }

        "DROP_COLUMN" | "DROP COLUMN" => {
            let col_name = op.column.as_deref().unwrap_or("");

            let request = dbflux_core::DropColumnRequest {
                table_name: &table_ref.name,
                schema_name: table_ref.schema.as_deref(),
                column_name: col_name,
            };

            code_generator
                .generate_drop_column(&request)
                .map_err(|rejection| rejection.reason)
        }

        "RENAME_COLUMN" | "RENAME COLUMN" => {
            let def = op
                .definition
                .as_ref()
                .ok_or_else(|| "RENAME_COLUMN requires definition".to_string())?;
            let old_name = def.get("old_name").and_then(|v| v.as_str()).unwrap_or("");
            let new_name = def.get("new_name").and_then(|v| v.as_str()).unwrap_or("");
            Ok(vec![format!(
                "ALTER TABLE {} RENAME COLUMN {} TO {}",
                table_quoted,
                dialect.quote_identifier(old_name),
                dialect.quote_identifier(new_name)
            )])
        }

        "ALTER_COLUMN" | "ALTER COLUMN" => {
            let def = op
                .definition
                .as_ref()
                .ok_or_else(|| "ALTER_COLUMN requires definition".to_string())?;
            let col_name = op.column.as_deref().unwrap_or("");

            let new_type = def.get("type").and_then(|v| v.as_str());
            if let Some(new_type) = new_type {
                dbflux_core::validate_dialect_column_type(new_type, "column type", dialect)
                    .map_err(|rejection| rejection.reason)?;
            }
            let nullable = def.get("nullable").and_then(|v| v.as_bool());

            // Three-state per JSON: key absent (`None`) means no change; a
            // `null` value means drop the default; any other value means
            // set it, pre-formatted through the same literal conversion the
            // old inline builder used.
            let default_literal: Option<Option<String>> = def.get("default").map(|value| {
                if value.is_null() {
                    None
                } else {
                    Some(json_to_sql_literal(value, dialect))
                }
            });
            let default = match &default_literal {
                None => None,
                Some(None) => Some(dbflux_core::DefaultSpec::Drop),
                Some(Some(literal)) => Some(dbflux_core::DefaultSpec::Set(literal.as_str())),
            };

            let request = dbflux_core::AlterColumnRequest {
                table_name: &table_ref.name,
                schema_name: table_ref.schema.as_deref(),
                column_name: col_name,
                new_type,
                nullable,
                default,
            };

            code_generator
                .generate_alter_column(&request)
                .map_err(|rejection| rejection.reason)
        }

        "ADD_CONSTRAINT" | "ADD CONSTRAINT" => {
            let def = op
                .definition
                .as_ref()
                .ok_or_else(|| "ADD_CONSTRAINT requires definition".to_string())?;
            let constraint_name = def.get("name").and_then(|v| v.as_str()).unwrap_or("");
            let constraint_type = def.get("type").and_then(|v| v.as_str()).unwrap_or("");

            let constraint_clause = match constraint_type.to_uppercase().as_str() {
                "CHECK" => {
                    let condition = def.get("condition").and_then(|v| v.as_str()).unwrap_or("");
                    dbflux_core::validate_check_condition(
                        condition,
                        "check condition",
                        dialect.bracket_quoted_identifiers(),
                    )
                    .map_err(|rejection| rejection.reason)?;
                    format!("CHECK ({})", condition)
                }
                "UNIQUE" => {
                    let columns = def
                        .get("columns")
                        .and_then(|v| v.as_array())
                        .ok_or_else(|| "UNIQUE constraint requires columns array".to_string())?;
                    let col_names: Vec<String> = columns
                        .iter()
                        .filter_map(|v| v.as_str())
                        .map(|c| dialect.quote_identifier(c))
                        .collect();
                    format!("UNIQUE ({})", col_names.join(", "))
                }
                "FOREIGN_KEY" | "FOREIGN KEY" => {
                    if let Some(sql) = generate_add_foreign_key_sql(
                        code_generator,
                        table_ref,
                        constraint_name,
                        def,
                    )? {
                        sql
                    } else {
                        let columns =
                            def.get("columns")
                                .and_then(|v| v.as_array())
                                .ok_or_else(|| {
                                    "FOREIGN KEY constraint requires columns array".to_string()
                                })?;
                        let ref_table =
                            def.get("ref_table")
                                .and_then(|v| v.as_str())
                                .ok_or_else(|| {
                                    "FOREIGN KEY constraint requires ref_table".to_string()
                                })?;
                        let ref_columns = def
                            .get("ref_columns")
                            .and_then(|v| v.as_array())
                            .ok_or_else(|| {
                                "FOREIGN KEY constraint requires ref_columns array".to_string()
                            })?;

                        let col_names: Vec<String> = columns
                            .iter()
                            .filter_map(|v| v.as_str())
                            .map(|c| dialect.quote_identifier(c))
                            .collect();
                        let ref_col_names: Vec<String> = ref_columns
                            .iter()
                            .filter_map(|v| v.as_str())
                            .map(|c| dialect.quote_identifier(c))
                            .collect();

                        format!(
                            "FOREIGN KEY ({}) REFERENCES {} ({})",
                            col_names.join(", "),
                            dialect.quote_identifier(ref_table),
                            ref_col_names.join(", ")
                        )
                    }
                }
                _ => {
                    return Err(format!("Unsupported constraint type: {}", constraint_type));
                }
            };

            Ok(vec![format!(
                "ALTER TABLE {} ADD CONSTRAINT {} {}",
                table_quoted,
                dialect.quote_identifier(constraint_name),
                constraint_clause
            )])
        }

        "DROP_CONSTRAINT" | "DROP CONSTRAINT" => {
            let def = op
                .definition
                .as_ref()
                .ok_or_else(|| "DROP_CONSTRAINT requires definition".to_string())?;
            let constraint_name = def.get("name").and_then(|v| v.as_str()).unwrap_or("");

            let sql = if let Some(fk_sql) =
                generate_drop_foreign_key_sql(code_generator, table_ref, constraint_name, Some(def))
            {
                fk_sql
            } else {
                format!(
                    "ALTER TABLE {} DROP CONSTRAINT {}",
                    table_quoted,
                    dialect.quote_identifier(constraint_name)
                )
            };

            Ok(vec![sql])
        }

        _ => Err(format!("Unsupported alter operation: {}", op.action)),
    }
}

#[tool_router(router = ddl_router, vis = "pub")]
impl DbFluxServer {
    #[tool(description = "Create a new table with columns and constraints")]
    async fn create_table(
        &self,
        Parameters(params): Parameters<CreateTableParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();
        let columns = params.columns.clone();
        let primary_key = params.primary_key.clone();
        let if_not_exists = params.if_not_exists.unwrap_or(true);

        self.governance
            .authorize_and_execute_audited(
                "create_table",
                Some(&params.connection_id),
                ExecutionClassification::Admin,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) = Self::create_table_impl(
                        state,
                        &connection_id,
                        &table,
                        &columns,
                        primary_key.as_deref(),
                        if_not_exists,
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails {
                            query: non_empty(sql),
                        },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Alter a table structure (add/drop/rename columns, constraints)")]
    async fn alter_table(
        &self,
        Parameters(params): Parameters<AlterTableParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();
        let operations = params.operations.clone();

        // Classify based on operations
        let classification = classify_alter_operations(&params.operations);

        self.governance
            .authorize_and_execute_audited(
                "alter_table",
                Some(&params.connection_id),
                classification,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) =
                        Self::alter_table_impl(state, &connection_id, &table, &operations)
                            .await
                            .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails {
                            query: non_empty(sql),
                        },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Create an index on one or more columns")]
    async fn create_index(
        &self,
        Parameters(params): Parameters<CreateIndexParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();
        let columns = params.columns.clone();
        let index_name = params.index_name.clone();
        let unique = params.unique.unwrap_or(false);
        let if_not_exists = params.if_not_exists.unwrap_or(true);

        self.governance
            .authorize_and_execute_audited(
                "create_index",
                Some(&params.connection_id),
                ExecutionClassification::Admin,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) = Self::create_index_impl(
                        state,
                        &connection_id,
                        &table,
                        &columns,
                        index_name.as_deref(),
                        unique,
                        if_not_exists,
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails {
                            query: non_empty(sql),
                        },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Drop an index")]
    async fn drop_index(
        &self,
        Parameters(params): Parameters<DropIndexParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();
        let index_name = params.index_name.clone();
        let if_exists = params.if_exists.unwrap_or(true);

        self.governance
            .authorize_and_execute_audited(
                "drop_index",
                Some(&params.connection_id),
                ExecutionClassification::AdminDestructive,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) = Self::drop_index_impl(
                        state,
                        &connection_id,
                        table.as_deref(),
                        &index_name,
                        if_exists,
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails {
                            query: non_empty(sql),
                        },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Create a custom type (enum, composite, domain) - PostgreSQL only")]
    async fn create_type(
        &self,
        Parameters(params): Parameters<CreateTypeParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        validate_create_type_params(&params).map_err(|e| ErrorData::invalid_params(e, None))?;

        let state = self.state.clone();
        let request = CreateTypeRequestParams {
            connection_id: params.connection_id.clone(),
            name: params.name.clone(),
            type_type: params.r#type.clone(),
            values: params.values.clone(),
            attributes: params.attributes.clone(),
            base_type: params.base_type.clone(),
            if_not_exists: params.if_not_exists.unwrap_or(true),
        };

        self.governance
            .authorize_and_execute_audited(
                "create_type",
                Some(&params.connection_id),
                ExecutionClassification::Admin,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) = Self::create_type_impl(state, &request)
                        .await
                        .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails {
                            query: non_empty(sql),
                        },
                    ))
                },
            )
            .await
    }

    // === DDL Operations Implementation ===

    async fn create_table_impl(
        state: ServerState,
        connection_id: &str,
        table: &str,
        columns: &[crate::tools::ColumnDef],
        primary_key: Option<&[String]>,
        if_not_exists: bool,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;
        let table_ref = TableRef::from_qualified(table);
        let dialect = connection.dialect();
        let table_quoted = table_ref.quoted_with(dialect);

        let if_not_exists_clause = if if_not_exists { "IF NOT EXISTS " } else { "" };

        // Column types are interpolated verbatim (they cannot be blanket-quoted:
        // `VARCHAR(255)` etc. are legitimate), so gate them through the shared
        // validator to keep a crafted type like `TEXT; DROP TABLE x; --` from
        // smuggling a second statement into the generated DDL.
        validate_column_types(columns, dialect)?;

        // Build column definitions
        let column_defs: Vec<String> = columns
            .iter()
            .map(|col| {
                let mut def = dialect.quote_identifier(&col.name);
                if !col.r#type.is_empty() {
                    def.push(' ');
                    def.push_str(&col.r#type);
                }

                if col.nullable == Some(false) {
                    def.push_str(" NOT NULL");
                }

                if col.primary_key == Some(true) {
                    def.push_str(" PRIMARY KEY");
                }

                if col.auto_increment == Some(true) {
                    def.push_str(" AUTOINCREMENT");
                }

                if let Some(ref default) = col.default {
                    def.push_str(&format!(
                        " DEFAULT {}",
                        json_to_sql_literal(default, dialect)
                    ));
                }

                if let Some(ref fk) = col.references {
                    let fk_table = dialect.quote_identifier(&fk.table);
                    let fk_col = dialect.quote_identifier(&fk.column);
                    def.push_str(&format!(" REFERENCES {} ({})", fk_table, fk_col));
                }

                def
            })
            .collect();

        let pk_clause = if let Some(pk_cols) = primary_key {
            let pk_quoted: Vec<String> = pk_cols
                .iter()
                .map(|c| dialect.quote_identifier(c))
                .collect();
            format!(", PRIMARY KEY ({})", pk_quoted.join(", "))
        } else {
            "".to_string()
        };

        let sql = format!(
            "CREATE TABLE {}{} ({}{})",
            if_not_exists_clause,
            table_quoted,
            column_defs.join(", "),
            pk_clause
        );

        let sql_for_audit = sql.clone();
        let request = QueryRequest::new(&sql);
        Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&request)
                    .map_err(|e| format!("Create table error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await?;

        Ok((
            serde_json::json!({
                "created": true,
                "table": table,
            }),
            sql_for_audit,
        ))
    }

    /// Execute all ALTER TABLE statements inside a single BEGIN/COMMIT transaction.
    ///
    /// Builds all SQL first (fast-fail on bad inputs before BEGIN), then wraps
    /// execution in BEGIN/COMMIT. On any failure, attempts a best-effort ROLLBACK;
    /// if ROLLBACK also fails it is logged and the original error is still returned.
    ///
    /// Returns the JSON response and the flat list of SQL statements executed,
    /// which the caller joins for the audit trail.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    async fn run_alter_transactional(
        connection: std::sync::Arc<dyn dbflux_core::Connection>,
        ops: &[AlterOperation],
        table: &str,
    ) -> Result<(serde_json::Value, Vec<String>), String> {
        if ops.is_empty() {
            return Ok((
                serde_json::json!({
                    "altered": true,
                    "table": table,
                    "atomic": true,
                    "operations": []
                }),
                Vec::new(),
            ));
        }

        let table_ref = TableRef::from_qualified(table);
        let table_quoted = table_ref.quoted_with(connection.dialect());

        let mut all_stmts: Vec<Vec<String>> = Vec::with_capacity(ops.len());
        for (i, op) in ops.iter().enumerate() {
            let stmts = build_alter_op_sql(
                op,
                &table_quoted,
                connection.dialect(),
                connection.code_generator(),
                &table_ref,
            )
            .map_err(|e| {
                format!(
                    "ALTER TABLE failed to build SQL for operation {} ({}): {}",
                    i, op.action, e
                )
            })?;
            all_stmts.push(stmts);
        }

        let transactional_statements: Vec<(usize, String)> = all_stmts
            .iter()
            .enumerate()
            .flat_map(|(operation_index, statements)| {
                statements
                    .iter()
                    .cloned()
                    .map(move |statement| (operation_index, statement))
            })
            .collect();
        let operation_names: Vec<String> = ops
            .iter()
            .map(|operation| operation.action.clone())
            .collect();

        // Keep BEGIN, every ALTER, and COMMIT inside one blocking closure. The helper acquires
        // exactly one ExecutionSessionScope, so a factory-backed connection retains one child
        // across the entire transaction while legacy connections keep their existing ordering.
        Self::execute_connection_blocking(connection, crate::execution::DriverWork::PointOfNoReturn, move |connection| {
            connection
                .execute(&QueryRequest::new("BEGIN"))
                .inspect(|result| {
                    #[cfg(feature = "telemetry")]
                    observe_query_result(result);
                    #[cfg(not(feature = "telemetry"))]
                    let _result = result;
                })
                .map_err(|error| format!("BEGIN failed: {error}"))?;

            for (operation_index, statement) in transactional_statements {
                let outcome = connection.execute(&QueryRequest::new(statement));
                #[cfg(feature = "telemetry")]
                if let Ok(result) = &outcome {
                    observe_query_result(result);
                }
                if let Err(execution_error) = outcome {
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "operation_index comes from enumerating all_stmts, which has \
                            one entry per element of ops; operation_names has exactly one \
                            entry per element of ops, so operation_index is in bounds"
                    )]
                    let message = format!(
                        "ALTER TABLE aborted at operation {} ({}): {}",
                        operation_index, operation_names[operation_index], execution_error
                    );
                    return match connection.execute(&QueryRequest::new("ROLLBACK")) {
                        Ok(_) => Err(format!("{message}; rolled back")),
                        Err(rollback_error) => Err(format!(
                            "{message}; rollback cleanup also failed: {rollback_error}"
                        )),
                    };
                }
            }

            if let Err(commit_error) = connection.execute(&QueryRequest::new("COMMIT"))
                .inspect(|result| {
                    #[cfg(feature = "telemetry")]
                    observe_query_result(result);
                    #[cfg(not(feature = "telemetry"))]
                    let _result = result;
                })
            {
                return match connection.execute(&QueryRequest::new("ROLLBACK")) {
                    Ok(_) => Err(format!("COMMIT failed: {commit_error}; rollback attempted")),
                    Err(rollback_error) => Err(format!(
                        "COMMIT failed: {commit_error}; rollback cleanup also failed: {rollback_error}"
                    )),
                };
            }

            Ok(())
        })
        .await?;

        let operations: Vec<serde_json::Value> = ops
            .iter()
            .map(|op| serde_json::json!({"action": op.action, "success": true}))
            .collect();

        let flat_sql: Vec<String> = all_stmts.into_iter().flatten().collect();

        Ok((
            serde_json::json!({
                "altered": true,
                "table": table,
                "atomic": true,
                "operations": operations,
            }),
            flat_sql,
        ))
    }

    /// Execute ALTER TABLE operations one-by-one without a transaction.
    ///
    /// Stops on the first failure. Because there is no transaction, operations
    /// applied before the failure are already committed to the database.
    /// `non_atomic_alter: true` is always present in the response so callers
    /// can detect the absence of atomicity even on full success.
    ///
    /// Returns the JSON response and the flat list of SQL statements that were
    /// attempted (up to and including the failing op), for the audit trail.
    async fn run_alter_non_atomic(
        connection: std::sync::Arc<dyn dbflux_core::Connection>,
        ops: &[AlterOperation],
        table: &str,
    ) -> Result<(serde_json::Value, Vec<String>), String> {
        if ops.is_empty() {
            return Ok((
                serde_json::json!({
                    "altered": true,
                    "table": table,
                    "non_atomic_alter": true,
                    "operations": [],
                    "aborted_at": serde_json::Value::Null,
                }),
                Vec::new(),
            ));
        }

        let table_ref = TableRef::from_qualified(table);
        let table_quoted = table_ref.quoted_with(connection.dialect());

        let mut results: Vec<serde_json::Value> = Vec::with_capacity(ops.len());
        let mut audit_sql: Vec<String> = Vec::new();
        let mut aborted_at: Option<usize> = None;
        let mut all_succeeded = true;

        'ops: for (i, op) in ops.iter().enumerate() {
            let stmts = match build_alter_op_sql(
                op,
                &table_quoted,
                connection.dialect(),
                connection.code_generator(),
                &table_ref,
            ) {
                Ok(s) => s,
                Err(e) => {
                    aborted_at = Some(i);
                    all_succeeded = false;
                    results.push(serde_json::json!({
                        "action": op.action,
                        "success": false,
                        "error": e,
                    }));
                    break 'ops;
                }
            };

            for stmt in &stmts {
                let stmt_owned = stmt.clone();
                let request = QueryRequest::new(&stmt_owned);
                if let Err(exec_err) = Self::execute_connection_blocking(
                    connection.clone(),
                    crate::execution::DriverWork::PointOfNoReturn,
                    move |c| {
                        c.execute(&request)
                            .map(|result| {
                                #[cfg(feature = "telemetry")]
                                observe_query_result(&result);
                                drop(result);
                            })
                            .map_err(|e| format!("ALTER TABLE error: {}", e))
                    },
                )
                .await
                {
                    aborted_at = Some(i);
                    all_succeeded = false;
                    results.push(serde_json::json!({
                        "action": op.action,
                        "success": false,
                        "error": exec_err,
                    }));
                    break 'ops;
                }
            }

            audit_sql.extend(stmts);
            results.push(serde_json::json!({"action": op.action, "success": true}));
        }

        Ok((
            serde_json::json!({
                "altered": all_succeeded,
                "table": table,
                "non_atomic_alter": true,
                "operations": results,
                "aborted_at": aborted_at,
            }),
            audit_sql,
        ))
    }

    async fn alter_table_impl(
        state: ServerState,
        connection_id: &str,
        table: &str,
        operations: &[crate::tools::AlterOperation],
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;

        if planner_eligible_alter_operations(operations)
            && connection.table_alter_planner().is_some()
        {
            let table_ref = TableRef::from_qualified(table);
            let operations = operations.to_vec();
            let table_name = table.to_string();
            let value = Self::execute_connection_prepared(
                connection,
                crate::execution::DriverWork::PointOfNoReturn,
                move |connection, dispatch| {
                    // Reading the table and preparing the plan can still fail
                    // without touching it, so they run before the dispatch
                    // point: a cancel that lands here still sends nothing.
                    let prepared = prepare_alter(connection.as_ref(), table_ref, &operations);
                    let prepared = match prepared {
                        Ok(prepared) => prepared,
                        Err(message) => return SessionStep::Ran(Err(message)),
                    };
                    let preview = prepared.preview().clone();
                    if !dispatch.enter() {
                        return SessionStep::Cancelled;
                    }
                    match prepared.execute() {
                        Ok(outcome) => SessionStep::Ran(Ok(planner_alter_response(
                            &table_name,
                            &operations,
                            preview,
                            outcome,
                        ))),
                        Err(error) => {
                            SessionStep::Ran(Err(format!("ALTER TABLE execution failed: {error}")))
                        }
                    }
                },
            )
            .await?;

            return Ok((value, String::new()));
        }

        let (value, flat_sql) = if connection.supports_transactional_ddl() {
            Self::run_alter_transactional(connection, operations, table).await?
        } else {
            Self::run_alter_non_atomic(connection, operations, table).await?
        };

        Ok((value, flat_sql.join(";\n")))
    }

    async fn create_index_impl(
        state: ServerState,
        connection_id: &str,
        table: &str,
        columns: &[String],
        index_name: Option<&str>,
        unique: bool,
        if_not_exists: bool,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;
        let dialect = connection.dialect();

        let table_ref = TableRef::from_qualified(table);
        let table_quoted = table_ref.quoted_with(dialect);

        let index_name = index_name
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("idx_{}_{}", table.replace('.', "_"), columns.join("_")));
        let index_quoted = dialect.quote_identifier(&index_name);

        let unique_clause = if unique { "UNIQUE " } else { "" };
        let if_not_exists_clause = if if_not_exists { "IF NOT EXISTS " } else { "" };

        let col_quoted: Vec<String> = columns
            .iter()
            .map(|c| dialect.quote_identifier(c))
            .collect();

        let sql = format!(
            "CREATE {}{}INDEX {} ON {} ({})",
            unique_clause,
            if_not_exists_clause,
            index_quoted,
            table_quoted,
            col_quoted.join(", ")
        );

        let sql_for_audit = sql.clone();
        let request = QueryRequest::new(&sql);
        Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&request)
                    .map_err(|e| format!("Create index error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await?;

        Ok((
            serde_json::json!({
                "created": true,
                "index_name": index_name,
                "table": table,
            }),
            sql_for_audit,
        ))
    }

    async fn drop_index_impl(
        state: ServerState,
        connection_id: &str,
        table: Option<&str>,
        index_name: &str,
        if_exists: bool,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;

        let sql = connection
            .build_drop_index_sql(index_name, table, if_exists)
            .map_err(|error| {
                format!(
                    "Drop index is not supported by the {:?} driver: {error}",
                    connection.kind()
                )
            })?;
        let sql_for_audit = sql.clone();

        let request = QueryRequest::new(&sql);
        Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&request)
                    .map_err(|e| format!("Drop index error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await?;

        Ok((
            serde_json::json!({
                "dropped": true,
                "index_name": index_name,
            }),
            sql_for_audit,
        ))
    }

    async fn create_type_impl(
        state: ServerState,
        request: &CreateTypeRequestParams,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, &request.connection_id).await?;

        if connection.kind() != DbKind::Postgres
            || !connection
                .code_generator()
                .supports(CodeGenCapabilities::CREATE_TYPE)
        {
            return Err(CREATE_TYPE_POSTGRES_ONLY_ERROR.to_string());
        }

        let type_ref = normalize_table_ref(&request.name);
        let requested_kind = CreateTypeKind::parse(&request.type_type)?;
        let definition = build_create_type_definition(
            &request.type_type,
            request.values.as_deref(),
            request.attributes.as_deref(),
            request.base_type.as_deref(),
        )?;

        if request.if_not_exists {
            let existing_kind =
                lookup_postgres_custom_type_kind(connection.clone(), &type_ref).await?;

            if existing_kind == Some(requested_kind) {
                return Ok((
                    serde_json::json!({
                        "created": false,
                        "type": type_ref.qualified_name(),
                        "skipped": true,
                    }),
                    String::new(),
                ));
            }
        }

        let sql = connection
            .code_generator()
            .generate_create_type(&CreateTypeRequest {
                type_name: &type_ref.name,
                schema_name: type_ref.schema.as_deref(),
                definition,
            })
            .ok_or_else(|| CREATE_TYPE_POSTGRES_ONLY_ERROR.to_string())?;

        let sql_for_audit = sql.clone();
        let query_request = QueryRequest::new(sql);
        match Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&query_request)
                    .map_err(|e| format!("Create type error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await
        {
            Ok(()) => {}
            Err(error) if request.if_not_exists && is_postgres_duplicate_type_error(&error) => {
                if lookup_postgres_custom_type_kind(connection.clone(), &type_ref)
                    .await
                    .ok()
                    == Some(Some(requested_kind))
                {
                    return Ok((
                        serde_json::json!({
                            "created": false,
                            "type": type_ref.qualified_name(),
                            "skipped": true,
                        }),
                        String::new(),
                    ));
                }

                return Err(error);
            }
            Err(error) => return Err(error),
        }

        Ok((
            serde_json::json!({
                "created": true,
                "type": type_ref.qualified_name(),
            }),
            sql_for_audit,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{
        AddForeignKeyRequest, CodeGenCapabilities, CodeGenerator, DropForeignKeyRequest,
    };

    struct TestForeignKeyCodeGenerator;

    impl CodeGenerator for TestForeignKeyCodeGenerator {
        fn capabilities(&self) -> CodeGenCapabilities {
            CodeGenCapabilities::FOREIGN_KEYS
        }

        fn generate_add_foreign_key(&self, request: &AddForeignKeyRequest) -> Option<String> {
            Some(format!(
                "ADD_FK:{}:{}:{}:{}:{}:{}",
                request.schema_name.unwrap_or(""),
                request.table_name,
                request.constraint_name,
                request.ref_schema.unwrap_or(""),
                request.ref_table,
                request.columns.join(",")
            ))
        }

        fn generate_drop_foreign_key(&self, request: &DropForeignKeyRequest) -> Option<String> {
            Some(format!(
                "DROP_FK:{}:{}:{}",
                request.schema_name.unwrap_or(""),
                request.table_name,
                request.constraint_name,
            ))
        }
    }

    #[test]
    fn test_validate_drop_table_success() {
        let params = DropTableParams {
            connection_id: "test".to_string(),
            table: "users".to_string(),
            cascade: None,
            if_exists: None,
            confirm: "users".to_string(),
        };
        assert!(validate_drop_table_params(&params).is_ok());
    }

    #[test]
    fn test_validate_drop_table_mismatch() {
        let params = DropTableParams {
            connection_id: "test".to_string(),
            table: "users".to_string(),
            cascade: None,
            if_exists: None,
            confirm: "wrong".to_string(),
        };
        let result = validate_drop_table_params(&params);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_drop_database_success() {
        let params = DropDatabaseParams {
            connection_id: "test".to_string(),
            database: "mydb".to_string(),
            if_exists: None,
            confirm: "mydb".to_string(),
        };
        assert!(validate_drop_database_params(&params).is_ok());
    }

    #[test]
    fn test_validate_drop_database_mismatch() {
        let params = DropDatabaseParams {
            connection_id: "test".to_string(),
            database: "mydb".to_string(),
            if_exists: None,
            confirm: "otherdb".to_string(),
        };
        let result = validate_drop_database_params(&params);
        assert!(result.is_err());
    }

    #[test]
    fn test_validate_create_type_enum_success() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "mood".to_string(),
            r#type: "enum".to_string(),
            values: Some(vec!["happy".to_string(), "sad".to_string()]),
            attributes: None,
            base_type: None,
            if_not_exists: Some(true),
        };

        assert!(validate_create_type_params(&params).is_ok());
    }

    #[test]
    fn test_validate_create_type_composite_requires_attributes() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "inventory_item".to_string(),
            r#type: "composite".to_string(),
            values: None,
            attributes: Some(Vec::new()),
            base_type: None,
            if_not_exists: Some(true),
        };

        let result = validate_create_type_params(&params);
        assert_eq!(
            result.expect_err("empty composite attributes should fail"),
            "Composite type requires at least one attribute"
        );
    }

    #[test]
    fn test_validate_create_type_domain_requires_base_type() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "email".to_string(),
            r#type: "domain".to_string(),
            values: None,
            attributes: None,
            base_type: None,
            if_not_exists: Some(true),
        };

        let result = validate_create_type_params(&params);
        assert_eq!(
            result.expect_err("domain without base_type should fail"),
            "Domain type requires base_type"
        );
    }

    #[test]
    fn test_build_create_type_definition_uses_composite_attributes() {
        let attributes = vec![TypeAttribute {
            name: "price".to_string(),
            r#type: "numeric(10,2)".to_string(),
        }];

        let definition = build_create_type_definition("composite", None, Some(&attributes), None)
            .expect("composite definition should build");

        assert_eq!(
            definition,
            TypeDefinition::Composite {
                attributes: vec![TypeAttributeDefinition {
                    name: "price".to_string(),
                    type_name: "numeric(10,2)".to_string(),
                }],
            }
        );
    }

    #[test]
    fn test_build_postgres_custom_type_kind_sql_uses_current_schema_for_unqualified_type() {
        let sql = build_postgres_custom_type_kind_sql(&TableRef::new("mood"));

        assert!(sql.contains("t.typname = 'mood'"));
        assert!(sql.contains("n.nspname = current_schema()"));
        assert!(sql.contains("t.typtype IN ('e', 'd')"));
        assert!(sql.contains("t.typtype = 'c' AND c.relkind = 'c'"));
    }

    #[test]
    fn test_validate_create_type_rejects_duplicate_enum_values_after_trimming() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "mood".to_string(),
            r#type: "enum".to_string(),
            values: Some(vec!["happy".to_string(), " happy ".to_string()]),
            attributes: None,
            base_type: None,
            if_not_exists: Some(true),
        };

        assert_eq!(
            validate_create_type_params(&params)
                .expect_err("duplicate enum values should be rejected"),
            "Enum values must be unique"
        );
    }

    #[test]
    fn test_validate_create_type_rejects_duplicate_attribute_names_after_trimming() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "inventory_item".to_string(),
            r#type: "composite".to_string(),
            values: None,
            attributes: Some(vec![
                TypeAttribute {
                    name: "price".to_string(),
                    r#type: "numeric".to_string(),
                },
                TypeAttribute {
                    name: " price ".to_string(),
                    r#type: "integer".to_string(),
                },
            ]),
            base_type: None,
            if_not_exists: Some(true),
        };

        assert_eq!(
            validate_create_type_params(&params)
                .expect_err("duplicate attribute names should be rejected"),
            "Composite attribute names must be unique"
        );
    }

    #[test]
    fn test_validate_create_type_rejects_quoted_type_name() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "\"public\".mood".to_string(),
            r#type: "enum".to_string(),
            values: Some(vec!["happy".to_string()]),
            attributes: None,
            base_type: None,
            if_not_exists: Some(true),
        };

        assert_eq!(
            validate_create_type_params(&params).expect_err("quoted type names should be rejected"),
            "Quoted PostgreSQL type names are not supported; use unquoted name or schema.name"
        );
    }

    #[test]
    fn test_validate_create_type_rejects_unsafe_domain_base_type() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "email".to_string(),
            r#type: "domain".to_string(),
            values: None,
            attributes: None,
            base_type: Some("text; DROP TABLE users;".to_string()),
            if_not_exists: Some(true),
        };

        assert_eq!(
            validate_create_type_params(&params).expect_err("unsafe base_type should be rejected"),
            "Domain base_type contains unsupported PostgreSQL type syntax"
        );
    }

    #[test]
    fn test_validate_create_type_rejects_unsafe_composite_attribute_type() {
        let params = CreateTypeParams {
            connection_id: "test".to_string(),
            name: "inventory_item".to_string(),
            r#type: "composite".to_string(),
            values: None,
            attributes: Some(vec![TypeAttribute {
                name: "supplier_id".to_string(),
                r#type: "integer); DROP TYPE mood; --".to_string(),
            }]),
            base_type: None,
            if_not_exists: Some(true),
        };

        assert_eq!(
            validate_create_type_params(&params)
                .expect_err("unsafe composite type should be rejected"),
            "Composite attribute 'supplier_id' type contains unsupported PostgreSQL type syntax"
        );
    }

    #[test]
    fn test_duplicate_type_error_detection_handles_sqlstate_and_message() {
        assert!(is_postgres_duplicate_type_error(
            "Create type error: type \"mood\" already exists"
        ));
        assert!(is_postgres_duplicate_type_error(
            "Create type error: SQLSTATE 42710 duplicate_object"
        ));
        assert!(!is_postgres_duplicate_type_error(
            "Create type error: permission denied"
        ));
    }

    #[test]
    fn test_parse_custom_type_kind_result_reads_kind_values() {
        let result = dbflux_core::QueryResult::table(
            Vec::new(),
            vec![vec![Value::Text("domain".to_string())]],
            None,
            std::time::Duration::ZERO,
        );

        assert_eq!(
            parse_custom_type_kind_result(&result).expect("kind result should parse"),
            Some(CreateTypeKind::Domain)
        );
    }

    #[test]
    fn test_build_create_type_definition_trims_strings() {
        let definition = build_create_type_definition(
            "composite",
            None,
            Some(&[TypeAttribute {
                name: " price ".to_string(),
                r#type: " numeric(10,2) ".to_string(),
            }]),
            None,
        )
        .expect("composite definition should build");

        assert_eq!(
            definition,
            TypeDefinition::Composite {
                attributes: vec![TypeAttributeDefinition {
                    name: "price".to_string(),
                    type_name: "numeric(10,2)".to_string(),
                }],
            }
        );
    }

    #[test]
    fn test_generate_add_foreign_key_sql_uses_shared_codegen_request() {
        let generator = TestForeignKeyCodeGenerator;
        let table = TableRef::from_qualified("public.orders");
        let definition = serde_json::json!({
            "type": "foreign_key",
            "columns": ["customer_id"],
            "ref_table": "crm.customers",
            "ref_columns": ["id"],
            "on_delete": "CASCADE",
        });

        let sql =
            generate_add_foreign_key_sql(&generator, &table, "fk_orders_customer", &definition)
                .unwrap();

        assert_eq!(
            sql,
            Some("ADD_FK:public:orders:fk_orders_customer:crm:customers:customer_id".to_string())
        );
    }

    #[test]
    fn test_generate_drop_foreign_key_sql_uses_shared_codegen_request() {
        let generator = TestForeignKeyCodeGenerator;
        let table = TableRef::from_qualified("public.orders");
        let definition = serde_json::json!({
            "type": "FOREIGN KEY",
        });

        let sql = generate_drop_foreign_key_sql(
            &generator,
            &table,
            "fk_orders_customer",
            Some(&definition),
        );

        assert_eq!(
            sql,
            Some("DROP_FK:public:orders:fk_orders_customer".to_string())
        );
    }
}

// The full ALTER TABLE risk ladder (per-action-kind classification) is now
// tested exhaustively in `dbflux_policy::schema_alter` against
// `SchemaAlterKind` directly. These thin tests only prove that
// `classify_alter_operations` routes `AlterOperation`s onto that ladder
// correctly, plus the MCP-specific "unknown action" fallback and multi-op
// max-classification behavior that has no `SchemaAlterKind` equivalent.
#[cfg(test)]
mod classification_tests {
    use super::*;
    use dbflux_policy::ExecutionClassification;

    #[test]
    fn test_add_nullable_column_maps_to_admin_safe() {
        let op = AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("new_col".to_string()),
            definition: Some(serde_json::json!({
                "type": "VARCHAR(255)",
                "nullable": true
            })),
        };

        let classification = classify_alter_operations(&[op]);
        assert_eq!(classification, ExecutionClassification::AdminSafe);
    }

    #[test]
    fn test_add_not_null_no_default_maps_to_admin() {
        let op = AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("new_col".to_string()),
            definition: Some(serde_json::json!({
                "type": "INTEGER",
                "nullable": false
            })),
        };

        let classification = classify_alter_operations(&[op]);
        assert_eq!(classification, ExecutionClassification::Admin);
    }

    #[test]
    fn test_drop_column_maps_to_admin_destructive() {
        let op = AlterOperation {
            action: "DROP_COLUMN".to_string(),
            column: Some("old_col".to_string()),
            definition: None,
        };

        let classification = classify_alter_operations(&[op]);
        assert_eq!(classification, ExecutionClassification::AdminDestructive);
    }

    #[test]
    fn test_unknown_action_falls_back_to_admin() {
        let op = AlterOperation {
            action: "REORGANIZE".to_string(),
            column: None,
            definition: None,
        };

        let classification = classify_alter_operations(&[op]);
        assert_eq!(classification, ExecutionClassification::Admin);
    }

    #[test]
    fn test_mixed_operations_use_highest_classification() {
        let ops = vec![
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("safe_col".to_string()),
                definition: Some(serde_json::json!({
                    "type": "TEXT",
                    "nullable": true
                })),
            },
            AlterOperation {
                action: "RENAME_COLUMN".to_string(),
                column: None,
                definition: Some(serde_json::json!({
                    "old_name": "old",
                    "new_name": "new"
                })),
            },
            AlterOperation {
                action: "DROP_COLUMN".to_string(),
                column: Some("obsolete_col".to_string()),
                definition: None,
            },
        ];

        let classification = classify_alter_operations(&ops);
        assert_eq!(classification, ExecutionClassification::AdminDestructive);
    }
}

/// Parity between the MCP `AlterOperation` classification path and
/// `dbflux_core`'s schema-diff classification path: both map onto
/// `dbflux_policy::classify_schema_alter`, so equivalent operations must
/// agree on risk.
#[cfg(test)]
mod diff_parity_tests {
    use super::*;
    use dbflux_core::{ColumnInfo, TableChange, TableInfo, diff_schema};
    use dbflux_policy::ExecutionClassification;

    fn table(name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            name: name.to_string(),
            schema: Some("public".to_string()),
            columns: Some(columns),
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: Default::default(),
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        }
    }

    fn col(name: &str, type_name: &str, nullable: bool, default_value: Option<&str>) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            type_name: type_name.to_string(),
            nullable,
            is_primary_key: false,
            default_value: default_value.map(str::to_string),
            enum_values: None,
        }
    }

    fn diff_risk_for(before: TableInfo, after: TableInfo) -> ExecutionClassification {
        let changes = diff_schema(&[before], &[after]);
        let TableChange::TableModified { changes, .. } = changes
            .into_iter()
            .next()
            .expect("expected exactly one table-level change")
        else {
            panic!("expected a TableModified change");
        };
        changes
            .into_iter()
            .next()
            .expect("expected exactly one column-level change")
            .risk
    }

    #[test]
    fn add_nullable_column_parity() {
        let mcp_op = AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("email".to_string()),
            definition: Some(serde_json::json!({ "type": "TEXT", "nullable": true })),
        };
        let mcp_risk = classify_alter_operations(&[mcp_op]);

        let before = table("users", vec![col("id", "integer", false, None)]);
        let after = table(
            "users",
            vec![
                col("id", "integer", false, None),
                col("email", "text", true, None),
            ],
        );
        let diff_risk = diff_risk_for(before, after);

        assert_eq!(mcp_risk, diff_risk);
        assert_eq!(mcp_risk, ExecutionClassification::AdminSafe);
    }

    #[test]
    fn drop_column_parity() {
        let mcp_op = AlterOperation {
            action: "DROP_COLUMN".to_string(),
            column: Some("email".to_string()),
            definition: None,
        };
        let mcp_risk = classify_alter_operations(&[mcp_op]);

        let before = table(
            "users",
            vec![
                col("id", "integer", false, None),
                col("email", "text", true, None),
            ],
        );
        let after = table("users", vec![col("id", "integer", false, None)]);
        let diff_risk = diff_risk_for(before, after);

        assert_eq!(mcp_risk, diff_risk);
        assert_eq!(mcp_risk, ExecutionClassification::AdminDestructive);
    }

    // FIX-16: a `default` key holding JSON `null` (as sent by clients that
    // always emit the field) must NOT be treated as "has a default" — it
    // must classify identically to a not-null ADD COLUMN with no `default`
    // key at all, matching the diff side's `default_value: Option<String>`.
    #[test]
    fn add_not_null_column_with_json_null_default_parity() {
        let mcp_op = AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("status".to_string()),
            definition: Some(serde_json::json!({
                "type": "TEXT",
                "nullable": false,
                "default": null
            })),
        };
        let mcp_risk = classify_alter_operations(&[mcp_op]);

        let before = table("users", vec![col("id", "integer", false, None)]);
        let after = table(
            "users",
            vec![
                col("id", "integer", false, None),
                col("status", "text", false, None),
            ],
        );
        let diff_risk = diff_risk_for(before, after);

        assert_eq!(mcp_risk, diff_risk);
        assert_eq!(mcp_risk, ExecutionClassification::Admin);
    }

    #[test]
    fn alter_column_type_parity() {
        let mcp_op = AlterOperation {
            action: "ALTER_COLUMN".to_string(),
            column: Some("id".to_string()),
            definition: Some(serde_json::json!({ "type": "BIGINT" })),
        };
        let mcp_risk = classify_alter_operations(&[mcp_op]);

        let before = table("users", vec![col("id", "integer", false, None)]);
        let after = table("users", vec![col("id", "bigint", false, None)]);
        let diff_risk = diff_risk_for(before, after);

        assert_eq!(mcp_risk, diff_risk);
        assert_eq!(mcp_risk, ExecutionClassification::Admin);
    }
}

#[cfg(test)]
mod alter_table_integration_tests {
    #[cfg(feature = "sqlite")]
    use super::*;
    #[cfg(feature = "sqlite")]
    use crate::connection_cache::ConnectionCache;
    #[cfg(feature = "sqlite")]
    use crate::state::ServerState;
    #[cfg(feature = "sqlite")]
    use dbflux_core::{DbConfig, NoopSecretStore, SecretManager};
    #[cfg(feature = "sqlite")]
    use dbflux_mcp::{McpRuntime, TrustedClientDto, builtin_policies, builtin_roles};
    #[cfg(feature = "sqlite")]
    use dbflux_policy::{ConnectionPolicyAssignment, PolicyBindingScope};
    #[cfg(feature = "sqlite")]
    use std::sync::Arc;
    #[cfg(feature = "sqlite")]
    use tokio::sync::RwLock;

    #[cfg(feature = "sqlite")]
    fn build_sqlite_state(connection_id: &str, db_path: &std::path::Path) -> ServerState {
        use dbflux_driver_sqlite::SqliteDriver;
        use std::collections::HashMap;

        let audit_path = dbflux_audit::temp_sqlite_path(&format!(
            "alter_table_test_{}.sqlite",
            uuid::Uuid::new_v4()
        ));
        let audit_service =
            dbflux_audit::AuditService::new_sqlite(&audit_path).expect("test audit service");

        let mut runtime = McpRuntime::new(
            audit_service,
            Arc::new(dbflux_approval::InMemoryPendingExecutionStore::default()),
        );

        for role in builtin_roles() {
            runtime.upsert_role_mut(role).expect("built-in role setup");
        }
        for policy in builtin_policies() {
            runtime
                .upsert_policy_mut(policy)
                .expect("built-in policy setup");
        }
        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: "test-client".to_string(),
                name: "Test".to_string(),
                issuer: None,
                active: true,
            })
            .expect("trusted client setup");
        runtime
            .save_connection_policy_assignment_mut(dbflux_mcp::ConnectionPolicyAssignmentDto {
                connection_id: connection_id.to_string(),
                assignments: vec![ConnectionPolicyAssignment {
                    actor_id: "test-client".to_string(),
                    scope: PolicyBindingScope {
                        connection_id: connection_id.to_string(),
                    },
                    role_ids: vec!["builtin/admin".to_string()],
                    policy_ids: vec![],
                }],
            })
            .expect("connection policy assignment setup");
        runtime.drain_events();

        let mut profile_manager = dbflux_core::ProfileManager::new_in_memory();
        let profile_id: uuid::Uuid = connection_id.parse().expect("test connection id");
        let mut profile = dbflux_core::ConnectionProfile::new(
            "sqlite-test",
            DbConfig::SQLite {
                path: db_path.to_path_buf(),
                connection_id: None,
            },
        );
        profile.id = profile_id;
        profile_manager.add(profile);

        let mut driver_registry = HashMap::new();
        driver_registry.insert(
            "sqlite".to_string(),
            Arc::new(SqliteDriver) as Arc<dyn dbflux_core::DbDriver>,
        );

        ServerState {
            client_id: "test-client".to_string(),
            runtime: Arc::new(RwLock::new(runtime)),
            profile_manager: Arc::new(RwLock::new(profile_manager)),
            auth_profile_manager: Arc::new(RwLock::new(dbflux_core::AuthProfileManager::default())),
            driver_registry: Arc::new(driver_registry),
            auth_provider_registry: Arc::new(HashMap::new()),
            secret_provider_registry: Arc::new(HashMap::new()),
            driver_settings: Arc::new(HashMap::new()),
            connection_cache: Arc::new(RwLock::new(ConnectionCache::new())),
            connection_setup_lock: Arc::new(tokio::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
            detached_processes: Arc::new(crate::state::DetachedProcessRegistry::new()),
            closing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            secret_manager: Arc::new(SecretManager::new(Box::new(NoopSecretStore))),
            mcp_enabled_by_default: true,
            hooks_enabled: true,
            egress: dbflux_core::EgressMode::Local,
            profile_store_path: None,
        }
    }

    #[cfg(feature = "sqlite")]
    fn create_test_table(db_path: &std::path::Path, table_name: &str) {
        use rusqlite::Connection;
        let conn = Connection::open(db_path).expect("open sqlite");
        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS {} (id INTEGER PRIMARY KEY)",
            table_name
        ))
        .expect("create test table");
    }

    #[cfg(feature = "sqlite")]
    fn table_columns(db_path: &std::path::Path, table_name: &str) -> Vec<String> {
        use rusqlite::Connection;
        let conn = Connection::open(db_path).expect("open sqlite");
        let mut stmt = conn
            .prepare(&format!("PRAGMA table_info({})", table_name))
            .expect("prepare pragma");
        let cols: Vec<String> = stmt
            .query_map([], |row| row.get::<_, String>(1))
            .expect("query_map")
            .collect::<Result<_, _>>()
            .expect("every row reads");
        cols
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn alter_table_planner_handles_type_nullability_and_default() {
        use rusqlite::Connection;

        let db_file = tempfile::NamedTempFile::new().expect("tempfile");
        let db_path = db_file.path().to_path_buf();
        let connection_id = uuid::Uuid::new_v4().to_string();
        let conn = Connection::open(&db_path).expect("open sqlite");
        conn.execute_batch(
            "CREATE TABLE planner_alter (id INTEGER PRIMARY KEY, payload TEXT DEFAULT NULL)",
        )
        .expect("create test table");

        let state = build_sqlite_state(&connection_id, &db_path);
        let operations = vec![AlterOperation {
            action: "ALTER_COLUMN".to_string(),
            column: Some("payload".to_string()),
            definition: Some(serde_json::json!({
                "type": "INTEGER",
                "nullable": false,
                "default": "NULL",
            })),
        }];

        let result =
            DbFluxServer::alter_table_impl(state, &connection_id, "planner_alter", &operations)
                .await;

        let (value, audit_sql) = result.expect("planner-backed SQLite alter should succeed");
        assert!(
            audit_sql.is_empty(),
            "illustrative SQL must not enter the audit query"
        );
        assert_eq!(value["statement_count"], 4);
        assert_eq!(value["illustrative_preview"]["route"], "rebuild");

        let (type_name, not_null, default_value): (String, i64, Option<String>) = conn
            .query_row(
                "SELECT type, \"notnull\", dflt_value FROM pragma_table_info('planner_alter') WHERE name = 'payload'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("read rebuilt column definition");
        assert_eq!(type_name, "INTEGER");
        assert_eq!(not_null, 1);
        assert_eq!(default_value.as_deref(), Some("'NULL'"));
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn alter_table_planner_uses_native_drop_without_outer_transaction() {
        use rusqlite::Connection;

        let db_file = tempfile::NamedTempFile::new().expect("tempfile");
        let db_path = db_file.path().to_path_buf();
        let connection_id = uuid::Uuid::new_v4().to_string();
        let conn = Connection::open(&db_path).expect("open sqlite");
        conn.execute_batch("CREATE TABLE planner_drop (id INTEGER PRIMARY KEY, obsolete TEXT)")
            .expect("create test table");

        let state = build_sqlite_state(&connection_id, &db_path);
        let operations = vec![AlterOperation {
            action: "DROP_COLUMN".to_string(),
            column: Some("obsolete".to_string()),
            definition: None,
        }];
        let (value, audit_sql) =
            DbFluxServer::alter_table_impl(state, &connection_id, "planner_drop", &operations)
                .await
                .expect("planner-backed SQLite drop should succeed");

        assert!(
            audit_sql.is_empty(),
            "native preview SQL must not enter the audit query"
        );
        assert_eq!(value["statement_count"], 1);
        assert_eq!(value["illustrative_preview"]["route"], "native");
        assert_eq!(table_columns(&db_path, "planner_drop"), vec!["id"]);
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn alter_table_planner_rejects_conflicting_batch_without_mutation() {
        use rusqlite::Connection;

        let db_file = tempfile::NamedTempFile::new().expect("tempfile");
        let db_path = db_file.path().to_path_buf();
        let connection_id = uuid::Uuid::new_v4().to_string();
        let conn = Connection::open(&db_path).expect("open sqlite");
        conn.execute_batch("CREATE TABLE planner_conflict (id INTEGER PRIMARY KEY, payload TEXT)")
            .expect("create test table");

        let state = build_sqlite_state(&connection_id, &db_path);
        let operations = vec![
            AlterOperation {
                action: "ALTER_COLUMN".to_string(),
                column: Some("payload".to_string()),
                definition: Some(serde_json::json!({"type": "INTEGER"})),
            },
            AlterOperation {
                action: "DROP_COLUMN".to_string(),
                column: Some("payload".to_string()),
                definition: None,
            },
        ];
        let result =
            DbFluxServer::alter_table_impl(state, &connection_id, "planner_conflict", &operations)
                .await;

        assert!(result.is_err(), "conflicting planner batch must reject");
        let type_name: String = conn
            .query_row(
                "SELECT type FROM pragma_table_info('planner_conflict') WHERE name = 'payload'",
                [],
                |row| row.get(0),
            )
            .expect("conflicting batch must leave the column intact");
        assert_eq!(type_name, "TEXT");
    }

    // SQLite supports transactional DDL — verifies atomic rollback path
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn alter_table_rolls_back_on_mid_batch_failure() {
        let db_file = tempfile::NamedTempFile::new().expect("tempfile");
        let db_path = db_file.path().to_path_buf();
        let connection_id = uuid::Uuid::new_v4().to_string();

        create_test_table(&db_path, "test_rollback");

        let state = build_sqlite_state(&connection_id, &db_path);

        // Op 1: valid ADD_COLUMN
        // Op 2: duplicate ADD_COLUMN (same name) causes SQLite error
        let ops = vec![
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("col_a".to_string()),
                definition: Some(serde_json::json!({"type": "TEXT"})),
            },
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("col_a".to_string()),
                definition: Some(serde_json::json!({"type": "TEXT"})),
            },
        ];

        let result =
            DbFluxServer::alter_table_impl(state, &connection_id, "test_rollback", &ops).await;

        assert!(
            result.is_err(),
            "mid-batch failure should return Err, got: {:?}",
            result
        );

        // col_a must NOT exist — transaction was rolled back
        let cols = table_columns(&db_path, "test_rollback");
        assert!(
            !cols.contains(&"col_a".to_string()),
            "rollback should have undone op#1; columns are: {:?}",
            cols
        );
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn alter_table_commits_all_ops_atomically() {
        let db_file = tempfile::NamedTempFile::new().expect("tempfile");
        let db_path = db_file.path().to_path_buf();
        let connection_id = uuid::Uuid::new_v4().to_string();

        create_test_table(&db_path, "test_atomic");

        let state = build_sqlite_state(&connection_id, &db_path);

        let ops = vec![
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("col_x".to_string()),
                definition: Some(serde_json::json!({"type": "TEXT"})),
            },
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("col_y".to_string()),
                definition: Some(serde_json::json!({"type": "INTEGER"})),
            },
        ];

        let result =
            DbFluxServer::alter_table_impl(state, &connection_id, "test_atomic", &ops).await;

        let (value, sql) = result.expect("two valid ops should succeed");

        assert_eq!(
            value["atomic"], true,
            "transactional path should report atomic=true"
        );
        assert_eq!(value["altered"], true);

        assert!(
            sql.contains("col_x"),
            "audit SQL must reference col_x; got: {}",
            sql
        );
        assert!(
            sql.contains("col_y"),
            "audit SQL must reference col_y; got: {}",
            sql
        );
        assert!(
            sql.to_uppercase().contains("ADD COLUMN"),
            "audit SQL must contain ADD COLUMN for both ops; got: {}",
            sql
        );

        let cols = table_columns(&db_path, "test_atomic");
        assert!(
            cols.contains(&"col_x".to_string()),
            "col_x should exist after atomic commit; cols: {:?}",
            cols
        );
        assert!(
            cols.contains(&"col_y".to_string()),
            "col_y should exist after atomic commit; cols: {:?}",
            cols
        );
    }

    // Non-atomic path: since we have no in-tree driver with transactional_ddl=false
    // that can be exercised live, this test uses a stub Connection to verify the
    // non-atomic helper's stop-on-first-failure semantics without a MySQL container.
    #[cfg(feature = "sqlite")]
    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    async fn alter_table_marks_non_atomic_flag() {
        use dbflux_core::{
            AddColumnRequest, CodeGenCapabilities, CodeGenerator, Connection, DatabaseCategory,
            DbError, DbKind, DdlRejection, DefaultSqlDialect, DriverMetadata,
            DriverMetadataBuilder, QueryHandle, QueryLanguage, QueryRequest, QueryResult,
            SchemaLoadingStrategy, SchemaSnapshot, SqlDialect,
        };

        // Minimal stub: supports_transactional_ddl=false, first execute succeeds, second fails.
        struct FakeNonAtomicConnection {
            call_count: std::sync::atomic::AtomicUsize,
            fail_second: bool,
            semantic_failure: bool,
        }

        static FAKE_DIALECT: DefaultSqlDialect = DefaultSqlDialect;
        static FAKE_METADATA: std::sync::OnceLock<DriverMetadata> = std::sync::OnceLock::new();

        // The stub only needs to prove `run_alter_non_atomic`'s stop-on-first-
        // failure semantics; ADD_COLUMN is the only operation these ops use.
        struct FakeAddColumnGenerator;

        impl CodeGenerator for FakeAddColumnGenerator {
            fn capabilities(&self) -> CodeGenCapabilities {
                CodeGenCapabilities::ADD_COLUMN
            }

            fn generate_add_column(
                &self,
                req: &AddColumnRequest,
            ) -> Result<Vec<String>, DdlRejection> {
                Ok(vec![format!(
                    "ALTER TABLE {} ADD COLUMN {} {}",
                    FAKE_DIALECT.quote_identifier(req.table_name),
                    FAKE_DIALECT.quote_identifier(req.column_name),
                    req.type_name
                )])
            }
        }

        static FAKE_CODE_GENERATOR: FakeAddColumnGenerator = FakeAddColumnGenerator;

        impl Connection for FakeNonAtomicConnection {
            fn supports_transactional_ddl(&self) -> bool {
                false
            }

            fn execute(&self, _request: &QueryRequest) -> Result<QueryResult, DbError> {
                let n = self
                    .call_count
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 0 || !self.fail_second {
                    let mut result = QueryResult::empty();
                    if self.semantic_failure {
                        result.metadata_extra = Some(std::collections::HashMap::from([(
                            "script_failure".into(),
                            serde_json::json!(true),
                        )]));
                    }
                    Ok(result)
                } else {
                    Err(DbError::query_failed("second op fails".to_string()))
                }
            }

            fn dialect(&self) -> &dyn SqlDialect {
                &FAKE_DIALECT
            }

            fn code_generator(&self) -> &dyn CodeGenerator {
                &FAKE_CODE_GENERATOR
            }

            fn kind(&self) -> DbKind {
                DbKind::SQLite
            }

            fn metadata(&self) -> &DriverMetadata {
                FAKE_METADATA.get_or_init(|| {
                    DriverMetadataBuilder::new(
                        "fake",
                        "Fake",
                        DatabaseCategory::Relational,
                        QueryLanguage::Sql,
                    )
                    .build()
                })
            }

            fn ping(&self) -> Result<(), DbError> {
                Ok(())
            }

            fn close(&mut self) -> Result<(), DbError> {
                Ok(())
            }

            fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
                Ok(())
            }

            fn schema(&self) -> Result<SchemaSnapshot, DbError> {
                Err(DbError::NotSupported("stub".to_string()))
            }

            fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
                SchemaLoadingStrategy::SingleDatabase
            }
        }

        let connection = Arc::new(FakeNonAtomicConnection {
            call_count: std::sync::atomic::AtomicUsize::new(0),
            fail_second: true,
            semantic_failure: false,
        }) as Arc<dyn Connection>;

        let ops = vec![
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("col_a".to_string()),
                definition: Some(serde_json::json!({"type": "TEXT"})),
            },
            AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("col_b".to_string()),
                definition: Some(serde_json::json!({"type": "INTEGER"})),
            },
        ];

        let result = DbFluxServer::run_alter_non_atomic(connection, &ops, "test_tbl").await;

        let (value, _sql) =
            result.expect("non-atomic helper should return Ok with error info in it");
        assert_eq!(
            value["non_atomic_alter"], true,
            "non-atomic flag must always be present"
        );
        assert_eq!(
            value["aborted_at"], 1,
            "should have aborted at op index 1 (second op)"
        );
        assert_eq!(value["altered"], false);

        #[cfg(feature = "telemetry")]
        {
            use crate::{
                governance::tests::{create_test_state, mcp_tool_credits, with_usage_owner},
                telemetry_usage::scope_call,
            };
            let state = create_test_state();
            let mut policy = dbflux_mcp::builtin_policies()
                .into_iter()
                .find(|policy| policy.id == "builtin/admin")
                .expect("admin policy");
            policy.allowed_classes.append(&mut policy.approval_classes);
            state
                .runtime
                .write()
                .await
                .upsert_policy_mut(policy)
                .expect("explicit allow without approval");
            let (values, finishes, counts, leases) =
                with_usage_owner(state, |middleware| async move {
                    let mut values = Vec::new();
                    for (fail_second, semantic_failure) in
                        [(true, false), (false, true), (false, false)]
                    {
                        let connection: Arc<dyn Connection> = Arc::new(FakeNonAtomicConnection {
                            call_count: std::sync::atomic::AtomicUsize::new(0),
                            fail_second,
                            semantic_failure,
                        });
                        let result = scope_call(middleware.authorize_and_execute(
                            "alter_table",
                            None,
                            dbflux_policy::ExecutionClassification::AdminSafe,
                            || async {
                                let (value, _sql) = DbFluxServer::run_alter_non_atomic(
                                    connection, &ops, "test_tbl",
                                )
                                .await
                                .map_err(|error| rmcp::ErrorData::internal_error(error, None))?;
                                values.push(value.clone());
                                Ok(CallToolResult::success(vec![to_json_content(&value)?]))
                            },
                        ))
                        .await
                        .expect("unchanged successful tool result");
                        assert_eq!(result.is_error, Some(false));
                    }
                    values
                })
                .await;
            assert_eq!(values[0]["altered"], false);
            assert_eq!(
                values[1]["altered"], true,
                "semantic failure does not change public result"
            );
            assert_eq!(values[2]["altered"], true);
            assert_eq!(finishes, [false, false, true]);
            assert_eq!(counts, mcp_tool_credits(1));
            assert_eq!(leases, 0);
        }
    }
}

#[cfg(test)]
mod planner_alter_request_tests {
    use super::*;
    use dbflux_core::{DefaultSqlDialect, OwnedDefaultSpec, TableAlterOperation};

    static DIALECT: DefaultSqlDialect = DefaultSqlDialect;

    fn payload_column() -> dbflux_core::ColumnInfo {
        dbflux_core::ColumnInfo {
            name: "payload".to_string(),
            type_name: "TEXT".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: Some("NULL".to_string()),
            enum_values: None,
        }
    }

    fn alter_request(definition: serde_json::Value) -> dbflux_core::TableAlterRequest {
        selected_table_alter_request(
            TableRef::new("items"),
            &[AlterOperation {
                action: "ALTER_COLUMN".to_string(),
                column: Some("payload".to_string()),
                definition: Some(definition),
            }],
            &[payload_column()],
            &DIALECT,
        )
        .expect("selected alteration should normalize")
    }

    #[test]
    fn planner_request_preserves_absent_drop_and_sql_null_default_distinctions() {
        let absent = alter_request(serde_json::json!({"type": "TEXT"}));
        let dropped = alter_request(serde_json::json!({"default": null}));
        let explicit_sql_null = alter_request(serde_json::json!({"default": "NULL"}));

        assert!(matches!(
            absent.operations.as_slice(),
            [TableAlterOperation::AlterColumn { default: None, .. }]
        ));
        assert_eq!(absent.expected_before[0].default, None);
        assert!(matches!(
            dropped.operations.as_slice(),
            [TableAlterOperation::AlterColumn {
                default: Some(OwnedDefaultSpec::Drop),
                ..
            }]
        ));
        assert_eq!(
            dropped.expected_before[0].default,
            Some(Some("NULL".to_string()))
        );
        assert!(matches!(
            explicit_sql_null.operations.as_slice(),
            [TableAlterOperation::AlterColumn {
                default: Some(OwnedDefaultSpec::Set(value)),
                ..
            }] if value == "'NULL'"
        ));
        assert_eq!(
            explicit_sql_null.expected_before[0].default,
            Some(Some("NULL".to_string()))
        );
    }
}

#[cfg(test)]
mod build_alter_op_sql_tests {
    use super::*;
    use dbflux_core::{
        AddColumnRequest, AlterColumnRequest, CodeGenCapabilities, CodeGenerator, DdlRejection,
        DefaultSpec, DefaultSqlDialect, DropColumnRequest, SqlDialect, TableRef,
    };

    static DIALECT: DefaultSqlDialect = DefaultSqlDialect;

    /// Generic ANSI-style column DDL generator standing in for a real
    /// driver's `CodeGenerator`. `build_alter_op_sql` is driver-agnostic
    /// dispatch/parsing logic; the tests below assert on the dispatch
    /// behavior (which branch runs, which fields are read from JSON), not on
    /// a specific driver's exact dialect output — that per-driver output is
    /// covered by each driver crate's own `generate_*_column` tests.
    struct GenericColumnCodeGenerator;

    impl CodeGenerator for GenericColumnCodeGenerator {
        fn capabilities(&self) -> CodeGenCapabilities {
            CodeGenCapabilities::ADD_COLUMN
                | CodeGenCapabilities::DROP_COLUMN
                | CodeGenCapabilities::ALTER_COLUMN
        }

        fn generate_add_column(&self, req: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
            let table = DIALECT.qualified_table(req.schema_name, req.table_name);
            Ok(vec![format!(
                "ALTER TABLE {} ADD COLUMN {} {}",
                table,
                DIALECT.quote_identifier(req.column_name),
                req.type_name
            )])
        }

        fn generate_drop_column(
            &self,
            req: &DropColumnRequest,
        ) -> Result<Vec<String>, DdlRejection> {
            let table = DIALECT.qualified_table(req.schema_name, req.table_name);
            Ok(vec![format!(
                "ALTER TABLE {} DROP COLUMN {}",
                table,
                DIALECT.quote_identifier(req.column_name)
            )])
        }

        fn generate_alter_column(
            &self,
            req: &AlterColumnRequest,
        ) -> Result<Vec<String>, DdlRejection> {
            let table = DIALECT.qualified_table(req.schema_name, req.table_name);
            let column = DIALECT.quote_identifier(req.column_name);
            let mut parts = Vec::new();

            if let Some(new_type) = req.new_type {
                parts.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                    table, column, new_type
                ));
            }

            if let Some(nullable) = req.nullable {
                let clause = if nullable {
                    "DROP NOT NULL"
                } else {
                    "SET NOT NULL"
                };
                parts.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} {}",
                    table, column, clause
                ));
            }

            match req.default {
                Some(DefaultSpec::Drop) => parts.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
                    table, column
                )),
                Some(DefaultSpec::Set(value)) => parts.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {}",
                    table, column, value
                )),
                None => {}
            }

            if parts.is_empty() {
                return Err(DdlRejection {
                    reason: "ALTER COLUMN requires at least one of: type, nullable, default"
                        .to_string(),
                    followup: None,
                });
            }

            Ok(parts)
        }
    }

    static CODEGEN: GenericColumnCodeGenerator = GenericColumnCodeGenerator;

    fn table_ref() -> TableRef {
        TableRef::new("users")
    }

    fn table_quoted() -> String {
        DIALECT.quote_identifier("users")
    }

    #[test]
    fn build_alter_op_sql_alter_column_type_nullable_default_returns_three_stmts() {
        let op = AlterOperation {
            action: "ALTER_COLUMN".to_string(),
            column: Some("age".to_string()),
            definition: Some(serde_json::json!({
                "type": "BIGINT",
                "nullable": true,
                "default": 0
            })),
        };

        let stmts = build_alter_op_sql(&op, &table_quoted(), &DIALECT, &CODEGEN, &table_ref())
            .expect("ALTER_COLUMN with type+nullable+default should succeed");

        assert_eq!(
            stmts.len(),
            3,
            "ALTER_COLUMN with type, nullable, and default must return 3 statements, got: {:?}",
            stmts
        );
        assert!(stmts[0].contains("TYPE"), "first stmt should be TYPE");
        assert!(
            stmts[1].contains("NOT NULL") || stmts[1].contains("DROP NOT NULL"),
            "second stmt should be nullability"
        );
        assert!(
            stmts[2].contains("SET DEFAULT") || stmts[2].contains("DROP DEFAULT"),
            "third stmt should be default"
        );
    }

    #[test]
    fn build_alter_op_sql_alter_column_no_fields_returns_err() {
        let op = AlterOperation {
            action: "ALTER_COLUMN".to_string(),
            column: Some("age".to_string()),
            definition: Some(serde_json::json!({})),
        };

        let result = build_alter_op_sql(&op, &table_quoted(), &DIALECT, &CODEGEN, &table_ref());
        assert!(
            result.is_err(),
            "ALTER_COLUMN with no recognized sub-fields should return Err"
        );
    }

    #[test]
    fn build_alter_op_sql_unsupported_action_returns_err() {
        let op = AlterOperation {
            action: "FLORP_COLUMN".to_string(),
            column: Some("age".to_string()),
            definition: None,
        };

        let result = build_alter_op_sql(&op, &table_quoted(), &DIALECT, &CODEGEN, &table_ref());
        assert!(result.is_err(), "unsupported action should return Err");
        assert!(
            result.unwrap_err().contains("FLORP_COLUMN"),
            "error message should name the unsupported action"
        );
    }

    #[test]
    fn build_alter_op_sql_rejects_clause_smuggling_column_types() {
        let add = AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("c".to_string()),
            definition: Some(serde_json::json!({"type": "int, DROP COLUMN x"})),
        };
        assert!(
            build_alter_op_sql(&add, &table_quoted(), &DIALECT, &CODEGEN, &table_ref()).is_err()
        );

        let alter = AlterOperation {
            action: "ALTER_COLUMN".to_string(),
            column: Some("c".to_string()),
            definition: Some(serde_json::json!({"type": "int, DROP COLUMN x"})),
        };
        assert!(
            build_alter_op_sql(&alter, &table_quoted(), &DIALECT, &CODEGEN, &table_ref()).is_err()
        );
    }

    #[test]
    fn build_alter_op_sql_accepts_legitimate_column_types() {
        for type_name in [
            "numeric(10,2)",
            "double precision",
            "enum('a','b')",
            "int[]",
        ] {
            let add = AlterOperation {
                action: "ADD_COLUMN".to_string(),
                column: Some("c".to_string()),
                definition: Some(serde_json::json!({ "type": type_name })),
            };
            assert!(
                build_alter_op_sql(&add, &table_quoted(), &DIALECT, &CODEGEN, &table_ref()).is_ok(),
                "{type_name} must be accepted"
            );

            let alter = AlterOperation {
                action: "ALTER_COLUMN".to_string(),
                column: Some("c".to_string()),
                definition: Some(serde_json::json!({ "type": type_name })),
            };
            assert!(
                build_alter_op_sql(&alter, &table_quoted(), &DIALECT, &CODEGEN, &table_ref())
                    .is_ok(),
                "{type_name} must be accepted"
            );
        }
    }

    #[test]
    fn planner_alter_request_rejects_clause_smuggling_column_type() {
        let columns = vec![dbflux_core::ColumnInfo {
            name: "c".to_string(),
            type_name: "integer".to_string(),
            nullable: true,
            is_primary_key: false,
            default_value: None,
            enum_values: None,
        }];
        let operations = |type_name: &str| {
            vec![AlterOperation {
                action: "ALTER_COLUMN".to_string(),
                column: Some("c".to_string()),
                definition: Some(serde_json::json!({ "type": type_name })),
            }]
        };

        let rejected = selected_table_alter_request(
            table_ref(),
            &operations("int, DROP COLUMN x"),
            &columns,
            &DIALECT,
        );
        assert!(rejected.is_err());

        let accepted = selected_table_alter_request(
            table_ref(),
            &operations("numeric(10,2)"),
            &columns,
            &DIALECT,
        );
        assert!(accepted.is_ok(), "{accepted:?}");
    }

    #[test]
    fn create_table_column_types_reject_clause_smuggling() {
        let column = |type_name: &str| crate::tools::ColumnDef {
            name: "c".to_string(),
            r#type: type_name.to_string(),
            nullable: None,
            primary_key: None,
            auto_increment: None,
            default: None,
            references: None,
        };

        assert!(
            validate_column_types(&[column("int, DROP COLUMN x")], &DefaultSqlDialect).is_err()
        );
        assert!(
            validate_column_types(
                &[column("numeric(10,2)"), column("text[]")],
                &DefaultSqlDialect
            )
            .is_ok()
        );
    }

    #[test]
    fn create_table_column_types_accept_dialect_types_and_reject_partition_clauses() {
        let column = |type_name: &str| crate::tools::ColumnDef {
            name: "c".to_string(),
            r#type: type_name.to_string(),
            nullable: None,
            primary_key: None,
            auto_increment: None,
            default: None,
            references: None,
        };

        for type_name in [
            "interval day to second",
            "varchar(10) CHARACTER SET utf8mb4",
            "Array(Nullable(String))",
            "Enum8('a' = 1)",
            "Map(String, UInt64)",
            "STRUCT(a INT, b VARCHAR)",
            "SET('a','b')",
            "enum('a,b','c')",
        ] {
            assert!(
                validate_column_types(&[column(type_name)], &DefaultSqlDialect).is_ok(),
                "{type_name} must be accepted"
            );
        }

        for type_name in [
            "int PARTITION BY HASH(c) PARTITIONS 4",
            "int REMOVE PARTITIONING",
            "Array(String), DROP COLUMN x",
            "STRUCT(a INT DEFAULT 1)",
            "int SET DEFAULT 1",
        ] {
            assert!(
                validate_column_types(&[column(type_name)], &DefaultSqlDialect).is_err(),
                "{type_name} must be rejected"
            );
        }
    }

    #[test]
    fn build_alter_op_sql_accepts_dialect_types_and_rejects_partition_clauses() {
        for (action, type_name, accepted) in [
            ("ADD_COLUMN", "interval day to second", true),
            ("ALTER_COLUMN", "varchar(10) CHARACTER SET utf8mb4", true),
            ("ADD_COLUMN", "Array(Nullable(String))", true),
            ("ADD_COLUMN", "STRUCT(a INT, b VARCHAR)", true),
            ("ADD_COLUMN", "int PARTITION BY HASH(c) PARTITIONS 4", false),
            ("ALTER_COLUMN", "int REMOVE PARTITIONING", false),
            ("ADD_COLUMN", "Array(String, DROP COLUMN x)", false),
        ] {
            let op = AlterOperation {
                action: action.to_string(),
                column: Some("c".to_string()),
                definition: Some(serde_json::json!({ "type": type_name })),
            };
            let result = build_alter_op_sql(&op, &table_quoted(), &DIALECT, &CODEGEN, &table_ref());
            assert_eq!(result.is_ok(), accepted, "{action} {type_name}: {result:?}");
        }
    }

    #[test]
    fn build_alter_op_sql_check_condition_cannot_close_the_constraint() {
        let check = |condition: &str| AlterOperation {
            action: "ADD_CONSTRAINT".to_string(),
            column: None,
            definition: Some(serde_json::json!({
                "name": "c1",
                "type": "CHECK",
                "condition": condition,
            })),
        };

        for condition in [
            "x > 0), DROP COLUMN email, ADD CHECK (true",
            "x > 0)",
            "a, b",
        ] {
            assert!(
                build_alter_op_sql(
                    &check(condition),
                    &table_quoted(),
                    &DIALECT,
                    &CODEGEN,
                    &table_ref()
                )
                .is_err(),
                "{condition} must be rejected"
            );
        }

        for condition in [
            "price > 0 AND qty >= 1",
            "status IN ('a','b')",
            "length(name) > 2",
            "note <> 'a), b'",
        ] {
            let statements = build_alter_op_sql(
                &check(condition),
                &table_quoted(),
                &DIALECT,
                &CODEGEN,
                &table_ref(),
            )
            .unwrap_or_else(|error| panic!("{condition} must be accepted: {error}"));
            assert!(
                statements
                    .iter()
                    .any(|sql| sql.contains(&format!("CHECK ({condition})"))),
                "{statements:?}"
            );
        }
    }

    /// The default dialect with the identifier and column rules of SQLite
    /// (typeless columns) or SQL Server (`[bracket]` identifiers).
    struct RulesDialect {
        brackets: bool,
        typeless: bool,
    }

    impl SqlDialect for RulesDialect {
        fn quote_identifier(&self, name: &str) -> String {
            DIALECT.quote_identifier(name)
        }

        fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
            DIALECT.qualified_table(schema, table)
        }

        fn value_to_literal(&self, value: &dbflux_core::Value) -> String {
            DIALECT.value_to_literal(value)
        }

        fn escape_string(&self, text: &str) -> String {
            DIALECT.escape_string(text)
        }

        fn placeholder_style(&self) -> dbflux_core::PlaceholderStyle {
            DIALECT.placeholder_style()
        }

        fn bracket_quoted_identifiers(&self) -> bool {
            self.brackets
        }

        fn allows_typeless_columns(&self) -> bool {
            self.typeless
        }
    }

    const TYPELESS: RulesDialect = RulesDialect {
        brackets: false,
        typeless: true,
    };
    const BRACKETS: RulesDialect = RulesDialect {
        brackets: true,
        typeless: false,
    };

    fn add_column_op(definition: serde_json::Value) -> AlterOperation {
        AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("c".to_string()),
            definition: Some(definition),
        }
    }

    #[test]
    fn add_column_keeps_an_explicitly_empty_type_only_where_columns_can_be_typeless() {
        let build = |definition: serde_json::Value, dialect: &dyn SqlDialect| {
            build_alter_op_sql(
                &add_column_op(definition),
                &table_quoted(),
                dialect,
                &CODEGEN,
                &table_ref(),
            )
        };

        let typeless = build(serde_json::json!({ "type": "" }), &TYPELESS)
            .expect("an explicit empty type must reach the generator");
        assert_eq!(typeless.len(), 1);
        assert!(!typeless[0].contains("TEXT"), "{typeless:?}");

        let omitted = build(serde_json::json!({}), &TYPELESS).expect("an omitted type is TEXT");
        assert!(omitted[0].contains("TEXT"), "{omitted:?}");

        for definition in [
            serde_json::json!({ "type": "   " }),
            serde_json::json!({ "type": "\n" }),
            serde_json::json!({ "type": ", DROP COLUMN x" }),
        ] {
            assert!(
                build(definition.clone(), &TYPELESS).is_err(),
                "{definition}"
            );
        }

        let rejection = build(serde_json::json!({ "type": "" }), &DIALECT)
            .expect_err("a dialect without typeless columns still needs a type");
        assert!(rejection.contains("type name is required"), "{rejection}");
    }

    #[test]
    fn create_table_column_types_allow_an_empty_type_only_on_typeless_dialects() {
        let column = |type_name: &str| crate::tools::ColumnDef {
            name: "c".to_string(),
            r#type: type_name.to_string(),
            nullable: None,
            primary_key: None,
            auto_increment: None,
            default: None,
            references: None,
        };

        assert!(validate_column_types(&[column("")], &TYPELESS).is_ok());
        assert!(validate_column_types(&[column("")], &DIALECT).is_err());
        assert!(validate_column_types(&[column("  ")], &TYPELESS).is_err());
        assert!(validate_column_types(&[column("text"), column("")], &TYPELESS).is_ok());
    }

    #[test]
    fn bracket_quoted_alias_types_pass_both_mcp_gates_on_sql_server_only() {
        let column = |type_name: &str| crate::tools::ColumnDef {
            name: "c".to_string(),
            r#type: type_name.to_string(),
            nullable: None,
            primary_key: None,
            auto_increment: None,
            default: None,
            references: None,
        };

        assert!(validate_column_types(&[column("[dbo].[Order Code]")], &BRACKETS).is_ok());
        assert!(validate_column_types(&[column("[dbo].[Order Code]")], &DIALECT).is_err());
        assert!(
            validate_column_types(&[column("[dbo].[Order Code], DROP COLUMN x")], &BRACKETS)
                .is_err()
        );

        for (action, type_name, accepted) in [
            ("ADD_COLUMN", "[dbo].[Order Code]", true),
            ("ALTER_COLUMN", "[dbo].[Order Code]", true),
            ("ADD_COLUMN", "[dbo].[Order Code] DROP COLUMN x", false),
            ("ALTER_COLUMN", "[x], DROP COLUMN y", false),
        ] {
            let op = AlterOperation {
                action: action.to_string(),
                column: Some("c".to_string()),
                definition: Some(serde_json::json!({ "type": type_name })),
            };
            let result =
                build_alter_op_sql(&op, &table_quoted(), &BRACKETS, &CODEGEN, &table_ref());
            assert_eq!(result.is_ok(), accepted, "{action} {type_name}: {result:?}");
        }
    }

    #[test]
    fn build_alter_op_sql_check_condition_rejects_hash_comments_and_reads_array_constructors() {
        let check = |condition: &str| AlterOperation {
            action: "ADD_CONSTRAINT".to_string(),
            column: None,
            definition: Some(serde_json::json!({
                "name": "c1",
                "type": "CHECK",
                "condition": condition,
            })),
        };
        let build = |condition: &str| {
            build_alter_op_sql(
                &check(condition),
                &table_quoted(),
                &DIALECT,
                &CODEGEN,
                &table_ref(),
            )
        };

        let rejection = build("1 #\n((\n), DROP COLUMN x # )")
            .expect_err("a MySQL hash comment must not hide parentheses");
        assert!(rejection.contains("hash"), "{rejection}");

        assert!(build("ARRAY[a, b] IS NOT NULL").is_ok());
        assert!(build("note <> 'a#b'").is_ok());
        assert!(build("ARRAY[a, b]), DROP COLUMN x, ADD CHECK (true").is_err());
        assert!(build("a, b").is_err());
    }

    #[test]
    fn build_alter_op_sql_add_column_returns_single_stmt() {
        let op = AlterOperation {
            action: "ADD_COLUMN".to_string(),
            column: Some("new_col".to_string()),
            definition: Some(serde_json::json!({"type": "TEXT"})),
        };

        let stmts = build_alter_op_sql(&op, &table_quoted(), &DIALECT, &CODEGEN, &table_ref())
            .expect("ADD_COLUMN should succeed");

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ADD COLUMN"));
        assert!(stmts[0].contains("new_col"));
    }
}
