use std::collections::{BTreeSet, HashMap};
use std::net::IpAddr;
use std::sync::LazyLock;
use std::sync::{Arc, Mutex, PoisonError, RwLock, TryLockError};
use std::time::Instant;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use dbflux_core::OffRuntimeDrop;
use dbflux_core::ServerNotice;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    ActiveQuery, AddColumnRequest, AddEnumValueRequest, AddForeignKeyRequest, AlterColumnRequest,
    CodeGenCapabilities, CodeGenScope, CodeGenerator, CodeGeneratorInfo, ColumnInfo, ColumnKind,
    ColumnMeta, Connection, ConnectionErrorFormatter, ConnectionExt, ConnectionProfile,
    ConstraintInfo, ConstraintKind, CreateIndexRequest, CreateTypeRequest, CrudResult,
    CustomTypeInfo, CustomTypeKind, DatabaseCategory, DatabaseInfo, DbConfig, DbDriver, DbError,
    DbKind, DbSchemaInfo, DdlCapabilities, DdlRejection, DefaultSpec, DeploymentClass,
    DescribeRequest, DocumentConnection, DriverCapabilities, DriverFormDef, DriverLimits,
    DriverMetadata, DropColumnRequest, DropForeignKeyRequest, DropIndexRequest, DropTypeRequest,
    ErrorLocation, ExecutionSourceContext, ExplainRequest, FieldExportTransform, ForeignKeyBuilder,
    ForeignKeyInfo, FormFieldKind, FormSection, FormTab, FormValues, FormattedError, Icon,
    IndexData, IndexInfo, InstanceCatalog, IsolationLevel, KeyValueConnection, LocalAccess,
    MutationCapabilities, PaginationStyle, PlaceholderStyle, QueryCancelHandle, QueryCapabilities,
    QueryErrorFormatter, QueryGenerator, QueryHandle, QueryLanguage, QueryRequest, QueryResult,
    ReindexRequest, RelationalConnection, RelationalSchema, RenameColumnRequest, RoutineInfo,
    RoutineKind, Row, RowDelete, RowInsert, RowPatch, SchemaColumnInfo, SchemaFeatures,
    SchemaForeignKeyBuilder, SchemaForeignKeyInfo, SchemaIndexInfo, SchemaLoadingStrategy,
    SchemaSnapshot, SemanticPlan, SemanticPlanKind, SemanticRequest, SortDirection, SqlDialect,
    SqlMutationGenerator, SqlQueryBuilder, SshTunnelConfig, SyntaxInfo, TableInfo,
    TransactionCapabilities, TransactionStateNote, TransferFamily, TypeDefinition, Value, ViewInfo,
    WhereOperator, field_password, field_required, field_use_uri, generate_create_table,
    generate_delete_template, generate_drop_table, generate_insert_template, generate_select_star,
    generate_truncate, generate_update_template, render_semantic_filter_sql, sanitize_uri, ssh_tab,
    strip_leading_comments, validate_column_type, validate_ddl_fragment, when_checked,
    when_unchecked, with_default, with_help,
};
use dbflux_core::{
    AddCheckRequest, AddPrimaryKeyRequest, AddUniqueRequest, DropNamedConstraintRequest,
    DropPrimaryKeyRequest, validate_check_condition, validate_constraint_columns,
};
use dbflux_core::{
    StatementLocator, char_position_to_byte_offset, decode_uri_component, split_uri_host_port,
    uri_host,
};
use dbflux_ssh::{OpenedSshTunnel, SshTunnel};
use half::f16;
use postgres::types::{Date as PgDate, FromSql, Kind, Timestamp as PgTimestamp, Type};
use postgres::{
    CancelToken as PgCancelToken, Client, NoTls, SimpleQueryMessage,
    fallible_iterator::FallibleIterator,
};
use postgres_native_tls::MakeTlsConnector;

mod connect_limit;
#[cfg(feature = "aws")]
mod rds_iam;
mod rds_iam_profile;
use rds_iam_profile::{RdsIam, RdsIamEndpoint, uses_rds_iam};
mod selected_schema;
mod supabase;
mod transport;

use self::selected_schema::SelectedSchemaSession;
use crate::tls::egress::{
    EgressTlsPolicy, enforce_postgres_uri_form, enforce_stack_ssl_mode, enforce_verified_tls,
    host_key_pin_from_profile,
};
use crate::tls::{PgTlsFiles, TlsVerification, build_tls_connector, take_uri_tls_files};

pub use supabase::{SUPABASE_FORM, SUPABASE_METADATA, SupabaseDriver, TRANSACTION_POOLER_PORT};

/// `connection_settings` keys the headless/daemon path sets to opt a profile
/// into hardened egress TLS (C1'). Re-exported so the daemon references the
/// exact keys instead of restating them.
pub use crate::tls::egress::{
    SSH_HOST_KEY_PIN_SETTING, STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING,
};
use serde_json::Value as JsonValue;
use uuid::Uuid;

/// PostgreSQL driver metadata.
pub static METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "postgres".into(),
    display_name: "PostgreSQL".into(),
    description: "Advanced open-source relational database".into(),
    category: DatabaseCategory::Relational,
    transfer_family: TransferFamily::Sql,
    deployment_class: Some(DeploymentClass::SelfHosted),
    query_language: QueryLanguage::Sql,
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::RELATIONAL_BASE.bits()
            | DriverCapabilities::NATIVE_CONSOLE.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits()
            | DriverCapabilities::SCHEMAS.bits()
            | DriverCapabilities::SSH_TUNNEL.bits()
            | DriverCapabilities::PROVIDED_STREAM.bits()
            | DriverCapabilities::SSL.bits()
            | DriverCapabilities::AUTHENTICATION.bits()
            | DriverCapabilities::FOREIGN_KEYS.bits()
            | DriverCapabilities::CHECK_CONSTRAINTS.bits()
            | DriverCapabilities::UNIQUE_CONSTRAINTS.bits()
            | DriverCapabilities::CUSTOM_TYPES.bits()
            | DriverCapabilities::RETURNING.bits()
            | DriverCapabilities::TRANSACTIONAL_DDL.bits()
            | DriverCapabilities::ROUTINES.bits()
            | DriverCapabilities::MULTI_STATEMENT.bits()
            | DriverCapabilities::INSTANCE_METRICS.bits()
            | DriverCapabilities::INSTANCE_INSPECTOR.bits()
            | DriverCapabilities::CHART_AUTHORING.bits()
            | DriverCapabilities::BULK_INSERT.bits()
            | DriverCapabilities::TRUNCATE_TABLE.bits()
            | DriverCapabilities::DISABLE_FK_CHECKS.bits(),
    ),
    default_port: Some(5432),
    uri_scheme: "postgresql".into(),
    icon: Icon::Postgres,
    syntax: Some(SyntaxInfo {
        identifier_quote: '"',
        string_quote: '\'',
        placeholder_style: PlaceholderStyle::DollarNumber,
        supports_schemas: true,
        default_schema: Some("public".to_string()),
        case_sensitive_identifiers: true,
        misreads_unknown_quoted_identifiers: false,
    }),
    query: Some(QueryCapabilities {
        pagination: vec![PaginationStyle::Offset],
        where_operators: vec![
            WhereOperator::Eq,
            WhereOperator::Ne,
            WhereOperator::Gt,
            WhereOperator::Gte,
            WhereOperator::Lt,
            WhereOperator::Lte,
            WhereOperator::Like,
            WhereOperator::ILike,
            WhereOperator::Regex,
            WhereOperator::Null,
            WhereOperator::In,
            WhereOperator::NotIn,
            WhereOperator::Contains,
            WhereOperator::Overlap,
            WhereOperator::ContainsAll,
            WhereOperator::ContainsAny,
            WhereOperator::Size,
            WhereOperator::And,
            WhereOperator::Or,
            WhereOperator::Not,
        ],
        supports_order_by: true,
        order_by_mode: dbflux_core::OrderByMode::AnyColumns,
        supports_group_by: true,
        supports_having: true,
        supports_distinct: true,
        supports_limit: true,
        supports_offset: true,
        supports_joins: true,
        supports_subqueries: true,
        supports_union: true,
        supports_intersect: true,
        supports_except: true,
        supports_case_expressions: true,
        supports_window_functions: true,
        supports_ctes: true,
        supports_explain: true,
        supports_explain_analyze: true,
        max_query_parameters: 32767,
        max_order_by_columns: 0,
        max_group_by_columns: 0,
    }),
    mutation: Some(MutationCapabilities {
        supports_insert: true,
        supports_update: true,
        supports_delete: true,
        supports_upsert: true,
        supports_returning: true,
        supports_batch: true,
        supports_bulk_update: true,
        supports_bulk_delete: true,
        max_insert_values: 0,
    }),
    ddl: Some(DdlCapabilities {
        supports_create_database: true,
        supports_drop_database: true,
        supports_create_table: true,
        supports_drop_table: true,
        supports_alter_table: true,
        supports_create_index: true,
        supports_drop_index: true,
        supports_create_view: true,
        supports_drop_view: true,
        supports_create_trigger: false,
        supports_drop_trigger: false,
        transactional_ddl: true,
        supports_add_column: true,
        supports_drop_column: true,
        supports_rename_column: true,
        supports_alter_column: true,
        supports_add_constraint: true,
        supports_drop_constraint: true,
    }),
    transactions: Some(TransactionCapabilities {
        supports_transactions: true,
        supported_isolation_levels: vec![
            IsolationLevel::ReadCommitted,
            IsolationLevel::RepeatableRead,
            IsolationLevel::Serializable,
        ],
        default_isolation_level: Some(IsolationLevel::ReadCommitted),
        supports_savepoints: true,
        supports_nested_transactions: true,
        supports_read_only: true,
        supports_deferrable: false,
    }),
    limits: Some(DriverLimits {
        max_query_length: 0,
        max_parameters: 32767,
        max_result_rows: 0,
        max_connections: 0,
        max_nested_subqueries: 16,
        max_identifier_length: 63,
        max_columns: 250,
        max_indexes_per_table: 32,
        max_bulk_insert_rows: 0,
    }),
    ssl_modes: Some(&[
        dbflux_core::SslModeOption {
            id: "disable",
            label: "disable",
            verifies: dbflux_core::ServerVerification::Unencrypted,
        },
        dbflux_core::SslModeOption {
            id: "allow",
            label: "allow",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "prefer",
            label: "prefer",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "require",
            label: "require",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "verify-ca",
            label: "verify-ca",
            verifies: dbflux_core::ServerVerification::Certificate,
        },
        dbflux_core::SslModeOption {
            id: "verify-full",
            label: "verify-full",
            verifies: dbflux_core::ServerVerification::CertificateAndHost,
        },
    ]),
    ssl_cert_fields: Some(dbflux_core::SslCertFields {
        root_cert: true,
        client_cert: true,
    }),
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: None,
});

/// PostgreSQL SQL dialect implementation.
pub struct PostgresDialect;

impl SqlDialect for PostgresDialect {
    fn type_value_expressions(&self, type_name: &str) -> Vec<&'static str> {
        use dbflux_core::TypeFamily;

        match dbflux_core::type_family(type_name) {
            Some(TypeFamily::Timestamp) => vec!["now()", "CURRENT_TIMESTAMP"],
            Some(TypeFamily::Date) => vec!["CURRENT_DATE"],
            Some(TypeFamily::Time) => vec!["CURRENT_TIME"],
            Some(TypeFamily::Boolean) => vec!["TRUE", "FALSE"],
            Some(TypeFamily::Numeric) => vec!["0"],
            Some(TypeFamily::Text) => vec!["''"],
            Some(TypeFamily::Uuid) => vec!["gen_random_uuid()"],
            None => Vec::new(),
        }
    }

    fn quote_identifier(&self, name: &str) -> String {
        pg_quote_ident(name)
    }

    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
        pg_qualified_name(schema, table)
    }

    fn value_to_literal(&self, value: &Value) -> String {
        value_to_pg_literal(value)
    }

    fn value_to_literal_typed(&self, value: &Value, col_type: Option<&str>) -> String {
        value_to_pg_literal_typed(value, col_type)
    }

    fn escape_string(&self, s: &str) -> String {
        pg_escape_string(s)
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::DollarNumber
    }

    fn supports_returning(&self) -> bool {
        true
    }

    fn mutation_target_alias(&self) -> dbflux_core::MutationTargetAlias {
        dbflux_core::MutationTargetAlias::Accepted
    }

    fn supports_drop_cascade(&self) -> bool {
        true
    }

    fn comparison_column_expr(&self, col_name: &str, col_type: &str) -> String {
        if needs_postgres_text_comparison_cast(col_type) {
            format!("({})::text", col_name)
        } else {
            col_name.to_string()
        }
    }

    fn json_filter_expr(&self, col_name: &str, op: &str, literal: &str, col_type: &str) -> String {
        if col_type.contains("json") {
            format!("({})::jsonb {} ({})", col_name, op, literal)
        } else {
            format!("{} {} {}", col_name, op, literal)
        }
    }

    fn build_upsert_statement(
        &self,
        schema: Option<&str>,
        table: &str,
        assignments: &[dbflux_core::ColumnAssignment],
        conflict_columns: &[String],
        update_assignments: &[dbflux_core::ColumnAssignment],
    ) -> Option<String> {
        if assignments.is_empty() || conflict_columns.is_empty() {
            return None;
        }

        let table = self.qualified_table(schema, table);
        let columns = assignments
            .iter()
            .map(|a| self.quote_identifier(&a.name))
            .collect::<Vec<_>>()
            .join(", ");
        let values = assignments
            .iter()
            .map(|a| self.assignment_to_sql(a))
            .collect::<Vec<_>>()
            .join(", ");
        let conflict_columns = conflict_columns
            .iter()
            .map(|column| self.quote_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");

        if update_assignments.is_empty() {
            return Some(format!(
                "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING",
                table, columns, values, conflict_columns
            ));
        }

        let update_clause = update_assignments
            .iter()
            .map(|a| {
                format!(
                    "{} = {}",
                    self.quote_identifier(&a.name),
                    self.assignment_to_sql(a)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");

        Some(format!(
            "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}",
            table, columns, values, conflict_columns, update_clause
        ))
    }
}

pub(crate) static POSTGRES_DIALECT: PostgresDialect = PostgresDialect;

// =============================================================================
// PostgreSQL Code Generator
// =============================================================================

pub struct PostgresCodeGenerator;

static POSTGRES_CODE_GENERATOR: PostgresCodeGenerator = PostgresCodeGenerator;

impl PostgresCodeGenerator {
    fn quote(&self, name: &str) -> String {
        POSTGRES_DIALECT.quote_identifier(name)
    }

    fn qualified(&self, schema: Option<&str>, name: &str) -> String {
        POSTGRES_DIALECT.qualified_table(schema, name)
    }

    fn quote_list(&self, columns: &[String]) -> String {
        columns
            .iter()
            .map(|column| self.quote(column))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl CodeGenerator for PostgresCodeGenerator {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::POSTGRES_FULL
            | CodeGenCapabilities::ADD_COLUMN
            | CodeGenCapabilities::DROP_COLUMN
            | CodeGenCapabilities::ALTER_COLUMN
            | CodeGenCapabilities::RENAME_COLUMN
            | CodeGenCapabilities::CONSTRAINTS
    }

    fn generate_create_index(&self, req: &CreateIndexRequest) -> Option<String> {
        let unique = if req.unique { "UNIQUE " } else { "" };
        let table = self.qualified(req.schema_name, req.table_name);
        let cols = req
            .columns
            .iter()
            .map(|c| self.quote(c))
            .collect::<Vec<_>>()
            .join(", ");

        Some(format!(
            "CREATE {}INDEX {} ON {} ({});",
            unique,
            self.quote(req.index_name),
            table,
            cols
        ))
    }

    fn generate_drop_index(&self, req: &DropIndexRequest) -> Option<String> {
        let index = self.qualified(req.schema_name, req.index_name);
        Some(format!("DROP INDEX {};", index))
    }

    fn generate_reindex(&self, req: &ReindexRequest) -> Option<String> {
        let index = self.qualified(req.schema_name, req.index_name);
        Some(format!("REINDEX INDEX {};", index))
    }

    fn generate_add_foreign_key(&self, req: &AddForeignKeyRequest) -> Option<String> {
        let table = self.qualified(req.schema_name, req.table_name);
        let ref_table = self.qualified(req.ref_schema, req.ref_table);
        let cols = req
            .columns
            .iter()
            .map(|c| self.quote(c))
            .collect::<Vec<_>>()
            .join(", ");
        let ref_cols = req
            .ref_columns
            .iter()
            .map(|c| self.quote(c))
            .collect::<Vec<_>>()
            .join(", ");

        let mut sql = format!(
            "ALTER TABLE {}\n    ADD CONSTRAINT {}\n    FOREIGN KEY ({})\n    REFERENCES {} ({})",
            table,
            self.quote(req.constraint_name),
            cols,
            ref_table,
            ref_cols
        );

        if let Some(on_delete) = req.on_delete {
            sql.push_str(&format!("\n    ON DELETE {}", on_delete));
        }
        if let Some(on_update) = req.on_update {
            sql.push_str(&format!("\n    ON UPDATE {}", on_update));
        }
        sql.push(';');

        Some(sql)
    }

    fn generate_drop_foreign_key(&self, req: &DropForeignKeyRequest) -> Option<String> {
        let table = self.qualified(req.schema_name, req.table_name);
        Some(format!(
            "ALTER TABLE {} DROP CONSTRAINT {};",
            table,
            self.quote(req.constraint_name)
        ))
    }

    fn generate_create_type(&self, req: &CreateTypeRequest) -> Option<String> {
        let type_name = self.qualified(req.schema_name, req.type_name);

        match &req.definition {
            TypeDefinition::Enum { values } => {
                if values.is_empty() {
                    return None;
                }

                let vals = values
                    .iter()
                    .map(|v| format!("'{}'", POSTGRES_DIALECT.escape_string(v)))
                    .collect::<Vec<_>>()
                    .join(", ");

                Some(format!("CREATE TYPE {} AS ENUM ({});", type_name, vals))
            }

            TypeDefinition::Domain { base_type } => {
                if !is_safe_postgres_type_expression(base_type) {
                    return None;
                }

                Some(format!("CREATE DOMAIN {} AS {};", type_name, base_type))
            }

            TypeDefinition::Composite { attributes } => {
                if attributes.is_empty() {
                    return None;
                }

                let fields = attributes
                    .iter()
                    .map(|attribute| {
                        if !is_safe_postgres_type_expression(&attribute.type_name) {
                            return None;
                        }

                        Some(format!(
                            "    {} {}",
                            self.quote(&attribute.name),
                            attribute.type_name
                        ))
                    })
                    .collect::<Option<Vec<_>>>()?
                    .join(",\n");

                Some(format!("CREATE TYPE {} AS (\n{}\n);", type_name, fields))
            }
        }
    }

    fn generate_drop_type(&self, req: &DropTypeRequest) -> Option<String> {
        let type_name = self.qualified(req.schema_name, req.type_name);
        Some(format!("DROP TYPE {};", type_name))
    }

    fn generate_add_enum_value(&self, req: &AddEnumValueRequest) -> Option<String> {
        let type_name = self.qualified(req.schema_name, req.type_name);
        Some(format!(
            "ALTER TYPE {} ADD VALUE '{}';",
            type_name, req.new_value
        ))
    }

    fn generate_add_column(&self, req: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
        validate_column_type(req.type_name, "column type")?;
        if let Some(default) = req.default {
            validate_ddl_fragment(default, "column default")?;
        }

        let table = self.qualified(req.schema_name, req.table_name);
        let mut sql = format!(
            "ALTER TABLE {} ADD COLUMN {} {}",
            table,
            self.quote(req.column_name),
            req.type_name
        );

        if !req.nullable {
            sql.push_str(" NOT NULL");
        }
        if let Some(default) = req.default {
            sql.push_str(&format!(" DEFAULT {}", default));
        }
        sql.push(';');

        Ok(vec![sql])
    }

    fn generate_drop_column(&self, req: &DropColumnRequest) -> Result<Vec<String>, DdlRejection> {
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} DROP COLUMN {};",
            table,
            self.quote(req.column_name)
        )])
    }

    fn generate_rename_column(
        &self,
        req: &RenameColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {};",
            table,
            self.quote(req.from_column),
            self.quote(req.to_column)
        )])
    }

    fn generate_add_primary_key(
        &self,
        req: &AddPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        validate_constraint_columns(req.columns, "primary key")?;
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} ADD PRIMARY KEY ({});",
            table,
            self.quote_list(req.columns)
        )])
    }

    fn generate_drop_primary_key(
        &self,
        req: &DropPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        let name = req.constraint_name.ok_or_else(|| DdlRejection {
            reason: "cannot drop the primary key: its constraint name was not introspected, and this driver must name the constraint to drop it".to_string(),
            followup: None,
        })?;
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} DROP CONSTRAINT {};",
            table,
            self.quote(name)
        )])
    }

    fn generate_add_unique(&self, req: &AddUniqueRequest) -> Result<Vec<String>, DdlRejection> {
        validate_constraint_columns(req.columns, "unique constraint")?;
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} ADD CONSTRAINT {} UNIQUE ({});",
            table,
            self.quote(req.constraint_name),
            self.quote_list(req.columns)
        )])
    }

    fn generate_drop_unique(
        &self,
        req: &DropNamedConstraintRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} DROP CONSTRAINT {};",
            table,
            self.quote(req.constraint_name)
        )])
    }

    fn generate_add_check(&self, req: &AddCheckRequest) -> Result<Vec<String>, DdlRejection> {
        validate_check_condition(req.expression, "check condition", false)?;
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} ADD CONSTRAINT {} CHECK ({});",
            table,
            self.quote(req.constraint_name),
            req.expression
        )])
    }

    fn generate_drop_check(
        &self,
        req: &DropNamedConstraintRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!(
            "ALTER TABLE {} DROP CONSTRAINT {};",
            table,
            self.quote(req.constraint_name)
        )])
    }

    fn generate_alter_column(&self, req: &AlterColumnRequest) -> Result<Vec<String>, DdlRejection> {
        if let Some(new_type) = req.new_type {
            validate_column_type(new_type, "column type")?;
        }
        if let Some(DefaultSpec::Set(value)) = req.default {
            validate_ddl_fragment(value, "column default")?;
        }

        let table = self.qualified(req.schema_name, req.table_name);
        let column = self.quote(req.column_name);
        let mut statements = Vec::new();

        if let Some(new_type) = req.new_type {
            statements.push(format!(
                "ALTER TABLE {} ALTER COLUMN {} TYPE {};",
                table, column, new_type
            ));
        }

        if let Some(nullable) = req.nullable {
            let clause = if nullable {
                "DROP NOT NULL"
            } else {
                "SET NOT NULL"
            };
            statements.push(format!(
                "ALTER TABLE {} ALTER COLUMN {} {};",
                table, column, clause
            ));
        }

        match req.default {
            Some(DefaultSpec::Drop) => {
                statements.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT;",
                    table, column
                ));
            }
            Some(DefaultSpec::Set(value)) => {
                statements.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {};",
                    table, column, value
                ));
            }
            None => {}
        }

        if statements.is_empty() {
            return Err(DdlRejection {
                reason: "ALTER COLUMN requires at least one of: type, nullable, default"
                    .to_string(),
                followup: None,
            });
        }

        Ok(statements)
    }
}

// =============================================================================

pub static POSTGRES_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![
        FormTab {
            id: "main".into(),
            label: "Main".into(),
            sections: vec![
                FormSection {
                    title: "Server".into(),
                    icon: Some(dbflux_core::FormSectionIcon::Server),
                    fields: vec![
                        field_use_uri(),
                        when_checked(
                            field_required(
                                "uri",
                                "Connection URI",
                                FormFieldKind::Text,
                                "postgresql://user:pass@localhost:5432/db",
                            ),
                            "use_uri",
                        ),
                        when_unchecked(
                            with_default(
                                field_required("host", "Host", FormFieldKind::Text, "localhost"),
                                "localhost",
                            ),
                            "use_uri",
                        ),
                        when_unchecked(
                            with_default(
                                field_required("port", "Port", FormFieldKind::Number, "5432"),
                                "5432",
                            ),
                            "use_uri",
                        ),
                        when_unchecked(
                            with_default(
                                field_required(
                                    "database",
                                    "Database",
                                    FormFieldKind::Text,
                                    "postgres",
                                ),
                                "postgres",
                            ),
                            "use_uri",
                        ),
                    ],
                },
                FormSection {
                    title: "Authentication".into(),
                    icon: Some(dbflux_core::FormSectionIcon::Authentication),
                    fields: vec![
                        when_unchecked(
                            with_default(
                                field_required("user", "User", FormFieldKind::Text, "postgres"),
                                "postgres",
                            ),
                            "use_uri",
                        ),
                        with_help(
                            dbflux_core::field(
                                "rds_iam",
                                "AWS RDS IAM",
                                FormFieldKind::Checkbox,
                                "",
                            ),
                            "Use the AWS auth profile selected under Access, or the SDK credential chain. Requires verified TLS.",
                        ),
                        field_password(),
                    ],
                },
            ],
        },
        ssh_tab(),
    ],
});

pub struct PostgresDriver;

impl PostgresDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for PostgresDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DbDriver for PostgresDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, transport::preflight)
    }

    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn metadata(&self) -> &DriverMetadata {
        &METADATA
    }

    fn picker_rank(&self) -> u16 {
        0
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "builtin:postgres".into()
    }

    fn generated_password(
        &self,
        profile: &ConnectionProfile,
    ) -> Option<&'static dyn dbflux_core::GeneratedPassword> {
        uses_rds_iam(profile).then_some(&RdsIam)
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let connection = self.open_connection(profile, password, ssh_secret)?;
        Ok(Box::new(connection))
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let connection = transport::connect(profile, password, transport)?;
        Ok(Box::new(connection))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let conn = self.connect_with_secrets(profile, None, None)?;
        conn.ping()
    }

    fn uri_only_options(&self, values: &FormValues) -> Vec<&'static str> {
        let Some(uri) = values.get("uri") else {
            return Vec::new();
        };
        if !RdsIamEndpoint::requested_in_uri(uri)
            && values.get("rds_iam").is_none_or(|v| v != "true")
        {
            return Vec::new();
        }
        let Some((_, query)) = uri.split_once('?') else {
            return Vec::new();
        };
        ["awsProfile", "awsRegion", "sslrootcert"]
            .into_iter()
            .filter(|option| {
                url::form_urlencoded::parse(query.as_bytes())
                    .any(|(key, _)| key.eq_ignore_ascii_case(option))
            })
            .collect()
    }

    fn connection_form_flags(&self) -> &'static [&'static str] {
        &["rds_iam"]
    }

    fn update_uri_flag(&self, uri: &str, flag: &str, checked: bool) -> Option<String> {
        if flag != "rds_iam" {
            return None;
        }
        RdsIamEndpoint::update_uri_marker(uri, checked)
    }

    fn form_definition(&self) -> &DriverFormDef {
        &POSTGRES_FORM
    }

    fn imported_local_access(&self, values: &FormValues) -> Vec<(&'static str, LocalAccess)> {
        let mut access = Vec::new();

        if values.get("rds_iam").is_some_and(|v| v == "true") {
            access.push(("rds_iam", LocalAccess::MachineCredentials));
        }
        if values
            .get("uri")
            .is_some_and(|uri| RdsIamEndpoint::requested_in_uri(uri))
        {
            access.push(("uri", LocalAccess::MachineCredentials));
        }

        access
    }

    fn export_field_transform(&self, field_id: &str, values: &FormValues) -> FieldExportTransform {
        if field_id != "uri" {
            return FieldExportTransform::None;
        }

        let use_uri = values.get("use_uri").map(|s| s == "true").unwrap_or(false);
        if !use_uri {
            return FieldExportTransform::None;
        }

        let uri = match values.get("uri") {
            Some(u) if !u.is_empty() => u.as_str(),
            _ => return FieldExportTransform::None,
        };

        split_postgres_uri_secret(uri)
    }

    fn new_connection_ssl_mode(&self) -> Option<&'static str> {
        Some("prefer")
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let use_uri = values.get("use_uri").map(|s| s == "true").unwrap_or(false);
        let uri = values.get("uri").filter(|s| !s.is_empty()).cloned();

        if use_uri {
            if uri.is_none() {
                return Err(DbError::InvalidProfile(
                    "Connection URI is required when using URI mode".to_string(),
                ));
            }

            if let Some(uri) = uri.as_deref()
                && (RdsIamEndpoint::requested_in_uri(uri)
                    || values.get("rds_iam").is_some_and(|v| v == "true"))
            {
                RdsIamEndpoint::parse_uri(uri)?;
            }

            return Ok(DbConfig::Postgres {
                use_uri: true,
                uri,
                host: String::new(),
                port: 5432,
                user: String::new(),
                database: String::new(),
                ssl_mode: Some("prefer".to_string()),
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            });
        }

        let host = values
            .get("host")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("Host is required".to_string()))?
            .clone();

        let port: u16 = values
            .get("port")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("Port is required".to_string()))?
            .parse()
            .map_err(|_| DbError::InvalidProfile("Invalid port number".to_string()))?;

        let user = values
            .get("user")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("User is required".to_string()))?
            .clone();

        let database = values
            .get("database")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("Database is required".to_string()))?
            .clone();

        Ok(DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host,
            port,
            user,
            database,
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let mut values = HashMap::new();

        if let DbConfig::Postgres {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            ..
        } = config
        {
            values.insert(
                "use_uri".to_string(),
                if *use_uri { "true" } else { "" }.to_string(),
            );
            if *use_uri && uri.as_deref().is_some_and(RdsIamEndpoint::requested_in_uri) {
                values.insert("rds_iam".into(), "true".into());
            }
            values.insert("uri".to_string(), uri.clone().unwrap_or_default());
            values.insert("host".to_string(), host.clone());
            values.insert("port".to_string(), port.to_string());
            values.insert("user".to_string(), user.clone());
            values.insert("database".to_string(), database.clone());
        }

        values
    }

    fn build_uri(&self, values: &FormValues, password: &str) -> Option<String> {
        let host = values.get("host").map(|s| s.as_str()).unwrap_or("");
        let port = values.get("port").map(|s| s.as_str()).unwrap_or("5432");
        let user = values.get("user").map(|s| s.as_str()).unwrap_or("");
        let database = values.get("database").map(|s| s.as_str()).unwrap_or("");
        let rds_iam = values.get("rds_iam").is_some_and(|v| v == "true");

        let credentials = if !user.is_empty() {
            if !rds_iam && !password.is_empty() {
                format!(
                    "{}:{}@",
                    urlencoding::encode(user),
                    urlencoding::encode(password)
                )
            } else {
                format!("{}@", urlencoding::encode(user))
            }
        } else {
            String::new()
        };

        let mut uri = format!(
            "postgresql://{}{}:{}/{}",
            credentials,
            uri_host(host),
            port,
            urlencoding::encode(database)
        );
        if rds_iam {
            uri.push('?');
            uri.push_str(RdsIamEndpoint::URI_MARKER);
        }
        Some(uri)
    }

    fn with_database(&self, config: &DbConfig, database: &str) -> Option<DbConfig> {
        match config {
            DbConfig::Postgres {
                use_uri,
                uri,
                host,
                port,
                user,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => Some(DbConfig::Postgres {
                use_uri: *use_uri,
                uri: uri
                    .as_deref()
                    .map(|uri| connection_string_with_database(uri, database)),
                host: host.clone(),
                port: *port,
                user: user.clone(),
                database: database.to_string(),
                ssl_mode: ssl_mode.clone(),
                ssl_root_cert_path: ssl_root_cert_path.clone(),
                ssl_client_cert_path: ssl_client_cert_path.clone(),
                ssl_client_key_path: ssl_client_key_path.clone(),
                ssh_tunnel: ssh_tunnel.clone(),
                ssh_tunnel_profile_id: *ssh_tunnel_profile_id,
            }),
            _ => None,
        }
    }

    fn parse_uri(&self, uri: &str) -> Option<FormValues> {
        let stripped = uri
            .strip_prefix("postgresql://")
            .or_else(|| uri.strip_prefix("postgres://"))?;

        let mut values = HashMap::new();
        values.insert(
            "rds_iam".into(),
            RdsIamEndpoint::requested_in_uri(uri).to_string(),
        );
        let (credentials, host_part) = if let Some(at_pos) = stripped.rfind('@') {
            (&stripped[..at_pos], &stripped[at_pos + 1..])
        } else {
            ("", stripped)
        };

        if !credentials.is_empty() {
            if let Some(colon) = credentials.find(':') {
                let user = urlencoding::decode(&credentials[..colon])
                    .unwrap_or_default()
                    .into_owned();
                values.insert("user".to_string(), user);
                let password = decode_uri_component(&credentials[colon + 1..]);
                if !password.is_empty() {
                    values.insert("password".to_string(), password);
                }
            } else {
                let user = urlencoding::decode(credentials)
                    .unwrap_or_default()
                    .into_owned();
                values.insert("user".to_string(), user);
            }
        }

        let (host_port, database) = if let Some(slash) = host_part.find('/') {
            (&host_part[..slash], &host_part[slash + 1..])
        } else {
            (host_part, "")
        };

        let database = database.split('?').next().unwrap_or(database);
        values.insert("database".to_string(), decode_uri_component(database));

        let (host, port) = split_uri_host_port(host_port);
        values.insert("host".to_string(), host.to_string());
        values.insert("port".to_string(), port.unwrap_or("5432").to_string());

        Some(values)
    }
}

struct ExtractedPostgresConfig {
    use_uri: bool,
    uri: Option<String>,
    host: String,
    port: u16,
    user: String,
    database: String,
    /// Postgres native sslmode id (e.g. `"prefer"`, `"verify-ca"`). Defaults to `"prefer"` when absent.
    ssl_mode: String,
    tls_files: PgTlsFiles,
    ssh_tunnel: Option<SshTunnelConfig>,
}

/// Map a PostgreSQL type OID to a semantic `ColumnKind`.
///
/// Only the most common OIDs are listed; everything else is `Unknown`.
fn pg_oid_to_kind(oid: u32) -> ColumnKind {
    match oid {
        1114 | 1184 | 1082 => ColumnKind::Timestamp, // TIMESTAMP, TIMESTAMPTZ, DATE
        21 | 23 | 20 => ColumnKind::Integer,         // INT2, INT4, INT8
        700 | 701 | 1700 => ColumnKind::Float,       // FLOAT4, FLOAT8, NUMERIC
        25 | 1043 | 1042 | 19 => ColumnKind::Text,   // TEXT, VARCHAR, BPCHAR, NAME
        _ => ColumnKind::Unknown,
    }
}

fn extract_postgres_config(config: &DbConfig) -> Result<ExtractedPostgresConfig, DbError> {
    match config {
        DbConfig::Postgres {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            ssl_mode,
            ssl_root_cert_path,
            ssl_client_cert_path,
            ssl_client_key_path,
            ssh_tunnel,
            ..
        } => Ok(ExtractedPostgresConfig {
            use_uri: *use_uri,
            uri: uri.clone(),
            host: host.clone(),
            port: *port,
            user: user.clone(),
            database: database.clone(),
            ssl_mode: ssl_mode.clone().unwrap_or_else(|| "prefer".to_string()),
            tls_files: PgTlsFiles::new(
                ssl_root_cert_path.as_deref(),
                ssl_client_cert_path.as_deref(),
                ssl_client_key_path.as_deref(),
            ),
            ssh_tunnel: ssh_tunnel.clone(),
        }),
        _ => Err(DbError::InvalidProfile(
            "Expected PostgreSQL configuration".to_string(),
        )),
    }
}

struct PostgresConnectParams<'a> {
    /// Host name used for TLS verification (SNI and certificate identity) and
    /// for error reporting: the profile's database host, also through a
    /// tunnel. TCP dials [`Self::tunnel_local_port`] instead when it is set,
    /// mirroring libpq's `hostaddr` split.
    host: &'a str,
    /// The port error messages name: the profile's database port.
    port: u16,
    user: &'a str,
    password: Option<&'a str>,
    database: &'a str,
    /// Postgres native sslmode id (e.g. `"prefer"`, `"verify-ca"`).
    ssl_mode: &'a str,
    tls_files: &'a PgTlsFiles,
    /// Local tunnel listener to dial instead of `host:port`, when the
    /// connection goes through an SSH tunnel (C1' tunnel seam).
    tunnel_local_port: Option<u16>,
}

/// Escapes a value for a libpq keyword/value connection string.
///
/// libpq requires values containing whitespace to be enclosed in single
/// quotes; inside quotes both a backslash and a single quote must be
/// backslash-escaped. Empty values are quoted as `''` for the same reason:
/// an unquoted empty value makes libpq swallow the next `key=value` pair.
/// Values are also quoted when they contain a quote or a backslash even
/// without whitespace, which is always safe to parse.
fn escape_keyword_value(value: &str) -> String {
    if value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || c == '\'' || c == '\\')
    {
        format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
    } else {
        value.to_string()
    }
}

/// `conn_string` opening `database` instead of the database it names, with
/// everything else as written.
///
/// A URI can name the database in its path and in a `dbname` parameter, which
/// wins, so the parameter is removed. In a keyword string the last `dbname`
/// wins.
fn connection_string_with_database(conn_string: &str, database: &str) -> String {
    let Some((scheme, rest)) = ["postgresql://", "postgres://"]
        .into_iter()
        .find_map(|scheme| Some((scheme, conn_string.strip_prefix(scheme)?)))
    else {
        return format!("{conn_string} dbname={}", escape_keyword_value(database));
    };

    // The connection stack reads credentials up to the first `@`.
    let host_start = rest.find('@').map_or(0, |at| at + 1);
    let host_end = rest[host_start..]
        .find(['/', '?'])
        .map_or(rest.len(), |end| host_start + end);
    let (authority, path_and_query) = rest.split_at(host_end);

    let parameters: Vec<&str> = path_and_query
        .split_once('?')
        .map_or("", |(_, query)| query)
        .split('&')
        .filter(|pair| {
            let name = pair.split_once('=').map_or(*pair, |(name, _)| name);
            !pair.is_empty() && percent_decode_parameter_name(name).as_deref() != Some("dbname")
        })
        .collect();

    let mut uri = format!("{scheme}{authority}/{}", urlencoding::encode(database));
    if !parameters.is_empty() {
        uri.push('?');
        uri.push_str(&parameters.join("&"));
    }
    uri
}

/// Builds a libpq keyword/value connection string for a direct connection.
///
/// A `None` or empty password omits the `password` key entirely: libpq skips
/// whitespace after `=` and reads an unquoted value up to the next whitespace
/// run, so a trailing empty `password=` swallows the following pair —
/// `password= dbname=app` parses the password as `dbname=app` and leaves the
/// database at its default (the user name).
///
/// `tunnel` names the local port of an SSH tunnel the connection dials: TCP
/// then connects to `127.0.0.1:<tunnel>` through `hostaddr`, while `host`
/// keeps supplying the TLS server name (C1' tunnel seam).
fn build_keyword_conn_string(
    host: &str,
    port: u16,
    user: &str,
    password: Option<&str>,
    database: &str,
    tunnel_local_port: Option<u16>,
) -> String {
    let mut pairs = vec![format!("host={}", escape_keyword_value(host))];

    match tunnel_local_port {
        Some(local_port) => {
            // libpq's hostaddr split (C1' tunnel seam): TCP dials the tunnel's
            // loopback listener while `host` keeps supplying the TLS server
            // name and certificate identity.
            pairs.push("hostaddr=127.0.0.1".to_string());
            pairs.push(format!("port={}", local_port));
        }
        None => pairs.push(format!("port={}", port)),
    }

    pairs.push(format!("user={}", escape_keyword_value(user)));

    if let Some(password) = password.filter(|password| !password.is_empty()) {
        pairs.push(format!("password={}", escape_keyword_value(password)));
    }

    pairs.push(format!("dbname={}", escape_keyword_value(database)));
    pairs.push("connect_timeout=30".to_string());

    pairs.join(" ")
}

/// Notices one request keeps; a loop raising a notice per row would
/// otherwise hold every one of them in memory and in the result.
const MAX_KEPT_NOTICES: usize = 100;

/// Collects the notices and warnings the server sends on one client.
#[derive(Clone, Default)]
struct NoticeBuffer(Arc<Mutex<CollectedNotices>>);

#[derive(Default)]
struct CollectedNotices {
    kept: Vec<ServerNotice>,
    dropped: usize,
}

impl NoticeBuffer {
    fn push(&self, notice: ServerNotice) {
        let mut notices = self.lock();
        if notices.kept.len() < MAX_KEPT_NOTICES {
            notices.kept.push(notice);
        } else {
            notices.dropped += 1;
        }
    }

    fn clear(&self) {
        *self.lock() = CollectedNotices::default();
    }

    /// The notices kept since the last clear, followed by one that counts
    /// those past the limit.
    fn take(&self) -> Vec<ServerNotice> {
        let CollectedNotices { mut kept, dropped } = std::mem::take(&mut *self.lock());
        if dropped > 0 {
            kept.push(ServerNotice {
                severity: "INFO".to_string(),
                message: format!("{dropped} more notices were not kept"),
            });
        }
        kept
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CollectedNotices> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn server_notice(notice: &postgres::error::DbError) -> ServerNotice {
    ServerNotice {
        severity: notice.severity().to_string(),
        message: notice.message().to_string(),
    }
}

/// The client config for `conn_string`, with a notice callback that records
/// every server notice into `notices`; the client would only log them.
fn client_config(
    conn_string: &str,
    notices: &NoticeBuffer,
) -> Result<postgres::Config, postgres::Error> {
    let notices = notices.clone();
    let mut config = conn_string.parse::<postgres::Config>()?;
    connect_limit::apply_connect_defaults(&mut config, conn_string);
    config.notice_callback(move |notice| notices.push(server_notice(&notice)));
    Ok(config)
}

/// The keyword connection string a form or tunnel connection is made with.
fn final_keyword_conn_string(params: &PostgresConnectParams, ssl_mode: PgSslMode) -> String {
    with_client_identity(&with_keyword_sslmode(
        &build_keyword_conn_string(
            params.host,
            params.port,
            params.user,
            params.password,
            params.database,
            params.tunnel_local_port,
        ),
        ssl_mode,
    ))
}

/// C1': asks the client for the mode it would read from the final connection
/// string, before the SSH tunnel is dialed. The mode does not depend on the
/// tunnel's port, so a placeholder stands in for it.
fn precheck_tunnel_stack_mode(
    params: &PostgresConnectParams,
    egress_policy: &EgressTlsPolicy,
) -> Result<(), DbError> {
    let ssl_mode = parse_pg_sslmode(params.ssl_mode);
    let with_port = PostgresConnectParams {
        host: params.host,
        port: params.port,
        user: params.user,
        password: params.password,
        database: params.database,
        ssl_mode: params.ssl_mode,
        tls_files: params.tls_files,
        tunnel_local_port: Some(0),
    };
    enforce_stack_ssl_mode(
        egress_policy,
        &final_keyword_conn_string(&with_port, ssl_mode),
        ssl_mode.protocol_sslmode(),
    )
    .map_err(DbError::from)
}

/// Establishes a PostgreSQL connection using the native sslmode identifier from the profile.
///
/// Maps sslmode string values directly to the appropriate TLS strategy, matching PostgreSQL's
/// libpq semantics:
/// - `"disable"` — no TLS
/// - `"allow"` / `"prefer"` — try TLS first, fall back to plain
/// - `"require"` — TLS required, self-signed certs accepted
/// - `"verify-ca"` — TLS required, certificate chain validated, hostname not checked
/// - `"verify-full"` — TLS required, certificate chain and hostname validated
fn connect_postgres(
    params: &PostgresConnectParams,
    egress_policy: &EgressTlsPolicy,
    notices: &NoticeBuffer,
) -> Result<(Client, Option<MakeTlsConnector>), DbError> {
    let ssl_mode = parse_pg_sslmode(params.ssl_mode);
    let conn_string = final_keyword_conn_string(params, ssl_mode);

    // C1': the gate decides on what the stack will run, so it is asked on the
    // final string the connection is made with.
    enforce_stack_ssl_mode(egress_policy, &conn_string, ssl_mode.protocol_sslmode())
        .map_err(DbError::from)?;

    connect_with_tls_policy(&conn_string, ssl_mode, params.tls_files, notices, |error| {
        format_pg_error(error, params.host, params.port)
    })
}

/// Cancellation opens a new socket. Retain the connector that established the session
/// so the cancel packet uses the same trust roots and hostname verification.
fn connect_with_tls_policy(
    uri: &str,
    ssl_mode: PgSslMode,
    files: &PgTlsFiles,
    notices: &NoticeBuffer,
    map_error: impl Fn(&postgres::Error) -> DbError,
) -> Result<(Client, Option<MakeTlsConnector>), DbError> {
    let config = client_config(uri, notices).map_err(|error| map_error(&error))?;
    let limit = connect_limit::connect_limit(&config);
    let plaintext = || {
        let config = config.clone();
        connect_limit::within(limit, move || config.connect(NoTls))?
            .map(|client| (client, None))
            .map_err(|error| map_error(&error))
    };
    if ssl_mode == PgSslMode::Disable {
        return plaintext();
    }
    let tls = MakeTlsConnector::new(build_tls_connector(ssl_mode.tls_verification(), files)?);
    let attempt = {
        let (config, tls) = (config.clone(), tls.clone());
        connect_limit::within(limit, move || config.connect(tls))?
    };
    match attempt {
        Ok(client) => Ok((client, Some(tls))),
        Err(error) if ssl_mode == PgSslMode::Prefer && is_tls_negotiation_failure(&error) => {
            log::info!("[SSL] TLS negotiation failed ({error}), retrying without TLS (prefer)");
            plaintext()
        }
        Err(error) => Err(map_error(&error)),
    }
}

/// Whether a failed TLS attempt in `prefer` mode failed while negotiating
/// TLS, the only case where libpq-style `prefer` retries without it. A server
/// answer (wrong password, unknown database, missing privilege) or a network
/// error is the real failure, and a plaintext retry would only hide it.
///
/// A server that refuses TLS never gets here: the client already continues in
/// plaintext on the same socket.
fn is_tls_negotiation_failure(error: &postgres::Error) -> bool {
    error.as_db_error().is_none()
        && std::error::Error::source(error).is_some_and(|source| source.is::<native_tls::Error>())
}

impl PostgresDriver {
    fn open_connection(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
    ) -> Result<PostgresConnection, DbError> {
        let egress_policy = EgressTlsPolicy::from_profile(profile)?;
        let host_key_pin = host_key_pin_from_profile(profile)?;

        if uses_rds_iam(profile) {
            #[cfg(feature = "aws")]
            return rds_iam::connect(profile);
            #[cfg(not(feature = "aws"))]
            return Err(DbError::InvalidProfile(
                "RDS IAM requires a DBFlux build with AWS support.".into(),
            ));
        }
        let config = extract_postgres_config(&profile.config)?;

        let password = password.map(|value| value.expose_secret());
        let ssh_secret = ssh_secret.map(|value| value.expose_secret());

        if config.use_uri {
            return self.connect_with_uri(
                config.uri.as_deref().unwrap_or(""),
                password,
                &egress_policy,
            );
        }

        if let Some(tunnel_config) = &config.ssh_tunnel {
            self.connect_via_ssh_tunnel(
                tunnel_config,
                ssh_secret,
                &config.host,
                config.port,
                &config.user,
                &config.database,
                password,
                &config.ssl_mode,
                &config.tls_files,
                &egress_policy,
                host_key_pin.as_deref(),
            )
        } else {
            self.connect_direct(
                &PostgresConnectParams {
                    host: &config.host,
                    port: config.port,
                    user: &config.user,
                    password,
                    database: &config.database,
                    ssl_mode: &config.ssl_mode,
                    tls_files: &config.tls_files,
                    tunnel_local_port: None,
                },
                &egress_policy,
            )
        }
    }

    fn connect_with_uri(
        &self,
        base_uri: &str,
        password: Option<&str>,
        egress_policy: &EgressTlsPolicy,
    ) -> Result<PostgresConnection, DbError> {
        let uri = inject_password_into_pg_uri(base_uri, password);
        let uri = with_client_identity(&uri);

        // C1': the stack also accepts a keyword string in this field, which
        // the URI-query reading below cannot see into.
        enforce_postgres_uri_form(egress_policy, &uri).map_err(DbError::from)?;

        // One parse feeds both halves of the connection: the strict egress
        // gate and the TLS setup consume the same validated `sslmode`
        // (C1': only verify-full connects, and the bastion-loopback
        // exception can never apply because a URI profile carries no
        // tunnel). A duplicated parameter is refused before either runs.
        let declared_sslmode = uri_sslmode_value(&uri)?;
        let effective_mode = declared_sslmode
            .clone()
            .unwrap_or_else(|| "prefer".to_string());
        enforce_verified_tls(egress_policy, &effective_mode, &pg_uri_host(&uri), false)
            .map_err(DbError::from)?;

        let ssl_mode = declared_sslmode
            .as_deref()
            .map(parse_pg_sslmode)
            .unwrap_or(PgSslMode::Prefer);
        let uri = with_protocol_sslmode(&uri);
        let (uri, tls_files) = take_uri_tls_files(&uri);

        // C1': the reading above is ours. The stack reads credentials up to
        // the first `@`, so a `?` in a password can hide the real query from
        // it; the gate is only granted when the stack's own parse of the final
        // string agrees.
        enforce_stack_ssl_mode(egress_policy, &uri, ssl_mode.protocol_sslmode())
            .map_err(DbError::from)?;
        let notices = NoticeBuffer::default();

        let (client, cancel_tls) =
            connect_with_tls_policy(&uri, ssl_mode, &tls_files, &notices, |error| {
                format_pg_uri_error(error, base_uri)
            })?;
        let cancel_token = client.cancel_token();
        log::info!("[CONNECT] PostgreSQL connection established via URI");

        let (client, selected_schema) =
            connect_limit::capture_selected_schema(client, connect_limit::step_limit(&uri))?;

        Ok(PostgresConnection {
            metadata: &METADATA,
            client: Arc::new(Mutex::new(OffRuntimeDrop::new(client))),
            notices,
            ssh_tunnel: None,
            route: None,
            cancel_token,
            cancel_tls,
            active_query: Arc::new(RwLock::new(None)),
            cancel_state: Arc::default(),
            selected_schema,
        })
    }

    fn connect_direct(
        &self,
        params: &PostgresConnectParams,
        egress_policy: &EgressTlsPolicy,
    ) -> Result<PostgresConnection, DbError> {
        // C1': strict egress requires verify-full on a direct connection.
        enforce_verified_tls(egress_policy, params.ssl_mode, params.host, false)
            .map_err(DbError::from)?;

        log::info!(
            "Connecting directly to PostgreSQL at {}:{} as {} (database: {})",
            params.host,
            params.port,
            params.user,
            params.database
        );

        let notices = NoticeBuffer::default();
        let (client, cancel_tls) = connect_postgres(params, egress_policy, &notices)?;

        let cancel_token = client.cancel_token();
        log::info!("Successfully connected to {}:{}", params.host, params.port);

        let (client, selected_schema) =
            connect_limit::capture_selected_schema(client, connect_limit::step_limit(""))?;

        Ok(PostgresConnection {
            metadata: &METADATA,
            client: Arc::new(Mutex::new(OffRuntimeDrop::new(client))),
            notices,
            ssh_tunnel: None,
            route: None,
            cancel_token,
            cancel_tls,
            active_query: Arc::new(RwLock::new(None)),
            cancel_state: Arc::default(),
            selected_schema,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn connect_via_ssh_tunnel(
        &self,
        tunnel_config: &SshTunnelConfig,
        ssh_secret: Option<&str>,
        db_host: &str,
        db_port: u16,
        db_user: &str,
        database: &str,
        db_password: Option<&str>,
        ssl_mode: &str,
        tls_files: &PgTlsFiles,
        egress_policy: &EgressTlsPolicy,
        host_key_pin: Option<&str>,
    ) -> Result<PostgresConnection, DbError> {
        // C1': strict egress requires verify-full through a tunnel unless the
        // bastion-loopback exception was explicitly requested and applies.
        // Enforced before the tunnel is opened, so a refusal never dials SSH.
        enforce_verified_tls(egress_policy, ssl_mode, db_host, true).map_err(DbError::from)?;

        precheck_tunnel_stack_mode(
            &PostgresConnectParams {
                host: db_host,
                port: db_port,
                user: db_user,
                password: db_password,
                database,
                ssl_mode,
                tls_files,
                tunnel_local_port: None,
            },
            egress_policy,
        )?;

        let total_start = Instant::now();

        let OpenedSshTunnel { tunnel, ssh_host } = dbflux_ssh::open_tunnel_with_host_key_pin(
            tunnel_config,
            ssh_secret,
            db_host,
            db_port,
            host_key_pin,
        )?;
        let local_port = tunnel.local_port();

        log::info!("[DB] Connecting to PostgreSQL via tunnel");
        let phase_start = Instant::now();

        let notices = NoticeBuffer::default();
        let (client, cancel_tls) = connect_postgres(
            &PostgresConnectParams {
                host: db_host,
                port: db_port,
                user: db_user,
                password: db_password,
                database,
                ssl_mode,
                tls_files,
                tunnel_local_port: Some(local_port),
            },
            egress_policy,
            &notices,
        )?;

        let cancel_token = client.cancel_token();

        log::info!(
            "[DB] PostgreSQL connection established in {:.2}ms",
            phase_start.elapsed().as_secs_f64() * 1000.0
        );

        log::info!(
            "[CONNECT] Total connection time: {:.2}ms ({}:{} via SSH {})",
            total_start.elapsed().as_secs_f64() * 1000.0,
            db_host,
            db_port,
            ssh_host
        );

        let (client, selected_schema) =
            connect_limit::capture_selected_schema(client, connect_limit::step_limit(""))?;

        Ok(PostgresConnection {
            metadata: &METADATA,
            client: Arc::new(Mutex::new(OffRuntimeDrop::new(client))),
            notices,
            ssh_tunnel: Some(tunnel),
            route: None,
            cancel_token,
            cancel_tls,
            active_query: Arc::new(RwLock::new(None)),
            cancel_state: Arc::default(),
            selected_schema,
        })
    }
}

/// libpq `sslmode`, shared by the form and URI connect paths.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PgSslMode {
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl PgSslMode {
    /// The `sslmode` the driver's own parser accepts. The verify modes must
    /// map to `require`: left at the default `prefer`, a server that declines
    /// TLS would get a plaintext connection.
    fn protocol_sslmode(self) -> &'static str {
        match self {
            PgSslMode::Disable => "disable",
            PgSslMode::Prefer => "prefer",
            PgSslMode::Require | PgSslMode::VerifyCa | PgSslMode::VerifyFull => "require",
        }
    }

    fn tls_verification(self) -> TlsVerification {
        match self {
            PgSslMode::Disable | PgSslMode::Prefer | PgSslMode::Require => TlsVerification {
                chain: false,
                hostname: false,
            },
            PgSslMode::VerifyCa => TlsVerification {
                chain: true,
                hostname: false,
            },
            PgSslMode::VerifyFull => TlsVerification {
                chain: true,
                hostname: true,
            },
        }
    }
}

/// Parses a libpq `sslmode` value. Unknown values fall back to `prefer`.
fn parse_pg_sslmode(value: &str) -> PgSslMode {
    match value.to_ascii_lowercase().as_str() {
        "disable" => PgSslMode::Disable,
        "require" => PgSslMode::Require,
        "verify-ca" => PgSslMode::VerifyCa,
        "verify-full" => PgSslMode::VerifyFull,
        _ => PgSslMode::Prefer,
    }
}

fn with_keyword_sslmode(conn_string: &str, ssl_mode: PgSslMode) -> String {
    format!("{} sslmode={}", conn_string, ssl_mode.protocol_sslmode())
}

/// Rewrites a libpq `sslmode` in the URI query (`allow`, `verify-ca`,
/// `verify-full`, any case) to the value the driver's parser accepts.
/// Unknown values are left in place so the parser still rejects them. The
/// parameter's name is matched as the connection stack matches it —
/// percent-decoded — so an encoded spelling (`%73slmode`) is rewritten too.
fn with_protocol_sslmode(uri: &str) -> String {
    let Some((base, query)) = uri.split_once('?') else {
        return uri.to_string();
    };

    let pairs: Vec<String> = query
        .split('&')
        .map(|pair| match pair.split_once('=') {
            Some((name, value))
                if percent_decode_parameter_name(name).as_deref() == Some("sslmode")
                    && is_libpq_sslmode(value) =>
            {
                format!("{name}={}", parse_pg_sslmode(value).protocol_sslmode())
            }
            _ => pair.to_string(),
        })
        .collect();

    format!("{}?{}", base, pairs.join("&"))
}

fn is_libpq_sslmode(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "disable" | "allow" | "prefer" | "require" | "verify-ca" | "verify-full"
    )
}

/// A URI parameter name as the connection stack reads it: percent-decoded,
/// the same decode `tokio-postgres` performs before matching a parameter
/// (`Config::param`). A name that does not decode to UTF-8 reads back as
/// `None`: it cannot be `sslmode`, and the stack's own parse refuses the
/// URI, so the comparison stays fail-closed.
fn percent_decode_parameter_name(name: &str) -> Option<std::borrow::Cow<'_, str>> {
    urlencoding::decode(name).ok()
}

/// The single `sslmode` value a postgres URI's query declares, or `None`
/// when it declares none. A URI that repeats `sslmode` is refused, the way
/// libpq refuses a URI parameter given twice: the occurrences can
/// contradict each other, and picking one silently would let a weaker mode
/// ride along a stronger one — enforcement and connection setup both
/// consume this one parsed value, so they can never disagree. The name is
/// compared after the same percent-decode the connection stack performs,
/// so an encoded spelling (`%73slmode`) counts as the same parameter.
fn uri_sslmode_value(uri: &str) -> Result<Option<String>, DbError> {
    let Some(query_start) = uri.find('?') else {
        return Ok(None);
    };

    let mut declared: Option<String> = None;
    for pair in uri[query_start + 1..].split('&') {
        let Some((name, value)) = pair.split_once('=') else {
            continue;
        };
        if percent_decode_parameter_name(name).as_deref() != Some("sslmode") {
            continue;
        }
        if declared.is_some() {
            return Err(DbError::connection_failed(
                "the connection URI declares the sslmode parameter more than once; \
                 remove the duplicate so the connection's TLS mode is unambiguous"
                    .to_string(),
            ));
        }
        declared = Some(value.to_string());
    }

    Ok(declared)
}

/// The host a postgres URI names, for error messages: the authority between
/// the credentials and the path. Best effort — an unusual URI yields the
/// empty string and the connect itself reports the real parse failure.
fn pg_uri_host(uri: &str) -> String {
    let Some(rest) = uri
        .strip_prefix("postgresql://")
        .or_else(|| uri.strip_prefix("postgres://"))
    else {
        return String::new();
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let host_part = match authority.rfind('@') {
        Some(at) => &authority[at + 1..],
        None => authority,
    };
    let (host, _) = dbflux_core::split_uri_host_port(host_part);
    host.to_string()
}

pub struct PostgresConnection {
    /// The identity the connection was opened under: PostgreSQL, or a driver
    /// that reuses this implementation.
    metadata: &'static DriverMetadata,
    client: Arc<Mutex<OffRuntimeDrop<Client>>>,
    /// Notices the server sent on `client`. Only read under the `client`
    /// lock, so a drain sees exactly the notices of the calls made while it
    /// was held.
    notices: NoticeBuffer,
    #[allow(dead_code)]
    ssh_tunnel: Option<SshTunnel>,
    /// The provided stream route the session was made over, when it was: a
    /// cancel opens its stream through it, and it keeps the hop alive.
    route: Option<transport::StreamRoute>,
    cancel_token: PgCancelToken,
    cancel_tls: Option<MakeTlsConnector>,
    active_query: Arc<RwLock<Option<Uuid>>>,
    cancel_state: Arc<CancelState>,
    selected_schema: SelectedSchemaSession,
}

struct PostgresCancelHandle {
    active_query: Arc<RwLock<Option<Uuid>>>,
    route: Option<transport::StreamRoute>,
    cancel_token: PgCancelToken,
    cancel_tls: Option<MakeTlsConnector>,
    cancel_state: Arc<CancelState>,
}

impl QueryCancelHandle for PostgresCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        let Some(query_id) = running_query_id(&self.active_query)? else {
            log::debug!("[CANCEL] No query is running, no cancel request sent");
            return Ok(());
        };

        // Checked again under the marker: the statement read above may have
        // ended, and a later one must not be cancelled in its place.
        cancel_while_running(&self.active_query, &QueryHandle { id: query_id }, || {
            send_cancel(
                &self.cancel_token,
                self.cancel_tls.as_ref(),
                self.route.as_ref(),
                &self.cancel_state,
                query_id,
            )?;
            log::info!("[CANCEL] PostgreSQL cancel request sent");
            Ok(())
        })
    }

    fn is_cancelled(&self) -> bool {
        self.cancel_state.owes_rollback()
    }
}

/// Reports whether `execute` is currently running a cancellable query.
///
/// PostgreSQL applies a cancel request to whatever statement is executing
/// when it arrives, so a cancel is only sent while the marker is set. Other
/// calls that hold the client mutex, such as `ping` or schema loads, never
/// set it and are therefore never cancelled.
fn running_query_id(active_query: &RwLock<Option<Uuid>>) -> Result<Option<Uuid>, DbError> {
    let active = active_query
        .read()
        .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

    Ok(*active)
}

/// Sends a server cancel for `query_id` through `state`.
///
/// The send counts as in flight before the request goes out, so the cleanup
/// that follows the cancelled statement always sees it. Only a send that
/// succeeded is recorded; a failed one just leaves the in-flight set, so it
/// can never erase what another sender recorded. An idle cancel never calls
/// this, so it can never make a later cleanup roll back a transaction no
/// cancel touched.
fn send_cancel(
    cancel_token: &PgCancelToken,
    tls: Option<&MakeTlsConnector>,
    route: Option<&transport::StreamRoute>,
    state: &CancelState,
    query_id: Uuid,
) -> Result<(), DbError> {
    let send = state.begin_send(query_id);
    let sent = match (route, tls) {
        // A session made over a provided stream cancels over one too: the
        // hop is the only way to the server, and no direct socket may open.
        (Some(route), tls) => route.cancel(cancel_token, tls),
        (None, Some(tls)) => cancel_token
            .cancel_query(tls.clone())
            .map_err(|e| DbError::QueryFailed(format!("Failed to cancel query: {}", e).into())),
        (None, None) => cancel_token
            .cancel_query(NoTls)
            .map_err(|e| DbError::QueryFailed(format!("Failed to cancel query: {}", e).into())),
    };
    state.finish_send(send, sent.is_ok());

    sent.inspect_err(|error| log::error!("[CANCEL] Failed to cancel query: {error}"))
}

impl PostgresConnection {
    /// The same connection under the identity of a driver that reuses this
    /// implementation, so what reads the metadata names that driver.
    fn with_metadata(mut self, metadata: &'static DriverMetadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Called when a statement succeeded, after its active-query marker is
    /// cleared and while the client is still held.
    ///
    /// A successful statement means the session is not in an aborted
    /// transaction, so a cancel sent earlier no longer owes a `ROLLBACK`,
    /// even when its caller never ran `cleanup_after_cancel`. Clearing the
    /// marker waits for every cancel being sent for this statement, so none
    /// can begin after this settles; holding the client keeps the next
    /// statement, and any cancel for it, from starting before it does.
    fn settle_owed_rollback(&self) {
        self.cancel_state.settle();
    }
}

/// What the cancels sent on a connection still owe.
///
/// Statement loops stop only for a cancel aimed at their own query, so a
/// cancel of an earlier query never aborts the one that ran after it. A
/// `ROLLBACK` is owed while a cancel is being sent or after one was sent,
/// until a statement succeeds or `cleanup_after_cancel` runs. A send that
/// started before that point owes nothing even when it finishes after it:
/// the statement it targeted succeeded, so the cancel aborted nothing.
#[derive(Default)]
struct CancelState(Mutex<CancelRecord>);

#[derive(Default)]
struct CancelRecord {
    in_flight: Vec<CancelSend>,
    sent_for: Option<Uuid>,
    rollback_owed: bool,
    settlements: u64,
}

/// One cancel request being sent, and how many times the obligation had
/// been settled when it started.
#[derive(Clone, Copy, PartialEq, Eq)]
struct CancelSend {
    query_id: Uuid,
    settlements: u64,
}

impl CancelState {
    fn record(&self) -> std::sync::MutexGuard<'_, CancelRecord> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn begin_send(&self, query_id: Uuid) -> CancelSend {
        let mut record = self.record();
        let send = CancelSend {
            query_id,
            settlements: record.settlements,
        };
        record.in_flight.push(send);
        send
    }

    fn finish_send(&self, send: CancelSend, sent: bool) {
        let mut record = self.record();
        if let Some(position) = record.in_flight.iter().position(|entry| *entry == send) {
            record.in_flight.swap_remove(position);
        }
        if sent {
            record.sent_for = Some(send.query_id);
            if send.settlements == record.settlements {
                record.rollback_owed = true;
            }
        }
    }

    fn targets(&self, query_id: Uuid) -> bool {
        let record = self.record();
        record.sent_for == Some(query_id)
            || record
                .in_flight
                .iter()
                .any(|send| send.query_id == query_id)
    }

    fn owes_rollback(&self) -> bool {
        let record = self.record();
        record.rollback_owed
            || record
                .in_flight
                .iter()
                .any(|send| send.settlements == record.settlements)
    }

    /// Records a `ROLLBACK` owed by a statement loop that stopped itself
    /// inside the user's transaction and could not roll it back, whatever
    /// becomes of the cancel send.
    fn owe_rollback(&self) {
        self.record().rollback_owed = true;
    }

    fn settle(&self) {
        let mut record = self.record();
        record.rollback_owed = false;
        record.settlements += 1;
    }
}

/// The statement `execute` is running, as a cancel request records it.
///
/// Called on the UI thread, so it never waits for the marker. The marker is
/// busy only while a statement starts or ends, or while an earlier cancel is
/// being sent with a statement waiting to end; none of those leaves a
/// statement for this cancel to stop.
fn recorded_active_query(active_query: &RwLock<Option<Uuid>>) -> ActiveQuery {
    match active_query.try_read() {
        Ok(active) => match *active {
            Some(id) => ActiveQuery::Running(QueryHandle { id }),
            None => ActiveQuery::Idle,
        },
        Err(TryLockError::WouldBlock) => ActiveQuery::Idle,
        Err(TryLockError::Poisoned(error)) => {
            log::warn!("[CANCEL] Failed to read the active PostgreSQL query: {error}");
            ActiveQuery::Untracked
        }
    }
}

/// Calls `send` only while `query` is the statement `execute` is running.
///
/// The marker's read lock stays held while `send` runs. `execute` clears the
/// marker before it releases the client, so the next statement cannot start
/// until the cancel request is sent, and no request is sent for a statement
/// that already finished.
fn cancel_while_running(
    active_query: &RwLock<Option<Uuid>>,
    query: &QueryHandle,
    send: impl FnOnce() -> Result<(), DbError>,
) -> Result<(), DbError> {
    let active = active_query
        .read()
        .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

    if *active != Some(query.id) {
        log::debug!(
            "[CANCEL] PostgreSQL query {} is no longer running, no cancel request sent",
            query.id
        );
        return Ok(());
    }

    let sent = send();
    drop(active);
    sent
}

fn postgres_code_generators() -> Vec<CodeGeneratorInfo> {
    vec![
        CodeGeneratorInfo {
            id: "create_table".into(),
            label: "CREATE TABLE".into(),
            scope: CodeGenScope::Table,
            order: 10,
            destructive: false,
        },
        CodeGeneratorInfo {
            id: "truncate".into(),
            label: "TRUNCATE".into(),
            scope: CodeGenScope::Table,
            order: 20,
            destructive: true,
        },
        CodeGeneratorInfo {
            id: "drop_table".into(),
            label: "DROP TABLE".into(),
            scope: CodeGenScope::Table,
            order: 21,
            destructive: true,
        },
    ]
}

fn plan_postgres_table_browse(
    request: &dbflux_core::TableBrowseRequest,
) -> Result<SemanticPlan, DbError> {
    let sql = if let Some(filter) = request.semantic_filter.as_ref() {
        let mut sql = format!(
            "SELECT {} FROM {}",
            request.select_list_with(&POSTGRES_DIALECT),
            request.table.quoted_with(&POSTGRES_DIALECT)
        );
        let where_clause = render_semantic_filter_sql(filter, &POSTGRES_DIALECT)?;
        sql.push_str(" WHERE ");
        sql.push_str(&where_clause);

        if !request.order_by.is_empty() {
            let order_by = request
                .order_by
                .iter()
                .map(|column| {
                    let direction = match column.direction {
                        SortDirection::Ascending => "ASC",
                        SortDirection::Descending => "DESC",
                    };
                    format!(
                        "{} {}",
                        column.column.quoted_with(&POSTGRES_DIALECT),
                        direction
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(" ORDER BY ");
            sql.push_str(&order_by);
        }

        sql.push_str(&format!(
            " LIMIT {} OFFSET {}",
            request.pagination.limit(),
            request.pagination.offset()
        ));
        sql
    } else {
        request.build_sql_with(&POSTGRES_DIALECT)
    };

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql),
    ))
}

fn plan_postgres_table_count(
    request: &dbflux_core::TableCountRequest,
) -> Result<SemanticPlan, DbError> {
    let quoted_table = request.table.quoted_with(&POSTGRES_DIALECT);
    let sql = if let Some(filter) = request.semantic_filter.as_ref() {
        let where_clause = render_semantic_filter_sql(filter, &POSTGRES_DIALECT)?;
        format!(
            "SELECT COUNT(*) FROM {} WHERE {}",
            quoted_table, where_clause
        )
    } else {
        match request.filter.as_deref().map(str::trim) {
            Some(filter) if !filter.is_empty() => {
                format!("SELECT COUNT(*) FROM {} WHERE {}", quoted_table, filter)
            }
            _ => format!("SELECT COUNT(*) FROM {}", quoted_table),
        }
    };

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql),
    ))
}

fn plan_postgres_aggregate(
    request: &dbflux_core::AggregateRequest,
) -> Result<SemanticPlan, DbError> {
    let sql = request.build_sql_with(&POSTGRES_DIALECT)?;

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql)
            .with_database(request.target_database.clone()),
    ))
}

fn plan_postgres_explain(request: &ExplainRequest) -> SemanticPlan {
    let query = request.query.clone().unwrap_or_else(|| {
        format!(
            "SELECT * FROM {} LIMIT 100",
            request.table.quoted_with(&POSTGRES_DIALECT)
        )
    });

    SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(
            QueryLanguage::Sql,
            format!("EXPLAIN (FORMAT JSON) {}", query),
        ),
    )
}

struct ActiveQueryGuard<'a> {
    active_query: &'a RwLock<Option<Uuid>>,
}

impl<'a> ActiveQueryGuard<'a> {
    fn activate(active_query: &'a RwLock<Option<Uuid>>, query_id: Uuid) -> Result<Self, DbError> {
        let mut active = active_query
            .write()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;
        *active = Some(query_id);
        drop(active);

        Ok(Self { active_query })
    }
}

impl Drop for ActiveQueryGuard<'_> {
    fn drop(&mut self) {
        match self.active_query.write() {
            Ok(mut active) => {
                *active = None;
            }
            Err(error) => {
                log::warn!(
                    "[CLEANUP] Failed to clear active PostgreSQL query state: {}",
                    error
                );
            }
        }
    }
}

/// The `GENERATED ALWAYS AS IDENTITY` columns of a table, in column order.
/// `BY DEFAULT` identity and serial columns accept explicit values, so a
/// script needs no special handling for them.
fn postgres_identity_columns_sql(schema: Option<&str>, table: &str) -> String {
    postgres_column_lookup_sql(schema, table, "a.attidentity = 'a'")
}

/// The columns a sequence feeds, in column order: identity columns of either
/// kind and serial columns. Explicit values do not advance the sequence, so a
/// script resyncs these after replaying. `pg_get_serial_sequence` is the one
/// signal that covers all three, since it answers for any sequence the column
/// owns.
fn postgres_sequence_columns_sql(schema: Option<&str>, table: &str) -> String {
    postgres_column_lookup_sql(
        schema,
        table,
        "pg_get_serial_sequence(a.attrelid::regclass::text, a.attname) IS NOT NULL",
    )
}

/// The generated columns of a table (`GENERATED ALWAYS AS (...) STORED`, and
/// PostgreSQL 18's virtual ones), in column order. They accept only `DEFAULT`.
fn postgres_generated_columns_sql(schema: Option<&str>, table: &str) -> String {
    postgres_column_lookup_sql(schema, table, "a.attgenerated IN ('s', 'v')")
}

/// The names of the table's columns matching `predicate`. With a schema the
/// table is found by name inside it; without one the relation is resolved the
/// way the server resolves an unqualified name, through `search_path`, rather
/// than assuming `current_schema()`.
fn postgres_column_lookup_sql(schema: Option<&str>, table: &str, predicate: &str) -> String {
    let relation = match schema {
        Some(schema) => format!(
            "JOIN pg_class c ON c.oid = a.attrelid \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = {} AND c.relname = {}",
            pg_quote_string(schema),
            pg_quote_string(table)
        ),
        None => format!(
            "WHERE a.attrelid = to_regclass({})",
            pg_quote_string(&pg_quote_ident(table))
        ),
    };

    format!(
        "SELECT a.attname::text FROM pg_attribute a {relation} \
         AND {predicate} AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY a.attnum"
    )
}

/// The text values of a result's first column.
fn first_column_text(result: QueryResult) -> Vec<String> {
    result
        .rows
        .into_iter()
        .filter_map(|row| match row.into_iter().next() {
            Some(dbflux_core::Value::Text(name)) => Some(name),
            _ => None,
        })
        .collect()
}

fn plan_postgres_describe(request: &DescribeRequest) -> SemanticPlan {
    let schema = request.table.schema.as_deref().unwrap_or("public");
    let escaped_schema = schema.replace('\'', "''");
    let escaped_table = request.table.name.replace('\'', "''");

    let sql = format!(
        "SELECT \
                a.attname AS column_name, \
                format_type(a.atttypid, a.atttypmod) AS data_type, \
                CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END AS is_nullable, \
                pg_get_expr(d.adbin, d.adrelid) AS column_default, \
                CASE WHEN a.atttypmod > 0 AND t.typname IN ('varchar', 'bpchar') \
                     THEN a.atttypmod - 4 \
                     ELSE NULL \
                END AS character_maximum_length \
            FROM pg_attribute a \
            JOIN pg_class c ON c.oid = a.attrelid \
            JOIN pg_namespace n ON n.oid = c.relnamespace \
            JOIN pg_type t ON t.oid = a.atttypid \
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
            WHERE n.nspname = '{}' \
              AND c.relname = '{}' \
              AND a.attnum > 0 \
              AND NOT a.attisdropped \
            ORDER BY a.attnum",
        escaped_schema, escaped_table
    );

    SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql),
    )
}

fn plan_postgres_mutation(
    mutation: &dbflux_core::MutationRequest,
) -> Result<SemanticPlan, DbError> {
    static GENERATOR: SqlMutationGenerator = SqlMutationGenerator::new(&POSTGRES_DIALECT);

    GENERATOR.plan_mutation(mutation).ok_or_else(|| {
        DbError::NotSupported("PostgreSQL semantic planning does not support this mutation".into())
    })
}

fn plan_postgres_semantic_request(request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
    match request {
        SemanticRequest::TableBrowse(request) => plan_postgres_table_browse(request),
        SemanticRequest::TableCount(request) => plan_postgres_table_count(request),
        SemanticRequest::Aggregate(request) => plan_postgres_aggregate(request),
        SemanticRequest::Explain(request) => Ok(plan_postgres_explain(request)),
        SemanticRequest::Describe(request) => Ok(plan_postgres_describe(request)),
        SemanticRequest::Mutation(mutation) => plan_postgres_mutation(mutation),
        _ => Err(DbError::NotSupported(
            "PostgreSQL semantic planning does not support this request".into(),
        )),
    }
}

impl Connection for PostgresConnection {
    fn metadata(&self) -> &DriverMetadata {
        self.metadata
    }

    fn ping(&self) -> Result<(), DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;
        client
            .simple_query("SELECT 1")
            .map_err(|e| format_pg_query_error(&e))?;
        Ok(())
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn set_referential_integrity(&self, enabled: bool) -> Result<(), DbError> {
        let role = if enabled { "origin" } else { "replica" };
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;
        client
            .simple_query(&format!("SET session_replication_role = '{role}'"))
            .map_err(|e| format_pg_query_error(&e))?;
        Ok(())
    }

    fn probe_write_privilege(&self) -> dbflux_core::WritePrivilege {
        self.client
            .lock()
            .ok()
            .map(|mut c| crate::instance_catalog::probe_postgres_write_privilege(&mut c))
            .unwrap_or(dbflux_core::WritePrivilege::Unknown)
    }

    fn diagnose_tls(
        &self,
    ) -> Result<dbflux_core::DiagnosticProbe<dbflux_core::TlsObservation>, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|error| DbError::QueryFailed(format!("Lock error: {}", error).into()))?;
        crate::diagnostics::diagnose_tls(&mut client)
    }

    fn diagnose_privileges(
        &self,
    ) -> Result<dbflux_core::DiagnosticProbe<dbflux_core::PrivilegeObservation>, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|error| DbError::QueryFailed(format!("Lock error: {}", error).into()))?;
        crate::diagnostics::diagnose_privileges(&mut client)
    }

    fn table_view_features(&self) -> dbflux_core::TableViewFeatures {
        dbflux_core::TableViewFeatures::COLUMN_PROFILE
            | dbflux_core::TableViewFeatures::COLUMN_PROJECTION
    }

    fn table_profile(
        &self,
        table: &dbflux_core::TableRef,
    ) -> Result<dbflux_core::TableProfile, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        crate::table_views::table_profile(&mut client, table)
    }

    fn instance_catalog(&self) -> Option<Box<dyn InstanceCatalog>> {
        let pg_signal_backend = self
            .client
            .lock()
            .ok()
            .map(|mut c| {
                crate::instance_catalog::PgInstanceCatalog::probe_pg_signal_backend(&mut c)
            })
            .unwrap_or(false);

        Some(Box::new(
            crate::instance_catalog::PgInstanceCatalog::new_probed(
                Arc::clone(&self.client),
                pg_signal_backend,
            ),
        ))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        if req.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "PostgreSQL: requested statement timeout is unsupported; rejected before execution"
                    .to_string(),
            ));
        }
        if req.limit.is_some()
            && let Some(
                ExecutionSourceContext::InstanceMetricQuery { .. }
                | ExecutionSourceContext::InstanceInspectorQuery { .. },
            ) = req
                .execution_context
                .as_ref()
                .and_then(|context| context.source.as_ref())
        {
            return Err(DbError::NotSupported("PostgreSQL: row limits on instance catalog queries are unsupported; rejected before execution".to_string()));
        }
        req.refuse_read_only_for_instance_catalog("PostgreSQL")?;
        if req.read_only.is_required() {
            ensure_no_transaction_control(&req.sql)?;
        }

        let start = Instant::now();
        let query_id = Uuid::new_v4();

        let mut client = match self.client.lock() {
            Ok(guard) => guard,
            Err(poison_err) => {
                log::warn!("[CLEANUP] Recovering from poisoned mutex during cleanup");
                poison_err.into_inner()
            }
        };

        // Declared after `client` so it drops first: the marker must be cleared
        // before the connection is released, or a cancel arriving in between
        // would land on the next statement run on this connection.
        let active_query_guard = ActiveQueryGuard::activate(&self.active_query, query_id)?;

        if let Some(source) = req
            .execution_context
            .as_ref()
            .and_then(|ctx| ctx.source.as_ref())
        {
            match source {
                ExecutionSourceContext::InstanceMetricQuery { metric_id, .. } => {
                    return crate::instance_catalog::dispatch_metric_series(&mut client, metric_id);
                }
                ExecutionSourceContext::InstanceInspectorQuery { metric_id } => {
                    return crate::instance_catalog::dispatch_inspector_snapshot(
                        &mut client,
                        metric_id,
                    );
                }
                _ => {}
            }
        }

        let sql_preview = dbflux_core::truncate_string_safe(&req.sql, 80);
        log::debug!(
            "[QUERY] Executing (id={}): {}",
            query_id,
            sql_preview.replace('\n', " ")
        );

        // Everything the server sends from here on answers the user's
        // request. The driver's own statements in the paths below (savepoint
        // probes, the blocks it opens and ends, `BEGIN READ ONLY` outside any
        // block) raise no notice on success, and an error result drops the
        // notices, so the drained buffer holds only the user's statements.
        self.notices.clear();

        self.selected_schema.apply(&mut client, req)?;

        let routed = if req.read_only.is_required() {
            Some(execute_read_only_request(
                &mut client,
                &req.sql,
                req.limit,
                query_id,
                start,
                &self.cancel_state,
            ))
        } else if req.limit.is_none() && QueryLanguage::Sql.statement_count(&req.sql) > 1 {
            // A multi-statement batch cannot use the extended (prepared)
            // protocol, which rejects more than one command per statement
            // (SQLSTATE 42601). Route it through the simple query protocol,
            // which executes the whole batch and returns one result set per
            // statement.
            Some(execute_statement_batch(
                &mut client,
                &req.sql,
                query_id,
                start,
                req.limit,
            ))
        } else {
            req.limit.map(|limit| {
                execute_bounded_request(
                    &mut client,
                    &req.sql,
                    query_id,
                    start,
                    limit,
                    &self.cancel_state,
                )
            })
        };

        if let Some(outcome) = routed {
            let notices = self.notices.take();
            drop(active_query_guard);
            if outcome.is_ok() {
                self.settle_owed_rollback();
            }
            return outcome.map(|mut result| {
                result.set_server_notices(notices);
                result
            });
        }

        let (columns, rows) = {
            // Prepare the statement first to get column metadata
            let stmt = client.prepare(&req.sql).map_err(|e| {
                if e.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) {
                    log::info!("[QUERY] Query {} was cancelled during prepare", query_id);
                    DbError::Cancelled
                } else {
                    format_pg_statement_error(&e, SentStatement::whole(&req.sql))
                }
            })?;

            // Extract column metadata from the prepared statement
            let columns: Vec<ColumnMeta> = stmt
                .columns()
                .iter()
                .map(|col| ColumnMeta {
                    name: col.name().to_string(),
                    type_name: col.type_().name().to_string(),
                    kind: pg_oid_to_kind(col.type_().oid()),
                    nullable: true,
                    is_primary_key: false,
                })
                .collect();

            // Execute the prepared statement
            let rows = client.query(&stmt, &[]).map_err(|e| {
                if e.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) {
                    log::info!("[QUERY] Query {} was cancelled", query_id);
                    DbError::Cancelled
                } else {
                    format_pg_statement_error(&e, SentStatement::whole(&req.sql))
                }
            })?;

            (columns, rows)
        };

        let notices = self.notices.take();
        drop(active_query_guard);
        self.settle_owed_rollback();
        drop(client);

        let query_time = start.elapsed();

        let result_rows: Vec<Row> = rows
            .iter()
            .take(req.limit.unwrap_or(u32::MAX) as usize)
            .map(|row| {
                (0..columns.len())
                    .map(|i| postgres_value_to_value(row, i))
                    .collect()
            })
            .collect();

        let total_time = start.elapsed();
        log::debug!(
            "[QUERY] Completed in {:.2}ms (query: {:.2}ms, parse: {:.2}ms), {} rows, {} cols",
            total_time.as_secs_f64() * 1000.0,
            query_time.as_secs_f64() * 1000.0,
            (total_time - query_time).as_secs_f64() * 1000.0,
            result_rows.len(),
            columns.len()
        );

        let mut result = QueryResult::table(columns, result_rows, None, total_time);
        result.set_unsupported_types(unsupported_type_names(&result.rows));
        result.set_server_notices(notices);

        Ok(result)
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        if running_query_id(&self.active_query)? != Some(handle.id) {
            return Err(DbError::QueryFailed(
                "No matching active query to cancel".to_string().into(),
            ));
        }

        // Sent through the shared cancel state so the ROLLBACK it owes is
        // recorded, and checked again under the marker in case the query
        // ended after the check above.
        self.cancel_if_running(handle)
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        let Some(query_id) = running_query_id(&self.active_query)? else {
            log::debug!("[CANCEL] No query is running, no cancel request sent");
            return Ok(());
        };

        // Checked again under the marker: the statement read above may have
        // ended, and a later one must not be cancelled in its place.
        self.cancel_if_running(&QueryHandle { id: query_id })
    }

    fn active_query(&self) -> ActiveQuery {
        recorded_active_query(&self.active_query)
    }

    fn cancel_if_running(&self, query: &QueryHandle) -> Result<(), DbError> {
        cancel_while_running(&self.active_query, query, || {
            log::info!("[CANCEL] Sending cancel request for query {}", query.id);

            send_cancel(
                &self.cancel_token,
                self.cancel_tls.as_ref(),
                self.route.as_ref(),
                &self.cancel_state,
                query.id,
            )
        })
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(PostgresCancelHandle {
            active_query: self.active_query.clone(),
            route: self.route.clone(),
            cancel_token: self.cancel_token.clone(),
            cancel_tls: self.cancel_tls.clone(),
            cancel_state: self.cancel_state.clone(),
        })
    }

    fn cleanup_after_cancel(&self) -> Result<(), DbError> {
        if !self.cancel_state.owes_rollback() {
            return Ok(());
        }

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        // A request that ran while this waited for the client may have
        // settled the cancel; rolling back now would discard its work.
        if !self.cancel_state.owes_rollback() {
            return Ok(());
        }

        log::info!("[CLEANUP] Running ROLLBACK after cancelled query");

        if let Err(e) = client.simple_query("ROLLBACK") {
            log::warn!(
                "[CLEANUP] ROLLBACK failed (may not have been in transaction): {}",
                e
            );
        }

        self.cancel_state.settle();

        log::info!("[CLEANUP] Connection cleanup complete");
        Ok(())
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let total_start = Instant::now();
        log::debug!("[SCHEMA] Starting schema fetch");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        let phase_start = Instant::now();
        let databases = get_databases(&mut client)?;
        log::debug!(
            "[SCHEMA] Fetched {} databases in {:.2}ms",
            databases.len(),
            phase_start.elapsed().as_secs_f64() * 1000.0
        );

        let phase_start = Instant::now();
        let current_database = get_current_database(&mut client)?;
        log::debug!(
            "[SCHEMA] Fetched current database in {:.2}ms",
            phase_start.elapsed().as_secs_f64() * 1000.0
        );

        let phase_start = Instant::now();
        let schemas = get_schemas(&mut client)?;
        let table_count: usize = schemas.iter().map(|s| s.tables.len()).sum();
        let view_count: usize = schemas.iter().map(|s| s.views.len()).sum();
        log::debug!(
            "[SCHEMA] Fetched {} schemas ({} tables, {} views) in {:.2}ms",
            schemas.len(),
            table_count,
            view_count,
            phase_start.elapsed().as_secs_f64() * 1000.0
        );

        log::debug!(
            "[SCHEMA] Total schema fetch time: {:.2}ms",
            total_start.elapsed().as_secs_f64() * 1000.0
        );

        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database,
            schemas,
            tables: Vec::new(),
            views: Vec::new(),
        }))
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        get_databases(&mut client)
    }

    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::ConnectionPerDatabase
    }

    fn object_facets(&self, table: &TableInfo) -> Vec<dbflux_core::ObjectFacet> {
        crate::facets::table_facets(table)
    }

    fn table_details(
        &self,
        _database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        let schema_name = schema.unwrap_or("public");
        log::debug!(
            "[SCHEMA] Fetching details for table: {}.{}",
            schema_name,
            table
        );

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        // Catalog queries return no rows both for absent relations and real zero-column tables.
        let exists = client
            .query_opt(
                r#"
                SELECT 1
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relname = $2
                  AND c.relkind IN ('r', 'v', 'm', 'p', 'f')
                "#,
                &[&schema_name, &table],
            )
            .map_err(|e| format_pg_query_error(&e))?;

        if exists.is_none() {
            return Err(DbError::ObjectNotFound(
                format!("Relation '{}.{}' not found", schema_name, table).into(),
            ));
        }

        let columns = get_columns(&mut client, schema_name, table)?;
        let indexes = get_indexes(&mut client, schema_name, table)?;
        let foreign_keys = get_foreign_keys(&mut client, schema_name, table)?;
        let constraints = get_constraints(&mut client, schema_name, table)?;
        let pseudo_columns = match get_system_columns(&mut client, schema_name, table) {
            Ok(names) => names,
            Err(error) => {
                log::warn!(
                    "[SCHEMA] Cannot read the system columns of {schema_name}.{table}: {error}"
                );
                Box::default()
            }
        };
        // A missing or unreadable TimescaleDB catalog only loses the time
        // series view; the table details still load.
        let hypertable = match crate::facets::hypertable_hint(&mut client, schema_name, table) {
            Ok(hint) => hint,
            Err(error) => {
                log::warn!(
                    "[SCHEMA] Cannot read the TimescaleDB dimensions of {schema_name}.{table}: {error}"
                );
                None
            }
        };

        log::debug!(
            "[SCHEMA] Table {}.{}: {} columns, {} indexes, {} FKs, {} constraints",
            schema_name,
            table,
            columns.len(),
            indexes.len(),
            foreign_keys.len(),
            constraints.len()
        );

        Ok(TableInfo {
            name: table.to_string(),
            schema: Some(schema_name.to_string()),
            columns: Some(columns),
            indexes: Some(IndexData::Relational(indexes)),
            foreign_keys: Some(foreign_keys),
            constraints: Some(constraints),
            sample_fields: None,
            presentation: dbflux_core::CollectionPresentation::DataGrid,
            child_items: None,
            storage_hints: hypertable.map(|hint| vec![hint]),
            pseudo_columns,
        })
    }

    fn schema_features(&self) -> SchemaFeatures {
        SchemaFeatures::FOREIGN_KEYS
            | SchemaFeatures::CHECK_CONSTRAINTS
            | SchemaFeatures::UNIQUE_CONSTRAINTS
            | SchemaFeatures::CUSTOM_TYPES
            | SchemaFeatures::FUNCTIONS
    }

    fn schema_types(
        &self,
        _database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<CustomTypeInfo>, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        get_custom_types(&mut client, schema_name)
    }

    fn schema_indexes(
        &self,
        _database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaIndexInfo>, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        get_schema_indexes(&mut client, schema_name)
    }

    fn schema_foreign_keys(
        &self,
        _database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaForeignKeyInfo>, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        get_schema_foreign_keys(&mut client, schema_name)
    }

    fn schema_columns(
        &self,
        _database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<SchemaColumnInfo>, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        get_all_columns_for_schema(&mut client, schema_name)
    }

    fn schema_routines(
        &self,
        _database: &str,
        schema: Option<&str>,
    ) -> Result<Vec<RoutineInfo>, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        get_schema_routines(&mut client, schema_name)
    }

    fn routine_definition(
        &self,
        _database: &str,
        schema: &str,
        specific_name: &str,
    ) -> Result<String, DbError> {
        // Parse out the bare name and the identity arguments from specific_name.
        // specific_name is formatted as "name(identity_args)", e.g. "add(integer, integer)".
        let (bare_name, identity_args) = if let Some(paren_pos) = specific_name.find('(') {
            let name = &specific_name[..paren_pos];
            let args = specific_name
                .get(paren_pos + 1..specific_name.len().saturating_sub(1))
                .unwrap_or("");
            (name, args)
        } else {
            (specific_name, "")
        };

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        // First look up the prokind so we can synthesize a body for aggregates/windows
        // instead of calling pg_get_functiondef (which errors for those kinds).
        let kind_rows = client
            .query(
                r#"
                SELECT p.prokind::char AS prokind
                FROM pg_catalog.pg_proc p
                JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = $1
                  AND p.proname = $2
                  AND pg_catalog.pg_get_function_identity_arguments(p.oid) = $3
                "#,
                &[&schema, &bare_name, &identity_args],
            )
            .map_err(|e| format_pg_query_error(&e))?;

        let prokind_char = kind_rows
            .first()
            .and_then(|r| {
                let s: &str = r.get("prokind");
                s.chars().next()
            })
            .unwrap_or('f');

        // Aggregate and window functions cannot be described via pg_get_functiondef.
        if prokind_char == 'a' || prokind_char == 'w' {
            let kind_label = if prokind_char == 'a' {
                "aggregate"
            } else {
                "window"
            };
            return Ok(format!(
                "-- {} {}\n-- Source definition not available via pg_get_functiondef for {} functions.\n",
                kind_label, specific_name, kind_label,
            ));
        }

        let def_rows = client
            .query(
                r#"
                SELECT pg_catalog.pg_get_functiondef(p.oid) AS definition
                FROM pg_catalog.pg_proc p
                JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = $1
                  AND p.proname = $2
                  AND pg_catalog.pg_get_function_identity_arguments(p.oid) = $3
                "#,
                &[&schema, &bare_name, &identity_args],
            )
            .map_err(|e| format_pg_query_error(&e))?;

        if let Some(row) = def_rows.first() {
            let definition: String = row.get("definition");
            Ok(definition)
        } else {
            Ok(format!(
                "-- Routine {} not found in schema {}.\n",
                specific_name, schema
            ))
        }
    }

    fn fetch_dependents(
        &self,
        _database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<dbflux_core::RelationRef>, DbError> {
        let schema_name = schema.unwrap_or("public");

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        fetch_dependents(&mut client, schema_name, table)
    }

    fn fetch_row_by_pk(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
        pk_column: &str,
        pk_value: &dbflux_core::Value,
    ) -> Result<Option<std::collections::HashMap<String, dbflux_core::Value>>, dbflux_core::DbError>
    {
        let pk_literal = POSTGRES_DIALECT.value_to_literal(pk_value);
        let sql = format!(
            "SELECT * FROM {}.{} WHERE {} = {} LIMIT 1",
            POSTGRES_DIALECT.quote_identifier(schema),
            POSTGRES_DIALECT.quote_identifier(table),
            POSTGRES_DIALECT.quote_identifier(pk_column),
            pk_literal,
        );

        let result = self.execute(&dbflux_core::QueryRequest::new(sql))?;
        let columns = result.columns;
        let Some(row) = result.rows.into_iter().next() else {
            return Ok(None);
        };

        let map = columns
            .into_iter()
            .zip(row)
            .map(|(col, val)| (col.name, val))
            .collect();

        Ok(Some(map))
    }

    /// Batched `fetch_row_by_pk`: one `WHERE pk IN (...)` statement per chunk
    /// of at most 100 values. Honors `projection`; an empty projection list
    /// falls back to `*` rather than emitting invalid SQL.
    fn fetch_rows_by_pks(
        &self,
        _database: &str,
        schema: &str,
        table: &str,
        pk_column: &str,
        values: &[dbflux_core::Value],
        projection: Option<&[String]>,
    ) -> Result<Vec<std::collections::HashMap<String, dbflux_core::Value>>, dbflux_core::DbError>
    {
        if values.is_empty() {
            return Ok(Vec::new());
        }

        let select_list = match projection {
            Some(columns) if !columns.is_empty() => columns
                .iter()
                .map(|column| POSTGRES_DIALECT.quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", "),
            _ => "*".to_string(),
        };

        let mut rows = Vec::with_capacity(values.len());
        for chunk in values.chunks(100) {
            let literals = chunk
                .iter()
                .map(|value| POSTGRES_DIALECT.value_to_literal(value))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT {} FROM {}.{} WHERE {} IN ({})",
                select_list,
                POSTGRES_DIALECT.quote_identifier(schema),
                POSTGRES_DIALECT.quote_identifier(table),
                POSTGRES_DIALECT.quote_identifier(pk_column),
                literals,
            );

            let result = self.execute(&dbflux_core::QueryRequest::new(sql))?;
            let columns = result.columns;
            for row in result.rows {
                rows.push(
                    columns
                        .iter()
                        .zip(row)
                        .map(|(column, value)| (column.name.clone(), value))
                        .collect(),
                );
            }
        }

        Ok(rows)
    }

    fn referenced_tables(&self, query: &str) -> Option<Vec<dbflux_core::QueryTableRef>> {
        Some(dbflux_core::extract_referenced_tables(query))
    }

    fn code_generators(&self) -> Vec<CodeGeneratorInfo> {
        postgres_code_generators()
    }

    fn generate_code(&self, generator_id: &str, table: &TableInfo) -> Result<String, DbError> {
        match generator_id {
            "select_star" => Ok(generate_select_star(&POSTGRES_DIALECT, table, 100)),
            "insert" => Ok(generate_insert_template(&POSTGRES_DIALECT, table)),
            "update" => Ok(generate_update_template(&POSTGRES_DIALECT, table)),
            "delete" => Ok(generate_delete_template(&POSTGRES_DIALECT, table)),
            "create_table" => Ok(generate_create_table(&POSTGRES_DIALECT, table)),
            "truncate" => Ok(generate_truncate(&POSTGRES_DIALECT, table)),
            "drop_table" => Ok(generate_drop_table(&POSTGRES_DIALECT, table)),
            _ => Err(DbError::NotSupported(format!(
                "Code generator '{}' not supported",
                generator_id
            ))),
        }
    }

    fn update_row(&self, patch: &RowPatch) -> Result<CrudResult, DbError> {
        if !patch.identity.is_valid() {
            return Err(DbError::QueryFailed(
                "Cannot update row: invalid row identity (missing primary key)"
                    .to_string()
                    .into(),
            ));
        }

        if !patch.has_changes() {
            return Err(DbError::QueryFailed(
                "No changes to save".to_string().into(),
            ));
        }

        let builder = SqlQueryBuilder::new(&POSTGRES_DIALECT);
        let sql = builder.build_update(patch, true).ok_or_else(|| {
            DbError::QueryFailed("Failed to build UPDATE query".to_string().into())
        })?;

        log::debug!("[UPDATE] Executing: {}", sql);

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        let rows = client
            .query(&sql, &[])
            .map_err(|e| format_pg_query_error(&e))?;

        if rows.is_empty() {
            return Ok(CrudResult::empty());
        }

        // Invariant: rows is non-empty — checked above.
        #[allow(clippy::indexing_slicing)]
        let row = &rows[0];
        let returning_row: Row = (0..row.columns().len())
            .map(|i| postgres_value_to_value(row, i))
            .collect();

        Ok(crud_result_with_unsupported_types(returning_row))
    }

    fn insert_row(&self, insert: &RowInsert) -> Result<CrudResult, DbError> {
        if !insert.is_valid() {
            return Err(DbError::QueryFailed(
                "Cannot insert row: no columns specified".to_string().into(),
            ));
        }

        let builder = SqlQueryBuilder::new(&POSTGRES_DIALECT);
        let sql = builder.build_insert(insert, true).ok_or_else(|| {
            DbError::QueryFailed("Failed to build INSERT query".to_string().into())
        })?;

        log::debug!("[INSERT] Executing: {}", sql);

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        let rows = client
            .query(&sql, &[])
            .map_err(|e| format_pg_query_error(&e))?;

        if rows.is_empty() {
            return Ok(CrudResult::empty());
        }

        // Invariant: rows is non-empty — checked above.
        #[allow(clippy::indexing_slicing)]
        let row = &rows[0];
        let returning_row: Row = (0..row.columns().len())
            .map(|i| postgres_value_to_value(row, i))
            .collect();

        Ok(crud_result_with_unsupported_types(returning_row))
    }

    fn delete_row(&self, delete: &RowDelete) -> Result<CrudResult, DbError> {
        if !delete.is_valid() {
            return Err(DbError::QueryFailed(
                "Cannot delete row: invalid row identity (missing primary key)"
                    .to_string()
                    .into(),
            ));
        }

        let builder = SqlQueryBuilder::new(&POSTGRES_DIALECT);
        let sql = builder.build_delete(delete, true).ok_or_else(|| {
            DbError::QueryFailed("Failed to build DELETE query".to_string().into())
        })?;

        log::debug!("[DELETE] Executing: {}", sql);

        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        let rows = client
            .query(&sql, &[])
            .map_err(|e| format_pg_query_error(&e))?;

        if rows.is_empty() {
            return Ok(CrudResult::empty());
        }

        // Invariant: rows is non-empty — checked above.
        #[allow(clippy::indexing_slicing)]
        let row = &rows[0];
        let returning_row: Row = (0..row.columns().len())
            .map(|i| postgres_value_to_value(row, i))
            .collect();

        Ok(crud_result_with_unsupported_types(returning_row))
    }

    fn explain(&self, request: &ExplainRequest) -> Result<QueryResult, DbError> {
        // A query of the caller's goes through the single-statement guard: the
        // text is sent as one string, so a second statement after the first
        // would run, EXPLAIN or not.
        let sql = match &request.query {
            Some(query) => crate::plan::explain_statement(query)?,
            None => format!(
                "EXPLAIN (FORMAT JSON) SELECT * FROM {} LIMIT 100",
                request.table.quoted_with(self.dialect())
            ),
        };

        self.execute(&QueryRequest::new(sql).with_read_only(request.read_only))
    }

    fn query_plan(
        &self,
        request: &dbflux_core::QueryPlanRequest,
    ) -> Result<dbflux_core::QueryPlan, DbError> {
        let query_request = match request.mode {
            dbflux_core::QueryPlanMode::Estimate => {
                QueryRequest::new(crate::plan::explain_statement(&request.query)?)
            }
            dbflux_core::QueryPlanMode::Analyze => {
                // The statement runs, so the server must refuse writes even
                // when the classifier missed one (a volatile function):
                // `execute` runs a `read_only` request inside `BEGIN READ
                // ONLY` and always rolls it back.
                let mut query_request =
                    QueryRequest::new(crate::plan::analyze_explain_statement(&request.query)?);
                query_request.read_only = dbflux_core::ReadOnlyEnforcement::Required;
                query_request
            }
        };
        let result = self.execute(&query_request)?;
        crate::plan::parse_explain_json(&crate::plan::raw_plan_from_result(&result)?)
    }

    fn describe_table(&self, request: &DescribeRequest) -> Result<QueryResult, DbError> {
        let schema = request.table.schema.as_deref().unwrap_or("public");
        let escaped_schema = schema.replace('\'', "''");
        let escaped_table = request.table.name.replace('\'', "''");

        let sql = format!(
            "SELECT \
                a.attname AS column_name, \
                format_type(a.atttypid, a.atttypmod) AS data_type, \
                CASE WHEN a.attnotnull THEN 'NO' ELSE 'YES' END AS is_nullable, \
                pg_get_expr(d.adbin, d.adrelid) AS column_default, \
                CASE WHEN a.atttypmod > 0 AND t.typname IN ('varchar', 'bpchar') \
                     THEN a.atttypmod - 4 \
                     ELSE NULL \
                END AS character_maximum_length \
            FROM pg_attribute a \
            JOIN pg_class c ON c.oid = a.attrelid \
            JOIN pg_namespace n ON n.oid = c.relnamespace \
            JOIN pg_type t ON t.oid = a.atttypid \
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
            WHERE n.nspname = '{}' \
              AND c.relname = '{}' \
              AND a.attnum > 0 \
              AND NOT a.attisdropped \
            ORDER BY a.attnum",
            escaped_schema, escaped_table
        );

        self.execute(&QueryRequest::new(sql))
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &POSTGRES_DIALECT
    }

    fn code_generator(&self) -> &dyn CodeGenerator {
        &POSTGRES_CODE_GENERATOR
    }

    fn query_generator(&self) -> Option<&dyn QueryGenerator> {
        Some(&crate::vector::POSTGRES_QUERY_GENERATOR)
    }

    fn identity_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<String>, DbError> {
        let result = self.execute(&QueryRequest::new(postgres_identity_columns_sql(
            schema, table,
        )))?;
        Ok(first_column_text(result))
    }

    fn sequence_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<String>, DbError> {
        let result = self.execute(&QueryRequest::new(postgres_sequence_columns_sql(
            schema, table,
        )))?;
        Ok(first_column_text(result))
    }

    fn generated_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<String>, DbError> {
        let result = self.execute(&QueryRequest::new(postgres_generated_columns_sql(
            schema, table,
        )))?;
        Ok(first_column_text(result))
    }

    fn plan_semantic_request(&self, request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
        plan_postgres_semantic_request(request)
    }

    fn build_truncate_sql(&self, table: &str) -> Result<String, DbError> {
        Ok(truncate_table_statement(table))
    }

    fn build_drop_index_sql(
        &self,
        index_name: &str,
        _table_name: Option<&str>,
        if_exists: bool,
    ) -> Result<String, DbError> {
        Ok(drop_index_statement(index_name, if_exists))
    }

    fn version_query(&self) -> Result<&'static str, DbError> {
        Ok(VERSION_QUERY)
    }

    fn supports_transactional_ddl(&self) -> bool {
        true
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        let mut client = self
            .client
            .lock()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        let schemas = get_schemas(&mut client)?;

        let mut all_tables = Vec::new();
        let mut all_views = Vec::new();
        let mut custom_types = Vec::new();

        for schema in schemas {
            all_tables.extend(schema.tables);
            all_views.extend(schema.views);
            if let Some(types) = schema.custom_types {
                custom_types.extend(types);
            }
        }

        log::debug!(
            "[SCHEMA] schema_for_database({}): {} tables, {} views, {} custom types",
            database,
            all_tables.len(),
            all_views.len(),
            custom_types.len()
        );

        Ok(DbSchemaInfo {
            name: database.to_string(),
            tables: all_tables,
            views: all_views,
            custom_types: if custom_types.is_empty() {
                None
            } else {
                Some(custom_types)
            },
        })
    }
}

impl RelationalConnection for PostgresConnection {}

/// SQL text of `build_truncate_sql`, kept as a pure function so the exact
/// generated statement is testable without a live server.
fn truncate_table_statement(table: &str) -> String {
    let quoted_table = POSTGRES_DIALECT.quote_identifier(table);
    format!("TRUNCATE {} RESTART IDENTITY CASCADE", quoted_table)
}

/// SQL text of `build_drop_index_sql`, kept as a pure function so the exact
/// generated statement is testable without a live server.
fn drop_index_statement(index_name: &str, if_exists: bool) -> String {
    let quoted_index = POSTGRES_DIALECT.quote_identifier(index_name);
    if if_exists {
        format!("DROP INDEX IF EXISTS {} CASCADE", quoted_index)
    } else {
        format!("DROP INDEX {} CASCADE", quoted_index)
    }
}

/// SQL text of `version_query`, kept as a constant so the exact query is
/// testable without a live server.
const VERSION_QUERY: &str = "SELECT version()";

#[cfg(test)]
mod sql_statement_tests {
    use super::*;

    #[test]
    fn truncate_table_statement_matches_the_driver_contract() {
        assert_eq!(
            truncate_table_statement("users"),
            "TRUNCATE \"users\" RESTART IDENTITY CASCADE"
        );
    }

    #[test]
    fn drop_index_statement_matches_the_driver_contract() {
        assert_eq!(
            drop_index_statement("idx_users_email", false),
            "DROP INDEX \"idx_users_email\" CASCADE"
        );
        assert_eq!(
            drop_index_statement("idx_users_email", true),
            "DROP INDEX IF EXISTS \"idx_users_email\" CASCADE"
        );
    }

    #[test]
    fn version_query_is_the_postgres_version_select() {
        assert_eq!(VERSION_QUERY, "SELECT version()");
    }
}

impl ConnectionExt for PostgresConnection {
    fn as_relational(&self) -> Option<&dyn RelationalConnection> {
        Some(self)
    }

    fn as_document(&self) -> Option<&dyn DocumentConnection> {
        None
    }

    fn as_keyvalue(&self) -> Option<&dyn KeyValueConnection> {
        None
    }
}

fn get_databases(client: &mut Client) -> Result<Vec<DatabaseInfo>, DbError> {
    let current = get_current_database(client)?;

    let rows = client
        .query(
            r#"
            SELECT datname
            FROM pg_database
            WHERE datistemplate = false
            ORDER BY datname
            "#,
            &[],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows
        .iter()
        .map(|row| {
            let name: String = row.get(0);
            let is_current = current.as_ref() == Some(&name);
            DatabaseInfo { name, is_current }
        })
        .collect())
}

fn get_current_database(client: &mut Client) -> Result<Option<String>, DbError> {
    let rows = client
        .query("SELECT current_database()", &[])
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows.first().map(|row| row.get(0)))
}

fn get_schemas(client: &mut Client) -> Result<Vec<DbSchemaInfo>, DbError> {
    let phase_start = Instant::now();
    let schema_rows = client
        .query(
            r#"
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
            ORDER BY schema_name
            "#,
            &[],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    log::debug!(
        "[SCHEMA] Found {} schemas in {:.2}ms",
        schema_rows.len(),
        phase_start.elapsed().as_secs_f64() * 1000.0
    );

    // Two queries for the whole catalog instead of two per schema: each
    // round trip counts over a tunnel, and a database with hundreds of
    // schemas made connecting slow.
    let phase_start = Instant::now();
    let mut tables_by_schema = get_tables_by_schema(client)?;
    let mut views_by_schema = get_views_by_schema(client)?;

    let schemas: Vec<DbSchemaInfo> = schema_rows
        .iter()
        .map(|row| {
            let schema_name: String = row.get(0);
            DbSchemaInfo {
                tables: tables_by_schema.remove(&schema_name).unwrap_or_default(),
                views: views_by_schema.remove(&schema_name).unwrap_or_default(),
                name: schema_name,
                custom_types: None,
            }
        })
        .collect();

    log::debug!(
        "[SCHEMA] Listed tables and views of {} schemas in {:.2}ms",
        schemas.len(),
        phase_start.elapsed().as_secs_f64() * 1000.0
    );

    Ok(schemas)
}

/// The base tables of every user schema, grouped by schema and sorted by name.
fn get_tables_by_schema(client: &mut Client) -> Result<HashMap<String, Vec<TableInfo>>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_type = 'BASE TABLE'
              AND table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
            ORDER BY table_schema, table_name
            "#,
            &[],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut tables: HashMap<String, Vec<TableInfo>> = HashMap::new();
    for row in &rows {
        let schema: String = row.get(0);
        let name: String = row.get(1);
        tables.entry(schema.clone()).or_default().push(TableInfo {
            name,
            schema: Some(schema),
            columns: None,
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: dbflux_core::CollectionPresentation::DataGrid,
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        });
    }

    Ok(tables)
}

/// The views of every user schema, grouped by schema and sorted by name.
fn get_views_by_schema(client: &mut Client) -> Result<HashMap<String, Vec<ViewInfo>>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT table_schema, table_name
            FROM information_schema.views
            WHERE table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
            ORDER BY table_schema, table_name
            "#,
            &[],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut views: HashMap<String, Vec<ViewInfo>> = HashMap::new();
    for row in &rows {
        let schema: String = row.get(0);
        views.entry(schema.clone()).or_default().push(ViewInfo {
            name: row.get(1),
            schema: Some(schema),
        });
    }

    Ok(views)
}

#[allow(dead_code)]
fn get_columns(client: &mut Client, schema: &str, table: &str) -> Result<Vec<ColumnInfo>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                a.attname AS column_name,
                format_type(a.atttypid, a.atttypmod) AS type_name,
                NOT a.attnotnull AS nullable,
                pg_get_expr(d.adbin, d.adrelid) AS column_default,
                COALESCE(
                    (SELECT true FROM pg_index ix
                     WHERE ix.indrelid = c.oid
                       AND ix.indisprimary
                       AND a.attnum = ANY(ix.indkey)),
                    false
                ) AS is_pk,
                a.atttypid AS type_oid
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
            WHERE n.nspname = $1
              AND c.relname = $2
              AND a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY a.attnum
            "#,
            &[&schema, &table],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let enum_values = fetch_enum_values_for_columns(client, schema, table)?;

    let mut columns: Vec<ColumnInfo> = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        let type_oid: u32 = row.get(5);
        let mut column = ColumnInfo {
            name: row.get(0),
            type_name: row.get(1),
            nullable: row.get(2),
            default_value: row.get(3),
            is_primary_key: row.get(4),
            enum_values: None,
        };
        if let Some(values) = enum_values.get(&type_oid) {
            column.enum_values = Some(values.clone());
        }
        columns.push(column);
    }

    Ok(columns)
}

/// Fetch enum values for all enum-typed columns in a table, keyed by the
/// column's type OID. Keys must be OIDs, not `type_name`: `format_type`
/// schema-qualifies types outside `search_path` (e.g. `other.mood`), so a
/// bare-name lookup would silently miss them.
fn fetch_enum_values_for_columns(
    client: &mut Client,
    schema: &str,
    table: &str,
) -> Result<HashMap<u32, Vec<String>>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                a.atttypid,
                array_agg(e.enumlabel ORDER BY e.enumsortorder) AS enum_values
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_enum e ON e.enumtypid = a.atttypid
            WHERE n.nspname = $1
              AND c.relname = $2
              AND a.attnum > 0
              AND NOT a.attisdropped
            GROUP BY a.atttypid
            "#,
            &[&schema, &table],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut result = HashMap::new();
    for row in rows {
        let type_oid: u32 = row.get(0);
        let values: Vec<String> = row.get(1);
        result.insert(type_oid, values);
    }
    Ok(result)
}

fn get_all_columns_for_schema(
    client: &mut Client,
    schema: &str,
) -> Result<Vec<SchemaColumnInfo>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                c.relname AS table_name,
                a.attname AS column_name,
                format_type(a.atttypid, a.atttypmod) AS type_name,
                NOT a.attnotnull AS nullable,
                pg_get_expr(d.adbin, d.adrelid) AS column_default,
                COALESCE(
                    (SELECT true FROM pg_index ix
                     WHERE ix.indrelid = c.oid
                       AND ix.indisprimary
                       AND a.attnum = ANY(ix.indkey)),
                    false
                ) AS is_pk,
                (SELECT array_agg(e.enumlabel ORDER BY e.enumsortorder)
                 FROM pg_enum e WHERE e.enumtypid = a.atttypid) AS enum_values
            FROM pg_attribute a
            JOIN pg_class c ON c.oid = a.attrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
            WHERE n.nspname = $1
              -- Indexes ('i'/'I') and composite types ('c') carry attributes
              -- that are not columns. Sequences ('S') are excluded because a
              -- serial/identity primary key creates one and this seam returns
              -- untyped rows, so the caller cannot tell it from a table.
              AND c.relkind NOT IN ('i', 'I', 'c', 'S')
              AND a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY c.relname, a.attnum
            "#,
            &[&schema],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows
        .iter()
        .map(|row| SchemaColumnInfo {
            table_name: row.get(0),
            column: ColumnInfo {
                name: row.get(1),
                type_name: row.get(2),
                nullable: row.get(3),
                default_value: row.get(4),
                is_primary_key: row.get(5),
                enum_values: row.get(6),
            },
        })
        .collect())
}

#[allow(dead_code)]
fn get_all_indexes_for_schema(
    client: &mut Client,
    schema: &str,
) -> Result<HashMap<String, Vec<IndexInfo>>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                t.relname as table_name,
                i.relname as index_name,
                array_agg(a.attname ORDER BY k.n) as columns,
                ix.indisunique as is_unique,
                ix.indisprimary as is_primary
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, n) ON true
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
            WHERE n.nspname = $1
            GROUP BY t.relname, i.relname, ix.indisunique, ix.indisprimary
            ORDER BY t.relname, i.relname
            "#,
            &[&schema],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut result: HashMap<String, Vec<IndexInfo>> = HashMap::new();

    for row in rows {
        let table_name: String = row.get(0);
        let columns: Vec<String> = row.get(2);
        let index = IndexInfo {
            name: row.get(1),
            columns,
            is_unique: row.get(3),
            is_primary: row.get(4),
        };
        result.entry(table_name).or_default().push(index);
    }

    Ok(result)
}

#[allow(dead_code)]
fn get_indexes(client: &mut Client, schema: &str, table: &str) -> Result<Vec<IndexInfo>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                i.relname as index_name,
                array_agg(a.attname ORDER BY k.n) as columns,
                ix.indisunique as is_unique,
                ix.indisprimary as is_primary
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, n) ON true
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
            WHERE n.nspname = $1 AND t.relname = $2
            GROUP BY i.relname, ix.indisunique, ix.indisprimary
            ORDER BY i.relname
            "#,
            &[&schema, &table],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows
        .iter()
        .map(|row| {
            let columns: Vec<String> = row.get(1);
            IndexInfo {
                name: row.get(0),
                columns,
                is_unique: row.get(2),
                is_primary: row.get(3),
            }
        })
        .collect())
}

fn get_foreign_keys(
    client: &mut Client,
    schema: &str,
    table: &str,
) -> Result<Vec<ForeignKeyInfo>, DbError> {
    // Introspect pg_constraint directly: the four-way information_schema join
    // was expensive, and key_column_usage joined against constraint_column_usage
    // pairs composite-FK columns only by luck. conkey/confkey are unnested
    // together so local and referenced columns pair positionally.
    let rows = client
        .query(
            r#"
            SELECT
                con.conname::text,
                la.attname::text,
                rn.nspname::text AS referenced_schema,
                rt.relname::text AS referenced_table,
                ra.attname::text AS referenced_column,
                CASE con.confdeltype
                    WHEN 'a' THEN NULL WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
                    WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT'
                END::text AS delete_rule,
                CASE con.confupdtype
                    WHEN 'a' THEN NULL WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
                    WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT'
                END::text AS update_rule
            FROM pg_catalog.pg_constraint con
            JOIN pg_catalog.pg_class r ON r.oid = con.conrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
            JOIN LATERAL unnest(con.conkey, con.confkey)
                WITH ORDINALITY AS k(local_attnum, ref_attnum, ord) ON true
            JOIN pg_catalog.pg_attribute la
                ON la.attrelid = con.conrelid AND la.attnum = k.local_attnum
            JOIN pg_catalog.pg_attribute ra
                ON ra.attrelid = con.confrelid AND ra.attnum = k.ref_attnum
            JOIN pg_catalog.pg_class rt ON rt.oid = con.confrelid
            JOIN pg_catalog.pg_namespace rn ON rn.oid = rt.relnamespace
            WHERE con.contype = 'f'
                AND n.nspname = $1
                AND r.relname = $2
            ORDER BY con.conname, k.ord
            "#,
            &[&schema, &table],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut builder = ForeignKeyBuilder::new();

    for row in &rows {
        let name: String = row.get(0);
        let column: String = row.get(1);
        let referenced_schema: Option<String> = row.get(2);
        let referenced_table: String = row.get(3);
        let referenced_column: String = row.get(4);
        let on_delete: Option<String> =
            row.get::<_, Option<String>>(5).filter(|s| s != "NO ACTION");
        let on_update: Option<String> =
            row.get::<_, Option<String>>(6).filter(|s| s != "NO ACTION");

        builder.add_column(
            name,
            column,
            referenced_schema,
            referenced_table,
            referenced_column,
            on_update,
            on_delete,
        );
    }

    let fks = builder.build_sorted();

    log::debug!(
        "[SCHEMA] get_foreign_keys for {}.{}: {} FKs found",
        schema,
        table,
        fks.len()
    );

    Ok(fks)
}

/// Reads the system columns of a relation (`ctid`, `xmin`, `tableoid`, ...),
/// which a query may name although they are not user columns:
/// <https://www.postgresql.org/docs/current/ddl-system-columns.html>.
///
/// The catalog lists them as the `pg_attribute` rows with a negative `attnum`
/// (<https://www.postgresql.org/docs/current/catalog-pg-attribute.html>), so
/// the answer follows the relation: tables, partitioned, materialized and
/// foreign tables have them, a view has none.
const SYSTEM_COLUMNS_QUERY: &str = r#"
    SELECT a.attname
    FROM pg_catalog.pg_attribute a
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1
      AND c.relname = $2
      AND a.attnum < 0
    ORDER BY a.attnum DESC
"#;

fn get_system_columns(
    client: &mut Client,
    schema: &str,
    table: &str,
) -> Result<Box<[String]>, DbError> {
    let rows = client
        .query(SYSTEM_COLUMNS_QUERY, &[&schema, &table])
        .map_err(|e| format_pg_query_error(&e))?;

    rows.iter()
        .map(|row| {
            row.try_get::<_, String>(0)
                .map_err(|e| format_pg_query_error(&e))
        })
        .collect()
}

fn get_constraints(
    client: &mut Client,
    schema: &str,
    table: &str,
) -> Result<Vec<ConstraintInfo>, DbError> {
    // pg_constraint keeps the CHECK/UNIQUE scope; conbin is deparsed directly
    // because pg_get_constraintdef would wrap the expression as CHECK (...).
    // contype 'c' < 'u' preserves the old CHECK-before-UNIQUE ordering.
    let rows = client
        .query(
            r#"
            SELECT
                con.conname::text,
                con.contype::text,
                COALESCE(
                    ARRAY_AGG(la.attname::text ORDER BY k.ord),
                    ARRAY[]::text[]
                ) AS columns,
                CASE WHEN con.contype = 'c'
                    THEN pg_get_expr(con.conbin, con.conrelid)
                END AS check_clause
            FROM pg_catalog.pg_constraint con
            JOIN pg_catalog.pg_class r ON r.oid = con.conrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
            LEFT JOIN LATERAL unnest(con.conkey)
                WITH ORDINALITY AS k(local_attnum, ord) ON true
            LEFT JOIN pg_catalog.pg_attribute la
                ON la.attrelid = con.conrelid AND la.attnum = k.local_attnum
            WHERE con.contype IN ('c', 'u')
                AND n.nspname = $1
                AND r.relname = $2
            GROUP BY con.conname, con.contype, con.conbin, con.conrelid
            ORDER BY con.contype, con.conname
            "#,
            &[&schema, &table],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows
        .iter()
        .filter_map(|row| {
            let name: String = row.try_get(0).ok()?;
            let contype: String = row.try_get(1).ok()?;
            let columns: Vec<String> = row.try_get(2).ok().unwrap_or_default();
            let check_clause: Option<String> = row.try_get(3).ok().flatten();

            let kind = match contype.as_str() {
                "c" => ConstraintKind::Check,
                "u" => ConstraintKind::Unique,
                _ => return None,
            };

            Some(ConstraintInfo {
                name,
                kind,
                columns,
                check_clause,
            })
        })
        .collect())
}

fn get_custom_types(client: &mut Client, schema: &str) -> Result<Vec<CustomTypeInfo>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                t.typname as name,
                n.nspname as schema,
                CASE
                    WHEN t.typtype = 'e' THEN 'enum'
                    WHEN t.typtype = 'd' THEN 'domain'
                    WHEN t.typtype = 'c' THEN 'composite'
                    ELSE 'other'
                END as kind,
                CASE
                    WHEN t.typtype = 'e' THEN (
                        SELECT array_agg(e.enumlabel ORDER BY e.enumsortorder)
                        FROM pg_enum e WHERE e.enumtypid = t.oid
                    )
                    ELSE NULL
                END as enum_values,
                CASE
                    WHEN t.typtype = 'd' THEN (
                        pg_catalog.format_type(t.typbasetype, t.typtypmod)
                    )
                    ELSE NULL
                END as base_type
            FROM pg_type t
            JOIN pg_namespace n ON t.typnamespace = n.oid
            WHERE n.nspname = $1
                AND t.typtype IN ('e', 'd', 'c')
                AND NOT EXISTS (
                    SELECT 1 FROM pg_class c
                    WHERE c.reltype = t.oid AND c.relkind = 'r'
                )
            ORDER BY t.typtype, t.typname
            "#,
            &[&schema],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows
        .iter()
        .filter_map(|row| {
            let name: String = row.get(0);
            let schema: String = row.get(1);
            let kind_str: String = row.get(2);
            let enum_values: Option<Vec<String>> = row.get(3);
            let base_type: Option<String> = row.get(4);

            let kind = match kind_str.as_str() {
                "enum" => CustomTypeKind::Enum,
                "domain" => CustomTypeKind::Domain,
                "composite" => CustomTypeKind::Composite,
                _ => return None,
            };

            Some(CustomTypeInfo {
                name,
                schema: Some(schema),
                kind,
                enum_values,
                base_type,
            })
        })
        .collect())
}

fn needs_postgres_text_comparison_cast(type_name: &str) -> bool {
    let normalized = type_name.to_ascii_lowercase();
    normalized == "uuid" || normalized == "tsvector" || normalized == "tsquery"
}

/// Convert a Value to a safe PostgreSQL literal string, guided by the target
/// column's driver-reported type.
///
/// When the column is an array type, this emits a typed `ARRAY[...]::T[]`
/// literal so that round-trip insert/update against `text[]`, `int4[]`, etc.
/// works regardless of whether the cell value arrived as `Value::Array`
/// (untouched from the driver) or `Value::Json(s)` (user edited the cell as
/// a JSON array text). For non-array columns it falls back to the untyped
/// formatter.
fn value_to_pg_literal_typed(value: &Value, col_type: Option<&str>) -> String {
    if let Some(ty) = col_type
        && let Some(elem_type) = pg_array_element_type(ty)
    {
        return format_pg_array_literal(value, elem_type);
    }

    value_to_pg_literal(value)
}

/// Returns the canonical PostgreSQL element type for an array column type,
/// or None if the type is not an array.
///
/// Accepts both the internal name (`_text`, `_int4`) returned by the
/// `postgres` crate via `Type::name()` and the SQL-level name (`text[]`,
/// `int4[]`) that may come from other paths like `information_schema`.
fn pg_array_element_type(type_name: &str) -> Option<&'static str> {
    let normalized = type_name.trim().to_ascii_lowercase();

    let elem = normalized
        .strip_prefix('_')
        .or_else(|| normalized.strip_suffix("[]").map(str::trim))?;

    // Map driver-reported element names to a canonical PostgreSQL type name
    // suitable for use in an `::T[]` cast. Unknown element types fall back
    // to `text` — safer than failing the literal emission, and the server
    // will reject the cast if it really doesn't fit.
    Some(match elem {
        "bool" | "boolean" => "boolean",
        "int2" | "smallint" => "int2",
        "int4" | "integer" | "int" => "int4",
        "int8" | "bigint" => "int8",
        "float4" | "real" => "float4",
        "float8" | "double precision" => "float8",
        "numeric" | "decimal" => "numeric",
        "text" => "text",
        "varchar" | "character varying" => "varchar",
        "bpchar" | "character" => "bpchar",
        "uuid" => "uuid",
        "json" => "json",
        "jsonb" => "jsonb",
        "date" => "date",
        "time" => "time",
        "timestamp" => "timestamp",
        "timestamptz" => "timestamptz",
        "inet" => "inet",
        "citext" => "citext",
        "name" => "name",
        _ => "text",
    })
}

/// Build a typed `ARRAY[...]::elem[]` literal for the given value and
/// element type.
///
/// Accepts:
/// - `Value::Null` — emitted as `NULL::elem[]`.
/// - `Value::Array(items)` — items formatted individually as untyped PG
///   literals.
/// - `Value::Json(s)` — `s` is parsed as a JSON array (so a user-edited cell
///   containing `["a","b"]` round-trips). Falls back to a Json fallback if
///   parsing fails.
/// - Any other variant — passed through `value_to_pg_literal` and wrapped as
///   `ARRAY[<lit>]::elem[]`.
fn format_pg_array_literal(value: &Value, elem_type: &str) -> String {
    match value {
        Value::Null => format!("NULL::{}[]", elem_type),

        Value::Array(items) => {
            let lits: Vec<String> = items.iter().map(value_to_pg_literal).collect();
            format!("ARRAY[{}]::{}[]", lits.join(", "), elem_type)
        }

        Value::Json(s) => match serde_json::from_str::<JsonValue>(s) {
            Ok(JsonValue::Array(items)) => {
                let lits: Vec<String> = items.iter().map(json_value_to_pg_literal).collect();
                format!("ARRAY[{}]::{}[]", lits.join(", "), elem_type)
            }
            // Non-array JSON for an array column is a real type mismatch —
            // surface it by letting the server reject the cast rather than
            // silently mangling the data.
            _ => format!("{}::{}[]", pg_quote_string(s), elem_type),
        },

        other => format!("ARRAY[{}]::{}[]", value_to_pg_literal(other), elem_type),
    }
}

/// Convert a JSON scalar to a PostgreSQL literal suitable as an array element.
fn json_value_to_pg_literal(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "NULL".to_string(),
        JsonValue::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        JsonValue::Number(n) => n.to_string(),
        JsonValue::String(s) => pg_quote_string(s),
        // Nested objects/arrays in a flat array column don't have a clean
        // mapping; pass the raw JSON text through as a quoted string and let
        // the server error if the destination element type can't take it.
        JsonValue::Array(_) | JsonValue::Object(_) => pg_quote_string(&value.to_string()),
    }
}

/// Convert a Value to a safe PostgreSQL literal string.
///
/// Uses escaped single-quoted literals for readable generated SQL.
pub(crate) fn value_to_pg_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => {
            if f.is_nan() {
                "'NaN'::float8".to_string()
            } else if f.is_infinite() {
                if f.is_sign_positive() {
                    "'Infinity'::float8".to_string()
                } else {
                    "'-Infinity'::float8".to_string()
                }
            } else {
                format!("{}::float8", f)
            }
        }
        Value::Decimal(s) => format!("'{}'::numeric", pg_escape_string(s)),
        Value::Text(s) => pg_quote_string(s),
        Value::Json(s) => format!("{}::jsonb", pg_quote_string(s)),
        Value::Bytes(b) => format!("'\\x{}'::bytea", hex::encode(b)),
        Value::DateTime(dt) => format!("'{}'::timestamptz", dt.to_rfc3339()),
        Value::Date(d) => format!("'{}'::date", d.format("%Y-%m-%d")),
        Value::Time(t) => format!("'{}'::time", t.format("%H:%M:%S%.f")),
        Value::ObjectId(id) => pg_quote_string(id),
        Value::Unsupported(_) => "NULL".to_string(),
        Value::Array(arr) => {
            let json = serde_json::to_string(arr).unwrap_or_else(|_| "[]".to_string());
            format!("{}::jsonb", pg_quote_string(&json))
        }
        Value::Document(doc) => {
            let json = serde_json::to_string(doc).unwrap_or_else(|_| "{}".to_string());
            format!("{}::jsonb", pg_quote_string(&json))
        }
    }
}

/// Escape a string for use inside a PostgreSQL single-quoted literal.
fn pg_escape_string(s: &str) -> String {
    s.replace('\'', "''")
}

/// Quote a string as a PostgreSQL literal.
pub(crate) fn pg_quote_string(s: &str) -> String {
    format!("'{}'", pg_escape_string(s))
}

/// Wrapper that decodes textual PostgreSQL values.
///
/// The `postgres` crate's `FromSql<String>` only accepts TEXT/VARCHAR/BPCHAR OIDs,
/// so custom types (enums, domains, composites) fail silently. This wrapper accepts
/// text-compatible custom types and reads the raw bytes as UTF-8.
struct PgText(String);

fn is_textual_pg_type(ty: &Type) -> bool {
    match ty.name() {
        "text" | "varchar" | "bpchar" | "name" | "citext" => true,
        _ => match ty.kind() {
            Kind::Enum(_) => true,
            Kind::Domain(inner) => is_textual_pg_type(inner),
            _ => false,
        },
    }
}

impl<'a> FromSql<'a> for PgText {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(PgText(std::str::from_utf8(raw)?.to_string()))
    }

    fn accepts(ty: &Type) -> bool {
        is_textual_pg_type(ty)
    }
}

struct PgVectorText(String);

fn pgvector_decode_error(message: &'static str) -> Box<dyn std::error::Error + Sync + Send> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

fn read_pgvector_u16(
    raw: &[u8],
    offset: usize,
) -> Result<u16, Box<dyn std::error::Error + Sync + Send>> {
    let bytes = raw
        .get(offset..offset + 2)
        .ok_or_else(|| pgvector_decode_error("pgvector payload ended unexpectedly"))?
        .try_into()
        .map_err(|_| pgvector_decode_error("invalid pgvector u16 payload"))?;

    Ok(u16::from_be_bytes(bytes))
}

fn read_pgvector_i32(
    raw: &[u8],
    offset: usize,
) -> Result<i32, Box<dyn std::error::Error + Sync + Send>> {
    let bytes = raw
        .get(offset..offset + 4)
        .ok_or_else(|| pgvector_decode_error("pgvector payload ended unexpectedly"))?
        .try_into()
        .map_err(|_| pgvector_decode_error("invalid pgvector i32 payload"))?;

    Ok(i32::from_be_bytes(bytes))
}

fn read_pgvector_f32(
    raw: &[u8],
    offset: usize,
) -> Result<f32, Box<dyn std::error::Error + Sync + Send>> {
    let bytes = raw
        .get(offset..offset + 4)
        .ok_or_else(|| pgvector_decode_error("pgvector payload ended unexpectedly"))?
        .try_into()
        .map_err(|_| pgvector_decode_error("invalid pgvector float payload"))?;
    let value = f32::from_be_bytes(bytes);

    if !value.is_finite() {
        return Err(pgvector_decode_error("pgvector values must be finite"));
    }

    Ok(value)
}

fn decode_pgvector_dense(
    raw: &[u8],
    element_size: usize,
    decode_element: impl Fn(&[u8], usize) -> Result<f32, Box<dyn std::error::Error + Sync + Send>>,
) -> Result<PgVectorText, Box<dyn std::error::Error + Sync + Send>> {
    let dimension = usize::from(read_pgvector_u16(raw, 0)?);
    let reserved = read_pgvector_u16(raw, 2)?;

    if dimension == 0 || reserved != 0 {
        return Err(pgvector_decode_error("invalid pgvector dense header"));
    }

    let payload_size = dimension
        .checked_mul(element_size)
        .ok_or_else(|| pgvector_decode_error("pgvector dimension is too large"))?;
    let expected_length = 4usize
        .checked_add(payload_size)
        .ok_or_else(|| pgvector_decode_error("pgvector payload is too large"))?;

    if raw.len() != expected_length {
        return Err(pgvector_decode_error(
            "invalid pgvector dense payload length",
        ));
    }

    let values = (0..dimension)
        .map(|index| decode_element(raw, 4 + index * element_size))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PgVectorText(format_pgvector_dense(&values)))
}

fn decode_pgvector_vector(
    raw: &[u8],
) -> Result<PgVectorText, Box<dyn std::error::Error + Sync + Send>> {
    decode_pgvector_dense(raw, 4, read_pgvector_f32)
}

fn decode_pgvector_halfvec(
    raw: &[u8],
) -> Result<PgVectorText, Box<dyn std::error::Error + Sync + Send>> {
    decode_pgvector_dense(raw, 2, |raw, offset| {
        let bits = read_pgvector_u16(raw, offset)?;
        let value = f16::from_bits(bits).to_f32();

        if !value.is_finite() {
            return Err(pgvector_decode_error("pgvector values must be finite"));
        }

        Ok(value)
    })
}

fn decode_pgvector_sparsevec(
    raw: &[u8],
) -> Result<PgVectorText, Box<dyn std::error::Error + Sync + Send>> {
    let dimension = read_pgvector_i32(raw, 0)?;
    let non_zero_count = read_pgvector_i32(raw, 4)?;
    let reserved = read_pgvector_i32(raw, 8)?;

    if dimension <= 0 || non_zero_count < 0 || non_zero_count > dimension || reserved != 0 {
        return Err(pgvector_decode_error("invalid pgvector sparse header"));
    }

    let non_zero_count = usize::try_from(non_zero_count)
        .map_err(|_| pgvector_decode_error("invalid pgvector sparse count"))?;
    let values_size = non_zero_count
        .checked_mul(8)
        .ok_or_else(|| pgvector_decode_error("pgvector payload is too large"))?;
    let expected_length = 12usize
        .checked_add(values_size)
        .ok_or_else(|| pgvector_decode_error("pgvector payload is too large"))?;

    if raw.len() != expected_length {
        return Err(pgvector_decode_error(
            "invalid pgvector sparse payload length",
        ));
    }

    let dimension = usize::try_from(dimension)
        .map_err(|_| pgvector_decode_error("invalid pgvector sparse dimension"))?;
    let values_offset = 12 + non_zero_count * 4;
    let mut previous_index = None;
    let mut entries = Vec::with_capacity(non_zero_count);

    for position in 0..non_zero_count {
        let index = read_pgvector_i32(raw, 12 + position * 4)?;
        let index = usize::try_from(index)
            .map_err(|_| pgvector_decode_error("invalid pgvector sparse index"))?;

        if index >= dimension {
            return Err(pgvector_decode_error("invalid pgvector sparse index"));
        }

        if previous_index.is_some_and(|previous_index| index <= previous_index) {
            return Err(pgvector_decode_error(
                "invalid pgvector sparse index ordering",
            ));
        }

        let value = read_pgvector_f32(raw, values_offset + position * 4)?;
        if value == 0.0 {
            return Err(pgvector_decode_error(
                "pgvector sparse values must be non-zero",
            ));
        }

        entries.push((index + 1, value));
        previous_index = Some(index);
    }

    Ok(PgVectorText(format_pgvector_sparse(&entries, dimension)))
}

fn decode_pgvector(
    type_name: &str,
    raw: &[u8],
) -> Result<PgVectorText, Box<dyn std::error::Error + Sync + Send>> {
    match type_name {
        "vector" => decode_pgvector_vector(raw),
        "halfvec" => decode_pgvector_halfvec(raw),
        "sparsevec" => decode_pgvector_sparsevec(raw),
        _ => Err(pgvector_decode_error("unsupported pgvector type")),
    }
}

fn format_pgvector_float4(value: f32) -> String {
    let mut buffer = ryu::Buffer::new();
    let shortest = buffer.format_finite(value);

    let (sign, number) = shortest
        .strip_prefix('-')
        .map_or_else(|| ("", shortest), |number| ("-", number));
    let (coefficient, exponent) =
        number
            .split_once('e')
            .map_or((number, 0), |(coefficient, exponent)| {
                (
                    coefficient,
                    parse_pgvector_exponent(exponent).unwrap_or_default(),
                )
            });
    let integer_digits = coefficient.find('.').unwrap_or(coefficient.len());
    let digits: String = coefficient.chars().filter(char::is_ascii_digit).collect();
    let Some(first_digit) = digits.find(|digit| digit != '0') else {
        return format!("{sign}0");
    };

    let exponent = exponent + integer_digits as i32 - first_digit as i32 - 1;
    let digits = digits[first_digit..].trim_end_matches('0');

    if (-4..6).contains(&exponent) {
        format_pgvector_fixed(sign, digits, exponent)
    } else {
        format_pgvector_scientific(sign, digits, exponent)
    }
}

fn parse_pgvector_exponent(exponent: &str) -> Option<i32> {
    let (sign, digits) = exponent.strip_prefix('-').map_or_else(
        || (1, exponent.strip_prefix('+').unwrap_or(exponent)),
        |digits| (-1, digits),
    );

    if digits.is_empty() {
        return None;
    }

    let value = digits.chars().try_fold(0_i32, |value, digit| {
        let digit = i32::try_from(digit.to_digit(10)?).ok()?;
        value.checked_mul(10)?.checked_add(digit)
    })?;

    value.checked_mul(sign)
}

fn format_pgvector_fixed(sign: &str, digits: &str, exponent: i32) -> String {
    let integer_digits = usize::try_from(exponent + 1).unwrap_or_default();

    if integer_digits >= digits.len() {
        format!(
            "{sign}{digits}{}",
            "0".repeat(integer_digits - digits.len())
        )
    } else if integer_digits == 0 {
        format!("{sign}0.{}{digits}", "0".repeat((-exponent - 1) as usize))
    } else {
        format!(
            "{sign}{}.{}",
            &digits[..integer_digits],
            &digits[integer_digits..]
        )
    }
}

fn format_pgvector_scientific(sign: &str, digits: &str, exponent: i32) -> String {
    let digits = digits.trim_end_matches('0');
    let mantissa = if digits.len() == 1 {
        digits.to_string()
    } else {
        format!("{}.{}", &digits[..1], &digits[1..])
    };
    let exponent_sign = if exponent < 0 { '-' } else { '+' };
    let exponent = exponent.unsigned_abs();

    format!("{sign}{mantissa}e{exponent_sign}{exponent:02}")
}

fn format_pgvector_dense(values: &[f32]) -> String {
    format!(
        "[{}]",
        values
            .iter()
            .map(|value| format_pgvector_float4(*value))
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn format_pgvector_sparse(entries: &[(usize, f32)], dimension: usize) -> String {
    let entries = entries
        .iter()
        .map(|(index, value)| format!("{index}:{}", format_pgvector_float4(*value)))
        .collect::<Vec<_>>()
        .join(",");

    format!("{{{entries}}}/{dimension}")
}

impl<'a> FromSql<'a> for PgVectorText {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        decode_pgvector(ty.name(), raw)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.name(), "vector" | "halfvec" | "sparsevec")
    }
}

/// Wrapper that renders full-text search values in their canonical text form.
///
/// `tsvector` and `tsquery` travel in a binary wire format that is not valid
/// UTF-8, so reading the raw bytes as text fails and the value silently
/// degrades to NULL. This decoder reproduces the server-side output of
/// `tsvectorout` / `tsqueryout`.
struct PgTextSearchText(String);

fn text_search_decode_error(message: &'static str) -> Box<dyn std::error::Error + Sync + Send> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

fn read_text_search_u16(
    raw: &[u8],
    offset: usize,
) -> Result<u16, Box<dyn std::error::Error + Sync + Send>> {
    let bytes: [u8; 2] = raw
        .get(offset..offset + 2)
        .ok_or_else(|| text_search_decode_error("text search payload ended unexpectedly"))?
        .try_into()
        .map_err(|_| text_search_decode_error("invalid text search u16 payload"))?;

    Ok(u16::from_be_bytes(bytes))
}

fn read_text_search_i32(
    raw: &[u8],
    offset: usize,
) -> Result<i32, Box<dyn std::error::Error + Sync + Send>> {
    let bytes: [u8; 4] = raw
        .get(offset..offset + 4)
        .ok_or_else(|| text_search_decode_error("text search payload ended unexpectedly"))?
        .try_into()
        .map_err(|_| text_search_decode_error("invalid text search i32 payload"))?;

    Ok(i32::from_be_bytes(bytes))
}

fn read_text_search_byte(
    raw: &[u8],
    offset: usize,
) -> Result<u8, Box<dyn std::error::Error + Sync + Send>> {
    raw.get(offset)
        .copied()
        .ok_or_else(|| text_search_decode_error("text search payload ended unexpectedly"))
}

/// Read a NUL-terminated UTF-8 string, advancing `offset` past the terminator.
fn read_text_search_cstring<'a>(
    raw: &'a [u8],
    offset: &mut usize,
) -> Result<&'a str, Box<dyn std::error::Error + Sync + Send>> {
    let remaining = raw
        .get(*offset..)
        .ok_or_else(|| text_search_decode_error("text search payload ended unexpectedly"))?;
    let terminator = remaining
        .iter()
        .position(|byte| *byte == 0)
        .ok_or_else(|| text_search_decode_error("unterminated text search lexeme"))?;

    let lexeme = remaining
        .get(..terminator)
        .ok_or_else(|| text_search_decode_error("text search payload ended unexpectedly"))?;

    let text = std::str::from_utf8(lexeme)?;
    *offset += terminator + 1;

    Ok(text)
}

/// Append a lexeme quoted the way PostgreSQL renders it: wrapped in single
/// quotes, with embedded quotes and backslashes doubled.
fn push_text_search_lexeme(output: &mut String, lexeme: &str) {
    output.push('\'');

    for character in lexeme.chars() {
        if character == '\'' || character == '\\' {
            output.push(character);
        }

        output.push(character);
    }

    output.push('\'');
}

fn decode_tsvector(
    raw: &[u8],
) -> Result<PgTextSearchText, Box<dyn std::error::Error + Sync + Send>> {
    let lexeme_count = read_text_search_i32(raw, 0)?;
    if lexeme_count < 0 {
        return Err(text_search_decode_error("invalid tsvector lexeme count"));
    }

    let mut offset = 4;
    let mut output = String::new();

    for index in 0..lexeme_count {
        let lexeme = read_text_search_cstring(raw, &mut offset)?;

        if index > 0 {
            output.push(' ');
        }
        push_text_search_lexeme(&mut output, lexeme);

        let position_count = read_text_search_u16(raw, offset)?;
        offset += 2;

        if position_count == 0 {
            continue;
        }

        output.push(':');

        for position_index in 0..position_count {
            let entry = read_text_search_u16(raw, offset)?;
            offset += 2;

            if position_index > 0 {
                output.push(',');
            }

            output.push_str(&(entry & 0x3fff).to_string());

            match entry >> 14 {
                3 => output.push('A'),
                2 => output.push('B'),
                1 => output.push('C'),
                _ => {}
            }
        }
    }

    if offset != raw.len() {
        return Err(text_search_decode_error("trailing tsvector payload"));
    }

    Ok(PgTextSearchText(output))
}

const TSQUERY_OP_NOT: u8 = 1;
const TSQUERY_OP_AND: u8 = 2;
const TSQUERY_OP_OR: u8 = 3;
const TSQUERY_OP_PHRASE: u8 = 4;

enum TsQueryNode {
    Operand {
        lexeme: String,
        weight: u8,
        prefix: bool,
    },
    Not(Box<TsQueryNode>),
    Binary {
        operator: u8,
        distance: u16,
        left: Box<TsQueryNode>,
        right: Box<TsQueryNode>,
    },
}

fn tsquery_operator_priority(operator: u8) -> u8 {
    match operator {
        TSQUERY_OP_NOT => 4,
        TSQUERY_OP_PHRASE => 3,
        TSQUERY_OP_AND => 2,
        _ => 1,
    }
}

/// Parse one node of the prefix-ordered item stream.
///
/// PostgreSQL serializes a tsquery in polish notation and stores the *right*
/// operand of a binary operator before the left one, so the recursion order
/// here is not the display order.
fn parse_tsquery_node(
    raw: &[u8],
    offset: &mut usize,
    remaining_items: &mut i32,
) -> Result<TsQueryNode, Box<dyn std::error::Error + Sync + Send>> {
    if *remaining_items <= 0 {
        return Err(text_search_decode_error(
            "malformed tsquery: operand not found",
        ));
    }
    *remaining_items -= 1;

    let item_type = read_text_search_byte(raw, *offset)?;
    *offset += 1;

    match item_type {
        1 => {
            let weight = read_text_search_byte(raw, *offset)?;
            let prefix = read_text_search_byte(raw, *offset + 1)?;
            *offset += 2;

            if weight > 0xF {
                return Err(text_search_decode_error("invalid tsquery weight bitmap"));
            }

            let lexeme = read_text_search_cstring(raw, offset)?.to_string();

            Ok(TsQueryNode::Operand {
                lexeme,
                weight,
                prefix: prefix != 0,
            })
        }

        2 => {
            let operator = read_text_search_byte(raw, *offset)?;
            *offset += 1;

            if operator == TSQUERY_OP_NOT {
                let operand = parse_tsquery_node(raw, offset, remaining_items)?;
                return Ok(TsQueryNode::Not(Box::new(operand)));
            }

            if !matches!(operator, TSQUERY_OP_AND | TSQUERY_OP_OR | TSQUERY_OP_PHRASE) {
                return Err(text_search_decode_error("unrecognized tsquery operator"));
            }

            let distance = if operator == TSQUERY_OP_PHRASE {
                let distance = read_text_search_u16(raw, *offset)?;
                *offset += 2;
                distance
            } else {
                0
            };

            let right = parse_tsquery_node(raw, offset, remaining_items)?;
            let left = parse_tsquery_node(raw, offset, remaining_items)?;

            Ok(TsQueryNode::Binary {
                operator,
                distance,
                left: Box::new(left),
                right: Box::new(right),
            })
        }

        _ => Err(text_search_decode_error("unrecognized tsquery node type")),
    }
}

/// Render a parsed node as infix text, mirroring PostgreSQL's `infix()`:
/// parentheses appear only when the child binds looser than its parent, or
/// when a phrase operator sits on the right-hand side of another phrase.
fn render_tsquery_node(
    node: &TsQueryNode,
    parent_priority: u8,
    right_phrase_operand: bool,
    output: &mut String,
) {
    match node {
        TsQueryNode::Operand {
            lexeme,
            weight,
            prefix,
        } => {
            push_text_search_lexeme(output, lexeme);

            if *weight != 0 || *prefix {
                output.push(':');

                if *prefix {
                    output.push('*');
                }
                for (mask, label) in [(1 << 3, 'A'), (1 << 2, 'B'), (1 << 1, 'C'), (1, 'D')] {
                    if weight & mask != 0 {
                        output.push(label);
                    }
                }
            }
        }

        TsQueryNode::Not(operand) => {
            let priority = tsquery_operator_priority(TSQUERY_OP_NOT);
            let needs_parenthesis = priority < parent_priority;

            if needs_parenthesis {
                output.push_str("( ");
            }

            output.push('!');
            render_tsquery_node(operand, priority, false, output);

            if needs_parenthesis {
                output.push_str(" )");
            }
        }

        TsQueryNode::Binary {
            operator,
            distance,
            left,
            right,
        } => {
            let priority = tsquery_operator_priority(*operator);
            let needs_parenthesis = priority < parent_priority
                || (*operator == TSQUERY_OP_PHRASE && right_phrase_operand);

            if needs_parenthesis {
                output.push_str("( ");
            }

            render_tsquery_node(left, priority, false, output);

            match *operator {
                TSQUERY_OP_OR => output.push_str(" | "),
                TSQUERY_OP_AND => output.push_str(" & "),
                _ if *distance == 1 => output.push_str(" <-> "),
                _ => output.push_str(&format!(" <{distance}> ")),
            }

            render_tsquery_node(right, priority, *operator == TSQUERY_OP_PHRASE, output);

            if needs_parenthesis {
                output.push_str(" )");
            }
        }
    }
}

fn decode_tsquery(
    raw: &[u8],
) -> Result<PgTextSearchText, Box<dyn std::error::Error + Sync + Send>> {
    let item_count = read_text_search_i32(raw, 0)?;
    if item_count < 0 {
        return Err(text_search_decode_error("invalid tsquery item count"));
    }

    if item_count == 0 {
        return Ok(PgTextSearchText(String::new()));
    }

    let mut offset = 4;
    let mut remaining_items = item_count;
    let root = parse_tsquery_node(raw, &mut offset, &mut remaining_items)?;

    if remaining_items != 0 {
        return Err(text_search_decode_error("malformed tsquery: extra nodes"));
    }
    if offset != raw.len() {
        return Err(text_search_decode_error("trailing tsquery payload"));
    }

    let mut output = String::new();
    render_tsquery_node(&root, 0, false, &mut output);

    Ok(PgTextSearchText(output))
}

impl<'a> FromSql<'a> for PgTextSearchText {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        match ty.name() {
            "tsvector" => decode_tsvector(raw),
            "tsquery" => decode_tsquery(raw),
            _ => Err(text_search_decode_error("unsupported text search type")),
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.name(), "tsvector" | "tsquery")
    }
}

/// Wrapper that renders `NUMERIC` values as exact decimal text.
///
/// The `postgres` crate's `f64` decoder only accepts FLOAT8, and a float could
/// not hold NUMERIC's precision anyway. This decoder reproduces the server-side
/// output of `numeric_out`, including `NaN`, `Infinity` and `-Infinity`.
struct PgNumericText(String);

const NUMERIC_SIGN_POSITIVE: u16 = 0x0000;
const NUMERIC_SIGN_NEGATIVE: u16 = 0x4000;
const NUMERIC_SIGN_NAN: u16 = 0xC000;
const NUMERIC_SIGN_POSITIVE_INFINITY: u16 = 0xD000;
const NUMERIC_SIGN_NEGATIVE_INFINITY: u16 = 0xF000;
const NUMERIC_MAX_DISPLAY_SCALE: u16 = 0x3FFF;
const NUMERIC_DIGIT_BASE: i16 = 10_000;
const NUMERIC_HEADER_LENGTH: usize = 8;

fn numeric_decode_error(message: &'static str) -> Box<dyn std::error::Error + Sync + Send> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

fn read_numeric_u16(
    raw: &[u8],
    offset: usize,
) -> Result<u16, Box<dyn std::error::Error + Sync + Send>> {
    let bytes = raw
        .get(offset..offset + 2)
        .ok_or_else(|| numeric_decode_error("numeric payload ended unexpectedly"))?
        .try_into()
        .map_err(|_| numeric_decode_error("invalid numeric u16 payload"))?;

    Ok(u16::from_be_bytes(bytes))
}

/// Decodes the binary `NUMERIC` format: a header of digit count, weight, sign
/// and display scale, followed by base-10000 digit groups. `weight` is the
/// base-10000 exponent of the first group, so the value's integer part spans
/// groups `0..=weight`. Every digit PostgreSQL itself can hold (up to 131072
/// before the point and 16383 after) is rendered.
fn decode_numeric(raw: &[u8]) -> Result<PgNumericText, Box<dyn std::error::Error + Sync + Send>> {
    let digit_count = read_numeric_u16(raw, 0)? as i16;
    let weight = read_numeric_u16(raw, 2)? as i16;
    let sign = read_numeric_u16(raw, 4)?;
    let display_scale = read_numeric_u16(raw, 6)?;

    match sign {
        NUMERIC_SIGN_NAN => return Ok(PgNumericText("NaN".to_string())),
        NUMERIC_SIGN_POSITIVE_INFINITY => return Ok(PgNumericText("Infinity".to_string())),
        NUMERIC_SIGN_NEGATIVE_INFINITY => return Ok(PgNumericText("-Infinity".to_string())),
        NUMERIC_SIGN_POSITIVE | NUMERIC_SIGN_NEGATIVE => {}
        _ => return Err(numeric_decode_error("invalid numeric sign")),
    }

    if display_scale > NUMERIC_MAX_DISPLAY_SCALE {
        return Err(numeric_decode_error("invalid numeric display scale"));
    }

    let digit_count = usize::try_from(digit_count)
        .map_err(|_| numeric_decode_error("negative numeric digit count"))?;
    if raw.len() != NUMERIC_HEADER_LENGTH + digit_count * 2 {
        return Err(numeric_decode_error("numeric payload length mismatch"));
    }

    let mut digit_groups = Vec::with_capacity(digit_count);
    for index in 0..digit_count {
        let group = read_numeric_u16(raw, NUMERIC_HEADER_LENGTH + index * 2)? as i16;
        if !(0..NUMERIC_DIGIT_BASE).contains(&group) {
            return Err(numeric_decode_error("numeric digit group out of range"));
        }
        digit_groups.push(group);
    }

    let group_at = |position: i32| -> i16 {
        usize::try_from(position)
            .ok()
            .and_then(|index| digit_groups.get(index).copied())
            .unwrap_or(0)
    };

    let weight = i32::from(weight);

    let mut integer_part = String::new();
    for position in 0..=weight {
        integer_part.push_str(&format!("{:04}", group_at(position)));
    }

    let integer_part = integer_part.trim_start_matches('0');

    let mut output = String::new();
    if sign == NUMERIC_SIGN_NEGATIVE {
        output.push('-');
    }
    if integer_part.is_empty() {
        output.push('0');
    } else {
        output.push_str(integer_part);
    }

    let display_scale = usize::from(display_scale);
    if display_scale > 0 {
        let mut fractional_part = String::with_capacity(display_scale + 4);
        let mut position = weight + 1;
        while fractional_part.len() < display_scale {
            fractional_part.push_str(&format!("{:04}", group_at(position)));
            position += 1;
        }
        fractional_part.truncate(display_scale);

        output.push('.');
        output.push_str(&fractional_part);
    }

    Ok(PgNumericText(output))
}

impl<'a> FromSql<'a> for PgNumericText {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        decode_numeric(raw)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::NUMERIC
    }
}

/// An unsigned system integer as the binary protocol sends it: `oid`, `xid`
/// and `cid` in 4 big-endian bytes, `xid8` in 8. These are the types of the
/// `tableoid`, `xmin`, `xmax`, `cmin` and `cmax` system columns:
/// <https://www.postgresql.org/docs/current/datatype-oid.html>.
struct PgSystemInteger(u64);

impl<'a> FromSql<'a> for PgSystemInteger {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        if let Ok(bytes) = <[u8; 4]>::try_from(raw) {
            return Ok(Self(u64::from(u32::from_be_bytes(bytes))));
        }

        <[u8; 8]>::try_from(raw)
            .map(|bytes| Self(u64::from_be_bytes(bytes)))
            .map_err(|_| numeric_decode_error("system integer payload has an unexpected length"))
    }

    fn accepts(ty: &Type) -> bool {
        matches!(ty.name(), "oid" | "xid" | "cid" | "xid8")
    }
}

fn system_integer_value(PgSystemInteger(value): PgSystemInteger) -> Value {
    match i64::try_from(value) {
        Ok(value) => Value::Int(value),
        Err(_) => Value::Text(value.to_string()),
    }
}

/// A `tid`, the type of the `ctid` system column: a 4-byte block number and a
/// 2-byte tuple index, rendered as PostgreSQL prints it, `(0,1)`.
struct PgTid(String);

impl<'a> FromSql<'a> for PgTid {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let bytes = <[u8; 6]>::try_from(raw)
            .map_err(|_| numeric_decode_error("tid payload has an unexpected length"))?;

        let block = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        let offset = u16::from_be_bytes([bytes[4], bytes[5]]);

        Ok(Self(format!("({block},{offset})")))
    }

    fn accepts(ty: &Type) -> bool {
        ty.name() == "tid"
    }
}

/// Maps a column decode result to a cell value.
///
/// A real SQL NULL becomes `Null`. A decode failure (the decoder rejects the
/// column type, or the payload is out of its range) becomes
/// `Unsupported(type_name)`, so it cannot pass for NULL and the result carries
/// an unsupported-type warning.
pub(crate) fn decoded_to_value<T, E>(
    type_name: &str,
    decoded: Result<Option<T>, E>,
    map: impl FnOnce(T) -> Value,
) -> Value {
    match decoded {
        Ok(Some(value)) => map(value),
        Ok(None) => Value::Null,
        Err(_) => Value::Unsupported(type_name.to_string()),
    }
}

/// Decodes column `idx` of `row` as `T` and maps it through [`decoded_to_value`].
///
/// A decoder that rejects the column type fails even when the value is NULL,
/// so a failure is checked against [`is_sql_null`] before it becomes
/// `Unsupported`.
fn decode_to_value<'a, T: FromSql<'a>>(
    row: &'a postgres::Row,
    idx: usize,
    type_name: &str,
    map: impl FnOnce(T) -> Value,
) -> Value {
    match row.try_get::<_, Option<T>>(idx) {
        Err(_) if is_sql_null(row, idx) => Value::Null,
        decoded => decoded_to_value(type_name, decoded, map),
    }
}

/// Accepts every column type and ignores the payload. It only tells a real SQL
/// NULL apart from a value that no other decoder can read.
struct PgAnyValue;

impl<'a> FromSql<'a> for PgAnyValue {
    fn from_sql(
        _ty: &Type,
        _raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(PgAnyValue)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

fn is_sql_null(row: &postgres::Row, idx: usize) -> bool {
    matches!(row.try_get::<_, Option<PgAnyValue>>(idx), Ok(None))
}

/// Maps a value of a type without a decoder: NULL stays `Null`, anything else
/// is `Unsupported(type_name)`.
fn undecodable_to_value<E>(type_name: &str, decoded: Result<Option<PgAnyValue>, E>) -> Value {
    decoded_to_value(type_name, decoded, |PgAnyValue| {
        Value::Unsupported(type_name.to_string())
    })
}

/// Maps a `date`, keeping `infinity` and `-infinity` as PostgreSQL's own text.
fn pg_date_to_value(date: PgDate<NaiveDate>) -> Value {
    match date {
        PgDate::PosInfinity => Value::Text("infinity".to_string()),
        PgDate::NegInfinity => Value::Text("-infinity".to_string()),
        PgDate::Value(date) => Value::Date(date),
    }
}

/// Maps a `timestamp` or `timestamptz`, keeping `infinity` and `-infinity` as
/// PostgreSQL's own text.
fn pg_timestamp_to_value<T>(timestamp: PgTimestamp<T>, map: impl FnOnce(T) -> Value) -> Value {
    match timestamp {
        PgTimestamp::PosInfinity => Value::Text("infinity".to_string()),
        PgTimestamp::NegInfinity => Value::Text("-infinity".to_string()),
        PgTimestamp::Value(timestamp) => map(timestamp),
    }
}

fn naive_timestamp_to_value(timestamp: NaiveDateTime) -> Value {
    Value::DateTime(DateTime::<Utc>::from_naive_utc_and_offset(timestamp, Utc))
}

fn numeric_array_to_value(values: Vec<Option<PgNumericText>>) -> Value {
    Value::Array(
        values
            .into_iter()
            .map(|value| {
                value
                    .map(|PgNumericText(text)| Value::Decimal(text))
                    .unwrap_or(Value::Null)
            })
            .collect(),
    )
}

fn text_search_array_values_to_value(values: Option<Vec<Option<PgTextSearchText>>>) -> Value {
    match values {
        Some(values) => Value::Array(
            values
                .into_iter()
                .map(|value| {
                    value
                        .map(|PgTextSearchText(text)| Value::Text(text))
                        .unwrap_or(Value::Null)
                })
                .collect(),
        ),
        None => Value::Null,
    }
}

fn postgres_text_search_array_to_value(
    row: &postgres::Row,
    idx: usize,
    type_name: &str,
) -> Option<Value> {
    if !matches!(type_name, "_tsvector" | "_tsquery") {
        return None;
    }

    Some(
        row.try_get::<_, Option<Vec<Option<PgTextSearchText>>>>(idx)
            .map(text_search_array_values_to_value)
            .unwrap_or_else(|_| Value::Unsupported(type_name.to_string())),
    )
}

fn pgvector_array_values_to_value(values: Option<Vec<Option<PgVectorText>>>) -> Value {
    match values {
        Some(values) => Value::Array(
            values
                .into_iter()
                .map(|value| {
                    value
                        .map(|PgVectorText(text)| Value::Text(text))
                        .unwrap_or(Value::Null)
                })
                .collect(),
        ),
        None => Value::Null,
    }
}

fn pgvector_array_decode_to_value<E>(
    type_name: &str,
    decoded: Result<Option<Vec<Option<PgVectorText>>>, E>,
) -> Value {
    decoded
        .map(pgvector_array_values_to_value)
        .unwrap_or_else(|_| Value::Unsupported(type_name.to_string()))
}

fn postgres_pgvector_array_to_value(
    row: &postgres::Row,
    idx: usize,
    type_name: &str,
) -> Option<Value> {
    if !matches!(type_name, "_vector" | "_halfvec" | "_sparsevec") {
        return None;
    }

    Some(pgvector_array_decode_to_value(
        type_name,
        row.try_get::<_, Option<Vec<Option<PgVectorText>>>>(idx),
    ))
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn postgres_array_to_value(row: &postgres::Row, idx: usize, type_name: &str) -> Option<Value> {
    match type_name {
        "_bool" => match row.try_get::<_, Option<Vec<bool>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(arr.into_iter().map(Value::Bool).collect())),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_int2" => match row.try_get::<_, Option<Vec<i16>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter().map(|v| Value::Int(v as i64)).collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_int4" => match row.try_get::<_, Option<Vec<i32>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter().map(|v| Value::Int(v as i64)).collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_int8" => match row.try_get::<_, Option<Vec<i64>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(arr.into_iter().map(Value::Int).collect())),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_float4" => match row.try_get::<_, Option<Vec<f32>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter().map(|v| Value::Float(v as f64)).collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_float8" => match row.try_get::<_, Option<Vec<f64>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(arr.into_iter().map(Value::Float).collect())),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_text" | "_varchar" | "_bpchar" | "_name" | "_citext" => {
            match row.try_get::<_, Option<Vec<String>>>(idx) {
                Ok(Some(arr)) => Some(Value::Array(arr.into_iter().map(Value::Text).collect())),
                Ok(None) => Some(Value::Null),
                Err(_) => None,
            }
        }

        "_uuid" => match row.try_get::<_, Option<Vec<Uuid>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter()
                    .map(|uuid| Value::Text(uuid.to_string()))
                    .collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_json" | "_jsonb" => match row.try_get::<_, Option<Vec<JsonValue>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter()
                    .map(|json| Value::Json(json.to_string()))
                    .collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_date" => match row.try_get::<_, Option<Vec<PgDate<NaiveDate>>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter().map(pg_date_to_value).collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_time" => match row.try_get::<_, Option<Vec<NaiveTime>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(arr.into_iter().map(Value::Time).collect())),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_timestamp" => match row.try_get::<_, Option<Vec<PgTimestamp<NaiveDateTime>>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter()
                    .map(|timestamp| pg_timestamp_to_value(timestamp, naive_timestamp_to_value))
                    .collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_timestamptz" => match row.try_get::<_, Option<Vec<PgTimestamp<DateTime<Utc>>>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter()
                    .map(|timestamp| pg_timestamp_to_value(timestamp, Value::DateTime))
                    .collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_inet" => match row.try_get::<_, Option<Vec<IpAddr>>>(idx) {
            Ok(Some(arr)) => Some(Value::Array(
                arr.into_iter()
                    .map(|ip| Value::Text(ip.to_string()))
                    .collect(),
            )),
            Ok(None) => Some(Value::Null),
            Err(_) => None,
        },

        "_numeric" => Some(decode_to_value(row, idx, type_name, numeric_array_to_value)),

        _ => None,
    }
}

// Invariant: `idx` is always in `0..row.columns().len()` — callers iterate over that range.
#[allow(clippy::indexing_slicing)]
fn postgres_value_to_value(row: &postgres::Row, idx: usize) -> Value {
    let col_type = row.columns()[idx].type_();
    let type_name = col_type.name();

    if let Some(array_value) = postgres_array_to_value(row, idx, type_name) {
        return array_value;
    }

    if let Some(array_value) = postgres_pgvector_array_to_value(row, idx, type_name) {
        return array_value;
    }

    if let Some(array_value) = postgres_text_search_array_to_value(row, idx, type_name) {
        return array_value;
    }

    match type_name {
        "bool" => decode_to_value(row, idx, type_name, Value::Bool),

        "int2" => decode_to_value(row, idx, type_name, |value: i16| {
            Value::Int(i64::from(value))
        }),

        "int4" => decode_to_value(row, idx, type_name, |value: i32| {
            Value::Int(i64::from(value))
        }),

        "int8" => decode_to_value(row, idx, type_name, Value::Int),

        "float4" => decode_to_value(row, idx, type_name, |value: f32| {
            Value::Float(f64::from(value))
        }),

        "float8" => decode_to_value(row, idx, type_name, Value::Float),

        "numeric" => decode_to_value(row, idx, type_name, |PgNumericText(text)| {
            Value::Decimal(text)
        }),

        "text" | "varchar" | "bpchar" | "name" | "citext" => {
            decode_to_value(row, idx, type_name, Value::Text)
        }

        "tsvector" | "tsquery" => decode_to_value(row, idx, type_name, |PgTextSearchText(text)| {
            Value::Text(text)
        }),

        "vector" | "halfvec" | "sparsevec" => {
            decode_to_value(row, idx, type_name, |PgVectorText(text)| Value::Text(text))
        }

        "uuid" => decode_to_value(row, idx, type_name, |uuid: Uuid| {
            Value::Text(uuid.to_string())
        }),

        "json" | "jsonb" => decode_to_value(row, idx, type_name, |json: JsonValue| {
            Value::Json(json.to_string())
        }),

        "date" => decode_to_value(row, idx, type_name, pg_date_to_value),

        "time" => decode_to_value(row, idx, type_name, Value::Time),

        "timestamp" => decode_to_value(row, idx, type_name, |timestamp| {
            pg_timestamp_to_value(timestamp, naive_timestamp_to_value)
        }),

        "timestamptz" => decode_to_value(row, idx, type_name, |timestamp| {
            pg_timestamp_to_value(timestamp, Value::DateTime)
        }),

        "inet" => decode_to_value(row, idx, type_name, |ip: IpAddr| {
            Value::Text(ip.to_string())
        }),

        "bytea" => decode_to_value(row, idx, type_name, Value::Bytes),

        "oid" | "xid" | "cid" | "xid8" => {
            decode_to_value(row, idx, type_name, system_integer_value)
        }

        "tid" => decode_to_value(row, idx, type_name, |PgTid(text)| Value::Text(text)),

        _ => match col_type.kind() {
            Kind::Enum(_) => decode_to_value(row, idx, type_name, |PgText(text)| Value::Text(text)),

            Kind::Domain(inner) if is_textual_pg_type(inner) => {
                decode_to_value(row, idx, type_name, |PgText(text)| Value::Text(text))
            }

            Kind::Array(inner) if is_textual_pg_type(inner) => {
                decode_to_value(row, idx, type_name, |values: Vec<PgText>| {
                    Value::Array(
                        values
                            .into_iter()
                            .map(|PgText(text)| Value::Text(text))
                            .collect(),
                    )
                })
            }

            _ => undecodable_to_value(type_name, row.try_get::<_, Option<PgAnyValue>>(idx)),
        },
    }
}

fn unsupported_type_names(rows: &[Row]) -> BTreeSet<String> {
    rows.iter()
        .flatten()
        .filter_map(|value| match value {
            Value::Unsupported(type_name) => Some(type_name.clone()),
            _ => None,
        })
        .collect()
}

fn crud_result_with_unsupported_types(returning_row: Row) -> CrudResult {
    let mut result = CrudResult::success(returning_row);
    let type_names = unsupported_type_names(result.returning_row.as_slice());
    result.set_unsupported_types(type_names);

    result
}

pub struct PostgresErrorFormatter;

impl PostgresErrorFormatter {
    fn format_postgres_error(e: &postgres::Error) -> FormattedError {
        if let Some(db_err) = e.as_db_error() {
            let mut formatted = FormattedError::new(db_err.message());

            if let Some(detail) = db_err.detail() {
                formatted = formatted.with_detail(detail);
            }

            if let Some(hint) = db_err.hint() {
                formatted = formatted.with_hint(hint);
            }

            formatted = formatted.with_code(db_err.code().code());

            let has_location = db_err.table().is_some()
                || db_err.column().is_some()
                || db_err.constraint().is_some()
                || db_err.schema().is_some();

            if has_location {
                let mut location = ErrorLocation::new();

                if let Some(schema) = db_err.schema() {
                    location = location.with_schema(schema);
                }
                if let Some(table) = db_err.table() {
                    location = location.with_table(table);
                }
                if let Some(column) = db_err.column() {
                    location = location.with_column(column);
                }
                if let Some(constraint) = db_err.constraint() {
                    location = location.with_constraint(constraint);
                }

                formatted = formatted.with_location(location);
            }

            formatted
        } else {
            FormattedError::new(Self::flatten_error(e))
        }
    }

    /// Flattens a `postgres::Error` into text the user-facing formatters can
    /// match on. tokio-postgres' `Display` names only the error kind — a
    /// server-rejected startup formats as just "db error" — so the server's
    /// message (via `as_db_error`) or the underlying cause chain has to be
    /// appended explicitly.
    ///
    /// `RedshiftErrorFormatter::flatten_error` is a verbatim copy of this
    /// helper; keep the two in sync.
    fn flatten_error(error: &postgres::Error) -> String {
        use std::error::Error as _;

        if let Some(db_error) = error.as_db_error() {
            let mut text = format!(
                "{}: {} (SQLSTATE {})",
                db_error.severity(),
                db_error.message(),
                db_error.code().code()
            );
            if let Some(detail) = db_error.detail() {
                text.push_str("\nDETAIL: ");
                text.push_str(detail);
            }
            if let Some(hint) = db_error.hint() {
                text.push_str("\nHINT: ");
                text.push_str(hint);
            }
            return text;
        }

        let mut text = error.to_string();
        let mut cause = error.source();
        while let Some(source) = cause {
            text.push_str(": ");
            text.push_str(&source.to_string());
            cause = source.source();
        }
        text
    }

    fn format_connection_message(source: &str, host: &str, port: u16) -> String {
        if source.contains("timed out") {
            format!(
                "Connection to {}:{} timed out. Check that the host is reachable and the port is open.",
                host, port
            )
        } else if source.contains("Connection refused") {
            format!(
                "Connection refused at {}:{}. Verify PostgreSQL is running and accepting connections.",
                host, port
            )
        } else if source.contains("password authentication failed") {
            "Authentication failed. Check your username and password.".to_string()
        } else if source.contains("does not exist") {
            format!("Database or user does not exist: {}", source)
        } else if source.contains("no pg_hba.conf entry") {
            format!(
                "Server rejected connection from this host. Check pg_hba.conf on {}.",
                host
            )
        } else if source.contains("error connecting to server")
            || source.contains("could not connect")
        {
            format!(
                "Could not connect to {}:{}. The server may be unreachable, behind a firewall, or requires SSH tunnel.",
                host, port
            )
        } else if source.contains("Name or service not known")
            || source.contains("nodename nor servname")
        {
            format!("Could not resolve hostname: {}", host)
        } else {
            format!("Connection error: {}", source)
        }
    }
}

impl QueryErrorFormatter for PostgresErrorFormatter {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        if let Some(pg_err) = error.downcast_ref::<postgres::Error>() {
            Self::format_postgres_error(pg_err)
        } else {
            FormattedError::new(error.to_string())
        }
    }
}

impl ConnectionErrorFormatter for PostgresErrorFormatter {
    fn format_connection_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        host: &str,
        port: u16,
    ) -> FormattedError {
        let source = error
            .downcast_ref::<postgres::Error>()
            .map(Self::flatten_error)
            .unwrap_or_else(|| error.to_string());
        let message = Self::format_connection_message(&source, host, port);
        FormattedError::new(message)
    }

    fn format_uri_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        sanitized_uri: &str,
    ) -> FormattedError {
        let source = error
            .downcast_ref::<postgres::Error>()
            .map(Self::flatten_error)
            .unwrap_or_else(|| error.to_string());

        let message = if source.contains("password authentication failed") {
            "Authentication failed. Check your username and password in the URI.".to_string()
        } else if source.contains("does not exist") {
            format!("Database or user does not exist: {}", source)
        } else if source.contains("invalid connection string") {
            format!("Invalid connection URI format: {}", sanitized_uri)
        } else {
            format!("Connection error with URI {}: {}", sanitized_uri, source)
        };

        FormattedError::new(message)
    }
}

static POSTGRES_ERROR_FORMATTER: PostgresErrorFormatter = PostgresErrorFormatter;

fn format_pg_error(e: &postgres::Error, host: &str, port: u16) -> DbError {
    let formatted = POSTGRES_ERROR_FORMATTER.format_connection_error(e, host, port);
    log::error!("PostgreSQL connection failed: {}", formatted.message);
    formatted.into_connection_error()
}

/// A statement the driver sent and where it starts in the request.
///
/// The server reports an error position as a 1-based character index into the
/// statement it parsed, and `FormattedError::position` is a byte offset into
/// the request. The formatter only sees the error, so the call site that knows
/// the sent text converts the character index (`char_position_to_byte_offset`)
/// and adds the statement start.
#[derive(Clone, Copy)]
struct SentStatement<'a> {
    text: &'a str,
    start: usize,
}

impl<'a> SentStatement<'a> {
    /// The whole request, parsed as one text.
    fn whole(text: &'a str) -> Option<Self> {
        Some(Self { text, start: 0 })
    }

    /// One statement of `request`, `None` when it cannot be located there.
    fn within(locator: &mut StatementLocator<'_>, text: &'a str) -> Option<Self> {
        Some(Self {
            text,
            start: locator.locate(text)?,
        })
    }
}

/// The byte offset of the failing token in the request. Only
/// `ErrorPosition::Original` points into the sent text; an `Internal`
/// position points into a query the server generated, such as a PL/pgSQL
/// body, and is ignored.
fn pg_error_position(e: &postgres::Error, sent: Option<SentStatement<'_>>) -> Option<usize> {
    sent_byte_position(sent?, e.as_db_error()?.position()?)
}

fn sent_byte_position(
    sent: SentStatement<'_>,
    position: &postgres::error::ErrorPosition,
) -> Option<usize> {
    let postgres::error::ErrorPosition::Original(characters) = position else {
        return None;
    };
    let offset = char_position_to_byte_offset(sent.text, usize::try_from(*characters).ok()?)?;

    Some(sent.start + offset)
}

pub(crate) fn format_pg_query_error(e: &postgres::Error) -> DbError {
    format_pg_query_error_at(e, None)
}

fn format_pg_query_error_at(e: &postgres::Error, sent: Option<SentStatement<'_>>) -> DbError {
    let mut formatted = PostgresErrorFormatter::format_postgres_error(e);
    formatted.position = pg_error_position(e, sent);
    let message = formatted.to_display_string();
    log::error!("PostgreSQL query failed: {}", message);
    formatted.into_query_error()
}

/// Maps a failed single-statement execution to a [`DbError`].
///
/// A statement rejected with SQLSTATE 25P02 ran inside a transaction an
/// earlier execution opened and the server already aborted, so the error tells
/// the user the session needs a ROLLBACK. The driver does not roll it back: the
/// user may still want `ROLLBACK TO SAVEPOINT`.
fn format_pg_statement_error(e: &postgres::Error, sent: Option<SentStatement<'_>>) -> DbError {
    let error = format_pg_query_error_at(e, sent);

    if is_in_failed_transaction(e) {
        error.with_transaction_note(TransactionStateNote::Aborted)
    } else {
        error
    }
}

fn is_in_failed_transaction(e: &postgres::Error) -> bool {
    e.code() == Some(&postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION)
}

/// Builds the error for a failed multi-statement batch and repairs the session
/// when the batch itself left it inside an aborted transaction.
///
/// PostgreSQL skips every statement after the failing one, COMMIT included, so
/// a script that opened a transaction leaves the shared session aborted and
/// every later query fails with SQLSTATE 25P02. The `postgres` crate does not
/// expose the ReadyForQuery transaction status, so the session is probed with a
/// trivial query instead.
///
/// Only a transaction the script opened is rolled back. A batch whose own
/// error is 25P02 ran inside a transaction that was already aborted, so that
/// transaction predates the script and is left for the user to end.
fn recover_from_failed_batch(
    client: &mut Client,
    sql: &str,
    failed: Option<SentStatement<'_>>,
    e: &postgres::Error,
) -> DbError {
    let error = format_pg_query_error_at(e, failed);

    if !session_in_aborted_transaction(client) {
        return error;
    }

    if is_in_failed_transaction(e) || !script_opens_transaction(sql) {
        return error.with_transaction_note(TransactionStateNote::Aborted);
    }

    match client.simple_query("ROLLBACK") {
        Ok(_) => error.with_transaction_note(TransactionStateNote::RolledBack),
        Err(rollback_error) => {
            log::warn!(
                "[QUERY] ROLLBACK after failed batch failed: {}",
                rollback_error
            );
            error.with_transaction_note(TransactionStateNote::Aborted)
        }
    }
}

/// Whether the session is inside a transaction the server has aborted.
///
/// A probe failure other than SQLSTATE 25P02 says nothing about the
/// transaction, so it is logged and treated as a healthy session.
fn session_in_aborted_transaction(client: &mut Client) -> bool {
    match client.simple_query("SELECT 1") {
        Ok(_) => false,
        Err(probe_error) if is_in_failed_transaction(&probe_error) => true,
        Err(probe_error) => {
            log::warn!(
                "[QUERY] Transaction probe after failed batch failed: {}",
                probe_error
            );
            false
        }
    }
}

/// Whether any top-level statement of `sql` opens a transaction (`BEGIN` or
/// `START TRANSACTION`).
///
/// Statements are split with [`QueryLanguage::split_statements`], so a
/// `BEGIN` inside a dollar-quoted PL/pgSQL body or a string literal is not a
/// top-level statement and does not count.
fn script_opens_transaction(sql: &str) -> bool {
    QueryLanguage::Sql
        .split_statements(sql)
        .iter()
        .any(|statement| statement_opens_transaction(statement))
}

fn statement_opens_transaction(statement: &str) -> bool {
    let (first_keyword, rest) = split_leading_keyword(statement);

    if first_keyword.eq_ignore_ascii_case("BEGIN") {
        return true;
    }

    if !first_keyword.eq_ignore_ascii_case("START") {
        return false;
    }

    let (second_keyword, _) = split_leading_keyword(rest);
    second_keyword.eq_ignore_ascii_case("TRANSACTION")
}

/// `BEGIN`, `BEGIN WORK`, `BEGIN TRANSACTION` or `START TRANSACTION` with no
/// transaction modes, which would have to apply before the block's first
/// statement.
fn is_plain_begin(statement: &str) -> bool {
    let words: Vec<String> = strip_leading_comments(statement)
        .split(|character: char| character.is_whitespace() || character == ';')
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_uppercase)
        .collect();

    matches!(
        words
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice(),
        ["BEGIN"] | ["BEGIN", "WORK" | "TRANSACTION"] | ["START", "TRANSACTION"]
    )
}

/// Splits the leading keyword, after any comments, from the rest of `sql`.
fn split_leading_keyword(sql: &str) -> (&str, &str) {
    let stripped = strip_leading_comments(sql);

    let keyword_end = stripped
        .find(|character: char| !character.is_ascii_alphabetic())
        .unwrap_or(stripped.len());

    stripped.split_at(keyword_end)
}

/// Refuses a read-only request that contains a transaction-control statement.
///
/// The request runs inside a `BEGIN READ ONLY` block the driver opens, so a
/// `COMMIT` or `ROLLBACK` in it would end that block and let every later
/// statement run read-write. Statements are split with
/// [`QueryLanguage::split_statements`] and each one is prepared on its own by
/// [`execute_bounded_request`], so a statement the splitter merged with the
/// next one is rejected by the server instead of running.
fn ensure_no_transaction_control(sql: &str) -> Result<(), DbError> {
    // PostgreSQL ends a line comment at a carriage return; the splitter does not.
    let has_transaction_control = QueryLanguage::Sql
        .split_statements(&sql.replace('\r', "\n"))
        .iter()
        .any(|statement| classify_transaction_control(statement) != TransactionControl::None);

    if has_transaction_control {
        return Err(DbError::NotSupported("PostgreSQL: a read-only request cannot run transaction-control statements (BEGIN, COMMIT, ROLLBACK, SAVEPOINT, RELEASE, PREPARE TRANSACTION); rejected before execution".to_string()));
    }

    Ok(())
}

/// Refuses read-only execution when the session is inside a transaction
/// block, open or aborted.
///
/// `BEGIN READ ONLY` inside an open block only raises a warning and leaves the
/// block read-write, and the closing `ROLLBACK` would discard the user's work,
/// so the request must not run there. `SAVEPOINT` is rejected with SQLSTATE
/// 25P01 only outside a block, which reads the state the `postgres` crate does
/// not expose.
fn ensure_outside_transaction_block(client: &mut Client) -> Result<(), DbError> {
    let refusal = || {
        DbError::NotSupported("PostgreSQL: read-only execution cannot run inside an open transaction; end it with COMMIT or ROLLBACK first. The request was rejected before execution".to_string())
    };

    match client.batch_execute("SAVEPOINT dbflux_read_only_probe") {
        Err(error)
            if error.code() == Some(&postgres::error::SqlState::NO_ACTIVE_SQL_TRANSACTION) =>
        {
            Ok(())
        }
        Err(error) if is_in_failed_transaction(&error) => Err(refusal()),
        Err(error) => Err(format_pg_query_error(&error)),
        Ok(()) => {
            if let Err(error) = client.batch_execute("RELEASE SAVEPOINT dbflux_read_only_probe") {
                log::warn!("[QUERY] Releasing the read-only probe savepoint failed: {error}");
            }
            Err(refusal())
        }
    }
}

/// Runs a request that requires read-only enforcement inside a `BEGIN READ
/// ONLY` block and always rolls the block back.
///
/// The block takes a snapshot (`SELECT 1`) before the request runs, because
/// PostgreSQL only lets `SET TRANSACTION READ WRITE` change the access mode
/// before the first query. Every statement goes through the extended protocol
/// via [`execute_bounded_request`], one prepared statement at a time, inside
/// the block the driver opened.
fn execute_read_only_request(
    client: &mut Client,
    sql: &str,
    limit: Option<u32>,
    query_id: Uuid,
    start: Instant,
    cancelled: &CancelState,
) -> Result<QueryResult, DbError> {
    ensure_outside_transaction_block(client)?;

    if let Err(error) = client.batch_execute("BEGIN READ ONLY; SELECT 1") {
        rollback_read_only_block(client);
        return Err(format_pg_query_error(&error));
    }

    let outcome = execute_bounded_request(
        client,
        sql,
        query_id,
        start,
        limit.unwrap_or(u32::MAX),
        cancelled,
    )
    .map_err(|error| without_transaction_note(error, TransactionStateNote::Aborted));

    match client.batch_execute("ROLLBACK") {
        Ok(()) => outcome,
        Err(error) => {
            log::warn!("[QUERY] ROLLBACK of a read-only request failed: {error}");
            outcome.and(Err(format_pg_query_error(&error)))
        }
    }
}

fn rollback_read_only_block(client: &mut Client) {
    if let Err(error) = client.batch_execute("ROLLBACK") {
        log::warn!("[QUERY] ROLLBACK of a read-only request failed: {error}");
    }
}

/// Removes a transaction note the shared batch recovery attached to an error.
///
/// A failed read-only request leaves the driver's own block aborted, and the
/// recovery path reports that as the user's aborted transaction. The driver
/// rolls that block back right after, so the note would send the user to end
/// a transaction that no longer exists.
fn without_transaction_note(mut error: DbError, note: TransactionStateNote) -> DbError {
    let formatted = match &mut error {
        DbError::ConnectionFailed(formatted)
        | DbError::QueryFailed(formatted)
        | DbError::AuthFailed(formatted)
        | DbError::ConstraintViolation(formatted)
        | DbError::SyntaxError(formatted)
        | DbError::PermissionDenied(formatted)
        | DbError::ObjectNotFound(formatted) => formatted,
        _ => return error,
    };

    let message = note.message();
    formatted.hint = match formatted.hint.take() {
        Some(hint) if hint == message => None,
        Some(hint) => match hint.strip_suffix(message) {
            Some(rest) => Some(rest.trim_end().to_string()),
            None => Some(hint),
        },
        None => None,
    };

    error
}

/// Executes a multi-statement batch via the simple query protocol.
///
/// The extended (prepared) protocol used by [`PostgresConnection::execute`]
/// rejects batches with more than one command (SQLSTATE 42601), so a script
/// must go through `simple_query`. The trade-off is that the simple protocol
/// returns every value as text and carries no type metadata, so result columns
/// are reported with [`ColumnKind::Unknown`]. Each statement in the batch
/// becomes a separate result set; the first is the primary result and the rest
/// are attached as `additional_results`.
fn execute_statement_batch(
    client: &mut Client,
    sql: &str,
    query_id: Uuid,
    start: Instant,
    limit: Option<u32>,
) -> Result<QueryResult, DbError> {
    let messages = match client.simple_query(sql) {
        Ok(messages) => messages,
        Err(e) if e.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) => {
            log::info!("[QUERY] Batch query {} was cancelled", query_id);
            return Err(DbError::Cancelled);
        }
        Err(e) => {
            return Err(recover_from_failed_batch(
                client,
                sql,
                SentStatement::whole(sql),
                &e,
            ));
        }
    };

    let total_time = start.elapsed();
    let mut result_sets = simple_query_messages_to_results(messages, total_time, limit);

    log::debug!(
        "[QUERY] Batch completed in {:.2}ms, {} result set(s)",
        total_time.as_secs_f64() * 1000.0,
        result_sets.len()
    );

    if result_sets.is_empty() {
        return Ok(QueryResult::table(Vec::new(), Vec::new(), None, total_time));
    }

    let mut primary = result_sets.remove(0);
    for extra in result_sets {
        primary.push_additional_result(extra);
    }

    Ok(primary)
}

/// Whether a split SQL segment contains only whitespace and comments.
/// PostgreSQL permits nested block comments, unlike `strip_leading_comments`.
fn comment_only_segment(segment: &str) -> bool {
    let mut remaining = segment.trim_start();
    loop {
        if remaining.is_empty() {
            return true;
        }
        if let Some(line) = remaining.strip_prefix("--") {
            remaining = line
                .split_once('\n')
                .map_or("", |(_, rest)| rest)
                .trim_start();
            continue;
        }
        if remaining.starts_with("/*") {
            let bytes = remaining.as_bytes();
            let mut depth = 1usize;
            let mut index = 2;
            while index + 1 < bytes.len() {
                if bytes.get(index..index + 2) == Some(b"/*") {
                    depth += 1;
                    index += 2;
                } else if bytes.get(index..index + 2) == Some(b"*/") {
                    depth -= 1;
                    index += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    index += 1;
                }
            }
            if depth != 0 {
                return false;
            }
            remaining = remaining[index..].trim_start();
            continue;
        }
        return false;
    }
}

/// Runs a row-limited request, retaining only the requested rows while every
/// statement drains to completion, so mutations always finish.
///
/// Parse is the final authority on batches: preparing never executes a
/// statement, and only a request that splits into several statements,
/// ignoring comment-only segments, and that PostgreSQL rejects as a syntax
/// error runs as a batch. Ordinary syntax errors are reported unchanged.
fn execute_bounded_request(
    client: &mut Client,
    sql: &str,
    query_id: Uuid,
    start: Instant,
    limit: u32,
    cancelled: &CancelState,
) -> Result<QueryResult, DbError> {
    let statements: Vec<String> = QueryLanguage::Sql
        .split_statements(sql)
        .into_iter()
        .filter(|segment| !comment_only_segment(segment))
        .collect();

    let (initial_block, prepared) = if statements.len() > 1 {
        prepare_batch_candidate(client, sql)
            .map_err(|error| bounded_statement_error(&error, query_id, None))?
    } else {
        (BatchBlock::None, client.prepare(sql))
    };

    let statement = match prepared {
        Ok(statement) => statement,
        Err(error)
            if statements.len() > 1
                && error.code() == Some(&postgres::error::SqlState::SYNTAX_ERROR) =>
        {
            return execute_bounded_batch(
                client,
                sql,
                &statements,
                initial_block,
                query_id,
                start,
                limit,
                cancelled,
            );
        }
        Err(error) => {
            return Err(bounded_statement_error(
                &error,
                query_id,
                SentStatement::whole(sql),
            ));
        }
    };

    // A procedure that commits or rolls back fails inside the transaction
    // the portal needs, so `CALL` keeps the streaming path.
    if limit > 0
        && !statement.columns().is_empty()
        && !split_leading_keyword(sql).0.eq_ignore_ascii_case("CALL")
        && let Some(result) = fetch_first_page(client, &statement, limit, start)
            .map_err(|error| bounded_statement_error(&error, query_id, SentStatement::whole(sql)))?
    {
        return Ok(result);
    }

    let mut remaining_rows = limit as usize;
    stream_bounded_statement(client, &statement, &mut remaining_rows, start)
        .map_err(|error| bounded_statement_error(&error, query_id, SentStatement::whole(sql)))
}

/// Fetches at most `limit` rows of a row-returning statement through a
/// portal, so the server stops producing rows at the limit instead of
/// streaming the whole result only for the rows past it to be dropped.
///
/// One row past the limit is fetched and dropped, so the result is flagged as
/// truncated only when rows remain. PostgreSQL runs a data-modifying statement
/// to completion before it returns its first row, so `RETURNING` keeps its
/// full effect.
///
/// A portal needs a transaction block, so the statement runs in one the
/// driver opens and commits. Returns `None` without running the statement
/// when the session is already in a block, which the driver must not end.
fn fetch_first_page(
    client: &mut Client,
    statement: &postgres::Statement,
    limit: u32,
    start: Instant,
) -> Result<Option<QueryResult>, postgres::Error> {
    match in_transaction_block(client) {
        Ok(false) => {}
        Ok(true) => return Ok(None),
        Err(error) if is_in_failed_transaction(&error) => return Ok(None),
        Err(error) => return Err(error),
    }

    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let max_rows = i32::try_from(limit.saturating_add(1)).unwrap_or(i32::MAX);
    let mut transaction = client.transaction()?;
    let portal = transaction.bind(statement, &[])?;
    let fetched = transaction.query_portal(&portal, max_rows)?;
    drop(portal);
    transaction.commit()?;

    let columns = statement_columns(statement);
    let truncated = fetched.len() > limit;
    let rows: Vec<Row> = fetched
        .iter()
        .take(limit)
        .map(|row| {
            (0..columns.len())
                .map(|index| postgres_value_to_value(row, index))
                .collect()
        })
        .collect();

    let mut result = QueryResult::table(columns, rows, None, start.elapsed());
    result.set_rows_truncated(truncated);
    result.set_unsupported_types(unsupported_type_names(&result.rows));
    Ok(Some(result))
}

/// Whether the session is inside a transaction block. Outside one, each
/// statement runs in its own implicit transaction, so the transaction and the
/// statement start at the same time; inside an open block they differ. Unlike
/// a `SAVEPOINT` probe, this leaves no `ERROR` in the server log.
fn in_transaction_block(client: &mut Client) -> Result<bool, postgres::Error> {
    let messages = client.simple_query("SELECT transaction_timestamp() = statement_timestamp()")?;
    let outside_block = messages.iter().any(|message| {
        matches!(message, postgres::SimpleQueryMessage::Row(row) if row.get(0) == Some("t"))
    });
    Ok(!outside_block)
}

fn statement_columns(statement: &postgres::Statement) -> Vec<ColumnMeta> {
    statement
        .columns()
        .iter()
        .map(|column| ColumnMeta {
            name: column.name().to_string(),
            type_name: column.type_().name().to_string(),
            kind: pg_oid_to_kind(column.type_().oid()),
            nullable: true,
            is_primary_key: false,
        })
        .collect()
}

/// Prepares a request that splits into several statements without letting a
/// rejected parse abort the user's transaction, and reports the transaction
/// block the session is in.
///
/// Inside a transaction block, a failed parse aborts the transaction, so the
/// parse runs under a savepoint that is rolled back when it fails. `SAVEPOINT`
/// is rejected with SQLSTATE 25P01 only outside a block, which also reads the
/// block state the `postgres` crate does not expose. An already aborted
/// transaction is left for the parse to report.
fn prepare_batch_candidate(
    client: &mut Client,
    sql: &str,
) -> Result<(BatchBlock, Result<postgres::Statement, postgres::Error>), postgres::Error> {
    match client.batch_execute("SAVEPOINT dbflux_batch_probe") {
        Ok(()) => {}
        Err(error)
            if error.code() == Some(&postgres::error::SqlState::NO_ACTIVE_SQL_TRANSACTION) =>
        {
            return Ok((BatchBlock::None, client.prepare(sql)));
        }
        Err(error) if is_in_failed_transaction(&error) => {
            return Ok((BatchBlock::Explicit, client.prepare(sql)));
        }
        Err(error) => return Err(error),
    }

    let prepared = client.prepare(sql);
    if prepared.is_err() {
        client.batch_execute("ROLLBACK TO SAVEPOINT dbflux_batch_probe")?;
    }
    client.batch_execute("RELEASE SAVEPOINT dbflux_batch_probe")?;

    Ok((BatchBlock::Explicit, prepared))
}

fn bounded_statement_error(
    error: &postgres::Error,
    query_id: Uuid,
    sent: Option<SentStatement<'_>>,
) -> DbError {
    if error.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) {
        log::info!("[QUERY] Query {} was cancelled", query_id);
        DbError::Cancelled
    } else {
        format_pg_statement_error(error, sent)
    }
}

/// Streams one prepared statement to completion, retaining rows only while
/// `remaining_rows` lasts and deducting the rows it retains.
///
/// The result is flagged as truncated only when this statement produced rows
/// it could not retain.
fn stream_bounded_statement(
    client: &mut Client,
    statement: &postgres::Statement,
    remaining_rows: &mut usize,
    start: Instant,
) -> Result<QueryResult, postgres::Error> {
    let columns = statement_columns(statement);

    let mut stream = client.query_raw(statement, std::iter::empty::<i32>())?;
    let mut rows: Vec<Row> = Vec::new();
    let mut truncated = false;
    while let Some(row) = stream.next()? {
        if *remaining_rows > 0 {
            *remaining_rows -= 1;
            rows.push(
                (0..columns.len())
                    .map(|index| postgres_value_to_value(&row, index))
                    .collect(),
            );
        } else {
            truncated = true;
        }
    }
    let affected = stream.rows_affected();
    drop(stream);

    let affected_rows = if columns.is_empty() { affected } else { None };
    let mut result = QueryResult::table(columns, rows, affected_rows, start.elapsed());
    result.set_rows_truncated(truncated);
    result.set_unsupported_types(unsupported_type_names(&result.rows));
    Ok(result)
}

/// Transaction block the session is in while a bounded batch runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BatchBlock {
    None,
    /// A block the driver opened to stand in for PostgreSQL's implicit
    /// transaction block, which it commits or rolls back itself.
    Implicit,
    /// A block the user opened, in this batch or before it.
    Explicit,
}

/// How a top-level statement of a bounded batch interacts with the
/// transaction block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionControl {
    None,
    /// `BEGIN` or `START TRANSACTION`.
    Open,
    /// `COMMIT`, `END`, `ROLLBACK` or `ABORT`.
    Close,
    /// `SAVEPOINT`, `RELEASE`, `ROLLBACK TO`, or a chained `COMMIT` or
    /// `ROLLBACK`: statements PostgreSQL rejects inside an implicit block.
    RequiresExplicitBlock,
    /// `PREPARE TRANSACTION`.
    PrepareTransaction,
}

fn classify_transaction_control(statement: &str) -> TransactionControl {
    if statement_opens_transaction(statement) {
        return TransactionControl::Open;
    }

    let mut keywords = Vec::new();
    let mut rest = statement;
    while keywords.len() < 4 {
        let (keyword, remainder) = split_leading_keyword(rest);
        let continues_identifier = remainder
            .starts_with(|character: char| character.is_alphanumeric() || "_$".contains(character));
        if keyword.is_empty() || continues_identifier {
            break;
        }
        keywords.push(keyword.to_ascii_uppercase());
        rest = remainder;
    }

    let Some(first_keyword) = keywords.first() else {
        return TransactionControl::None;
    };
    let later_keywords = keywords.get(1..).unwrap_or_default();
    let second_keyword = later_keywords.first().map(String::as_str);

    match first_keyword.as_str() {
        "SAVEPOINT" | "RELEASE" => TransactionControl::RequiresExplicitBlock,
        "PREPARE" if second_keyword == Some("TRANSACTION") => {
            TransactionControl::PrepareTransaction
        }
        "COMMIT" | "ROLLBACK" if second_keyword == Some("PREPARED") => TransactionControl::None,
        "COMMIT" | "END" | "ROLLBACK" | "ABORT" => {
            let chained = later_keywords
                .windows(2)
                .any(|pair| matches!(pair, [and, chain] if and == "AND" && chain == "CHAIN"));
            let rolls_back_to_savepoint =
                first_keyword == "ROLLBACK" && later_keywords.iter().any(|later| later == "TO");

            if chained || rolls_back_to_savepoint {
                TransactionControl::RequiresExplicitBlock
            } else {
                TransactionControl::Close
            }
        }
        _ => TransactionControl::None,
    }
}

/// Decides, before anything runs, where the driver opens its own block for a
/// bounded batch that starts in `initial_block`.
///
/// A simple-protocol batch runs every statement outside a user block inside
/// one implicit block: a user `BEGIN` adopts the statements before it, a
/// `COMMIT` or `ROLLBACK` closes it, and an error rolls it back. The driver
/// reproduces that by opening a block before the first statement that runs
/// outside any block. A statement PostgreSQL would reject inside an implicit
/// block would succeed inside the driver's block, so that shape is refused,
/// as is `PREPARE TRANSACTION`.
fn plan_bounded_batch(
    initial_block: BatchBlock,
    controls: &[TransactionControl],
) -> Result<Vec<bool>, DbError> {
    let mut block = initial_block;
    let mut opens_implicit_block = Vec::with_capacity(controls.len());

    for control in controls {
        let opens = *control == TransactionControl::None && block == BatchBlock::None;
        if opens {
            block = BatchBlock::Implicit;
        }

        match control {
            TransactionControl::PrepareTransaction => {
                return Err(DbError::NotSupported("PostgreSQL: PREPARE TRANSACTION cannot run in a row-limited batch; rejected before execution".to_string()));
            }
            TransactionControl::RequiresExplicitBlock if block == BatchBlock::Implicit => {
                return Err(DbError::NotSupported("PostgreSQL: a row-limited batch cannot run SAVEPOINT, RELEASE, ROLLBACK TO or a chained COMMIT/ROLLBACK after statements outside an explicit transaction; rejected before execution".to_string()));
            }
            _ => {}
        }

        opens_implicit_block.push(opens);
        block = block_after_statement(block, *control);
    }

    Ok(opens_implicit_block)
}

fn block_after_statement(block: BatchBlock, control: TransactionControl) -> BatchBlock {
    match control {
        TransactionControl::Open => BatchBlock::Explicit,
        TransactionControl::Close => BatchBlock::None,
        _ => block,
    }
}

fn rollback_implicit_block(client: &mut Client) {
    if let Err(error) = client.batch_execute("ROLLBACK") {
        log::warn!(
            "[QUERY] ROLLBACK of a failed bounded batch failed: {}",
            error
        );
    }
}

/// Runs a row-limited multi-statement batch one statement at a time, every
/// statement streaming through the bounded path under one row budget shared
/// by the whole request.
///
/// The sync `postgres` crate cannot stream a simple-protocol batch, so the
/// batch is split instead, and [`plan_bounded_batch`] reproduces the
/// transaction boundaries the same script has as one simple query. Statements
/// after the budget is exhausted still run. The batch stops at the first
/// failure, which is reported and recovered from like an unbounded batch.
#[allow(clippy::too_many_arguments)]
fn execute_bounded_batch(
    client: &mut Client,
    sql: &str,
    statements: &[String],
    initial_block: BatchBlock,
    query_id: Uuid,
    start: Instant,
    limit: u32,
    cancelled: &CancelState,
) -> Result<QueryResult, DbError> {
    let controls: Vec<TransactionControl> = statements
        .iter()
        .map(|statement| classify_transaction_control(statement))
        .collect();

    let opens_implicit_block = plan_bounded_batch(initial_block, &controls)?;

    let mut block = initial_block;
    let mut remaining_rows = limit as usize;
    let mut results = Vec::with_capacity(statements.len());
    let mut locator = StatementLocator::new(sql);

    for ((statement, control), opens) in statements.iter().zip(&controls).zip(opens_implicit_block)
    {
        if cancelled.targets(query_id) {
            match block {
                BatchBlock::Implicit => rollback_implicit_block(client),
                // The stop leaves the user's block healthy with the batch's
                // partial work in it, and the cancel that caused it may never
                // reach the server. Rolling back here, while the client is
                // still held, keeps a queued request from settling it and a
                // later COMMIT from keeping that work.
                BatchBlock::Explicit => {
                    if let Err(error) = client.batch_execute("ROLLBACK") {
                        log::warn!(
                            "[QUERY] ROLLBACK of a cancelled bounded batch failed: {}",
                            error
                        );
                        cancelled.owe_rollback();
                    }
                }
                BatchBlock::None => {}
            }
            log::info!("[QUERY] Batch query {} was cancelled", query_id);
            return Err(DbError::Cancelled);
        }

        // At a plain `BEGIN`, PostgreSQL's implicit block becomes the user's
        // block. Running it inside the block the driver opened in its place
        // would change nothing but raise `there is already a transaction in
        // progress`, so the driver's block is adopted instead.
        if *control == TransactionControl::Open
            && block == BatchBlock::Implicit
            && is_plain_begin(statement)
        {
            results.push(QueryResult::table(
                Vec::new(),
                Vec::new(),
                Some(0),
                start.elapsed(),
            ));
            block = BatchBlock::Explicit;
            continue;
        }

        if opens {
            client
                .batch_execute("BEGIN")
                .map_err(|error| recover_from_failed_batch(client, sql, None, &error))?;
            block = BatchBlock::Implicit;
        }

        let sent = SentStatement::within(&mut locator, statement);
        let outcome = client.prepare(statement).and_then(|prepared| {
            stream_bounded_statement(client, &prepared, &mut remaining_rows, start)
        });

        match outcome {
            Ok(result) => results.push(result),
            Err(error) => {
                if block == BatchBlock::Implicit {
                    rollback_implicit_block(client);
                }
                if error.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) {
                    log::info!("[QUERY] Batch query {} was cancelled", query_id);
                    return Err(DbError::Cancelled);
                }
                return Err(recover_from_failed_batch(client, sql, sent, &error));
            }
        }

        block = block_after_statement(block, *control);
    }

    if block == BatchBlock::Implicit {
        client
            .batch_execute("COMMIT")
            .map_err(|error| recover_from_failed_batch(client, sql, None, &error))?;
    }

    let mut result_sets = results.into_iter();
    let Some(mut primary) = result_sets.next() else {
        return Ok(QueryResult::table(
            Vec::new(),
            Vec::new(),
            None,
            start.elapsed(),
        ));
    };
    for extra in result_sets {
        primary.push_additional_result(extra);
    }

    Ok(primary)
}

/// Groups the flat stream of [`SimpleQueryMessage`]s into one [`QueryResult`]
/// per statement. A `CommandComplete` closes the current statement: if it
/// produced rows the result is a table, otherwise it reports the affected-row
/// count. Row values arrive as text and columns are typed `Unknown`.
fn simple_query_messages_to_results(
    messages: Vec<SimpleQueryMessage>,
    total_time: std::time::Duration,
    limit: Option<u32>,
) -> Vec<QueryResult> {
    let row_limit = limit.unwrap_or(u32::MAX) as usize;

    let mut results = Vec::new();
    let mut columns: Option<Vec<ColumnMeta>> = None;
    let mut rows: Vec<Row> = Vec::new();

    for message in messages {
        match message {
            SimpleQueryMessage::Row(row) => {
                if columns.is_none() {
                    columns = Some(
                        row.columns()
                            .iter()
                            .map(|col| ColumnMeta {
                                name: col.name().to_string(),
                                type_name: String::new(),
                                kind: ColumnKind::Unknown,
                                nullable: true,
                                is_primary_key: false,
                            })
                            .collect(),
                    );
                }

                if rows.len() < row_limit {
                    let values = (0..row.columns().len())
                        .map(|i| match row.get(i) {
                            Some(text) => Value::Text(text.to_string()),
                            None => Value::Null,
                        })
                        .collect();
                    rows.push(values);
                }
            }
            SimpleQueryMessage::CommandComplete(affected) => {
                let statement_columns = columns.take().unwrap_or_default();
                let statement_rows = std::mem::take(&mut rows);
                let returned_rows = !statement_columns.is_empty();

                let affected_rows = if returned_rows { None } else { Some(affected) };

                results.push(QueryResult::table(
                    statement_columns,
                    statement_rows,
                    affected_rows,
                    total_time,
                ));
            }
            _ => {}
        }
    }

    // Guard against a trailing row group that never received a CommandComplete.
    if columns.is_some() || !rows.is_empty() {
        let statement_columns = columns.take().unwrap_or_default();
        results.push(QueryResult::table(
            statement_columns,
            std::mem::take(&mut rows),
            None,
            total_time,
        ));
    }

    results
}

fn format_pg_uri_error(e: &postgres::Error, uri: &str) -> DbError {
    let sanitized = sanitize_uri(uri);
    let formatted = POSTGRES_ERROR_FORMATTER.format_uri_error(e, &sanitized);
    log::error!("PostgreSQL URI connection failed: {}", formatted.message);
    formatted.into_connection_error()
}

/// Extract the password from a postgres/postgresql URI into a `SplitSecret` transform.
///
/// When the URI carries embedded credentials (`scheme://user:pass@host/db`), this
/// returns the URI with an empty password placeholder as the skeleton and the
/// extracted (URL-decoded) password as the secret.
///
/// Returns `None` (i.e. `FieldExportTransform::None`) when:
/// - the URI has no `@` (no credentials), or
/// - the user portion has no colon-separated password.
fn split_postgres_uri_secret(uri: &str) -> FieldExportTransform {
    let prefix_end = if uri.starts_with("postgresql://") {
        13
    } else if uri.starts_with("postgres://") {
        11
    } else {
        return FieldExportTransform::None;
    };

    let prefix = &uri[..prefix_end];
    let rest = &uri[prefix_end..];

    let at_pos = match rest.find('@') {
        Some(p) => p,
        None => return FieldExportTransform::None,
    };

    let user_pass = &rest[..at_pos];
    let after_at = &rest[at_pos..];

    let colon_pos = match user_pass.find(':') {
        Some(p) => p,
        None => return FieldExportTransform::None,
    };

    let user = &user_pass[..colon_pos];
    let encoded_pass = &user_pass[colon_pos + 1..];

    if encoded_pass.is_empty() {
        return FieldExportTransform::None;
    }

    let password = urlencoding::decode(encoded_pass)
        .unwrap_or_else(|_| encoded_pass.into())
        .into_owned();

    let skeleton = format!("{}{}:{}", prefix, user, after_at);

    FieldExportTransform::SplitSecret {
        skeleton,
        secret: dbflux_core::secrecy::SecretString::from(password),
    }
}

fn inject_password_into_pg_uri(base_uri: &str, password: Option<&str>) -> String {
    let password = match password {
        Some(p) if !p.is_empty() => p,
        _ => return base_uri.to_string(),
    };

    if !base_uri.starts_with("postgresql://") && !base_uri.starts_with("postgres://") {
        return base_uri.to_string();
    }

    let prefix_end = if base_uri.starts_with("postgresql://") {
        13
    } else {
        11
    };

    let rest = &base_uri[prefix_end..];
    let prefix = &base_uri[..prefix_end];

    if let Some(at_pos) = rest.find('@') {
        let user_pass = &rest[..at_pos];
        let after_at = &rest[at_pos..];

        if let Some(colon_pos) = user_pass.find(':') {
            if user_pass[colon_pos + 1..].is_empty() {
                let user = &user_pass[..colon_pos];
                let encoded_password = urlencoding::encode(password);
                return format!("{}{}:{}{}", prefix, user, encoded_password, after_at);
            }
            return base_uri.to_string();
        } else {
            let encoded_password = urlencoding::encode(password);
            return format!("{}{}:{}{}", prefix, user_pass, encoded_password, after_at);
        }
    }

    base_uri.to_string()
}

/// Appends dbflux's client identity as `application_name` unless the connection string
/// already declares one, so a user-supplied `application_name` always wins.
fn with_client_identity(conn_str: &str) -> String {
    if has_application_name(conn_str) {
        return conn_str.to_string();
    }

    let identity = dbflux_core::client_identity();
    let is_uri = conn_str.starts_with("postgres://") || conn_str.starts_with("postgresql://");

    if is_uri {
        let separator = if conn_str.contains('?') { '&' } else { '?' };
        format!("{}{}application_name={}", conn_str, separator, identity)
    } else {
        format!("{} application_name={}", conn_str, identity)
    }
}

/// Detects an `application_name` key in both the libpq keyword syntax (space-separated
/// `key=value` pairs) and the URI query syntax (`?application_name=` / `&application_name=`).
fn has_application_name(conn_str: &str) -> bool {
    conn_str.match_indices("application_name=").any(|(idx, _)| {
        idx == 0 || matches!(conn_str.as_bytes().get(idx - 1), Some(b' ' | b'?' | b'&'))
    })
}

pub(crate) fn pg_quote_ident(ident: &str) -> String {
    debug_assert!(!ident.is_empty(), "identifier cannot be empty");
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn is_safe_postgres_type_expression(expression: &str) -> bool {
    let trimmed = expression.trim();

    if trimmed.is_empty()
        || trimmed.contains('"')
        || trimmed.contains('\'')
        || trimmed.contains(';')
        || trimmed.contains("--")
        || trimmed.contains("/*")
        || trimmed.contains("*/")
    {
        return false;
    }

    let chars: Vec<char> = trimmed.chars().collect();
    let mut paren_depth = 0usize;
    let mut saw_identifier = false;
    let mut index = 0usize;

    while index < chars.len() {
        // Invariant: index < chars.len() — loop guard ensures this.
        #[allow(clippy::indexing_slicing)]
        let ch = chars[index];
        match ch {
            'A'..='Z' | 'a'..='z' | '_' => saw_identifier = true,
            '0'..='9' | ' ' | '\t' | '\n' | '\r' | '.' | ',' => {}
            '(' => paren_depth += 1,
            ')' => {
                if paren_depth == 0 {
                    return false;
                }
                paren_depth -= 1;
            }
            '[' => {
                if chars.get(index + 1) != Some(&']') {
                    return false;
                }
                index += 1;
            }
            _ => return false,
        }

        index += 1;
    }

    paren_depth == 0 && saw_identifier
}

fn pg_qualified_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(s) => format!("{}.{}", pg_quote_ident(s), pg_quote_ident(name)),
        None => pg_quote_ident(name),
    }
}

fn get_schema_indexes(client: &mut Client, schema: &str) -> Result<Vec<SchemaIndexInfo>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                i.relname::text as index_name,
                t.relname::text as table_name,
                array_agg(a.attname::text ORDER BY array_position(ix.indkey, a.attnum)) as columns,
                ix.indisunique as is_unique,
                ix.indisprimary as is_primary
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey)
            WHERE n.nspname = $1
                -- A partitioned table is relkind = 'p' but carries its own
                -- entries in pg_index, so restricting to 'r' silently drops
                -- the parent's indexes while keeping each partition's.
                AND t.relkind IN ('r', 'p')
            GROUP BY i.relname, t.relname, ix.indisunique, ix.indisprimary
            ORDER BY t.relname, i.relname
            "#,
            &[&schema],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    Ok(rows
        .iter()
        .filter_map(|row| {
            let name: String = row.try_get(0).ok()?;
            let table_name: String = row.try_get(1).ok()?;
            let columns: Vec<String> = row.try_get(2).ok()?;
            let is_unique: bool = row.try_get(3).ok()?;
            let is_primary: bool = row.try_get(4).ok()?;

            Some(SchemaIndexInfo {
                name,
                table_name,
                columns,
                is_unique,
                is_primary,
            })
        })
        .collect())
}

fn get_schema_foreign_keys(
    client: &mut Client,
    schema: &str,
) -> Result<Vec<SchemaForeignKeyInfo>, DbError> {
    // Same pg_constraint query as get_foreign_keys, without the table filter.
    let rows = client
        .query(
            r#"
            SELECT
                con.conname::text,
                r.relname::text AS table_name,
                la.attname::text,
                rn.nspname::text AS referenced_schema,
                rt.relname::text AS referenced_table,
                ra.attname::text AS referenced_column,
                CASE con.confdeltype
                    WHEN 'a' THEN NULL WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
                    WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT'
                END::text AS delete_rule,
                CASE con.confupdtype
                    WHEN 'a' THEN NULL WHEN 'r' THEN 'RESTRICT' WHEN 'c' THEN 'CASCADE'
                    WHEN 'n' THEN 'SET NULL' WHEN 'd' THEN 'SET DEFAULT'
                END::text AS update_rule
            FROM pg_catalog.pg_constraint con
            JOIN pg_catalog.pg_class r ON r.oid = con.conrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = r.relnamespace
            JOIN LATERAL unnest(con.conkey, con.confkey)
                WITH ORDINALITY AS k(local_attnum, ref_attnum, ord) ON true
            JOIN pg_catalog.pg_attribute la
                ON la.attrelid = con.conrelid AND la.attnum = k.local_attnum
            JOIN pg_catalog.pg_attribute ra
                ON ra.attrelid = con.confrelid AND ra.attnum = k.ref_attnum
            JOIN pg_catalog.pg_class rt ON rt.oid = con.confrelid
            JOIN pg_catalog.pg_namespace rn ON rn.oid = rt.relnamespace
            WHERE con.contype = 'f'
                AND n.nspname = $1
            ORDER BY r.relname, con.conname, k.ord
            "#,
            &[&schema],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut builder = SchemaForeignKeyBuilder::new();

    for row in &rows {
        let name: String = row.get(0);
        let table_name: String = row.get(1);
        let column: String = row.get(2);
        let referenced_schema: Option<String> = row.get(3);
        let referenced_table: String = row.get(4);
        let referenced_column: String = row.get(5);
        let on_delete: Option<String> =
            row.get::<_, Option<String>>(6).filter(|s| s != "NO ACTION");
        let on_update: Option<String> =
            row.get::<_, Option<String>>(7).filter(|s| s != "NO ACTION");

        builder.add_column(
            table_name,
            name,
            column,
            referenced_schema,
            referenced_table,
            referenced_column,
            on_update,
            on_delete,
        );
    }

    Ok(builder.build_sorted())
}

// =============================================================================
// Dependents introspection (stub — not yet wired into ConnectedProfile cache)
// =============================================================================
//
// Wiring note: `table_details()` on the `RelationalConnection` trait returns
// `TableInfo` synchronously and has no access to `ConnectedProfile`. The app
// layer would need to call `fetch_dependents` in the same background task that
// fetches table details, then write the result via `ConnectedProfile::populate_dependents`.
// That wiring is deferred to a follow-up slice once the fetch task pattern is
// extended to return both `TableInfo` and `Vec<RelationRef>`.

/// Fetch objects that depend on `schema.table` from a live PostgreSQL client.
///
/// Covers:
///  - Views (`pg_class.relkind = 'v'`) depending on the table via `pg_depend`.
///  - Materialized views (`pg_class.relkind = 'm'`).
///  - Tables with a foreign-key referencing this table (`pg_constraint`).
///  - Triggers defined on the table.
///
/// Returns an error if the query fails; returns an empty `Vec` when the table
/// has no dependents.
pub fn fetch_dependents(
    client: &mut Client,
    schema: &str,
    table: &str,
) -> Result<Vec<dbflux_core::RelationRef>, DbError> {
    use dbflux_core::{RelationKind, RelationRef};

    let mut deps: Vec<RelationRef> = Vec::new();

    // Views and materialized views via pg_depend
    let view_rows = client
        .query(
            "
        SELECT
            n.nspname AS dep_schema,
            c.relname AS dep_name,
            c.relkind  AS dep_kind
        FROM pg_depend d
        JOIN pg_class c  ON c.oid = d.objid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_class src ON src.oid = d.refobjid
        JOIN pg_namespace sn ON sn.oid = src.relnamespace
        WHERE d.deptype = 'n'
          AND src.relname = $1
          AND sn.nspname  = $2
          AND c.relkind IN ('v', 'm')
        ",
            &[&table, &schema],
        )
        .map_err(|e| DbError::QueryFailed(format!("fetch_dependents views: {}", e).into()))?;

    for row in view_rows {
        let dep_schema: &str = row.get("dep_schema");
        let dep_name: &str = row.get("dep_name");
        let relkind: i8 = row.get("dep_kind");
        let kind = if relkind == b'm' as i8 {
            RelationKind::MaterializedView
        } else {
            RelationKind::View
        };
        deps.push(RelationRef {
            kind,
            qualified_name: format!("{}.{}", dep_schema, dep_name),
        });
    }

    // FK child tables via pg_constraint: children are the FK constraints
    // whose referenced side (confrelid) is the requested table.
    let fk_rows = client
        .query(
            "
        SELECT
            cn.nspname::text AS child_schema,
            cr.relname::text AS child_table,
            la.attname::text AS child_col
        FROM pg_catalog.pg_constraint con
        JOIN pg_catalog.pg_class cr ON cr.oid = con.conrelid
        JOIN pg_catalog.pg_namespace cn ON cn.oid = cr.relnamespace
        JOIN pg_catalog.pg_class pr ON pr.oid = con.confrelid
        JOIN pg_catalog.pg_namespace pn ON pn.oid = pr.relnamespace
        JOIN LATERAL unnest(con.conkey)
            WITH ORDINALITY AS k(local_attnum, ord) ON true
        JOIN pg_catalog.pg_attribute la
            ON la.attrelid = con.conrelid AND la.attnum = k.local_attnum
        WHERE con.contype = 'f'
          AND pn.nspname = $1
          AND pr.relname = $2
        GROUP BY cn.nspname, cr.relname, la.attname
        ",
            &[&schema, &table],
        )
        .map_err(|e| DbError::QueryFailed(format!("fetch_dependents fk_children: {}", e).into()))?;

    for row in fk_rows {
        let child_schema: &str = row.get("child_schema");
        let child_table: &str = row.get("child_table");
        let child_col: &str = row.get("child_col");
        let qualified = format!("{}.{}.{}", child_schema, child_table, child_col);

        // Deduplicate: only add the table reference once per unique table.
        let table_qname = format!("{}.{}", child_schema, child_table);
        if !deps
            .iter()
            .any(|d| d.kind == RelationKind::ForeignKeyChild && d.qualified_name == table_qname)
        {
            let _ = child_col;
            deps.push(RelationRef {
                kind: RelationKind::ForeignKeyChild,
                qualified_name: table_qname,
            });
        }
        let _ = qualified;
    }

    // Triggers on the table
    let trigger_rows = client
        .query(
            "
        SELECT trigger_schema, trigger_name
        FROM information_schema.triggers
        WHERE event_object_schema = $1
          AND event_object_table  = $2
        GROUP BY trigger_schema, trigger_name
        ",
            &[&schema, &table],
        )
        .map_err(|e| DbError::QueryFailed(format!("fetch_dependents triggers: {}", e).into()))?;

    for row in trigger_rows {
        let trig_schema: &str = row.get("trigger_schema");
        let trig_name: &str = row.get("trigger_name");
        deps.push(RelationRef {
            kind: RelationKind::Trigger,
            qualified_name: format!("{}.{}", trig_schema, trig_name),
        });
    }

    Ok(deps)
}

/// Map PostgreSQL `pg_proc.prokind` to `RoutineKind`.
///
/// Returns `None` for prokind values that are excluded from the routines folder
/// (e.g. trigger functions with prokind = 't').
fn prokind_to_routine_kind(prokind: char) -> Option<RoutineKind> {
    match prokind {
        'f' => Some(RoutineKind::Function),
        'p' => Some(RoutineKind::Procedure),
        'a' => Some(RoutineKind::Aggregate),
        'w' => Some(RoutineKind::Window),
        _ => None,
    }
}

fn get_schema_routines(
    client: &mut postgres::Client,
    schema: &str,
) -> Result<Vec<RoutineInfo>, DbError> {
    let rows = client
        .query(
            r#"
            SELECT
                p.proname AS name,
                p.prokind::char AS prokind,
                pg_catalog.pg_get_function_identity_arguments(p.oid) AS identity_args,
                pg_catalog.pg_get_function_result(p.oid) AS return_type
            FROM pg_catalog.pg_proc p
            JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = $1
              AND p.prokind IN ('f','p','a','w')
            ORDER BY p.proname, identity_args
            "#,
            &[&schema],
        )
        .map_err(|e| format_pg_query_error(&e))?;

    let mut routines = Vec::with_capacity(rows.len());

    for row in &rows {
        let name: String = row.get("name");
        let prokind_str: &str = row.get("prokind");
        let identity_args: String = row.get("identity_args");
        let return_type: Option<String> = row.get("return_type");

        let prokind_char = prokind_str.chars().next().unwrap_or('f');
        let Some(kind) = prokind_to_routine_kind(prokind_char) else {
            continue;
        };

        let specific_name = format!("{}({})", name, identity_args);

        let parameter_types: Vec<String> = if identity_args.is_empty() {
            Vec::new()
        } else {
            vec![identity_args.clone()]
        };

        routines.push(RoutineInfo {
            name,
            kind,
            specific_name,
            parameter_types,
            return_type_hint: return_type,
        });
    }

    Ok(routines)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_new_connection_starts_with_prefer() {
        let driver = PostgresDriver::new();
        assert_eq!(driver.new_connection_ssl_mode(), Some("prefer"));
        assert!(
            driver
                .metadata()
                .ssl_modes
                .is_some_and(|modes| modes.iter().any(|option| option.id == "prefer"))
        );
    }

    #[test]
    fn a_missing_ssl_mode_still_resolves_to_prefer() {
        let driver = PostgresDriver::new();
        let mode_of = |values: &[(&str, &str)]| {
            let values = values
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            match driver.build_config(&values) {
                Ok(DbConfig::Postgres { ssl_mode, .. }) => ssl_mode,
                other => panic!("unexpected config: {other:?}"),
            }
        };
        let expected = Some("prefer".to_string());

        // What an import and headless creation build from values without a mode.
        let form = [
            ("host", "db.example.com"),
            ("port", "1234"),
            ("user", "app"),
            ("database", "app"),
        ];
        assert_eq!(mode_of(&form), expected);

        let uri = "postgresql://app@db.example.com/app";
        assert_eq!(mode_of(&[("use_uri", "true"), ("uri", uri)]), expected);
        assert!(
            driver
                .parse_uri(uri)
                .is_some_and(|values| !values.contains_key("ssl_mode"))
        );

        // What a profile saved without the field connects with.
        let mut config = driver
            .build_config(
                &form
                    .iter()
                    .map(|(key, value)| (key.to_string(), value.to_string()))
                    .collect(),
            )
            .expect("form config");
        if let DbConfig::Postgres { ssl_mode, .. } = &mut config {
            *ssl_mode = None;
        }
        let extracted = super::extract_postgres_config(&config);
        assert_eq!(extracted.expect("extract").ssl_mode, "prefer");
    }

    #[test]
    fn ssl_modes_declare_what_they_verify() {
        use dbflux_core::ServerVerification as V;

        let metadata = &*super::METADATA;
        let declared: Vec<_> = metadata
            .ssl_modes
            .into_iter()
            .flatten()
            .map(|mode| (mode.id, mode.verifies))
            .collect();

        assert_eq!(
            declared,
            [
                ("disable", V::Unencrypted),
                ("allow", V::Unverified),
                ("prefer", V::Unverified),
                ("require", V::Unverified),
                ("verify-ca", V::Certificate),
                ("verify-full", V::CertificateAndHost),
            ],
            "{}",
            metadata.id
        );
    }

    use super::{POSTGRES_FORM, SentStatement, sent_byte_position};
    use postgres::error::ErrorPosition;

    #[test]
    fn rds_iam_is_listed_on_import_and_other_uris_are_quiet() {
        use dbflux_core::{DbDriver as _, LocalAccess};

        let listed = |field: &str, value: &str| {
            let values = std::collections::HashMap::from([(field.to_string(), value.to_string())]);
            super::PostgresDriver::new().imported_local_access(&values)
        };
        let credentials = |field: &'static str| vec![(field, LocalAccess::MachineCredentials)];

        assert_eq!(listed("rds_iam", "true"), credentials("rds_iam"));
        for uri in [
            "postgres://u@h/d?dbfluxAuth=rds-iam&awsProfile=work",
            "postgresql://u@h/d?DBFLUXAUTH=RDS%2DIAM",
            "not a uri ?dbfluxAuth=rds-iam",
        ] {
            assert_eq!(listed("uri", uri), credentials("uri"), "{uri}");
        }
        for uri in [
            "postgres://u@h/d",
            "postgres://u@h/d?sslrootcert=/tmp/ca.pem&sslkey=/tmp/k.pem",
            "host=h user=u",
        ] {
            assert!(listed("uri", uri).is_empty(), "{uri}");
        }
    }

    /// Why `service` and `passfile` need no import permission: the client that
    /// reads a connection string refuses them.
    #[test]
    fn the_client_refuses_service_and_password_files() {
        for uri in [
            "postgres://u@h/d?service=mine",
            "postgres://u@h/d?passfile=/tmp/pgpass",
            "host=h service=mine",
        ] {
            assert!(uri.parse::<postgres::Config>().is_err(), "{uri}");
        }
    }

    #[test]
    fn an_original_position_becomes_a_byte_offset_in_the_sent_text() {
        // `é` takes two bytes, so character 13 (1-based) starts at byte 13.
        let sql = "SELECT 'é', FROM t";
        let sent = SentStatement::whole(sql).expect("whole request");

        let position = sent_byte_position(sent, &ErrorPosition::Original(13));

        assert_eq!(position, Some(13));
        assert_eq!(sql.chars().nth(12), Some('F'));
        assert_eq!(
            position.map(|offset| &sql[offset..offset + 4]),
            Some("FROM")
        );
    }

    #[test]
    fn a_statement_position_is_shifted_by_the_statement_start() {
        let sent = SentStatement {
            text: "SELECT FROM",
            start: 20,
        };

        assert_eq!(
            sent_byte_position(sent, &ErrorPosition::Original(8)),
            Some(27)
        );
    }

    #[test]
    fn an_internal_position_is_ignored() {
        let sent = SentStatement::whole("SELECT f()").expect("whole request");
        let internal = ErrorPosition::Internal {
            position: 3,
            query: "SELECT 1 +".to_string(),
        };

        assert_eq!(sent_byte_position(sent, &internal), None);
    }

    #[test]
    fn a_position_past_the_sent_text_is_dropped() {
        let sent = SentStatement::whole("SELECT").expect("whole request");

        assert_eq!(sent_byte_position(sent, &ErrorPosition::Original(40)), None);
    }

    #[test]
    fn postgres_type_value_expressions() {
        use dbflux_core::SqlDialect as _;

        let dialect = &super::POSTGRES_DIALECT;
        assert_eq!(
            dialect.type_value_expressions("timestamptz"),
            vec!["now()", "CURRENT_TIMESTAMP"]
        );
        assert_eq!(
            dialect.type_value_expressions("timestamp(3) with time zone"),
            vec!["now()", "CURRENT_TIMESTAMP"]
        );
        assert_eq!(
            dialect.type_value_expressions("uuid"),
            vec!["gen_random_uuid()"]
        );
        assert_eq!(dialect.type_value_expressions("date"), vec!["CURRENT_DATE"]);
        assert_eq!(dialect.type_value_expressions("int4"), vec!["0"]);
        assert_eq!(
            dialect.type_value_expressions("bool"),
            vec!["TRUE", "FALSE"]
        );
        assert_eq!(dialect.type_value_expressions("varchar(255)"), vec!["''"]);
        assert_eq!(dialect.type_value_expressions("numeric(12,2)"), vec!["0"]);
        assert_eq!(dialect.type_value_expressions("_text"), Vec::<&str>::new());
        assert_eq!(
            dialect.type_value_expressions("interval"),
            Vec::<&str>::new()
        );
        assert_eq!(
            dialect.type_value_expressions("geometry"),
            Vec::<&str>::new()
        );
    }

    use super::{
        NUMERIC_SIGN_NAN, NUMERIC_SIGN_NEGATIVE, NUMERIC_SIGN_NEGATIVE_INFINITY,
        NUMERIC_SIGN_POSITIVE, NUMERIC_SIGN_POSITIVE_INFINITY, POSTGRES_DIALECT, PgAnyValue,
        PgNumericText, PgSslMode, PgTextSearchText, PgVectorText, PostgresCodeGenerator,
        PostgresDialect, PostgresDriver, PostgresErrorFormatter, TSQUERY_OP_AND, TSQUERY_OP_NOT,
        TSQUERY_OP_OR, TSQUERY_OP_PHRASE, TlsVerification, build_keyword_conn_string,
        decode_numeric, decode_pgvector_halfvec, decode_pgvector_sparsevec, decode_pgvector_vector,
        decode_tsquery, decode_tsvector, decoded_to_value, format_pgvector_dense,
        format_pgvector_float4, format_pgvector_sparse, inject_password_into_pg_uri,
        naive_timestamp_to_value, numeric_array_to_value, parse_pg_sslmode, pg_date_to_value,
        pg_timestamp_to_value, pgvector_array_decode_to_value, pgvector_array_values_to_value,
        plan_postgres_semantic_request, prokind_to_routine_kind, text_search_array_values_to_value,
        undecodable_to_value, unsupported_type_names, uri_sslmode_value, with_client_identity,
        with_keyword_sslmode, with_protocol_sslmode,
    };
    use super::{PgSystemInteger, PgTid, system_integer_value};
    use dbflux_core::{
        AddColumnRequest, AlterColumnRequest, CodeGenerator, ColumnAssignment, ConnectionProfile,
        CreateTableSpec, CreateTypeRequest, DatabaseCategory, DbConfig, DbDriver, DbError,
        DdlRejection, DefaultSpec, DropColumnRequest, FormValues, MutationRequest, QueryLanguage,
        RowInsert, SemanticRequest, SqlDialect, SqlMutationGenerator, SqlQueryBuilder,
        TableBrowseRequest, TableRef, TransferFamily, TypeAttributeDefinition, TypeDefinition,
        Value, WhereOperator,
    };
    use postgres::config::SslMode;
    use postgres::types::{FromSql, Kind, Type};
    use std::str::FromStr;
    use std::sync::RwLock;
    use uuid::Uuid;

    #[test]
    fn running_query_id_reports_none_when_nothing_is_running() {
        let marker = RwLock::new(None);

        assert_eq!(super::running_query_id(&marker).expect("read marker"), None);
    }

    #[test]
    fn running_query_id_reports_the_marked_query() {
        let query_id = Uuid::new_v4();
        let marker = RwLock::new(Some(query_id));

        assert_eq!(
            super::running_query_id(&marker).expect("read marker"),
            Some(query_id)
        );
    }

    #[test]
    fn cancel_state_targets_only_the_query_a_cancel_was_sent_for() {
        let state = super::CancelState::default();
        let cancelled_query = Uuid::new_v4();
        let next_query = Uuid::new_v4();

        assert!(!state.targets(cancelled_query));
        assert!(!state.owes_rollback());

        let send = state.begin_send(cancelled_query);
        assert!(state.targets(cancelled_query), "an in-flight cancel counts");
        assert!(state.owes_rollback(), "an in-flight cancel counts");

        state.finish_send(send, true);
        assert!(state.targets(cancelled_query));
        assert!(state.owes_rollback());
        assert!(
            !state.targets(next_query),
            "a cancel of an earlier query must not stop the next one"
        );
    }

    #[test]
    fn cancel_state_forgets_a_failed_send() {
        let state = super::CancelState::default();
        let query = Uuid::new_v4();

        let send = state.begin_send(query);
        state.finish_send(send, false);

        assert!(!state.targets(query));
        assert!(!state.owes_rollback());
    }

    #[test]
    fn cancel_state_keeps_a_sent_cancel_when_an_overlapping_send_fails() {
        let state = super::CancelState::default();
        let query = Uuid::new_v4();

        let failing = state.begin_send(query);
        let succeeding = state.begin_send(query);
        state.finish_send(succeeding, true);
        state.finish_send(failing, false);

        assert!(state.targets(query), "the failed send erased the sent one");
        assert!(
            state.owes_rollback(),
            "the failed send erased the obligation"
        );
    }

    #[test]
    fn cancel_state_settle_clears_the_obligation_only() {
        let state = super::CancelState::default();
        let query = Uuid::new_v4();

        let send = state.begin_send(query);
        state.finish_send(send, true);
        state.settle();

        assert!(!state.owes_rollback());
        assert!(state.targets(query));
    }

    #[test]
    fn cancel_state_owes_nothing_for_a_send_its_statement_outlived() {
        let state = super::CancelState::default();
        let query = Uuid::new_v4();

        let send = state.begin_send(query);
        state.settle();
        assert!(
            !state.owes_rollback(),
            "the statement succeeded while the cancel was being sent"
        );

        state.finish_send(send, true);
        assert!(
            !state.owes_rollback(),
            "a cancel that reached an idle session must not owe a ROLLBACK"
        );
        assert!(state.targets(query));
    }

    #[test]
    fn cancel_state_owes_nothing_for_a_cancel_sent_while_its_statement_ran() {
        let state = super::CancelState::default();
        let marker = RwLock::new(None);
        let query_id = Uuid::new_v4();
        let guard = super::ActiveQueryGuard::activate(&marker, query_id).expect("activate");

        super::cancel_while_running(&marker, &dbflux_core::QueryHandle { id: query_id }, || {
            let send = state.begin_send(query_id);
            state.finish_send(send, true);
            Ok(())
        })
        .expect("send");
        drop(guard);
        state.settle();

        assert!(
            !state.owes_rollback(),
            "the statement succeeded after the cancel, so it aborted nothing"
        );
        assert!(
            super::cancel_while_running(
                &marker,
                &dbflux_core::QueryHandle { id: query_id },
                || { panic!("no cancel may be sent once the marker is cleared") }
            )
            .is_ok()
        );
    }

    #[test]
    fn cancel_state_keeps_a_local_stop_owed_when_the_send_fails() {
        let state = super::CancelState::default();
        let query = Uuid::new_v4();

        let send = state.begin_send(query);
        assert!(state.targets(query));
        state.owe_rollback();
        state.finish_send(send, false);

        assert!(
            state.owes_rollback(),
            "a batch stopped inside the user's transaction must still be rolled back"
        );
    }

    #[test]
    #[ignore = "requires Docker daemon"]
    fn local_cancel_stop_rolls_back_the_users_block_before_releasing_the_client() {
        dbflux_test_support::containers::with_postgres_url(|url| {
            let mut client = postgres::Client::connect(&url, postgres::NoTls)
                .map_err(|e| DbError::ConnectionFailed(e.to_string().into()))?;
            let setup = |client: &mut postgres::Client, sql: &str| {
                client
                    .batch_execute(sql)
                    .map_err(|e| DbError::QueryFailed(e.to_string().into()))
            };
            setup(&mut client, "CREATE TABLE stopped_batch (id int)")?;
            setup(&mut client, "BEGIN; INSERT INTO stopped_batch VALUES (1)")?;

            let state = super::CancelState::default();
            let query_id = Uuid::new_v4();
            let _in_flight = state.begin_send(query_id);
            let sql = "INSERT INTO stopped_batch VALUES (2); SELECT 1";
            let statements = vec![
                "INSERT INTO stopped_batch VALUES (2)".to_string(),
                "SELECT 1".to_string(),
            ];

            let outcome = super::execute_bounded_batch(
                &mut client,
                sql,
                &statements,
                super::BatchBlock::Explicit,
                query_id,
                std::time::Instant::now(),
                10,
                &state,
            );
            assert!(matches!(outcome, Err(DbError::Cancelled)), "{outcome:?}");

            setup(&mut client, "COMMIT")?;
            let count: i64 = client
                .query_one("SELECT count(*) FROM stopped_batch", &[])
                .map_err(|e| DbError::QueryFailed(e.to_string().into()))?
                .get(0);
            assert_eq!(
                count, 0,
                "the stopped block was committed instead of rolled back"
            );
            Ok::<_, DbError>(())
        })
        .expect("live test");
    }

    #[test]
    fn cancel_state_owes_for_a_send_started_after_a_settle() {
        let state = super::CancelState::default();
        let earlier = Uuid::new_v4();
        let later = Uuid::new_v4();

        let first = state.begin_send(earlier);
        state.finish_send(first, true);
        state.settle();

        let second = state.begin_send(later);
        state.finish_send(second, true);

        assert!(state.owes_rollback());
    }

    #[test]
    fn active_query_guard_marks_the_query_and_clears_it_on_drop() {
        let marker = RwLock::new(None);
        let query_id = Uuid::new_v4();

        let guard = super::ActiveQueryGuard::activate(&marker, query_id).expect("activate");
        assert_eq!(*marker.read().expect("read marker"), Some(query_id));

        drop(guard);
        assert_eq!(*marker.read().expect("read marker"), None);
    }

    #[test]
    fn cancel_while_running_sends_the_cancel_for_the_running_query() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(query.id));
        let mut sent = false;

        super::cancel_while_running(&marker, &query, || {
            sent = true;
            Ok(())
        })
        .expect("cancel");

        assert!(sent);
    }

    #[test]
    fn cancel_while_running_sends_nothing_once_the_query_finished() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(None);

        super::cancel_while_running(&marker, &query, || {
            panic!("no cancel may be sent for a finished query")
        })
        .expect("a finished query is not an error");
    }

    #[test]
    fn cancel_while_running_never_cancels_the_next_query() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(Uuid::new_v4()));

        super::cancel_while_running(&marker, &query, || {
            panic!("the cancel would stop the next query")
        })
        .expect("a superseded query is not an error");

        assert!(marker.read().expect("read marker").is_some());
    }

    #[test]
    fn cancel_while_running_holds_the_marker_until_the_cancel_is_sent() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(query.id));

        super::cancel_while_running(&marker, &query, || {
            assert!(
                matches!(marker.try_write(), Err(std::sync::TryLockError::WouldBlock)),
                "the query must not clear its marker, and so release the connection, mid-cancel"
            );
            Ok(())
        })
        .expect("cancel");

        assert!(marker.try_write().is_ok());
    }

    #[test]
    fn cancel_while_running_returns_the_send_failure() {
        let query = dbflux_core::QueryHandle::new();
        let marker = RwLock::new(Some(query.id));

        let result = super::cancel_while_running(&marker, &query, || {
            Err(DbError::QueryFailed("unreachable".to_string().into()))
        });

        assert!(matches!(result, Err(DbError::QueryFailed(_))));
    }

    #[test]
    fn recorded_active_query_reports_the_running_query_or_idle() {
        let query_id = Uuid::new_v4();

        assert!(matches!(
            super::recorded_active_query(&RwLock::new(Some(query_id))),
            dbflux_core::ActiveQuery::Running(handle) if handle.id == query_id
        ));
        assert!(matches!(
            super::recorded_active_query(&RwLock::new(None)),
            dbflux_core::ActiveQuery::Idle
        ));
    }

    #[test]
    fn recorded_active_query_does_not_wait_behind_a_queued_writer() {
        let marker = std::sync::Arc::new(RwLock::new(Some(Uuid::new_v4())));
        let reader = marker.read().expect("read marker");
        let writer = std::thread::spawn({
            let marker = marker.clone();
            move || *marker.write().expect("write marker") = None
        });
        std::thread::sleep(std::time::Duration::from_millis(100));

        let (sender, received) = std::sync::mpsc::channel();
        std::thread::spawn({
            let marker = marker.clone();
            move || {
                sender
                    .send(super::recorded_active_query(&marker))
                    .expect("send recorded query")
            }
        });
        let recorded = received
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("recorded_active_query must not wait for the marker");

        assert!(!matches!(recorded, dbflux_core::ActiveQuery::Untracked));
        drop(reader);
        writer.join().expect("writer");
    }

    #[test]
    fn recorded_active_query_does_not_wait_for_a_busy_marker() {
        let marker = RwLock::new(Some(Uuid::new_v4()));
        let _writer = marker.write().expect("write marker");

        assert!(matches!(
            super::recorded_active_query(&marker),
            dbflux_core::ActiveQuery::Idle
        ));
    }

    fn sparsevec_payload(dimension: i32, indices: &[i32], values: &[f32]) -> Vec<u8> {
        assert_eq!(indices.len(), values.len());

        let mut payload = Vec::new();
        payload.extend_from_slice(&dimension.to_be_bytes());
        payload.extend_from_slice(&(indices.len() as i32).to_be_bytes());
        payload.extend_from_slice(&0i32.to_be_bytes());

        for index in indices {
            payload.extend_from_slice(&index.to_be_bytes());
        }

        for value in values {
            payload.extend_from_slice(&value.to_be_bytes());
        }

        payload
    }

    #[test]
    fn pgvector_scalar_decoders_render_canonical_text() {
        let mut vector = Vec::new();
        vector.extend_from_slice(&2u16.to_be_bytes());
        vector.extend_from_slice(&0u16.to_be_bytes());
        vector.extend_from_slice(&1.5f32.to_be_bytes());
        vector.extend_from_slice(&(-2.25f32).to_be_bytes());

        let mut halfvec = Vec::new();
        halfvec.extend_from_slice(&2u16.to_be_bytes());
        halfvec.extend_from_slice(&0u16.to_be_bytes());
        halfvec.extend_from_slice(&half::f16::from_f32(1.5).to_bits().to_be_bytes());
        halfvec.extend_from_slice(&half::f16::from_f32(-2.25).to_bits().to_be_bytes());

        let sparsevec = sparsevec_payload(4, &[0, 3], &[1.5, -2.25]);

        assert_eq!(
            decode_pgvector_vector(&vector).expect("valid vector").0,
            "[1.5,-2.25]"
        );
        assert_eq!(
            decode_pgvector_halfvec(&halfvec).expect("valid halfvec").0,
            "[1.5,-2.25]"
        );
        assert_eq!(
            decode_pgvector_sparsevec(&sparsevec)
                .expect("valid sparsevec")
                .0,
            "{1:1.5,4:-2.25}/4"
        );
    }

    #[test]
    fn pgvector_float4_formatter_matches_postgres_shortest_decimal_boundaries() {
        let cases = [
            (1e-6_f32, "1e-06"),
            (1e-5_f32, "1e-05"),
            (1e-4_f32, "0.0001"),
            (999_999_f32, "999999"),
            (1e6_f32, "1e+06"),
            (1e20_f32, "1e+20"),
            (-1e-6_f32, "-1e-06"),
            (-1e5_f32, "-100000"),
            (-1e20_f32, "-1e+20"),
            (f32::MIN_POSITIVE, "1.1754944e-38"),
            (f32::MAX, "3.4028235e+38"),
            (0.0_f32, "0"),
            (-0.0_f32, "-0"),
        ];

        for (value, expected) in cases {
            assert_eq!(format_pgvector_float4(value), expected, "value: {value:?}");
        }
    }

    #[test]
    fn pgvector_dense_and_sparse_formatters_share_float4_formatting() {
        assert_eq!(
            format_pgvector_dense(&[1e-6, 1e20, -0.0]),
            "[1e-06,1e+20,-0]"
        );
        assert_eq!(
            format_pgvector_sparse(&[(1, 1e-6), (4, -1e20)], 4),
            "{1:1e-06,4:-1e+20}/4"
        );
    }

    #[test]
    fn pgvector_decoders_reject_malformed_and_non_finite_payloads() {
        let malformed = [0, 1, 0, 0];
        assert!(decode_pgvector_vector(&malformed).is_err());

        let mut non_finite = Vec::new();
        non_finite.extend_from_slice(&1u16.to_be_bytes());
        non_finite.extend_from_slice(&0u16.to_be_bytes());
        non_finite.extend_from_slice(&f32::NAN.to_be_bytes());
        assert!(decode_pgvector_vector(&non_finite).is_err());
    }

    #[test]
    fn pgvector_sparsevec_rejects_invalid_indices_and_zero_values() {
        assert!(decode_pgvector_sparsevec(&sparsevec_payload(4, &[4], &[1.5])).is_err());
        assert!(decode_pgvector_sparsevec(&sparsevec_payload(4, &[1, 1], &[1.5, -2.25])).is_err());
        assert!(decode_pgvector_sparsevec(&sparsevec_payload(4, &[2, 1], &[1.5, -2.25])).is_err());
        assert!(decode_pgvector_sparsevec(&sparsevec_payload(4, &[0], &[0.0])).is_err());
        assert!(decode_pgvector_sparsevec(&sparsevec_payload(4, &[3], &[-0.0])).is_err());
    }

    #[test]
    fn pgvector_array_values_preserve_element_nulls() {
        let sparsevec = decode_pgvector_sparsevec(&sparsevec_payload(4, &[0, 3], &[1.5, -2.25]))
            .expect("valid sparsevec");
        let value = pgvector_array_values_to_value(Some(vec![
            Some(sparsevec),
            None,
            Some(PgVectorText("[3,4]".to_string())),
        ]));

        assert_eq!(
            value,
            Value::Array(vec![
                Value::Text("{1:1.5,4:-2.25}/4".to_string()),
                Value::Null,
                Value::Text("[3,4]".to_string()),
            ])
        );
        assert_eq!(pgvector_array_values_to_value(None), Value::Null);
    }

    fn tsvector_lexeme(lexeme: &str, positions: &[u16]) -> Vec<u8> {
        let mut payload = lexeme.as_bytes().to_vec();
        payload.push(0);
        payload.extend_from_slice(&(positions.len() as u16).to_be_bytes());

        for position in positions {
            payload.extend_from_slice(&position.to_be_bytes());
        }

        payload
    }

    fn tsvector_payload(lexemes: &[Vec<u8>]) -> Vec<u8> {
        let mut payload = (lexemes.len() as i32).to_be_bytes().to_vec();

        for lexeme in lexemes {
            payload.extend_from_slice(lexeme);
        }

        payload
    }

    fn wep(position: u16, weight: u16) -> u16 {
        (weight << 14) | position
    }

    #[test]
    fn system_integers_decode_from_their_binary_payloads() {
        let decode =
            |ty: &Type, raw: &[u8]| PgSystemInteger::from_sql(ty, raw).map(system_integer_value);

        assert!(matches!(
            decode(&Type::XID, &[0, 0, 2, 234]),
            Ok(Value::Int(746))
        ));
        assert!(matches!(
            decode(&Type::OID, &[0, 0, 64, 0]),
            Ok(Value::Int(16384))
        ));
        assert!(matches!(
            decode(&Type::CID, &[255, 255, 255, 255]),
            Ok(Value::Int(4_294_967_295))
        ));
        assert!(matches!(
            decode(&Type::XID, &[0, 0, 0, 1, 0, 0, 2, 234]),
            Ok(Value::Int(4_294_968_042))
        ));
        assert!(matches!(
            decode(&Type::XID, &[255; 8]),
            Ok(Value::Text(text)) if text == "18446744073709551615"
        ));
        assert!(decode(&Type::XID, &[1, 2, 3]).is_err());

        for ty in [Type::OID, Type::XID, Type::CID] {
            assert!(PgSystemInteger::accepts(&ty), "{ty}");
        }
        assert!(!PgSystemInteger::accepts(&Type::INT4));
    }

    #[test]
    fn tid_decodes_to_its_text_form() {
        let PgTid(text) =
            PgTid::from_sql(&Type::TID, &[0, 0, 0, 3, 0, 17]).expect("valid tid payload");

        assert_eq!(text, "(3,17)");
        assert!(PgTid::from_sql(&Type::TID, &[0, 0, 0, 3]).is_err());
        assert!(PgTid::accepts(&Type::TID));
    }

    #[test]
    fn tsvector_binary_payload_renders_postgres_text_output() {
        let payload = tsvector_payload(&[
            tsvector_lexeme("fat", &[wep(2, 0), wep(4, 3)]),
            tsvector_lexeme("rat", &[]),
            tsvector_lexeme("it's", &[wep(1, 1)]),
        ]);

        let PgTextSearchText(text) = decode_tsvector(&payload).expect("valid tsvector payload");

        assert_eq!(text, "'fat':2,4A 'rat' 'it''s':1C");
    }

    #[test]
    fn empty_tsvector_renders_as_empty_text() {
        let PgTextSearchText(text) =
            decode_tsvector(&tsvector_payload(&[])).expect("empty payload");

        assert_eq!(text, "");
    }

    #[test]
    fn truncated_tsvector_payload_is_rejected() {
        let mut payload = tsvector_payload(&[tsvector_lexeme("fat", &[wep(2, 0)])]);
        payload.pop();

        assert!(decode_tsvector(&payload).is_err());
    }

    fn tsquery_operand(lexeme: &str, weight: u8, prefix: bool) -> Vec<u8> {
        let mut payload = vec![1, weight, u8::from(prefix)];
        payload.extend_from_slice(lexeme.as_bytes());
        payload.push(0);

        payload
    }

    fn tsquery_operator(operator: u8, distance: Option<u16>) -> Vec<u8> {
        let mut payload = vec![2, operator];

        if let Some(distance) = distance {
            payload.extend_from_slice(&distance.to_be_bytes());
        }

        payload
    }

    fn tsquery_payload(items: &[Vec<u8>]) -> Vec<u8> {
        let mut payload = (items.len() as i32).to_be_bytes().to_vec();

        for item in items {
            payload.extend_from_slice(item);
        }

        payload
    }

    #[test]
    fn tsquery_binary_payload_preserves_operand_order() {
        let payload = tsquery_payload(&[
            tsquery_operator(TSQUERY_OP_AND, None),
            tsquery_operand("rat", 0, false),
            tsquery_operand("fat", 0, false),
        ]);

        let PgTextSearchText(text) = decode_tsquery(&payload).expect("valid tsquery payload");

        assert_eq!(text, "'fat' & 'rat'");
    }

    #[test]
    fn tsquery_lower_priority_operand_is_parenthesized() {
        let payload = tsquery_payload(&[
            tsquery_operator(TSQUERY_OP_AND, None),
            tsquery_operator(TSQUERY_OP_OR, None),
            tsquery_operand("rat", 0, false),
            tsquery_operand("cat", 0, false),
            tsquery_operand("fat", 0, false),
        ]);

        let PgTextSearchText(text) = decode_tsquery(&payload).expect("valid tsquery payload");

        assert_eq!(text, "'fat' & ( 'cat' | 'rat' )");
    }

    #[test]
    fn tsquery_renders_negation_weights_prefix_and_phrase_distance() {
        let payload = tsquery_payload(&[
            tsquery_operator(TSQUERY_OP_PHRASE, Some(3)),
            tsquery_operator(TSQUERY_OP_NOT, None),
            tsquery_operand("rat", 0, false),
            tsquery_operand("fat", 0b1010, true),
        ]);

        let PgTextSearchText(text) = decode_tsquery(&payload).expect("valid tsquery payload");

        assert_eq!(text, "'fat':*AC <3> !'rat'");
    }

    #[test]
    fn tsquery_with_extra_nodes_is_rejected() {
        let payload = tsquery_payload(&[
            tsquery_operand("fat", 0, false),
            tsquery_operand("rat", 0, false),
        ]);

        assert!(decode_tsquery(&payload).is_err());
    }

    fn numeric_payload(weight: i16, sign: u16, display_scale: u16, groups: &[u16]) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(groups.len() as u16).to_be_bytes());
        payload.extend_from_slice(&weight.to_be_bytes());
        payload.extend_from_slice(&sign.to_be_bytes());
        payload.extend_from_slice(&display_scale.to_be_bytes());

        for group in groups {
            payload.extend_from_slice(&group.to_be_bytes());
        }

        payload
    }

    fn decoded_numeric(payload: &[u8]) -> String {
        let PgNumericText(text) = decode_numeric(payload).expect("valid numeric payload");

        text
    }

    #[test]
    fn numeric_with_scale_keeps_trailing_zeros() {
        let payload = numeric_payload(0, NUMERIC_SIGN_POSITIVE, 2, &[1123, 4000]);

        assert_eq!(decoded_numeric(&payload), "1123.40");
    }

    #[test]
    fn numeric_zero_renders_with_its_display_scale() {
        assert_eq!(
            decoded_numeric(&numeric_payload(0, NUMERIC_SIGN_POSITIVE, 0, &[])),
            "0"
        );
        assert_eq!(
            decoded_numeric(&numeric_payload(0, NUMERIC_SIGN_POSITIVE, 2, &[])),
            "0.00"
        );
    }

    #[test]
    fn numeric_fraction_below_one_keeps_leading_zero_groups() {
        assert_eq!(
            decoded_numeric(&numeric_payload(-1, NUMERIC_SIGN_POSITIVE, 4, &[1])),
            "0.0001"
        );
        assert_eq!(
            decoded_numeric(&numeric_payload(-2, NUMERIC_SIGN_POSITIVE, 8, &[1])),
            "0.00000001"
        );
    }

    #[test]
    fn negative_numeric_renders_its_sign() {
        let payload = numeric_payload(0, NUMERIC_SIGN_NEGATIVE, 1, &[12, 5000]);

        assert_eq!(decoded_numeric(&payload), "-12.5");
    }

    #[test]
    fn numeric_without_scale_renders_integer_digits() {
        assert_eq!(
            decoded_numeric(&numeric_payload(
                2,
                NUMERIC_SIGN_POSITIVE,
                0,
                &[1, 2345, 6789]
            )),
            "123456789"
        );
        assert_eq!(
            decoded_numeric(&numeric_payload(1, NUMERIC_SIGN_POSITIVE, 0, &[1])),
            "10000"
        );
    }

    #[test]
    fn numeric_with_large_weight_is_not_capped() {
        assert_eq!(
            decoded_numeric(&numeric_payload(100, NUMERIC_SIGN_POSITIVE, 0, &[1])),
            format!("1{}", "0".repeat(400))
        );

        let largest = decoded_numeric(&numeric_payload(
            i16::MAX,
            NUMERIC_SIGN_POSITIVE,
            0,
            &[9999],
        ));
        assert_eq!(largest.len(), 131_072);
        assert!(largest.starts_with("99990"));
    }

    #[test]
    fn numeric_accepts_postgres_maximum_display_scale() {
        let text = decoded_numeric(&numeric_payload(-1, NUMERIC_SIGN_POSITIVE, 16_383, &[5000]));

        assert_eq!(text.len(), "0.".len() + 16_383);
        assert!(text.starts_with("0.5000"));

        let payload = numeric_payload(-1, NUMERIC_SIGN_POSITIVE, 16_384, &[5000]);
        assert!(decode_numeric(&payload).is_err());
    }

    #[test]
    fn numeric_special_values_render_like_postgres() {
        assert_eq!(
            decoded_numeric(&numeric_payload(0, NUMERIC_SIGN_NAN, 0, &[])),
            "NaN"
        );
        assert_eq!(
            decoded_numeric(&numeric_payload(0, NUMERIC_SIGN_POSITIVE_INFINITY, 0, &[])),
            "Infinity"
        );
        assert_eq!(
            decoded_numeric(&numeric_payload(0, NUMERIC_SIGN_NEGATIVE_INFINITY, 0, &[])),
            "-Infinity"
        );
    }

    #[test]
    fn malformed_numeric_payloads_are_rejected() {
        let valid = numeric_payload(0, NUMERIC_SIGN_POSITIVE, 2, &[1123, 4000]);

        let mut truncated_digits = valid.clone();
        truncated_digits.pop();

        let mut trailing_bytes = valid.clone();
        trailing_bytes.push(0);

        let mut negative_digit_count = valid.clone();
        negative_digit_count[..2].copy_from_slice(&(-1i16).to_be_bytes());

        let malformed_payloads = [
            valid[..7].to_vec(),
            truncated_digits,
            trailing_bytes,
            negative_digit_count,
            numeric_payload(0, NUMERIC_SIGN_POSITIVE, 0, &[10_000]),
            numeric_payload(0, 0x8000, 0, &[1]),
        ];

        for payload in malformed_payloads {
            assert!(decode_numeric(&payload).is_err(), "{payload:?}");
        }
    }

    #[test]
    fn numeric_decoder_accepts_only_numeric_columns() {
        assert!(<PgNumericText as FromSql>::accepts(&Type::NUMERIC));
        assert!(!<PgNumericText as FromSql>::accepts(&Type::FLOAT8));
    }

    fn decimal_text(PgNumericText(text): PgNumericText) -> Value {
        Value::Decimal(text)
    }

    #[test]
    fn numeric_cells_keep_null_distinct_from_decode_failures() {
        let payload = numeric_payload(0, NUMERIC_SIGN_POSITIVE, 2, &[1123, 4000]);

        let decoded = Option::<PgNumericText>::from_sql_nullable(&Type::NUMERIC, Some(&payload));
        assert_eq!(
            decoded_to_value("numeric", decoded, decimal_text),
            Value::Decimal("1123.40".to_string())
        );

        let null = Option::<PgNumericText>::from_sql_nullable(&Type::NUMERIC, None);
        assert_eq!(decoded_to_value("numeric", null, decimal_text), Value::Null);

        let malformed = Option::<PgNumericText>::from_sql_nullable(&Type::NUMERIC, Some(&[0, 1]));
        let value = decoded_to_value("numeric", malformed, decimal_text);

        assert_eq!(value, Value::Unsupported("numeric".to_string()));
        assert_eq!(
            unsupported_type_names(&[vec![value]]),
            ["numeric".to_string()].into()
        );
    }

    #[test]
    fn decoded_to_value_maps_success_null_and_decode_failure() {
        let success: Result<Option<i32>, &str> = Ok(Some(7));
        assert_eq!(
            decoded_to_value("int4", success, |value| Value::Int(i64::from(value))),
            Value::Int(7)
        );

        let null: Result<Option<i32>, &str> = Ok(None);
        assert_eq!(
            decoded_to_value("int4", null, |value| Value::Int(i64::from(value))),
            Value::Null
        );

        let failure: Result<Option<i32>, &str> = Err("wrong type");
        assert_eq!(
            decoded_to_value("int4", failure, |value| Value::Int(i64::from(value))),
            Value::Unsupported("int4".to_string())
        );
    }

    #[test]
    fn scalar_decode_failures_are_unsupported_instead_of_null() {
        let bool_value = Option::<bool>::from_sql_nullable(&Type::BOOL, Some(&[1]));
        assert_eq!(
            decoded_to_value("bool", bool_value, Value::Bool),
            Value::Bool(true)
        );

        let short_int = Option::<i32>::from_sql_nullable(&Type::INT4, Some(&[0, 1]));
        assert_eq!(
            decoded_to_value("int4", short_int, |value| Value::Int(i64::from(value))),
            Value::Unsupported("int4".to_string())
        );

        let out_of_range_timestamp = (i64::MAX - 1).to_be_bytes();
        let timestamp =
            Option::<postgres::types::Timestamp<chrono::NaiveDateTime>>::from_sql_nullable(
                &Type::TIMESTAMP,
                Some(&out_of_range_timestamp),
            );
        assert_eq!(
            decoded_to_value("timestamp", timestamp, |timestamp| {
                pg_timestamp_to_value(timestamp, naive_timestamp_to_value)
            }),
            Value::Unsupported("timestamp".to_string())
        );

        let out_of_range_date = (i32::MAX - 1).to_be_bytes();
        let date = Option::<postgres::types::Date<chrono::NaiveDate>>::from_sql_nullable(
            &Type::DATE,
            Some(&out_of_range_date),
        );
        assert_eq!(
            decoded_to_value("date", date, pg_date_to_value),
            Value::Unsupported("date".to_string())
        );

        let short_uuid = Option::<uuid::Uuid>::from_sql_nullable(&Type::UUID, Some(&[0; 4]));
        assert_eq!(
            decoded_to_value("uuid", short_uuid, |uuid| Value::Text(uuid.to_string())),
            Value::Unsupported("uuid".to_string())
        );

        let null_uuid = Option::<uuid::Uuid>::from_sql_nullable(&Type::UUID, None);
        assert_eq!(
            decoded_to_value("uuid", null_uuid, |uuid| Value::Text(uuid.to_string())),
            Value::Null
        );
    }

    #[test]
    fn infinite_dates_and_timestamps_read_as_server_text() {
        type PgTimestamp = postgres::types::Timestamp<chrono::NaiveDateTime>;
        type PgTimestampTz = postgres::types::Timestamp<chrono::DateTime<chrono::Utc>>;
        type PgDate = postgres::types::Date<chrono::NaiveDate>;

        let decode_timestamp = |micros: i64| {
            let bytes = micros.to_be_bytes();
            let decoded = Option::<PgTimestamp>::from_sql_nullable(&Type::TIMESTAMP, Some(&bytes));
            decoded_to_value("timestamp", decoded, |timestamp| {
                pg_timestamp_to_value(timestamp, naive_timestamp_to_value)
            })
        };

        assert_eq!(
            decode_timestamp(i64::MAX),
            Value::Text("infinity".to_string())
        );
        assert_eq!(
            decode_timestamp(i64::MIN),
            Value::Text("-infinity".to_string())
        );
        assert_eq!(
            decode_timestamp(1_000_000),
            Value::DateTime(
                chrono::DateTime::from_timestamp(946_684_801, 0).expect("valid timestamp")
            )
        );

        let infinite_tz = i64::MIN.to_be_bytes();
        let timestamptz =
            Option::<PgTimestampTz>::from_sql_nullable(&Type::TIMESTAMPTZ, Some(&infinite_tz));
        assert_eq!(
            decoded_to_value("timestamptz", timestamptz, |timestamp| {
                pg_timestamp_to_value(timestamp, Value::DateTime)
            }),
            Value::Text("-infinity".to_string())
        );

        let decode_date = |days: i32| {
            let bytes = days.to_be_bytes();
            let decoded = Option::<PgDate>::from_sql_nullable(&Type::DATE, Some(&bytes));
            decoded_to_value("date", decoded, pg_date_to_value)
        };

        assert_eq!(decode_date(i32::MAX), Value::Text("infinity".to_string()));
        assert_eq!(decode_date(i32::MIN), Value::Text("-infinity".to_string()));
        assert_eq!(
            decode_date(1),
            Value::Date(chrono::NaiveDate::from_ymd_opt(2000, 1, 2).expect("valid date"))
        );
    }

    #[test]
    fn types_without_a_decoder_keep_null_distinct_from_values() {
        assert!(<PgAnyValue as FromSql>::accepts(&Type::MONEY));
        assert!(<PgAnyValue as FromSql>::accepts(&Type::MONEY_ARRAY));

        let null = Option::<PgAnyValue>::from_sql_nullable(&Type::MONEY, None);
        assert_eq!(undecodable_to_value("money", null), Value::Null);

        let amount = 1250_i64.to_be_bytes();
        let value = Option::<PgAnyValue>::from_sql_nullable(&Type::MONEY, Some(&amount));
        assert_eq!(
            undecodable_to_value("money", value),
            Value::Unsupported("money".to_string())
        );
    }

    #[test]
    fn numeric_array_keeps_exact_decimals_and_null_elements() {
        assert!(<Vec<Option<PgNumericText>> as FromSql>::accepts(
            &Type::NUMERIC_ARRAY
        ));
        assert!(!<Vec<Option<PgNumericText>> as FromSql>::accepts(
            &Type::FLOAT8_ARRAY
        ));

        let payload = numeric_payload(0, NUMERIC_SIGN_NEGATIVE, 1, &[12, 5000]);
        let element = decode_numeric(&payload).expect("valid numeric payload");

        assert_eq!(
            numeric_array_to_value(vec![Some(element), None]),
            Value::Array(vec![Value::Decimal("-12.5".to_string()), Value::Null])
        );
    }

    #[test]
    fn malformed_tsvector_column_is_unsupported_and_warning_eligible() {
        let value = Value::Unsupported("tsvector".to_string());

        assert_eq!(
            unsupported_type_names(&[vec![value]]),
            ["tsvector".to_string()].into()
        );
    }

    #[test]
    fn text_search_array_values_map_nulls_to_null_cells() {
        assert_eq!(
            text_search_array_values_to_value(Some(vec![
                Some(PgTextSearchText("'fat':1".to_string())),
                None,
            ])),
            Value::Array(vec![Value::Text("'fat':1".to_string()), Value::Null])
        );
        assert_eq!(text_search_array_values_to_value(None), Value::Null);
    }

    #[test]
    fn malformed_pgvector_array_element_is_unsupported_and_warning_eligible() {
        let vector_type = Type::new("vector".to_string(), 0, Kind::Simple, "public".to_string());
        let vector_array_type = Type::new(
            "_vector".to_string(),
            0,
            Kind::Array(vector_type),
            "public".to_string(),
        );
        let malformed_element = [0, 1, 0, 0];
        let mut array = Vec::new();
        array.extend_from_slice(&1i32.to_be_bytes());
        array.extend_from_slice(&0i32.to_be_bytes());
        array.extend_from_slice(&0i32.to_be_bytes());
        array.extend_from_slice(&1i32.to_be_bytes());
        array.extend_from_slice(&1i32.to_be_bytes());
        array.extend_from_slice(&(malformed_element.len() as i32).to_be_bytes());
        array.extend_from_slice(&malformed_element);

        let decoded = Vec::<Option<PgVectorText>>::from_sql(&vector_array_type, &array).map(Some);

        let value = pgvector_array_decode_to_value("_vector", decoded);

        assert_eq!(value, Value::Unsupported("_vector".to_string()));
        assert_eq!(
            unsupported_type_names(&[vec![value]]),
            ["_vector".to_string()].into()
        );
    }

    #[test]
    fn unsupported_type_aggregation_is_deduplicated() {
        let rows = vec![
            vec![
                Value::Unsupported("vector".to_string()),
                Value::Unsupported("bit".to_string()),
            ],
            vec![
                Value::Unsupported("vector".to_string()),
                Value::Unsupported("varbit".to_string()),
            ],
        ];

        assert_eq!(
            unsupported_type_names(&rows)
                .into_iter()
                .collect::<Vec<_>>(),
            vec!["bit", "varbit", "vector"]
        );
    }

    #[test]
    fn build_uri_encodes_user_and_password() {
        let driver = PostgresDriver::new();
        let mut values = FormValues::new();
        values.insert("host".to_string(), "localhost".to_string());
        values.insert("port".to_string(), "5432".to_string());
        values.insert("user".to_string(), "test user".to_string());
        values.insert("database".to_string(), "dbflux".to_string());

        let uri = driver
            .build_uri(&values, "p@ss:word")
            .expect("postgres driver should support URI building");

        assert_eq!(
            uri,
            "postgresql://test%20user:p%40ss%3Aword@localhost:5432/dbflux"
        );
    }

    #[test]
    fn build_uri_preserves_rds_iam_without_copying_a_password() {
        let driver = PostgresDriver::new();
        let values = FormValues::from([
            ("host".into(), "db.example".into()),
            ("port".into(), "5433".into()),
            ("database".into(), "app db".into()),
            ("user".into(), "db reader".into()),
            ("rds_iam".into(), "true".into()),
        ]);
        let uri = driver.build_uri(&values, "previous password").unwrap();
        assert_eq!(
            uri,
            "postgresql://db%20reader@db.example:5433/app%20db?dbfluxAuth=rds-iam"
        );
        let fields = driver.parse_uri(&uri).unwrap();
        assert_eq!(fields.get("rds_iam").map(String::as_str), Some("true"));
        assert!(super::RdsIamEndpoint::parse_uri(&uri).is_ok());
    }

    #[test]
    fn parse_uri_handles_ipv6_hosts_encoded_databases_and_passwords() {
        let driver = PostgresDriver::new();

        let parsed = driver
            .parse_uri("postgresql://alice:p%40ss@[::1]:5432/my%20db")
            .expect("IPv6 URI should parse");
        assert_eq!(parsed.get("host").map(String::as_str), Some("::1"));
        assert_eq!(parsed.get("port").map(String::as_str), Some("5432"));
        assert_eq!(parsed.get("database").map(String::as_str), Some("my db"));
        assert_eq!(parsed.get("user").map(String::as_str), Some("alice"));
        assert_eq!(parsed.get("password").map(String::as_str), Some("p@ss"));

        let without_port = driver
            .parse_uri("postgresql://[2001:db8::7]/app")
            .expect("IPv6 URI without port should parse");
        assert_eq!(
            without_port.get("host").map(String::as_str),
            Some("2001:db8::7")
        );
        assert_eq!(without_port.get("port").map(String::as_str), Some("5432"));

        let mut values = parsed.clone();
        values.remove("password");
        let built = driver.build_uri(&values, "p@ss").expect("URI should build");
        assert_eq!(built, "postgresql://alice:p%40ss@[::1]:5432/my%20db");
    }

    #[test]
    fn parse_uri_accepts_postgres_and_postgresql_schemes() {
        let driver = PostgresDriver::new();

        let short = driver
            .parse_uri("postgres://user:pass@db.local:5433/app?sslmode=require")
            .expect("short postgres URI should parse");

        assert_eq!(short.get("user").map(String::as_str), Some("user"));
        assert_eq!(short.get("host").map(String::as_str), Some("db.local"));
        assert_eq!(short.get("port").map(String::as_str), Some("5433"));
        assert_eq!(short.get("database").map(String::as_str), Some("app"));

        let long = driver
            .parse_uri("postgresql://alice@localhost/mydb")
            .expect("long postgresql URI should parse");

        assert_eq!(long.get("user").map(String::as_str), Some("alice"));
        assert_eq!(long.get("host").map(String::as_str), Some("localhost"));
        assert_eq!(long.get("port").map(String::as_str), Some("5432"));
        assert_eq!(long.get("database").map(String::as_str), Some("mydb"));
    }

    #[test]
    fn postgres_dialect_formats_special_float_values() {
        let dialect = PostgresDialect;

        assert_eq!(
            dialect.value_to_literal(&Value::Float(f64::NAN)),
            "'NaN'::float8"
        );
        assert_eq!(
            dialect.value_to_literal(&Value::Float(f64::INFINITY)),
            "'Infinity'::float8"
        );
        assert_eq!(
            dialect.value_to_literal(&Value::Float(f64::NEG_INFINITY)),
            "'-Infinity'::float8"
        );
    }

    #[test]
    fn build_config_requires_uri_when_uri_mode_is_enabled() {
        let driver = PostgresDriver::new();
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());

        let result = driver.build_config(&values);
        assert!(matches!(result, Err(DbError::InvalidProfile(_))));
    }

    #[test]
    fn build_config_validates_manual_fields() {
        let driver = PostgresDriver::new();
        let mut values = FormValues::new();
        values.insert("host".to_string(), "localhost".to_string());
        values.insert("port".to_string(), "invalid".to_string());
        values.insert("user".to_string(), "postgres".to_string());
        values.insert("database".to_string(), "app".to_string());

        let result = driver.build_config(&values);
        assert!(matches!(result, Err(DbError::InvalidProfile(_))));
    }

    #[test]
    fn extract_values_includes_uri_mode_flags() {
        let driver = PostgresDriver::new();
        let config = DbConfig::Postgres {
            use_uri: true,
            uri: Some("postgresql://u:p@localhost:5432/app".to_string()),
            host: String::new(),
            port: 5432,
            user: String::new(),
            database: String::new(),
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        };

        let values = driver.extract_values(&config);
        assert_eq!(values.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(
            values.get("uri").map(String::as_str),
            Some("postgresql://u:p@localhost:5432/app")
        );
    }

    #[test]
    fn parse_uri_rejects_non_postgres_schemes() {
        let driver = PostgresDriver::new();
        assert!(
            driver
                .parse_uri("mysql://root@localhost:3306/app")
                .is_none()
        );
    }

    #[test]
    fn inject_password_into_uri_adds_password_for_user_without_one() {
        let uri =
            inject_password_into_pg_uri("postgresql://user@localhost:5432/app", Some("new pass"));
        assert_eq!(uri, "postgresql://user:new%20pass@localhost:5432/app");
    }

    #[test]
    fn with_client_identity_appends_to_keyword_string_when_absent() {
        let identity = dbflux_core::client_identity();
        let conn_str = "host=localhost port=5432 user=app password=secret dbname=app";

        let result = with_client_identity(conn_str);

        assert_eq!(
            result,
            format!("{} application_name={}", conn_str, identity)
        );
    }

    #[test]
    fn with_client_identity_keeps_user_supplied_value_in_keyword_string() {
        let conn_str =
            "host=localhost port=5432 user=app password=secret dbname=app application_name=myapp";

        let result = with_client_identity(conn_str);

        assert_eq!(result, conn_str);
    }

    #[test]
    fn keyword_conn_string_omits_password_key_when_password_is_none() {
        let conn_string =
            build_keyword_conn_string("127.0.0.1", 5432, "testuser", None, "testdb", None);

        assert_eq!(
            conn_string,
            "host=127.0.0.1 port=5432 user=testuser dbname=testdb connect_timeout=30"
        );
    }

    #[test]
    fn keyword_conn_string_omits_password_key_when_password_is_empty() {
        let conn_string =
            build_keyword_conn_string("127.0.0.1", 5432, "testuser", Some(""), "testdb", None);

        assert!(!conn_string.contains("password="));
        assert!(conn_string.contains("dbname=testdb"));
    }

    #[test]
    fn keyword_conn_string_includes_password_key_when_password_is_set() {
        let conn_string = build_keyword_conn_string(
            "127.0.0.1",
            5432,
            "testuser",
            Some("secret"),
            "testdb",
            None,
        );

        assert_eq!(
            conn_string,
            "host=127.0.0.1 port=5432 user=testuser password=secret dbname=testdb connect_timeout=30"
        );
    }

    #[test]
    fn keyword_conn_string_quotes_and_escapes_password_with_special_characters() {
        let conn_string = build_keyword_conn_string(
            "127.0.0.1",
            5432,
            "testuser",
            Some("pa ss'wo\\rd"),
            "testdb",
            None,
        );

        assert!(conn_string.contains("password='pa ss\\'wo\\\\rd'"));
    }

    #[test]
    fn keyword_conn_string_without_password_parses_with_expected_dbname() {
        // Regression: an empty `password=` used to be emitted between `user=`
        // and `dbname=`, and libpq's parser consumed `dbname=testdb` as the
        // password value, leaving the database at its default (the user name).
        let conn_string =
            build_keyword_conn_string("127.0.0.1", 5432, "testuser", None, "testdb", None);
        let config = postgres::Config::from_str(&conn_string)
            .expect("keyword string without password should parse");

        assert_eq!(config.get_user(), Some("testuser"));
        assert_eq!(config.get_password(), None);
        assert_eq!(config.get_dbname(), Some("testdb"));
    }

    #[test]
    fn keyword_conn_string_carries_quoted_password_opaquely() {
        let conn_string = build_keyword_conn_string(
            "127.0.0.1",
            5432,
            "testuser",
            Some("pa ss'wo\\rd"),
            "testdb",
            None,
        );
        let config = postgres::Config::from_str(&conn_string)
            .expect("keyword string with quoted password should parse");

        assert_eq!(config.get_password(), Some("pa ss'wo\\rd".as_bytes()));
        assert_eq!(config.get_dbname(), Some("testdb"));
    }

    #[test]
    fn keyword_conn_string_quotes_empty_values_so_pairs_survive_parsing() {
        let conn_string = build_keyword_conn_string("", 5432, "", Some("secret"), "testdb", None);
        let config = postgres::Config::from_str(&conn_string)
            .expect("keyword string with empty host and user should parse");

        assert!(conn_string.contains("host=''"));
        assert!(conn_string.contains("user=''"));
        assert_eq!(config.get_user(), Some(""));
        assert_eq!(config.get_dbname(), Some("testdb"));
    }

    #[test]
    fn connection_error_message_includes_flattened_server_text() {
        let message = PostgresErrorFormatter::format_connection_message(
            "FATAL: database \"testuser\" does not exist (SQLSTATE 3D000)",
            "127.0.0.1",
            5432,
        );

        assert!(message.starts_with("Database or user does not exist:"));
        assert!(message.contains("FATAL: database \"testuser\" does not exist"));
        assert!(message.contains("3D000"));
    }

    #[test]
    fn flatten_error_keeps_display_for_non_db_errors() {
        let error = postgres::Error::__private_api_timeout();

        let flattened = PostgresErrorFormatter::flatten_error(&error);

        assert_eq!(flattened, "timeout waiting for server");
    }

    #[test]
    fn connection_error_carries_io_cause_for_a_closed_port() {
        // Bind and drop a listener to get a guaranteed-closed local port: the
        // io cause ("Connection refused") must reach the user-facing message
        // instead of the opaque kind text.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
        let closed_port = listener.local_addr().expect("bound address").port();
        drop(listener);

        let driver = PostgresDriver::new();
        let profile = ConnectionProfile::new(
            "closed-port",
            DbConfig::Postgres {
                use_uri: false,
                uri: None,
                host: "127.0.0.1".to_string(),
                port: closed_port,
                user: "testuser".to_string(),
                database: "testdb".to_string(),
                ssl_mode: Some("disable".to_string()),
                ssl_root_cert_path: None,
                ssl_client_cert_path: None,
                ssl_client_key_path: None,
                ssh_tunnel: None,
                ssh_tunnel_profile_id: None,
            },
        );

        let Err(DbError::ConnectionFailed(formatted)) = driver.connect(&profile) else {
            panic!("expected ConnectionFailed for a closed port");
        };

        let message = formatted.to_display_string();
        assert!(
            message.contains("Connection refused"),
            "message should carry the io cause: {message}"
        );
    }

    #[test]
    fn with_client_identity_appends_query_param_to_uri_without_existing_query() {
        let identity = dbflux_core::client_identity();
        let conn_str = "postgresql://user:pass@localhost:5432/app";

        let result = with_client_identity(conn_str);

        assert_eq!(
            result,
            format!("{}?application_name={}", conn_str, identity)
        );
    }

    #[test]
    fn with_client_identity_appends_query_param_to_uri_with_existing_query() {
        let identity = dbflux_core::client_identity();
        let conn_str = "postgresql://user:pass@localhost:5432/app?sslmode=require";

        let result = with_client_identity(conn_str);

        assert_eq!(
            result,
            format!("{}&application_name={}", conn_str, identity)
        );
    }

    #[test]
    fn with_client_identity_keeps_user_supplied_value_in_uri_query() {
        let conn_str = "postgresql://user:pass@localhost:5432/app?application_name=myapp";

        let result = with_client_identity(conn_str);

        assert_eq!(result, conn_str);
    }

    #[test]
    fn with_client_identity_keeps_user_supplied_value_as_first_query_param() {
        let conn_str =
            "postgres://user:pass@localhost:5432/app?application_name=myapp&sslmode=require";

        let result = with_client_identity(conn_str);

        assert_eq!(result, conn_str);
    }

    #[test]
    fn with_database_selects_the_database_of_a_connection_string() {
        for (written, expected) in [
            (
                "postgresql://u:p%40@h:5432/app",
                "postgresql://u:p%40@h:5432/other%20db",
            ),
            ("postgres://h", "postgres://h/other%20db"),
            (
                "postgresql://h?sslmode=require",
                "postgresql://h/other%20db?sslmode=require",
            ),
            (
                "postgresql://u@h/app?sslmode=verify-full&dbname=app&%64bname=x&sslrootcert=/ca",
                "postgresql://u@h/other%20db?sslmode=verify-full&sslrootcert=/ca",
            ),
            (
                "postgresql://u@h/app?dbname=app",
                "postgresql://u@h/other%20db",
            ),
            (
                "host=h user=u dbname=app sslmode=require",
                "host=h user=u dbname=app sslmode=require dbname='other db'",
            ),
        ] {
            let values = [("use_uri", "true"), ("uri", written)]
                .map(|(key, value)| (key.to_string(), value.to_string()));
            let driver = PostgresDriver::new();
            let config = driver
                .build_config(&values.into_iter().collect())
                .expect("the form builds");

            let Some(DbConfig::Postgres {
                uri: Some(uri),
                database,
                ..
            }) = driver.with_database(&config, "other db")
            else {
                panic!("a PostgreSQL config keeps its URI");
            };

            assert_eq!(uri, expected);
            assert_eq!(database, "other db");
            let parsed: postgres::Config = super::take_uri_tls_files(&with_protocol_sslmode(&uri))
                .0
                .parse()
                .expect("the connection stack reads it");
            assert_eq!(parsed.get_dbname(), Some("other db"), "{written}");
        }
    }

    #[test]
    fn uri_sslmode_value_returns_the_single_declared_mode() {
        assert_eq!(
            uri_sslmode_value("postgresql://localhost:5432/app").expect("no query declares none"),
            None
        );
        for (uri, expected) in [
            ("postgresql://h/db?sslmode=disable", "disable"),
            ("postgresql://h/db?sslmode=require", "require"),
            ("postgresql://h/db?sslmode=verify-full", "verify-full"),
            ("postgresql://h/db?sslmode=verify-ca", "verify-ca"),
        ] {
            assert_eq!(
                uri_sslmode_value(uri).expect("a single sslmode parses"),
                Some(expected.to_string()),
                "{uri}"
            );
        }
    }

    #[test]
    fn uri_sslmode_value_refuses_a_duplicated_parameter() {
        let error = uri_sslmode_value("postgresql://h/db?sslmode=require&sslmode=verify-full")
            .expect_err("a duplicated sslmode must refuse the connection");
        assert!(
            error.to_string().contains("more than once"),
            "the refusal must name the duplicated parameter: {error}"
        );
    }

    #[test]
    fn uri_sslmode_value_decodes_the_parameter_name_before_comparing() {
        // The postgres stack percent-decodes URI parameter names, so an
        // encoded spelling of sslmode is the same parameter and a duplicate
        // declaration — refusing it is what keeps a weaker mode from riding
        // along a stronger one.
        let error = uri_sslmode_value("postgresql://h/db?sslmode=verify-full&%73slmode=disable")
            .expect_err("an encoded second sslmode is still a duplicate");
        assert!(
            error.to_string().contains("more than once"),
            "the refusal must name the duplicated parameter: {error}"
        );

        let error = uri_sslmode_value("postgresql://h/db?%73slmode=disable&%73slmode=require")
            .expect_err("two encoded spellings decode to the same duplicate");
        assert!(
            error.to_string().contains("more than once"),
            "the refusal must name the duplicated parameter: {error}"
        );

        // A single encoded sslmode is the declared mode, the way the
        // connection stack will read it.
        assert_eq!(
            uri_sslmode_value("postgresql://h/db?%73slmode=verify-full")
                .expect("a single encoded sslmode parses"),
            Some("verify-full".to_string())
        );
    }

    #[test]
    fn uri_sslmode_value_matches_names_the_way_libpq_does() {
        // libpq parameter names are case-sensitive: SSLMode is not sslmode,
        // so it is not a duplicate and the declared mode is unchanged. The
        // connection stack refuses the unknown parameter on its own.
        assert_eq!(
            uri_sslmode_value("postgresql://h/db?sslmode=verify-full&SSLMode=disable")
                .expect("a case-mixed name is not a second sslmode"),
            Some("verify-full".to_string())
        );

        // A percent-encoded name of some other parameter is not sslmode
        // either, and must not trip the duplicate check.
        assert_eq!(
            uri_sslmode_value("postgresql://h/db?sslmode=verify-full&%61pplication_name=dbflux")
                .expect("a harmless encoded parameter parses"),
            Some("verify-full".to_string())
        );
    }

    #[test]
    fn parse_pg_sslmode_maps_every_form_value() {
        assert_eq!(parse_pg_sslmode("disable"), PgSslMode::Disable);
        assert_eq!(parse_pg_sslmode("allow"), PgSslMode::Prefer);
        assert_eq!(parse_pg_sslmode("prefer"), PgSslMode::Prefer);
        assert_eq!(parse_pg_sslmode("require"), PgSslMode::Require);
        assert_eq!(parse_pg_sslmode("verify-ca"), PgSslMode::VerifyCa);
        assert_eq!(parse_pg_sslmode("verify-full"), PgSslMode::VerifyFull);
        assert_eq!(parse_pg_sslmode("VERIFY-CA"), PgSslMode::VerifyCa);
        assert_eq!(parse_pg_sslmode("bogus"), PgSslMode::Prefer);
    }

    #[test]
    fn tls_modes_require_tls_at_the_protocol_level() {
        assert_eq!(PgSslMode::Disable.protocol_sslmode(), "disable");
        assert_eq!(PgSslMode::Prefer.protocol_sslmode(), "prefer");
        for mode in [
            PgSslMode::Require,
            PgSslMode::VerifyCa,
            PgSslMode::VerifyFull,
        ] {
            assert_eq!(mode.protocol_sslmode(), "require");
        }
    }

    #[test]
    fn form_conn_string_never_downgrades_a_required_mode_to_prefer() {
        for (form_value, expected) in [
            ("require", SslMode::Require),
            ("verify-ca", SslMode::Require),
            ("verify-full", SslMode::Require),
            ("prefer", SslMode::Prefer),
        ] {
            let conn_string = with_keyword_sslmode(
                &build_keyword_conn_string("db.example.com", 5432, "app", None, "app", None),
                parse_pg_sslmode(form_value),
            );
            let config: postgres::Config = conn_string.parse().expect("conn string should parse");

            assert_eq!(config.get_ssl_mode(), expected, "form value {form_value}");
        }
    }

    #[test]
    fn uri_sslmode_is_rewritten_to_a_value_the_driver_parses() {
        for (uri, expected) in [
            (
                "postgresql://app@db.example.com/app?sslmode=verify-ca",
                SslMode::Require,
            ),
            (
                "postgresql://app@db.example.com/app?connect_timeout=5&sslmode=VERIFY-FULL",
                SslMode::Require,
            ),
            (
                "postgresql://app@db.example.com/app?sslmode=allow",
                SslMode::Prefer,
            ),
            ("postgresql://app@db.example.com/app", SslMode::Prefer),
        ] {
            let rewritten = with_protocol_sslmode(uri);
            let config: postgres::Config = rewritten.parse().expect("URI should parse");

            assert_eq!(config.get_ssl_mode(), expected, "uri {uri}");
        }

        assert_eq!(
            with_protocol_sslmode(
                "postgresql://app@db.example.com/app?connect_timeout=5&sslmode=verify-ca"
            ),
            "postgresql://app@db.example.com/app?connect_timeout=5&sslmode=require"
        );
    }

    #[test]
    fn uri_with_unknown_sslmode_is_left_for_the_driver_to_reject() {
        let uri = "postgresql://app@db.example.com/app?sslmode=verify-ful";

        assert_eq!(with_protocol_sslmode(uri), uri);
    }

    #[test]
    fn verify_ca_checks_the_chain_but_not_the_hostname() {
        assert_eq!(
            PgSslMode::VerifyCa.tls_verification(),
            TlsVerification {
                chain: true,
                hostname: false
            }
        );
        assert_eq!(
            PgSslMode::VerifyFull.tls_verification(),
            TlsVerification {
                chain: true,
                hostname: true
            }
        );
        for mode in [PgSslMode::Prefer, PgSslMode::Require] {
            assert_eq!(
                mode.tls_verification(),
                TlsVerification {
                    chain: false,
                    hostname: false
                }
            );
        }
    }

    #[test]
    fn the_password_field_has_no_help_that_ignores_its_source() {
        let password = POSTGRES_FORM
            .tabs
            .iter()
            .flat_map(|tab| &tab.sections)
            .flat_map(|section| &section.fields)
            .find(|field| field.id == "password")
            .expect("password field");

        assert_eq!(password.help, None);
    }

    #[test]
    fn metadata_and_form_definition_match_postgres_contract() {
        let driver = PostgresDriver::new();
        let metadata = driver.metadata();

        assert_eq!(metadata.category, DatabaseCategory::Relational);
        assert_eq!(metadata.transfer_family, TransferFamily::Sql);
        assert_eq!(metadata.query_language, QueryLanguage::Sql);
        assert_eq!(metadata.default_port, Some(5432));
        assert_eq!(metadata.uri_scheme, "postgresql");
        assert!(!driver.form_definition().tabs.is_empty());
    }

    #[test]
    fn semantic_planner_builds_browse_query_from_legacy_request_fields() {
        let plan = plan_postgres_semantic_request(&SemanticRequest::TableBrowse(
            TableBrowseRequest::new(TableRef::with_schema("public", "users"))
                .with_filter("status = 'active'"),
        ))
        .expect("postgres planner should handle table browse");

        assert_eq!(plan.kind, dbflux_core::SemanticPlanKind::Query);
        assert_eq!(plan.queries[0].language, QueryLanguage::Sql);
        assert_eq!(
            plan.queries[0].text,
            "SELECT * FROM \"public\".\"users\" WHERE status = 'active' LIMIT 100 OFFSET 0"
        );
    }

    #[test]
    fn semantic_planner_wraps_sql_mutation_preview() {
        let plan = plan_postgres_semantic_request(&SemanticRequest::Mutation(
            MutationRequest::sql_insert(RowInsert::new(
                "users".to_string(),
                Some("public".to_string()),
                vec!["id".to_string()],
                vec![Value::Int(1)],
            )),
        ))
        .expect("postgres planner should preview sql mutations");

        assert_eq!(plan.kind, dbflux_core::SemanticPlanKind::MutationPreview);
        assert!(plan.queries[0].text.contains("INSERT INTO"));
    }

    #[test]
    fn semantic_planner_builds_aggregate_query() {
        let request = dbflux_core::AggregateRequest::new(TableRef::with_schema("public", "orders"))
            .with_group_by(vec![dbflux_core::ColumnRef::new("customer_id")])
            .with_aggregations(vec![dbflux_core::AggregateSpec::new(
                dbflux_core::AggregateFunction::Sum,
                Some(dbflux_core::ColumnRef::new("amount")),
                "total_amount",
            )])
            .with_having(dbflux_core::SemanticFilter::compare(
                "total_amount",
                WhereOperator::Gt,
                Value::Int(100),
            ))
            .with_limit(Some(10));

        let plan = plan_postgres_semantic_request(&SemanticRequest::Aggregate(request))
            .expect("postgres planner should handle aggregate requests");

        assert_eq!(plan.kind, dbflux_core::SemanticPlanKind::Query);
        assert_eq!(plan.queries[0].language, QueryLanguage::Sql);
        assert_eq!(
            plan.queries[0].text,
            "SELECT \"customer_id\", SUM(\"amount\") AS \"total_amount\" FROM \"public\".\"orders\" GROUP BY \"customer_id\" HAVING \"total_amount\" > 100 LIMIT 10"
        );
    }

    #[test]
    fn postgres_codegen_escapes_enum_values_when_creating_types() {
        let generator = PostgresCodeGenerator;
        let request = CreateTypeRequest {
            type_name: "mood",
            schema_name: Some("public"),
            definition: TypeDefinition::Enum {
                values: vec!["happy".to_string(), "Bob's".to_string()],
            },
        };

        let sql = generator
            .generate_create_type(&request)
            .expect("postgres should generate create type sql");

        assert_eq!(
            sql,
            "CREATE TYPE \"public\".\"mood\" AS ENUM ('happy', 'Bob''s');"
        );
    }

    #[test]
    fn postgres_codegen_uses_composite_attributes_when_creating_types() {
        let generator = PostgresCodeGenerator;
        let request = CreateTypeRequest {
            type_name: "inventory_item",
            schema_name: Some("public"),
            definition: TypeDefinition::Composite {
                attributes: vec![
                    TypeAttributeDefinition {
                        name: "name".to_string(),
                        type_name: "text".to_string(),
                    },
                    TypeAttributeDefinition {
                        name: "supplier_id".to_string(),
                        type_name: "integer".to_string(),
                    },
                ],
            },
        };

        let sql = generator
            .generate_create_type(&request)
            .expect("postgres should generate composite type sql");

        assert_eq!(
            sql,
            "CREATE TYPE \"public\".\"inventory_item\" AS (\n    \"name\" text,\n    \"supplier_id\" integer\n);"
        );
    }

    #[test]
    fn postgres_codegen_skips_enum_types_without_real_values() {
        let generator = PostgresCodeGenerator;
        let request = CreateTypeRequest {
            type_name: "mood",
            schema_name: Some("public"),
            definition: TypeDefinition::Enum { values: vec![] },
        };

        assert!(generator.generate_create_type(&request).is_none());
    }

    #[test]
    fn postgres_codegen_skips_composite_types_without_real_attributes() {
        let generator = PostgresCodeGenerator;
        let request = CreateTypeRequest {
            type_name: "inventory_item",
            schema_name: Some("public"),
            definition: TypeDefinition::Composite { attributes: vec![] },
        };

        assert!(generator.generate_create_type(&request).is_none());
    }

    #[test]
    fn postgres_codegen_rejects_unsafe_domain_type_expression() {
        let generator = PostgresCodeGenerator;
        let request = CreateTypeRequest {
            type_name: "email",
            schema_name: Some("public"),
            definition: TypeDefinition::Domain {
                base_type: "text; DROP TABLE users;".to_string(),
            },
        };

        assert!(generator.generate_create_type(&request).is_none());
    }

    #[test]
    fn postgres_codegen_rejects_unsafe_composite_attribute_type_expression() {
        let generator = PostgresCodeGenerator;
        let request = CreateTypeRequest {
            type_name: "inventory_item",
            schema_name: Some("public"),
            definition: TypeDefinition::Composite {
                attributes: vec![TypeAttributeDefinition {
                    name: "supplier_id".to_string(),
                    type_name: "integer); DROP TYPE mood; --".to_string(),
                }],
            },
        };

        assert!(generator.generate_create_type(&request).is_none());
    }

    // ===== Column ALTER seam (DBF-24) =====

    #[test]
    fn postgres_codegen_generates_add_column_with_default() {
        let generator = PostgresCodeGenerator;
        let request = AddColumnRequest {
            table_name: "users",
            schema_name: Some("public"),
            column_name: "age",
            type_name: "INTEGER",
            nullable: false,
            default: Some("0"),
        };

        let statements = generator
            .generate_add_column(&request)
            .expect("postgres should generate add column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE \"public\".\"users\" ADD COLUMN \"age\" INTEGER NOT NULL DEFAULT 0;"]
        );
    }

    #[test]
    fn postgres_codegen_rejects_injected_default_and_type() {
        let generator = PostgresCodeGenerator;

        let injected_default = AddColumnRequest {
            table_name: "users",
            schema_name: Some("public"),
            column_name: "age",
            type_name: "INTEGER",
            nullable: true,
            default: Some("0; DROP TABLE users; --"),
        };
        assert!(
            generator.generate_add_column(&injected_default).is_err(),
            "a default carrying a stacked statement must be rejected, not emitted"
        );

        let injected_type = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: Some("TEXT; DROP TABLE users; --"),
            nullable: None,
            default: None,
        };
        assert!(
            generator.generate_alter_column(&injected_type).is_err(),
            "a type carrying a stacked statement must be rejected, not emitted"
        );

        let legit = AddColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "name",
            type_name: "VARCHAR(255)",
            nullable: false,
            default: Some("now()"),
        };
        assert!(
            generator.generate_add_column(&legit).is_ok(),
            "legitimate VARCHAR(255)/now() must still pass"
        );
    }

    #[test]
    fn postgres_codegen_rejects_clause_smuggling_column_types() {
        let generator = PostgresCodeGenerator;

        let smuggled_add = AddColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            type_name: "int, DROP COLUMN x",
            nullable: true,
            default: None,
        };
        assert!(generator.generate_add_column(&smuggled_add).is_err());

        let smuggled_alter = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: Some("int, DROP COLUMN x"),
            nullable: None,
            default: None,
        };
        assert!(generator.generate_alter_column(&smuggled_alter).is_err());
    }

    #[test]
    fn postgres_codegen_accepts_legitimate_column_types() {
        let generator = PostgresCodeGenerator;

        for type_name in [
            "numeric(10,2)",
            "double precision",
            "timestamp with time zone",
            "geometry(Point,4326)",
            "vector(3)",
            "text[]",
            "character varying(20)",
        ] {
            let add = AddColumnRequest {
                table_name: "t",
                schema_name: None,
                column_name: "c",
                type_name,
                nullable: true,
                default: None,
            };
            assert!(
                generator.generate_add_column(&add).is_ok(),
                "{type_name} must be accepted"
            );

            let alter = AlterColumnRequest {
                table_name: "t",
                schema_name: None,
                column_name: "c",
                new_type: Some(type_name),
                nullable: None,
                default: None,
            };
            assert!(
                generator.generate_alter_column(&alter).is_ok(),
                "{type_name} must be accepted"
            );
        }
    }

    #[test]
    fn postgres_codegen_generates_add_column_nullable_without_default() {
        let generator = PostgresCodeGenerator;
        let request = AddColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "nickname",
            type_name: "TEXT",
            nullable: true,
            default: None,
        };

        let statements = generator
            .generate_add_column(&request)
            .expect("postgres should generate add column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE \"users\" ADD COLUMN \"nickname\" TEXT;"]
        );
    }

    #[test]
    fn postgres_codegen_generates_rename_column() {
        use dbflux_core::{CodeGenerator as _, RenameColumnRequest};

        let generator = PostgresCodeGenerator;
        let request = RenameColumnRequest {
            table_name: "users",
            schema_name: Some("public"),
            from_column: "name",
            to_column: "full_name",
        };

        let statements = generator
            .generate_rename_column(&request)
            .expect("postgres should generate rename column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE \"public\".\"users\" RENAME COLUMN \"name\" TO \"full_name\";"]
        );
        assert!(
            generator
                .capabilities()
                .contains(dbflux_core::CodeGenCapabilities::RENAME_COLUMN)
        );
    }

    #[test]
    fn postgres_codegen_rename_column_quotes_hostile_identifiers() {
        use dbflux_core::{CodeGenerator as _, RenameColumnRequest};

        let generator = PostgresCodeGenerator;
        let request = RenameColumnRequest {
            table_name: "us\"ers",
            schema_name: None,
            from_column: "a\"b",
            to_column: "c d",
        };

        let statements = generator
            .generate_rename_column(&request)
            .expect("postgres should quote identifiers");

        assert_eq!(
            statements,
            vec!["ALTER TABLE \"us\"\"ers\" RENAME COLUMN \"a\"\"b\" TO \"c d\";"]
        );
    }

    #[test]
    fn postgres_codegen_generates_drop_column() {
        let generator = PostgresCodeGenerator;
        let request = DropColumnRequest {
            table_name: "users",
            schema_name: Some("public"),
            column_name: "age",
        };

        let statements = generator
            .generate_drop_column(&request)
            .expect("postgres should generate drop column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE \"public\".\"users\" DROP COLUMN \"age\";"]
        );
    }

    #[test]
    fn postgres_codegen_alter_column_emits_independent_type_nullable_default_clauses() {
        let generator = PostgresCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: Some("public"),
            column_name: "age",
            new_type: Some("BIGINT"),
            nullable: Some(true),
            default: Some(DefaultSpec::Set("0")),
        };

        let statements = generator
            .generate_alter_column(&request)
            .expect("postgres should generate alter column sql");

        assert_eq!(
            statements,
            vec![
                "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"age\" TYPE BIGINT;",
                "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"age\" DROP NOT NULL;",
                "ALTER TABLE \"public\".\"users\" ALTER COLUMN \"age\" SET DEFAULT 0;",
            ]
        );
    }

    #[test]
    fn postgres_codegen_alter_column_can_drop_default_alone() {
        let generator = PostgresCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: None,
            nullable: None,
            default: Some(DefaultSpec::Drop),
        };

        let statements = generator
            .generate_alter_column(&request)
            .expect("postgres should generate alter column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE \"users\" ALTER COLUMN \"age\" DROP DEFAULT;"]
        );
    }

    #[test]
    fn postgres_codegen_alter_column_rejects_when_nothing_to_change() {
        let generator = PostgresCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: None,
            nullable: None,
            default: None,
        };

        let result = generator.generate_alter_column(&request);

        assert_eq!(
            result,
            Err(DdlRejection {
                reason: "ALTER COLUMN requires at least one of: type, nullable, default"
                    .to_string(),
                followup: None,
            })
        );
    }

    // ===== Array literal emission (#76) =====

    use super::{format_pg_array_literal, pg_array_element_type, value_to_pg_literal_typed};

    #[test]
    fn pg_array_element_type_handles_internal_and_sql_names() {
        assert_eq!(pg_array_element_type("_text"), Some("text"));
        assert_eq!(pg_array_element_type("_int4"), Some("int4"));
        assert_eq!(pg_array_element_type("text[]"), Some("text"));
        assert_eq!(pg_array_element_type("integer[]"), Some("int4"));
        assert_eq!(pg_array_element_type("BIGINT[]"), Some("int8"));
        assert_eq!(pg_array_element_type("text"), None);
        assert_eq!(pg_array_element_type("jsonb"), None);
    }

    #[test]
    fn array_literal_from_value_array() {
        let value = Value::Array(vec![
            Value::Text("Espacio".into()),
            Value::Text("hola".into()),
        ]);
        let sql = format_pg_array_literal(&value, "text");
        assert_eq!(sql, "ARRAY['Espacio', 'hola']::text[]");
    }

    #[test]
    fn array_literal_from_json_array_string() {
        // Cell was edited as JSON text in the data grid.
        let value = Value::Json(r#"["Espacio","hola"]"#.into());
        let sql = format_pg_array_literal(&value, "text");
        assert_eq!(sql, "ARRAY['Espacio', 'hola']::text[]");
    }

    #[test]
    fn array_literal_int_elements() {
        let value = Value::Json(r#"[1, 2, 3]"#.into());
        let sql = format_pg_array_literal(&value, "int4");
        assert_eq!(sql, "ARRAY[1, 2, 3]::int4[]");
    }

    #[test]
    fn array_literal_null() {
        let sql = format_pg_array_literal(&Value::Null, "text");
        assert_eq!(sql, "NULL::text[]");
    }

    #[test]
    fn array_literal_empty() {
        let value = Value::Array(vec![]);
        let sql = format_pg_array_literal(&value, "text");
        assert_eq!(sql, "ARRAY[]::text[]");
    }

    #[test]
    fn array_literal_escapes_single_quotes() {
        let value = Value::Array(vec![Value::Text("it's".into())]);
        let sql = format_pg_array_literal(&value, "text");
        assert_eq!(sql, "ARRAY['it''s']::text[]");
    }

    #[test]
    fn typed_literal_falls_back_to_jsonb_for_jsonb_column() {
        let value = Value::Json(r#"{"k":1}"#.into());
        let sql = value_to_pg_literal_typed(&value, Some("jsonb"));
        assert_eq!(sql, "'{\"k\":1}'::jsonb");
    }

    #[test]
    fn typed_literal_no_type_info_uses_default() {
        let value = Value::Text("hi".into());
        let sql = value_to_pg_literal_typed(&value, None);
        assert_eq!(sql, "'hi'");
    }

    #[test]
    fn typed_literal_routes_text_array_via_array_path() {
        let value = Value::Array(vec![Value::Text("a".into())]);
        let sql = value_to_pg_literal_typed(&value, Some("_text"));
        assert_eq!(sql, "ARRAY['a']::text[]");
    }

    #[test]
    fn typed_literal_null_for_array_column() {
        // When the column type is known to be an array, emit `NULL::elem[]`
        // explicitly. Bare `NULL` would also work in INSERT/UPDATE column
        // position because the server infers from the destination, but an
        // explicit cast is safer in expression contexts (e.g. COALESCE).
        let sql = value_to_pg_literal_typed(&Value::Null, Some("_text"));
        assert_eq!(sql, "NULL::text[]");
    }

    #[test]
    fn typed_literal_null_no_type_info_stays_bare() {
        let sql = value_to_pg_literal_typed(&Value::Null, None);
        assert_eq!(sql, "NULL");
    }

    #[test]
    fn pg_array_element_type_covers_common_string_aliases() {
        assert_eq!(pg_array_element_type("_varchar"), Some("varchar"));
        assert_eq!(pg_array_element_type("_bpchar"), Some("bpchar"));
        assert_eq!(pg_array_element_type("varchar[]"), Some("varchar"));
        assert_eq!(
            pg_array_element_type("character varying[]"),
            Some("varchar")
        );
    }

    #[test]
    fn array_literal_wraps_scalar_value_for_array_column() {
        // Fallback path: caller passed a scalar where an array was expected.
        // The dialect wraps it as a single-element ARRAY[...] literal and
        // lets the server validate the element type.
        let sql = format_pg_array_literal(&Value::Text("solo".into()), "text");
        assert_eq!(sql, "ARRAY['solo']::text[]");
    }

    #[test]
    fn prokind_to_routine_kind_mapping() {
        use dbflux_core::RoutineKind;

        assert_eq!(prokind_to_routine_kind('f'), Some(RoutineKind::Function));
        assert_eq!(prokind_to_routine_kind('p'), Some(RoutineKind::Procedure));
        assert_eq!(prokind_to_routine_kind('a'), Some(RoutineKind::Aggregate));
        assert_eq!(prokind_to_routine_kind('w'), Some(RoutineKind::Window));
        // Trigger functions are excluded
        assert_eq!(prokind_to_routine_kind('t'), None);
        // Unknown characters are excluded
        assert_eq!(prokind_to_routine_kind('x'), None);
    }

    #[test]
    #[ignore = "requires live Postgres connection"]
    fn live_schema_routines_returns_results() {
        // This test requires a live Postgres fixture. Run with:
        //   cargo nextest run -p dbflux_driver_postgres --run-ignored
        // Skipped in normal CI.
        let _ = "placeholder for live integration test";
    }

    #[test]
    fn postgres_metadata_advertises_chart_authoring() {
        use super::METADATA;
        use dbflux_core::DriverCapabilities;

        assert!(
            METADATA
                .capabilities
                .contains(DriverCapabilities::CHART_AUTHORING),
            "CHART_AUTHORING must be set: drivers advertising INSTANCE_METRICS also need \
             CHART_AUTHORING so the sidebar surfaces Dashboards / Saved Charts folders"
        );
    }

    #[test]
    fn postgres_metadata_advertises_instance_metrics() {
        use super::METADATA;
        use dbflux_core::DriverCapabilities;

        assert!(
            METADATA
                .capabilities
                .contains(DriverCapabilities::INSTANCE_METRICS),
            "INSTANCE_METRICS must remain set on PostgreSQL driver"
        );
    }

    #[test]
    fn postgres_metadata_advertises_bulk_transfer_capabilities() {
        use super::METADATA;
        use dbflux_core::DriverCapabilities;

        assert!(
            METADATA
                .capabilities
                .contains(DriverCapabilities::BULK_INSERT)
        );
        assert!(
            METADATA
                .capabilities
                .contains(DriverCapabilities::TRUNCATE_TABLE)
        );
        assert!(
            METADATA
                .capabilities
                .contains(DriverCapabilities::DISABLE_FK_CHECKS)
        );
    }

    #[test]
    fn postgres_generate_bulk_insert_emits_multi_row_values() {
        use dbflux_core::QueryGenerator;

        let generator = SqlMutationGenerator::new(&POSTGRES_DIALECT);
        let columns = vec!["name".to_string(), "age".to_string()];
        let owned_rows: Vec<Vec<dbflux_core::Value>> = vec![
            vec![
                dbflux_core::Value::Text("Alice".to_string()),
                dbflux_core::Value::Int(25),
            ],
            vec![
                dbflux_core::Value::Text("Bob".to_string()),
                dbflux_core::Value::Int(30),
            ],
        ];
        let rows: Vec<&[dbflux_core::Value]> = owned_rows.iter().map(|r| r.as_slice()).collect();

        let generated = generator
            .generate_bulk_insert(None, "users", &columns, &[], &rows)
            .unwrap()
            .expect("postgres generator must support native bulk insert");

        assert_eq!(
            generated.text,
            "INSERT INTO \"users\" (\"name\", \"age\") VALUES ('Alice', 25), ('Bob', 30)"
        );
    }

    #[test]
    fn postgres_identity_columns_query_names_the_table_and_defaults_the_schema() {
        let sql = super::postgres_identity_columns_sql(Some("app"), "it's");
        assert!(
            sql.contains("n.nspname = 'app' AND c.relname = 'it''s'"),
            "{sql}"
        );
        assert!(sql.contains("a.attidentity = 'a'"));
    }

    #[test]
    fn postgres_column_lookups_resolve_an_unqualified_table_through_the_search_path() {
        for sql in [
            super::postgres_identity_columns_sql(None, "users"),
            super::postgres_generated_columns_sql(None, "users"),
        ] {
            assert!(
                sql.contains("a.attrelid = to_regclass('\"users\"')"),
                "{sql}"
            );
            assert!(!sql.contains("current_schema"), "{sql}");
            assert!(!sql.contains("pg_namespace"), "{sql}");
        }
    }

    #[test]
    fn postgres_column_lookups_quote_hostile_names() {
        let hostile = "a\"b'c; DROP TABLE x --";
        let sql = super::postgres_generated_columns_sql(None, hostile);
        assert!(
            sql.contains("to_regclass('\"a\"\"b''c; DROP TABLE x --\"')"),
            "{sql}"
        );

        let qualified = super::postgres_generated_columns_sql(Some("s'x"), hostile);
        assert!(
            qualified.contains("n.nspname = 's''x' AND c.relname = 'a\"b''c; DROP TABLE x --'"),
            "{qualified}"
        );
    }

    #[test]
    fn postgres_generated_columns_query_selects_stored_and_virtual_generated_columns() {
        let sql = super::postgres_generated_columns_sql(Some("app"), "users");
        assert!(sql.contains("a.attgenerated IN ('s', 'v')"), "{sql}");
        assert!(!sql.contains("attidentity"), "{sql}");
        assert!(
            sql.contains("n.nspname = 'app' AND c.relname = 'users'"),
            "{sql}"
        );
        assert!(sql.ends_with("ORDER BY a.attnum"), "{sql}");
    }

    #[test]
    fn postgres_sequence_columns_query_selects_every_column_a_sequence_feeds() {
        let sql = super::postgres_sequence_columns_sql(Some("app"), "it's");
        assert!(
            sql.contains(
                "pg_get_serial_sequence(a.attrelid::regclass::text, a.attname) IS NOT NULL"
            ),
            "{sql}"
        );
        assert!(
            sql.contains("n.nspname = 'app' AND c.relname = 'it''s'"),
            "{sql}"
        );
        assert!(!sql.contains("attidentity"), "{sql}");
        assert!(sql.ends_with("ORDER BY a.attnum"), "{sql}");

        let unqualified = super::postgres_sequence_columns_sql(None, "users");
        assert!(
            unqualified.contains("a.attrelid = to_regclass('\"users\"')"),
            "{unqualified}"
        );
    }

    fn resync(schema: Option<&str>, table: &str, columns: &[&str]) -> Option<String> {
        use dbflux_core::QueryGenerator;

        let columns: Vec<String> = columns.iter().map(|name| name.to_string()).collect();
        crate::vector::POSTGRES_QUERY_GENERATOR
            .script_table_sequence_resync(schema, table, &columns)
    }

    #[test]
    fn postgres_sequence_resync_sets_the_sequence_to_the_exported_maximum() {
        assert_eq!(
            resync(Some("app"), "users", &["id"]).as_deref(),
            Some(
                "SELECT setval(seq.seqrelid, (CASE WHEN seq.seqincrement > 0 THEN LEAST(GREATEST(MAX(src.\"id\"), seq.seqmin), seq.seqmax) ELSE LEAST(GREATEST(MIN(src.\"id\"), seq.seqmin), seq.seqmax) END)::bigint, CASE WHEN seq.seqincrement > 0 THEN MAX(src.\"id\") >= seq.seqmin ELSE MIN(src.\"id\") <= seq.seqmax END) FROM \"app\".\"users\" AS src CROSS JOIN pg_catalog.pg_sequence AS seq WHERE seq.seqrelid = pg_get_serial_sequence('\"app\".\"users\"', 'id')::regclass GROUP BY seq.seqrelid, seq.seqincrement, seq.seqmin, seq.seqmax;"
            )
        );
        assert_eq!(
            resync(None, "users", &["id"]).as_deref(),
            Some(
                "SELECT setval(seq.seqrelid, (CASE WHEN seq.seqincrement > 0 THEN LEAST(GREATEST(MAX(src.\"id\"), seq.seqmin), seq.seqmax) ELSE LEAST(GREATEST(MIN(src.\"id\"), seq.seqmin), seq.seqmax) END)::bigint, CASE WHEN seq.seqincrement > 0 THEN MAX(src.\"id\") >= seq.seqmin ELSE MIN(src.\"id\") <= seq.seqmax END) FROM \"users\" AS src CROSS JOIN pg_catalog.pg_sequence AS seq WHERE seq.seqrelid = pg_get_serial_sequence('\"users\"', 'id')::regclass GROUP BY seq.seqrelid, seq.seqincrement, seq.seqmin, seq.seqmax;"
            )
        );
    }

    #[test]
    fn postgres_sequence_resync_writes_one_statement_per_column() {
        let text = resync(Some("app"), "users", &["id", "ticket"]).unwrap();
        let lines: Vec<&str> = text.lines().collect();

        assert_eq!(lines.len(), 2, "{text}");
        assert!(
            lines[0].contains("'id'") && lines[0].contains("MAX(src.\"id\")"),
            "{text}"
        );
        assert!(
            lines[1].contains("'ticket'") && lines[1].contains("MAX(src.\"ticket\")"),
            "{text}"
        );
        assert!(lines.iter().all(|line| line.ends_with(';')), "{text}");
    }

    #[test]
    fn postgres_sequence_resync_quotes_hostile_names() {
        let text = resync(Some("s\"x'y"), "t\"a'b", &["c\"d'e"]).unwrap();

        assert_eq!(
            text,
            "SELECT setval(seq.seqrelid, (CASE WHEN seq.seqincrement > 0 THEN LEAST(GREATEST(MAX(src.\"c\"\"d'e\"), seq.seqmin), seq.seqmax) ELSE LEAST(GREATEST(MIN(src.\"c\"\"d'e\"), seq.seqmin), seq.seqmax) END)::bigint, CASE WHEN seq.seqincrement > 0 THEN MAX(src.\"c\"\"d'e\") >= seq.seqmin ELSE MIN(src.\"c\"\"d'e\") <= seq.seqmax END) FROM \"s\"\"x'y\".\"t\"\"a'b\" AS src CROSS JOIN pg_catalog.pg_sequence AS seq WHERE seq.seqrelid = pg_get_serial_sequence('\"s\"\"x''y\".\"t\"\"a''b\"', 'c\"d''e')::regclass GROUP BY seq.seqrelid, seq.seqincrement, seq.seqmin, seq.seqmax;"
        );
    }

    /// The clamped value is cast to `bigint`, because a sequence owned by a
    /// `numeric` column would otherwise hand `setval` a `numeric`.
    #[test]
    fn postgres_sequence_resync_casts_the_value_to_bigint() {
        let text = resync(Some("app"), "users", &["id"]).unwrap();

        assert!(text.contains("END)::bigint, CASE"), "{text}");
    }

    /// A restored value outside the sequence's bounds is clamped to them, and
    /// `is_called` is false when every value lies outside the near bound, so
    /// `setval` never rejects the script and the next value is valid.
    #[test]
    fn postgres_sequence_resync_keeps_the_value_within_the_sequence_bounds() {
        let text = resync(Some("app"), "users", &["id"]).unwrap();

        assert!(
            text.contains("LEAST(GREATEST(MAX(src.\"id\"), seq.seqmin), seq.seqmax)"),
            "{text}"
        );
        assert!(text.contains("MAX(src.\"id\") >= seq.seqmin"), "{text}");
        assert!(
            text.contains("LEAST(GREATEST(MIN(src.\"id\"), seq.seqmin), seq.seqmax)"),
            "{text}"
        );
        assert!(text.contains("MIN(src.\"id\") <= seq.seqmax"), "{text}");
    }

    /// A descending sequence continues below the smallest restored value, so
    /// the resync takes `MIN` when the increment is negative.
    #[test]
    fn postgres_sequence_resync_follows_the_increment_direction() {
        let text = resync(Some("app"), "users", &["id"]).unwrap();

        assert!(
            text.contains(
                "CASE WHEN seq.seqincrement > 0 THEN LEAST(GREATEST(MAX(src.\"id\"), seq.seqmin), seq.seqmax) ELSE LEAST(GREATEST(MIN(src.\"id\"), seq.seqmin), seq.seqmax) END"
            ),
            "{text}"
        );
        assert!(
            text.contains("CROSS JOIN pg_catalog.pg_sequence AS seq"),
            "{text}"
        );
    }

    #[test]
    fn postgres_sequence_resync_is_absent_without_sequence_columns() {
        assert_eq!(resync(Some("app"), "users", &[]), None);
    }

    #[test]
    fn postgres_script_insert_overrides_system_values_only_for_identity_columns() {
        use dbflux_core::QueryGenerator;

        let generator = &crate::vector::POSTGRES_QUERY_GENERATOR;
        let columns = vec!["id".to_string(), "name".to_string()];
        let owned_rows = [
            vec![
                dbflux_core::Value::Int(1),
                dbflux_core::Value::Text("a".into()),
            ],
            vec![
                dbflux_core::Value::Int(2),
                dbflux_core::Value::Text("b".into()),
            ],
        ];
        let rows: Vec<&[dbflux_core::Value]> = owned_rows.iter().map(|r| r.as_slice()).collect();
        let identity = vec!["id".to_string()];

        let script = generator
            .generate_bulk_insert_for_script(Some("app"), "users", &columns, &[], &identity, &rows)
            .unwrap()
            .expect("postgres renders script inserts");
        assert_eq!(
            script.text,
            "INSERT INTO \"app\".\"users\" (\"id\", \"name\") OVERRIDING SYSTEM VALUE VALUES (1, 'a'), (2, 'b')"
        );

        let without_identity = generator
            .generate_bulk_insert_for_script(Some("app"), "users", &columns, &[], &[], &rows)
            .unwrap()
            .expect("postgres renders script inserts");
        assert_eq!(
            without_identity.text,
            "INSERT INTO \"app\".\"users\" (\"id\", \"name\") VALUES (1, 'a'), (2, 'b')"
        );

        let import_insert = generator
            .generate_bulk_insert(Some("app"), "users", &columns, &[], &rows)
            .unwrap()
            .expect("postgres renders bulk inserts");
        assert_eq!(import_insert.text, without_identity.text);
        assert_eq!(
            generator.script_table_prologue(Some("app"), "users", &identity),
            None
        );
    }

    /// JD-C2 regression (bulk route): a `text[]` column's `Value::Array` must
    /// emit `ARRAY[...]::text[]` when the generator is given the column's
    /// type, not the untyped `'...'::jsonb` fallback.
    #[test]
    fn postgres_generate_bulk_insert_emits_array_literal_when_column_type_is_known() {
        use dbflux_core::QueryGenerator;

        let generator = SqlMutationGenerator::new(&POSTGRES_DIALECT);
        let columns = vec!["tags".to_string()];
        let column_types = vec![Some("text[]".to_string())];
        let owned_rows: Vec<Vec<Value>> = vec![vec![Value::Array(vec![
            Value::Text("a".to_string()),
            Value::Text("b".to_string()),
        ])]];
        let rows: Vec<&[Value]> = owned_rows.iter().map(|r| r.as_slice()).collect();

        let generated = generator
            .generate_bulk_insert(None, "t", &columns, &column_types, &rows)
            .unwrap()
            .expect("postgres generator must support native bulk insert");

        assert_eq!(
            generated.text,
            "INSERT INTO \"t\" (\"tags\") VALUES (ARRAY['a', 'b']::text[])"
        );
        assert!(
            !generated.text.contains("::jsonb"),
            "a typed array column must never fall back to a jsonb cast: {}",
            generated.text
        );
    }

    /// JD-C2 regression (per-row route): the same `text[]` column must emit
    /// `ARRAY[...]::text[]` through `RowInsert::with_typed_assignments` +
    /// `build_insert` — the path `TableSink`'s per-row fallback now uses
    /// instead of the untyped `RowInsert::new`.
    #[test]
    fn postgres_build_insert_emits_array_literal_for_typed_assignment() {
        let insert = RowInsert::with_typed_assignments(
            "t".to_string(),
            None,
            vec![ColumnAssignment {
                name: "tags".to_string(),
                value: Value::Array(vec![
                    Value::Text("a".to_string()),
                    Value::Text("b".to_string()),
                ]),
                type_name: Some("text[]".to_string()),
                expression: None,
            }],
        );

        let builder = SqlQueryBuilder::new(&POSTGRES_DIALECT);
        let sql = builder.build_insert(&insert, false).unwrap();

        assert_eq!(
            sql,
            "INSERT INTO \"t\" (\"tags\") VALUES (ARRAY['a', 'b']::text[])"
        );
        assert!(!sql.contains("::jsonb"));
    }

    #[test]
    fn postgres_build_insert_writes_a_uuid_expression_unquoted() {
        let insert = RowInsert::with_typed_assignments(
            "t".to_string(),
            None,
            vec![
                ColumnAssignment::expression("id", "gen_random_uuid()").with_type_opt(None),
                ColumnAssignment::typed("name", Value::Text("x".to_string()), "text"),
            ],
        );

        let sql = SqlQueryBuilder::new(&POSTGRES_DIALECT)
            .build_insert(&insert, true)
            .unwrap();

        assert_eq!(
            sql,
            "INSERT INTO \"t\" (\"id\", \"name\") VALUES (gen_random_uuid(), 'x') RETURNING *"
        );
    }

    #[test]
    fn postgres_generate_create_table_preserves_types_and_pk() {
        use dbflux_core::QueryGenerator;

        let generator = SqlMutationGenerator::new(&POSTGRES_DIALECT);
        let spec = CreateTableSpec {
            schema: Some("public".to_string()),
            table: "users".to_string(),
            columns: vec![
                dbflux_core::TransferColumn {
                    name: "id".to_string(),
                    type_name: Some("integer".to_string()),
                    nullable: false,
                    is_primary_key: true,
                    kind: dbflux_core::ColumnKind::Unknown,
                },
                dbflux_core::TransferColumn {
                    name: "name".to_string(),
                    type_name: Some("text".to_string()),
                    nullable: true,
                    is_primary_key: false,
                    kind: dbflux_core::ColumnKind::Unknown,
                },
            ],
            if_not_exists: false,
        };

        let generated = generator
            .generate_create_table(&spec)
            .unwrap()
            .expect("postgres generator must support native CREATE TABLE");

        assert_eq!(
            generated.text,
            "CREATE TABLE \"public\".\"users\" (\n    \"id\" integer NOT NULL,\n    \"name\" text,\n    PRIMARY KEY (\"id\")\n);"
        );
    }

    // --- Phase 2.4: URI transform splits password (R-SEC-1 / C1 / ADR-1) ---

    #[test]
    fn uri_transform_splits_password() {
        use dbflux_core::secrecy::ExposeSecret;
        use dbflux_core::{FieldExportTransform, FormValues};

        let driver = PostgresDriver::new();
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());
        values.insert(
            "uri".to_string(),
            "postgres://alice:s3cr3t@db.example/app".to_string(),
        );

        let transform = driver.export_field_transform("uri", &values);

        let FieldExportTransform::SplitSecret { skeleton, secret } = transform else {
            panic!("expected SplitSecret but got None");
        };

        assert!(
            !skeleton.contains("s3cr3t"),
            "skeleton must not contain the password: {skeleton}"
        );
        assert!(
            skeleton.contains("alice"),
            "skeleton must contain the username: {skeleton}"
        );
        assert_eq!(
            secret.expose_secret(),
            "s3cr3t",
            "secret must be the extracted password"
        );
    }

    #[test]
    fn uri_transform_no_credentials_returns_none() {
        use dbflux_core::{FieldExportTransform, FormValues};

        let driver = PostgresDriver::new();
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());
        values.insert("uri".to_string(), "postgres://db.example/app".to_string());

        assert!(
            matches!(
                driver.export_field_transform("uri", &values),
                FieldExportTransform::None
            ),
            "URI without credentials must return None"
        );
    }

    #[test]
    fn uri_transform_non_uri_mode_returns_none() {
        use dbflux_core::{FieldExportTransform, FormValues};

        let driver = PostgresDriver::new();
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "false".to_string());
        values.insert("host".to_string(), "localhost".to_string());

        assert!(
            matches!(
                driver.export_field_transform("uri", &values),
                FieldExportTransform::None
            ),
            "non-URI mode must return None"
        );
    }

    // ===== Failed-batch transaction detection =====

    use super::script_opens_transaction;

    #[test]
    fn script_with_begin_opens_transaction() {
        assert!(script_opens_transaction(
            "BEGIN; INSERT INTO t VALUES (1); COMMIT;"
        ));
    }

    #[test]
    fn lowercase_begin_transaction_opens_transaction() {
        assert!(script_opens_transaction(
            "begin transaction; insert into t values (1);"
        ));
    }

    #[test]
    fn start_transaction_with_isolation_level_opens_transaction() {
        assert!(script_opens_transaction(
            "START TRANSACTION ISOLATION LEVEL SERIALIZABLE; SELECT 1;"
        ));
    }

    #[test]
    fn begin_after_leading_comment_opens_transaction() {
        assert!(script_opens_transaction(
            "-- load fixtures\nBEGIN;\nINSERT INTO t VALUES (1);"
        ));
    }

    #[test]
    fn begin_inside_do_block_does_not_open_transaction() {
        assert!(!script_opens_transaction(
            "DO $$ BEGIN PERFORM 1; END $$; SELECT 1;"
        ));
    }

    #[test]
    fn begin_inside_string_literal_does_not_open_transaction() {
        assert!(!script_opens_transaction("SELECT 'BEGIN'; SELECT 1;"));
    }

    // ===== Bounded batch transaction planning =====

    use super::{BatchBlock, TransactionControl, classify_transaction_control, plan_bounded_batch};

    #[test]
    fn transaction_control_statements_are_classified() {
        for (statement, expected) in [
            ("BEGIN", TransactionControl::Open),
            ("start transaction read only", TransactionControl::Open),
            ("COMMIT", TransactionControl::Close),
            ("END", TransactionControl::Close),
            ("ABORT", TransactionControl::Close),
            ("ROLLBACK WORK AND NO CHAIN", TransactionControl::Close),
            ("-- done\nrollback", TransactionControl::Close),
            (
                "COMMIT AND CHAIN",
                TransactionControl::RequiresExplicitBlock,
            ),
            ("SAVEPOINT s", TransactionControl::RequiresExplicitBlock),
            (
                "RELEASE SAVEPOINT s",
                TransactionControl::RequiresExplicitBlock,
            ),
            ("ROLLBACK TO s", TransactionControl::RequiresExplicitBlock),
            (
                "ROLLBACK TRANSACTION TO SAVEPOINT s",
                TransactionControl::RequiresExplicitBlock,
            ),
            (
                "PREPARE TRANSACTION 'x'",
                TransactionControl::PrepareTransaction,
            ),
            ("COMMIT PREPARED 'x'", TransactionControl::None),
            ("ROLLBACK PREPARED 'x'", TransactionControl::None),
            ("PREPARE fetch_one AS SELECT 1", TransactionControl::None),
            (
                "PREPARE transaction_rows AS SELECT 1",
                TransactionControl::None,
            ),
            ("SAVEPOINT s1", TransactionControl::RequiresExplicitBlock),
            ("SELECT 'COMMIT'", TransactionControl::None),
            ("DO $$ BEGIN PERFORM 1; END $$", TransactionControl::None),
        ] {
            assert_eq!(
                classify_transaction_control(statement),
                expected,
                "classification of {statement:?}"
            );
        }
    }

    #[test]
    fn bounded_batch_opens_a_block_where_postgres_opens_an_implicit_one() {
        use TransactionControl::{Close, None, Open};

        let plan = plan_bounded_batch(BatchBlock::None, &[None, None, Open, None, Close, None])
            .expect("plan");
        assert_eq!(plan, vec![true, false, false, false, false, true]);

        let plan =
            plan_bounded_batch(BatchBlock::Explicit, &[None, Close, None, None]).expect("plan");
        assert_eq!(plan, vec![false, false, true, false]);
    }

    #[test]
    fn bounded_batch_refuses_statements_an_implicit_block_would_reject() {
        use TransactionControl::{None, Open, PrepareTransaction, RequiresExplicitBlock};

        assert!(matches!(
            plan_bounded_batch(BatchBlock::None, &[None, RequiresExplicitBlock]),
            Err(DbError::NotSupported(_))
        ));
        assert!(matches!(
            plan_bounded_batch(BatchBlock::None, &[Open, PrepareTransaction]),
            Err(DbError::NotSupported(_))
        ));
        assert!(plan_bounded_batch(BatchBlock::None, &[RequiresExplicitBlock, None]).is_ok());
        assert!(plan_bounded_batch(BatchBlock::None, &[Open, RequiresExplicitBlock]).is_ok());
        assert!(plan_bounded_batch(BatchBlock::Explicit, &[None, RequiresExplicitBlock]).is_ok());
    }

    #[test]
    fn drop_table_statement_cascades_when_asked() {
        assert!(POSTGRES_DIALECT.supports_drop_cascade());
        assert_eq!(
            POSTGRES_DIALECT
                .drop_table_statement(Some("public"), "orders", true, true)
                .expect("cascade is supported"),
            "DROP TABLE IF EXISTS \"public\".\"orders\" CASCADE"
        );
        assert_eq!(
            POSTGRES_DIALECT
                .drop_table_statement(Some("public"), "orders", false, false)
                .expect("a plain drop builds"),
            "DROP TABLE \"public\".\"orders\""
        );
    }
}

#[cfg(test)]
mod picker_tests {
    use super::PostgresDriver;
    use dbflux_core::DbDriver;

    #[test]
    fn picker_shows_the_default_port_first_in_its_section() {
        let driver = PostgresDriver::new();

        assert_eq!(driver.picker_hint(), ":5432");
        assert_eq!(driver.picker_rank(), 0);
    }
}

#[cfg(test)]
mod read_only_tests {
    use super::{ensure_no_transaction_control, without_transaction_note};

    #[test]
    fn a_carriage_return_ends_a_comment_before_transaction_control() {
        for sql in [
            "-- c\r; COMMIT",
            "-- c\rCOMMIT",
            "SELECT 1 -- c\r; ROLLBACK",
        ] {
            assert!(ensure_no_transaction_control(sql).is_err(), "{sql:?}");
        }
    }
    use dbflux_core::{DbError, FormattedError, TransactionStateNote};

    #[test]
    fn read_only_requests_refuse_transaction_control_statements() {
        for sql in [
            "COMMIT; DELETE FROM items",
            "SELECT 1; ROLLBACK",
            "BEGIN",
            "START TRANSACTION",
            "END",
            "ABORT",
            "SAVEPOINT s",
            "RELEASE SAVEPOINT s",
            "PREPARE TRANSACTION 'x'",
            "/* note */ commit",
        ] {
            assert!(
                matches!(
                    ensure_no_transaction_control(sql),
                    Err(DbError::NotSupported(_))
                ),
                "{sql} must be refused"
            );
        }
    }

    #[test]
    fn read_only_requests_accept_ordinary_statements() {
        for sql in [
            "SELECT 1",
            "WITH d AS (DELETE FROM items RETURNING *) SELECT * FROM d",
            "EXPLAIN ANALYZE DELETE FROM items",
            "SELECT 'COMMIT'; SELECT 2",
            "DO $$ BEGIN PERFORM 1; END $$",
            "SET TRANSACTION READ WRITE",
        ] {
            assert!(
                ensure_no_transaction_control(sql).is_ok(),
                "{sql} must reach the read-only transaction"
            );
        }
    }

    #[test]
    fn the_aborted_note_is_removed_from_a_read_only_failure() {
        let error = DbError::QueryFailed(FormattedError::new("boom").with_hint("check the table"))
            .with_transaction_note(TransactionStateNote::Aborted);

        let cleaned = without_transaction_note(error, TransactionStateNote::Aborted);

        assert_eq!(
            cleaned
                .formatted()
                .and_then(|formatted| formatted.hint.as_deref()),
            Some("check the table")
        );

        let only_note = DbError::QueryFailed(FormattedError::new("boom"))
            .with_transaction_note(TransactionStateNote::Aborted);
        let cleaned = without_transaction_note(only_note, TransactionStateNote::Aborted);
        assert_eq!(
            cleaned
                .formatted()
                .and_then(|formatted| formatted.hint.as_deref()),
            None
        );
    }
}

#[cfg(test)]
mod notice_buffer_tests {
    use super::NoticeBuffer;
    use dbflux_core::ServerNotice;

    fn notice(message: &str) -> ServerNotice {
        ServerNotice {
            severity: "NOTICE".to_string(),
            message: message.to_string(),
        }
    }

    #[test]
    fn take_drains_the_notices_recorded_through_any_clone() {
        let buffer = NoticeBuffer::default();
        buffer.clone().push(notice("first"));
        buffer.clone().push(notice("second"));

        assert_eq!(buffer.take(), vec![notice("first"), notice("second")]);
        assert!(buffer.take().is_empty());
    }

    #[test]
    fn a_flood_keeps_the_first_notices_and_counts_the_rest() {
        let buffer = NoticeBuffer::default();
        for index in 0..super::MAX_KEPT_NOTICES + 5 {
            buffer.push(notice(&format!("n{index}")));
        }

        let notices = buffer.take();
        assert_eq!(notices.len(), super::MAX_KEPT_NOTICES + 1);
        assert_eq!(notices[0], notice("n0"));
        assert_eq!(
            notices[super::MAX_KEPT_NOTICES].message,
            "5 more notices were not kept"
        );
        assert!(buffer.take().is_empty(), "take resets the count");
    }

    #[test]
    fn only_a_begin_without_modes_is_plain() {
        for statement in [
            "BEGIN",
            "begin work",
            "BEGIN TRANSACTION",
            "START TRANSACTION",
            "-- go\nBEGIN",
        ] {
            assert!(super::is_plain_begin(statement), "{statement}");
        }
        for statement in [
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            "START TRANSACTION READ ONLY",
            "COMMIT",
        ] {
            assert!(!super::is_plain_begin(statement), "{statement}");
        }
    }

    #[test]
    fn clear_discards_notices_recorded_before_a_request() {
        let buffer = NoticeBuffer::default();
        buffer.push(notice("from a schema refresh"));
        buffer.clear();
        buffer.push(notice("from the request"));

        assert_eq!(buffer.take(), vec![notice("from the request")]);
    }
}

#[cfg(test)]
mod prefer_fallback_tests;

#[cfg(test)]
mod egress_tls_tests;

#[cfg(test)]
mod constraint_codegen_tests;
