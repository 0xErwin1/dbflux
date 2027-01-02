use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    AddCheckRequest, AddPrimaryKeyRequest, AddUniqueRequest, DropNamedConstraintRequest,
    DropPrimaryKeyRequest, validate_check_condition, validate_constraint_columns,
};
use dbflux_core::{
    AddColumnRequest, AddForeignKeyRequest, AlterColumnRequest, CodeGenCapabilities, CodeGenScope,
    CodeGenerator, CodeGeneratorInfo, ColumnInfo, ColumnKind, ColumnMeta, Connection,
    ConnectionErrorFormatter, ConnectionExt, ConnectionProfile, ConstraintInfo, ConstraintKind,
    CreateIndexRequest, CrudResult, DatabaseCategory, DatabaseInfo, DbConfig, DbDriver, DbError,
    DbKind, DbSchemaInfo, DdlCapabilities, DdlRejection, DefaultSpec, DeploymentClass,
    DescribeRequest, DocumentConnection, DriverCapabilities, DriverFormDef, DriverLimits,
    DriverMetadata, DropColumnRequest, DropForeignKeyRequest, DropIndexRequest,
    ExecutionSourceContext, ExplainRequest, FieldExportTransform, ForeignKeyBuilder,
    ForeignKeyInfo, FormFieldKind, FormSection, FormTab, FormValues, FormattedError, Icon,
    IndexData, IndexInfo, InstanceCatalog, IsolationLevel, KeyValueConnection,
    MutationCapabilities, PaginationStyle, PlaceholderStyle, QueryCancelHandle, QueryCapabilities,
    QueryErrorFormatter, QueryGenerator, QueryHandle, QueryLanguage, QueryRequest, QueryResult,
    RecordIdentity, RelationalConnection, RelationalSchema, RenameColumnRequest, RoutineInfo,
    RoutineKind, Row, RowDelete, RowInsert, RowPatch, SchemaFeatures, SchemaForeignKeyBuilder,
    SchemaForeignKeyInfo, SchemaIndexInfo, SchemaLoadingStrategy, SchemaSnapshot, SemanticPlan,
    SemanticPlanKind, SemanticRequest, SortDirection, SqlDialect, SqlMutationGenerator,
    SqlQueryBuilder, SshTunnelConfig, SyntaxInfo, TableInfo, TransactionCapabilities,
    TransactionStateNote, TransferFamily, Value, ViewInfo, WhereOperator, field, field_password,
    field_required, field_use_uri, generate_delete_template, generate_drop_table,
    generate_insert_template, generate_select_star, generate_truncate, generate_update_template,
    render_semantic_filter_sql, sanitize_uri, ssh_tab, validate_column_type, validate_ddl_fragment,
    when_checked, when_unchecked, with_default,
};
use dbflux_core::{decode_uri_component, split_uri_host_port, uri_host};
use dbflux_ssh::{OpenedSshTunnel, SshTunnel};
use mysql::prelude::*;
use mysql::{ClientIdentity, Conn, Opts, OptsBuilder, SslOpts};

mod time_limits;
mod transport;

/// MySQL driver metadata.
pub static MYSQL_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "mysql".into(),
    display_name: "MySQL".into(),
    description: "Popular open-source relational database".into(),
    category: DatabaseCategory::Relational,
    transfer_family: TransferFamily::Sql,
    deployment_class: Some(DeploymentClass::SelfHosted),
    query_language: QueryLanguage::Sql,
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::RELATIONAL_BASE.bits()
            | DriverCapabilities::NATIVE_CONSOLE.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits()
            | DriverCapabilities::SSH_TUNNEL.bits()
            | DriverCapabilities::PROVIDED_STREAM.bits()
            | DriverCapabilities::SSL.bits()
            | DriverCapabilities::AUTHENTICATION.bits()
            | DriverCapabilities::FOREIGN_KEYS.bits()
            | DriverCapabilities::CHECK_CONSTRAINTS.bits()
            | DriverCapabilities::UNIQUE_CONSTRAINTS.bits()
            | DriverCapabilities::ROUTINES.bits()
            | DriverCapabilities::MULTI_STATEMENT.bits()
            | DriverCapabilities::INSTANCE_METRICS.bits()
            | DriverCapabilities::INSTANCE_INSPECTOR.bits()
            | DriverCapabilities::CHART_AUTHORING.bits()
            | DriverCapabilities::BULK_INSERT.bits()
            | DriverCapabilities::TRUNCATE_TABLE.bits()
            | DriverCapabilities::DISABLE_FK_CHECKS.bits(),
    ),
    default_port: Some(3306),
    uri_scheme: "mysql".into(),
    icon: Icon::Mysql,
    syntax: Some(SyntaxInfo {
        identifier_quote: '`',
        string_quote: '\'',
        placeholder_style: PlaceholderStyle::QuestionMark,
        supports_schemas: false,
        default_schema: None,
        case_sensitive_identifiers: false,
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
            WhereOperator::Null,
            WhereOperator::In,
            WhereOperator::NotIn,
            WhereOperator::Contains,
            WhereOperator::Overlap,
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
        max_query_parameters: 65535,
        max_order_by_columns: 0,
        max_group_by_columns: 0,
    }),
    mutation: Some(MutationCapabilities {
        supports_insert: true,
        supports_update: true,
        supports_delete: true,
        supports_upsert: false,
        supports_returning: false,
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
        transactional_ddl: false,
        supports_add_column: true,
        supports_drop_column: false,
        supports_rename_column: false,
        supports_alter_column: false,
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
        default_isolation_level: Some(IsolationLevel::RepeatableRead),
        supports_savepoints: true,
        supports_nested_transactions: true,
        supports_read_only: true,
        supports_deferrable: false,
    }),
    limits: Some(DriverLimits {
        max_query_length: 0,
        max_parameters: 65535,
        max_result_rows: 0,
        max_connections: 0,
        max_nested_subqueries: 16,
        max_identifier_length: 64,
        max_columns: 4096,
        max_indexes_per_table: 64,
        max_bulk_insert_rows: 0,
    }),
    ssl_modes: Some(&[
        dbflux_core::SslModeOption {
            id: "DISABLED",
            label: "disabled",
            verifies: dbflux_core::ServerVerification::Unencrypted,
        },
        dbflux_core::SslModeOption {
            id: "PREFERRED",
            label: "preferred",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "REQUIRED",
            label: "required",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "VERIFY_CA",
            label: "verify-ca",
            verifies: dbflux_core::ServerVerification::Certificate,
        },
        dbflux_core::SslModeOption {
            id: "VERIFY_IDENTITY",
            label: "verify-identity",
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

/// MariaDB driver metadata.
pub static MARIADB_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "mariadb".into(),
    display_name: "MariaDB".into(),
    description: "Community-developed fork of MySQL".into(),
    category: DatabaseCategory::Relational,
    transfer_family: TransferFamily::Sql,
    deployment_class: Some(DeploymentClass::SelfHosted),
    query_language: QueryLanguage::Sql,
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::RELATIONAL_BASE.bits()
            | DriverCapabilities::NATIVE_CONSOLE.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits()
            | DriverCapabilities::SSH_TUNNEL.bits()
            | DriverCapabilities::PROVIDED_STREAM.bits()
            | DriverCapabilities::SSL.bits()
            | DriverCapabilities::AUTHENTICATION.bits()
            | DriverCapabilities::FOREIGN_KEYS.bits()
            | DriverCapabilities::CHECK_CONSTRAINTS.bits()
            | DriverCapabilities::UNIQUE_CONSTRAINTS.bits()
            | DriverCapabilities::ROUTINES.bits()
            | DriverCapabilities::MULTI_STATEMENT.bits()
            | DriverCapabilities::INSTANCE_METRICS.bits()
            | DriverCapabilities::INSTANCE_INSPECTOR.bits()
            | DriverCapabilities::BULK_INSERT.bits()
            | DriverCapabilities::TRUNCATE_TABLE.bits()
            | DriverCapabilities::DISABLE_FK_CHECKS.bits(),
    ),
    default_port: Some(3306),
    uri_scheme: "mariadb".into(),
    icon: Icon::Mariadb,
    syntax: Some(SyntaxInfo {
        identifier_quote: '`',
        string_quote: '\'',
        placeholder_style: PlaceholderStyle::QuestionMark,
        supports_schemas: false,
        default_schema: None,
        case_sensitive_identifiers: false,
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
            WhereOperator::Null,
            WhereOperator::In,
            WhereOperator::NotIn,
            WhereOperator::Contains,
            WhereOperator::Overlap,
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
        max_query_parameters: 65535,
        max_order_by_columns: 0,
        max_group_by_columns: 0,
    }),
    mutation: Some(MutationCapabilities {
        supports_insert: true,
        supports_update: true,
        supports_delete: true,
        supports_upsert: true,
        supports_returning: false,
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
        supports_create_trigger: true,
        supports_drop_trigger: true,
        transactional_ddl: false,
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
            IsolationLevel::Snapshot,
        ],
        default_isolation_level: Some(IsolationLevel::RepeatableRead),
        supports_savepoints: true,
        supports_nested_transactions: true,
        supports_read_only: true,
        supports_deferrable: false,
    }),
    limits: Some(DriverLimits {
        max_query_length: 0,
        max_parameters: 65535,
        max_result_rows: 0,
        max_connections: 0,
        max_nested_subqueries: 16,
        max_identifier_length: 64,
        max_columns: 4096,
        max_indexes_per_table: 64,
        max_bulk_insert_rows: 0,
    }),
    ssl_modes: Some(&[
        dbflux_core::SslModeOption {
            id: "DISABLED",
            label: "disabled",
            verifies: dbflux_core::ServerVerification::Unencrypted,
        },
        dbflux_core::SslModeOption {
            id: "PREFERRED",
            label: "preferred",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "REQUIRED",
            label: "required",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "VERIFY_CA",
            label: "verify-ca",
            verifies: dbflux_core::ServerVerification::Certificate,
        },
        dbflux_core::SslModeOption {
            id: "VERIFY_IDENTITY",
            label: "verify-identity",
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

/// MySQL/MariaDB SQL dialect implementation.
pub struct MysqlDialect;

impl SqlDialect for MysqlDialect {
    fn string_backslash_escapes(&self) -> bool {
        true
    }

    fn type_value_expressions(&self, type_name: &str) -> Vec<&'static str> {
        use dbflux_core::TypeFamily;

        match dbflux_core::type_family(type_name) {
            Some(TypeFamily::Timestamp) => vec!["NOW()", "CURRENT_TIMESTAMP"],
            Some(TypeFamily::Date) => vec!["CURDATE()", "CURRENT_DATE"],
            Some(TypeFamily::Time) => vec!["CURTIME()"],
            Some(TypeFamily::Boolean) => vec!["TRUE", "FALSE"],
            Some(TypeFamily::Numeric) => vec!["0"],
            Some(TypeFamily::Text) => vec!["''"],
            Some(TypeFamily::Uuid) => vec!["UUID()"],
            None => Vec::new(),
        }
    }

    /// `TEXT` holds at most 65,535 bytes, which a long CSV field can exceed.
    fn text_column_type(&self) -> &'static str {
        "LONGTEXT"
    }

    fn quote_identifier(&self, name: &str) -> String {
        mysql_quote_ident(name)
    }

    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
        mysql_qualified_name(schema, table)
    }

    fn value_to_literal(&self, value: &Value) -> String {
        value_to_mysql_literal(value)
    }

    /// Satisfies the `SqlDialect` trait contract.
    ///
    /// MySQL string literals are produced exclusively by `value_to_literal` /
    /// `mysql_text_literal` (mode-independent hex encoding). This method is
    /// never reached for MySQL because `MysqlDialect::value_to_literal`
    /// overrides the default body that would otherwise call `escape_string`.
    /// No production caller should use this method to construct MySQL literals:
    /// no single inner-quote escaping strategy is safe under both the default
    /// sql_mode and `NO_BACKSLASH_ESCAPES`.
    fn escape_string(&self, s: &str) -> String {
        s.replace('\'', "''")
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }

    fn build_upsert_statement(
        &self,
        schema: Option<&str>,
        table: &str,
        assignments: &[dbflux_core::ColumnAssignment],
        _conflict_columns: &[String],
        update_assignments: &[dbflux_core::ColumnAssignment],
    ) -> Option<String> {
        if assignments.is_empty() {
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

        if update_assignments.is_empty() {
            return Some(format!(
                "INSERT INTO {} ({}) VALUES ({})",
                table, columns, values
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
            "INSERT INTO {} ({}) VALUES ({}) ON DUPLICATE KEY UPDATE {}",
            table, columns, values, update_clause
        ))
    }
}

static MYSQL_DIALECT: MysqlDialect = MysqlDialect;

// =============================================================================
// MySQL Code Generator
// =============================================================================

pub struct MysqlCodeGenerator;

static MYSQL_CODE_GENERATOR: MysqlCodeGenerator = MysqlCodeGenerator;

impl MysqlCodeGenerator {
    fn quote(&self, name: &str) -> String {
        MYSQL_DIALECT.quote_identifier(name)
    }

    fn qualified(&self, schema: Option<&str>, name: &str) -> String {
        MYSQL_DIALECT.qualified_table(schema, name)
    }

    fn quote_list(&self, columns: &[String]) -> String {
        columns
            .iter()
            .map(|column| self.quote(column))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl CodeGenerator for MysqlCodeGenerator {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::CRUD
            | CodeGenCapabilities::INDEXES
            | CodeGenCapabilities::FOREIGN_KEYS
            | CodeGenCapabilities::CREATE_TABLE
            | CodeGenCapabilities::DROP_TABLE
            | CodeGenCapabilities::ALTER_TABLE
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
        // MySQL requires table name for DROP INDEX
        let table = req
            .table_name
            .map(|t| self.qualified(req.schema_name, t))
            .unwrap_or_else(|| "table_name".to_string());
        Some(format!(
            "DROP INDEX {} ON {};",
            self.quote(req.index_name),
            table
        ))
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
            "ALTER TABLE {} DROP FOREIGN KEY {};",
            table,
            self.quote(req.constraint_name)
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

    /// MySQL has one primary key per table and drops it without a name, so the
    /// introspected name (`PRIMARY`) is not needed.
    fn generate_drop_primary_key(
        &self,
        req: &DropPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        let table = self.qualified(req.schema_name, req.table_name);
        Ok(vec![format!("ALTER TABLE {} DROP PRIMARY KEY;", table)])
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
            "ALTER TABLE {} DROP INDEX {};",
            table,
            self.quote(req.constraint_name)
        )])
    }

    /// Needs MySQL 8.0.16+ or MariaDB 10.2.1+; older servers parse and ignore
    /// the clause or fail, and the apply surfaces the server's own error.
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

    /// `DROP CONSTRAINT` needs MySQL 8.0.19+ or MariaDB 10.2.1+.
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

    /// MySQL's `MODIFY COLUMN` redefines the entire column: nullability and
    /// default are reset to MySQL's own defaults (nullable, no default)
    /// whenever they aren't explicitly re-specified alongside a type change.
    /// Callers changing the type must pass the full desired nullable/default
    /// state to avoid silently losing the current one. When only the
    /// default changes, the standalone `ALTER COLUMN ... SET/DROP DEFAULT`
    /// form is used instead, which does not touch type or nullability.
    fn generate_alter_column(&self, req: &AlterColumnRequest) -> Result<Vec<String>, DdlRejection> {
        if let Some(new_type) = req.new_type {
            validate_column_type(new_type, "column type")?;
        }
        if let Some(DefaultSpec::Set(value)) = req.default {
            validate_ddl_fragment(value, "column default")?;
        }

        let table = self.qualified(req.schema_name, req.table_name);
        let column = self.quote(req.column_name);

        if let Some(new_type) = req.new_type {
            let mut sql = format!(
                "ALTER TABLE {} MODIFY COLUMN {} {}",
                table, column, new_type
            );

            if let Some(nullable) = req.nullable {
                sql.push_str(if nullable { " NULL" } else { " NOT NULL" });
            }

            match req.default {
                Some(DefaultSpec::Set(value)) => sql.push_str(&format!(" DEFAULT {}", value)),
                Some(DefaultSpec::Drop) | None => {}
            }

            sql.push(';');
            return Ok(vec![sql]);
        }

        if req.nullable.is_some() {
            return Err(DdlRejection {
                reason: "MySQL requires the column type to change nullability (MODIFY COLUMN needs the full column definition)".to_string(),
                followup: None,
            });
        }

        match req.default {
            Some(DefaultSpec::Drop) => Ok(vec![format!(
                "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT;",
                table, column
            )]),
            Some(DefaultSpec::Set(value)) => Ok(vec![format!(
                "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {};",
                table, column, value
            )]),
            None => Err(DdlRejection {
                reason: "ALTER COLUMN requires at least one of: type, nullable, default"
                    .to_string(),
                followup: None,
            }),
        }
    }
}

// =============================================================================

pub static MYSQL_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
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
                                "mysql://user:pass@localhost:3306/db",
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
                                field_required("port", "Port", FormFieldKind::Number, "3306"),
                                "3306",
                            ),
                            "use_uri",
                        ),
                        when_unchecked(
                            field(
                                "database",
                                "Database",
                                FormFieldKind::Text,
                                "optional - leave empty to browse all",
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
                                field_required("user", "User", FormFieldKind::Text, "root"),
                                "root",
                            ),
                            "use_uri",
                        ),
                        field_password(),
                    ],
                },
            ],
        },
        ssh_tab(),
    ],
});

pub struct MysqlDriver {
    kind: DbKind,
    /// Longest silence a connect tolerates; a field only so tests can shorten it.
    connect_limit: Duration,
}

impl MysqlDriver {
    pub fn new(kind: DbKind) -> Self {
        Self {
            kind,
            connect_limit: time_limits::CONNECT_LIMIT,
        }
    }

    #[cfg(test)]
    fn with_connect_limit(kind: DbKind, connect_limit: Duration) -> Self {
        Self {
            kind,
            connect_limit,
        }
    }
}

impl DbDriver for MysqlDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, preflight)
    }

    fn kind(&self) -> DbKind {
        self.kind
    }

    fn metadata(&self) -> &DriverMetadata {
        match self.kind {
            DbKind::MariaDB => &MARIADB_METADATA,
            _ => &MYSQL_METADATA,
        }
    }

    fn picker_rank(&self) -> u16 {
        match self.kind {
            DbKind::MariaDB => 2,
            _ => 1,
        }
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        match self.kind {
            DbKind::MariaDB => "builtin:mariadb".into(),
            _ => "builtin:mysql".into(),
        }
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let config = extract_mysql_config(&profile.config)?;
        let egress_policy = egress_tls::EgressTlsPolicy::from_profile(profile)?;
        let host_key_pin = egress_tls::host_key_pin_from_profile(profile)?;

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
                config.database.as_deref(),
                password,
                &config.ssl_mode,
                &config.ssl_paths,
                &egress_policy,
                host_key_pin.as_deref(),
            )
        } else {
            self.connect_direct(
                &config.host,
                config.port,
                &config.user,
                config.database.as_deref(),
                password,
                &config.ssl_mode,
                &config.ssl_paths,
                &egress_policy,
            )
        }
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        transport::connect(self, profile, password, transport)
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let conn = self.connect_with_secrets(profile, None, None)?;
        conn.ping()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &MYSQL_FORM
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

        split_mysql_uri_secret(uri)
    }

    fn new_connection_ssl_mode(&self) -> Option<&'static str> {
        Some("PREFERRED")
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

            return Ok(DbConfig::MySQL {
                use_uri: true,
                uri,
                host: String::new(),
                port: 3306,
                user: String::new(),
                database: None,
                ssl_mode: Some("PREFERRED".to_string()),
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

        let database = values.get("database").filter(|s| !s.is_empty()).cloned();

        Ok(DbConfig::MySQL {
            use_uri: false,
            uri: None,
            host,
            port,
            user,
            database,
            ssl_mode: Some("PREFERRED".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let mut values = HashMap::new();

        if let DbConfig::MySQL {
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
            values.insert("uri".to_string(), uri.clone().unwrap_or_default());
            values.insert("host".to_string(), host.clone());
            values.insert("port".to_string(), port.to_string());
            values.insert("user".to_string(), user.clone());
            values.insert("database".to_string(), database.clone().unwrap_or_default());
        }

        values
    }

    fn build_uri(&self, values: &FormValues, password: &str) -> Option<String> {
        let host = values.get("host").map(|s| s.as_str()).unwrap_or("");
        let port = values.get("port").map(|s| s.as_str()).unwrap_or("3306");
        let user = values.get("user").map(|s| s.as_str()).unwrap_or("");
        let database = values.get("database").map(|s| s.as_str()).unwrap_or("");

        let credentials = if !user.is_empty() {
            if !password.is_empty() {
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

        let db_part = if !database.is_empty() {
            format!("/{}", urlencoding::encode(database))
        } else {
            String::new()
        };

        Some(format!(
            "mysql://{}{}:{}{}",
            credentials,
            uri_host(host),
            port,
            db_part
        ))
    }

    fn parse_uri(&self, uri: &str) -> Option<FormValues> {
        let stripped = uri.strip_prefix("mysql://")?;

        let mut values = HashMap::new();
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
        values.insert("port".to_string(), port.unwrap_or("3306").to_string());

        Some(values)
    }
}

struct ExtractedMysqlConfig {
    use_uri: bool,
    uri: Option<String>,
    host: String,
    port: u16,
    user: String,
    database: Option<String>,
    /// MySQL native ssl-mode identifier (e.g. `"PREFERRED"`, `"VERIFY_CA"`). Defaults to `"PREFERRED"` when absent.
    ssl_mode: String,
    ssl_paths: MysqlSslPaths,
    ssh_tunnel: Option<SshTunnelConfig>,
}

/// Filesystem paths for TLS certificate material, populated by the generic
/// connection-manager SSL section (see `SslCertFields` in the driver metadata).
///
/// `root_cert` verifies the server chain for the `VERIFY_CA` / `VERIFY_IDENTITY`
/// modes; `client_cert` + `client_key` present a client identity for mutual TLS.
#[derive(Clone, Default)]
struct MysqlSslPaths {
    root_cert: Option<String>,
    client_cert: Option<String>,
    client_key: Option<String>,
}

/// Map a MySQL column to a canonical SQL type label (e.g. `VARCHAR`,
/// `BIGINT UNSIGNED`, `DECIMAL(10,2)`, `DATETIME`, `ENUM`).
///
/// The raw MySQL protocol type enum (`MYSQL_TYPE_VAR_STRING`, …) is not a
/// user-facing label; mapping it here keeps driver internals out of the UI.
fn mysql_type_to_sql_label(col: &mysql::Column) -> String {
    use mysql::consts::{ColumnFlags, ColumnType as CT};

    let col_type = col.column_type();
    let flags = col.flags();
    let is_unsigned = flags.contains(ColumnFlags::UNSIGNED_FLAG);
    let is_binary = flags.contains(ColumnFlags::BINARY_FLAG);
    let is_enum = flags.contains(ColumnFlags::ENUM_FLAG);
    let is_set = flags.contains(ColumnFlags::SET_FLAG);

    let unsigned_suffix = if is_unsigned { " UNSIGNED" } else { "" };

    match col_type {
        CT::MYSQL_TYPE_TINY => {
            // TINYINT(1) is MySQL's idiomatic boolean; preserve the display width
            // so users can tell it apart from a regular TINYINT.
            if col.column_length() == 1 && !is_unsigned {
                "TINYINT(1)".to_string()
            } else {
                format!("TINYINT{}", unsigned_suffix)
            }
        }
        CT::MYSQL_TYPE_SHORT => format!("SMALLINT{}", unsigned_suffix),
        CT::MYSQL_TYPE_INT24 => format!("MEDIUMINT{}", unsigned_suffix),
        CT::MYSQL_TYPE_LONG => format!("INT{}", unsigned_suffix),
        CT::MYSQL_TYPE_LONGLONG => format!("BIGINT{}", unsigned_suffix),

        CT::MYSQL_TYPE_FLOAT => "FLOAT".to_string(),
        CT::MYSQL_TYPE_DOUBLE => "DOUBLE".to_string(),

        CT::MYSQL_TYPE_DECIMAL | CT::MYSQL_TYPE_NEWDECIMAL => {
            let scale = col.decimals() as u32;
            // column_length encodes the textual width including the sign and the
            // decimal point — subtract them to recover the actual precision.
            let raw_len = col.column_length();
            let overhead = if scale > 0 { 2 } else { 1 };
            let precision = raw_len.saturating_sub(overhead);
            if precision > 0 {
                format!("DECIMAL({},{})", precision, scale)
            } else {
                "DECIMAL".to_string()
            }
        }

        CT::MYSQL_TYPE_DATE => "DATE".to_string(),
        CT::MYSQL_TYPE_TIME | CT::MYSQL_TYPE_TIME2 => "TIME".to_string(),
        CT::MYSQL_TYPE_DATETIME | CT::MYSQL_TYPE_DATETIME2 => "DATETIME".to_string(),
        CT::MYSQL_TYPE_TIMESTAMP | CT::MYSQL_TYPE_TIMESTAMP2 => "TIMESTAMP".to_string(),
        CT::MYSQL_TYPE_YEAR => "YEAR".to_string(),

        CT::MYSQL_TYPE_BIT => "BIT".to_string(),
        CT::MYSQL_TYPE_JSON => "JSON".to_string(),
        CT::MYSQL_TYPE_GEOMETRY => "GEOMETRY".to_string(),
        CT::MYSQL_TYPE_NULL => "NULL".to_string(),
        CT::MYSQL_TYPE_ENUM => "ENUM".to_string(),
        CT::MYSQL_TYPE_SET => "SET".to_string(),

        CT::MYSQL_TYPE_VARCHAR | CT::MYSQL_TYPE_VAR_STRING => {
            if is_enum {
                "ENUM".to_string()
            } else if is_set {
                "SET".to_string()
            } else if is_binary {
                "VARBINARY".to_string()
            } else {
                "VARCHAR".to_string()
            }
        }
        CT::MYSQL_TYPE_STRING => {
            if is_enum {
                "ENUM".to_string()
            } else if is_set {
                "SET".to_string()
            } else if is_binary {
                "BINARY".to_string()
            } else {
                "CHAR".to_string()
            }
        }

        // BLOB family: the protocol uses one enum per size class for both the
        // binary BLOB types and their textual counterparts. The BINARY_FLAG bit
        // disambiguates them.
        CT::MYSQL_TYPE_TINY_BLOB => if is_binary { "TINYBLOB" } else { "TINYTEXT" }.to_string(),
        CT::MYSQL_TYPE_MEDIUM_BLOB => if is_binary {
            "MEDIUMBLOB"
        } else {
            "MEDIUMTEXT"
        }
        .to_string(),
        CT::MYSQL_TYPE_LONG_BLOB => if is_binary { "LONGBLOB" } else { "LONGTEXT" }.to_string(),
        CT::MYSQL_TYPE_BLOB => if is_binary { "BLOB" } else { "TEXT" }.to_string(),

        _ => "UNKNOWN".to_string(),
    }
}

/// Map a MySQL column type to a semantic `ColumnKind`.
fn mysql_type_to_kind(col_type: mysql::consts::ColumnType) -> ColumnKind {
    use mysql::consts::ColumnType as CT;
    match col_type {
        CT::MYSQL_TYPE_TIMESTAMP
        | CT::MYSQL_TYPE_DATETIME
        | CT::MYSQL_TYPE_DATE
        | CT::MYSQL_TYPE_TIMESTAMP2
        | CT::MYSQL_TYPE_DATETIME2 => ColumnKind::Timestamp,

        CT::MYSQL_TYPE_TINY
        | CT::MYSQL_TYPE_SHORT
        | CT::MYSQL_TYPE_LONG
        | CT::MYSQL_TYPE_LONGLONG
        | CT::MYSQL_TYPE_INT24 => ColumnKind::Integer,

        CT::MYSQL_TYPE_FLOAT
        | CT::MYSQL_TYPE_DOUBLE
        | CT::MYSQL_TYPE_DECIMAL
        | CT::MYSQL_TYPE_NEWDECIMAL => ColumnKind::Float,

        CT::MYSQL_TYPE_VARCHAR
        | CT::MYSQL_TYPE_VAR_STRING
        | CT::MYSQL_TYPE_STRING
        | CT::MYSQL_TYPE_BLOB => ColumnKind::Text,

        _ => ColumnKind::Unknown,
    }
}

/// The canonical spelling of a MySQL ssl mode: the one identifier the
/// strict-egress gate and the connection options agree on. The gate has
/// always matched case-insensitively while the option builder matches
/// exactly, so the mode is normalized once, where it enters the driver, and
/// every consumer — the gate, the PREFERRED fallback, the option builder —
/// compares the same value.
fn normalize_mysql_ssl_mode(mode: &str) -> String {
    mode.trim().to_ascii_uppercase()
}

fn extract_mysql_config(config: &DbConfig) -> Result<ExtractedMysqlConfig, DbError> {
    match config {
        DbConfig::MySQL {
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
        } => Ok(ExtractedMysqlConfig {
            use_uri: *use_uri,
            uri: uri.clone(),
            host: host.clone(),
            port: *port,
            user: user.clone(),
            database: database.clone(),
            ssl_mode: normalize_mysql_ssl_mode(ssl_mode.as_deref().unwrap_or("PREFERRED")),
            ssl_paths: MysqlSslPaths {
                root_cert: ssl_root_cert_path.clone(),
                client_cert: ssl_client_cert_path.clone(),
                client_key: ssl_client_key_path.clone(),
            },
            ssh_tunnel: ssh_tunnel.clone(),
        }),
        _ => Err(DbError::InvalidProfile(
            "Expected MySQL configuration".to_string(),
        )),
    }
}

/// Builds MySQL connection options from the given parameters.
///
/// Maps MySQL native ssl-mode identifiers to the appropriate `SslOpts`:
/// - `"DISABLED"` — no TLS
/// - `"PREFERRED"` — TLS preferred, server cert not verified (crate may fall back to plain)
/// - `"REQUIRED"` — TLS required, server cert not verified
/// - `"VERIFY_CA"` — TLS required, verify the server chain but skip hostname validation
/// - `"VERIFY_IDENTITY"` — TLS required, verify both the server chain and the hostname
///
/// For every TLS mode a client identity (mutual TLS) is attached when both a
/// client cert and key are configured. For the verifying modes a custom root
/// certificate replaces the system trust store when one is configured.
#[allow(clippy::too_many_arguments)]
fn build_mysql_opts(
    host: &str,
    port: u16,
    user: &str,
    database: Option<&str>,
    password: Option<&str>,
    ssl_mode: &str,
    ssl_paths: &MysqlSslPaths,
) -> Opts {
    let host = normalize_mysql_tcp_host(host);

    let mut builder = OptsBuilder::new()
        .ip_or_hostname(Some(host))
        .tcp_port(port)
        .prefer_socket(false)
        .user(Some(user))
        .pass(password)
        .connect_attrs(Some(HashMap::from([(
            "program_name".to_string(),
            dbflux_core::client_identity().to_string(),
        )])));

    if let Some(db) = database {
        builder = builder.db_name(Some(db));
    }

    match ssl_mode {
        "DISABLED" => {
            // No SSL — leave ssl_opts unset.
        }
        "PREFERRED" | "REQUIRED" => {
            // TLS without server verification; still present a client identity
            // for mutual TLS when one is configured.
            let ssl_opts = SslOpts::default().with_danger_accept_invalid_certs(true);
            builder = builder.ssl_opts(apply_client_identity(ssl_opts, ssl_paths));
        }
        "VERIFY_CA" => {
            // Verify the server chain against the (optionally custom) CA, but do
            // not require the hostname to match the certificate.
            let ssl_opts = SslOpts::default().with_danger_skip_domain_validation(true);
            let ssl_opts = apply_root_cert(ssl_opts, ssl_paths);
            builder = builder.ssl_opts(apply_client_identity(ssl_opts, ssl_paths));
        }
        "VERIFY_IDENTITY" => {
            // Full validation: verify the server chain and the hostname.
            let ssl_opts = apply_root_cert(SslOpts::default(), ssl_paths);
            builder = builder.ssl_opts(apply_client_identity(ssl_opts, ssl_paths));
        }
        _ => {
            // Unknown mode — TLS that accepts invalid certificates, like PREFERRED's
            // first attempt, but never falling back to plaintext.
            let ssl_opts = SslOpts::default().with_danger_accept_invalid_certs(true);
            builder = builder.ssl_opts(apply_client_identity(ssl_opts, ssl_paths));
        }
    }

    builder.into()
}

fn initial_database_from_opts(opts: &Opts) -> Option<String> {
    opts.get_db_name().map(str::to_owned)
}

/// Attaches a custom root certificate to `ssl_opts` when one is configured,
/// so the verifying SSL modes trust a private CA instead of the system store.
fn apply_root_cert(ssl_opts: SslOpts, ssl_paths: &MysqlSslPaths) -> SslOpts {
    match ssl_paths.root_cert.as_deref().filter(|p| !p.is_empty()) {
        Some(path) => ssl_opts.with_root_cert_path(Some(PathBuf::from(path))),
        None => ssl_opts,
    }
}

/// Attaches a client identity (cert chain + private key) for mutual TLS when
/// both paths are configured; otherwise leaves `ssl_opts` unchanged.
fn apply_client_identity(ssl_opts: SslOpts, ssl_paths: &MysqlSslPaths) -> SslOpts {
    match (
        ssl_paths.client_cert.as_deref().filter(|p| !p.is_empty()),
        ssl_paths.client_key.as_deref().filter(|p| !p.is_empty()),
    ) {
        (Some(cert), Some(key)) => ssl_opts.with_client_identity(Some(ClientIdentity::new(
            PathBuf::from(cert),
            PathBuf::from(key),
        ))),
        _ => ssl_opts,
    }
}

fn normalize_mysql_tcp_host(host: &str) -> &str {
    if host.eq_ignore_ascii_case("localhost") {
        "127.0.0.1"
    } else {
        host
    }
}

/// The strict gate of a connection, without dialling anything.
fn preflight(profile: &ConnectionProfile) -> Result<(), DbError> {
    let config = extract_mysql_config(&profile.config)?;
    let egress_policy = egress_tls::EgressTlsPolicy::from_profile(profile)?;
    if config.use_uri {
        return Err(egress_tls::MysqlStrictRefusal::UriProfilesCarryNoTls {
            host: mysql_uri_host(config.uri.as_deref().unwrap_or("")),
        }
        .into());
    }
    egress_tls::enforce_verified_tls_over_stream(
        &egress_policy,
        &config.ssl_mode,
        &config.host,
        profile.names_an_ssh_tunnel(),
    )
    .map_err(DbError::from)
}

impl MysqlDriver {
    fn connect_with_uri(
        &self,
        base_uri: &str,
        password: Option<&str>,
        egress_policy: &egress_tls::EgressTlsPolicy,
    ) -> Result<Box<dyn Connection>, DbError> {
        // C1': a URI profile cannot configure TLS in this driver, so strict
        // egress refuses it outright rather than connecting in plaintext.
        if egress_policy.strict {
            return Err(egress_tls::MysqlStrictRefusal::UriProfilesCarryNoTls {
                host: mysql_uri_host(base_uri),
            }
            .into());
        }

        let uri = inject_password_into_mysql_uri(base_uri, password);

        let opts = Opts::from_url(&uri).map_err(|e| format_mysql_uri_error(&e, base_uri))?;
        // MySQL connection URIs have no program_name/application_name query key,
        // so the identity attr must be applied unconditionally after parsing.
        let opts: Opts = OptsBuilder::from_opts(opts)
            .connect_attrs(Some(HashMap::from([(
                "program_name".to_string(),
                dbflux_core::client_identity().to_string(),
            )])))
            .into();
        let opts = time_limits::bounded(opts, self.connect_limit);

        let catalog_conn =
            Conn::new(opts.clone()).map_err(|e| format_mysql_uri_connect_error(&e, base_uri))?;
        time_limits::lift_read_timeout(&catalog_conn)?;

        log::info!("[CONNECT] Catalog connection established via URI");

        let mut query_conn =
            Conn::new(opts.clone()).map_err(|e| format_mysql_uri_connect_error(&e, base_uri))?;

        let query_connection_id: u64 = query_conn
            .query_first("SELECT CONNECTION_ID()")
            .map_err(|e| {
                if time_limits::is_timeout(&e) {
                    time_limits::timeout_error(&sanitize_uri(base_uri))
                } else {
                    format_mysql_query_error(&e)
                }
            })?
            .unwrap_or(0);
        time_limits::lift_read_timeout(&query_conn)?;

        log::info!(
            "[CONNECT] Query connection established via URI (id: {})",
            query_connection_id
        );

        let initial_database = initial_database_from_opts(&opts);
        Ok(Box::new(MysqlConnection {
            catalog_conn: Arc::new(Mutex::new(catalog_conn)),
            query_conn: Mutex::new(QueryConnState {
                conn: query_conn,
                current_database: initial_database,
                table_locks_possible: false,
            }),
            ssh_catalog_tunnel: None,
            ssh_query_tunnel: None,
            route: None,
            query_connection_id,
            kill_opts: opts,
            cancelled: Arc::new(AtomicBool::new(false)),
            kind: self.kind,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn connect_direct(
        &self,
        host: &str,
        port: u16,
        user: &str,
        database: Option<&str>,
        password: Option<&str>,
        ssl_mode: &str,
        ssl_paths: &MysqlSslPaths,
        egress_policy: &egress_tls::EgressTlsPolicy,
    ) -> Result<Box<dyn Connection>, DbError> {
        // C1': strict egress requires VERIFY_IDENTITY on a direct connection.
        egress_tls::enforce_verified_tls(egress_policy, ssl_mode, host, false)
            .map_err(DbError::from)?;

        log::info!(
            "Connecting directly to MySQL at {}:{} as {} (database: {:?}, ssl: {})",
            host,
            port,
            user,
            database,
            ssl_mode
        );

        let build = |mode: &str| {
            time_limits::bounded(
                build_mysql_opts(host, port, user, database, password, mode, ssl_paths),
                self.connect_limit,
            )
        };

        // For PREFERRED mode: attempt SSL first, fall back to plain on failure.
        let (opts, catalog_conn) = if ssl_mode == "PREFERRED" {
            let ssl_opts = build("PREFERRED");
            match Conn::new(ssl_opts.clone()) {
                Ok(c) => {
                    log::info!("[SSL] Catalog connection established with SSL (PREFERRED mode)");
                    (ssl_opts, c)
                }
                Err(ssl_err) if !is_tls_negotiation_failure(&ssl_err) => {
                    return Err(format_mysql_error(&ssl_err, host, port));
                }
                Err(ssl_err) => {
                    log::info!(
                        "[SSL] TLS negotiation failed ({}), falling back to non-SSL",
                        ssl_err
                    );
                    let no_ssl_opts = build("DISABLED");
                    let c = Conn::new(no_ssl_opts.clone())
                        .map_err(|e| format_mysql_error(&e, host, port))?;
                    (no_ssl_opts, c)
                }
            }
        } else {
            let opts = build(ssl_mode);
            let c = Conn::new(opts.clone()).map_err(|e| format_mysql_error(&e, host, port))?;
            (opts, c)
        };

        time_limits::lift_read_timeout(&catalog_conn)?;
        log::info!("[CONNECT] Catalog connection established");

        // Create query connection (reusing same opts that worked for catalog)
        let mut query_conn =
            Conn::new(opts.clone()).map_err(|e| format_mysql_error(&e, host, port))?;

        // Get connection ID from query connection for KILL QUERY support
        let query_connection_id: u64 = query_conn
            .query_first("SELECT CONNECTION_ID()")
            .map_err(|e| format_mysql_setup_error(&e, host, port))?
            .unwrap_or(0);
        time_limits::lift_read_timeout(&query_conn)?;

        log::info!(
            "[CONNECT] Query connection established (id: {})",
            query_connection_id
        );

        let initial_database = initial_database_from_opts(&opts);
        Ok(Box::new(MysqlConnection {
            catalog_conn: Arc::new(Mutex::new(catalog_conn)),
            query_conn: Mutex::new(QueryConnState {
                conn: query_conn,
                current_database: initial_database,
                table_locks_possible: false,
            }),
            ssh_catalog_tunnel: None,
            ssh_query_tunnel: None,
            route: None,
            query_connection_id,
            kill_opts: opts,
            cancelled: Arc::new(AtomicBool::new(false)),
            kind: self.kind,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn connect_via_ssh_tunnel(
        &self,
        tunnel_config: &SshTunnelConfig,
        ssh_secret: Option<&str>,
        db_host: &str,
        db_port: u16,
        db_user: &str,
        database: Option<&str>,
        db_password: Option<&str>,
        ssl_mode: &str,
        ssl_paths: &MysqlSslPaths,
        egress_policy: &egress_tls::EgressTlsPolicy,
        host_key_pin: Option<&str>,
    ) -> Result<Box<dyn Connection>, DbError> {
        // C1': strict egress refuses a tunnel unless the bastion-loopback
        // exception was explicitly requested and applies: the client cannot
        // verify the database host through one. Enforced before any tunnel is
        // opened, so a refusal never dials SSH.
        egress_tls::enforce_verified_tls(egress_policy, ssl_mode, db_host, true)
            .map_err(DbError::from)?;

        let total_start = Instant::now();

        log::info!("[SSH] Starting dual tunnels to {}:{}", db_host, db_port);

        // === Tunnel 1: Catalog connection ===
        log::info!("[SSH] Creating catalog tunnel (session 1/2)");
        let OpenedSshTunnel {
            tunnel: tunnel1,
            ssh_host,
        } = dbflux_ssh::open_tunnel_with_host_key_pin(
            tunnel_config,
            ssh_secret,
            db_host,
            db_port,
            host_key_pin,
        )?;
        let local_port1 = tunnel1.local_port();
        log::info!("[SSH] Catalog tunnel on local port {}", local_port1);
        let ssh_catalog_tunnel = Arc::new(std::sync::Mutex::new(tunnel1));

        let build = |local_port: u16, mode: &str| {
            time_limits::bounded(
                build_mysql_opts(
                    "127.0.0.1",
                    local_port,
                    db_user,
                    database,
                    db_password,
                    mode,
                    ssl_paths,
                ),
                self.connect_limit,
            )
        };

        // For PREFERRED mode: attempt SSL first, fall back to plain on failure.
        log::info!("[DB] Connecting catalog via tunnel (ssl: {})", ssl_mode);
        let (working_ssl_mode, catalog_conn) = if ssl_mode == "PREFERRED" {
            let ssl_opts = build(local_port1, "PREFERRED");
            match Conn::new(ssl_opts) {
                Ok(c) => {
                    log::info!("[SSL] Catalog connection established with SSL");
                    ("PREFERRED", c)
                }
                Err(ssl_err) if !is_tls_negotiation_failure(&ssl_err) => {
                    return Err(format_mysql_error(&ssl_err, "127.0.0.1", local_port1));
                }
                Err(ssl_err) => {
                    log::info!(
                        "[SSL] TLS negotiation failed ({}), falling back to non-SSL",
                        ssl_err
                    );
                    let no_ssl_opts = build(local_port1, "DISABLED");
                    let c = Conn::new(no_ssl_opts)
                        .map_err(|e| format_mysql_error(&e, "127.0.0.1", local_port1))?;
                    ("DISABLED", c)
                }
            }
        } else {
            let opts = build(local_port1, ssl_mode);
            let c =
                Conn::new(opts).map_err(|e| format_mysql_error(&e, "127.0.0.1", local_port1))?;
            (ssl_mode, c)
        };
        time_limits::lift_read_timeout(&catalog_conn)?;
        log::info!("[CONNECT] Catalog connection established");

        // === Tunnel 2: Query connection ===
        log::info!("[SSH] Creating query tunnel (session 2/2)");
        let OpenedSshTunnel {
            tunnel: tunnel2, ..
        } = dbflux_ssh::open_tunnel_with_host_key_pin(
            tunnel_config,
            ssh_secret,
            db_host,
            db_port,
            host_key_pin,
        )?;
        let local_port2 = tunnel2.local_port();
        log::info!("[SSH] Query tunnel on local port {}", local_port2);
        let ssh_query_tunnel = Arc::new(std::sync::Mutex::new(tunnel2));

        // Create query connection using the SSL mode that worked for catalog.
        let query_opts = build(local_port2, working_ssl_mode);
        let mut query_conn = Conn::new(query_opts.clone())
            .map_err(|e| format_mysql_error(&e, "127.0.0.1", local_port2))?;

        // Get connection ID for KILL QUERY support
        let query_connection_id: u64 = query_conn
            .query_first("SELECT CONNECTION_ID()")
            .map_err(|e| format_mysql_setup_error(&e, "127.0.0.1", local_port2))?
            .unwrap_or(0);
        time_limits::lift_read_timeout(&query_conn)?;

        log::info!(
            "[CONNECT] Query connection established (id: {})",
            query_connection_id
        );

        log::info!(
            "[CONNECT] Total connection time: {:.2}ms ({}:{} via SSH {})",
            total_start.elapsed().as_secs_f64() * 1000.0,
            db_host,
            db_port,
            ssh_host
        );

        let initial_database = initial_database_from_opts(&query_opts);
        Ok(Box::new(MysqlConnection {
            catalog_conn: Arc::new(Mutex::new(catalog_conn)),
            query_conn: Mutex::new(QueryConnState {
                conn: query_conn,
                current_database: initial_database,
                table_locks_possible: false,
            }),
            ssh_catalog_tunnel: Some(ssh_catalog_tunnel),
            ssh_query_tunnel: Some(ssh_query_tunnel),
            route: None,
            query_connection_id,
            kill_opts: query_opts, // Use query tunnel's opts for KILL
            cancelled: Arc::new(AtomicBool::new(false)),
            kind: self.kind,
        }))
    }
}

pub struct MysqlErrorFormatter;

impl MysqlErrorFormatter {
    fn format_mysql_error(e: &mysql::Error) -> FormattedError {
        match e {
            mysql::Error::MySqlError(mysql_err) => {
                FormattedError::new(&mysql_err.message).with_code(mysql_err.code.to_string())
            }
            _ => FormattedError::new(e.to_string()),
        }
    }

    fn format_connection_message(source: &str, host: &str, port: u16) -> String {
        if source.contains("Connection refused") {
            format!("Connection refused at {}:{}. Is MySQL running?", host, port)
        } else if source.contains("Access denied") {
            format!(
                "Access denied at {}:{}.
MySQL says: {}

If you are using SSM, verify the tunnel target host/port and that the DB user is valid for that target.",
                host, port, source
            )
        } else if source.contains("Unknown database") {
            "Database does not exist.".to_string()
        } else if source.contains("caching_sha2_password")
            || source.contains("Authentication requires secure connection")
        {
            "Authentication failed. MySQL 8+ requires SSL for initial authentication \
             with caching_sha2_password. Try changing SSL mode to 'Require' or 'Prefer'."
                .to_string()
        } else {
            source.to_string()
        }
    }
}

impl QueryErrorFormatter for MysqlErrorFormatter {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        if let Some(mysql_err) = error.downcast_ref::<mysql::Error>() {
            Self::format_mysql_error(mysql_err)
        } else {
            FormattedError::new(error.to_string())
        }
    }
}

impl ConnectionErrorFormatter for MysqlErrorFormatter {
    fn format_connection_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        host: &str,
        port: u16,
    ) -> FormattedError {
        let source = error.to_string();
        let message = Self::format_connection_message(&source, host, port);
        FormattedError::new(message)
    }

    fn format_uri_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        sanitized_uri: &str,
    ) -> FormattedError {
        let source = error.to_string();

        let message = if source.contains("Access denied") {
            "Authentication failed. Check your username and password in the URI.".to_string()
        } else if source.contains("Unknown database") {
            format!("Database does not exist: {}", source)
        } else if source.contains("invalid connection string")
            || source.contains("InvalidParamsError")
            || source.contains("UrlError")
        {
            format!("Invalid connection URI format: {}", sanitized_uri)
        } else {
            format!("Connection error with URI {}: {}", sanitized_uri, source)
        };

        FormattedError::new(message)
    }
}

static MYSQL_ERROR_FORMATTER: MysqlErrorFormatter = MysqlErrorFormatter;

fn format_mysql_error(e: &mysql::Error, host: &str, port: u16) -> DbError {
    if time_limits::is_timeout(e) {
        return time_limits::timeout_error(&format!("MySQL at {host}:{port}"));
    }
    let formatted = MYSQL_ERROR_FORMATTER.format_connection_error(e, host, port);
    formatted.into_connection_error()
}

/// For the queries a connect runs: a timeout there is a failed connect.
fn format_mysql_setup_error(e: &mysql::Error, host: &str, port: u16) -> DbError {
    if time_limits::is_timeout(e) {
        format_mysql_error(e, host, port)
    } else {
        format_mysql_query_error(e)
    }
}

fn format_mysql_uri_connect_error(e: &mysql::Error, uri: &str) -> DbError {
    if time_limits::is_timeout(e) {
        time_limits::timeout_error(&sanitize_uri(uri))
    } else {
        format_mysql_uri_error(e, uri)
    }
}

pub(crate) fn format_mysql_query_error(e: &mysql::Error) -> DbError {
    let formatted = MysqlErrorFormatter::format_mysql_error(e);
    let message = formatted.to_display_string();
    log::error!("MySQL query failed: {}", message);
    formatted.into_query_error()
}

fn format_mysql_uri_error<E: std::fmt::Display>(e: &E, uri: &str) -> DbError {
    let sanitized = sanitize_uri(uri);
    let source = e.to_string();

    let message = if source.contains("Access denied") {
        "Authentication failed. Check your username and password in the URI.".to_string()
    } else if source.contains("Unknown database") {
        format!("Database does not exist: {}", source)
    } else if source.contains("invalid connection string")
        || source.contains("InvalidParamsError")
        || source.contains("UrlError")
    {
        format!("Invalid connection URI format: {}", sanitized)
    } else {
        format!("Connection error with URI {}: {}", sanitized, source)
    };

    log::error!("MySQL URI connection failed: {}", message);
    DbError::connection_failed(message)
}

fn split_mysql_uri_secret(uri: &str) -> FieldExportTransform {
    if !uri.starts_with("mysql://") {
        return FieldExportTransform::None;
    }

    let prefix = "mysql://";
    let rest = &uri[prefix.len()..];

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

/// The host a mysql URI names, for error messages: the authority between
/// the credentials and the path. Best effort — an unusual URI yields the
/// empty string and the connect itself reports the real parse failure.
fn mysql_uri_host(uri: &str) -> String {
    let Some(rest) = uri.strip_prefix("mysql://") else {
        return String::new();
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let host_part = match authority.rfind('@') {
        Some(at) => &authority[at + 1..],
        None => authority,
    };
    let (host, _) = split_uri_host_port(host_part);
    host.to_string()
}

fn inject_password_into_mysql_uri(base_uri: &str, password: Option<&str>) -> String {
    let password = match password {
        Some(p) if !p.is_empty() => p,
        _ => return base_uri.to_string(),
    };

    if !base_uri.starts_with("mysql://") {
        return base_uri.to_string();
    }

    let rest = &base_uri[8..];
    let prefix = "mysql://";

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

/// State for the query connection, bundled in a single mutex to avoid deadlocks.
struct QueryConnState {
    conn: Conn,
    current_database: Option<String>,
    /// Whether a statement this driver ran may have left `LOCK TABLES` (or a
    /// global read lock) held on the session. See [`table_locks_after`].
    table_locks_possible: bool,
}

pub struct MysqlConnection {
    /// Connection for catalog/schema operations (schema browsing, table details).
    catalog_conn: Arc<Mutex<Conn>>,

    /// Connection for query execution (editor queries, table browser).
    query_conn: Mutex<QueryConnState>,

    /// SSH tunnel for catalog connection (kept alive while connection exists).
    #[allow(dead_code)]
    ssh_catalog_tunnel: Option<Arc<std::sync::Mutex<SshTunnel>>>,

    /// SSH tunnel for query connection (kept alive while connection exists).
    #[allow(dead_code)]
    ssh_query_tunnel: Option<Arc<std::sync::Mutex<SshTunnel>>>,

    /// The provided-stream route the sessions were made over, when they were:
    /// the session a `KILL QUERY` is sent on is opened through it, and it
    /// keeps the hop alive.
    route: Option<transport::StreamRoute>,

    /// Connection ID of the query connection (for KILL QUERY).
    query_connection_id: u64,

    kill_opts: Opts,
    cancelled: Arc<AtomicBool>,
    kind: DbKind,
}

struct MysqlCancelHandle {
    route: Option<transport::StreamRoute>,
    kill_opts: Opts,
    query_connection_id: u64,
    cancelled: Arc<AtomicBool>,
}

impl QueryCancelHandle for MysqlCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);

        // Open a separate connection to send KILL QUERY
        let mut kill_conn = match &self.route {
            // A session made over a provided stream is cancelled over one too:
            // the hop is the only way to the server, and no direct socket may
            // open.
            Some(route) => route.open(self.kill_opts.clone()).map_err(|e| {
                DbError::query_failed(format!("Failed to open kill connection: {}", e))
            })?,
            None => Conn::new(self.kill_opts.clone()).map_err(|e| {
                DbError::query_failed(format!("Failed to open kill connection: {}", e))
            })?,
        };

        // Try KILL QUERY first (just cancels the query)
        let kill_query = format!("KILL QUERY {}", self.query_connection_id);
        match kill_conn.query_drop(&kill_query) {
            Ok(_) => {
                log::info!(
                    "[CANCEL] KILL QUERY {} sent successfully",
                    self.query_connection_id
                );
                Ok(())
            }
            Err(e) => {
                // If KILL QUERY fails (e.g., no permission), try KILL (kills whole connection)
                log::warn!("[CANCEL] KILL QUERY failed ({}), trying KILL...", e);
                let kill_conn_cmd = format!("KILL {}", self.query_connection_id);
                kill_conn.query_drop(&kill_conn_cmd).map_err(|e2| {
                    log::error!("[CANCEL] Both KILL QUERY and KILL failed: {}", e2);
                    DbError::query_failed(format!(
                        "Permission denied to cancel query. KILL QUERY: {}, KILL: {}",
                        e, e2
                    ))
                })
            }
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

fn mysql_code_generators() -> Vec<CodeGeneratorInfo> {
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

fn plan_mysql_table_browse(
    request: &dbflux_core::TableBrowseRequest,
) -> Result<SemanticPlan, DbError> {
    let sql = if let Some(filter) = request.semantic_filter.as_ref() {
        let mut sql = format!(
            "SELECT {} FROM {}",
            request.select_list_with(&MYSQL_DIALECT),
            request.table.quoted_with(&MYSQL_DIALECT)
        );
        let where_clause = render_semantic_filter_sql(filter, &MYSQL_DIALECT)?;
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
                        column.column.quoted_with(&MYSQL_DIALECT),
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
        request.build_sql_with(&MYSQL_DIALECT)
    };

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql)
            .with_database(request.table.schema.clone()),
    ))
}

fn plan_mysql_table_count(
    request: &dbflux_core::TableCountRequest,
) -> Result<SemanticPlan, DbError> {
    let quoted_table = request.table.quoted_with(&MYSQL_DIALECT);
    let sql = if let Some(filter) = request.semantic_filter.as_ref() {
        let where_clause = render_semantic_filter_sql(filter, &MYSQL_DIALECT)?;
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
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql)
            .with_database(request.table.schema.clone()),
    ))
}

fn plan_mysql_aggregate(request: &dbflux_core::AggregateRequest) -> Result<SemanticPlan, DbError> {
    let sql = request.build_sql_with(&MYSQL_DIALECT)?;

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::Sql, sql)
            .with_database(request.target_database.clone()),
    ))
}

fn plan_mysql_explain(request: &ExplainRequest) -> SemanticPlan {
    let query = request.query.clone().unwrap_or_else(|| {
        format!(
            "SELECT * FROM {} LIMIT 100",
            request.table.quoted_with(&MYSQL_DIALECT)
        )
    });

    SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(
            QueryLanguage::Sql,
            format!("EXPLAIN FORMAT=JSON {}", query),
        )
        .with_database(request.table.schema.clone()),
    )
}

fn plan_mysql_describe(request: &DescribeRequest) -> SemanticPlan {
    SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(
            QueryLanguage::Sql,
            format!("DESCRIBE {}", request.table.quoted_with(&MYSQL_DIALECT)),
        )
        .with_database(request.table.schema.clone()),
    )
}

fn plan_mysql_mutation(mutation: &dbflux_core::MutationRequest) -> Result<SemanticPlan, DbError> {
    static GENERATOR: SqlMutationGenerator = SqlMutationGenerator::new(&MYSQL_DIALECT);

    GENERATOR.plan_mutation(mutation).ok_or_else(|| {
        DbError::NotSupported("MySQL semantic planning does not support this mutation".into())
    })
}

fn plan_mysql_semantic_request(request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
    match request {
        SemanticRequest::TableBrowse(request) => plan_mysql_table_browse(request),
        SemanticRequest::TableCount(request) => plan_mysql_table_count(request),
        SemanticRequest::Aggregate(request) => plan_mysql_aggregate(request),
        SemanticRequest::Explain(request) => Ok(plan_mysql_explain(request)),
        SemanticRequest::Describe(request) => Ok(plan_mysql_describe(request)),
        SemanticRequest::Mutation(mutation) => plan_mysql_mutation(mutation),
        _ => Err(DbError::NotSupported(
            "MySQL semantic planning does not support this request".into(),
        )),
    }
}

/// SQL that reads back the row an INSERT just wrote, or `None` when there is no
/// reliable way to find it.
///
/// An expression cell (`NOW()`, `UUID()`) has no literal to match the row by,
/// and the generated value is unknown, so an insert that carries one is not
/// read back at all instead of matching the wrong row or none. The same holds
/// when the server generated an id, because the AUTO_INCREMENT column is not
/// known here.
fn insert_readback_sql(
    builder: &SqlQueryBuilder,
    insert: &RowInsert,
    last_insert_id: u64,
) -> Option<String> {
    if insert.assignments.iter().any(|a| a.is_expression()) {
        return None;
    }

    // The generated id belongs to the AUTO_INCREMENT column, which the statement
    // may not assign, so no assigned column can be matched against it.
    if last_insert_id > 0 {
        return None;
    }

    let (columns, values): (Vec<String>, Vec<Value>) = insert
        .assignments
        .iter()
        .map(|a| (a.name.clone(), a.value.clone()))
        .unzip();
    let identity = RecordIdentity::composite(columns, values);
    builder.build_select_by_identity(insert.schema.as_deref(), &insert.table, &identity)
}

impl Connection for MysqlConnection {
    fn metadata(&self) -> &DriverMetadata {
        match self.kind {
            DbKind::MariaDB => &MARIADB_METADATA,
            _ => &MYSQL_METADATA,
        }
    }

    fn language_service(&self) -> &dyn dbflux_core::LanguageService {
        // MySQL and MariaDB have DCL constructs that the shared tree-sitter-sequel
        // parser doesn't recognise (CREATE USER 'u'@'h' IDENTIFIED BY '...',
        // GRANT ALL PRIVILEGES ON db.* TO 'u'@'h', FLUSH PRIVILEGES, etc.).
        // Returning the MySQL-aware service suppresses the noisy parse diagnostics
        // while keeping dangerous-query detection intact.
        &crate::language_service::MySqlLanguageService
    }

    fn ping(&self) -> Result<(), DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        conn.query_drop("SELECT 1")
            .map_err(|e| format_mysql_query_error(&e))
    }

    fn probe_write_privilege(&self) -> dbflux_core::WritePrivilege {
        let mut conn = match self.catalog_conn.lock() {
            Ok(conn) => conn,
            Err(_) => return dbflux_core::WritePrivilege::Unknown,
        };

        // `read_only` is a global-only variable readable through the session
        // scope on both MySQL and MariaDB. `super_read_only` only exists on
        // MySQL, so it is queried separately: a MariaDB server errors on an
        // unknown system variable, and that error must not sink the whole
        // probe into `Unknown` when `read_only` was read successfully.
        let read_only = match conn.query_first::<i64, _>("SELECT @@read_only") {
            Ok(Some(value)) => value != 0,
            _ => return dbflux_core::WritePrivilege::Unknown,
        };

        let super_read_only = match conn.query_first::<i64, _>("SELECT @@super_read_only") {
            Ok(Some(value)) => Some(value != 0),
            _ => None,
        };

        let grants: Vec<String> = conn.query("SHOW GRANTS").unwrap_or_default();

        resolve_write_privilege(read_only, super_read_only, &grants)
    }

    fn diagnose_tls(
        &self,
    ) -> Result<dbflux_core::DiagnosticProbe<dbflux_core::TlsObservation>, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        crate::diagnostics::diagnose_tls(&mut conn)
    }

    fn diagnose_privileges(
        &self,
    ) -> Result<dbflux_core::DiagnosticProbe<dbflux_core::PrivilegeObservation>, DbError> {
        let user = {
            let mut conn = self
                .catalog_conn
                .lock()
                .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

            crate::diagnostics::current_user(&mut conn)?
        };

        // `SHOW GRANTS` is only used for the write answer; reading limitations
        // out of grant text is not reliable across MySQL and MariaDB, so the
        // limitations stay empty rather than guessed.
        let write = self.probe_write_privilege();

        Ok(dbflux_core::DiagnosticProbe::Supported(
            dbflux_core::PrivilegeObservation {
                user,
                write,
                limitations: Vec::new(),
            },
        ))
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn set_referential_integrity(&self, enabled: bool) -> Result<(), DbError> {
        let value = if enabled { 1 } else { 0 };
        // FOREIGN_KEY_CHECKS is session-scoped, so it must be set on the same
        // session that runs the data-loading INSERTs (query_conn) — not the
        // separate catalog/metadata session — or the toggle has no effect.
        let mut state = self
            .query_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        state
            .conn
            .query_drop(format!("SET FOREIGN_KEY_CHECKS = {value}"))
            .map_err(|e| format_mysql_query_error(&e))
    }

    fn instance_catalog(&self) -> Option<Box<dyn InstanceCatalog>> {
        let mut conn = self.catalog_conn.lock().ok()?;
        let ps_available =
            crate::instance_catalog::MysqlInstanceCatalog::probe_performance_schema(&mut conn);
        let process_privilege =
            crate::instance_catalog::MysqlInstanceCatalog::probe_process_privilege(&mut conn);
        let connection_admin =
            crate::instance_catalog::MysqlInstanceCatalog::probe_connection_admin(&mut conn);

        Some(Box::new(
            crate::instance_catalog::MysqlInstanceCatalog::new_probed(
                Arc::clone(&self.catalog_conn),
                ps_available,
                process_privilege,
                connection_admin,
            ),
        ))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        // Execution-safety preflight: reject requests this driver cannot honor
        // before any SQL reaches the server, so a rejection never carries side
        // effects. A requested statement deadline cannot be honored safely yet
        // (max_execution_time applies to SELECT only; no watchdog and no
        // session-level SET), and a bounded request cannot reach the
        // instance-catalog dispatch paths, which run whole buffered catalog
        // queries with no cap seam.
        if req.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "MySQL/MariaDB: the requested statement timeout cannot be honored safely by this driver; the request was rejected before execution".to_string(),
            ));
        }
        if req.limit.is_some()
            && let Some(source) = req
                .execution_context
                .as_ref()
                .and_then(|ctx| ctx.source.as_ref())
        {
            match source {
                ExecutionSourceContext::InstanceMetricQuery { .. } => {
                    return Err(DbError::NotSupported(
                        "MySQL/MariaDB: a row limit cannot be applied to an instance metric query; the request was rejected before execution".to_string(),
                    ));
                }
                ExecutionSourceContext::InstanceInspectorQuery { .. } => {
                    return Err(DbError::NotSupported(
                        "MySQL/MariaDB: a row limit cannot be applied to an instance inspector query; the request was rejected before execution".to_string(),
                    ));
                }
                _ => {}
            }
        }

        req.refuse_read_only_for_instance_catalog("MySQL/MariaDB")?;
        if req.read_only.is_required() {
            ensure_read_only_statements(&QueryLanguage::Sql.split_statements(&req.sql))?;
        }

        self.cancelled.store(false, Ordering::SeqCst);

        if let Some(source) = req
            .execution_context
            .as_ref()
            .and_then(|ctx| ctx.source.as_ref())
        {
            match source {
                ExecutionSourceContext::InstanceMetricQuery { metric_id, .. } => {
                    let mut conn = self.query_conn.lock().map_err(|_| {
                        DbError::QueryFailed("mysql conn mutex poisoned".to_string().into())
                    })?;
                    return crate::instance_catalog::dispatch_metric_series(
                        &mut conn.conn,
                        metric_id,
                    );
                }
                ExecutionSourceContext::InstanceInspectorQuery { metric_id } => {
                    let mut conn = self.query_conn.lock().map_err(|_| {
                        DbError::QueryFailed("mysql conn mutex poisoned".to_string().into())
                    })?;
                    return crate::instance_catalog::dispatch_inspector_snapshot(
                        &mut conn.conn,
                        metric_id,
                    );
                }
                _ => {}
            }
        }

        let start = Instant::now();

        let sql_preview = dbflux_core::truncate_string_safe(&req.sql, 80);
        log::debug!("[QUERY] Executing: {}", sql_preview.replace('\n', " "));

        let mut state = match self.query_conn.lock() {
            Ok(guard) => guard,
            Err(poison_err) => {
                log::warn!("[CLEANUP] Recovering from poisoned mutex");
                poison_err.into_inner()
            }
        };

        // Switch database if needed (USE statement)
        if let Some(ref db) = req.database
            && state.current_database.as_ref() != Some(db)
        {
            log::debug!("[USE] Switching to database: {}", db);
            let use_statement = use_database_statement(db)?;
            state
                .conn
                .query_drop(use_statement)
                .map_err(|e| DbError::query_failed(format!("USE database failed: {}", e)))?;
            state.current_database = Some(db.clone());
        }

        let statements = QueryLanguage::Sql.split_statements(&req.sql);

        if req.read_only.is_required() {
            if state.table_locks_possible {
                return Err(DbError::NotSupported(
                    "MySQL/MariaDB: read-only execution cannot run while this session may hold LOCK TABLES locks, which START TRANSACTION would release; run UNLOCK TABLES first. The request was rejected before execution".to_string(),
                ));
            }

            return mysql_execute_read_only(
                &mut state.conn,
                &req.sql,
                &statements,
                start,
                &self.cancelled,
                req.limit,
            );
        }

        let in_transaction_before = if statements
            .iter()
            .any(|statement| may_open_transaction(statement))
        {
            probe_in_transaction(&mut state.conn)
        } else {
            None
        };

        let result = if statements.len() > 1 {
            mysql_execute_script(
                &mut state.conn,
                &statements,
                start,
                &self.cancelled,
                req.limit,
            )
        } else {
            mysql_execute_request(&mut state.conn, &req.sql, start, &self.cancelled, req.limit)
        };

        state.table_locks_possible =
            table_locks_after(state.table_locks_possible, &statements, result.is_ok());

        result.map_err(|error| {
            settle_failed_transaction(&mut state.conn, in_transaction_before, error)
        })
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        let handle = MysqlCancelHandle {
            route: self.route.clone(),
            kill_opts: self.kill_opts.clone(),
            query_connection_id: self.query_connection_id,
            cancelled: self.cancelled.clone(),
        };
        handle.cancel()
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(MysqlCancelHandle {
            route: self.route.clone(),
            kill_opts: self.kill_opts.clone(),
            query_connection_id: self.query_connection_id,
            cancelled: self.cancelled.clone(),
        })
    }

    fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
        self.cancel_active()
    }

    fn schema_snapshot_authority(&self) -> dbflux_core::SchemaSnapshotAuthority {
        dbflux_core::SchemaSnapshotAuthority::EnumerationOnly
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let databases = self.list_databases()?;
        log::debug!("[SCHEMA] Found {} databases", databases.len());

        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database: None,
            schemas: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
        }))
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        log::debug!("[SCHEMA] Fetching schema for database: {}", database);

        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        // Fetch tables (shallow - without columns/indexes)
        let tables = fetch_tables_shallow(&mut conn, database)?;
        log::debug!("[SCHEMA] Found {} tables in {}", tables.len(), database);

        // Fetch views
        let views = fetch_views(&mut conn, database)?;
        log::debug!("[SCHEMA] Found {} views in {}", views.len(), database);

        Ok(DbSchemaInfo {
            name: database.to_string(),
            tables,
            views,
            custom_types: None,
        })
    }

    fn table_details(
        &self,
        database: &str,
        _schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        log::info!(
            "[SCHEMA] Fetching details for table: {}.{}",
            database,
            table
        );

        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let columns = fetch_columns(&mut conn, database, table)?;
        let indexes = fetch_indexes(&mut conn, database, table)?;
        let foreign_keys = fetch_foreign_keys(&mut conn, database, table)?;
        let constraints = fetch_constraints(&mut conn, database, table)?;
        let pseudo_columns = rowid_pseudo_columns(self.kind, &columns, &indexes);

        log::info!(
            "[SCHEMA] Table {}.{}: {} columns, {} indexes, {} FKs, {} constraints",
            database,
            table,
            columns.len(),
            indexes.len(),
            foreign_keys.len(),
            constraints.len()
        );

        Ok(TableInfo {
            name: table.to_string(),
            schema: Some(database.to_string()),
            columns: Some(columns),
            indexes: Some(IndexData::Relational(indexes)),
            foreign_keys: Some(foreign_keys),
            constraints: Some(constraints),
            sample_fields: None,
            presentation: dbflux_core::CollectionPresentation::DataGrid,
            child_items: None,
            storage_hints: None,
            pseudo_columns,
        })
    }

    fn view_details(
        &self,
        database: &str,
        _schema: Option<&str>,
        view: &str,
    ) -> Result<ViewInfo, DbError> {
        log::debug!("[SCHEMA] Fetching details for view: {}.{}", database, view);

        // Views don't have columns/indexes in our model, just return basic info
        Ok(ViewInfo {
            name: view.to_string(),
            schema: Some(database.to_string()),
        })
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let databases: Vec<String> = conn
            .query("SHOW DATABASES")
            .map_err(|e| format_mysql_query_error(&e))?;

        Ok(databases
            .into_iter()
            .filter(|db| {
                db != "information_schema"
                    && db != "mysql"
                    && db != "performance_schema"
                    && db != "sys"
            })
            .map(|name| DatabaseInfo {
                name,
                is_current: false,
            })
            .collect())
    }

    fn kind(&self) -> DbKind {
        self.kind
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::LazyPerDatabase
    }

    fn fetch_row_by_pk(
        &self,
        database: &str,
        _schema: &str,
        table: &str,
        pk_column: &str,
        pk_value: &dbflux_core::Value,
    ) -> Result<Option<std::collections::HashMap<String, dbflux_core::Value>>, dbflux_core::DbError>
    {
        let pk_literal = MYSQL_DIALECT.value_to_literal(pk_value);
        let sql = format!(
            "SELECT * FROM {}.{} WHERE {} = {} LIMIT 1",
            MYSQL_DIALECT.quote_identifier(database),
            MYSQL_DIALECT.quote_identifier(table),
            MYSQL_DIALECT.quote_identifier(pk_column),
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
        database: &str,
        _schema: &str,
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
                .map(|column| MYSQL_DIALECT.quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", "),
            _ => "*".to_string(),
        };

        let mut rows = Vec::with_capacity(values.len());
        for chunk in values.chunks(100) {
            let literals = chunk
                .iter()
                .map(|value| MYSQL_DIALECT.value_to_literal(value))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "SELECT {} FROM {}.{} WHERE {} IN ({})",
                select_list,
                MYSQL_DIALECT.quote_identifier(database),
                MYSQL_DIALECT.quote_identifier(table),
                MYSQL_DIALECT.quote_identifier(pk_column),
                literals,
            );

            let result = self.execute(&dbflux_core::QueryRequest::new(sql))?;
            let columns = result.columns;
            for row in result.rows {
                rows.push(
                    columns
                        .iter()
                        .zip(row)
                        .map(|(col, val)| (col.name.clone(), val))
                        .collect(),
                );
            }
        }

        Ok(rows)
    }

    fn fetch_dependents(
        &self,
        database: &str,
        _schema: Option<&str>,
        table: &str,
    ) -> Result<Vec<dbflux_core::RelationRef>, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        fetch_dependents(&mut conn, database, table)
    }

    fn referenced_tables(&self, query: &str) -> Option<Vec<dbflux_core::QueryTableRef>> {
        Some(dbflux_core::extract_referenced_tables(query))
    }

    fn code_generators(&self) -> Vec<CodeGeneratorInfo> {
        mysql_code_generators()
    }

    fn generate_code(&self, generator_id: &str, table: &TableInfo) -> Result<String, DbError> {
        match generator_id {
            "select_star" => Ok(generate_select_star(&MYSQL_DIALECT, table, 100)),
            "insert" => Ok(generate_insert_template(&MYSQL_DIALECT, table)),
            "update" => Ok(generate_update_template(&MYSQL_DIALECT, table)),
            "delete" => Ok(generate_delete_template(&MYSQL_DIALECT, table)),
            // MySQL uses SHOW CREATE TABLE to get accurate DDL from server
            "create_table" => self.mysql_generate_create_table(table),
            "truncate" => Ok(generate_truncate(&MYSQL_DIALECT, table)),
            "drop_table" => Ok(generate_drop_table(&MYSQL_DIALECT, table)),
            _ => Err(DbError::NotSupported(format!(
                "Unknown generator: {}",
                generator_id
            ))),
        }
    }

    fn generate_code_with_creation_metadata(
        &self,
        generator_id: &str,
        table: &TableInfo,
        creation_metadata: Option<&dbflux_core::TableCreationMetadata>,
    ) -> Result<String, DbError> {
        match (
            generator_id,
            declared_table::CreateTableSource::from_metadata(creation_metadata),
        ) {
            ("create_table", declared_table::CreateTableSource::Declared(metadata)) => {
                declared_table::declared_create_table_ddl(table, metadata)
            }
            // This driver does not advertise foreign keys declared on create, so
            // a changeset adds each one in a statement of its own.
            ("create_table", declared_table::CreateTableSource::LiveShowCreateTable) => self
                .generate_code(generator_id, table)
                .map(|sql| declared_table::without_foreign_keys(&sql)),
            _ => self.generate_code(generator_id, table),
        }
    }

    fn set_active_database(&self, database: Option<&str>) -> Result<(), DbError> {
        let mut state = self
            .query_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        // Skip if already on the same database
        if state.current_database.as_deref() == database {
            return Ok(());
        }

        if let Some(db) = database {
            log::info!("[USE] Switching to database: {}", db);
            let use_statement = use_database_statement(db)?;
            state
                .conn
                .query_drop(use_statement)
                .map_err(|e| DbError::query_failed(format!("USE database failed: {}", e)))?;
        }

        state.current_database = database.map(|s| s.to_string());
        Ok(())
    }

    fn active_database(&self) -> Option<String> {
        self.query_conn
            .lock()
            .ok()
            .and_then(|state| state.current_database.clone())
    }

    fn schema_features(&self) -> SchemaFeatures {
        SchemaFeatures::FOREIGN_KEYS
            | SchemaFeatures::CHECK_CONSTRAINTS
            | SchemaFeatures::UNIQUE_CONSTRAINTS
            | SchemaFeatures::FUNCTIONS
    }

    fn schema_indexes(
        &self,
        database: &str,
        _schema: Option<&str>,
    ) -> Result<Vec<SchemaIndexInfo>, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        fetch_schema_indexes(&mut conn, database)
    }

    fn schema_foreign_keys(
        &self,
        database: &str,
        _schema: Option<&str>,
    ) -> Result<Vec<SchemaForeignKeyInfo>, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        fetch_schema_foreign_keys(&mut conn, database)
    }

    fn schema_routines(
        &self,
        database: &str,
        _schema: Option<&str>,
    ) -> Result<Vec<RoutineInfo>, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        fetch_schema_routines(&mut conn, database)
    }

    fn routine_definition(
        &self,
        _database: &str,
        schema: &str,
        specific_name: &str,
    ) -> Result<String, DbError> {
        // specific_name in MySQL equals the routine name (no overloading).
        // Look up ROUTINE_TYPE first so we can choose the correct SHOW CREATE statement.
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let type_rows: Vec<mysql::Row> = conn
            .exec(
                r"SELECT ROUTINE_TYPE FROM information_schema.ROUTINES
                  WHERE ROUTINE_SCHEMA = ? AND SPECIFIC_NAME = ?",
                (schema, specific_name),
            )
            .map_err(|e| format_mysql_query_error(&e))?;

        let routine_type: Option<String> =
            type_rows.first().and_then(|row| row.get("ROUTINE_TYPE"));

        let Some(routine_type) = routine_type else {
            return Ok(routine_not_found_note(schema, specific_name));
        };

        let show_sql = show_create_routine_statement(&routine_type, schema, specific_name);

        let def_rows: Vec<mysql::Row> = conn
            .query(&show_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        if let Some(row) = def_rows.first() {
            // SHOW CREATE FUNCTION returns: Function, sql_mode, Create Function, ...
            // SHOW CREATE PROCEDURE returns: Procedure, sql_mode, Create Procedure, ...
            let col_name = if routine_type == "FUNCTION" {
                "Create Function"
            } else {
                "Create Procedure"
            };

            let definition: Option<String> = row.get_opt(col_name).and_then(|r| r.ok());

            match definition {
                Some(def) => Ok(def),
                None => Ok(format!(
                    "-- Definition for {} could not be retrieved (insufficient privileges?).\n",
                    comment_identifier(specific_name)
                )),
            }
        } else {
            Ok(routine_not_found_note(schema, specific_name))
        }
    }

    fn update_row(&self, patch: &RowPatch) -> Result<CrudResult, DbError> {
        if !patch.identity.is_valid() {
            return Err(DbError::query_failed(
                "Cannot update row: invalid row identity (missing primary key)".to_string(),
            ));
        }

        if !patch.has_changes() {
            return Err(DbError::query_failed("No changes to save".to_string()));
        }

        let builder = SqlQueryBuilder::new(&MYSQL_DIALECT);

        let update_sql = builder
            .build_update(patch, false)
            .ok_or_else(|| DbError::query_failed("Failed to build UPDATE query".to_string()))?;
        let update_sql = format!("{} LIMIT 1", update_sql);

        log::debug!("[UPDATE] Executing: {}", update_sql);

        let mut state = self
            .query_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        if let Some(ref db) = patch.schema
            && state.current_database.as_ref() != Some(db)
        {
            log::debug!("[USE] Switching to database: {}", db);
            let use_statement = use_database_statement(db)?;
            state
                .conn
                .query_drop(use_statement)
                .map_err(|e| DbError::query_failed(format!("USE database failed: {}", e)))?;
            state.current_database = Some(db.clone());
        }

        state
            .conn
            .query_drop(&update_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        let affected = state.conn.affected_rows();

        if affected == 0 {
            return Ok(CrudResult::empty());
        }

        let select_sql = builder
            .build_select_by_identity(patch.schema.as_deref(), &patch.table, &patch.identity)
            .ok_or_else(|| DbError::query_failed("Failed to build SELECT query".to_string()))?;

        log::debug!("[UPDATE] Re-querying: {}", select_sql);

        let rows: Vec<mysql::Row> = state
            .conn
            .query(&select_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        if let Some(row) = rows.first() {
            let row_cols = row.columns_ref();
            let returning_row: Row = row_cols
                .iter()
                .enumerate()
                .map(|(i, col)| mysql_value_to_value(row, i, col))
                .collect();
            Ok(CrudResult::success(returning_row))
        } else {
            Ok(CrudResult::new(affected, None))
        }
    }

    fn insert_row(&self, insert: &RowInsert) -> Result<CrudResult, DbError> {
        if !insert.is_valid() {
            return Err(DbError::query_failed(
                "Cannot insert row: no columns specified".to_string(),
            ));
        }

        let builder = SqlQueryBuilder::new(&MYSQL_DIALECT);

        let insert_sql = builder
            .build_insert(insert, false)
            .ok_or_else(|| DbError::query_failed("Failed to build INSERT query".to_string()))?;

        log::debug!("[INSERT] Executing: {}", insert_sql);

        let mut state = self
            .query_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        if let Some(ref db) = insert.schema
            && state.current_database.as_ref() != Some(db)
        {
            log::debug!("[USE] Switching to database: {}", db);
            let use_statement = use_database_statement(db)?;
            state
                .conn
                .query_drop(use_statement)
                .map_err(|e| DbError::query_failed(format!("USE database failed: {}", e)))?;
            state.current_database = Some(db.clone());
        }

        state
            .conn
            .query_drop(&insert_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        let last_id = state.conn.last_insert_id();

        // The INSERT already succeeded; a read-back that errors would report a
        // failure for a committed write.
        let Some(select_sql) = insert_readback_sql(&builder, insert, last_id) else {
            return Ok(CrudResult::new(1, None));
        };

        log::debug!("[INSERT] Re-querying: {}", select_sql);

        let rows: Vec<mysql::Row> = state
            .conn
            .query(&select_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        if let Some(row) = rows.first() {
            let row_cols = row.columns_ref();
            let returning_row: Row = row_cols
                .iter()
                .enumerate()
                .map(|(i, col)| mysql_value_to_value(row, i, col))
                .collect();
            Ok(CrudResult::success(returning_row))
        } else {
            Ok(CrudResult::new(1, None))
        }
    }

    fn delete_row(&self, delete: &RowDelete) -> Result<CrudResult, DbError> {
        if !delete.is_valid() {
            return Err(DbError::query_failed(
                "Cannot delete row: invalid row identity (missing primary key)".to_string(),
            ));
        }

        let builder = SqlQueryBuilder::new(&MYSQL_DIALECT);

        let select_sql = builder
            .build_select_by_identity(delete.schema.as_deref(), &delete.table, &delete.identity)
            .ok_or_else(|| DbError::query_failed("Failed to build SELECT query".to_string()))?;

        log::debug!("[DELETE] Fetching row: {}", select_sql);

        let mut state = self
            .query_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        if let Some(ref db) = delete.schema
            && state.current_database.as_ref() != Some(db)
        {
            log::debug!("[USE] Switching to database: {}", db);
            let use_statement = use_database_statement(db)?;
            state
                .conn
                .query_drop(use_statement)
                .map_err(|e| DbError::query_failed(format!("USE database failed: {}", e)))?;
            state.current_database = Some(db.clone());
        }

        let rows: Vec<mysql::Row> = state
            .conn
            .query(&select_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        let returning_row = rows.first().map(|row| {
            let row_cols = row.columns_ref();
            row_cols
                .iter()
                .enumerate()
                .map(|(i, col)| mysql_value_to_value(row, i, col))
                .collect::<Row>()
        });

        let delete_sql = builder
            .build_delete(delete, false)
            .ok_or_else(|| DbError::query_failed("Failed to build DELETE query".to_string()))?;
        let delete_sql = format!("{} LIMIT 1", delete_sql);

        log::debug!("[DELETE] Executing: {}", delete_sql);

        state
            .conn
            .query_drop(&delete_sql)
            .map_err(|e| format_mysql_query_error(&e))?;

        let affected = state.conn.affected_rows();

        if affected == 0 {
            return Ok(CrudResult::empty());
        }

        Ok(CrudResult::new(affected, returning_row))
    }
    fn explain(&self, request: &ExplainRequest) -> Result<QueryResult, DbError> {
        // A query of the caller's goes through the single-statement guard: the
        // text is sent as one string, so a second statement after the first
        // would run, EXPLAIN or not.
        let (sql, query) = match &request.query {
            Some(query) => (crate::plan::explain_statement(query)?, query.clone()),
            None => {
                let query = format!(
                    "SELECT * FROM {} LIMIT 100",
                    request.table.quoted_with(self.dialect())
                );
                (format!("EXPLAIN FORMAT=JSON {query}"), query)
            }
        };

        self.execute_plan_statement(&sql, &query, request.read_only)
    }

    fn query_plan(
        &self,
        request: &dbflux_core::QueryPlanRequest,
    ) -> Result<dbflux_core::QueryPlan, DbError> {
        match request.mode {
            dbflux_core::QueryPlanMode::Estimate => {
                let sql = crate::plan::explain_statement(&request.query)?;
                let result = self.execute_plan_statement(
                    &sql,
                    &request.query,
                    dbflux_core::ReadOnlyEnforcement::None,
                )?;
                crate::plan::parse_explain_json(&dbflux_core::plan_text_from_result(&result)?)
            }
            dbflux_core::QueryPlanMode::Analyze => {
                let version = self.execute(&QueryRequest::new("SELECT VERSION()"))?;
                let version = match version.rows.first().and_then(|row| row.first()) {
                    Some(Value::Text(version)) => Some(version.as_str()),
                    _ => None,
                };
                if let Some(version) = version {
                    crate::plan::analyze_version_gate(self.kind, version)?;
                }
                let sql = crate::plan::analyze_statement(self.kind, version, &request.query)?;
                // The statement runs, so it always runs in a read-only
                // transaction that is rolled back; the server refuses any
                // write that got past the classifier.
                let result = self.execute_plan_in_transaction(&sql, TransactionAccess::ReadOnly)?;
                let raw = dbflux_core::plan_text_from_result(&result)?;

                match self.kind {
                    DbKind::MariaDB => crate::plan::parse_explain_json(&raw),
                    _ => crate::plan::parse_analyze_tree(&raw),
                }
            }
        }
    }

    fn describe_table(&self, request: &DescribeRequest) -> Result<QueryResult, DbError> {
        let sql = format!("DESCRIBE {}", request.table.quoted_with(self.dialect()));
        self.execute(&QueryRequest::new(sql))
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &MYSQL_DIALECT
    }

    fn code_generator(&self) -> &dyn CodeGenerator {
        &MYSQL_CODE_GENERATOR
    }

    fn query_generator(&self) -> Option<&dyn QueryGenerator> {
        static GENERATOR: SqlMutationGenerator = SqlMutationGenerator::new(&MYSQL_DIALECT);
        Some(&GENERATOR)
    }

    fn generated_columns(&self, schema: Option<&str>, table: &str) -> Result<Vec<String>, DbError> {
        let result = self.execute(&QueryRequest::new(mysql_generated_columns_sql(
            schema, table,
        )))?;

        Ok(generated_column_names(result.rows))
    }

    fn plan_semantic_request(&self, request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
        plan_mysql_semantic_request(request)
    }

    fn build_truncate_sql(&self, table: &str) -> Result<String, DbError> {
        Ok(truncate_table_statement(table))
    }

    fn build_drop_index_sql(
        &self,
        index_name: &str,
        table_name: Option<&str>,
        _if_exists: bool,
    ) -> Result<String, DbError> {
        Ok(drop_index_statement(index_name, table_name))
    }

    fn version_query(&self) -> Result<&'static str, DbError> {
        Ok(VERSION_QUERY)
    }

    fn supports_transactional_ddl(&self) -> bool {
        false
    }
}

impl RelationalConnection for MysqlConnection {}

/// SQL text of `build_truncate_sql`, kept as a pure function so the exact
/// generated statement is testable without a live server.
fn truncate_table_statement(table: &str) -> String {
    let quoted_table = MYSQL_DIALECT.quote_identifier(table);
    format!("TRUNCATE TABLE {}", quoted_table)
}

/// SQL text of `build_drop_index_sql`, kept as a pure function so the exact
/// generated statement is testable without a live server.
fn drop_index_statement(index_name: &str, table_name: Option<&str>) -> String {
    let quoted_index = MYSQL_DIALECT.quote_identifier(index_name);
    let quoted_table = table_name.map(|t| MYSQL_DIALECT.quote_identifier(t));

    if let Some(table) = quoted_table {
        format!("DROP INDEX {} ON {}", quoted_index, table)
    } else {
        format!("DROP INDEX {} ", quoted_index)
    }
}

/// SQL text of `version_query`, kept as a constant so the exact query is
/// testable without a live server.
const VERSION_QUERY: &str = "SELECT VERSION()";

#[cfg(test)]
mod sql_statement_tests {
    use super::*;

    fn literal_insert() -> RowInsert {
        RowInsert::new(
            "users".to_string(),
            Some("app".to_string()),
            vec!["name".to_string()],
            vec![Value::Text("Ada".to_string())],
        )
    }

    fn expression_insert() -> RowInsert {
        RowInsert::with_typed_assignments(
            "users".to_string(),
            Some("app".to_string()),
            vec![
                dbflux_core::ColumnAssignment::new("name", Value::Text("Ada".to_string())),
                dbflux_core::ColumnAssignment::expression("created_at", "NOW()"),
            ],
        )
    }

    #[test]
    fn insert_is_not_read_back_by_an_assigned_column_when_an_id_was_generated() {
        let builder = SqlQueryBuilder::new(&MYSQL_DIALECT);

        assert_eq!(insert_readback_sql(&builder, &literal_insert(), 7), None);
    }

    #[test]
    fn insert_readback_matches_literal_columns_without_an_auto_increment_id() {
        let builder = SqlQueryBuilder::new(&MYSQL_DIALECT);

        let sql = insert_readback_sql(&builder, &literal_insert(), 0).expect("read-back");
        assert!(sql.contains("`name`") && sql.contains("'Ada'"), "{sql}");
    }

    #[test]
    fn insert_with_an_expression_is_not_read_back() {
        let builder = SqlQueryBuilder::new(&MYSQL_DIALECT);

        assert_eq!(insert_readback_sql(&builder, &expression_insert(), 0), None);
        assert_eq!(insert_readback_sql(&builder, &expression_insert(), 9), None);
    }

    /// `TEXT` holds at most 65,535 bytes in MySQL, so a column created for an
    /// untyped source uses `LONGTEXT`, which a long CSV field still fits.
    #[test]
    fn untyped_columns_are_created_as_longtext() {
        assert_eq!(MYSQL_DIALECT.text_column_type(), "LONGTEXT");
    }

    #[test]
    fn truncate_table_statement_matches_the_driver_contract() {
        assert_eq!(truncate_table_statement("users"), "TRUNCATE TABLE `users`");
    }

    #[test]
    fn drop_index_statement_matches_the_driver_contract() {
        assert_eq!(
            drop_index_statement("idx_users_email", Some("users")),
            "DROP INDEX `idx_users_email` ON `users`"
        );
        // The historical statement keeps its trailing space when no table is
        // given; it is preserved byte-for-byte.
        assert_eq!(
            drop_index_statement("idx_users_email", None),
            "DROP INDEX `idx_users_email` "
        );
    }

    #[test]
    fn version_query_is_the_mysql_version_select() {
        assert_eq!(VERSION_QUERY, "SELECT VERSION()");
    }
}

impl ConnectionExt for MysqlConnection {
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

/// Runs a multi-statement script, stopping at the first failing statement.
///
/// The mysql prepared-statement protocol rejects a batch with more than one
/// command, so each statement runs through the typed prepared path on its
/// own. The first result set is primary and the rest are attached as
/// additional results.
fn mysql_execute_script(
    conn: &mut Conn,
    statements: &[String],
    start: Instant,
    cancelled: &AtomicBool,
    limit: Option<u32>,
) -> Result<QueryResult, DbError> {
    if let Some(limit) = limit {
        return mysql_execute_bounded(conn, "", statements, start, cancelled, limit);
    }
    let mut result_sets: Vec<QueryResult> = Vec::with_capacity(statements.len());
    for statement in statements {
        result_sets.push(mysql_execute_one_statement(
            conn, statement, start, cancelled,
        )?);
    }

    let mut primary = result_sets.remove(0);
    for extra in result_sets {
        primary.push_additional_result(extra);
    }

    Ok(primary)
}

fn mysql_execute_request(
    conn: &mut Conn,
    sql: &str,
    start: Instant,
    cancelled: &AtomicBool,
    limit: Option<u32>,
) -> Result<QueryResult, DbError> {
    match limit {
        Some(limit) => mysql_execute_bounded(conn, sql, &[], start, cancelled, limit),
        None => mysql_execute_one_statement(conn, sql, start, cancelled),
    }
}

/// Leading keywords of the statements a read-only request may contain.
///
/// None of them can commit the transaction or write outside it: DDL, `LOCK`,
/// `SET autocommit`, transaction control and `CALL` (a procedure may `COMMIT`)
/// all end MySQL's read-only transaction or bypass it, so they are refused
/// instead of being left for the server, which would run them read-write.
/// Data changes inside an accepted statement, such as a CTE `DELETE` or
/// `EXPLAIN ANALYZE DELETE`, are refused by the server itself.
const READ_ONLY_LEADING_KEYWORDS: &[&str] = &[
    "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "TABLE", "VALUES", "HELP",
];

/// Refuses a read-only request containing a statement that could end the
/// read-only transaction or write outside it, before anything runs.
fn ensure_read_only_statements(statements: &[String]) -> Result<(), DbError> {
    for statement in statements {
        if has_executable_comment(statement) {
            return Err(DbError::NotSupported(
                "MySQL/MariaDB: a read-only request cannot contain executable comments (/*! ... */ or /*M! ... */), which the server runs as SQL; the request was rejected before execution".to_string(),
            ));
        }

        let stripped = dbflux_core::strip_leading_comments(statement).trim_start();
        let first_word = stripped
            .split(|character: char| !character.is_ascii_alphabetic())
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();

        let allowed = stripped.starts_with('(')
            || READ_ONLY_LEADING_KEYWORDS.contains(&first_word.as_str())
            || is_analyze_plan_statement(stripped);
        if !allowed {
            return Err(DbError::NotSupported(
                "MySQL/MariaDB: a read-only request may only contain SELECT, WITH, SHOW, DESCRIBE, EXPLAIN, TABLE or VALUES statements; the request was rejected before execution".to_string(),
            ));
        }

        if contains_into_word(statement) {
            return Err(DbError::NotSupported(
                "MySQL/MariaDB: a read-only request cannot contain INTO, because SELECT ... INTO OUTFILE or DUMPFILE writes a file on the server, which a read-only transaction does not prevent; the request was rejected before execution".to_string(),
            ));
        }
    }

    Ok(())
}

/// Whether `statement` is MariaDB's `ANALYZE FORMAT=<format> <statement>` over
/// a `SELECT` or `WITH`. The wrapped statement runs, so `ANALYZE FORMAT=JSON
/// DELETE ...` stays refused (a non-transactional `TEMPORARY` table would
/// accept it even in a read-only transaction), and so does `ANALYZE TABLE`,
/// which refreshes index statistics.
fn is_analyze_plan_statement(stripped: &str) -> bool {
    let Some(after_analyze) = strip_keyword(stripped, "ANALYZE") else {
        return false;
    };
    let Some(after_format) = strip_keyword(after_analyze, "FORMAT") else {
        return false;
    };
    let Some(after_equals) = after_format.trim_start().strip_prefix('=') else {
        return false;
    };

    let wrapped = after_equals
        .trim_start()
        .split_once(char::is_whitespace)
        .map_or("", |(_format, wrapped)| wrapped);
    let wrapped = dbflux_core::strip_leading_comments(wrapped).trim_start();

    let first_word = wrapped
        .split(|character: char| !character.is_ascii_alphabetic())
        .next()
        .unwrap_or_default();

    wrapped.starts_with('(')
        || first_word.eq_ignore_ascii_case("SELECT")
        // A CTE can front a `DELETE`, `INSERT` or `UPDATE` that a `TEMPORARY`
        // table would accept in a read-only transaction.
        || (first_word.eq_ignore_ascii_case("WITH") && dbflux_core::is_safe_read_query(wrapped))
}

/// `text` without its leading `keyword` (ASCII case-insensitive), when the
/// keyword ends at a word boundary.
fn strip_keyword<'text>(text: &'text str, keyword: &str) -> Option<&'text str> {
    let text = text.trim_start();
    let head = text.get(..keyword.len())?;
    let rest = text.get(keyword.len()..)?;

    (head.eq_ignore_ascii_case(keyword)
        && !rest
            .starts_with(|character: char| character.is_ascii_alphanumeric() || character == '_'))
    .then_some(rest)
}

/// Whether `statement` contains a MySQL `/*! ... */` or MariaDB `/*M! ... */`
/// comment, whose content the server executes.
///
/// The raw text is searched, string literals included: a false match only
/// refuses the request, while missing one would let hidden SQL run.
fn has_executable_comment(statement: &str) -> bool {
    let upper = statement.to_ascii_uppercase();
    upper.contains("/*!") || upper.contains("/*M!")
}

/// Whether the word `INTO` appears anywhere in `statement`.
///
/// Quotes, escapes and comments are deliberately ignored. Where a string
/// ends depends on `ANSI_QUOTES` and `NO_BACKSLASH_ESCAPES`, and `--` only
/// starts a comment when whitespace follows, so any span could be SQL the
/// server runs. Refusing every `INTO` covers `INTO OUTFILE` and `INTO
/// DUMPFILE` in all of them, at the cost of refusing `INTO @variable` and the
/// word inside literals.
fn contains_into_word(statement: &str) -> bool {
    contains_word(statement, "INTO")
}

/// Whether `word` appears in `statement` as a whole identifier-like token,
/// ignoring case, quotes and comments.
fn contains_word(statement: &str, word: &str) -> bool {
    statement
        .split(|character: char| {
            !(character.is_ascii_alphanumeric() || character == '_' || character == '$')
        })
        .any(|token| token.eq_ignore_ascii_case(word))
}

/// Whether the session may hold table locks after running `statements`.
///
/// `START TRANSACTION` releases `LOCK TABLES` locks and the session state is
/// not visible to the client, so the driver tracks the statements it runs on
/// this connection. A statement that may take such a lock marks the session
/// whether or not the request succeeded; only a plain `UNLOCK TABLES` in a
/// request that succeeded clears the mark. Unknown prepared statements and
/// executable comments that mention `LOCK` mark it too.
fn table_locks_after(previous: bool, statements: &[String], succeeded: bool) -> bool {
    let mut possible = previous;

    for statement in statements {
        if may_take_table_locks(statement) {
            possible = true;
        } else if succeeded && is_plain_unlock_tables(statement) {
            possible = false;
        }
    }

    possible
}

fn may_take_table_locks(statement: &str) -> bool {
    let stripped = dbflux_core::strip_leading_comments(statement).trim_start();
    let first_word = stripped
        .split(|character: char| !character.is_ascii_alphabetic())
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();

    match first_word.as_str() {
        "LOCK" | "EXECUTE" => true,
        "FLUSH" | "PREPARE" => contains_word(statement, "LOCK"),
        _ => has_executable_comment(statement) && contains_word(statement, "LOCK"),
    }
}

fn is_plain_unlock_tables(statement: &str) -> bool {
    if has_executable_comment(statement) {
        return false;
    }

    let stripped = dbflux_core::strip_leading_comments(statement);
    let words: Vec<String> = stripped
        .trim()
        .trim_end_matches(';')
        .split_whitespace()
        .map(str::to_ascii_uppercase)
        .collect();

    matches!(
        words.as_slice(),
        [unlock, tables] if unlock == "UNLOCK" && (tables == "TABLES" || tables == "TABLE")
    )
}

fn open_transaction_refusal() -> DbError {
    DbError::NotSupported(
        "MySQL/MariaDB: read-only execution cannot run inside an open transaction; end it with COMMIT or ROLLBACK first. The request was rejected before execution".to_string(),
    )
}

/// Interprets the result of `SET TRANSACTION READ ONLY`, run to prove that no
/// transaction is open.
///
/// MySQL and MariaDB refuse `SET TRANSACTION` without `GLOBAL` or `SESSION`
/// with error 1568 while a transaction is active, including one that
/// `autocommit = 0` opened implicitly, so only an accepted statement proves
/// the session is outside one. Any other failure leaves the state unknown,
/// and the request is refused as well.
fn set_transaction_probe_verdict(result: Result<(), mysql::Error>) -> Result<(), DbError> {
    match result {
        Ok(()) => Ok(()),
        Err(mysql::Error::MySqlError(server_error))
            if server_error.code == mysql::ServerError::ER_CANT_CHANGE_TX_ISOLATION as u16 =>
        {
            Err(open_transaction_refusal())
        }
        Err(error) => Err(DbError::NotSupported(format!(
            "MySQL/MariaDB: read-only execution could not confirm that no transaction is open ({error}); the request was rejected before execution"
        ))),
    }
}

/// Runs a request that requires read-only enforcement inside `START
/// TRANSACTION READ ONLY` and always rolls it back.
///
/// `START TRANSACTION` implicitly commits a transaction that is already open,
/// so the request is refused unless the server proves the session is outside
/// one. `@@in_transaction` (MariaDB) is checked when it is readable; the proof
/// is `SET TRANSACTION READ ONLY`, which the server refuses inside a
/// transaction, and whose one-shot access mode the `START TRANSACTION READ
/// ONLY` that follows consumes. `performance_schema` is not trusted here: with
/// its transaction instrumentation off it reports no transaction.
fn mysql_execute_read_only(
    conn: &mut Conn,
    sql: &str,
    statements: &[String],
    start: Instant,
    cancelled: &AtomicBool,
    limit: Option<u32>,
) -> Result<QueryResult, DbError> {
    mysql_execute_rolled_back(
        conn,
        sql,
        statements,
        TransactionAccess::ReadOnly,
        start,
        cancelled,
        limit,
    )
}

/// Sets the session's `explain_json_format_version` to 1 when it is something
/// else, returning the value to restore. Servers without the variable (MariaDB,
/// MySQL before 8.3) already return version 1 and yield `None`.
fn pin_json_format_version(conn: &mut Conn) -> Option<String> {
    let current: Option<String> = conn
        .query_first("SELECT CAST(@@session.explain_json_format_version AS CHAR)")
        .ok()
        .flatten();
    let current = current.filter(|version| version != "1")?;

    match conn.query_drop("SET SESSION explain_json_format_version = 1") {
        Ok(()) => Some(current),
        Err(error) => {
            log::warn!("[PLAN] could not set explain_json_format_version: {error}");
            None
        }
    }
}

#[derive(Clone, Copy)]
enum TransactionAccess {
    ReadOnly,
    ReadWrite,
}

/// Runs a request inside a transaction that is always rolled back: a read-only
/// one, which the server refuses to write in, or a read-write one for an
/// `EXPLAIN` of a write, which the server refuses in a read-only transaction.
/// The probes are those of [`mysql_execute_read_only`].
fn mysql_execute_rolled_back(
    conn: &mut Conn,
    sql: &str,
    statements: &[String],
    access: TransactionAccess,
    start: Instant,
    cancelled: &AtomicBool,
    limit: Option<u32>,
) -> Result<QueryResult, DbError> {
    if matches!(read_in_transaction_variable(conn), Ok(true)) {
        return Err(open_transaction_refusal());
    }

    let (probe, begin) = match access {
        TransactionAccess::ReadOnly => ("SET TRANSACTION READ ONLY", "START TRANSACTION READ ONLY"),
        TransactionAccess::ReadWrite => {
            ("SET TRANSACTION READ WRITE", "START TRANSACTION READ WRITE")
        }
    };
    set_transaction_probe_verdict(conn.query_drop(probe))?;

    conn.query_drop(begin)
        .map_err(|error| format_mysql_query_error(&error))?;

    let outcome = if statements.len() > 1 {
        mysql_execute_script(conn, statements, start, cancelled, limit)
    } else {
        mysql_execute_request(conn, sql, start, cancelled, limit)
    };

    match conn.query_drop("ROLLBACK") {
        Ok(()) => outcome,
        Err(error) => {
            log::warn!("[TRANSACTION] ROLLBACK of a rolled-back request failed: {error}");
            outcome.and(Err(format_mysql_query_error(&error)))
        }
    }
}

/// Whether a statement can leave the session inside a transaction once it
/// succeeds: an explicit `START TRANSACTION` / `BEGIN`, or a change to
/// `autocommit`. Only these statements justify probing the transaction state
/// before an execution runs.
fn may_open_transaction(statement: &str) -> bool {
    let normalized = dbflux_core::strip_leading_comments(statement).to_ascii_uppercase();
    let mut words = normalized.split_whitespace();

    match words.next() {
        Some("START") => words.next() == Some("TRANSACTION"),
        Some("BEGIN") => true,
        Some("SET") => normalized.contains("AUTOCOMMIT"),
        _ => false,
    }
}

/// Reports whether the session is inside a transaction, or `None` when no
/// probe the server accepts could tell.
///
/// The `mysql` crate keeps the server's `SERVER_STATUS_IN_TRANS` flag private,
/// so the state is read with a query. MariaDB exposes that exact flag as
/// `@@in_transaction`, and MySQL rejects the variable as unknown, so it is
/// tried first whatever the profile's kind. MySQL's live source is
/// `performance_schema.events_transactions_current`, which needs `SELECT` on
/// that table and the default-on transaction instrumentation; with the
/// instrumentation off it reports no transaction. `information_schema.innodb_trx`
/// is not used: InnoDB serves it from a cache refreshed at most every 100 ms,
/// so it misses a transaction opened by the statement that just ran.
fn probe_in_transaction(conn: &mut Conn) -> Option<bool> {
    match read_in_transaction_variable(conn) {
        Ok(in_transaction) => return Some(in_transaction),
        Err(error) => log::debug!("[TRANSACTION] @@in_transaction probe failed: {}", error),
    }

    match read_active_transaction_event(conn) {
        Ok(in_transaction) => Some(in_transaction),
        Err(error) => {
            log::debug!("[TRANSACTION] performance_schema probe failed: {}", error);
            None
        }
    }
}

fn read_in_transaction_variable(conn: &mut Conn) -> Result<bool, mysql::Error> {
    let value: Option<i64> = conn.query_first("SELECT @@in_transaction")?;

    Ok(value.unwrap_or(0) != 0)
}

fn read_active_transaction_event(conn: &mut Conn) -> Result<bool, mysql::Error> {
    let count: Option<i64> = conn.query_first(
        "SELECT COUNT(*) FROM performance_schema.events_transactions_current \
         WHERE THREAD_ID = PS_CURRENT_THREAD_ID() AND STATE = 'ACTIVE'",
    )?;

    Ok(count.unwrap_or(0) > 0)
}

/// Resolves what a failed execution left in the session's transaction and
/// notes it on the error.
///
/// A transaction that was provably closed before the execution and is open
/// after it was opened by the execution, so it is rolled back. A transaction
/// that was already open, or whose earlier state is unknown, is left alone and
/// reported as still open. Cancellation is returned unchanged, because the
/// cancel path may have killed the session.
fn settle_failed_transaction(
    conn: &mut Conn,
    in_transaction_before: Option<bool>,
    error: DbError,
) -> DbError {
    if matches!(error, DbError::Cancelled) {
        return error;
    }

    if probe_in_transaction(conn) != Some(true) {
        return error;
    }

    if in_transaction_before != Some(false) {
        return error.with_transaction_note(TransactionStateNote::StillOpen);
    }

    match conn.query_drop("ROLLBACK") {
        Ok(()) => error.with_transaction_note(TransactionStateNote::RolledBack),
        Err(rollback_error) => {
            log::warn!(
                "[TRANSACTION] Rollback after failed execution failed: {}",
                rollback_error
            );
            error.with_transaction_note(TransactionStateNote::StillOpen)
        }
    }
}

/// Executes a single MySQL statement and returns its result set.
///
/// SELECT/SHOW/DESCRIBE statements return rows; everything else reports the
/// affected-row count. This is the per-statement unit used both for a lone
/// query and for each statement of a multi-statement batch (a script), since
/// the prepared-statement protocol rejects multi-command batches.
fn mysql_execute_one_statement(
    conn: &mut Conn,
    sql: &str,
    start: Instant,
    cancelled: &AtomicBool,
) -> Result<QueryResult, DbError> {
    // Prepare the statement to get column metadata
    let stmt = match conn.prep(sql) {
        Ok(stmt) => stmt,
        Err(error) if is_unsupported_in_prepared_protocol(&error) => {
            return mysql_execute_text_statement(conn, sql, start, cancelled);
        }
        Err(error) => return Err(format_mysql_query_error(&error)),
    };

    // Extract column metadata from the prepared statement
    let columns: Vec<ColumnMeta> = stmt
        .columns()
        .iter()
        .map(|col| ColumnMeta {
            name: col.name_str().to_string(),
            type_name: mysql_type_to_sql_label(col),
            kind: mysql_type_to_kind(col.column_type()),
            nullable: true,
            is_primary_key: false,
        })
        .collect();

    // Execute the prepared statement
    let result: Result<Vec<mysql::Row>, mysql::Error> = conn.exec(&stmt, ());

    let query_time = start.elapsed();

    match result {
        Ok(rows) => {
            if rows.is_empty() {
                // Check if it was a SELECT that returned 0 rows vs an INSERT/UPDATE
                let sql_upper = sql.trim().to_uppercase();
                if sql_upper.starts_with("SELECT")
                    || sql_upper.starts_with("SHOW")
                    || sql_upper.starts_with("DESCRIBE")
                {
                    log::debug!(
                        "[QUERY] Completed in {:.2}ms, 0 rows",
                        query_time.as_secs_f64() * 1000.0
                    );
                    return Ok(QueryResult::table(columns, Vec::new(), None, query_time));
                } else {
                    // Non-SELECT query, get affected rows from conn
                    let affected = conn.affected_rows();
                    log::debug!(
                        "[QUERY] Completed in {:.2}ms, {} rows affected",
                        query_time.as_secs_f64() * 1000.0,
                        affected
                    );
                    return Ok(QueryResult::table(
                        columns,
                        Vec::new(),
                        Some(affected),
                        query_time,
                    ));
                }
            }

            // Convert rows
            let result_rows: Vec<Row> = rows
                .iter()
                .map(|row| {
                    let row_cols = row.columns_ref();
                    row_cols
                        .iter()
                        .enumerate()
                        .map(|(i, col)| mysql_value_to_value(row, i, col))
                        .collect()
                })
                .collect();

            log::debug!(
                "[QUERY] Completed in {:.2}ms, {} rows",
                query_time.as_secs_f64() * 1000.0,
                result_rows.len()
            );

            Ok(QueryResult::table(columns, result_rows, None, query_time))
        }
        Err(e) => {
            if cancelled.load(Ordering::SeqCst) {
                return Err(DbError::Cancelled);
            }
            Err(format_mysql_query_error(&e))
        }
    }
}

/// Whether a prepare failure is the server refusing the statement in the
/// prepared-statement protocol (`ER_UNSUPPORTED_PS`, as MySQL 8.4 answers for
/// `BEGIN` and `START TRANSACTION`).
///
/// The refusal comes back from COM_STMT_PREPARE, before the statement runs,
/// so rerunning it through the text protocol executes it exactly once.
fn is_unsupported_in_prepared_protocol(error: &mysql::Error) -> bool {
    matches!(
        error,
        mysql::Error::MySqlError(server_error)
            if server_error.code == mysql::ServerError::ER_UNSUPPORTED_PS as u16
    )
}

/// Runs a statement the prepared-statement protocol refuses through the text
/// protocol, with no row budget, returning its first result set as primary
/// and any further sets as additional results.
fn mysql_execute_text_statement(
    conn: &mut Conn,
    sql: &str,
    start: Instant,
    cancelled: &AtomicBool,
) -> Result<QueryResult, DbError> {
    let stream = conn
        .query_iter(sql)
        .map_err(|error| mysql_stream_error(&error, cancelled))?;

    let mut remaining = usize::MAX;
    let result_sets = mysql_collect_result_sets(stream, start, cancelled, &mut remaining)?;

    merge_result_sets(result_sets)
}

fn merge_result_sets(result_sets: Vec<QueryResult>) -> Result<QueryResult, DbError> {
    let mut result_sets_iter = result_sets.into_iter();
    let mut primary = result_sets_iter
        .next()
        .ok_or_else(|| DbError::query_failed("execution produced no result set"))?;

    for extra in result_sets_iter {
        primary.push_additional_result(extra);
    }

    Ok(primary)
}

fn mysql_stream_error(error: &mysql::Error, cancelled: &AtomicBool) -> DbError {
    if cancelled.load(Ordering::SeqCst) {
        DbError::Cancelled
    } else {
        format_mysql_query_error(error)
    }
}

fn mysql_execute_bounded(
    conn: &mut Conn,
    sql: &str,
    statements: &[String],
    start: Instant,
    cancelled: &AtomicBool,
    limit: u32,
) -> Result<QueryResult, DbError> {
    let mut remaining = limit as usize;

    // Mirrors the unbounded path: an empty or unsplit request runs as a single
    // statement (the server rejects it if it is genuinely empty).
    let mut result_sets: Vec<QueryResult> = Vec::new();
    if statements.len() > 1 {
        for statement in statements {
            result_sets.extend(mysql_execute_statement_sets_bounded(
                conn,
                statement,
                start,
                cancelled,
                &mut remaining,
            )?);
        }
    } else {
        result_sets.extend(mysql_execute_statement_sets_bounded(
            conn,
            sql,
            start,
            cancelled,
            &mut remaining,
        )?);
    }

    merge_result_sets(result_sets)
}

/// Runs a single statement under the shared remaining-row budget, returning
/// one [`QueryResult`] per server result set in order. A statement the
/// prepared-statement protocol refuses runs through the text protocol under
/// the same budget.
fn mysql_execute_statement_sets_bounded(
    conn: &mut Conn,
    sql: &str,
    start: Instant,
    cancelled: &AtomicBool,
    remaining: &mut usize,
) -> Result<Vec<QueryResult>, DbError> {
    let stmt = match conn.prep(sql) {
        Ok(stmt) => stmt,
        Err(error) if is_unsupported_in_prepared_protocol(&error) => {
            let stream = conn
                .query_iter(sql)
                .map_err(|error| mysql_stream_error(&error, cancelled))?;
            return mysql_collect_result_sets(stream, start, cancelled, remaining);
        }
        Err(error) => return Err(format_mysql_query_error(&error)),
    };

    let stream = conn
        .exec_iter(&stmt, ())
        .map_err(|error| mysql_stream_error(&error, cancelled))?;

    mysql_collect_result_sets(stream, start, cancelled, remaining)
}

/// Drains a statement's result-set stream under the shared remaining-row
/// budget, returning one [`QueryResult`] per server result set in order.
///
/// Rows are read lazily from the stream instead of being collected
/// wholesale, so a cap applied during collection actually bounds retained
/// work. Each set's metadata (its columns, or the completion packet's
/// affected-row count) is read from the stream result's current set — the
/// connection-level counter would be stale — before the set's rows are
/// drained, because exhausting a set's row iterator advances the stream to
/// the next set. Whether a set is a table or a mutation follows its own
/// metadata: a set with columns is a table, a set without columns is a
/// completion packet.
fn mysql_collect_result_sets<P: mysql::prelude::Protocol>(
    mut stream: mysql::QueryResult<'_, '_, '_, P>,
    start: Instant,
    cancelled: &AtomicBool,
    remaining: &mut usize,
) -> Result<Vec<QueryResult>, DbError> {
    let mut result_sets: Vec<QueryResult> = Vec::new();
    loop {
        // Some while a set (a row stream or a completion packet) is pending;
        // None once every result set of this statement was handled.
        let Some(set) = stream.iter() else {
            break;
        };

        // Read this set's own metadata before draining its rows: exhausting
        // the row iterator already advances the stream to the next set.
        let set_columns: Vec<ColumnMeta> = set
            .columns()
            .as_ref()
            .iter()
            .map(|col| ColumnMeta {
                name: col.name_str().to_string(),
                type_name: mysql_type_to_sql_label(col),
                kind: mysql_type_to_kind(col.column_type()),
                nullable: true,
                is_primary_key: false,
            })
            .collect();
        let affected_rows = if set_columns.is_empty() {
            Some(set.affected_rows())
        } else {
            None
        };

        let mut rows: Vec<Row> = Vec::new();
        let mut truncated = false;
        for row_result in set {
            match row_result {
                Ok(row) => {
                    if *remaining > 0 {
                        let row_cols = row.columns_ref();
                        rows.push(
                            row_cols
                                .iter()
                                .enumerate()
                                .map(|(i, col)| mysql_value_to_value(&row, i, col))
                                .collect(),
                        );
                        *remaining -= 1;
                    } else {
                        // Observed and discarded: the set still drains, so the
                        // command runs to completion on the server.
                        truncated = true;
                    }
                }
                Err(error) => return Err(mysql_stream_error(&error, cancelled)),
            }
        }

        let query_time = start.elapsed();
        let mut set_result = QueryResult::table(set_columns, rows, affected_rows, query_time);
        set_result.set_rows_truncated(truncated);
        result_sets.push(set_result);
    }

    // Every statement yields at least one set: the stream starts on its first
    // result set or completion packet, and an errored set surfaces through the
    // row iterator above rather than disappearing.
    if result_sets.is_empty() {
        return Err(DbError::query_failed(
            "statement stream completed without a result set",
        ));
    }

    Ok(result_sets)
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn mysql_value_to_value(row: &mysql::Row, idx: usize, col: &mysql::Column) -> Value {
    use mysql::consts::{ColumnFlags, ColumnType};

    let col_type = col.column_type();

    // TINYINT(1) is MySQL's boolean type
    // column_length() returns the display width; for TINYINT(1) it's 1
    if col_type == ColumnType::MYSQL_TYPE_TINY
        && col.column_length() == 1
        && let Some(val) = row.get_opt::<Option<i8>, _>(idx)
    {
        match val {
            Ok(Some(v)) => return Value::Bool(v != 0),
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    // UNSIGNED BIGINT can exceed i64::MAX, handle specially
    if col_type == ColumnType::MYSQL_TYPE_LONGLONG
        && col.flags().contains(ColumnFlags::UNSIGNED_FLAG)
        && let Some(val) = row.get_opt::<Option<u64>, _>(idx)
    {
        match val {
            Ok(Some(v)) => {
                // If it fits in i64, use Int; otherwise convert to Text
                return if v <= i64::MAX as u64 {
                    Value::Int(v as i64)
                } else {
                    Value::Text(v.to_string())
                };
            }
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    // Handle DATETIME and TIMESTAMP types using mysql's binary Date value
    if matches!(
        col_type,
        ColumnType::MYSQL_TYPE_DATETIME | ColumnType::MYSQL_TYPE_TIMESTAMP
    ) && let Some(mysql_val) = row.as_ref(idx)
    {
        match mysql_val {
            mysql::Value::Date(year, month, day, hour, min, sec, micro) => {
                if let Some(naive_date) =
                    chrono::NaiveDate::from_ymd_opt(*year as i32, *month as u32, *day as u32)
                    && let Some(naive_time) = chrono::NaiveTime::from_hms_micro_opt(
                        *hour as u32,
                        *min as u32,
                        *sec as u32,
                        *micro,
                    )
                {
                    let naive_dt = chrono::NaiveDateTime::new(naive_date, naive_time);
                    let utc = chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
                        naive_dt,
                        chrono::Utc,
                    );
                    return Value::DateTime(utc);
                }

                // Fallback: format as text
                return Value::Text(format!(
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    year, month, day, hour, min, sec
                ));
            }
            mysql::Value::NULL => return Value::Null,
            mysql::Value::Bytes(bytes) => {
                if let Ok(s) = String::from_utf8(bytes.clone()) {
                    if let Ok(naive) =
                        chrono::NaiveDateTime::parse_from_str(&s, "%Y-%m-%d %H:%M:%S")
                    {
                        let utc = chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
                            naive,
                            chrono::Utc,
                        );
                        return Value::DateTime(utc);
                    }
                    return Value::Text(s);
                }
            }
            _ => {}
        }
    }

    // Handle DATE type using mysql's binary Date value
    if col_type == ColumnType::MYSQL_TYPE_DATE
        && let Some(mysql_val) = row.as_ref(idx)
    {
        match mysql_val {
            mysql::Value::Date(year, month, day, _, _, _, _) => {
                if let Some(date) =
                    chrono::NaiveDate::from_ymd_opt(*year as i32, *month as u32, *day as u32)
                {
                    return Value::Date(date);
                }
                return Value::Text(format!("{:04}-{:02}-{:02}", year, month, day));
            }
            mysql::Value::NULL => return Value::Null,
            mysql::Value::Bytes(bytes) => {
                if let Ok(s) = String::from_utf8(bytes.clone()) {
                    if let Ok(date) = chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d") {
                        return Value::Date(date);
                    }
                    return Value::Text(s);
                }
            }
            _ => {}
        }
    }

    // Handle TIME type using mysql's binary Time value
    if col_type == ColumnType::MYSQL_TYPE_TIME
        && let Some(mysql_val) = row.as_ref(idx)
    {
        match mysql_val {
            mysql::Value::Time(_is_neg, _days, hours, mins, secs, micros) => {
                if let Some(time) = chrono::NaiveTime::from_hms_micro_opt(
                    *hours as u32,
                    *mins as u32,
                    *secs as u32,
                    *micros,
                ) {
                    return Value::Time(time);
                }
                return Value::Text(format!("{:02}:{:02}:{:02}", hours, mins, secs));
            }
            mysql::Value::NULL => return Value::Null,
            mysql::Value::Bytes(bytes) => {
                if let Ok(s) = String::from_utf8(bytes.clone()) {
                    if let Ok(time) = chrono::NaiveTime::parse_from_str(&s, "%H:%M:%S") {
                        return Value::Time(time);
                    }
                    return Value::Text(s);
                }
            }
            _ => {}
        }
    }

    // DECIMAL arrives as its exact text. The integer and float fallbacks below
    // would round it, so keep the text as the PostgreSQL driver does for NUMERIC.
    if matches!(
        col_type,
        ColumnType::MYSQL_TYPE_DECIMAL | ColumnType::MYSQL_TYPE_NEWDECIMAL
    ) && let Some(val) = row.get_opt::<Option<String>, _>(idx)
    {
        match val {
            Ok(Some(v)) => return Value::Decimal(v),
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    // Try signed integer (covers most integer types)
    if let Some(val) = row.get_opt::<Option<i64>, _>(idx) {
        match val {
            Ok(Some(v)) => return Value::Int(v),
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    if let Some(val) = row.get_opt::<Option<f64>, _>(idx) {
        match val {
            Ok(Some(v)) => return Value::Float(v),
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    if let Some(val) = row.get_opt::<Option<String>, _>(idx) {
        match val {
            Ok(Some(v)) => return Value::Text(v),
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    if let Some(val) = row.get_opt::<Option<Vec<u8>>, _>(idx) {
        match val {
            Ok(Some(v)) => return Value::Bytes(v),
            Ok(None) => return Value::Null,
            Err(_) => {}
        }
    }

    // Fallback: try to get as string
    match row.get_opt::<Option<String>, _>(idx) {
        Some(Ok(Some(s))) => Value::Text(s),
        Some(Ok(None)) => Value::Null,
        Some(Err(e)) => {
            log::info!(
                "Unsupported MySQL column type {:?} at index {}: {}",
                col_type,
                idx,
                e
            );
            Value::Unsupported(format!("{:?}", col_type))
        }
        None => Value::Null,
    }
}

/// Convert a Value to a safe MySQL literal string.
fn value_to_mysql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) => {
            if f.is_nan() || f.is_infinite() {
                // MySQL doesn't have NaN/Infinity, store as NULL
                "NULL".to_string()
            } else {
                f.to_string()
            }
        }
        Value::Decimal(s) => mysql_text_literal(s),
        Value::Text(s) => mysql_text_literal(s),
        Value::Json(s) => mysql_text_literal(s),
        Value::Bytes(b) => format!("X'{}'", hex::encode(b)),
        Value::DateTime(dt) => format!("'{}'", dt.format("%Y-%m-%d %H:%M:%S")),
        Value::Date(d) => format!("'{}'", d.format("%Y-%m-%d")),
        Value::Time(t) => format!("'{}'", t.format("%H:%M:%S")),
        Value::ObjectId(id) => mysql_text_literal(id),
        Value::Unsupported(_) => "NULL".to_string(),
        Value::Array(arr) => {
            let json = serde_json::to_string(arr).unwrap_or_else(|_| "[]".to_string());
            mysql_text_literal(&json)
        }
        Value::Document(doc) => {
            let json = serde_json::to_string(doc).unwrap_or_else(|_| "{}".to_string());
            mysql_text_literal(&json)
        }
    }
}

/// Parse MySQL `enum('a','b','c')` or `set('x','y')` column types into a list of values.
fn parse_mysql_enum_or_set(column_type: &str) -> Option<Vec<String>> {
    let lower = column_type.to_lowercase();
    let inner = if lower.starts_with("enum(") && lower.ends_with(')') {
        &column_type[5..column_type.len() - 1]
    } else if lower.starts_with("set(") && lower.ends_with(')') {
        &column_type[4..column_type.len() - 1]
    } else {
        return None;
    };

    let values: Vec<String> = inner
        .split(',')
        .map(|s| {
            let trimmed = s.trim();
            if (trimmed.starts_with('\'') && trimmed.ends_with('\''))
                || (trimmed.starts_with('"') && trimmed.ends_with('"'))
            {
                trimmed[1..trimmed.len() - 1]
                    .replace("''", "'")
                    .replace("\\\\", "\\")
            } else {
                trimmed.to_string()
            }
        })
        .collect();

    Some(values)
}

/// Quote an identifier (table/column name) for MySQL using backticks.
fn mysql_quote_ident(ident: &str) -> String {
    debug_assert!(!ident.is_empty(), "identifier cannot be empty");
    format!("`{}`", ident.replace('`', "``"))
}

fn use_database_statement(database: &str) -> Result<String, DbError> {
    if database.is_empty() {
        return Err(DbError::query_failed("database name cannot be empty"));
    }

    Ok(format!("USE {}", mysql_quote_ident(database)))
}

fn show_index_statement(database: &str, table: &str) -> String {
    format!(
        "SHOW INDEX FROM {}",
        mysql_qualified_name(Some(database), table)
    )
}

/// `SHOW CREATE FUNCTION` or `SHOW CREATE PROCEDURE` for a routine, which takes no
/// `?` placeholders, so both names are quoted as identifiers.
fn show_create_routine_statement(routine_type: &str, schema: &str, name: &str) -> String {
    let kind = if routine_type == "FUNCTION" {
        "FUNCTION"
    } else {
        "PROCEDURE"
    };

    format!(
        "SHOW CREATE {kind} {}",
        mysql_qualified_name(Some(schema), name)
    )
}

/// A quoted name for a `--` comment line: a line break would end the comment
/// and start a statement when the text is later run.
fn comment_identifier(name: &str) -> String {
    mysql_quote_ident(&name.replace(['\n', '\r'], " "))
}

fn routine_not_found_note(schema: &str, name: &str) -> String {
    format!(
        "-- Routine {} not found in schema {}.\n",
        comment_identifier(name),
        comment_identifier(schema)
    )
}

/// Build a qualified table name for MySQL.
fn mysql_qualified_name(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(s) => format!("{}.{}", mysql_quote_ident(s), mysql_quote_ident(name)),
        None => mysql_quote_ident(name),
    }
}

/// Renders a MySQL string literal that is safe under ALL `sql_mode` settings,
/// including `NO_BACKSLASH_ESCAPES`.
///
/// If the value contains a single quote, a backslash, or any control character
/// (which includes NUL), it is emitted as a hex string literal `_utf8mb4 X'<hex>'` — a form
/// MySQL interprets identically regardless of `sql_mode`. Otherwise the value has no
/// characters needing escaping and is emitted verbatim inside single quotes, keeping
/// the common case human-readable.
///
/// Backslash-escaping (`\'`) is deliberately NOT used: under `NO_BACKSLASH_ESCAPES`
/// the server treats `\` as literal, turning `\'` into a string terminator and
/// reopening injection. Quote-doubling-without-backslash is also rejected: under the
/// DEFAULT mode a trailing backslash would escape the doubled closing quote. Conditional
/// hex is the only form correct under BOTH modes.
///
/// A bare `X'..'` is a binary string, which MySQL stores byte-for-byte: a UTF-8
/// default in a latin1 column would be stored mis-encoded. The `_utf8mb4`
/// introducer types the bytes as UTF-8 text, so the server transcodes them to
/// the target column's character set.
fn mysql_text_literal(s: &str) -> String {
    if s.chars().any(|c| c == '\'' || c == '\\' || c.is_control()) {
        format!("_utf8mb4 X'{}'", hex::encode(s.as_bytes()))
    } else {
        format!("'{}'", s)
    }
}

const GENERATED_COLUMN_NAME_PREFIX: &str = "c:";

/// Column names from the rows of [`mysql_generated_columns_sql`], with the
/// guard prefix removed. A row that is not prefixed text is skipped.
fn generated_column_names(rows: Vec<Vec<Value>>) -> Vec<String> {
    rows.into_iter()
        .filter_map(|row| match row.into_iter().next() {
            Some(Value::Text(prefixed)) => prefixed
                .strip_prefix(GENERATED_COLUMN_NAME_PREFIX)
                .map(str::to_string),
            _ => None,
        })
        .collect()
}

/// The columns MySQL and MariaDB compute and reject explicit values for
/// (`GENERATED ALWAYS AS (...) STORED|VIRTUAL`), in column order. `EXTRA`
/// reads `STORED GENERATED` / `VIRTUAL GENERATED`, and MariaDB may report
/// `PERSISTENT`. A bare `%GENERATED%` match would also catch
/// `DEFAULT_GENERATED`, an expression default that accepts explicit values.
///
/// Each name is selected behind [`GENERATED_COLUMN_NAME_PREFIX`]: the result
/// reader decodes a text cell that looks like a number into an integer, which
/// would drop a column named `123` and lose the zero of `0123`. A prefixed
/// value can never parse as a number, so it always comes back as text.
fn mysql_generated_columns_sql(schema: Option<&str>, table: &str) -> String {
    let schema = match schema {
        Some(schema) => mysql_text_literal(schema),
        None => "DATABASE()".to_string(),
    };

    format!(
        "SELECT CONCAT('{GENERATED_COLUMN_NAME_PREFIX}', COLUMN_NAME) \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = {schema} AND TABLE_NAME = {} \
         AND (EXTRA LIKE '%STORED GENERATED%' OR EXTRA LIKE '%VIRTUAL GENERATED%' \
         OR EXTRA LIKE '%PERSISTENT%') \
         ORDER BY ORDINAL_POSITION",
        mysql_text_literal(table)
    )
}

fn fetch_tables_shallow(conn: &mut Conn, database: &str) -> Result<Vec<TableInfo>, DbError> {
    let query = r"
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = ?
          AND table_type = 'BASE TABLE'
        ORDER BY table_name
    ";

    let table_names: Vec<String> = conn
        .exec(query, (database,))
        .map_err(|e| format_mysql_query_error(&e))?;

    Ok(table_names
        .into_iter()
        .map(|name| TableInfo {
            name,
            schema: Some(database.to_string()),
            columns: None,
            indexes: None,
            foreign_keys: None,
            constraints: None,
            sample_fields: None,
            presentation: dbflux_core::CollectionPresentation::DataGrid,
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        })
        .collect())
}

fn fetch_views(conn: &mut Conn, database: &str) -> Result<Vec<ViewInfo>, DbError> {
    let query = r"
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = ?
          AND table_type = 'VIEW'
        ORDER BY table_name
    ";

    let view_names: Vec<String> = conn
        .exec(query, (database,))
        .map_err(|e| format_mysql_query_error(&e))?;

    Ok(view_names
        .into_iter()
        .map(|name| ViewInfo {
            name,
            schema: Some(database.to_string()),
        })
        .collect())
}

fn fetch_columns(conn: &mut Conn, database: &str, table: &str) -> Result<Vec<ColumnInfo>, DbError> {
    type ColumnMetadataRow = (
        String,
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    );

    let server_version: Option<String> = conn
        .query_first("SELECT VERSION()")
        .map_err(|e| format_mysql_query_error(&e))?;
    let server_quotes_literal_defaults = server_version
        .as_deref()
        .is_some_and(|version| version.to_ascii_lowercase().contains("mariadb"));

    let query = r"
        SELECT
            column_name,
            column_type,
            is_nullable,
            column_default,
            column_key,
            extra
        FROM information_schema.columns
        WHERE table_schema = ?
          AND table_name = ?
        ORDER BY ordinal_position
    ";

    let rows: Vec<ColumnMetadataRow> = conn
        .exec(query, (database, table))
        .map_err(|e| format_mysql_query_error(&e))?;

    log::debug!(
        "[MYSQL] Fetched {} columns for {}.{}",
        rows.len(),
        database,
        table
    );

    Ok(rows
        .into_iter()
        .map(|(name, type_name, nullable, default, key, extra)| {
            let is_pk = key.as_deref() == Some("PRI");
            if is_pk {
                log::info!(
                    "[MYSQL] Column '{}' has Key='{:?}' -> is_primary_key={}",
                    name,
                    key,
                    is_pk
                );
            }
            let enum_values = parse_mysql_enum_or_set(&type_name);
            let default_value = column_default_as_sql_for_type(
                default,
                &type_name,
                extra.as_deref().unwrap_or_default(),
                server_quotes_literal_defaults,
            );

            ColumnInfo {
                name,
                type_name,
                nullable: nullable == "YES",
                default_value,
                is_primary_key: is_pk,
                enum_values,
            }
        })
        .collect())
}

/// Returns a column default as SQL text, the form `ColumnInfo::default_value`
/// holds for every driver.
///
/// MySQL 8 reports a literal default unquoted (`pending`, `00123`) and marks an
/// expression default with `DEFAULT_GENERATED` in `EXTRA`; MySQL 5.7 has no
/// such marker but only allows `CURRENT_TIMESTAMP` as an expression default,
/// and only on temporal columns. MariaDB 10.2.7+ already quotes literals and
/// writes expressions bare.
fn column_default_as_sql_for_type(
    default: Option<String>,
    column_type: &str,
    extra: &str,
    server_quotes_literal_defaults: bool,
) -> Option<String> {
    let default = default?;

    if server_quotes_literal_defaults || extra.to_ascii_uppercase().contains("DEFAULT_GENERATED") {
        return Some(default);
    }

    let column_type = column_type.to_ascii_lowercase();
    let is_temporal_column = ["timestamp", "datetime", "date", "time"]
        .iter()
        .any(|prefix| column_type.starts_with(prefix));
    let upper = default.to_ascii_uppercase();
    let is_timestamp_function = ["CURRENT_TIMESTAMP", "NOW(", "LOCALTIME"]
        .iter()
        .any(|prefix| upper.starts_with(prefix));
    if is_temporal_column && is_timestamp_function {
        return Some(default);
    }

    Some(mysql_text_literal(&default))
}

fn fetch_indexes(conn: &mut Conn, database: &str, table: &str) -> Result<Vec<IndexInfo>, DbError> {
    let query = show_index_statement(database, table);

    let rows: Vec<mysql::Row> = conn
        .query(&query)
        .map_err(|e| format_mysql_query_error(&e))?;

    let mut indexes_map: std::collections::HashMap<String, IndexInfo> =
        std::collections::HashMap::new();

    for row in rows {
        let key_name: String = row.get("Key_name").unwrap_or_default();
        let column_name: Option<String> = row.get("Column_name").flatten();
        let expression: Option<String> = row.get("Expression").flatten();
        let non_unique: i32 = row.get("Non_unique").unwrap_or(1);

        let entry = indexes_map
            .entry(key_name.clone())
            .or_insert_with(|| IndexInfo {
                name: key_name,
                columns: Vec::new(),
                is_unique: non_unique == 0,
                is_primary: false,
            });

        if let Some(key_part) = index_key_part_label(column_name, expression) {
            entry.columns.push(key_part);
        }
    }

    // Mark PRIMARY as primary
    if let Some(pk) = indexes_map.get_mut("PRIMARY") {
        pk.is_primary = true;
    }

    Ok(indexes_map.into_values().collect())
}

/// `_rowid` when the table's key makes it valid, otherwise nothing.
///
/// MySQL resolves `_rowid` to a primary key made of one integer column, or,
/// without a primary key, to the first `UNIQUE NOT NULL` index when that index
/// is one integer column
/// (<https://dev.mysql.com/doc/refman/8.4/en/create-index.html>). `SHOW INDEX`
/// loses which unique index comes first, so without a primary key `_rowid` is
/// declared only when every `UNIQUE NOT NULL` index is one integer column.
///
/// MariaDB documents `_rowid` only as the primary key
/// (<https://mariadb.com/docs/server/reference/sql-functions/pseudo-columns/_rowid>),
/// so it gets the primary-key rule alone.
fn rowid_pseudo_columns(
    kind: DbKind,
    columns: &[ColumnInfo],
    indexes: &[IndexInfo],
) -> Box<[String]> {
    let column = |name: &str| columns.iter().find(|column| column.name == name);

    let is_integer_column = |name: &str| {
        column(name).is_some_and(|column| {
            let base = column
                .type_name
                .split(['(', ' '])
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();

            matches!(
                base.as_str(),
                "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint"
            )
        })
    };

    let is_single_integer = |index: &IndexInfo| match index.columns.as_slice() {
        [only] => is_integer_column(only),
        _ => false,
    };

    let valid = match indexes.iter().find(|index| index.is_primary) {
        Some(primary) => is_single_integer(primary),
        None if kind == DbKind::MariaDB => false,
        None => {
            let unique: Vec<&IndexInfo> = indexes.iter().filter(|index| index.is_unique).collect();

            let every_part_is_a_column = unique
                .iter()
                .all(|index| index.columns.iter().all(|part| column(part).is_some()));

            let not_null: Vec<&IndexInfo> = unique
                .into_iter()
                .filter(|index| {
                    index
                        .columns
                        .iter()
                        .all(|part| column(part).is_some_and(|column| !column.nullable))
                })
                .collect();

            every_part_is_a_column
                && !not_null.is_empty()
                && not_null.iter().all(|index| is_single_integer(index))
        }
    };

    if valid {
        Box::new(["_rowid".to_string()])
    } else {
        Box::default()
    }
}

/// A functional key part (MySQL 8.0.13+) has a NULL column name and carries its
/// definition in `Expression`; it is shown parenthesised, as MySQL writes it in DDL.
fn index_key_part_label(column_name: Option<String>, expression: Option<String>) -> Option<String> {
    column_name.or_else(|| expression.map(|expression| format!("({})", expression)))
}

// Code generators

impl MysqlConnection {
    /// Runs an `EXPLAIN` of `explained` inside a transaction that is rolled back.
    ///
    /// Some servers (MySQL 5.7, for one) run a stored function that appears
    /// in a derived table while explaining, so a plain `EXPLAIN` of a query
    /// that calls a writing function would write and commit. An explained read
    /// runs in a read-only transaction, so the server refuses that write. An
    /// explained write cannot, because the server refuses to explain a write in
    /// a read-only transaction; it runs in a read-write transaction that is
    /// rolled back, which undoes the writes of transactional tables.
    ///
    /// With `Required` an explained text that is not read-only is refused
    /// before anything runs instead of being explained in a read-write
    /// transaction.
    fn execute_plan_statement(
        &self,
        sql: &str,
        explained: &str,
        read_only: dbflux_core::ReadOnlyEnforcement,
    ) -> Result<QueryResult, DbError> {
        let statements = QueryLanguage::Sql.split_statements(explained);
        let access = match ensure_read_only_statements(&statements) {
            Ok(()) => TransactionAccess::ReadOnly,
            Err(error) if read_only.is_required() => return Err(error),
            Err(_) => TransactionAccess::ReadWrite,
        };

        self.execute_plan_in_transaction(sql, access)
    }

    /// Runs `sql` in a transaction of the given access that is always rolled
    /// back, with the session's EXPLAIN JSON version pinned to 1.
    fn execute_plan_in_transaction(
        &self,
        sql: &str,
        access: TransactionAccess,
    ) -> Result<QueryResult, DbError> {
        self.cancelled.store(false, Ordering::SeqCst);
        let start = Instant::now();

        let mut state = match self.query_conn.lock() {
            Ok(guard) => guard,
            Err(poison_err) => poison_err.into_inner(),
        };

        if state.table_locks_possible {
            return Err(DbError::NotSupported(
                "MySQL/MariaDB: a query plan cannot run while this session may hold LOCK TABLES locks, which START TRANSACTION would release; run UNLOCK TABLES first. The request was rejected before execution".to_string(),
            ));
        }

        let statements = QueryLanguage::Sql.split_statements(sql);
        // MySQL 8.3+ can return a different JSON shape when the session asks
        // for `explain_json_format_version = 2`; the plan parser reads version 1.
        let restore_version = pin_json_format_version(&mut state.conn);

        let result = mysql_execute_rolled_back(
            &mut state.conn,
            sql,
            &statements,
            access,
            start,
            &self.cancelled,
            None,
        );

        if let Some(previous) = restore_version
            && let Err(error) = state.conn.query_drop(format!(
                "SET SESSION explain_json_format_version = {previous}"
            ))
        {
            log::warn!("[PLAN] could not restore explain_json_format_version: {error}");
        }

        result
    }

    fn mysql_generate_create_table(&self, table: &TableInfo) -> Result<String, DbError> {
        let mut conn = self
            .catalog_conn
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let table_ref = MysqlDialect.qualified_table(table.schema.as_deref(), &table.name);
        let query = format!("SHOW CREATE TABLE {}", table_ref);

        let result: Option<(String, String)> = conn
            .query_first(&query)
            .map_err(|e| format_mysql_query_error(&e))?;

        match result {
            Some((_, create_statement)) => Ok(format!("{};\n", create_statement)),
            None => Err(DbError::query_failed(format!(
                "Could not get CREATE TABLE for {}",
                table_ref
            ))),
        }
    }
}

fn fetch_foreign_keys(
    conn: &mut Conn,
    database: &str,
    table: &str,
) -> Result<Vec<ForeignKeyInfo>, DbError> {
    let query = r"
        SELECT
            kcu.CONSTRAINT_NAME,
            kcu.COLUMN_NAME,
            kcu.REFERENCED_TABLE_SCHEMA,
            kcu.REFERENCED_TABLE_NAME,
            kcu.REFERENCED_COLUMN_NAME,
            rc.DELETE_RULE,
            rc.UPDATE_RULE
        FROM information_schema.KEY_COLUMN_USAGE kcu
        JOIN information_schema.REFERENTIAL_CONSTRAINTS rc
            ON kcu.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
            AND kcu.TABLE_SCHEMA = rc.CONSTRAINT_SCHEMA
        WHERE kcu.TABLE_SCHEMA = ?
            AND kcu.TABLE_NAME = ?
            AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
        ORDER BY kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION
    ";

    let rows: Vec<mysql::Row> = conn
        .exec(query, (database, table))
        .map_err(|e| format_mysql_query_error(&e))?;

    let mut builder = ForeignKeyBuilder::new();

    for row in rows {
        let constraint_name: String = row.get("CONSTRAINT_NAME").unwrap_or_default();
        let column_name: String = row.get("COLUMN_NAME").unwrap_or_default();
        let ref_schema: Option<String> =
            row.get_opt("REFERENCED_TABLE_SCHEMA").and_then(|r| r.ok());
        let ref_table: String = row.get("REFERENCED_TABLE_NAME").unwrap_or_default();
        let ref_column: String = row.get("REFERENCED_COLUMN_NAME").unwrap_or_default();
        let on_delete: Option<String> =
            default_referential_action_as_none(row.get_opt("DELETE_RULE").and_then(|r| r.ok()));
        let on_update: Option<String> =
            default_referential_action_as_none(row.get_opt("UPDATE_RULE").and_then(|r| r.ok()));

        builder.add_column(
            constraint_name,
            column_name,
            ref_schema,
            ref_table,
            ref_column,
            on_update,
            on_delete,
        );
    }

    Ok(builder.build_sorted())
}

/// `CHECK_CONSTRAINTS` exists only from MySQL 8.0.16 and MariaDB 10.2.22
/// (10.3.10 in the 10.3 series). Older MySQL parses `CHECK` but never stores
/// it; older MariaDB stores it and lists it in `TABLE_CONSTRAINTS`, but has no
/// table to read its clause from.
const CONSTRAINTS_QUERY: &str = r"
    SELECT
        tc.CONSTRAINT_NAME,
        tc.CONSTRAINT_TYPE,
        GROUP_CONCAT(kcu.COLUMN_NAME ORDER BY kcu.ORDINAL_POSITION) as COLUMNS,
        cc.CHECK_CLAUSE
    FROM information_schema.TABLE_CONSTRAINTS tc
    LEFT JOIN information_schema.KEY_COLUMN_USAGE kcu
        ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
        AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
        AND tc.TABLE_NAME = kcu.TABLE_NAME
    LEFT JOIN information_schema.CHECK_CONSTRAINTS cc
        ON tc.CONSTRAINT_NAME = cc.CONSTRAINT_NAME
        AND tc.CONSTRAINT_SCHEMA = cc.CONSTRAINT_SCHEMA
    WHERE tc.TABLE_SCHEMA = ?
        AND tc.TABLE_NAME = ?
        AND tc.CONSTRAINT_TYPE IN ('UNIQUE', 'CHECK')
    GROUP BY tc.CONSTRAINT_NAME, tc.CONSTRAINT_TYPE, cc.CHECK_CLAUSE
    ORDER BY tc.CONSTRAINT_NAME
";

const CONSTRAINTS_WITHOUT_CHECK_CLAUSE_QUERY: &str = r"
    SELECT
        tc.CONSTRAINT_NAME,
        tc.CONSTRAINT_TYPE,
        GROUP_CONCAT(kcu.COLUMN_NAME ORDER BY kcu.ORDINAL_POSITION) as COLUMNS,
        NULL as CHECK_CLAUSE
    FROM information_schema.TABLE_CONSTRAINTS tc
    LEFT JOIN information_schema.KEY_COLUMN_USAGE kcu
        ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME
        AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA
        AND tc.TABLE_NAME = kcu.TABLE_NAME
    WHERE tc.TABLE_SCHEMA = ?
        AND tc.TABLE_NAME = ?
        AND tc.CONSTRAINT_TYPE IN ('UNIQUE', 'CHECK')
    GROUP BY tc.CONSTRAINT_NAME, tc.CONSTRAINT_TYPE
    ORDER BY tc.CONSTRAINT_NAME
";

/// InnoDB treats `RESTRICT` and `NO ACTION` identically, but MySQL 8 reports
/// `NO ACTION` while MariaDB and 5.7 report `RESTRICT`; both become `None`, the
/// default other drivers report, so a diff across servers sees no change.
fn default_referential_action_as_none(action: Option<String>) -> Option<String> {
    action.filter(|value| {
        let value = value.trim();
        !value.eq_ignore_ascii_case("RESTRICT") && !value.eq_ignore_ascii_case("NO ACTION")
    })
}

fn fetch_constraints(
    conn: &mut Conn,
    database: &str,
    table: &str,
) -> Result<Vec<ConstraintInfo>, DbError> {
    let rows: Vec<mysql::Row> = match conn.exec(CONSTRAINTS_QUERY, (database, table)) {
        Ok(rows) => rows,
        Err(mysql::Error::MySqlError(server_error))
            if server_error.code == mysql::ServerError::ER_UNKNOWN_TABLE as u16 =>
        {
            conn.exec(CONSTRAINTS_WITHOUT_CHECK_CLAUSE_QUERY, (database, table))
                .map_err(|e| format_mysql_query_error(&e))?
        }
        Err(e) => return Err(format_mysql_query_error(&e)),
    };

    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let name: String = row.get("CONSTRAINT_NAME")?;
            let constraint_type: String = row.get("CONSTRAINT_TYPE")?;
            let columns_str: Option<String> = row.get_opt("COLUMNS").and_then(|r| r.ok());
            let check_clause: Option<String> = row.get_opt("CHECK_CLAUSE").and_then(|r| r.ok());

            let kind = match constraint_type.as_str() {
                "UNIQUE" => ConstraintKind::Unique,
                "CHECK" => ConstraintKind::Check,
                _ => return None,
            };

            let columns = columns_str
                .map(|s| s.split(',').map(|c| c.trim().to_string()).collect())
                .unwrap_or_default();

            Some(ConstraintInfo {
                name,
                kind,
                columns,
                check_clause,
            })
        })
        .collect())
}

fn fetch_schema_indexes(conn: &mut Conn, database: &str) -> Result<Vec<SchemaIndexInfo>, DbError> {
    let query = r"
        SELECT
            s.INDEX_NAME,
            s.TABLE_NAME,
            GROUP_CONCAT(s.COLUMN_NAME ORDER BY s.SEQ_IN_INDEX) as COLUMNS,
            s.NON_UNIQUE
        FROM information_schema.STATISTICS s
        WHERE s.TABLE_SCHEMA = ?
        GROUP BY s.INDEX_NAME, s.TABLE_NAME, s.NON_UNIQUE
        ORDER BY s.TABLE_NAME, s.INDEX_NAME
    ";

    let rows: Vec<mysql::Row> = conn
        .exec(query, (database,))
        .map_err(|e| format_mysql_query_error(&e))?;

    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let name: String = row.get("INDEX_NAME")?;
            let table_name: String = row.get("TABLE_NAME")?;
            let columns_str: Option<String> = row.get_opt("COLUMNS").and_then(|r| r.ok());
            let non_unique: i32 = row.get("NON_UNIQUE").unwrap_or(1);

            let columns: Vec<String> = columns_str?
                .split(',')
                .map(|s| s.trim().to_string())
                .collect();
            let is_unique = non_unique == 0;
            let is_primary = name == "PRIMARY";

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

fn fetch_schema_foreign_keys(
    conn: &mut Conn,
    database: &str,
) -> Result<Vec<SchemaForeignKeyInfo>, DbError> {
    let query = r"
        SELECT
            kcu.CONSTRAINT_NAME,
            kcu.TABLE_NAME,
            kcu.COLUMN_NAME,
            kcu.REFERENCED_TABLE_SCHEMA,
            kcu.REFERENCED_TABLE_NAME,
            kcu.REFERENCED_COLUMN_NAME,
            rc.DELETE_RULE,
            rc.UPDATE_RULE
        FROM information_schema.KEY_COLUMN_USAGE kcu
        JOIN information_schema.REFERENTIAL_CONSTRAINTS rc
            ON kcu.CONSTRAINT_NAME = rc.CONSTRAINT_NAME
            AND kcu.TABLE_SCHEMA = rc.CONSTRAINT_SCHEMA
        WHERE kcu.TABLE_SCHEMA = ?
            AND kcu.REFERENCED_TABLE_NAME IS NOT NULL
        ORDER BY kcu.TABLE_NAME, kcu.CONSTRAINT_NAME, kcu.ORDINAL_POSITION
    ";

    let rows: Vec<mysql::Row> = conn
        .exec(query, (database,))
        .map_err(|e| format_mysql_query_error(&e))?;

    let mut builder = SchemaForeignKeyBuilder::new();

    for row in rows {
        let constraint_name: String = row.get("CONSTRAINT_NAME").unwrap_or_default();
        let table_name: String = row.get("TABLE_NAME").unwrap_or_default();
        let column_name: String = row.get("COLUMN_NAME").unwrap_or_default();
        let ref_schema: Option<String> =
            row.get_opt("REFERENCED_TABLE_SCHEMA").and_then(|r| r.ok());
        let ref_table: String = row.get("REFERENCED_TABLE_NAME").unwrap_or_default();
        let ref_column: String = row.get("REFERENCED_COLUMN_NAME").unwrap_or_default();
        let on_delete: Option<String> =
            default_referential_action_as_none(row.get_opt("DELETE_RULE").and_then(|r| r.ok()));
        let on_update: Option<String> =
            default_referential_action_as_none(row.get_opt("UPDATE_RULE").and_then(|r| r.ok()));

        builder.add_column(
            table_name,
            constraint_name,
            column_name,
            ref_schema,
            ref_table,
            ref_column,
            on_update,
            on_delete,
        );
    }

    Ok(builder.build())
}

/// Fetch all routines (stored procedures and user-defined functions) for `database`
/// from `information_schema.ROUTINES`.
///
/// In MySQL the schema IS the database; `ROUTINE_SCHEMA` holds the database name.
/// MySQL's `information_schema.ROUTINES` only contains FUNCTION and PROCEDURE rows —
/// aggregate and window functions are not listed (they exist in MySQL 8.0+ via
/// `CREATE AGGREGATE FUNCTION` but that uses a UDF plugin mechanism not surfaced in
/// `information_schema.ROUTINES`).
///
/// Parameters are fetched from `information_schema.PARAMETERS` for each routine
/// (ORDINAL_POSITION > 0 excludes the implicit return-type row for functions).
fn fetch_schema_routines(conn: &mut Conn, database: &str) -> Result<Vec<RoutineInfo>, DbError> {
    let routines_query = r"
        SELECT
            ROUTINE_NAME,
            ROUTINE_TYPE,
            DTD_IDENTIFIER,
            SPECIFIC_NAME
        FROM information_schema.ROUTINES
        WHERE ROUTINE_SCHEMA = ?
        ORDER BY ROUTINE_NAME
    ";

    let routine_rows: Vec<mysql::Row> = conn
        .exec(routines_query, (database,))
        .map_err(|e| format_mysql_query_error(&e))?;

    let params_query = r"
        SELECT
            SPECIFIC_NAME,
            DTD_IDENTIFIER
        FROM information_schema.PARAMETERS
        WHERE SPECIFIC_CATALOG = 'def'
          AND SPECIFIC_SCHEMA = ?
          AND ORDINAL_POSITION > 0
        ORDER BY SPECIFIC_NAME, ORDINAL_POSITION
    ";

    let param_rows: Vec<mysql::Row> = conn
        .exec(params_query, (database,))
        .map_err(|e| format_mysql_query_error(&e))?;

    // Build a map from SPECIFIC_NAME -> Vec<parameter DTD_IDENTIFIER>.
    let mut params_map: std::collections::HashMap<String, Vec<String>> =
        std::collections::HashMap::new();
    for row in param_rows {
        let specific_name: String = row.get("SPECIFIC_NAME").unwrap_or_default();
        let dtd: String = row.get("DTD_IDENTIFIER").unwrap_or_default();
        params_map.entry(specific_name).or_default().push(dtd);
    }

    let mut routines = Vec::with_capacity(routine_rows.len());

    for row in routine_rows {
        let name: String = row.get("ROUTINE_NAME").unwrap_or_default();
        let routine_type: String = row.get("ROUTINE_TYPE").unwrap_or_default();
        let dtd_identifier: Option<String> = row.get_opt("DTD_IDENTIFIER").and_then(|r| r.ok());
        let specific_name: String = row.get("SPECIFIC_NAME").unwrap_or_default();

        let kind = mysql_routine_type_to_kind(&routine_type);

        let parameter_types = params_map.get(&specific_name).cloned().unwrap_or_default();

        // DTD_IDENTIFIER holds the return type for FUNCTION rows; it is NULL for PROCEDUREs.
        let return_type_hint = match kind {
            RoutineKind::Function => dtd_identifier,
            _ => None,
        };

        routines.push(RoutineInfo {
            name,
            kind,
            specific_name,
            parameter_types,
            return_type_hint,
        });
    }

    Ok(routines)
}

/// Map a MySQL `information_schema.ROUTINES.ROUTINE_TYPE` string to `RoutineKind`.
///
/// MySQL only surfaces FUNCTION and PROCEDURE in `information_schema.ROUTINES`.
/// Any other value is mapped to `RoutineKind::Procedure` as a safe fallback.
fn mysql_routine_type_to_kind(routine_type: &str) -> RoutineKind {
    match routine_type {
        "FUNCTION" => RoutineKind::Function,
        _ => RoutineKind::Procedure,
    }
}

// =============================================================================
// Dependents introspection
// =============================================================================

/// Fetch objects that depend on `database.table` from a live MySQL/MariaDB connection.
///
/// Covers:
///  - Views that read the table. MySQL 8.0.13+ reports them in
///    `information_schema.VIEW_TABLE_USAGE`; MariaDB has no such table, so the
///    stored view definitions, which always name tables as `` `db`.`table` ``,
///    are searched instead.
///  - Tables with a foreign key referencing this table via `information_schema.KEY_COLUMN_USAGE`.
///
/// Triggers are not included.
pub fn fetch_dependents(
    conn: &mut Conn,
    database: &str,
    table: &str,
) -> Result<Vec<dbflux_core::RelationRef>, dbflux_core::DbError> {
    use dbflux_core::DbError;
    use mysql::prelude::Queryable;

    let view_rows: Vec<(String, String)> = match conn.exec(
        "SELECT DISTINCT VIEW_SCHEMA, VIEW_NAME
         FROM information_schema.VIEW_TABLE_USAGE
         WHERE TABLE_SCHEMA = ?
           AND TABLE_NAME   = ?
         ORDER BY VIEW_SCHEMA, VIEW_NAME",
        (database, table),
    ) {
        Ok(rows) => rows,
        Err(mysql::Error::MySqlError(server_error))
            if server_error.code == mysql::ServerError::ER_UNKNOWN_TABLE as u16 =>
        {
            conn.exec(
                "SELECT TABLE_SCHEMA, TABLE_NAME
                 FROM information_schema.VIEWS
                 WHERE LOCATE(CONCAT('`', ?, '`.`', ?, '`'), VIEW_DEFINITION) > 0
                 ORDER BY TABLE_SCHEMA, TABLE_NAME",
                (database, table),
            )
            .map_err(|e| DbError::QueryFailed(format!("fetch_dependents views: {}", e).into()))?
        }
        Err(e) => {
            return Err(DbError::QueryFailed(
                format!("fetch_dependents views: {}", e).into(),
            ));
        }
    };

    let fk_rows: Vec<(String, String)> = conn
        .exec(
            "SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME
             FROM information_schema.KEY_COLUMN_USAGE
             WHERE REFERENCED_TABLE_SCHEMA = ?
               AND REFERENCED_TABLE_NAME   = ?
             ORDER BY TABLE_SCHEMA, TABLE_NAME",
            (database, table),
        )
        .map_err(|e| DbError::QueryFailed(format!("fetch_dependents fk_children: {}", e).into()))?;

    Ok(dependents_from_rows(view_rows, fk_rows))
}

/// Map `(schema, name)` rows of dependent views and foreign-key child tables
/// to relation references, dropping duplicates.
fn dependents_from_rows(
    view_rows: Vec<(String, String)>,
    fk_rows: Vec<(String, String)>,
) -> Vec<dbflux_core::RelationRef> {
    use dbflux_core::{RelationKind, RelationRef};

    let views = view_rows.into_iter().map(|row| (RelationKind::View, row));
    let children = fk_rows
        .into_iter()
        .map(|row| (RelationKind::ForeignKeyChild, row));

    let mut dependents: Vec<RelationRef> = Vec::new();
    for (kind, (schema, name)) in views.chain(children) {
        let dependent = RelationRef {
            kind,
            qualified_name: format!("{}.{}", schema, name),
        };
        if !dependents.contains(&dependent) {
            dependents.push(dependent);
        }
    }
    dependents
}

/// Verdict for a single `SHOW GRANTS` line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GrantLineVerdict {
    /// The line grants at least one write-capable privilege
    /// (`INSERT`, `UPDATE`, `DELETE`, or `ALL PRIVILEGES`/`ALL`).
    Write,
    /// The line grants only privileges without write capability
    /// (e.g. `SELECT`, `SHOW VIEW`, `PROCESS`, `USAGE`).
    ReadOnly,
    /// The line grants a role rather than a direct privilege
    /// (e.g. `` GRANT `app_role`@`%` TO `user`@`%` ``). Roles are not
    /// resolved here, since doing so would require walking the role's own
    /// grants (and its own nested roles) on the server.
    Role,
    /// The line did not match the recognized `GRANT ... ON ... TO ...` or
    /// `GRANT <role> TO ...` shapes.
    Unparseable,
}

const MYSQL_WRITE_PRIVILEGES: [&str; 5] = ["ALL PRIVILEGES", "ALL", "INSERT", "UPDATE", "DELETE"];

/// Parses the privilege list out of a `GRANT <privileges> ON <scope> TO ...`
/// line, returning the individual privileges trimmed and upper-cased.
///
/// Returns `None` when the line has no `ON` clause, which is the shape used
/// by role grants (`GRANT <role> TO <user>`) rather than direct privilege
/// grants.
fn parse_mysql_grant_privileges(line: &str) -> Option<Vec<String>> {
    let trimmed = line.trim();
    let after_grant = trimmed.strip_prefix("GRANT ")?;
    let on_pos = after_grant.find(" ON ")?;
    let privilege_list = &after_grant[..on_pos];

    Some(
        privilege_list
            .split(',')
            .map(|privilege| privilege.trim().to_uppercase())
            .filter(|privilege| !privilege.is_empty())
            .collect(),
    )
}

/// Classifies a single `SHOW GRANTS` output line.
fn classify_mysql_grant_line(line: &str) -> GrantLineVerdict {
    let trimmed = line.trim();

    if !trimmed.to_uppercase().starts_with("GRANT ") {
        return GrantLineVerdict::Unparseable;
    }

    match parse_mysql_grant_privileges(trimmed) {
        Some(privileges) if privileges.is_empty() => GrantLineVerdict::Unparseable,
        Some(privileges) => {
            if privileges
                .iter()
                .any(|privilege| MYSQL_WRITE_PRIVILEGES.contains(&privilege.as_str()))
            {
                GrantLineVerdict::Write
            } else {
                GrantLineVerdict::ReadOnly
            }
        }
        None if trimmed.to_uppercase().contains(" TO ") => GrantLineVerdict::Role,
        None => GrantLineVerdict::Unparseable,
    }
}

/// Overall verdict from a full `SHOW GRANTS` output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MysqlGrantsVerdict {
    Writable,
    ReadOnly,
    Unknown,
}

/// Classifies the full set of `SHOW GRANTS` lines for the connected user.
///
/// Any line granting a write-capable privilege makes the whole result
/// `Writable`. Otherwise, any directly-granted (non-role) privilege makes it
/// `ReadOnly`. When only role grants are present — or no grants parse at all
/// — the result is `Unknown`, because resolving a role's effective
/// privileges would require walking that role's own (and its nested roles')
/// grants on the server, which this probe does not do.
fn classify_mysql_grants(grants: &[String]) -> MysqlGrantsVerdict {
    let mut saw_direct_privilege = false;

    for line in grants {
        match classify_mysql_grant_line(line) {
            GrantLineVerdict::Write => return MysqlGrantsVerdict::Writable,
            GrantLineVerdict::ReadOnly => saw_direct_privilege = true,
            GrantLineVerdict::Role | GrantLineVerdict::Unparseable => {}
        }
    }

    if saw_direct_privilege {
        MysqlGrantsVerdict::ReadOnly
    } else {
        MysqlGrantsVerdict::Unknown
    }
}

/// Returns whether any directly-granted line in `grants` includes `privilege`
/// (or a superseding `ALL PRIVILEGES`/`ALL`).
fn mysql_grants_include_privilege(grants: &[String], privilege: &str) -> bool {
    grants.iter().any(|line| {
        parse_mysql_grant_privileges(line.trim()).is_some_and(|privileges| {
            privileges.iter().any(|granted| {
                granted == privilege || granted == "ALL PRIVILEGES" || granted == "ALL"
            })
        })
    })
}

/// Resolves `WritePrivilege` from the `read_only`/`super_read_only` server
/// variables and the connected user's `SHOW GRANTS` output.
///
/// Decision table:
///
/// | `super_read_only` | `read_only` | `SUPER`/`CONNECTION_ADMIN` grant | grants verdict | result     |
/// |--------------------|-------------|----------------------------------|-----------------|------------|
/// | `Some(true)`       | any         | any                              | any             | `ReadOnly` |
/// | `Some(false)`/`None` | `true`    | absent                           | any             | `ReadOnly` |
/// | `Some(false)`/`None` | `true`    | present                          | `Writable`      | `Writable` |
/// | `Some(false)`/`None` | `true`    | present                          | `ReadOnly`      | `ReadOnly` |
/// | `Some(false)`/`None` | `true`    | present                          | `Unknown`       | `Unknown`  |
/// | `Some(false)`/`None` | `false`   | n/a                              | `Writable`      | `Writable` |
/// | `Some(false)`/`None` | `false`   | n/a                              | `ReadOnly`      | `ReadOnly` |
/// | `Some(false)`/`None` | `false`   | n/a                              | `Unknown`       | `Unknown`  |
///
/// `super_read_only` is `None` on MariaDB, which has no such variable; it is
/// treated the same as `Some(false)`.
fn resolve_write_privilege(
    read_only: bool,
    super_read_only: Option<bool>,
    grants: &[String],
) -> dbflux_core::WritePrivilege {
    use dbflux_core::WritePrivilege;

    if super_read_only == Some(true) {
        return WritePrivilege::ReadOnly;
    }

    if read_only {
        let has_super_bypass = mysql_grants_include_privilege(grants, "SUPER")
            || mysql_grants_include_privilege(grants, "CONNECTION_ADMIN");

        if !has_super_bypass {
            return WritePrivilege::ReadOnly;
        }
    }

    match classify_mysql_grants(grants) {
        MysqlGrantsVerdict::Writable => WritePrivilege::Writable,
        MysqlGrantsVerdict::ReadOnly => WritePrivilege::ReadOnly,
        MysqlGrantsVerdict::Unknown => WritePrivilege::Unknown,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_new_connection_starts_with_preferred() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        assert_eq!(driver.new_connection_ssl_mode(), Some("PREFERRED"));
        assert!(
            driver
                .metadata()
                .ssl_modes
                .is_some_and(|modes| modes.iter().any(|option| option.id == "PREFERRED"))
        );
    }

    #[test]
    fn a_missing_ssl_mode_still_resolves_to_preferred() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        let mode_of = |values: &[(&str, &str)]| {
            let values = values
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            match driver.build_config(&values) {
                Ok(DbConfig::MySQL { ssl_mode, .. }) => ssl_mode,
                other => panic!("unexpected config: {other:?}"),
            }
        };
        let expected = Some("PREFERRED".to_string());

        // What an import and headless creation build from values without a mode.
        let form = [
            ("host", "db.example.com"),
            ("port", "1234"),
            ("user", "app"),
            ("database", "app"),
        ];
        assert_eq!(mode_of(&form), expected);

        let uri = "mysql://app@db.example.com/app";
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
        if let DbConfig::MySQL { ssl_mode, .. } = &mut config {
            *ssl_mode = None;
        }
        let extracted = super::extract_mysql_config(&config);
        assert_eq!(extracted.expect("extract").ssl_mode, "PREFERRED");
    }

    #[test]
    fn a_new_mariadb_connection_starts_with_preferred() {
        let driver = MysqlDriver::new(DbKind::MariaDB);
        assert_eq!(driver.new_connection_ssl_mode(), Some("PREFERRED"));
    }

    #[test]
    fn ssl_modes_declare_what_they_verify() {
        use dbflux_core::ServerVerification as V;

        for metadata in [&*super::MYSQL_METADATA, &*super::MARIADB_METADATA] {
            let declared: Vec<_> = metadata
                .ssl_modes
                .into_iter()
                .flatten()
                .map(|mode| (mode.id, mode.verifies))
                .collect();

            assert_eq!(
                declared,
                [
                    ("DISABLED", V::Unencrypted),
                    ("PREFERRED", V::Unverified),
                    ("REQUIRED", V::Unverified),
                    ("VERIFY_CA", V::Certificate),
                    ("VERIFY_IDENTITY", V::CertificateAndHost),
                ],
                "{}",
                metadata.id
            );
        }
    }

    #[test]
    fn use_database_statement_escapes_backticks() {
        assert_eq!(
            super::use_database_statement("shop").expect("valid name"),
            "USE `shop`"
        );
        assert_eq!(
            super::use_database_statement("x`; DROP DATABASE prod; -- ").expect("valid name"),
            "USE `x``; DROP DATABASE prod; -- `"
        );
    }

    #[test]
    fn use_database_statement_rejects_an_empty_name() {
        let error = super::use_database_statement("").expect_err("empty name");
        assert!(error.to_string().contains("database name cannot be empty"));
    }

    #[test]
    fn mysql_dialect_declares_backslash_string_escapes() {
        use dbflux_core::SqlDialect;

        assert!(super::MysqlDialect.string_backslash_escapes());
    }

    #[test]
    fn show_index_statement_escapes_backticks() {
        assert_eq!(
            super::show_index_statement("shop", "orders"),
            "SHOW INDEX FROM `shop`.`orders`"
        );
        assert_eq!(
            super::show_index_statement("s`b", "t`; DROP TABLE users; -- "),
            "SHOW INDEX FROM `s``b`.`t``; DROP TABLE users; -- `"
        );
    }

    #[test]
    fn column_defaults_are_returned_as_sql_text() {
        use super::column_default_as_sql_for_type;

        let own = |value: &str| Some(value.to_string());

        assert_eq!(
            column_default_as_sql_for_type(None, "varchar(20)", "", false),
            None
        );
        assert_eq!(
            column_default_as_sql_for_type(own("pending"), "varchar(20)", "", false),
            own("'pending'")
        );
        assert_eq!(
            column_default_as_sql_for_type(own("00123"), "varchar(20)", "", false),
            own("'00123'")
        );
        assert_eq!(
            column_default_as_sql_for_type(own("it's"), "varchar(20)", "", false),
            Some(super::mysql_text_literal("it's"))
        );
        assert_eq!(
            column_default_as_sql_for_type(
                own("uuid()"),
                "varchar(20)",
                "DEFAULT_GENERATED",
                false
            ),
            own("uuid()")
        );
        assert_eq!(
            column_default_as_sql_for_type(
                own("CURRENT_TIMESTAMP"),
                "timestamp",
                "on update CURRENT_TIMESTAMP",
                false
            ),
            own("CURRENT_TIMESTAMP")
        );
        assert_eq!(
            column_default_as_sql_for_type(own("'pending'"), "varchar(20)", "", true),
            own("'pending'")
        );
        assert_eq!(
            column_default_as_sql_for_type(own("uuid()"), "varchar(20)", "", true),
            own("uuid()")
        );
    }

    #[test]
    fn literal_defaults_survive_backslashes_and_timestamp_lookalikes() {
        use super::{column_default_as_sql_for_type, mysql_text_literal};

        let own = |value: &str| Some(value.to_string());

        assert_eq!(
            column_default_as_sql_for_type(own("a\\nb"), "varchar(20)", "", false),
            Some(mysql_text_literal("a\\nb"))
        );
        assert_eq!(
            column_default_as_sql_for_type(own("tail\\"), "varchar(20)", "", false),
            Some(mysql_text_literal("tail\\"))
        );
        assert_eq!(
            column_default_as_sql_for_type(own("CURRENT_TIMESTAMP"), "varchar(32)", "", false),
            own("'CURRENT_TIMESTAMP'")
        );
        assert_eq!(
            column_default_as_sql_for_type(own("CURRENT_TIMESTAMP"), "timestamp", "", false),
            own("CURRENT_TIMESTAMP")
        );
        assert_eq!(
            column_default_as_sql_for_type(own("CURRENT_TIMESTAMP(3)"), "datetime(3)", "", false),
            own("CURRENT_TIMESTAMP(3)")
        );
    }

    #[test]
    fn mysql_type_value_expressions() {
        use dbflux_core::SqlDialect as _;

        let dialect = &super::MYSQL_DIALECT;
        assert_eq!(
            dialect.type_value_expressions("datetime"),
            vec!["NOW()", "CURRENT_TIMESTAMP"]
        );
        assert_eq!(
            dialect.type_value_expressions("DATE"),
            vec!["CURDATE()", "CURRENT_DATE"]
        );
        assert_eq!(dialect.type_value_expressions("uuid"), vec!["UUID()"]);
        assert_eq!(dialect.type_value_expressions("varchar(20)"), vec!["''"]);
        assert_eq!(dialect.type_value_expressions("blob"), Vec::<&str>::new());
    }

    use super::rowid_pseudo_columns;
    use super::{
        GrantLineVerdict, MysqlCodeGenerator, MysqlDialect, MysqlDriver, MysqlGrantsVerdict,
        MysqlSslPaths, build_mysql_opts, classify_mysql_grant_line, classify_mysql_grants,
        dependents_from_rows, index_key_part_label, initial_database_from_opts,
        inject_password_into_mysql_uri, may_open_transaction, mysql_routine_type_to_kind,
        mysql_text_literal, normalize_mysql_tcp_host, plan_mysql_semantic_request,
        resolve_write_privilege,
    };
    use dbflux_core::{
        AddColumnRequest, AlterColumnRequest, CodeGenerator, DatabaseCategory, DbConfig, DbDriver,
        DbError, DbKind, DdlRejection, DefaultSpec, DropColumnRequest, FormValues, MutationRequest,
        OrderByColumn, QueryLanguage, RoutineKind, RowInsert, SemanticRequest, SqlDialect,
        SqlMutationGenerator, TableBrowseRequest, TableRef, TransferFamily, Value, WritePrivilege,
    };
    use mysql::{Conn, Opts, OptsBuilder};

    #[test]
    fn mysql_generated_columns_query_selects_stored_virtual_and_persistent_columns() {
        let sql = super::mysql_generated_columns_sql(Some("app"), "users");
        assert!(sql.contains("TABLE_SCHEMA = 'app'"), "{sql}");
        assert!(sql.contains("TABLE_NAME = 'users'"), "{sql}");
        assert!(sql.contains("STORED GENERATED"), "{sql}");
        assert!(sql.contains("VIRTUAL GENERATED"), "{sql}");
        assert!(sql.contains("PERSISTENT"), "{sql}");
        assert!(
            !sql.contains("'%GENERATED%'"),
            "DEFAULT_GENERATED columns accept explicit values: {sql}"
        );
        assert!(sql.ends_with("ORDER BY ORDINAL_POSITION"), "{sql}");
        assert!(
            super::mysql_generated_columns_sql(None, "users").contains("TABLE_SCHEMA = DATABASE()")
        );
    }

    #[test]
    fn mysql_generated_columns_query_prefixes_names_so_they_stay_text() {
        let sql = super::mysql_generated_columns_sql(None, "users");
        assert!(
            sql.starts_with("SELECT CONCAT('c:', COLUMN_NAME) FROM"),
            "{sql}"
        );
    }

    #[test]
    fn generated_column_names_strips_the_prefix_and_keeps_numeric_names() {
        let rows = vec![
            vec![Value::Text("c:123".to_string())],
            vec![Value::Text("c:0123".to_string())],
            vec![Value::Text("c:doubled".to_string())],
            vec![Value::Int(7)],
            vec![Value::Text("unprefixed".to_string())],
            vec![],
        ];

        assert_eq!(
            super::generated_column_names(rows),
            vec!["123".to_string(), "0123".to_string(), "doubled".to_string()]
        );
    }

    #[test]
    fn mysql_generated_columns_query_encodes_hostile_names_as_hex() {
        let hostile = "a'; DROP TABLE x; --\\";
        let sql = super::mysql_generated_columns_sql(Some(hostile), hostile);
        let encoded = hex::encode(hostile.as_bytes());
        assert_eq!(sql.matches(&format!("X'{encoded}'")).count(), 2, "{sql}");
        assert!(!sql.contains("DROP TABLE"), "{sql}");
    }

    #[test]
    fn dependents_from_rows_lists_views_then_deduplicated_foreign_key_children() {
        let pair = |schema: &str, name: &str| (schema.to_string(), name.to_string());
        let dependents = dependents_from_rows(
            vec![pair("shop", "orders_view")],
            vec![pair("shop", "order_items"), pair("shop", "order_items")],
        );

        assert_eq!(
            dependents,
            vec![
                dbflux_core::RelationRef {
                    kind: dbflux_core::RelationKind::View,
                    qualified_name: "shop.orders_view".to_string(),
                },
                dbflux_core::RelationRef {
                    kind: dbflux_core::RelationKind::ForeignKeyChild,
                    qualified_name: "shop.order_items".to_string(),
                },
            ]
        );
    }

    fn rowid_column(name: &str, type_name: &str, nullable: bool) -> dbflux_core::ColumnInfo {
        dbflux_core::ColumnInfo {
            name: name.to_string(),
            type_name: type_name.to_string(),
            nullable,
            is_primary_key: false,
            default_value: None,
            enum_values: None,
        }
    }

    fn rowid_index(name: &str, columns: &[&str], primary: bool) -> dbflux_core::IndexInfo {
        dbflux_core::IndexInfo {
            name: name.to_string(),
            columns: columns.iter().map(|column| column.to_string()).collect(),
            is_unique: true,
            is_primary: primary,
        }
    }

    /// `_rowid` conditions from
    /// <https://dev.mysql.com/doc/refman/8.4/en/create-index.html> and
    /// <https://mariadb.com/docs/server/reference/sql-functions/pseudo-columns/_rowid>.
    #[test]
    fn rowid_is_declared_only_for_a_single_integer_key() {
        let columns = [
            rowid_column("id", "bigint unsigned", false),
            rowid_column("code", "int(11)", false),
            rowid_column("slug", "varchar(32)", false),
            rowid_column("maybe", "int", true),
        ];
        let rowid = |kind: DbKind, indexes: &[dbflux_core::IndexInfo]| {
            rowid_pseudo_columns(kind, &columns, indexes)
        };
        let declared: Box<[String]> = Box::new(["_rowid".to_string()]);

        let integer_primary = [rowid_index("PRIMARY", &["id"], true)];
        assert_eq!(rowid(DbKind::MySQL, &integer_primary), declared);
        assert_eq!(rowid(DbKind::MariaDB, &integer_primary), declared);

        let text_primary = [
            rowid_index("PRIMARY", &["slug"], true),
            rowid_index("u_code", &["code"], false),
        ];
        assert!(rowid(DbKind::MySQL, &text_primary).is_empty());

        let composite_primary = [rowid_index("PRIMARY", &["id", "code"], true)];
        assert!(rowid(DbKind::MySQL, &composite_primary).is_empty());

        let integer_unique = [rowid_index("u_code", &["code"], false)];
        assert_eq!(rowid(DbKind::MySQL, &integer_unique), declared);
        assert!(rowid(DbKind::MariaDB, &integer_unique).is_empty());

        let mixed_unique = [
            rowid_index("u_slug", &["slug"], false),
            rowid_index("u_code", &["code"], false),
        ];
        assert!(rowid(DbKind::MySQL, &mixed_unique).is_empty());

        let nullable_unique = [rowid_index("u_maybe", &["maybe"], false)];
        assert!(rowid(DbKind::MySQL, &nullable_unique).is_empty());

        let functional_unique = [
            rowid_index("u_code", &["code"], false),
            rowid_index("u_lower", &["(lower(`slug`))"], false),
        ];
        assert!(rowid(DbKind::MySQL, &functional_unique).is_empty());

        assert!(rowid(DbKind::MySQL, &[]).is_empty());
    }
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };
    use std::time::Duration;

    #[test]
    #[ignore = "requires Docker daemon"]
    fn mysql_query_safety_refusal_preserves_existing_cancel_signal() -> Result<(), DbError> {
        use super::{MysqlConnection, QueryConnState};
        use dbflux_core::{Connection, ExecutionContext, ExecutionSourceContext, QueryRequest};
        use dbflux_test_support::containers;

        containers::with_mysql_url(|uri| {
            let opts = Opts::from_url(&uri).expect("disposable MySQL URL should parse");
            let catalog_conn =
                containers::retry_db_operation(Duration::from_secs(30), || Conn::new(opts.clone()))
                    .expect("catalog connection should open");
            let query_conn =
                containers::retry_db_operation(Duration::from_secs(30), || Conn::new(opts.clone()))
                    .expect("query connection should open");
            let cancelled = Arc::new(AtomicBool::new(true));
            let connection = MysqlConnection {
                catalog_conn: Arc::new(Mutex::new(catalog_conn)),
                query_conn: Mutex::new(QueryConnState {
                    conn: query_conn,
                    current_database: Some("testdb".to_string()),
                    table_locks_possible: false,
                }),
                ssh_catalog_tunnel: None,
                ssh_query_tunnel: None,
                route: None,
                query_connection_id: 0,
                kill_opts: opts,
                cancelled: cancelled.clone(),
                kind: DbKind::MySQL,
            };

            let mut timeout_request = QueryRequest::new("SELECT 1");
            timeout_request.statement_timeout = Some(Duration::from_secs(1));
            assert!(matches!(
                connection.execute(&timeout_request),
                Err(DbError::NotSupported(_))
            ));
            assert!(
                cancelled.load(Ordering::SeqCst),
                "timeout refusal erased an existing cancellation"
            );

            cancelled.store(true, Ordering::SeqCst);
            let mut metric_request = QueryRequest::new("SELECT 1").with_limit(0);
            metric_request.execution_context = Some(ExecutionContext {
                source: Some(ExecutionSourceContext::InstanceMetricQuery {
                    metric_id: "test".to_string(),
                    start_ms: 0,
                    end_ms: 1,
                }),
                ..Default::default()
            });
            assert!(matches!(
                connection.execute(&metric_request),
                Err(DbError::NotSupported(_))
            ));
            assert!(
                cancelled.load(Ordering::SeqCst),
                "bounded metric refusal erased an existing cancellation"
            );
            Ok(())
        })
    }

    #[test]
    fn build_and_parse_uri_roundtrip_basics() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        let mut values = FormValues::new();
        values.insert("host".to_string(), "127.0.0.1".to_string());
        values.insert("port".to_string(), "3307".to_string());
        values.insert("user".to_string(), "root user".to_string());
        values.insert("database".to_string(), "app".to_string());

        let uri = driver
            .build_uri(&values, "s3cr@t")
            .expect("mysql driver should support URI building");
        assert_eq!(uri, "mysql://root%20user:s3cr%40t@127.0.0.1:3307/app");

        let parsed = driver
            .parse_uri(&uri)
            .expect("uri built by driver should parse");

        assert_eq!(parsed.get("user").map(String::as_str), Some("root user"));
        assert_eq!(parsed.get("host").map(String::as_str), Some("127.0.0.1"));
        assert_eq!(parsed.get("port").map(String::as_str), Some("3307"));
        assert_eq!(parsed.get("database").map(String::as_str), Some("app"));
    }

    #[test]
    fn mysql_dialect_handles_special_floats_and_identifier_escaping() {
        let dialect = MysqlDialect;

        assert_eq!(dialect.value_to_literal(&Value::Float(f64::NAN)), "NULL");
        assert_eq!(
            dialect.value_to_literal(&Value::Float(f64::INFINITY)),
            "NULL"
        );
        assert_eq!(dialect.quote_identifier("a`b"), "`a``b`");
        assert_eq!(
            dialect.qualified_table(Some("main"), "user`table"),
            "`main`.`user``table`"
        );
    }

    #[test]
    fn index_key_part_label_uses_expression_for_functional_key_part() {
        assert_eq!(
            index_key_part_label(None, Some("lower(`email`)".to_string())),
            Some("(lower(`email`))".to_string())
        );
        assert_eq!(
            index_key_part_label(Some("email".to_string()), None),
            Some("email".to_string())
        );
        assert_eq!(index_key_part_label(None, None), None);
    }

    #[test]
    fn build_config_requires_uri_when_uri_mode_is_enabled() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());

        let result = driver.build_config(&values);
        assert!(matches!(result, Err(DbError::InvalidProfile(_))));
    }

    #[test]
    fn build_config_validates_port_in_manual_mode() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        let mut values = FormValues::new();
        values.insert("host".to_string(), "localhost".to_string());
        values.insert("port".to_string(), "bad".to_string());
        values.insert("user".to_string(), "root".to_string());

        let result = driver.build_config(&values);
        assert!(matches!(result, Err(DbError::InvalidProfile(_))));
    }

    #[test]
    fn build_config_defaults_to_prefer_ssl_mode() {
        let driver = MysqlDriver::new(DbKind::MySQL);

        let mut manual_values = FormValues::new();
        manual_values.insert("host".to_string(), "localhost".to_string());
        manual_values.insert("port".to_string(), "3306".to_string());
        manual_values.insert("user".to_string(), "root".to_string());

        let manual_config = driver.build_config(&manual_values).unwrap();
        assert!(
            matches!(&manual_config, DbConfig::MySQL { ssl_mode: Some(m), .. } if m == "PREFERRED")
        );

        let mut uri_values = FormValues::new();
        uri_values.insert("use_uri".to_string(), "true".to_string());
        uri_values.insert(
            "uri".to_string(),
            "mysql://root@localhost:3306/app".to_string(),
        );

        let uri_config = driver.build_config(&uri_values).unwrap();
        assert!(
            matches!(&uri_config, DbConfig::MySQL { ssl_mode: Some(m), .. } if m == "PREFERRED")
        );
    }

    #[test]
    fn extract_values_includes_uri_mode_flags() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        let config = DbConfig::MySQL {
            use_uri: true,
            uri: Some("mysql://root:root@localhost:3306/app".to_string()),
            host: String::new(),
            port: 3306,
            user: String::new(),
            database: None,
            ssl_mode: Some("DISABLED".to_string()),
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
            Some("mysql://root:root@localhost:3306/app")
        );
    }

    #[test]
    fn parse_uri_handles_ipv6_hosts_encoded_databases_and_passwords() {
        let driver = MysqlDriver::new(DbKind::MySQL);

        let parsed = driver
            .parse_uri("mysql://alice:p%40ss@[::1]:3306/my%20db")
            .expect("IPv6 URI should parse");
        assert_eq!(parsed.get("host").map(String::as_str), Some("::1"));
        assert_eq!(parsed.get("port").map(String::as_str), Some("3306"));
        assert_eq!(parsed.get("database").map(String::as_str), Some("my db"));
        assert_eq!(parsed.get("user").map(String::as_str), Some("alice"));
        assert_eq!(parsed.get("password").map(String::as_str), Some("p@ss"));

        let without_port = driver
            .parse_uri("mysql://[2001:db8::7]/app")
            .expect("IPv6 URI without port should parse");
        assert_eq!(
            without_port.get("host").map(String::as_str),
            Some("2001:db8::7")
        );
        assert_eq!(without_port.get("port").map(String::as_str), Some("3306"));

        let mut values = parsed.clone();
        values.remove("password");
        let built = driver.build_uri(&values, "p@ss").expect("URI should build");
        assert_eq!(built, "mysql://alice:p%40ss@[::1]:3306/my%20db");
    }

    #[test]
    fn parse_uri_rejects_non_mysql_schemes() {
        let driver = MysqlDriver::new(DbKind::MySQL);
        assert!(
            driver
                .parse_uri("postgres://postgres@localhost:5432/app")
                .is_none()
        );
    }

    #[test]
    fn build_mysql_opts_sends_client_identity_program_name() {
        let opts = build_mysql_opts(
            "localhost",
            3306,
            "root",
            None,
            None,
            "DISABLED",
            &MysqlSslPaths {
                root_cert: None,
                client_cert: None,
                client_key: None,
            },
        );

        let program_name = opts
            .get_connect_attrs()
            .and_then(|attrs| attrs.get("program_name"))
            .map(String::as_str);
        assert_eq!(program_name, Some(dbflux_core::client_identity()));
    }

    #[test]
    fn the_ssl_mode_is_normalized_once_where_the_driver_reads_it() {
        use super::{DbConfig, extract_mysql_config};

        fn extracted_mode(mode: Option<&str>) -> String {
            let mut config = DbConfig::default_mysql();
            if let DbConfig::MySQL { ssl_mode, .. } = &mut config {
                *ssl_mode = mode.map(str::to_string);
            }
            extract_mysql_config(&config)
                .expect("a mysql config extracts")
                .ssl_mode
        }

        assert_eq!(extracted_mode(None), "PREFERRED");
        assert_eq!(extracted_mode(Some(" preferred ")), "PREFERRED");
        assert_eq!(extracted_mode(Some("verify_identity")), "VERIFY_IDENTITY");
        assert_eq!(extracted_mode(Some("Verify_Identity")), "VERIFY_IDENTITY");
        // An unknown value stays itself: the gate refuses it and the option
        // builder keeps its documented PREFERRED-like fallback.
        assert_eq!(extracted_mode(Some("SOMETHING_ELSE")), "SOMETHING_ELSE");
    }

    #[test]
    fn the_mode_the_strict_gate_accepts_is_the_mode_the_connection_uses() {
        use super::{DbConfig, MysqlSslPaths, build_mysql_opts, egress_tls, extract_mysql_config};

        fn ssl_flags_of_profile_mode(mode: &str) -> (bool, bool) {
            let mut config = DbConfig::default_mysql();
            if let DbConfig::MySQL { ssl_mode, .. } = &mut config {
                *ssl_mode = Some(mode.to_string());
            }
            let extracted = extract_mysql_config(&config).expect("a mysql config extracts");

            let strict = egress_tls::EgressTlsPolicy {
                strict: true,
                allow_tunnel_loopback: false,
            };
            assert!(
                egress_tls::enforce_verified_tls(
                    &strict,
                    &extracted.ssl_mode,
                    "db.internal",
                    false
                )
                .is_ok(),
                "{mode} passes the strict gate after normalization"
            );

            let opts = build_mysql_opts(
                "db.internal",
                3306,
                "root",
                None,
                None,
                &extracted.ssl_mode,
                &MysqlSslPaths {
                    root_cert: None,
                    client_cert: None,
                    client_key: None,
                },
            );
            let ssl = opts
                .get_ssl_opts()
                .expect("a verifying mode sets ssl options");
            (ssl.accept_invalid_certs(), ssl.skip_domain_validation())
        }

        // Both spellings must connect with full verification: the strict
        // gate accepts the mode case-insensitively, so a hand-edited profile
        // spelling it lowercase must not fall through to the option
        // builder's unknown-mode fallback, which accepts invalid
        // certificates.
        assert_eq!(
            ssl_flags_of_profile_mode("VERIFY_IDENTITY"),
            (false, false),
            "the canonical spelling fully verifies"
        );
        assert_eq!(
            ssl_flags_of_profile_mode("verify_identity"),
            (false, false),
            "the lowercase spelling must build the same options, not the fallback"
        );
    }

    #[test]
    fn an_unknown_mode_keeps_the_preferred_like_fallback() {
        use super::{DbConfig, MysqlSslPaths, build_mysql_opts, egress_tls, extract_mysql_config};

        let mut config = DbConfig::default_mysql();
        if let DbConfig::MySQL { ssl_mode, .. } = &mut config {
            *ssl_mode = Some("SOMETHING_ELSE".to_string());
        }
        let extracted = extract_mysql_config(&config).expect("a mysql config extracts");

        let strict = egress_tls::EgressTlsPolicy {
            strict: true,
            allow_tunnel_loopback: false,
        };
        assert!(
            egress_tls::enforce_verified_tls(&strict, &extracted.ssl_mode, "db.internal", false)
                .is_err(),
            "an unknown mode must not pass the strict gate"
        );

        let opts = build_mysql_opts(
            "db.internal",
            3306,
            "root",
            None,
            None,
            &extracted.ssl_mode,
            &MysqlSslPaths {
                root_cert: None,
                client_cert: None,
                client_key: None,
            },
        );
        let ssl = opts
            .get_ssl_opts()
            .expect("the documented fallback sets ssl options");
        assert!(
            ssl.accept_invalid_certs(),
            "an unknown mode keeps the PREFERRED-like fallback"
        );
        assert!(!ssl.skip_domain_validation());
    }

    #[test]
    fn uri_opts_send_client_identity_program_name() {
        let opts = Opts::from_url("mysql://root@localhost:3306/app")
            .expect("uri should parse into mysql Opts");
        let opts: Opts = OptsBuilder::from_opts(opts)
            .connect_attrs(Some(std::collections::HashMap::from([(
                "program_name".to_string(),
                dbflux_core::client_identity().to_string(),
            )])))
            .into();

        let program_name = opts
            .get_connect_attrs()
            .and_then(|attrs| attrs.get("program_name"))
            .map(String::as_str);
        assert_eq!(program_name, Some(dbflux_core::client_identity()));
    }

    #[test]
    fn initial_database_uses_uri_opts_not_profile_database() {
        let profile_database = Some("stale_profile");
        let opts = Opts::from_url("mysql://root@localhost:3306/uri_database")
            .expect("uri should parse into mysql Opts");
        assert_ne!(opts.get_db_name(), profile_database);
        assert_eq!(
            initial_database_from_opts(&opts).as_deref(),
            Some("uri_database")
        );
    }

    #[test]
    fn initial_database_is_none_for_uri_without_database() {
        let opts = Opts::from_url("mysql://root@localhost:3306")
            .expect("uri should parse into mysql Opts");
        assert_eq!(initial_database_from_opts(&opts), None);
    }

    #[test]
    fn initial_database_uses_direct_opts() {
        let opts = build_mysql_opts(
            "localhost",
            3306,
            "root",
            Some("direct_database"),
            None,
            "DISABLED",
            &MysqlSslPaths {
                root_cert: None,
                client_cert: None,
                client_key: None,
            },
        );
        assert_eq!(
            initial_database_from_opts(&opts).as_deref(),
            Some("direct_database")
        );
    }

    #[test]
    fn semantic_planner_sets_target_database_for_table_browse() {
        let plan = plan_mysql_semantic_request(&SemanticRequest::TableBrowse(
            TableBrowseRequest::new(TableRef::with_schema("analytics", "users"))
                .with_filter("status = 'active'"),
        ))
        .expect("mysql planner should handle table browse");

        assert_eq!(plan.kind, dbflux_core::SemanticPlanKind::Query);
        assert_eq!(
            plan.queries[0].target_database.as_deref(),
            Some("analytics")
        );
        assert!(plan.queries[0].text.contains("FROM `analytics`.`users`"));
    }

    #[test]
    fn semantic_planner_wraps_sql_mutation_preview() {
        let plan = plan_mysql_semantic_request(&SemanticRequest::Mutation(
            MutationRequest::sql_insert(RowInsert::new(
                "users".to_string(),
                Some("analytics".to_string()),
                vec!["id".to_string()],
                vec![Value::Int(1)],
            )),
        ))
        .expect("mysql planner should preview sql mutations");

        assert_eq!(plan.kind, dbflux_core::SemanticPlanKind::MutationPreview);
        assert!(plan.queries[0].text.contains("INSERT INTO"));
    }

    #[test]
    fn semantic_planner_builds_aggregate_query() {
        let request = dbflux_core::AggregateRequest::new(TableRef::new("orders"))
            .with_group_by(vec![dbflux_core::ColumnRef::new("customer_id")])
            .with_aggregations(vec![dbflux_core::AggregateSpec::new(
                dbflux_core::AggregateFunction::Count,
                Some(dbflux_core::ColumnRef::new("id")),
                "order_count",
            )])
            .with_order_by(vec![OrderByColumn::desc("order_count")])
            .with_limit(Some(5))
            .with_target_database(Some("analytics".to_string()));

        let plan = plan_mysql_semantic_request(&SemanticRequest::Aggregate(request))
            .expect("mysql planner should handle aggregate requests");

        assert_eq!(plan.kind, dbflux_core::SemanticPlanKind::Query);
        assert_eq!(plan.queries[0].language, QueryLanguage::Sql);
        assert_eq!(
            plan.queries[0].target_database.as_deref(),
            Some("analytics")
        );
        assert_eq!(
            plan.queries[0].text,
            "SELECT `customer_id`, COUNT(`id`) AS `order_count` FROM `orders` GROUP BY `customer_id` ORDER BY `order_count` DESC LIMIT 5"
        );
    }

    #[test]
    fn inject_password_into_uri_adds_password_for_user_without_one() {
        let uri = inject_password_into_mysql_uri("mysql://root@localhost:3306/app", Some("new p"));
        assert_eq!(uri, "mysql://root:new%20p@localhost:3306/app");
    }

    #[test]
    fn normalize_mysql_tcp_host_rewrites_localhost_to_ipv4_loopback() {
        assert_eq!(normalize_mysql_tcp_host("localhost"), "127.0.0.1");
        assert_eq!(normalize_mysql_tcp_host("LOCALHOST"), "127.0.0.1");
        assert_eq!(normalize_mysql_tcp_host("127.0.0.1"), "127.0.0.1");
        assert_eq!(normalize_mysql_tcp_host("db.internal"), "db.internal");
    }

    #[test]
    fn may_open_transaction_detects_transaction_starting_statements() {
        assert!(may_open_transaction("START TRANSACTION"));
        assert!(may_open_transaction("  start transaction read only"));
        assert!(may_open_transaction("BEGIN"));
        assert!(may_open_transaction("begin work"));
        assert!(may_open_transaction("-- open it\nBEGIN"));
        assert!(may_open_transaction("/* note */ SET autocommit = 0"));

        assert!(!may_open_transaction("SELECT 'START TRANSACTION'"));
        assert!(!may_open_transaction("INSERT INTO t VALUES (1)"));
        assert!(!may_open_transaction("START SLAVE"));
        assert!(!may_open_transaction("SET NAMES utf8mb4"));
        assert!(!may_open_transaction("COMMIT"));
    }

    #[test]
    fn mysql_and_mariadb_metadata_are_consistent() {
        let mysql = MysqlDriver::new(DbKind::MySQL);
        let mariadb = MysqlDriver::new(DbKind::MariaDB);

        assert_eq!(mysql.metadata().category, DatabaseCategory::Relational);
        assert_eq!(mysql.metadata().transfer_family, TransferFamily::Sql);
        assert_eq!(mysql.metadata().query_language, QueryLanguage::Sql);
        assert_eq!(mysql.metadata().default_port, Some(3306));

        assert_eq!(mariadb.metadata().category, DatabaseCategory::Relational);
        assert_eq!(mariadb.metadata().transfer_family, TransferFamily::Sql);
        assert_eq!(mariadb.metadata().query_language, QueryLanguage::Sql);
        assert_eq!(mariadb.metadata().default_port, Some(3306));

        assert!(!mysql.form_definition().tabs.is_empty());
        assert!(!mariadb.form_definition().tabs.is_empty());

        // Both MySQL and MariaDB declare the ROUTINES capability.
        use dbflux_core::DriverCapabilities;
        assert!(
            mysql
                .metadata()
                .capabilities
                .contains(DriverCapabilities::ROUTINES),
            "MySQL metadata must declare ROUTINES capability"
        );
        assert!(
            mariadb
                .metadata()
                .capabilities
                .contains(DriverCapabilities::ROUTINES),
            "MariaDB metadata must declare ROUTINES capability"
        );
    }

    #[test]
    fn mysql_and_mariadb_metadata_advertise_bulk_transfer_capabilities() {
        use dbflux_core::DriverCapabilities;

        let mysql = MysqlDriver::new(DbKind::MySQL);
        let mariadb = MysqlDriver::new(DbKind::MariaDB);

        for metadata in [mysql.metadata(), mariadb.metadata()] {
            assert!(
                metadata
                    .capabilities
                    .contains(DriverCapabilities::BULK_INSERT)
            );
            assert!(
                metadata
                    .capabilities
                    .contains(DriverCapabilities::TRUNCATE_TABLE)
            );
            assert!(
                metadata
                    .capabilities
                    .contains(DriverCapabilities::DISABLE_FK_CHECKS)
            );
        }
    }

    #[test]
    fn mysql_generate_bulk_insert_emits_multi_row_values() {
        use dbflux_core::QueryGenerator;

        let generator = SqlMutationGenerator::new(&MysqlDialect);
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
            .expect("mysql generator must support native bulk insert");

        assert_eq!(
            generated.text,
            "INSERT INTO `users` (`name`, `age`) VALUES ('Alice', 25), ('Bob', 30)"
        );
    }

    #[test]
    fn mysql_generate_create_table_preserves_types_and_pk() {
        use dbflux_core::QueryGenerator;

        let generator = SqlMutationGenerator::new(&MysqlDialect);
        let spec = dbflux_core::CreateTableSpec {
            schema: None,
            table: "users".to_string(),
            columns: vec![dbflux_core::TransferColumn {
                name: "id".to_string(),
                type_name: Some("int".to_string()),
                nullable: false,
                is_primary_key: true,
                kind: dbflux_core::ColumnKind::Unknown,
            }],
            if_not_exists: false,
        };

        let generated = generator
            .generate_create_table(&spec)
            .unwrap()
            .expect("mysql generator must support native CREATE TABLE");

        assert_eq!(
            generated.text,
            "CREATE TABLE `users` (\n    `id` int NOT NULL,\n    PRIMARY KEY (`id`)\n);"
        );
    }

    #[test]
    fn mysql_routine_type_to_kind_mapping() {
        assert_eq!(
            mysql_routine_type_to_kind("FUNCTION"),
            RoutineKind::Function
        );
        assert_eq!(
            mysql_routine_type_to_kind("PROCEDURE"),
            RoutineKind::Procedure
        );
        // Any unknown value falls back to Procedure.
        assert_eq!(
            mysql_routine_type_to_kind("UNKNOWN"),
            RoutineKind::Procedure
        );
    }

    #[test]
    fn mysql_metadata_advertises_chart_authoring() {
        use super::MYSQL_METADATA;
        use dbflux_core::DriverCapabilities;

        assert!(
            MYSQL_METADATA
                .capabilities
                .contains(DriverCapabilities::CHART_AUTHORING),
            "CHART_AUTHORING must be set: MySQL advertises INSTANCE_METRICS and needs \
             CHART_AUTHORING so the sidebar surfaces Dashboards / Saved Charts folders"
        );
    }

    #[test]
    fn mysql_metadata_advertises_instance_metrics() {
        use super::MYSQL_METADATA;
        use dbflux_core::DriverCapabilities;

        assert!(
            MYSQL_METADATA
                .capabilities
                .contains(DriverCapabilities::INSTANCE_METRICS),
            "INSTANCE_METRICS must remain set on MySQL driver"
        );
    }

    // --- Phase 2.4: URI transform splits password (R-SEC-1 / C1 / ADR-1) ---

    #[test]
    fn uri_transform_splits_password() {
        use dbflux_core::secrecy::ExposeSecret;
        use dbflux_core::{FieldExportTransform, FormValues};

        let driver = MysqlDriver::new(DbKind::MySQL);
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());
        values.insert(
            "uri".to_string(),
            "mysql://root:s3cr3t@db.example:3306/app".to_string(),
        );

        let transform = driver.export_field_transform("uri", &values);

        let FieldExportTransform::SplitSecret { skeleton, secret } = transform else {
            panic!("expected SplitSecret but got None");
        };

        assert!(
            !skeleton.contains("s3cr3t"),
            "skeleton must not contain the password: {skeleton}"
        );
        assert_eq!(secret.expose_secret(), "s3cr3t");
    }

    // --- SEC2-5: mode-independent MySQL string literals ---

    #[test]
    fn mysql_literal_no_backslash_escapes_injection_guard() {
        let lit = mysql_text_literal("it's a test");
        assert!(
            !lit.contains("\\'"),
            "literal must not contain backslash-quote (unsafe under NO_BACKSLASH_ESCAPES): {lit}"
        );
        assert!(
            lit.starts_with("_utf8mb4 X'"),
            "literal containing a single quote must be hex-encoded: {lit}"
        );
    }

    #[test]
    fn mysql_literal_default_mode_trailing_backslash_guard() {
        let input = "abc\\";
        let lit = mysql_text_literal(input);
        assert_eq!(
            lit,
            format!("_utf8mb4 X'{}'", hex::encode(input.as_bytes())),
            "trailing backslash must be hex-encoded, not quote-escaped"
        );
        assert!(
            !lit.ends_with("\\'"),
            "literal must not end with backslash-quote: {lit}"
        );
    }

    #[test]
    fn mysql_literal_plain_value_stays_readable() {
        let lit = mysql_text_literal("plain value 123");
        assert_eq!(lit, "'plain value 123'");
    }

    // ===== Column ALTER seam (DBF-24) =====

    #[test]
    fn mysql_codegen_generates_add_column_with_default() {
        let generator = MysqlCodeGenerator;
        let request = AddColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            type_name: "INT",
            nullable: false,
            default: Some("0"),
        };

        let statements = generator
            .generate_add_column(&request)
            .expect("mysql should generate add column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE `users` ADD COLUMN `age` INT NOT NULL DEFAULT 0;"]
        );
    }

    #[test]
    fn mysql_codegen_generates_rename_column() {
        use dbflux_core::{CodeGenerator as _, RenameColumnRequest};

        let generator = MysqlCodeGenerator;
        let request = RenameColumnRequest {
            table_name: "users",
            schema_name: None,
            from_column: "name",
            to_column: "full_name",
        };

        let statements = generator
            .generate_rename_column(&request)
            .expect("mysql should generate rename column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE `users` RENAME COLUMN `name` TO `full_name`;"]
        );
        assert!(
            generator
                .capabilities()
                .contains(dbflux_core::CodeGenCapabilities::RENAME_COLUMN)
        );
    }

    #[test]
    fn mysql_codegen_rename_column_quotes_hostile_identifiers() {
        use dbflux_core::{CodeGenerator as _, RenameColumnRequest};

        let generator = MysqlCodeGenerator;
        let request = RenameColumnRequest {
            table_name: "us`ers",
            schema_name: None,
            from_column: "a`b",
            to_column: "c d",
        };

        let statements = generator
            .generate_rename_column(&request)
            .expect("mysql should quote identifiers");

        assert_eq!(
            statements,
            vec!["ALTER TABLE `us``ers` RENAME COLUMN `a``b` TO `c d`;"]
        );
    }

    #[test]
    fn mysql_codegen_rejects_clause_smuggling_column_types() {
        let generator = MysqlCodeGenerator;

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
    fn mysql_codegen_accepts_set_columns_but_not_set_clauses() {
        let generator = MysqlCodeGenerator;

        let add_set = AddColumnRequest {
            table_name: "t",
            schema_name: None,
            column_name: "c",
            type_name: "SET('a','b')",
            nullable: true,
            default: None,
        };
        assert_eq!(
            generator
                .generate_add_column(&add_set)
                .expect("SET type must be accepted on ADD"),
            vec!["ALTER TABLE `t` ADD COLUMN `c` SET('a','b');"]
        );

        let alter_set = AlterColumnRequest {
            table_name: "t",
            schema_name: None,
            column_name: "c",
            new_type: Some("SET('a','b')"),
            nullable: None,
            default: None,
        };
        let statements = generator
            .generate_alter_column(&alter_set)
            .expect("SET type must be accepted on ALTER");
        assert!(
            statements
                .iter()
                .any(|statement| statement.contains("SET('a','b')")),
            "{statements:?}"
        );

        let add_clause = AddColumnRequest {
            type_name: "int SET DEFAULT 1",
            ..add_set
        };
        assert!(generator.generate_add_column(&add_clause).is_err());
    }

    #[test]
    fn mysql_codegen_accepts_enum_values_with_commas() {
        let generator = MysqlCodeGenerator;
        let request = AddColumnRequest {
            table_name: "t",
            schema_name: None,
            column_name: "c",
            type_name: "enum('a,b','c')",
            nullable: true,
            default: None,
        };
        assert_eq!(
            generator
                .generate_add_column(&request)
                .expect("enum with a comma inside a literal"),
            vec!["ALTER TABLE `t` ADD COLUMN `c` enum('a,b','c');"]
        );
    }

    #[test]
    fn mysql_hex_string_literals_carry_a_charset_introducer() {
        let dialect = MysqlDialect;

        let non_ascii = "é'";
        assert_eq!(
            dialect.value_to_literal(&Value::Text(non_ascii.to_string())),
            format!("_utf8mb4 X'{}'", hex::encode(non_ascii.as_bytes()))
        );

        let ascii = "it's";
        assert_eq!(
            dialect.value_to_literal(&Value::Text(ascii.to_string())),
            format!("_utf8mb4 X'{}'", hex::encode(ascii.as_bytes()))
        );

        assert_eq!(
            dialect.value_to_literal(&Value::Bytes(vec![0xC3, 0xA9])),
            "X'c3a9'",
            "binary values stay binary"
        );
        assert_eq!(
            dialect.value_to_literal(&Value::Text("plain".to_string())),
            "'plain'"
        );
    }

    #[test]
    fn mysql_codegen_accepts_legitimate_column_types() {
        let generator = MysqlCodeGenerator;

        for type_name in [
            "decimal(10,2)",
            "varchar(255)",
            "int unsigned",
            "enum('a','b')",
            "datetime(3)",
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
    fn mysql_codegen_generates_drop_column() {
        let generator = MysqlCodeGenerator;
        let request = DropColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
        };

        let statements = generator
            .generate_drop_column(&request)
            .expect("mysql should generate drop column sql");

        assert_eq!(statements, vec!["ALTER TABLE `users` DROP COLUMN `age`;"]);
    }

    #[test]
    fn mysql_codegen_alter_column_modifies_type_with_explicit_nullable_and_default() {
        let generator = MysqlCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: Some("BIGINT"),
            nullable: Some(false),
            default: Some(DefaultSpec::Set("0")),
        };

        let statements = generator
            .generate_alter_column(&request)
            .expect("mysql should generate alter column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE `users` MODIFY COLUMN `age` BIGINT NOT NULL DEFAULT 0;"]
        );
    }

    #[test]
    fn mysql_codegen_alter_column_modify_omits_nullable_clause_when_unspecified() {
        let generator = MysqlCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: Some("BIGINT"),
            nullable: None,
            default: None,
        };

        let statements = generator
            .generate_alter_column(&request)
            .expect("mysql should generate alter column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE `users` MODIFY COLUMN `age` BIGINT;"]
        );
    }

    #[test]
    fn mysql_codegen_alter_column_can_change_default_alone() {
        let generator = MysqlCodeGenerator;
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
            .expect("mysql should generate alter column sql");

        assert_eq!(
            statements,
            vec!["ALTER TABLE `users` ALTER COLUMN `age` DROP DEFAULT;"]
        );
    }

    #[test]
    fn mysql_codegen_alter_column_rejects_nullable_change_without_type() {
        let generator = MysqlCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: None,
            nullable: Some(false),
            default: None,
        };

        let result = generator.generate_alter_column(&request);

        assert_eq!(
            result,
            Err(DdlRejection {
                reason: "MySQL requires the column type to change nullability (MODIFY COLUMN needs the full column definition)".to_string(),
                followup: None,
            })
        );
    }

    #[test]
    fn mysql_codegen_alter_column_rejects_when_nothing_to_change() {
        let generator = MysqlCodeGenerator;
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

    // Write-privilege probe: grant-line classification.

    #[test]
    fn grant_line_all_privileges_on_star_is_write() {
        let verdict = classify_mysql_grant_line("GRANT ALL PRIVILEGES ON *.* TO 'app'@'%'");
        assert_eq!(verdict, GrantLineVerdict::Write);
    }

    #[test]
    fn grant_line_single_select_is_read_only() {
        let verdict = classify_mysql_grant_line("GRANT SELECT ON `db`.* TO 'reporter'@'%'");
        assert_eq!(verdict, GrantLineVerdict::ReadOnly);
    }

    #[test]
    fn grant_line_select_and_insert_is_write() {
        let verdict = classify_mysql_grant_line("GRANT SELECT, INSERT ON `db`.`t` TO 'app'@'%'");
        assert_eq!(verdict, GrantLineVerdict::Write);
    }

    #[test]
    fn grant_line_usage_only_is_read_only() {
        let verdict = classify_mysql_grant_line("GRANT USAGE ON *.* TO 'app'@'%'");
        assert_eq!(verdict, GrantLineVerdict::ReadOnly);
    }

    #[test]
    fn grant_line_show_view_and_process_is_read_only() {
        let verdict = classify_mysql_grant_line("GRANT SHOW VIEW, PROCESS ON *.* TO 'app'@'%'");
        assert_eq!(verdict, GrantLineVerdict::ReadOnly);
    }

    #[test]
    fn grant_line_role_grant_is_unresolved() {
        let verdict = classify_mysql_grant_line("GRANT `app_role`@`%` TO `app`@`%`");
        assert_eq!(verdict, GrantLineVerdict::Role);
    }

    #[test]
    fn grant_line_without_grant_prefix_is_unparseable() {
        let verdict = classify_mysql_grant_line("REVOKE ALL PRIVILEGES ON *.* FROM 'app'@'%'");
        assert_eq!(verdict, GrantLineVerdict::Unparseable);
    }

    #[test]
    fn grant_line_delete_only_is_write() {
        let verdict = classify_mysql_grant_line("GRANT DELETE ON `db`.`t` TO 'app'@'%'");
        assert_eq!(verdict, GrantLineVerdict::Write);
    }

    // Write-privilege probe: full grants classification.

    #[test]
    fn grants_writable_when_any_line_grants_write() {
        let grants = vec![
            "GRANT USAGE ON *.* TO 'app'@'%'".to_string(),
            "GRANT SELECT, INSERT ON `db`.* TO 'app'@'%'".to_string(),
        ];
        assert_eq!(classify_mysql_grants(&grants), MysqlGrantsVerdict::Writable);
    }

    #[test]
    fn grants_read_only_when_only_read_privileges_present() {
        let grants = vec![
            "GRANT USAGE ON *.* TO 'reporter'@'%'".to_string(),
            "GRANT SELECT ON `db`.* TO 'reporter'@'%'".to_string(),
        ];
        assert_eq!(classify_mysql_grants(&grants), MysqlGrantsVerdict::ReadOnly);
    }

    #[test]
    fn grants_unknown_when_only_role_grants_present() {
        let grants = vec!["GRANT `app_role`@`%` TO `app`@`%`".to_string()];
        assert_eq!(classify_mysql_grants(&grants), MysqlGrantsVerdict::Unknown);
    }

    #[test]
    fn grants_unknown_when_empty() {
        let grants: Vec<String> = Vec::new();
        assert_eq!(classify_mysql_grants(&grants), MysqlGrantsVerdict::Unknown);
    }

    // Write-privilege probe: (read_only, super_read_only, grants) decision table.

    #[test]
    fn resolve_super_read_only_forces_read_only_even_with_write_grant() {
        let grants = vec!["GRANT ALL PRIVILEGES ON *.* TO 'app'@'%'".to_string()];
        let result = resolve_write_privilege(false, Some(true), &grants);
        assert_eq!(result, WritePrivilege::ReadOnly);
    }

    #[test]
    fn resolve_read_only_without_super_bypass_is_read_only() {
        let grants = vec!["GRANT INSERT, UPDATE, DELETE ON `db`.* TO 'app'@'%'".to_string()];
        let result = resolve_write_privilege(true, Some(false), &grants);
        assert_eq!(result, WritePrivilege::ReadOnly);
    }

    #[test]
    fn resolve_read_only_with_super_bypass_defers_to_grants() {
        let grants = vec![
            "GRANT SUPER ON *.* TO 'admin'@'%'".to_string(),
            "GRANT ALL PRIVILEGES ON *.* TO 'admin'@'%'".to_string(),
        ];
        let result = resolve_write_privilege(true, Some(false), &grants);
        assert_eq!(result, WritePrivilege::Writable);
    }

    #[test]
    fn resolve_read_only_with_connection_admin_bypass_defers_to_grants() {
        let grants = vec![
            "GRANT CONNECTION_ADMIN ON *.* TO 'admin'@'%'".to_string(),
            "GRANT SELECT ON *.* TO 'admin'@'%'".to_string(),
        ];
        let result = resolve_write_privilege(true, Some(false), &grants);
        assert_eq!(result, WritePrivilege::ReadOnly);
    }

    #[test]
    fn resolve_mariadb_missing_super_read_only_falls_back_to_read_only() {
        // MariaDB has no @@super_read_only; the probe passes `None` for it.
        let grants = vec!["GRANT INSERT, UPDATE, DELETE ON `db`.* TO 'app'@'%'".to_string()];
        let result = resolve_write_privilege(true, None, &grants);
        assert_eq!(result, WritePrivilege::ReadOnly);
    }

    #[test]
    fn resolve_not_read_only_writable_grants_is_writable() {
        let grants = vec!["GRANT INSERT, UPDATE, DELETE ON `db`.* TO 'app'@'%'".to_string()];
        let result = resolve_write_privilege(false, Some(false), &grants);
        assert_eq!(result, WritePrivilege::Writable);
    }

    #[test]
    fn resolve_not_read_only_read_only_grants_is_read_only() {
        let grants = vec!["GRANT SELECT ON `db`.* TO 'reporter'@'%'".to_string()];
        let result = resolve_write_privilege(false, Some(false), &grants);
        assert_eq!(result, WritePrivilege::ReadOnly);
    }

    #[test]
    fn resolve_not_read_only_role_only_grants_is_unknown() {
        let grants = vec!["GRANT `app_role`@`%` TO `app`@`%`".to_string()];
        let result = resolve_write_privilege(false, Some(false), &grants);
        assert_eq!(result, WritePrivilege::Unknown);
    }

    #[test]
    fn drop_table_statement_rejects_cascade() {
        assert!(!MysqlDialect.supports_drop_cascade());
        assert!(
            MysqlDialect
                .drop_table_statement(Some("shop"), "orders", true, true)
                .is_err()
        );
        assert_eq!(
            MysqlDialect
                .drop_table_statement(Some("shop"), "orders", true, false)
                .expect("a plain drop builds"),
            "DROP TABLE IF EXISTS `shop`.`orders`"
        );
    }
}

#[cfg(test)]
mod picker_tests {
    use super::MysqlDriver;
    use dbflux_core::{DbDriver, DbKind};

    #[test]
    fn picker_places_mysql_before_mariadb() {
        let mysql = MysqlDriver::new(DbKind::MySQL);
        let mariadb = MysqlDriver::new(DbKind::MariaDB);

        assert!(mysql.picker_rank() < mariadb.picker_rank());
        assert_eq!(mariadb.picker_hint(), ":3306");
    }
}

#[cfg(test)]
mod read_only_tests {
    use super::{ensure_read_only_statements, set_transaction_probe_verdict, table_locks_after};
    use dbflux_core::{DbError, QueryLanguage};

    fn server_error(code: u16) -> mysql::Error {
        mysql::Error::MySqlError(mysql::MySqlError {
            state: "25001".to_string(),
            message: "server error".to_string(),
            code,
        })
    }

    fn statements(sql: &str) -> Vec<String> {
        QueryLanguage::Sql.split_statements(sql)
    }

    #[test]
    fn a_read_only_request_accepts_analyze_format_but_not_analyze_table() {
        assert!(ensure_read_only_statements(&statements("ANALYZE FORMAT=JSON SELECT 1")).is_ok());
        assert!(ensure_read_only_statements(&statements("analyze format = json SELECT 1")).is_ok());
        assert!(
            ensure_read_only_statements(&statements(
                "ANALYZE FORMAT=JSON WITH c AS (SELECT 1 AS id) SELECT * FROM c"
            ))
            .is_ok()
        );
        for write in [
            "DELETE FROM tmp WHERE id IN (SELECT id FROM c)",
            "INSERT INTO tmp SELECT id FROM c",
            "UPDATE tmp SET id = 2 WHERE id IN (SELECT id FROM c)",
        ] {
            let sql = format!("ANALYZE FORMAT=JSON WITH c AS (SELECT 1 AS id) {write}");
            assert!(
                ensure_read_only_statements(&statements(&sql)).is_err(),
                "{sql}"
            );
        }
        assert!(ensure_read_only_statements(&statements("ANALYZE TABLE t")).is_err());
        assert!(
            ensure_read_only_statements(&statements("ANALYZE NO_WRITE_TO_BINLOG TABLE t")).is_err()
        );
    }

    #[test]
    fn only_an_accepted_set_transaction_proves_no_transaction_is_open() {
        assert!(set_transaction_probe_verdict(Ok(())).is_ok());

        let open = set_transaction_probe_verdict(Err(server_error(1568)));
        assert!(
            matches!(open, Err(DbError::NotSupported(ref message)) if message.contains("open transaction")),
            "{open:?}"
        );

        let unknown = set_transaction_probe_verdict(Err(server_error(1064)));
        assert!(
            matches!(unknown, Err(DbError::NotSupported(_))),
            "{unknown:?}"
        );
    }

    #[test]
    fn statements_that_may_take_table_locks_mark_the_session() {
        for sql in [
            "LOCK TABLES t READ",
            "lock table t write",
            "/*!40000 LOCK TABLES t WRITE */",
            "FLUSH TABLES WITH READ LOCK",
            "UNLOCK TABLES; LOCK TABLES t READ",
        ] {
            assert!(table_locks_after(false, &statements(sql), true), "{sql}");
            assert!(
                table_locks_after(false, &statements(sql), false),
                "{sql} failed"
            );
        }

        assert!(!table_locks_after(false, &statements("SELECT 1"), true));
        assert!(!table_locks_after(
            false,
            &statements("SELECT * FROM t LOCK IN SHARE MODE"),
            true
        ));
        assert!(table_locks_after(false, &statements("EXECUTE stmt"), true));
        assert!(table_locks_after(
            false,
            &statements("PREPARE stmt FROM 'LOCK TABLES t READ'"),
            true
        ));
        assert!(table_locks_after(true, &statements("SELECT 1"), true));
    }

    #[test]
    fn only_a_successful_plain_unlock_clears_the_mark() {
        assert!(!table_locks_after(true, &statements("UNLOCK TABLES"), true));
        assert!(!table_locks_after(true, &statements("unlock table"), true));
        assert!(!table_locks_after(
            false,
            &statements("LOCK TABLES t READ; SELECT 1; UNLOCK TABLES"),
            true
        ));

        assert!(table_locks_after(true, &statements("UNLOCK TABLES"), false));
        assert!(table_locks_after(
            true,
            &statements("/*!UNLOCK TABLES*/"),
            true
        ));
        assert!(table_locks_after(
            true,
            &statements("UNLOCK TABLES t"),
            true
        ));
    }

    fn check(sql: &str) -> Result<(), DbError> {
        ensure_read_only_statements(&QueryLanguage::Sql.split_statements(sql))
    }

    #[test]
    fn read_only_requests_accept_statements_that_cannot_end_the_transaction() {
        for sql in [
            "SELECT 1",
            "  -- note\n select * from t",
            "WITH d AS (SELECT id FROM t) DELETE FROM t WHERE id IN (SELECT id FROM d)",
            "SHOW TABLES",
            "DESCRIBE t",
            "DESC t",
            "EXPLAIN ANALYZE DELETE FROM t",
            "TABLE t",
            "VALUES ROW(1)",
            "(SELECT 1) UNION (SELECT 2)",
            "SELECT 1; SELECT 2",
            "SELECT intox, into_count FROM t",
            "SELECT /* plain comment */ 1",
        ] {
            assert!(
                check(sql).is_ok(),
                "{sql} must reach the read-only transaction"
            );
        }
    }

    #[test]
    fn read_only_requests_refuse_statements_that_could_end_the_transaction() {
        for sql in [
            "COMMIT; DELETE FROM t",
            "BEGIN",
            "START TRANSACTION",
            "SET autocommit = 1",
            "CREATE TABLE t2 (id INT)",
            "DROP TABLE t",
            "LOCK TABLES t WRITE",
            "CALL cleanup()",
            "DELETE FROM t",
            "SELECT 1; TRUNCATE t",
            "SELECT * FROM t INTO OUTFILE '/tmp/out.csv'",
            "SELECT * FROM t INTO DUMPFILE '/tmp/out.bin'",
        ] {
            assert!(
                matches!(check(sql), Err(DbError::NotSupported(_))),
                "{sql} must be refused"
            );
        }
    }

    #[test]
    fn read_only_requests_refuse_executable_comments_anywhere() {
        for sql in [
            "/*!CREATE TABLE stolen AS*/ SELECT * FROM users",
            "/*!50000 CREATE TABLE stolen AS */ SELECT * FROM users",
            "/*M!CREATE OR REPLACE TABLE orders AS*/ SELECT 1",
            "/*M!100100 CREATE OR REPLACE TABLE orders AS*/ SELECT 1",
            "SELECT 1 /*!, (SELECT 1) */",
            "SELECT 1; /*!CREATE TABLE stolen AS*/ SELECT 2",
        ] {
            assert!(
                matches!(check(sql), Err(DbError::NotSupported(_))),
                "{sql} must be refused"
            );
        }
    }

    #[test]
    fn read_only_requests_refuse_into_wherever_it_could_be_a_keyword() {
        for sql in [
            "SELECT 1 INTO @total",
            "SELECT 1 /*! INTO OUTFILE '/tmp/out.csv' */",
            "SELECT --1 INTO OUTFILE '/tmp/out.csv'",
            "SELECT \"a\\\" INTO OUTFILE '/tmp/out.csv' -- \"",
            "SELECT 'a\\' INTO OUTFILE '/tmp/out.csv' -- '",
            "SELECT 'INTO OUTFILE' AS text",
            "SELECT 1 iNtO DUMPFILE '/tmp/out.bin'",
        ] {
            assert!(
                matches!(check(sql), Err(DbError::NotSupported(_))),
                "{sql} must be refused"
            );
        }
    }
}

/// Whether a failed `PREFERRED` attempt failed while setting up TLS, the
/// only case where the MySQL client retries without it: the server does not
/// offer TLS, or the handshake itself failed. A server error (wrong password,
/// unknown database, missing privilege) or a network error is the real
/// failure, and a plaintext retry would only hide it.
///
/// `mysql::Error::TlsError` is not a negotiation failure: the client raises it
/// while building its own TLS configuration (root certificate, client
/// identity), and retrying in plaintext would send the password unencrypted.
fn is_tls_negotiation_failure(error: &mysql::Error) -> bool {
    match error {
        mysql::Error::DriverError(mysql::DriverError::TlsNotSupported) => true,
        // rustls reports a failed handshake through the stream as an I/O error.
        mysql::Error::IoError(io_error) => io_error
            .get_ref()
            .is_some_and(|inner| inner.is::<rustls::Error>()),
        _ => false,
    }
}

#[cfg(test)]
mod preferred_fallback_tests;

#[cfg(test)]
mod identifier_quoting_tests;

#[cfg(test)]
mod constraint_codegen_tests;

mod declared_table;
#[cfg(test)]
mod declared_table_tests;

mod egress_tls;
#[cfg(test)]
mod egress_tls_tests;

/// `connection_settings` keys the headless/daemon path sets to opt a profile
/// into hardened egress TLS (C1'). Re-exported so the daemon references the
/// exact keys instead of restating them.
pub use egress_tls::{
    SSH_HOST_KEY_PIN_SETTING, STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING,
};
