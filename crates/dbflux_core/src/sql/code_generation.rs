use bitflags::bitflags;
use serde::{Deserialize, Serialize};

use crate::{DbError, TableRef};

bitflags! {
    /// DDL operations supported by a driver.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct CodeGenCapabilities: u32 {
        // Index operations
        const CREATE_INDEX = 1 << 0;
        const DROP_INDEX = 1 << 1;
        const REINDEX = 1 << 2;

        // Foreign key operations
        const ADD_FOREIGN_KEY = 1 << 3;
        const DROP_FOREIGN_KEY = 1 << 4;

        // Custom type operations (PostgreSQL)
        const CREATE_TYPE = 1 << 5;
        const DROP_TYPE = 1 << 6;
        const ALTER_TYPE = 1 << 7;

        // Basic CRUD
        const SELECT = 1 << 8;
        const INSERT = 1 << 9;
        const UPDATE = 1 << 10;
        const DELETE = 1 << 11;

        // Table operations
        const CREATE_TABLE = 1 << 12;
        const DROP_TABLE = 1 << 13;
        const ALTER_TABLE = 1 << 14;

        // Column-level ALTER operations
        const ADD_COLUMN = 1 << 15;
        const DROP_COLUMN = 1 << 16;
        const ALTER_COLUMN = 1 << 17;
        const RENAME_COLUMN = 1 << 18;

        // Primary key, unique and check constraint operations
        const ADD_PRIMARY_KEY = 1 << 19;
        const DROP_PRIMARY_KEY = 1 << 20;
        const ADD_UNIQUE = 1 << 21;
        const DROP_UNIQUE = 1 << 22;
        const ADD_CHECK = 1 << 23;
        const DROP_CHECK = 1 << 24;

        /// The driver's `CREATE TABLE` generator writes the table's foreign
        /// keys inline, for a driver that cannot `ALTER TABLE ... ADD FOREIGN
        /// KEY`. A changeset then creates a new table with its keys instead of
        /// adding them afterwards.
        const INLINE_FOREIGN_KEYS_ON_CREATE = 1 << 25;

        // Common combinations
        const INDEXES = Self::CREATE_INDEX.bits() | Self::DROP_INDEX.bits();
        const FOREIGN_KEYS = Self::ADD_FOREIGN_KEY.bits() | Self::DROP_FOREIGN_KEY.bits();
        const CONSTRAINTS = Self::ADD_PRIMARY_KEY.bits()
            | Self::DROP_PRIMARY_KEY.bits()
            | Self::ADD_UNIQUE.bits()
            | Self::DROP_UNIQUE.bits()
            | Self::ADD_CHECK.bits()
            | Self::DROP_CHECK.bits();
        const CRUD = Self::SELECT.bits() | Self::INSERT.bits() | Self::UPDATE.bits() | Self::DELETE.bits();

        // SQL databases typically support all of these
        const SQL_FULL = Self::CRUD.bits()
            | Self::INDEXES.bits()
            | Self::REINDEX.bits()
            | Self::FOREIGN_KEYS.bits()
            | Self::CREATE_TABLE.bits()
            | Self::DROP_TABLE.bits()
            | Self::ALTER_TABLE.bits();

        // PostgreSQL adds custom types
        const POSTGRES_FULL = Self::SQL_FULL.bits()
            | Self::CREATE_TYPE.bits()
            | Self::DROP_TYPE.bits()
            | Self::ALTER_TYPE.bits();
    }
}

impl Serialize for CodeGenCapabilities {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.bits().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for CodeGenCapabilities {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let bits = u32::deserialize(deserializer)?;
        Ok(Self::from_bits(bits).unwrap_or_else(Self::empty))
    }
}

// =============================================================================
// Request Types
// =============================================================================

#[derive(Debug, Clone)]
pub struct CreateIndexRequest<'a> {
    pub index_name: &'a str,
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub columns: &'a [String],
    pub unique: bool,
}

#[derive(Debug, Clone)]
pub struct DropIndexRequest<'a> {
    pub index_name: &'a str,
    pub table_name: Option<&'a str>,
    pub schema_name: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct ReindexRequest<'a> {
    pub index_name: &'a str,
    pub schema_name: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct AddForeignKeyRequest<'a> {
    pub constraint_name: &'a str,
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub columns: &'a [String],
    pub ref_table: &'a str,
    pub ref_schema: Option<&'a str>,
    pub ref_columns: &'a [String],
    pub on_delete: Option<&'a str>,
    pub on_update: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct DropForeignKeyRequest<'a> {
    pub constraint_name: &'a str,
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct AddPrimaryKeyRequest<'a> {
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub columns: &'a [String],
}

#[derive(Debug, Clone)]
pub struct DropPrimaryKeyRequest<'a> {
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    /// Name of the existing key, when the driver introspected one. Drivers
    /// that must name the constraint to drop it refuse when it is `None`.
    pub constraint_name: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct AddUniqueRequest<'a> {
    pub constraint_name: &'a str,
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub columns: &'a [String],
}

#[derive(Debug, Clone)]
pub struct AddCheckRequest<'a> {
    pub constraint_name: &'a str,
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    /// Raw SQL condition, validated by the driver before it is interpolated.
    pub expression: &'a str,
}

/// Drops a unique or check constraint by name.
#[derive(Debug, Clone)]
pub struct DropNamedConstraintRequest<'a> {
    pub constraint_name: &'a str,
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypeAttributeDefinition {
    pub name: String,
    pub type_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TypeDefinition {
    Enum {
        values: Vec<String>,
    },
    Domain {
        base_type: String,
    },
    Composite {
        attributes: Vec<TypeAttributeDefinition>,
    },
}

#[derive(Debug, Clone)]
pub struct CreateTypeRequest<'a> {
    pub type_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub definition: TypeDefinition,
}

#[derive(Debug, Clone)]
pub struct DropTypeRequest<'a> {
    pub type_name: &'a str,
    pub schema_name: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct AddEnumValueRequest<'a> {
    pub type_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub new_value: &'a str,
}

// =============================================================================
// Column ALTER Request Types
// =============================================================================

#[derive(Debug, Clone)]
pub struct AddColumnRequest<'a> {
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub column_name: &'a str,
    pub type_name: &'a str,
    pub nullable: bool,
    /// Raw SQL default expression/literal (already formatted by the caller).
    pub default: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct DropColumnRequest<'a> {
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub column_name: &'a str,
}

#[derive(Debug, Clone)]
pub struct RenameColumnRequest<'a> {
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub from_column: &'a str,
    pub to_column: &'a str,
}

/// The desired state of a column's default when altering it.
///
/// Distinct from a plain `Option<&str>` because a column-default alter has
/// three states: leave the default untouched (represented by
/// `AlterColumnRequest.default` itself being `None`), drop it, or set it to
/// a new raw SQL expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultSpec<'a> {
    Drop,
    Set(&'a str),
}

/// An owned default alteration used by a catalog-aware table alteration plan.
///
/// `None` on [`TableAlterOperation::AlterColumn`] means retain the existing
/// default. `Drop` removes a default, while `Set("NULL")` deliberately keeps an
/// explicit SQL `NULL` default distinct from the absence of a default clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedDefaultSpec {
    Drop,
    Set(String),
}

/// An owned operation selected for one table-level alteration request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableAlterOperation {
    AlterColumn {
        name: String,
        new_type: Option<String>,
        nullable: Option<bool>,
        default: Option<OwnedDefaultSpec>,
    },
    DropColumn {
        name: String,
    },
    /// A column that does not exist yet. `default` is a raw SQL expression.
    AddColumn {
        name: String,
        type_name: String,
        nullable: bool,
        default: Option<String>,
    },
    /// A rename in place. Any `AlterColumn` or `DropColumn` in the same request
    /// that targets the renamed column uses the new name `to`.
    RenameColumn {
        from: String,
        to: String,
    },
    /// A selected change that cannot use the bounded table-alter contract.
    ///
    /// Planners must reject a request containing this variant as a whole rather
    /// than executing a supported prefix.
    Unsupported {
        description: String,
    },
}

/// Expected source values for fields selected in a table alteration request.
///
/// An absent field expectation means that field was not selected. For defaults,
/// the outer option records whether the default was selected and the inner option
/// records whether the source has no default (`Some(None)`) or an explicit one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAlterExpectedColumn {
    pub name: String,
    pub type_name: Option<String>,
    pub nullable: Option<bool>,
    pub default: Option<Option<String>>,
}

/// Complete, owned set of selected changes for a single table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAlterRequest {
    pub table: TableRef,
    pub operations: Vec<TableAlterOperation>,
    pub expected_before: Vec<TableAlterExpectedColumn>,
}

/// The driver-owned execution path a read-only preview describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableAlterRoute {
    Native,
    Rebuild,
}

/// A read-only description of a prepared table alteration.
///
/// Statements are illustrative and are never an executable apply payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAlterPreview {
    pub route: TableAlterRoute,
    pub statements: Vec<String>,
    pub warnings: Vec<String>,
    pub table_atomic: bool,
    pub driver_managed: bool,
}

/// Success-only result emitted after a driver completes its table lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableAlterOutcome {
    pub statement_count: usize,
    pub table_atomic: bool,
}

/// Driver-owned planner for catalog-aware, table-level schema alterations.
pub trait TableAlterPlanner: Send + Sync {
    fn prepare(&self, request: &TableAlterRequest) -> Result<Box<dyn PreparedTableAlter>, DbError>;
}

/// A single-use, connection-bound table alteration plan.
pub trait PreparedTableAlter: Send + Sync {
    fn preview(&self) -> &TableAlterPreview;
    fn execute(self: Box<Self>) -> Result<TableAlterOutcome, DbError>;
}

#[derive(Debug, Clone)]
pub struct AlterColumnRequest<'a> {
    pub table_name: &'a str,
    pub schema_name: Option<&'a str>,
    pub column_name: &'a str,
    pub new_type: Option<&'a str>,
    pub nullable: Option<bool>,
    pub default: Option<DefaultSpec<'a>>,
}

/// A driver's explanation for why it cannot generate DDL for a requested
/// column change, carried instead of a silent `None` so the UI can surface
/// the exact limitation to the user (see DBF-24 decision: column DDL reject
/// semantics).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlRejection {
    pub reason: String,
    pub followup: Option<&'static str>,
}

impl DdlRejection {
    pub fn unsupported() -> Self {
        Self {
            reason: "Operation not supported by this driver".to_string(),
            followup: None,
        }
    }
}

/// SQL fragments (a column type or a raw default expression) that a driver
/// interpolates verbatim into generated DDL cannot be blanket-quoted —
/// `VARCHAR(255)`, `now()` and `nextval('seq')` are all legitimate. To keep
/// that seam from becoming a DDL-injection vector, a fragment must not carry a
/// statement terminator or comment sequence that would let it smuggle a second
/// statement past the generator. Any of `;`, `--`, `/*` or `*/` is rejected.
///
/// This is the single shared gate every driver and the MCP DDL re-route call,
/// so a crafted source-schema default such as `0; DROP TABLE x; --` cannot be
/// emitted through any per-driver path.
pub fn validate_ddl_fragment(value: &str, field: &str) -> Result<(), DdlRejection> {
    const FORBIDDEN: [&str; 4] = [";", "--", "/*", "*/"];

    if let Some(marker) = FORBIDDEN.iter().find(|marker| value.contains(*marker)) {
        return Err(DdlRejection {
            reason: format!(
                "{field} contains a disallowed SQL sequence ({marker:?}); \
                 statement terminators and comment markers are rejected to prevent DDL injection"
            ),
            followup: None,
        });
    }

    Ok(())
}

/// A key or unique constraint needs at least one column.
pub fn validate_constraint_columns(columns: &[String], what: &str) -> Result<(), DdlRejection> {
    if columns.is_empty() {
        return Err(DdlRejection {
            reason: format!("{what} needs at least one column"),
            followup: None,
        });
    }

    Ok(())
}

/// `ON DELETE` / `ON UPDATE` text is interpolated verbatim by the foreign key
/// generators, so only the five standard referential actions pass. Returns the
/// trimmed action.
pub fn validated_referential_action<'a>(
    action: Option<&'a str>,
    clause: &str,
) -> Result<Option<&'a str>, DdlRejection> {
    const ACTIONS: [&str; 5] = [
        "NO ACTION",
        "RESTRICT",
        "CASCADE",
        "SET NULL",
        "SET DEFAULT",
    ];

    match action {
        None => Ok(None),
        Some(value)
            if ACTIONS
                .iter()
                .any(|known| known.eq_ignore_ascii_case(value.trim())) =>
        {
            Ok(Some(value.trim()))
        }
        Some(value) => Err(DdlRejection {
            reason: format!(
                "{clause} action {value:?} is not one of NO ACTION, RESTRICT, CASCADE, SET NULL or SET DEFAULT"
            ),
            followup: None,
        }),
    }
}

// =============================================================================
// CodeGenerator Trait
// =============================================================================

/// Trait for generating database-specific DDL.
pub trait CodeGenerator: Send + Sync {
    fn capabilities(&self) -> CodeGenCapabilities;

    fn supports(&self, cap: CodeGenCapabilities) -> bool {
        self.capabilities().contains(cap)
    }

    // =========================================================================
    // Index Operations
    // =========================================================================

    fn generate_create_index(&self, _request: &CreateIndexRequest) -> Option<String> {
        None
    }

    fn generate_drop_index(&self, _request: &DropIndexRequest) -> Option<String> {
        None
    }

    fn generate_reindex(&self, _request: &ReindexRequest) -> Option<String> {
        None
    }

    // =========================================================================
    // Foreign Key Operations
    // =========================================================================

    fn generate_add_foreign_key(&self, _request: &AddForeignKeyRequest) -> Option<String> {
        None
    }

    fn generate_drop_foreign_key(&self, _request: &DropForeignKeyRequest) -> Option<String> {
        None
    }

    // =========================================================================
    // Custom Type Operations
    // =========================================================================

    fn generate_create_type(&self, _request: &CreateTypeRequest) -> Option<String> {
        None
    }

    fn generate_drop_type(&self, _request: &DropTypeRequest) -> Option<String> {
        None
    }

    fn generate_add_enum_value(&self, _request: &AddEnumValueRequest) -> Option<String> {
        None
    }

    // =========================================================================
    // Column ALTER Operations
    // =========================================================================

    fn generate_add_column(
        &self,
        _request: &AddColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_drop_column(
        &self,
        _request: &DropColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_alter_column(
        &self,
        _request: &AlterColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_rename_column(
        &self,
        _request: &RenameColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    // =========================================================================
    // Primary Key, Unique and Check Constraint Operations
    // =========================================================================

    /// Why this driver cannot change any constraint, when that is a property of
    /// the whole driver rather than of one request. Callers that also need a
    /// foreign key generator (which only returns an `Option`) check this first
    /// so the user sees the reason instead of a generic "cannot generate".
    fn constraint_changes_rejection(&self) -> Option<DdlRejection> {
        None
    }

    fn generate_add_primary_key(
        &self,
        _request: &AddPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_drop_primary_key(
        &self,
        _request: &DropPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_add_unique(
        &self,
        _request: &AddUniqueRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_drop_unique(
        &self,
        _request: &DropNamedConstraintRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_add_check(&self, _request: &AddCheckRequest) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }

    fn generate_drop_check(
        &self,
        _request: &DropNamedConstraintRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection::unsupported())
    }
}

/// Code generator that returns `None` for all operations.
pub struct NoOpCodeGenerator;

impl CodeGenerator for NoOpCodeGenerator {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    #[test]
    fn table_alter_request_preserves_owned_default_states_and_preview_metadata() {
        let request = TableAlterRequest {
            table: crate::TableRef::new("users"),
            operations: vec![
                TableAlterOperation::AlterColumn {
                    name: "untouched".to_string(),
                    new_type: None,
                    nullable: None,
                    default: None,
                },
                TableAlterOperation::AlterColumn {
                    name: "remove_default".to_string(),
                    new_type: None,
                    nullable: None,
                    default: Some(OwnedDefaultSpec::Drop),
                },
                TableAlterOperation::AlterColumn {
                    name: "sql_null".to_string(),
                    new_type: None,
                    nullable: None,
                    default: Some(OwnedDefaultSpec::Set("NULL".to_string())),
                },
                TableAlterOperation::AlterColumn {
                    name: "text_null".to_string(),
                    new_type: None,
                    nullable: None,
                    default: Some(OwnedDefaultSpec::Set("'NULL'".to_string())),
                },
            ],
            expected_before: Vec::new(),
        };
        let preview = TableAlterPreview {
            route: TableAlterRoute::Rebuild,
            statements: vec!["illustrative only".to_string()],
            warnings: vec!["Data has not been validated.".to_string()],
            table_atomic: true,
            driver_managed: true,
        };

        assert_eq!(request.operations.len(), 4);
        assert_ne!(
            request.operations[0], request.operations[1],
            "unchanged and dropped defaults must remain distinct"
        );
        assert_ne!(request.operations[2], request.operations[3]);
        assert_eq!(preview.route, TableAlterRoute::Rebuild);
        assert!(preview.driver_managed);
        assert!(
            preview
                .warnings
                .iter()
                .any(|warning| warning.contains("not been validated"))
        );
    }

    #[test]
    fn prepared_table_alter_is_send_sync_and_executes_only_when_consumed() {
        struct FakePlanner {
            execute_calls: Arc<AtomicUsize>,
        }

        struct FakePreparedTableAlter {
            execute_calls: Arc<AtomicUsize>,
            preview: TableAlterPreview,
        }

        impl TableAlterPlanner for FakePlanner {
            fn prepare(
                &self,
                _request: &TableAlterRequest,
            ) -> Result<Box<dyn PreparedTableAlter>, DbError> {
                Ok(Box::new(FakePreparedTableAlter {
                    execute_calls: self.execute_calls.clone(),
                    preview: TableAlterPreview {
                        route: TableAlterRoute::Native,
                        statements: vec!["ALTER TABLE users DROP COLUMN legacy".to_string()],
                        warnings: vec!["Execution remains pending.".to_string()],
                        table_atomic: true,
                        driver_managed: true,
                    },
                }))
            }
        }

        impl PreparedTableAlter for FakePreparedTableAlter {
            fn preview(&self) -> &TableAlterPreview {
                &self.preview
            }

            fn execute(self: Box<Self>) -> Result<TableAlterOutcome, DbError> {
                self.execute_calls.fetch_add(1, Ordering::SeqCst);
                Ok(TableAlterOutcome {
                    statement_count: 1,
                    table_atomic: true,
                })
            }
        }

        fn assert_send_sync<T: Send + Sync + ?Sized>() {}
        assert_send_sync::<dyn TableAlterPlanner>();
        assert_send_sync::<dyn PreparedTableAlter>();

        let execute_calls = Arc::new(AtomicUsize::new(0));
        let planner = FakePlanner {
            execute_calls: execute_calls.clone(),
        };
        let request = TableAlterRequest {
            table: crate::TableRef::new("users"),
            operations: Vec::new(),
            expected_before: Vec::new(),
        };

        let prepared = planner
            .prepare(&request)
            .expect("fake planner should prepare a non-executing plan");
        assert_eq!(execute_calls.load(Ordering::SeqCst), 0);

        let preview = prepared.preview();
        assert_eq!(preview.route, TableAlterRoute::Native);
        assert_eq!(preview.statements.len(), 1);
        assert_eq!(execute_calls.load(Ordering::SeqCst), 0);

        let outcome = prepared
            .execute()
            .expect("fake prepared plan should execute once");
        assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(outcome.statement_count, 1);
        assert!(outcome.table_atomic);
    }

    #[test]
    fn capabilities_include_the_three_new_column_alter_bits() {
        let bits = CodeGenCapabilities::ADD_COLUMN
            | CodeGenCapabilities::DROP_COLUMN
            | CodeGenCapabilities::ALTER_COLUMN;

        assert!(bits.contains(CodeGenCapabilities::ADD_COLUMN));
        assert!(bits.contains(CodeGenCapabilities::DROP_COLUMN));
        assert!(bits.contains(CodeGenCapabilities::ALTER_COLUMN));
        assert_ne!(
            CodeGenCapabilities::ADD_COLUMN,
            CodeGenCapabilities::ALTER_TABLE
        );
    }

    #[test]
    fn ddl_rejection_unsupported_has_no_followup() {
        let rejection = DdlRejection::unsupported();

        assert_eq!(rejection.reason, "Operation not supported by this driver");
        assert_eq!(rejection.followup, None);
    }

    #[test]
    fn ddl_rejection_can_carry_a_named_followup() {
        let rejection = DdlRejection {
            reason: "SQLite requires a table rebuild".to_string(),
            followup: Some("DBF-158"),
        };

        assert_eq!(rejection.followup, Some("DBF-158"));
    }

    #[test]
    fn default_generate_add_column_rejects_as_unsupported() {
        let generator = NoOpCodeGenerator;
        let request = AddColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            type_name: "INTEGER",
            nullable: true,
            default: None,
        };

        let result = generator.generate_add_column(&request);

        assert_eq!(result, Err(DdlRejection::unsupported()));
    }

    #[test]
    fn default_generate_drop_column_rejects_as_unsupported() {
        let generator = NoOpCodeGenerator;
        let request = DropColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
        };

        let result = generator.generate_drop_column(&request);

        assert_eq!(result, Err(DdlRejection::unsupported()));
    }

    #[test]
    fn validate_ddl_fragment_accepts_legitimate_types_and_defaults() {
        for value in [
            "VARCHAR(255)",
            "now()",
            "nextval('users_id_seq')",
            "BIGINT",
            "0",
        ] {
            assert!(
                validate_ddl_fragment(value, "type").is_ok(),
                "expected {value:?} to pass validation"
            );
        }
    }

    #[test]
    fn validate_ddl_fragment_rejects_statement_terminator() {
        let result = validate_ddl_fragment("0; DROP TABLE x", "default");
        assert!(
            result.is_err(),
            "expected a stacked statement to be rejected"
        );
    }

    #[test]
    fn validate_ddl_fragment_rejects_comment_sequences() {
        assert!(validate_ddl_fragment("TEXT -- inject", "type").is_err());
        assert!(validate_ddl_fragment("TEXT /* inject", "type").is_err());
        assert!(validate_ddl_fragment("TEXT */ inject", "type").is_err());
    }

    #[test]
    fn default_generate_alter_column_rejects_as_unsupported() {
        let generator = NoOpCodeGenerator;
        let request = AlterColumnRequest {
            table_name: "users",
            schema_name: None,
            column_name: "age",
            new_type: Some("BIGINT"),
            nullable: None,
            default: Some(DefaultSpec::Set("0")),
        };

        let result = generator.generate_alter_column(&request);

        assert_eq!(result, Err(DdlRejection::unsupported()));
    }

    #[test]
    fn default_generate_rename_column_rejects_as_unsupported() {
        let generator = NoOpCodeGenerator;
        let request = RenameColumnRequest {
            table_name: "users",
            schema_name: None,
            from_column: "age",
            to_column: "years",
        };

        let result = generator.generate_rename_column(&request);

        assert_eq!(result, Err(DdlRejection::unsupported()));
    }

    #[test]
    fn default_constraint_generators_reject_as_unsupported() {
        let generator = NoOpCodeGenerator;
        let columns = vec!["id".to_string()];
        let named = DropNamedConstraintRequest {
            constraint_name: "c",
            table_name: "users",
            schema_name: None,
        };

        assert_eq!(generator.constraint_changes_rejection(), None);
        assert_eq!(
            generator.generate_add_primary_key(&AddPrimaryKeyRequest {
                table_name: "users",
                schema_name: None,
                columns: &columns,
            }),
            Err(DdlRejection::unsupported())
        );
        assert_eq!(
            generator.generate_drop_primary_key(&DropPrimaryKeyRequest {
                table_name: "users",
                schema_name: None,
                constraint_name: Some("pk"),
            }),
            Err(DdlRejection::unsupported())
        );
        assert_eq!(
            generator.generate_add_unique(&AddUniqueRequest {
                constraint_name: "u",
                table_name: "users",
                schema_name: None,
                columns: &columns,
            }),
            Err(DdlRejection::unsupported())
        );
        assert_eq!(
            generator.generate_drop_unique(&named),
            Err(DdlRejection::unsupported())
        );
        assert_eq!(
            generator.generate_add_check(&AddCheckRequest {
                constraint_name: "c",
                table_name: "users",
                schema_name: None,
                expression: "id > 0",
            }),
            Err(DdlRejection::unsupported())
        );
        assert_eq!(
            generator.generate_drop_check(&named),
            Err(DdlRejection::unsupported())
        );
    }

    #[test]
    fn constraint_capability_bits_are_distinct_and_not_in_sql_full() {
        let all = CodeGenCapabilities::CONSTRAINTS;

        assert_eq!(all.bits().count_ones(), 6);
        assert!(!CodeGenCapabilities::SQL_FULL.intersects(all));
        assert!(!all.intersects(CodeGenCapabilities::RENAME_COLUMN));
    }
}
