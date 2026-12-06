use crate::{DbError, Value};
use serde::{Deserialize, Serialize};

/// Placeholder style for parameterized queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PlaceholderStyle {
    /// `?` placeholders (SQLite, MySQL).
    QuestionMark,
    /// `$1`, `$2`, etc. (PostgreSQL).
    DollarNumber,
    /// `:name` or `:1` named/ordinal placeholders (Oracle, some JDBC).
    NamedColon,
    /// `@param` style placeholders (SQL Server, SQL Azure).
    AtSign,
}

/// Whether the target table of `UPDATE` and `DELETE FROM` may carry an alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MutationTargetAlias {
    /// No alias on the target (SQL Server rejects `UPDATE t a`).
    Unsupported,
    /// `UPDATE t a` and `UPDATE t AS a` are both valid.
    Accepted,
    /// Only `UPDATE t AS a` is valid (SQLite).
    RequiresAs,
}

/// Coarse family of a declared column type, shared by every dialect's
/// [`SqlDialect::type_value_expressions`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TypeFamily {
    Timestamp,
    Date,
    Time,
    Uuid,
    Boolean,
    Numeric,
    Text,
}

/// Whether the name ends in an array dimension: `[]` or a fixed-size `[3]`.
fn has_array_suffix(name: &str) -> bool {
    name.strip_suffix(']')
        .and_then(|rest| rest.rsplit_once('['))
        .is_some_and(|(_, length)| length.chars().all(|c| c.is_ascii_digit()))
}

/// Classify a driver-reported type name, ignoring case and modifiers such as
/// `varchar(255)`, `numeric(12,2)` or `timestamp(3) with time zone`.
///
/// Arrays (`text[]`, `INTEGER[3]`, `_int4`), intervals, range and multirange types and
/// unrecognised names have no family.
pub fn type_family(type_name: &str) -> Option<TypeFamily> {
    let mut name = type_name.trim().to_ascii_lowercase();

    // ClickHouse wraps the base type: `Nullable(DateTime)`.
    while let Some(inner) = ["nullable(", "lowcardinality("]
        .iter()
        .find_map(|wrapper| name.strip_prefix(wrapper))
        .and_then(|rest| rest.strip_suffix(')'))
    {
        name = inner.trim().to_string();
    }

    if name.is_empty() || name.starts_with('_') || has_array_suffix(&name) {
        return None;
    }

    let base = name.split('(').next().unwrap_or(&name).trim();

    if base.starts_with("interval") {
        return None;
    }

    // `daterange` and `int4range` look like their element type by prefix, but a
    // scalar expression such as `now()` is not a valid range value.
    if base.ends_with("range") || base.contains("multirange") {
        return None;
    }

    if base.contains("uuid") || base.contains("uniqueidentifier") {
        return Some(TypeFamily::Uuid);
    }

    if base.contains("timestamp") || base.contains("datetime") {
        return Some(TypeFamily::Timestamp);
    }

    if base.starts_with("date") {
        return Some(TypeFamily::Date);
    }

    if base.starts_with("time") {
        return Some(TypeFamily::Time);
    }

    if base.starts_with("bool") {
        return Some(TypeFamily::Boolean);
    }

    const NUMERIC_PREFIXES: [&str; 17] = [
        "int",
        "uint",
        "tinyint",
        "smallint",
        "mediumint",
        "bigint",
        "serial",
        "smallserial",
        "bigserial",
        "numeric",
        "decimal",
        "number",
        "float",
        "double",
        "real",
        "money",
        "smallmoney",
    ];
    if NUMERIC_PREFIXES
        .iter()
        .any(|prefix| base.starts_with(prefix))
    {
        return Some(TypeFamily::Numeric);
    }

    if base.contains("char") || base.contains("text") || base == "string" || base == "clob" {
        return Some(TypeFamily::Text);
    }

    None
}

/// Database-specific SQL syntax (quoting, escaping, literals).
pub trait SqlDialect: Send + Sync {
    /// Quote an identifier (table/column name).
    ///
    /// - PostgreSQL/SQLite: `"name"` (double quotes)
    /// - MySQL: `` `name` `` (backticks)
    fn quote_identifier(&self, name: &str) -> String;

    /// Build a qualified table reference.
    ///
    /// - PostgreSQL: `"schema"."table"`
    /// - MySQL: `` `database`.`table` ``
    /// - SQLite: `"table"` (no schema prefix)
    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String;

    /// Convert a Value to a SQL literal string.
    fn value_to_literal(&self, value: &Value) -> String;

    /// Convert a Value to a SQL literal string, optionally guided by the
    /// target column's driver-reported type name.
    ///
    /// Default implementation ignores the type and delegates to
    /// [`Self::value_to_literal`]. Dialects override this to handle cases
    /// where the destination column type is needed to pick the right literal
    /// syntax — e.g. PostgreSQL needs `ARRAY[...]::text[]` for `text[]`
    /// columns instead of the generic `::jsonb` fallback.
    fn value_to_literal_typed(&self, value: &Value, _col_type: Option<&str>) -> String {
        self.value_to_literal(value)
    }

    /// The right-hand side of an assignment: the expression written verbatim
    /// when the assignment carries one, otherwise the typed literal.
    fn assignment_to_sql(&self, assignment: &crate::data::crud::ColumnAssignment) -> String {
        match &assignment.expression {
            Some(expression) => expression.clone(),
            None => self.value_to_literal_typed(&assignment.value, assignment.type_name.as_deref()),
        }
    }

    /// SQL expressions that make a sensible value for a column of the declared
    /// type (`now()` for a timestamp, `gen_random_uuid()` for a uuid), best
    /// first. Empty when the type is unknown or has no useful candidate.
    ///
    /// The default is ANSI SQL by type family; dialects override it where the
    /// native function differs.
    fn type_value_expressions(&self, type_name: &str) -> Vec<&'static str> {
        match type_family(type_name) {
            Some(TypeFamily::Timestamp) => vec!["CURRENT_TIMESTAMP"],
            Some(TypeFamily::Date) => vec!["CURRENT_DATE"],
            Some(TypeFamily::Time) => vec!["CURRENT_TIME"],
            Some(TypeFamily::Boolean) => vec!["TRUE", "FALSE"],
            Some(TypeFamily::Numeric) => vec!["0"],
            Some(TypeFamily::Text) => vec!["''"],
            Some(TypeFamily::Uuid) | None => Vec::new(),
        }
    }

    /// The column type for text of any length, used when a table is created
    /// from columns that carry no type name (a loose CSV or JSON file).
    /// `TEXT` unless the engine has no such type or truncates it.
    fn text_column_type(&self) -> &'static str {
        "TEXT"
    }

    /// Escape a string for use inside a single-quoted literal.
    fn escape_string(&self, s: &str) -> String;

    /// Whether `\` escapes the next character inside `'...'` and `"..."`
    /// string literals (MySQL, ClickHouse). Scanners that skip quoted spans
    /// rely on this to find where a literal really ends; it cannot be probed
    /// through `escape_string` because a dialect may render literals as hex.
    fn string_backslash_escapes(&self) -> bool {
        false
    }

    /// Whether `[name]` quotes an identifier (SQL Server), so `[`..`]` can
    /// hold parentheses, commas and quotes that are not SQL syntax.
    fn bracket_quoted_identifiers(&self) -> bool {
        false
    }

    /// Whether a column may be declared without a type (SQLite, Turso), so an
    /// explicitly empty type is a valid request rather than a missing one.
    fn allows_typeless_columns(&self) -> bool {
        false
    }

    /// Returns the placeholder style for this dialect.
    fn placeholder_style(&self) -> PlaceholderStyle;

    /// Whether this dialect supports RETURNING clause in INSERT/UPDATE/DELETE.
    /// PostgreSQL supports it natively; SQLite/MySQL require re-query.
    fn supports_returning(&self) -> bool {
        false
    }

    /// Whether the target table of `UPDATE` and `DELETE FROM` accepts an
    /// alias, and whether it needs `AS`. Off by default because the syntax
    /// differs between engines and versions.
    fn mutation_target_alias(&self) -> MutationTargetAlias {
        MutationTargetAlias::Unsupported
    }

    /// Build the column expression used for value comparisons.
    ///
    /// Most dialects can compare directly on the quoted column name.
    /// PostgreSQL overrides this for selected text-like types.
    fn comparison_column_expr(&self, col_name: &str, _col_type: &str) -> String {
        col_name.to_string()
    }

    /// Build a JSON comparison expression.
    ///
    /// Default implementation compares with the regular operator and literal.
    /// Dialects can override this when explicit casting is required.
    fn json_filter_expr(&self, col_name: &str, op: &str, literal: &str, _col_type: &str) -> String {
        format!("{} {} {}", col_name, op, literal)
    }

    /// Normalise an identifier for case-insensitive comparison.
    ///
    /// The default lowercases the name, matching the behaviour of PostgreSQL
    /// and SQLite for unquoted identifiers. Dialects where comparison is
    /// case-preserving (e.g. SQL Server with a case-sensitive collation) may
    /// override this to return the name unchanged.
    fn normalize_identifier<'a>(&self, name: &'a str) -> std::borrow::Cow<'a, str> {
        std::borrow::Cow::Owned(name.to_lowercase())
    }

    /// Whether this dialect supports row-value constructors in IN lists.
    ///
    /// Standard SQL and most engines (PostgreSQL, MySQL, SQLite) accept:
    ///   `(col_a, col_b) IN ((?, ?), (?, ?))`
    ///
    /// SQL Server (T-SQL) does NOT — composite PK chunks must be expressed as
    /// OR-of-AND predicates instead. Returns `true` for all dialects except
    /// the MSSQL override.
    fn supports_row_constructor_in(&self) -> bool {
        true
    }

    /// Returns the dialect-appropriate clause to append at the END of a SELECT
    /// to limit rows. Safe to append after `ORDER BY`.
    ///
    /// Most dialects use `LIMIT n`. SQL Server (T-SQL) requires
    /// `OFFSET 0 ROWS FETCH NEXT n ROWS ONLY` because `LIMIT` is not valid T-SQL.
    fn limit_clause(&self, n: u32) -> String {
        format!("LIMIT {}", n)
    }

    /// Returns the dialect-appropriate clause for OFFSET-based pagination
    /// without a keyset predicate (used by the data-transfer engine's
    /// `TableSource` when a table has no single-column primary key to page
    /// by). Safe to append after `ORDER BY`.
    ///
    /// Most dialects use `LIMIT n OFFSET m`. SQL Server (T-SQL) has no LIMIT
    /// keyword at all and requires `OFFSET m ROWS FETCH NEXT n ROWS ONLY`,
    /// which is why this is a separate method from [`Self::limit_clause`]
    /// rather than the caller concatenating `limit_clause` with a literal
    /// `OFFSET m`.
    fn limit_offset_clause(&self, n: u32, offset: u64) -> String {
        if offset == 0 {
            return self.limit_clause(n);
        }
        format!("LIMIT {} OFFSET {}", n, offset)
    }

    /// Returns the row-limiting tail of a SELECT rendered from a
    /// `VisualQuerySpec`, or `None` when the statement needs none.
    ///
    /// The result is placed after the statement's `ORDER BY`, as its own
    /// line. `limit` is `None` when the query is unbounded, and
    /// `has_order_by` tells whether the statement already carries an
    /// `ORDER BY`, for dialects whose limiting syntax depends on one.
    ///
    /// Most dialects use `LIMIT n` and `OFFSET m`. SQL Server (T-SQL)
    /// overrides this with `OFFSET m ROWS FETCH NEXT n ROWS ONLY`.
    fn select_limit_offset_clause(
        &self,
        limit: Option<u64>,
        offset: u64,
        _has_order_by: bool,
    ) -> Option<String> {
        match (limit, offset) {
            (None, 0) => None,
            (Some(n), 0) => Some(format!("LIMIT {}", n)),
            (None, o) => Some(format!("OFFSET {}", o)),
            (Some(n), o) => Some(format!("LIMIT {}\nOFFSET {}", n, o)),
        }
    }

    /// Whether this dialect requires HAVING clauses to repeat the full aggregate
    /// expression rather than referencing the column alias.
    ///
    /// SQL Server does not allow aliases defined in the SELECT list to be
    /// referenced in HAVING; the aggregate expression must be repeated.
    /// All other supported dialects (PostgreSQL, SQLite, MySQL) accept aliases.
    fn having_repeats_aggregate_expressions(&self) -> bool {
        false
    }

    /// Whether `DROP ... CASCADE` drops the objects that depend on the
    /// dropped object.
    ///
    /// Defaults to `false`: SQL Server and SQLite reject the keyword, and
    /// MySQL parses it but does nothing with it. Dialects whose database
    /// honors it (PostgreSQL, Redshift) opt in.
    fn supports_drop_cascade(&self) -> bool {
        false
    }

    /// Build a `DROP TABLE` statement for this dialect, without a trailing
    /// semicolon. This is the one builder behind the drop table preview, the
    /// sidebar drop and the MCP `drop_table` tool, so all three run the same
    /// text.
    ///
    /// The schema and table are quoted one by one rather than through
    /// [`Self::qualified_table`], because some dialects (SQLite) drop the
    /// schema there, and an unqualified `DROP TABLE` can resolve to a
    /// same-named temporary table.
    ///
    /// # Errors
    ///
    /// Returns [`DbError::NotSupported`] when `cascade` is requested and
    /// [`Self::supports_drop_cascade`] is `false`, instead of writing a
    /// statement the database would reject or silently ignore.
    fn drop_table_statement(
        &self,
        schema: Option<&str>,
        table: &str,
        if_exists: bool,
        cascade: bool,
    ) -> Result<String, DbError> {
        if cascade && !self.supports_drop_cascade() {
            return Err(drop_cascade_not_supported());
        }

        let quoted_table = match schema {
            Some(schema) => format!(
                "{}.{}",
                self.quote_identifier(schema),
                self.quote_identifier(table)
            ),
            None => self.quote_identifier(table),
        };

        let mut statement = String::from("DROP TABLE ");

        if if_exists {
            statement.push_str("IF EXISTS ");
        }

        statement.push_str(&quoted_table);

        if cascade {
            statement.push_str(" CASCADE");
        }

        Ok(statement)
    }

    /// Build an UPSERT statement for this dialect.
    fn build_upsert_statement(
        &self,
        _schema: Option<&str>,
        _table: &str,
        _assignments: &[crate::data::crud::ColumnAssignment],
        _conflict_columns: &[String],
        _update_assignments: &[crate::data::crud::ColumnAssignment],
    ) -> Option<String> {
        None
    }
}

/// The error returned when a drop asks for CASCADE on a dialect without it.
pub(crate) fn drop_cascade_not_supported() -> DbError {
    DbError::NotSupported(
        "this database does not support DROP ... CASCADE; drop the dependent objects first"
            .to_string(),
    )
}

/// Shared so every double-quoting dialect escapes identifiers the same way.
pub fn quote_double_quoted_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Default SQL dialect using ANSI SQL conventions (double-quote identifiers).
pub struct DefaultSqlDialect;

impl SqlDialect for DefaultSqlDialect {
    fn quote_identifier(&self, name: &str) -> String {
        quote_double_quoted_identifier(name)
    }

    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
        match schema {
            Some(s) => format!(
                "{}.{}",
                self.quote_identifier(s),
                self.quote_identifier(table)
            ),
            None => self.quote_identifier(table),
        }
    }

    fn value_to_literal(&self, value: &Value) -> String {
        match value {
            Value::Null => "NULL".to_string(),
            Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) => {
                if f.is_nan() {
                    "'NaN'".to_string()
                } else if f.is_infinite() {
                    if *f > 0.0 {
                        "'Infinity'".to_string()
                    } else {
                        "'-Infinity'".to_string()
                    }
                } else {
                    f.to_string()
                }
            }
            Value::Text(s) => format!("'{}'", self.escape_string(s)),
            Value::Bytes(b) => {
                let hex: String = b.iter().map(|byte| format!("{:02x}", byte)).collect();
                format!("X'{}'", hex)
            }
            Value::Json(s) => format!("'{}'", self.escape_string(s)),
            Value::Decimal(s) => s.clone(),
            Value::DateTime(dt) => format!("'{}'", dt.format("%Y-%m-%d %H:%M:%S%.f")),
            Value::Date(d) => format!("'{}'", d.format("%Y-%m-%d")),
            Value::Time(t) => format!("'{}'", t.format("%H:%M:%S%.f")),
            Value::Array(arr) => {
                let items: Vec<String> = arr.iter().map(|v| self.value_to_literal(v)).collect();
                format!("ARRAY[{}]", items.join(", "))
            }
            Value::Document(doc) => {
                let json = serde_json::to_string(doc).unwrap_or_else(|_| "{}".to_string());
                format!("'{}'", self.escape_string(&json))
            }
            Value::ObjectId(id) => format!("'{}'", self.escape_string(id)),
            Value::Unsupported(_) => "NULL".to_string(),
        }
    }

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
        assignments: &[crate::data::crud::ColumnAssignment],
        conflict_columns: &[String],
        update_assignments: &[crate::data::crud::ColumnAssignment],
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

#[cfg(test)]
mod tests {
    #[test]
    fn default_dialect_offers_ansi_expressions_by_type_family() {
        let dialect = DefaultSqlDialect;

        assert_eq!(
            dialect.type_value_expressions("TIMESTAMP(3) WITH TIME ZONE"),
            vec!["CURRENT_TIMESTAMP"]
        );
        assert_eq!(
            dialect.type_value_expressions("timestamptz"),
            vec!["CURRENT_TIMESTAMP"]
        );
        assert_eq!(dialect.type_value_expressions("date"), vec!["CURRENT_DATE"]);
        assert_eq!(
            dialect.type_value_expressions("time without time zone"),
            vec!["CURRENT_TIME"]
        );
        assert_eq!(
            dialect.type_value_expressions("bool"),
            vec!["TRUE", "FALSE"]
        );
        assert_eq!(dialect.type_value_expressions("int4"), vec!["0"]);
        assert_eq!(dialect.type_value_expressions("numeric(12,2)"), vec!["0"]);
        assert_eq!(dialect.type_value_expressions("varchar(255)"), vec!["''"]);
        assert_eq!(
            dialect.type_value_expressions("character varying"),
            vec!["''"]
        );
    }

    #[test]
    fn type_family_rejects_arrays_intervals_and_unknown_names() {
        use super::{TypeFamily, type_family};

        assert_eq!(type_family("uuid"), Some(TypeFamily::Uuid));
        assert_eq!(type_family("  DateTime2(7) "), Some(TypeFamily::Timestamp));
        assert_eq!(type_family("Nullable(Date)"), Some(TypeFamily::Date));
        assert_eq!(type_family("text[]"), None);
        assert_eq!(type_family("INTEGER[3]"), None);
        assert_eq!(type_family("varchar(10)[2]"), None);
        assert_eq!(type_family("INTEGER[3][]"), None);
        assert_eq!(type_family("INTEGER[2][3]"), None);
        assert_eq!(type_family("Nullable(INTEGER[3])"), None);
        assert_eq!(type_family("_int4"), None);
        assert_eq!(type_family("interval day to second"), None);
        assert_eq!(type_family("geometry"), None);
        assert_eq!(type_family(""), None);
        assert!(
            DefaultSqlDialect
                .type_value_expressions("geometry")
                .is_empty()
        );
    }

    #[test]
    fn range_types_have_no_family_and_no_value_expressions() {
        use super::type_family;

        for name in [
            "daterange",
            "tsrange",
            "tstzrange",
            "int4range",
            "int8range",
            "numrange",
            "datemultirange",
            "tsmultirange",
            "tstzmultirange",
            "int4multirange",
            "int8multirange",
            "nummultirange",
            "DateRange",
        ] {
            assert_eq!(type_family(name), None, "{name}");
            assert!(
                DefaultSqlDialect.type_value_expressions(name).is_empty(),
                "{name}"
            );
        }
    }

    use super::*;

    #[test]
    fn double_quoted_identifier_wraps_plain_name() {
        assert_eq!(quote_double_quoted_identifier("users"), "\"users\"");
    }

    #[test]
    fn double_quoted_identifier_doubles_embedded_quotes() {
        assert_eq!(
            quote_double_quoted_identifier("we\"ird\""),
            "\"we\"\"ird\"\"\""
        );
    }

    #[test]
    fn default_dialect_quotes_through_shared_function() {
        assert_eq!(
            DefaultSqlDialect.quote_identifier("a\"b"),
            quote_double_quoted_identifier("a\"b")
        );
    }

    struct NopDialect;

    impl SqlDialect for NopDialect {
        fn quote_identifier(&self, name: &str) -> String {
            format!("\"{}\"", name)
        }

        fn qualified_table(&self, _schema: Option<&str>, table: &str) -> String {
            table.to_string()
        }

        fn value_to_literal(&self, _value: &crate::Value) -> String {
            "?".to_string()
        }

        fn escape_string(&self, s: &str) -> String {
            s.to_string()
        }

        fn placeholder_style(&self) -> PlaceholderStyle {
            PlaceholderStyle::QuestionMark
        }
    }

    #[test]
    fn normalize_default_lowercases() {
        let dialect = NopDialect;
        assert_eq!(
            dialect.normalize_identifier("Created_By_Id"),
            "created_by_id"
        );
    }

    #[test]
    fn normalize_default_preserves_already_lowercase() {
        let dialect = NopDialect;
        assert_eq!(dialect.normalize_identifier("email"), "email");
    }

    // F-R3-1: limit_clause default returns LIMIT n (used by Postgres, MySQL, SQLite)
    #[test]
    fn postgres_limit_clause_uses_limit() {
        let dialect = NopDialect;
        assert_eq!(dialect.limit_clause(5), "LIMIT 5");
    }

    // F-R3-1: limit_clause with n=1
    #[test]
    fn default_limit_clause_single_row() {
        let dialect = NopDialect;
        assert_eq!(dialect.limit_clause(1), "LIMIT 1");
    }

    // Data-transfer engine's offset-fallback pagination (T15): tables without a
    // single-column PK page by LIMIT/OFFSET instead of a keyset predicate.
    #[test]
    fn default_limit_offset_clause_with_zero_offset_matches_limit_clause() {
        let dialect = NopDialect;
        assert_eq!(dialect.limit_offset_clause(5, 0), "LIMIT 5");
    }

    #[test]
    fn default_limit_offset_clause_with_nonzero_offset_appends_offset() {
        let dialect = NopDialect;
        assert_eq!(dialect.limit_offset_clause(5, 10), "LIMIT 5 OFFSET 10");
    }

    #[test]
    fn default_drop_table_statement_rejects_cascade() {
        let dialect = DefaultSqlDialect;

        assert!(!dialect.supports_drop_cascade());
        assert!(matches!(
            dialect.drop_table_statement(Some("public"), "orders", true, true),
            Err(DbError::NotSupported(_))
        ));
        assert_eq!(
            dialect
                .drop_table_statement(Some("public"), "orders", true, false)
                .expect("a plain drop builds"),
            "DROP TABLE IF EXISTS \"public\".\"orders\""
        );
        assert_eq!(
            dialect
                .drop_table_statement(None, "orders", false, false)
                .expect("a plain drop builds"),
            "DROP TABLE \"orders\""
        );
    }

    #[test]
    fn drop_table_statement_adds_cascade_when_asked_and_supported() {
        struct CascadeDialect;

        impl SqlDialect for CascadeDialect {
            fn quote_identifier(&self, name: &str) -> String {
                format!("\"{}\"", name)
            }

            fn qualified_table(&self, _schema: Option<&str>, table: &str) -> String {
                self.quote_identifier(table)
            }

            fn value_to_literal(&self, _value: &crate::Value) -> String {
                "?".to_string()
            }

            fn escape_string(&self, s: &str) -> String {
                s.to_string()
            }

            fn placeholder_style(&self) -> PlaceholderStyle {
                PlaceholderStyle::DollarNumber
            }

            fn supports_drop_cascade(&self) -> bool {
                true
            }
        }

        let dialect = CascadeDialect;

        assert_eq!(
            dialect
                .drop_table_statement(Some("main"), "orders", true, true)
                .expect("cascade is supported"),
            "DROP TABLE IF EXISTS \"main\".\"orders\" CASCADE",
            "the schema is kept even where qualified_table drops it"
        );
        assert_eq!(
            dialect
                .drop_table_statement(None, "orders", false, false)
                .expect("a plain drop builds"),
            "DROP TABLE \"orders\""
        );
    }
}
