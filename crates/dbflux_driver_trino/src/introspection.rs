use dbflux_core::{
    CollectionPresentation, ColumnInfo, DatabaseInfo, DbError, DbSchemaInfo, FormattedError,
    SqlDialect, TableInfo, Value, ViewInfo,
};

use crate::connection::CoordinatorConnection;
use crate::dialect::TRINO_DIALECT;
use crate::protocol::StatementOptions;
use dbflux_core::Connection;

const CATALOGS_SQL: &str = "SHOW CATALOGS";

pub(crate) fn list_catalogs(
    connection: &CoordinatorConnection,
) -> Result<Vec<DatabaseInfo>, DbError> {
    let current = connection.active_database();
    let result = connection.execute_sql(CATALOGS_SQL, StatementOptions::default())?;
    Ok(result
        .rows
        .iter()
        .filter_map(|row| text_at(row, 0))
        .map(|name| DatabaseInfo {
            is_current: current.as_deref() == Some(name),
            name: name.to_string(),
        })
        .collect())
}

fn information_schema(catalog: &str, view: &str) -> String {
    format!(
        "{}.information_schema.{view}",
        TRINO_DIALECT.quote_identifier(catalog)
    )
}

fn literal(value: &str) -> String {
    TRINO_DIALECT.value_to_literal(&Value::Text(value.to_string()))
}

/// The schema names of one catalog, `information_schema` excluded, without
/// their tables: what the Schema selector lists.
pub(crate) fn list_schemas(
    connection: &CoordinatorConnection,
    catalog: &str,
) -> Result<Vec<DbSchemaInfo>, DbError> {
    let sql = format!(
        "SELECT schema_name FROM {} WHERE schema_name <> 'information_schema' \
         ORDER BY schema_name",
        information_schema(catalog, "schemata")
    );
    let result = connection.execute_sql(&sql, StatementOptions::default())?;
    Ok(result
        .rows
        .iter()
        .filter_map(|row| text_at(row, 0))
        .map(|name| DbSchemaInfo {
            name: name.to_string(),
            tables: Vec::new(),
            views: Vec::new(),
            custom_types: None,
        })
        .collect())
}

/// Every schema except `information_schema`, with its tables and views, in
/// one query. Tables carry their schema so the sidebar can group them.
pub(crate) fn schema_for_catalog(
    connection: &CoordinatorConnection,
    catalog: &str,
) -> Result<DbSchemaInfo, DbError> {
    let sql = format!(
        "SELECT table_schema, table_name, table_type FROM {} \
         WHERE table_schema <> 'information_schema' ORDER BY table_schema, table_name",
        information_schema(catalog, "tables")
    );
    let result = connection.execute_sql(&sql, StatementOptions::default())?;
    let mut tables = Vec::new();
    let mut views = Vec::new();
    for row in &result.rows {
        let (Some(schema), Some(name), Some(table_type)) =
            (text_at(row, 0), text_at(row, 1), text_at(row, 2))
        else {
            continue;
        };
        if table_type.eq_ignore_ascii_case("VIEW") {
            views.push(ViewInfo {
                name: name.to_string(),
                schema: Some(schema.to_string()),
            });
        } else {
            tables.push(shallow_table(schema, name));
        }
    }
    Ok(DbSchemaInfo {
        name: catalog.to_string(),
        tables,
        views,
        custom_types: None,
    })
}

pub(crate) fn table_details(
    connection: &CoordinatorConnection,
    catalog: &str,
    schema: &str,
    table: &str,
) -> Result<TableInfo, DbError> {
    let sql = format!(
        "SELECT column_name, data_type, is_nullable, column_default FROM {} \
         WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position",
        information_schema(catalog, "columns"),
        literal(schema),
        literal(table)
    );
    let result = connection.execute_sql(&sql, StatementOptions::default())?;
    if result.rows.is_empty() {
        return Err(DbError::ObjectNotFound(FormattedError::new(format!(
            "{} table {catalog}.{schema}.{table} was not found",
            connection.product_name()
        ))));
    }
    let columns = result
        .rows
        .iter()
        .filter_map(|row| column_info(row))
        .collect();
    Ok(TableInfo {
        name: table.to_string(),
        schema: Some(schema.to_string()),
        columns: Some(columns),
        ..shallow_table(schema, table)
    })
}

fn column_info(row: &[Value]) -> Option<ColumnInfo> {
    Some(ColumnInfo {
        name: text_at(row, 0)?.to_string(),
        type_name: text_at(row, 1)?.to_string(),
        nullable: text_at(row, 2).is_none_or(|value| value.eq_ignore_ascii_case("YES")),
        is_primary_key: false,
        default_value: text_at(row, 3).map(str::to_string),
        enum_values: None,
    })
}

fn shallow_table(schema: &str, name: &str) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: Some(schema.to_string()),
        columns: None,
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: CollectionPresentation::DataGrid,
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn text_at(row: &[Value], index: usize) -> Option<&str> {
    match row.get(index)? {
        Value::Text(value) => Some(value),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{column_info, information_schema, literal, shallow_table};
    use dbflux_core::Value;

    #[test]
    fn quotes_the_catalog_and_escapes_literals() {
        assert_eq!(
            information_schema("my\"cat", "tables"),
            "\"my\"\"cat\".information_schema.tables"
        );
        assert_eq!(literal("it's"), "'it''s'");
    }

    #[test]
    fn column_rows_map_type_nullability_and_default() {
        let column = column_info(&[
            Value::Text("id".to_string()),
            Value::Text("decimal(10,2)".to_string()),
            Value::Text("NO".to_string()),
            Value::Text("0".to_string()),
        ])
        .unwrap();

        assert_eq!(column.name, "id");
        assert_eq!(column.type_name, "decimal(10,2)");
        assert!(!column.nullable);
        assert_eq!(column.default_value.as_deref(), Some("0"));

        let nullable = column_info(&[
            Value::Text("n".to_string()),
            Value::Text("varchar".to_string()),
            Value::Text("YES".to_string()),
            Value::Null,
        ])
        .unwrap();
        assert!(nullable.nullable);
        assert_eq!(nullable.default_value, None);
    }

    #[test]
    fn shallow_tables_carry_their_schema_and_no_columns() {
        let table = shallow_table("web", "events");
        assert_eq!(table.schema.as_deref(), Some("web"));
        assert!(table.columns.is_none());
    }
}
