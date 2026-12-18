//! SQL for browsing and counting a table.
//!
//! The default `Connection::browse_table` sends the table's schema as
//! `QueryRequest.database`, which Trino reads as the catalog, and renders
//! `LIMIT n OFFSET m`, which Trino rejects. Here the table is named in full
//! (`catalog.schema.table`) and the paging follows the dialect.

use dbflux_core::{
    DbError, SortDirection, SqlDialect, TableBrowseRequest, TableCountRequest,
    render_semantic_filter_sql,
};

use crate::dialect::TRINO_DIALECT;

/// The table's name as the statement should spell it. A catalog only takes
/// part when the schema is known, because `catalog.table` is not a valid name.
fn qualified_table(catalog: Option<&str>, schema: Option<&str>, table: &str) -> String {
    let mut parts = Vec::with_capacity(3);
    if let Some(schema) = schema {
        parts.extend(catalog);
        parts.push(schema);
    }
    parts.push(table);
    parts
        .into_iter()
        .map(|part| TRINO_DIALECT.quote_identifier(part))
        .collect::<Vec<_>>()
        .join(".")
}

/// The catalog the request still has to select itself, because the table name
/// has no schema to carry it.
pub(crate) fn unqualified_catalog(database: Option<&str>, schema: Option<&str>) -> Option<String> {
    database.filter(|_| schema.is_none()).map(str::to_string)
}

fn push_filter(
    sql: &mut String,
    semantic: Option<&dbflux_core::SemanticFilter>,
    filter: Option<&str>,
) -> Result<(), DbError> {
    if let Some(semantic) = semantic {
        sql.push_str(" WHERE ");
        sql.push_str(&render_semantic_filter_sql(semantic, &TRINO_DIALECT)?);
    } else if let Some(filter) = filter.map(str::trim).filter(|filter| !filter.is_empty()) {
        sql.push_str(" WHERE ");
        sql.push_str(filter);
    }
    Ok(())
}

pub(crate) fn browse_sql(request: &TableBrowseRequest) -> Result<String, DbError> {
    let table = qualified_table(
        request.database.as_deref(),
        request.table.schema.as_deref(),
        &request.table.name,
    );
    let mut sql = format!(
        "SELECT {} FROM {table}",
        request.select_list_with(&TRINO_DIALECT)
    );
    push_filter(
        &mut sql,
        request.semantic_filter.as_ref(),
        request.filter.as_deref(),
    )?;

    if !request.order_by.is_empty() {
        let columns: Vec<String> = request
            .order_by
            .iter()
            .map(|column| {
                let direction = match column.direction {
                    SortDirection::Ascending => "ASC",
                    SortDirection::Descending => "DESC",
                };
                format!("{} {direction}", column.column.quoted_with(&TRINO_DIALECT))
            })
            .collect();
        sql.push_str(" ORDER BY ");
        sql.push_str(&columns.join(", "));
    }

    sql.push(' ');
    sql.push_str(
        &TRINO_DIALECT.limit_offset_clause(request.pagination.limit(), request.pagination.offset()),
    );
    Ok(sql)
}

pub(crate) fn count_sql(request: &TableCountRequest) -> Result<String, DbError> {
    let table = qualified_table(
        request.database.as_deref(),
        request.table.schema.as_deref(),
        &request.table.name,
    );
    let mut sql = format!("SELECT COUNT(*) FROM {table}");
    push_filter(
        &mut sql,
        request.semantic_filter.as_ref(),
        request.filter.as_deref(),
    )?;
    Ok(sql)
}

#[cfg(test)]
mod tests {
    use super::{browse_sql, count_sql, unqualified_catalog};
    use dbflux_core::{OrderByColumn, Pagination, TableBrowseRequest, TableCountRequest, TableRef};

    fn nation() -> TableRef {
        TableRef::with_schema("tiny", "nation")
    }

    #[test]
    fn browse_names_the_catalog_and_keeps_the_schema_a_schema() {
        let request = TableBrowseRequest::new(nation()).with_database(Some("tpch".to_string()));

        assert_eq!(
            browse_sql(&request).unwrap(),
            "SELECT * FROM \"tpch\".\"tiny\".\"nation\" LIMIT 100"
        );
    }

    #[test]
    fn browse_without_a_catalog_uses_the_session_catalog() {
        let request = TableBrowseRequest::new(nation());

        assert_eq!(
            browse_sql(&request).unwrap(),
            "SELECT * FROM \"tiny\".\"nation\" LIMIT 100"
        );
    }

    #[test]
    fn browse_pages_with_offset_before_limit() {
        let request = TableBrowseRequest::new(nation())
            .with_database(Some("tpch".to_string()))
            .with_order_by(vec![OrderByColumn::asc("n_nationkey")])
            .with_pagination(Pagination::Offset {
                limit: 25,
                offset: 50,
            });

        assert_eq!(
            browse_sql(&request).unwrap(),
            "SELECT * FROM \"tpch\".\"tiny\".\"nation\" ORDER BY \"n_nationkey\" ASC OFFSET 50 LIMIT 25"
        );
    }

    #[test]
    fn browse_with_a_filter_pages_with_offset_before_limit() {
        let request = TableBrowseRequest::new(nation())
            .with_filter("n_regionkey = 1")
            .with_pagination(Pagination::Offset {
                limit: 10,
                offset: 20,
            });

        assert_eq!(
            browse_sql(&request).unwrap(),
            "SELECT * FROM \"tiny\".\"nation\" WHERE n_regionkey = 1 OFFSET 20 LIMIT 10"
        );
    }

    #[test]
    fn count_names_the_catalog() {
        let request = TableCountRequest::new(nation()).with_database(Some("tpch".to_string()));

        assert_eq!(
            count_sql(&request).unwrap(),
            "SELECT COUNT(*) FROM \"tpch\".\"tiny\".\"nation\""
        );
    }

    #[test]
    fn a_table_without_a_schema_carries_the_catalog_on_the_request() {
        let request = TableBrowseRequest::new(TableRef::new("nation"))
            .with_database(Some("tpch".to_string()));

        assert_eq!(
            browse_sql(&request).unwrap(),
            "SELECT * FROM \"nation\" LIMIT 100"
        );
        assert_eq!(
            unqualified_catalog(Some("tpch"), None).as_deref(),
            Some("tpch")
        );
        assert_eq!(unqualified_catalog(Some("tpch"), Some("tiny")), None);
    }
}
