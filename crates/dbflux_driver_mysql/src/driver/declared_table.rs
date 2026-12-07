use dbflux_core::{
    DbError, MetadataCompleteness, SqlDialect, TableCreationMetadata, TableInfo,
    validate_column_type, validate_ddl_fragment,
};

use super::MysqlDialect;

/// Where a `create_table` request gets its definition from.
///
/// `SHOW CREATE TABLE` reads the live target, so it can only copy a table that
/// already exists (schema diff from a reference connection, "Generate SQL",
/// transfer). A table declared in the table editor does not exist yet, so the
/// editor hands over explicit `TableCreationMetadata` and the DDL is rendered
/// from the `TableInfo`. MySQL never produces creation metadata for a live
/// table (`Connection::table_creation_metadata` is not implemented), so
/// metadata being present is the explicit marker of a declared table; absent
/// metadata keeps meaning "copy the live object".
pub(super) enum CreateTableSource<'a> {
    LiveShowCreateTable,
    Declared(&'a TableCreationMetadata),
}

impl<'a> CreateTableSource<'a> {
    pub(super) fn from_metadata(metadata: Option<&'a TableCreationMetadata>) -> Self {
        match metadata {
            Some(metadata) => Self::Declared(metadata),
            None => Self::LiveShowCreateTable,
        }
    }
}

fn refuse(reason: String) -> DbError {
    DbError::NotSupported(reason)
}

pub(super) fn declared_create_table_ddl(
    table: &TableInfo,
    metadata: &TableCreationMetadata,
) -> Result<String, DbError> {
    if metadata.table != table.name || metadata.schema != table.schema {
        return Err(refuse(format!(
            "creation metadata is bound to `{}` but CREATE TABLE was requested for `{}`",
            metadata.table, table.name
        )));
    }

    let columns = table
        .columns
        .as_deref()
        .filter(|columns| !columns.is_empty());
    let Some(columns) = columns else {
        return Err(refuse(
            "CREATE TABLE generation requires at least one column".to_string(),
        ));
    };

    if let Some(blocker) = metadata.blockers.first() {
        return Err(refuse(format!(
            "table has creation semantics that cannot be generated: {} ({})",
            blocker.code, blocker.message
        )));
    }

    if let MetadataCompleteness::Partial { .. } = metadata.completeness {
        return Err(refuse(
            "creation metadata is incomplete; a declared table needs complete metadata".to_string(),
        ));
    }

    let require_column = |name: &str, role: &str| {
        if columns.iter().any(|column| column.name == name) {
            Ok(())
        } else {
            Err(refuse(format!(
                "{role} names column '{name}' which is not part of the table"
            )))
        }
    };

    if let Some(identity) = &metadata.identity {
        require_column(&identity.column, "identity")?;
        if identity.seed != "1" || identity.increment != "1" {
            return Err(refuse(format!(
                "identity of column '{}' must start at 1 and increment by 1 (AUTO_INCREMENT); \
                 got seed {} and increment {}",
                identity.column, identity.seed, identity.increment
            )));
        }
    }

    let dialect = MysqlDialect;
    let mut lines = Vec::with_capacity(columns.len() + 1);

    for column in columns {
        validate_column_type(
            &column.type_name,
            &format!("type of column '{}'", column.name),
        )
        .map_err(|rejection| refuse(rejection.reason))?;

        let mut line = format!(
            "    {} {}",
            dialect.quote_identifier(&column.name),
            column.type_name
        );
        line.push_str(if column.nullable {
            " NULL"
        } else {
            " NOT NULL"
        });

        if let Some(default) = column.default_value.as_deref() {
            validate_ddl_fragment(default, &format!("default of column '{}'", column.name))
                .map_err(|rejection| refuse(rejection.reason))?;
            line.push_str(" DEFAULT ");
            line.push_str(default);
        }

        if metadata
            .identity
            .as_ref()
            .is_some_and(|identity| identity.column == column.name)
        {
            line.push_str(" AUTO_INCREMENT");
        }

        lines.push(line);
    }

    if let Some(primary_key) = metadata
        .primary_key
        .as_ref()
        .filter(|key| !key.columns.is_empty())
    {
        for name in &primary_key.columns {
            require_column(name, "primary key")?;
        }
        let key_columns = primary_key
            .columns
            .iter()
            .map(|name| dialect.quote_identifier(name))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!("    PRIMARY KEY ({key_columns})"));
    }

    Ok(format!(
        "CREATE TABLE {} (\n{}\n);\n",
        dialect.qualified_table(table.schema.as_deref(), &table.name),
        lines.join(",\n")
    ))
}
