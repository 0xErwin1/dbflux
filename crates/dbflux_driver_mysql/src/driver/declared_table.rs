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

/// Removes the foreign keys from the output of `SHOW CREATE TABLE`. Any other
/// text, such as a statement without a definition list, is returned unchanged.
pub(super) fn without_foreign_keys(create_table: &str) -> String {
    let Some((head, definitions, tail)) = split_definitions(create_table) else {
        return create_table.to_string();
    };

    let kept: Vec<&str> = definitions
        .into_iter()
        .filter(|definition| !is_foreign_key_definition(definition))
        .collect();

    format!("{head}{}{tail}", kept.join(","))
}

/// Splits a `CREATE TABLE` statement into the text up to the opening
/// parenthesis, each definition, and the text after the last definition.
///
/// Names and literals are skipped as a whole, because they can hold commas,
/// parentheses and newlines. Only a literal escapes with a backslash. A doubled
/// quote closes and reopens the same text, which changes nothing here.
fn split_definitions(create_table: &str) -> Option<(&str, Vec<&str>, &str)> {
    let mut definitions = Vec::new();
    let mut depth = 0usize;
    let mut body_start = 0;
    let mut definition_start = 0;
    let mut open_quote = None;
    let mut characters = create_table.char_indices();

    while let Some((index, character)) = characters.next() {
        if let Some(quote) = open_quote {
            if character == quote {
                open_quote = None;
            } else if character == '\\' && quote == '\'' {
                characters.next();
            }
            continue;
        }

        match character {
            '`' | '"' | '\'' => open_quote = Some(character),
            '(' => {
                depth += 1;
                if depth == 1 {
                    body_start = index + 1;
                    definition_start = body_start;
                }
            }
            ',' if depth == 1 => {
                definitions.push(create_table.get(definition_start..index)?);
                definition_start = index + 1;
            }
            ')' if depth == 1 => {
                let last = create_table.get(definition_start..index)?.trim_end();
                definitions.push(last);

                return Some((
                    create_table.get(..body_start)?,
                    definitions,
                    create_table.get(definition_start + last.len()..)?,
                ));
            }
            ')' => depth = depth.checked_sub(1)?,
            _ => {}
        }
    }

    None
}

/// Skips the constraint's name, so text inside it is never taken for the
/// keyword. The name is quoted with `"` under `ANSI_QUOTES`, and can have no
/// quotes when `sql_quote_show_create` is off.
fn is_foreign_key_definition(definition: &str) -> bool {
    let Some(named) = definition.trim_start().strip_prefix("CONSTRAINT ") else {
        return false;
    };
    let Some(quote) = named.chars().next().filter(|c| matches!(c, '`' | '"')) else {
        return named
            .split_once(' ')
            .is_some_and(|(_, after)| after.starts_with("FOREIGN KEY "));
    };

    let mut rest = named.get(1..).unwrap_or_default();
    while let Some((_, after)) = rest.split_once(quote) {
        match after.strip_prefix(quote) {
            Some(escaped) => rest = escaped,
            None => return after.starts_with(" FOREIGN KEY "),
        }
    }
    false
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
