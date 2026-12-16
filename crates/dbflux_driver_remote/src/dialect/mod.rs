//! The quoting a remote connection uses when the desktop builds a statement.
//!
//! The statements the grid builds for a browse are rendered here, so the
//! quoting comes from what the remote profile's driver declares in its
//! metadata, not from a driver name.

use dbflux_core::{DefaultSqlDialect, DriverMetadata, PlaceholderStyle, SqlDialect, Value};

pub struct MetadataSqlDialect {
    quote: char,
    supports_schemas: bool,
    placeholder: PlaceholderStyle,
}

impl MetadataSqlDialect {
    pub fn from_metadata(metadata: &DriverMetadata) -> Self {
        let syntax = metadata.syntax.as_ref();
        Self {
            quote: syntax.map_or('"', |syntax| syntax.identifier_quote),
            supports_schemas: syntax.is_none_or(|syntax| syntax.supports_schemas),
            placeholder: syntax.map_or(PlaceholderStyle::QuestionMark, |syntax| {
                syntax.placeholder_style
            }),
        }
    }

    fn close_quote(&self) -> char {
        if self.quote == '[' { ']' } else { self.quote }
    }
}

impl SqlDialect for MetadataSqlDialect {
    fn quote_identifier(&self, name: &str) -> String {
        let close = self.close_quote();
        let escaped = name.replace(close, &format!("{close}{close}"));
        format!("{}{escaped}{close}", self.quote)
    }

    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
        match schema.filter(|_| self.supports_schemas) {
            Some(schema) => format!(
                "{}.{}",
                self.quote_identifier(schema),
                self.quote_identifier(table)
            ),
            None => self.quote_identifier(table),
        }
    }

    fn value_to_literal(&self, value: &Value) -> String {
        DefaultSqlDialect.value_to_literal(value)
    }

    fn escape_string(&self, text: &str) -> String {
        DefaultSqlDialect.escape_string(text)
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        self.placeholder
    }

    fn bracket_quoted_identifiers(&self) -> bool {
        self.quote == '['
    }
}

#[cfg(test)]
mod tests;
