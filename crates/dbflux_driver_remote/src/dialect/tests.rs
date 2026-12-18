use dbflux_core::SqlDialect;

use super::MetadataSqlDialect;
use crate::test_support::metadata;

#[test]
fn identifiers_are_quoted_the_way_the_remote_driver_declares() {
    let dialect = MetadataSqlDialect::from_metadata(&metadata());

    assert_eq!(dialect.quote_identifier("or`ders"), "`or``ders`");
    assert_eq!(
        dialect.qualified_table(Some("public"), "orders"),
        "`public`.`orders`"
    );
}

#[test]
fn a_driver_without_schemas_gets_no_schema_prefix() {
    let mut declared = metadata();
    declared.syntax.as_mut().unwrap().supports_schemas = false;

    let dialect = MetadataSqlDialect::from_metadata(&declared);

    assert_eq!(
        dialect.qualified_table(Some("public"), "orders"),
        "`orders`"
    );
}

#[test]
fn a_driver_that_declares_no_syntax_is_quoted_with_ansi_double_quotes() {
    let mut declared = metadata();
    declared.syntax = None;

    let dialect = MetadataSqlDialect::from_metadata(&declared);

    assert_eq!(dialect.quote_identifier("orders"), "\"orders\"");
}
