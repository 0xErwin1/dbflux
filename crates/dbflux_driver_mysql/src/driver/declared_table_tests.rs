use dbflux_core::{
    ColumnInfo, CreationBlocker, DbError, IdentitySpec, MetadataCompleteness,
    MissingCreationMetadata, PrimaryKeySpec, TableCreationMetadata, TableInfo,
};

use super::declared_table::{CreateTableSource, declared_create_table_ddl, without_foreign_keys};

fn column(name: &str, type_name: &str, nullable: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        type_name: type_name.to_string(),
        nullable,
        is_primary_key: false,
        default_value: None,
        enum_values: None,
    }
}

fn declared_table() -> TableInfo {
    TableInfo {
        name: "orders".to_string(),
        schema: Some("shop".to_string()),
        columns: Some(vec![
            column("id", "bigint", false),
            column("region", "varchar(8)", false),
            column("note", "text", true),
            column("status", "varchar(16)", false),
        ]),
        indexes: None,
        foreign_keys: None,
        constraints: None,
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn metadata() -> TableCreationMetadata {
    TableCreationMetadata {
        schema: Some("shop".to_string()),
        table: "orders".to_string(),
        completeness: MetadataCompleteness::Complete,
        identity: Some(IdentitySpec {
            column: "id".to_string(),
            seed: "1".to_string(),
            increment: "1".to_string(),
        }),
        primary_key: Some(PrimaryKeySpec {
            columns: vec!["region".to_string(), "id".to_string()],
        }),
        blockers: Vec::new(),
    }
}

fn refusal(table: &TableInfo, metadata: &TableCreationMetadata) -> String {
    let error = declared_create_table_ddl(table, metadata).expect_err("must refuse");
    assert!(matches!(error, DbError::NotSupported(_)), "got: {error:?}");
    error.to_string()
}

#[test]
fn a_copied_table_leaves_only_its_foreign_keys_out() {
    let show_create = "CREATE TABLE `orders` (\n\
        \x20 `id` int NOT NULL AUTO_INCREMENT,\n\
        \x20 PRIMARY KEY (`id`),\n\
        \x20 KEY `fk_user` (`user_id`),\n\
        \x20 CONSTRAINT `fk_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`) ON DELETE CASCADE,\n\
        \x20 CONSTRAINT `odd`` name` FOREIGN KEY (`a`) REFERENCES `b` (`c`)\n\
        ) ENGINE=InnoDB;\n";
    assert_eq!(
        without_foreign_keys(show_create),
        "CREATE TABLE `orders` (\n\
         \x20 `id` int NOT NULL AUTO_INCREMENT,\n\
         \x20 PRIMARY KEY (`id`),\n\
         \x20 KEY `fk_user` (`user_id`)\n\
         ) ENGINE=InnoDB;\n"
    );

    let quoted = show_create.replace('`', "\"");
    assert!(!without_foreign_keys(&quoted).contains("FOREIGN KEY"));

    let check = "CREATE TABLE `t` (\n\
        \x20 `a` text,\n\
        \x20 CONSTRAINT `c` CHECK ((`a` <> _utf8mb4'` FOREIGN KEY '))\n\
        ) ENGINE=InnoDB;\n";
    assert_eq!(without_foreign_keys(check), check);

    let unquoted = "CREATE TABLE orders (\n  id int,\n  \
        CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users (id)\n) ENGINE=InnoDB;\n";
    assert_eq!(
        without_foreign_keys(unquoted),
        "CREATE TABLE orders (\n  id int\n) ENGINE=InnoDB;\n"
    );
}

#[test]
fn a_foreign_key_is_removed_whole_when_its_names_hold_newlines() {
    for (name, column, referenced, referenced_column) in [
        ("fk\n)", "a", "b", "c"),
        ("fk", "a\n,", "b", "c"),
        ("fk", "a", "b\n) ,", "c"),
        ("fk", "a", "b", "c\n("),
    ] {
        let show_create = format!(
            "CREATE TABLE `t` (\n  `note` text COMMENT 'it''s (, \\\\',\n  \
             CONSTRAINT `{name}` FOREIGN KEY (`{column}`) REFERENCES `{referenced}` (`{referenced_column}`),\n  \
             CONSTRAINT `c` CHECK ((`note` <> _utf8mb4'x'))\n) ENGINE=InnoDB;\n"
        );
        assert_eq!(
            without_foreign_keys(&show_create),
            "CREATE TABLE `t` (\n  `note` text COMMENT 'it''s (, \\\\',\n  \
             CONSTRAINT `c` CHECK ((`note` <> _utf8mb4'x'))\n) ENGINE=InnoDB;\n"
        );
    }
}

#[test]
fn renders_declared_table_with_identity_default_and_declared_key_order() {
    let mut table = declared_table();
    table.columns.as_mut().expect("columns")[3].default_value = Some("'open'".to_string());

    let ddl = declared_create_table_ddl(&table, &metadata()).expect("render");

    assert_eq!(
        ddl,
        "CREATE TABLE `shop`.`orders` (\n\
         \x20   `id` bigint NOT NULL AUTO_INCREMENT,\n\
         \x20   `region` varchar(8) NOT NULL,\n\
         \x20   `note` text NULL,\n\
         \x20   `status` varchar(16) NOT NULL DEFAULT 'open',\n\
         \x20   PRIMARY KEY (`region`, `id`)\n\
         );\n"
    );
}

#[test]
fn renders_unqualified_table_without_key_or_identity() {
    let mut table = declared_table();
    table.schema = None;
    let mut declared = metadata();
    declared.schema = None;
    declared.identity = None;
    declared.primary_key = None;

    let ddl = declared_create_table_ddl(&table, &declared).expect("render");

    assert!(ddl.starts_with("CREATE TABLE `orders` ("), "got: {ddl}");
    assert!(!ddl.contains("PRIMARY KEY"), "got: {ddl}");
    assert!(!ddl.contains("AUTO_INCREMENT"), "got: {ddl}");
}

#[test]
fn refuses_type_with_statement_terminator_naming_the_column() {
    let mut table = declared_table();
    table.columns.as_mut().expect("columns")[1].type_name = "int; DROP TABLE x".to_string();

    let message = refusal(&table, &metadata());

    assert!(
        message.contains("type of column 'region'"),
        "got: {message}"
    );
}

#[test]
fn refuses_default_with_statement_terminator_naming_the_column() {
    let mut table = declared_table();
    table.columns.as_mut().expect("columns")[3].default_value = Some("1; DROP TABLE x".to_string());

    let message = refusal(&table, &metadata());

    assert!(
        message.contains("default of column 'status'"),
        "got: {message}"
    );
}

#[test]
fn refuses_incomplete_blocked_or_mismatched_metadata() {
    let table = declared_table();

    let mut partial = metadata();
    partial.completeness = MetadataCompleteness::Partial {
        missing: vec![MissingCreationMetadata::PrimaryKeyOrder],
    };
    assert!(refusal(&table, &partial).contains("incomplete"));

    let mut blocked = metadata();
    blocked.blockers = vec![CreationBlocker {
        code: "partitioned".to_string(),
        message: "partitioned".to_string(),
        column: None,
    }];
    assert!(refusal(&table, &blocked).contains("partitioned"));

    let mut other = metadata();
    other.table = "other".to_string();
    assert!(refusal(&table, &other).contains("bound to"));
}

#[test]
fn refuses_identity_and_key_columns_missing_from_the_table() {
    let table = declared_table();

    let mut identity = metadata();
    identity.identity.as_mut().expect("identity").column = "ghost".to_string();
    assert!(refusal(&table, &identity).contains("'ghost'"));

    let mut key = metadata();
    key.primary_key.as_mut().expect("key").columns = vec!["ghost".to_string()];
    assert!(refusal(&table, &key).contains("'ghost'"));
}

#[test]
fn refuses_identity_seed_or_increment_other_than_one() {
    let mut declared = metadata();
    declared.identity.as_mut().expect("identity").increment = "5".to_string();

    assert!(refusal(&declared_table(), &declared).contains("increment"));
}

#[test]
fn metadata_alone_selects_the_declared_path() {
    assert!(matches!(
        CreateTableSource::from_metadata(None),
        CreateTableSource::LiveShowCreateTable
    ));
    assert!(matches!(
        CreateTableSource::from_metadata(Some(&metadata())),
        CreateTableSource::Declared(_)
    ));
}
