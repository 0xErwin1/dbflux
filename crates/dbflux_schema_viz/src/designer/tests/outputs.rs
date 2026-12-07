use super::*;
use crate::designer::PendingMarker;
use dbflux_core::{
    IdentitySpec, MetadataCompleteness, PrimaryKeySpec, SchemaRenames, TableChange,
    TableCreationMetadata, diff_schema_with_renames,
};

fn add_table(designer: &mut SchemaDesigner, name: &str, columns: &[(&str, &str)]) {
    apply(
        designer,
        DesignOperation::AddTable {
            schema: Some("public".into()),
            name: name.into(),
        },
    );
    for (column, type_name) in columns {
        apply(
            designer,
            DesignOperation::AddColumn {
                table: table_ref(name),
                column: new_column(column, type_name),
            },
        );
    }
}

#[test]
fn new_tables_with_a_foreign_key_between_them_produce_two_table_added() {
    let mut designer = designer();
    add_table(&mut designer, "teams", &[("id", "integer")]);
    add_table(
        &mut designer,
        "members",
        &[("id", "integer"), ("team_id", "integer")],
    );
    apply(
        &mut designer,
        DesignOperation::SetPrimaryKey {
            table: table_ref("teams"),
            columns: vec!["id".into()],
        },
    );
    apply(
        &mut designer,
        DesignOperation::AddForeignKey {
            table: table_ref("members"),
            foreign_key: foreign_key("fk_team", &["team_id"], "teams", &["id"]),
        },
    );

    let changes = designer.changes().unwrap();
    assert_eq!(changes.len(), 2);
    let added: Vec<_> = changes
        .iter()
        .map(|change| match change {
            TableChange::TableAdded(info) => {
                (info.name.clone(), info.foreign_keys.as_ref().unwrap().len())
            }
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(
        added,
        [("teams".to_string(), 0), ("members".to_string(), 1)]
    );
    assert_eq!(designer.pending_count(), 2);
}

#[test]
fn creation_metadata_is_complete_with_declared_primary_key_order() {
    let mut designer = designer();
    add_table(
        &mut designer,
        "links",
        &[("b", "integer"), ("a", "integer"), ("note", "text")],
    );
    apply(
        &mut designer,
        DesignOperation::SetPrimaryKey {
            table: table_ref("links"),
            columns: vec!["a".into(), "b".into()],
        },
    );

    assert_eq!(
        designer.creation_metadata(),
        vec![TableCreationMetadata {
            schema: Some("public".into()),
            table: "links".into(),
            completeness: MetadataCompleteness::Complete,
            identity: None,
            primary_key: Some(PrimaryKeySpec {
                columns: vec!["a".into(), "b".into()]
            }),
            blockers: Vec::new(),
        }]
    );

    let info = desired(&designer, "links");
    let key_order: Vec<_> = info
        .columns
        .unwrap()
        .into_iter()
        .filter(|column| column.is_primary_key)
        .map(|column| column.name)
        .collect();
    assert_eq!(key_order, ["a", "b"]);
}

#[test]
fn creation_metadata_carries_declared_identity_and_skips_existing_tables() {
    let mut designer = designer();
    add_table(&mut designer, "things", &[("id", "integer")]);
    let identity = IdentitySpec {
        column: "id".into(),
        seed: "100".into(),
        increment: "5".into(),
    };
    apply(
        &mut designer,
        DesignOperation::SetIdentity {
            table: table_ref("things"),
            identity: Some(identity.clone()),
        },
    );

    let metadata = designer.creation_metadata();
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].identity, Some(identity));
    assert_eq!(metadata[0].primary_key, None);

    assert!(matches!(
        designer.apply(DesignOperation::SetIdentity {
            table: table_ref("things"),
            identity: Some(IdentitySpec {
                column: "ghost".into(),
                seed: "1".into(),
                increment: "1".into()
            })
        }),
        Err(crate::designer::DesignError::ColumnNotFound { .. })
    ));
}

#[test]
fn changes_equal_the_shared_diff_output() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::RenameColumn {
            table: table_ref("users"),
            from: "email".into(),
            to: "mail".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: table_ref("users"),
            column: new_column("age", "integer"),
        },
    );
    add_table(&mut designer, "extra", &[("id", "integer")]);

    let expected =
        diff_schema_with_renames(&before(), &designer.desired_tables(), &designer.renames())
            .unwrap();

    assert_eq!(
        format!("{:?}", designer.changes().unwrap()),
        format!("{expected:?}")
    );
    assert_eq!(designer.pending_count(), 3);
}

#[test]
fn no_edits_means_nothing_pending_and_an_empty_rename_map() {
    let designer = designer();

    assert_eq!(designer.pending_count(), 0);
    assert!(!designer.is_dirty());
    assert_eq!(designer.renames(), SchemaRenames::new());
    assert!(designer.changes().unwrap().is_empty());
    assert!(designer.creation_metadata().is_empty());
    assert_eq!(designer.desired_tables().len(), before().len());
}

#[test]
fn dropped_table_and_column_are_reported() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::DropColumn {
            table: table_ref("users"),
            column: "email".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::DropForeignKey {
            table: table_ref("orders"),
            name: "fk_user".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::DropCheck {
            table: table_ref("orders"),
            name: "chk_total".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::DropTable {
            table: table_ref("orders"),
        },
    );

    let changes = designer.changes().unwrap();
    assert!(changes.iter().any(
        |change| matches!(change, TableChange::TableRemoved(table) if table.name == "orders")
    ));
    assert!(changes.iter().any(
        |change| matches!(change, TableChange::TableModified { table, .. } if table.name == "users")
    ));
}

#[test]
fn markers_cover_new_renamed_changed_and_dropped() {
    let mut designer = designer();
    let users = table_ref("users");
    apply(
        &mut designer,
        DesignOperation::RenameColumn {
            table: users.clone(),
            from: "email".into(),
            to: "mail".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: users.clone(),
            column: "mail".into(),
            type_name: "varchar(9)".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::DropColumn {
            table: users.clone(),
            column: "total".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: users.clone(),
            column: new_column("age", "integer"),
        },
    );
    add_table(&mut designer, "fresh", &[("id", "integer")]);

    let markers = designer.markers();
    assert_eq!(markers.table(&users), Some(PendingMarker::Changed));
    assert_eq!(markers.table(&table_ref("fresh")), Some(PendingMarker::New));
    assert_eq!(markers.table(&table_ref("orders")), None);
    assert_eq!(
        markers.column(&users, "mail"),
        [PendingMarker::Renamed, PendingMarker::Changed]
    );
    assert_eq!(markers.column(&users, "age"), [PendingMarker::New]);
    assert_eq!(markers.column(&users, "total"), [PendingMarker::Dropped]);
    assert_eq!(markers.dropped_columns(&users), ["total"]);
    assert_eq!(markers.column(&users, "id"), []);
    assert_eq!(
        markers.column(&table_ref("fresh"), "id"),
        [PendingMarker::New]
    );
    assert!(designer.is_new_table(&table_ref("fresh")));
    assert!(!designer.is_new_table(&users));
}

#[test]
fn dropped_table_is_marked_dropped() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::DropForeignKey {
            table: table_ref("orders"),
            name: "fk_user".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::DropTable {
            table: table_ref("orders"),
        },
    );

    assert_eq!(
        designer.markers().table(&table_ref("orders")),
        Some(PendingMarker::Dropped)
    );
}
