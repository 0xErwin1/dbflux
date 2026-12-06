use super::*;
use crate::designer::DesignError;
use dbflux_core::TableChange;

fn add_table(designer: &mut SchemaDesigner, name: &str) {
    apply(
        designer,
        DesignOperation::AddTable {
            schema: Some("public".into()),
            name: name.into(),
        },
    );
    apply(
        designer,
        DesignOperation::AddColumn {
            table: table_ref(name),
            column: new_column("id", "integer"),
        },
    );
    apply(
        designer,
        DesignOperation::SetPrimaryKey {
            table: table_ref(name),
            columns: vec!["id".into()],
        },
    );
}

fn rename(designer: &mut SchemaDesigner, from: &str, to: &str) -> Result<(), DesignError> {
    designer.apply(DesignOperation::RenameNewTable {
        table: table_ref(from),
        to: to.into(),
    })
}

#[test]
fn a_new_table_can_be_renamed_and_is_created_under_the_new_name() {
    let mut designer = designer();
    add_table(&mut designer, "new_table");

    rename(&mut designer, "new_table", "teams").unwrap();

    assert!(designer.is_new_table(&table_ref("teams")));
    assert!(!designer.is_new_table(&table_ref("new_table")));
    let names: Vec<String> = designer
        .changes()
        .unwrap()
        .into_iter()
        .map(|change| match change {
            TableChange::TableAdded(info) => info.name,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(names, ["teams"]);
    assert_eq!(designer.pending_count(), 1);
}

#[test]
fn renaming_a_new_table_updates_the_keys_that_reference_it() {
    let mut designer = designer();
    add_table(&mut designer, "new_table");
    add_table(&mut designer, "members");
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: table_ref("members"),
            column: new_column("team_id", "integer"),
        },
    );
    apply(
        &mut designer,
        DesignOperation::AddForeignKey {
            table: table_ref("members"),
            foreign_key: foreign_key("fk_team", &["team_id"], "new_table", &["id"]),
        },
    );

    rename(&mut designer, "new_table", "teams").unwrap();

    let members = desired(&designer, "members");
    let keys = members.foreign_keys.unwrap();
    assert_eq!(keys[0].referenced_table, "teams");
    assert!(designer.issues().is_empty(), "{:?}", designer.issues());
    assert!(designer.changes().is_ok());
}

#[test]
fn renaming_a_new_table_to_a_taken_name_is_refused_and_changes_nothing() {
    let mut designer = designer();
    add_table(&mut designer, "new_table");

    let error = rename(&mut designer, "new_table", "USERS").unwrap_err();

    assert_eq!(
        error,
        DesignError::DuplicateTable {
            table: table_ref("USERS")
        }
    );
    assert!(designer.is_new_table(&table_ref("new_table")));
}

#[test]
fn an_empty_name_is_refused() {
    let mut designer = designer();
    add_table(&mut designer, "new_table");

    assert_eq!(
        rename(&mut designer, "new_table", "  ").unwrap_err(),
        DesignError::EmptyName { kind: "table" }
    );
}

#[test]
fn an_existing_table_cannot_be_renamed() {
    let mut designer = designer();

    let error = rename(&mut designer, "users", "people").unwrap_err();

    assert_eq!(
        error,
        DesignError::ExistingTableRename {
            table: table_ref("users")
        }
    );
    assert_eq!(
        error.to_string(),
        "renaming existing tables is not supported"
    );
    assert_eq!(designer.pending_count(), 0);
}

#[test]
fn renaming_a_new_table_can_be_undone() {
    let mut designer = designer();
    add_table(&mut designer, "new_table");
    rename(&mut designer, "new_table", "teams").unwrap();

    assert!(designer.undo());

    assert!(designer.is_new_table(&table_ref("new_table")));
}

#[test]
fn a_new_table_can_change_only_the_case_of_its_name() {
    let mut designer = designer();
    add_table(&mut designer, "teams");

    rename(&mut designer, "teams", "Teams").unwrap();

    assert!(designer.is_new_table(&table_ref("Teams")));
}
