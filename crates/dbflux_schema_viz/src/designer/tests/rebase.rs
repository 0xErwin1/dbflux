use super::*;
use crate::designer::DesignError;
use dbflux_core::{SchemaChange, TableChange};

fn rename(designer: &mut SchemaDesigner, table: &str, from: &str, to: &str) {
    apply(
        designer,
        DesignOperation::RenameColumn {
            table: table_ref(table),
            from: from.into(),
            to: to.into(),
        },
    );
}

fn add_table(designer: &mut SchemaDesigner, name: &str) {
    apply(
        designer,
        DesignOperation::AddTable {
            schema: Some("public".into()),
            name: name.into(),
        },
    );
}

fn add_column(designer: &mut SchemaDesigner, table: &str, name: &str) {
    apply(
        designer,
        DesignOperation::AddColumn {
            table: table_ref(table),
            column: new_column(name, "text"),
        },
    );
}

fn change_names(designer: &SchemaDesigner) -> Vec<String> {
    let mut names: Vec<String> = designer
        .changes()
        .unwrap()
        .into_iter()
        .flat_map(|change| match change {
            TableChange::TableAdded(info) => vec![format!("add table {}", info.name)],
            TableChange::TableRemoved(table) => vec![format!("drop table {}", table.name)],
            TableChange::TableModified { table, changes } => changes
                .into_iter()
                .map(|risked| match risked.change {
                    SchemaChange::ColumnAdded(column) => {
                        format!("{}: add column {}", table.name, column.name)
                    }
                    SchemaChange::ColumnRemoved(column) => {
                        format!("{}: drop column {}", table.name, column.name)
                    }
                    SchemaChange::ColumnRenamed { from, to } => {
                        format!("{}: rename {from} to {to}", table.name)
                    }
                    other => format!("{}: {other:?}", table.name),
                })
                .collect(),
        })
        .collect();
    names.sort();
    names
}

/// The database after the changeset's table creation ran: `invoices` exists.
fn fresh_with(tables: Vec<TableInfo>) -> Vec<TableInfo> {
    let mut fresh = before();
    fresh.extend(tables);
    fresh
}

#[test]
fn a_table_the_database_now_has_stops_being_pending() {
    let mut designer = designer();
    add_table(&mut designer, "invoices");
    add_column(&mut designer, "users", "nickname");
    assert_eq!(
        change_names(&designer),
        ["add table invoices", "users: add column nickname"]
    );

    designer
        .rebase(fresh_with(vec![table_info("invoices", Vec::new())]))
        .unwrap();

    assert_eq!(change_names(&designer), ["users: add column nickname"]);
    assert!(!designer.is_new_table(&table_ref("invoices")));
}

#[test]
fn a_rename_the_database_now_has_stops_being_pending() {
    let mut designer = designer();
    rename(&mut designer, "users", "email", "mail");
    rename(&mut designer, "orders", "subtotal", "net");
    assert_eq!(designer.pending_count(), 2);

    let mut fresh = before();
    let users = fresh.first_mut().unwrap();
    users.columns.as_mut().unwrap()[1].name = "mail".into();
    designer.rebase(fresh).unwrap();

    assert_eq!(change_names(&designer), ["orders: rename subtotal to net"]);
}

#[test]
fn what_the_database_still_lacks_stays_pending() {
    let mut designer = designer();
    add_column(&mut designer, "users", "nickname");
    apply(
        &mut designer,
        DesignOperation::DropColumn {
            table: table_ref("users"),
            column: "email".into(),
        },
    );

    designer.rebase(before()).unwrap();

    assert_eq!(
        change_names(&designer),
        ["users: add column nickname", "users: drop column email"]
    );
}

#[test]
fn a_column_the_database_now_has_is_not_added_again() {
    let mut designer = designer();
    add_column(&mut designer, "users", "nickname");

    let mut fresh = before();
    fresh
        .first_mut()
        .unwrap()
        .columns
        .as_mut()
        .unwrap()
        .push(column("nickname", "text", false));
    designer.rebase(fresh).unwrap();

    assert!(change_names(&designer).is_empty());
}

#[test]
fn a_dropped_table_that_still_exists_is_still_pending() {
    let mut designer = designer();
    add_table(&mut designer, "scratch");
    apply(
        &mut designer,
        DesignOperation::DropTable {
            table: table_ref("orders"),
        },
    );

    designer
        .rebase(fresh_with(vec![table_info("scratch", Vec::new())]))
        .unwrap();

    assert_eq!(change_names(&designer), ["drop table orders"]);
}

#[test]
fn a_table_created_elsewhere_joins_the_session_unchanged() {
    let mut designer = designer();
    add_column(&mut designer, "users", "nickname");

    designer
        .rebase(fresh_with(vec![table_info("audit", Vec::new())]))
        .unwrap();

    assert_eq!(change_names(&designer), ["users: add column nickname"]);
    assert!(
        designer
            .desired_tables()
            .iter()
            .any(|table| table.name == "audit")
    );
}

#[test]
fn rebase_moves_before_and_discard_to_the_fresh_snapshot() {
    let mut designer = designer();
    add_column(&mut designer, "users", "nickname");
    designer
        .rebase(fresh_with(vec![table_info("audit", Vec::new())]))
        .unwrap();

    assert_eq!(designer.before().len(), 3);
    assert!(!designer.can_undo(), "the history refers to the old anchor");

    designer.discard();
    assert_eq!(designer.pending_count(), 0);
    assert_eq!(designer.desired_tables().len(), 3);
}

#[test]
fn a_snapshot_without_details_is_refused_and_changes_nothing() {
    let mut designer = designer();
    add_column(&mut designer, "users", "nickname");

    let mut fresh = before();
    fresh.first_mut().unwrap().columns = None;
    let error = designer.rebase(fresh).unwrap_err();

    assert!(matches!(error, DesignError::DetailsNotLoaded { .. }));
    assert_eq!(designer.before().len(), 2);
    assert_eq!(change_names(&designer), ["users: add column nickname"]);
    assert!(designer.can_undo());
}

#[test]
fn a_table_that_vanished_is_refused_not_recreated() {
    let mut designer = designer();
    add_column(&mut designer, "users", "nickname");
    let fresh: Vec<_> = before().into_iter().filter(|t| t.name != "users").collect();
    let result = designer.rebase(fresh);
    assert!(
        result.is_err(),
        "a table that left the database must not become new"
    );
    assert_eq!(designer.before().len(), 2, "session untouched");
    assert_eq!(change_names(&designer), ["users: add column nickname"]);
}
