use dbflux_core::{
    AddCheckRequest, AddForeignKeyRequest, AddPrimaryKeyRequest, AddUniqueRequest, CheckSnapshot,
    CodeGenCapabilities, CodeGenerator, DdlRejection, DropForeignKeyRequest,
    DropNamedConstraintRequest, DropPrimaryKeyRequest, ForeignKeySnapshot, SchemaChange, TableRef,
    UniqueSnapshot,
};

use super::{ConstraintGroup, constraint_statements};

/// Records what it was asked to generate, in the shape of the SQL it stands in for.
struct Recording;

impl CodeGenerator for Recording {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::FOREIGN_KEYS | CodeGenCapabilities::CONSTRAINTS
    }

    fn generate_add_foreign_key(&self, request: &AddForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ADD FK {} ({}) -> {}.{} ({}) delete={:?} update={:?}",
            request.constraint_name,
            request.columns.join(","),
            request.ref_schema.unwrap_or("-"),
            request.ref_table,
            request.ref_columns.join(","),
            request.on_delete,
            request.on_update
        ))
    }

    fn generate_drop_foreign_key(&self, request: &DropForeignKeyRequest) -> Option<String> {
        Some(format!("DROP FK {}", request.constraint_name))
    }

    fn generate_add_primary_key(
        &self,
        request: &AddPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!("ADD PK ({})", request.columns.join(","))])
    }

    fn generate_drop_primary_key(
        &self,
        request: &DropPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!("DROP PK {:?}", request.constraint_name)])
    }

    fn generate_add_unique(&self, request: &AddUniqueRequest) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ADD UNIQUE {} ({})",
            request.constraint_name,
            request.columns.join(",")
        )])
    }

    fn generate_drop_unique(
        &self,
        request: &DropNamedConstraintRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!("DROP UNIQUE {}", request.constraint_name)])
    }

    fn generate_add_check(&self, request: &AddCheckRequest) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ADD CHECK {} ({})",
            request.constraint_name, request.expression
        )])
    }

    fn generate_drop_check(
        &self,
        request: &DropNamedConstraintRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!("DROP CHECK {}", request.constraint_name)])
    }
}

fn table() -> TableRef {
    TableRef::with_schema("public", "orders")
}

fn fk(name: &str, on_delete: Option<&str>) -> ForeignKeySnapshot {
    ForeignKeySnapshot {
        name: name.to_string(),
        columns: vec!["org_id".to_string()],
        referenced_schema: Some("public".to_string()),
        referenced_table: "orgs".to_string(),
        referenced_columns: vec!["id".to_string()],
        on_delete: on_delete.map(str::to_string),
        on_update: None,
    }
}

fn statements(change: &SchemaChange) -> Vec<String> {
    constraint_statements(&table(), change, &Recording)
        .expect("the recording generator expresses every constraint change")
        .into_statements()
}

#[test]
fn foreign_key_added_and_removed_use_the_existing_foreign_key_generators() {
    assert_eq!(
        statements(&SchemaChange::ForeignKeyAdded(fk(
            "orders_org_fk",
            Some("cascade")
        ))),
        vec![
            "ADD FK orders_org_fk (org_id) -> public.orgs (id) delete=Some(\"cascade\") update=None"
        ]
    );
    assert_eq!(
        statements(&SchemaChange::ForeignKeyRemoved(fk("orders_org_fk", None))),
        vec!["DROP FK orders_org_fk"]
    );
}

#[test]
fn modified_constraints_drop_the_old_one_then_add_the_new_one() {
    let foreign_key = SchemaChange::ForeignKeyModified {
        before: fk("old_fk", Some("CASCADE")),
        after: fk("new_fk", Some("SET NULL")),
    };
    let unique = SchemaChange::UniqueModified {
        before: UniqueSnapshot {
            name: "u".to_string(),
            columns: vec!["a".to_string()],
        },
        after: UniqueSnapshot {
            name: "u".to_string(),
            columns: vec!["a".to_string(), "b".to_string()],
        },
    };
    let check = SchemaChange::CheckModified {
        before: CheckSnapshot {
            name: "c".to_string(),
            expression: Some("qty > 0".to_string()),
        },
        after: CheckSnapshot {
            name: "c".to_string(),
            expression: Some("qty > 1".to_string()),
        },
    };

    let fk_statements = statements(&foreign_key);
    assert_eq!(fk_statements.len(), 2);
    assert_eq!(fk_statements[0], "DROP FK old_fk");
    assert!(fk_statements[1].starts_with("ADD FK new_fk"));
    assert_eq!(
        statements(&unique),
        vec!["DROP UNIQUE u", "ADD UNIQUE u (a,b)"]
    );
    assert_eq!(
        statements(&check),
        vec!["DROP CHECK c", "ADD CHECK c (qty > 1)"]
    );
}

#[test]
fn modified_constraints_keep_their_drop_and_add_statements_apart() {
    let change = SchemaChange::ForeignKeyModified {
        before: fk("a", None),
        after: fk("a", Some("CASCADE")),
    };

    let split = constraint_statements(&table(), &change, &Recording).expect("expressible");

    assert_eq!(split.group, ConstraintGroup::ForeignKey);
    assert_eq!(split.drop, vec!["DROP FK a"]);
    assert_eq!(split.add.len(), 1);
}

#[test]
fn primary_key_change_drops_the_named_key_and_adds_the_new_one() {
    let change = SchemaChange::PrimaryKeyChanged {
        before: vec!["id".to_string()],
        after: vec!["id".to_string(), "org_id".to_string()],
        constraint_name: Some("orders_pk".to_string()),
    };

    assert_eq!(
        statements(&change),
        vec!["DROP PK Some(\"orders_pk\")", "ADD PK (id,org_id)"]
    );
}

#[test]
fn primary_key_added_or_dropped_alone_emits_one_statement() {
    let added = SchemaChange::PrimaryKeyChanged {
        before: Vec::new(),
        after: vec!["id".to_string()],
        constraint_name: None,
    };
    let dropped = SchemaChange::PrimaryKeyChanged {
        before: vec!["id".to_string()],
        after: Vec::new(),
        constraint_name: None,
    };

    assert_eq!(statements(&added), vec!["ADD PK (id)"]);
    assert_eq!(statements(&dropped), vec!["DROP PK None"]);
}

#[test]
fn unique_and_check_added_and_removed_map_to_their_generators() {
    let unique = UniqueSnapshot {
        name: "u".to_string(),
        columns: vec!["a".to_string()],
    };
    let check = CheckSnapshot {
        name: "c".to_string(),
        expression: Some("qty > 0".to_string()),
    };

    assert_eq!(
        statements(&SchemaChange::UniqueAdded(unique.clone())),
        vec!["ADD UNIQUE u (a)"]
    );
    assert_eq!(
        statements(&SchemaChange::UniqueRemoved(unique)),
        vec!["DROP UNIQUE u"]
    );
    assert_eq!(
        statements(&SchemaChange::CheckAdded(check.clone())),
        vec!["ADD CHECK c (qty > 0)"]
    );
    assert_eq!(
        statements(&SchemaChange::CheckRemoved(check)),
        vec!["DROP CHECK c"]
    );
}

#[test]
fn a_check_without_an_expression_cannot_be_added() {
    let change = SchemaChange::CheckAdded(CheckSnapshot {
        name: "c".to_string(),
        expression: None,
    });

    let rejection = constraint_statements(&table(), &change, &Recording).unwrap_err();

    assert!(
        rejection
            .reason
            .contains("check constraint c has no expression")
    );
}

#[test]
fn an_unknown_referential_action_is_rejected_before_the_generator_runs() {
    let change = SchemaChange::ForeignKeyAdded(fk("a", Some("CASCADE; DROP TABLE users")));

    let rejection = constraint_statements(&table(), &change, &Recording).unwrap_err();

    assert!(
        rejection.reason.contains("ON DELETE"),
        "{}",
        rejection.reason
    );
}

/// A generator that returns `None` for foreign keys, like every driver without one.
struct NoForeignKeys;

impl CodeGenerator for NoForeignKeys {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::empty()
    }
}

#[test]
fn a_driver_without_foreign_key_generators_gets_a_named_rejection() {
    let added = SchemaChange::ForeignKeyAdded(fk("orders_org_fk", None));
    let removed = SchemaChange::ForeignKeyRemoved(fk("orders_org_fk", None));
    let modified = SchemaChange::ForeignKeyModified {
        before: fk("orders_org_fk", None),
        after: fk("orders_org_fk", Some("CASCADE")),
    };

    for (change, expected) in [
        (added, "cannot generate ADD FOREIGN KEY for orders_org_fk"),
        (
            removed,
            "cannot generate DROP FOREIGN KEY for orders_org_fk",
        ),
        (
            modified,
            "cannot generate DROP FOREIGN KEY for orders_org_fk",
        ),
    ] {
        let rejection = constraint_statements(&table(), &change, &NoForeignKeys).unwrap_err();
        assert!(rejection.reason.contains(expected), "{}", rejection.reason);
    }
}

#[test]
fn a_driver_without_constraint_generators_refuses_with_the_default_reason() {
    let change = SchemaChange::UniqueAdded(UniqueSnapshot {
        name: "u".to_string(),
        columns: vec!["a".to_string()],
    });

    let rejection = constraint_statements(&table(), &change, &NoForeignKeys).unwrap_err();

    assert_eq!(rejection, DdlRejection::unsupported());
}

/// A driver that refuses every constraint change as a whole, like SQLite.
struct RefusesAll;

impl CodeGenerator for RefusesAll {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::empty()
    }

    fn constraint_changes_rejection(&self) -> Option<DdlRejection> {
        Some(DdlRejection {
            reason: "constraints are frozen".to_string(),
            followup: None,
        })
    }
}

#[test]
fn a_whole_driver_refusal_wins_over_the_generic_foreign_key_message() {
    let change = SchemaChange::ForeignKeyAdded(fk("a", None));

    let rejection = constraint_statements(&table(), &change, &RefusesAll).unwrap_err();

    assert_eq!(rejection.reason, "constraints are frozen");
}

#[test]
fn a_change_that_is_not_a_constraint_change_is_rejected() {
    let change = SchemaChange::ColumnRenamed {
        from: "a".to_string(),
        to: "b".to_string(),
    };

    assert!(constraint_statements(&table(), &change, &Recording).is_err());
}

#[test]
fn foreign_keys_drop_before_keys_and_add_after_them() {
    assert!(ConstraintGroup::ForeignKey.drop_rank() < ConstraintGroup::PrimaryKey.drop_rank());
    assert!(ConstraintGroup::ForeignKey.drop_rank() < ConstraintGroup::UniqueOrCheck.drop_rank());
    assert!(ConstraintGroup::ForeignKey.add_rank() > ConstraintGroup::PrimaryKey.add_rank());
    assert!(ConstraintGroup::ForeignKey.add_rank() > ConstraintGroup::UniqueOrCheck.add_rank());
}
