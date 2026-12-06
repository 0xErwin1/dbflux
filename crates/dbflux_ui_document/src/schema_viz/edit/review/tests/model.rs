use dbflux_core::{
    AddColumnRequest, AddForeignKeyRequest, AlterColumnRequest, CodeGenCapabilities, CodeGenerator,
    ColumnInfo, DdlRejection, DropColumnRequest, DropForeignKeyRequest, ExecutionClassification,
    ForeignKeyInfo, TableChange, TableInfo, TableRef, diff_schema,
};

use crate::schema_diff::apply::TableLevelAction;
use crate::schema_diff::changeset::{ChangesetDriver, analyze_changeset_with};
use crate::schema_diff::diff_source::RiskBadge;
use crate::schema_viz::edit::review::ReviewGrouping;
use crate::schema_viz::edit::review::model::{
    Blocked, ReviewModel, ReviewOptions, RowKind, WholeTable, single_line, terminated,
};
use crate::schema_viz::edit::review::panel::display_order;

struct Recording;

impl CodeGenerator for Recording {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::ADD_COLUMN
            | CodeGenCapabilities::ALTER_COLUMN
            | CodeGenCapabilities::DROP_COLUMN
            | CodeGenCapabilities::FOREIGN_KEYS
    }

    fn generate_add_column(&self, request: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER TABLE {} ADD COLUMN {}",
            request.table_name, request.column_name
        )])
    }

    fn generate_drop_column(
        &self,
        request: &DropColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER TABLE {} DROP COLUMN {}",
            request.table_name, request.column_name
        )])
    }

    fn generate_alter_column(
        &self,
        request: &AlterColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER TABLE {} ALTER COLUMN {}",
            request.table_name, request.column_name
        )])
    }

    fn generate_add_foreign_key(&self, request: &AddForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ALTER TABLE {} ADD CONSTRAINT {}",
            request.table_name, request.constraint_name
        ))
    }

    fn generate_drop_foreign_key(&self, request: &DropForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ALTER TABLE {} DROP CONSTRAINT {}",
            request.table_name, request.constraint_name
        ))
    }
}

/// Refuses to add a column, as a driver without that generator does.
struct NoAddColumn;

impl CodeGenerator for NoAddColumn {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::DROP_COLUMN | CodeGenCapabilities::FOREIGN_KEYS
    }

    fn generate_drop_column(
        &self,
        request: &DropColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER TABLE {} DROP COLUMN {}",
            request.table_name, request.column_name
        )])
    }

    fn generate_add_column(&self, _: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
        Err(DdlRejection {
            reason: "this driver cannot add a column".to_string(),
            followup: None,
        })
    }
}

struct Inline;

impl CodeGenerator for Inline {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE
    }
}

fn table_action(action: &TableLevelAction) -> Result<Vec<String>, DdlRejection> {
    Ok(vec![match action {
        TableLevelAction::Create(table, _) => format!("CREATE TABLE {}", table.name),
        TableLevelAction::Drop(table) => format!("DROP TABLE {}", table.name),
    }])
}

fn driver<'a>(generator: &'a dyn CodeGenerator, planner: bool) -> ChangesetDriver<'a> {
    ChangesetDriver {
        code_generator: generator,
        table_action: &table_action,
        has_table_alter_planner: planner,
    }
}

fn foreign_key(name: &str, column: &str, target: &str) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: name.to_string(),
        columns: vec![column.to_string()],
        referenced_table: target.to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: vec!["id".to_string()],
        on_delete: None,
        on_update: None,
    }
}

fn table(name: &str, columns: &[&str], keys: Vec<ForeignKeyInfo>) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: Some("public".to_string()),
        columns: Some(
            columns
                .iter()
                .enumerate()
                .map(|(position, name)| ColumnInfo {
                    name: name.to_string(),
                    type_name: "integer".to_string(),
                    nullable: true,
                    is_primary_key: position == 0,
                    default_value: None,
                    enum_values: None,
                })
                .collect(),
        ),
        indexes: None,
        foreign_keys: Some(keys),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn model(
    generator: &dyn CodeGenerator,
    planner: bool,
    before: &[TableInfo],
    changes: &[TableChange],
) -> (
    ReviewModel,
    crate::schema_diff::changeset::ChangesetAnalysis,
) {
    let analysis = analyze_changeset_with(&driver(generator, planner), before, changes, &[]);
    let options = ReviewOptions {
        show_schema: true,
        ..ReviewOptions::default()
    };
    (
        ReviewModel::build(changes, &analysis, &[], None, &options),
        analysis,
    )
}

fn rebuild(
    table: TableRef,
    statements: Vec<String>,
) -> crate::schema_diff::apply_session::ManagedPreview {
    crate::schema_diff::apply_session::ManagedPreview {
        table,
        statements,
        driver_managed: true,
        route: dbflux_core::TableAlterRoute::Rebuild,
    }
}

fn invoices_scenario() -> (Vec<TableInfo>, Vec<TableChange>) {
    let customers = table("customers", &["id"], Vec::new());
    let invoices = table(
        "invoices",
        &["id", "customer_id"],
        vec![foreign_key(
            "invoices_customer_fk",
            "customer_id",
            "customers",
        )],
    );
    let lines = table(
        "invoice_lines",
        &["id", "invoice_id"],
        vec![foreign_key("lines_invoice_fk", "invoice_id", "invoices")],
    );
    let before = vec![customers.clone()];
    let changes = diff_schema(&before, &[customers, invoices, lines]);
    (before, changes)
}

fn descriptions(model: &ReviewModel, order: &[usize]) -> Vec<(Option<usize>, String)> {
    order
        .iter()
        .map(|index| {
            let row = &model.rows()[*index];
            (row.order, row.description.clone())
        })
        .collect()
}

#[test]
fn rows_are_numbered_in_plan_order_and_the_order_is_the_planners() {
    let (before, changes) = invoices_scenario();
    let (model, analysis) = model(&Recording, false, &before, &changes);

    assert_eq!(
        descriptions(&model, &display_order(&model, ReviewGrouping::ApplyOrder)),
        [
            (Some(1), "Create table public.invoices".to_string()),
            (Some(2), "Create table public.invoice_lines".to_string()),
            (Some(3), "Add foreign key invoices_customer_fk".to_string()),
            (Some(4), "Add foreign key lines_invoice_fk".to_string()),
        ]
    );
    assert!(model.blocked().is_none());

    let planned = analysis.plan.review_rows();
    let table_rows: Vec<usize> = planned.iter().map(|row| row.table_change).collect();
    assert_eq!(
        table_rows.len(),
        2,
        "the plan's own review rows fold a new table's keys into its row: {planned:?}"
    );
}

#[test]
fn grouping_by_table_keeps_each_tables_rows_together_with_their_global_numbers() {
    let (before, changes) = invoices_scenario();
    let (model, _) = model(&Recording, false, &before, &changes);

    let groups = model.groups();
    let names: Vec<&str> = groups.iter().map(|g| g.table.name.as_str()).collect();
    assert_eq!(names, ["invoices", "invoice_lines"]);
    assert!(
        groups
            .iter()
            .all(|g| g.whole_table == Some(WholeTable::Create))
    );

    assert_eq!(
        descriptions(&model, &display_order(&model, ReviewGrouping::Table))
            .into_iter()
            .map(|(order, _)| order)
            .collect::<Vec<_>>(),
        [Some(1), Some(3), Some(2), Some(4)],
        "the numbers stay the apply order, the rows are grouped"
    );
    assert_eq!(model.table_count(), 2);
}

#[test]
fn a_modified_foreign_key_is_one_row_with_its_drop_and_its_add() {
    let customers = table("customers", &["id"], Vec::new());
    let before = vec![
        customers.clone(),
        table(
            "orders",
            &["id", "customer_id"],
            vec![foreign_key(
                "orders_customer_fk",
                "customer_id",
                "customers",
            )],
        ),
    ];
    let mut cascading = foreign_key("orders_customer_fk", "customer_id", "customers");
    cascading.on_delete = Some("CASCADE".to_string());
    let after = [
        customers,
        table("orders", &["id", "customer_id"], vec![cascading]),
    ];
    let changes = diff_schema(&before, &after);

    let (model, _) = model(&Recording, false, &before, &changes);

    assert_eq!(model.rows().len(), 1);
    let row = &model.rows()[0];
    assert_eq!(row.description, "Change foreign key orders_customer_fk");
    assert_eq!(
        row.statements,
        [
            "ALTER TABLE orders DROP CONSTRAINT orders_customer_fk",
            "ALTER TABLE orders ADD CONSTRAINT orders_customer_fk",
        ]
    );
    assert_eq!(row.order, Some(1));
    assert_eq!(
        row.badge(),
        RiskBadge::Destructive,
        "a replaced key is Destructive in the diff"
    );
}

#[test]
fn foreign_keys_the_planner_adds_around_other_work_are_shown_as_such() {
    let mut customers_after = table("customers", &["id"], Vec::new());
    customers_after.columns.as_mut().unwrap()[0].type_name = "bigint".to_string();
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
        )],
    );
    let before = vec![table("customers", &["id"], Vec::new()), orders.clone()];
    let changes = diff_schema(&before, &[customers_after, orders]);

    let (model, _) = model(&Recording, false, &before, &changes);

    let kinds: Vec<RowKind> = model.rows().iter().map(|row| row.kind).collect();
    assert_eq!(kinds, [RowKind::Dependent, RowKind::Staged]);
    let dependent = &model.rows()[0];
    assert_eq!(
        dependent.description,
        "Re-create foreign key orders_customer_fk"
    );
    assert_eq!(
        dependent.statements,
        [
            "ALTER TABLE orders DROP CONSTRAINT orders_customer_fk",
            "ALTER TABLE orders ADD CONSTRAINT orders_customer_fk",
        ],
        "its drop runs first and its add last, and both are listed on its row"
    );
    assert_eq!(dependent.table.name, "orders");
    assert_eq!(
        model.rows()[1].description,
        "Change id type integer → bigint"
    );
    assert_eq!(
        model.staged_count(),
        1,
        "a dependent key is not one of the user's changes"
    );
    assert_eq!(
        descriptions(&model, &display_order(&model, ReviewGrouping::ApplyOrder))
            .iter()
            .map(|(order, _)| *order)
            .collect::<Vec<_>>(),
        [Some(1), Some(2)],
        "a dependent row takes its place in the numbering, by its first step"
    );
}

#[test]
fn a_refused_change_has_its_reason_and_no_number_and_blocks_apply() {
    let before = vec![table("orders", &["id", "legacy"], Vec::new())];
    let after = [table("orders", &["id", "note"], Vec::new())];
    let changes = diff_schema(&before, &after);

    let (model, analysis) = model(&NoAddColumn, false, &before, &changes);

    assert!(analysis.is_refused());
    let refused: Vec<_> = model
        .rows()
        .iter()
        .filter(|row| row.refusal.is_some())
        .collect();
    assert_eq!(refused.len(), 1, "{:?}", model.rows());
    assert_eq!(refused[0].order, None);
    assert!(
        refused[0]
            .refusal
            .as_deref()
            .is_some_and(|reason| reason.contains("this driver cannot add a column")),
        "{:?}",
        refused[0].refusal
    );
    assert_eq!(
        model
            .rows()
            .iter()
            .filter_map(|row| row.order)
            .collect::<Vec<_>>(),
        [1],
        "the change that applies keeps its number"
    );
    assert_eq!(model.unsupported_count(), 1);
    match model.blocked() {
        Some(Blocked::Unsupported {
            count,
            first_reason,
        }) => {
            assert_eq!(count, 1);
            assert!(first_reason.contains("this driver cannot add a column"));
        }
        other => panic!("Apply must be blocked by the unsupported change: {other:?}"),
    }
}

#[test]
fn a_changeset_that_cannot_be_ordered_keeps_every_change_and_blocks_with_the_reason() {
    let a = table(
        "a",
        &["id", "b_id"],
        vec![foreign_key("a_b_fk", "b_id", "b")],
    );
    let b = table(
        "b",
        &["id", "a_id"],
        vec![foreign_key("b_a_fk", "a_id", "a")],
    );
    let changes = diff_schema(&[], &[a, b]);

    let (model, analysis) = model(&Inline, false, &[], &changes);

    assert!(analysis.plan_refusal.is_some());
    assert_eq!(
        model.rows().len(),
        2,
        "no change disappears from the Review"
    );
    assert!(model.rows().iter().all(|row| row.order.is_none()));
    match model.blocked() {
        Some(Blocked::Changeset(reason)) => assert!(reason.contains("cycle"), "{reason}"),
        other => panic!("expected a changeset refusal: {other:?}"),
    }
}

#[test]
fn a_managed_table_whose_statements_are_not_illustrative_shows_them_as_statements() {
    let before = vec![table("parent", &["id", "name", "note"], Vec::new())];
    let mut after = before[0].clone();
    for column in after.columns.as_mut().unwrap().iter_mut().skip(1) {
        column.type_name = "bigint".to_string();
    }
    let changes = diff_schema(&before, &[after]);
    let analysis = analyze_changeset_with(&driver(&Recording, true), &before, &changes, &[]);
    let mut plan = rebuild(
        TableRef::with_schema("public", "parent"),
        vec!["ALTER TABLE parent".to_string()],
    );
    plan.driver_managed = false;

    let model = ReviewModel::build(
        &changes,
        &analysis,
        &[plan],
        None,
        &ReviewOptions {
            show_schema: true,
            managed_notes: Vec::new(),
            plan_notes: Vec::new(),
        },
    );

    assert_eq!(model.rows()[0].statements, ["ALTER TABLE parent;"]);
    assert!(model.rows()[0].driver_plan.is_none());
    assert!(model.driver_plans().is_empty());
}

#[test]
fn a_table_the_driver_rebuilds_shows_its_statements_once() {
    let before = vec![table("parent", &["id", "name", "note"], Vec::new())];
    let mut after = before[0].clone();
    for column in after.columns.as_mut().unwrap().iter_mut().skip(1) {
        column.type_name = "bigint".to_string();
    }
    let changes = diff_schema(&before, &[after]);
    let analysis = analyze_changeset_with(&driver(&Recording, true), &before, &changes, &[]);
    let parent = TableRef::with_schema("public", "parent");

    let model = ReviewModel::build(
        &changes,
        &analysis,
        &[rebuild(parent, vec!["REBUILD parent".to_string()])],
        None,
        &ReviewOptions {
            show_schema: true,
            plan_notes: Vec::new(),
            managed_notes: vec![(
                TableRef::with_schema("public", "parent"),
                vec!["the driver executes the prepared plan".to_string()],
            )],
        },
    );

    assert_eq!(model.rows().len(), 2);
    assert!(
        model.rows()[0].statements.is_empty(),
        "the driver's steps are not statements the apply submits"
    );
    assert_eq!(
        model.rows()[0].driver_plan.as_deref(),
        Some(&["REBUILD parent".to_string()][..]),
        "the plan sits on the first row of the table"
    );
    assert!(model.rows()[1].statements.is_empty() && model.rows()[1].driver_plan.is_none());
    assert_eq!(model.statement_count(), 1, "the plan still counts as run");
    assert_eq!(
        model.rows()[0].notes,
        [
            dbflux_i18n::t!("document.schema_viz.edit.review.driver_plan.rebuilt"),
            "the driver executes the prepared plan".to_string(),
        ],
        "the rebuild line, then the driver's note, under the first row of the table it rebuilds"
    );
    assert!(model.rows()[1].notes.is_empty());
    assert!(model.rows()[1].shares_rebuild && !model.rows()[0].shares_rebuild);
    assert!(model.blocked().is_none());
}

#[test]
fn a_dropped_table_is_marked_on_its_group_and_is_destructive() {
    let before = vec![table("scratch", &["id"], Vec::new())];
    let changes = diff_schema(&before, &[]);

    let (model, _) = model(&Recording, false, &before, &changes);

    assert_eq!(model.groups()[0].whole_table, Some(WholeTable::Drop));
    assert_eq!(model.destructive_count(), 1);
    assert_eq!(model.rows()[0].statements, ["DROP TABLE scratch"]);
}

#[test]
fn the_risk_of_rows_the_diff_has_no_change_for_matches_the_diff_classification() {
    // A new table's key and a dependent key are classified here; pin them to
    // what the shared diff says about the same key changes.
    let customers = table("customers", &["id"], Vec::new());
    let plain = table("orders", &["id", "customer_id"], Vec::new());
    let keyed = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
        )],
    );
    let added = diff_schema(
        &[customers.clone(), plain.clone()],
        &[customers.clone(), keyed.clone()],
    );
    let diff_risk_of_added_key = match &added[0] {
        TableChange::TableModified { changes, .. } => changes[0].risk,
        other => panic!("{other:?}"),
    };
    let mut cascading = keyed.clone();
    cascading.foreign_keys.as_mut().unwrap()[0].on_delete = Some("CASCADE".to_string());
    let modified = diff_schema(&[customers.clone(), keyed.clone()], &[customers, cascading]);
    let diff_risk_of_replaced_key = match &modified[0] {
        TableChange::TableModified { changes, .. } => changes[0].risk,
        other => panic!("{other:?}"),
    };

    let (before, changes) = invoices_scenario();
    let (model_new, _) = model(&Recording, false, &before, &changes);
    let new_key_row = model_new
        .rows()
        .iter()
        .find(|row| row.description.starts_with("Add foreign key"))
        .unwrap();
    assert_eq!(new_key_row.risk, diff_risk_of_added_key);

    let mut customers_after = table("customers", &["id"], Vec::new());
    customers_after.columns.as_mut().unwrap()[0].type_name = "bigint".to_string();
    let keyed_orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
        )],
    );
    let before = vec![
        table("customers", &["id"], Vec::new()),
        keyed_orders.clone(),
    ];
    let changes = diff_schema(&before, &[customers_after, keyed_orders]);
    let (model_dependent, _) = model(&Recording, false, &before, &changes);
    let dependent_row = model_dependent
        .rows()
        .iter()
        .find(|row| row.kind == RowKind::Dependent)
        .unwrap();
    assert_eq!(dependent_row.risk, diff_risk_of_replaced_key);
}

#[test]
fn a_statement_is_terminated_once() {
    assert_eq!(
        terminated("CREATE TABLE t (id int)"),
        "CREATE TABLE t (id int);"
    );
    assert_eq!(
        terminated("CREATE TABLE t (id int);"),
        "CREATE TABLE t (id int);"
    );
    assert_eq!(terminated("DROP TABLE t;  \n"), "DROP TABLE t;");
    assert_eq!(
        single_line("CREATE TABLE \"t\" (\n    \"id\" integer,\n    \"n\" text\n);"),
        "CREATE TABLE \"t\" ( \"id\" integer, \"n\" text );"
    );
}

fn model_with(show_schema: bool, before: &[TableInfo], changes: &[TableChange]) -> ReviewModel {
    let analysis = analyze_changeset_with(&driver(&Inline, false), before, changes, &[]);
    ReviewModel::build(
        changes,
        &analysis,
        &[],
        None,
        &ReviewOptions {
            show_schema,
            ..ReviewOptions::default()
        },
    )
}

#[test]
fn a_diagram_of_one_schema_names_its_tables_without_it() {
    let (before, changes) = invoices_scenario();

    let plain = model_with(false, &before, &changes);
    let descriptions: Vec<&str> = plain
        .rows()
        .iter()
        .map(|row| row.description.as_str())
        .collect();
    assert!(
        descriptions.contains(&"Create table invoices"),
        "{descriptions:?}"
    );
    assert!(
        !descriptions.iter().any(|text| text.contains("public.")),
        "{descriptions:?}"
    );
    let invoices = TableRef::with_schema("public", "invoices");
    assert_eq!(plain.table_label(&invoices), "invoices");

    let qualified = model_with(true, &before, &changes);
    assert!(
        qualified
            .rows()
            .iter()
            .any(|row| row.description == "Create table public.invoices")
    );
    assert_eq!(qualified.table_label(&invoices), "public.invoices");
}

#[test]
fn a_dropped_table_is_named_without_the_schema_too() {
    let orders = table("orders", &["id"], Vec::new());
    let changes = diff_schema(std::slice::from_ref(&orders), &[]);

    let model = model_with(false, &[orders], &changes);

    assert_eq!(model.rows()[0].description, "Drop table orders");
}

#[test]
fn each_row_points_at_the_column_or_constraint_it_changes() {
    use crate::schema_viz::edit::inspector::ConstraintClass;
    use crate::schema_viz::edit::review::model::ReviewTarget;

    let (before, changes) = invoices_scenario();
    let created = model(&Recording, false, &before, &changes).0;
    let target_of = |model: &ReviewModel, description: &str| {
        model
            .rows()
            .iter()
            .find(|row| row.description == description)
            .map(|row| row.target.clone())
            .unwrap_or_else(|| panic!("no row {description:?} in {:?}", model.rows()))
    };
    assert_eq!(
        target_of(&created, "Create table public.invoices"),
        ReviewTarget::Table,
        "a new table points at its header"
    );
    assert_eq!(
        target_of(&created, "Add foreign key invoices_customer_fk"),
        ReviewTarget::Constraint(
            ConstraintClass::ForeignKey,
            Some("invoices_customer_fk".to_string())
        )
    );

    let orders = table(
        "orders",
        &["id", "note"],
        vec![foreign_key("fk_a", "id", "x")],
    );
    let mut altered = orders.clone();
    altered.columns.as_mut().unwrap()[1].type_name = "bigint".to_string();
    altered.columns.as_mut().unwrap().push(ColumnInfo {
        name: "extra".to_string(),
        type_name: "integer".to_string(),
        nullable: true,
        is_primary_key: false,
        default_value: None,
        enum_values: None,
    });
    altered.foreign_keys = Some(Vec::new());
    let changes = diff_schema(std::slice::from_ref(&orders), &[altered]);
    let model = model_with(true, std::slice::from_ref(&orders), &changes);
    assert_eq!(
        target_of(&model, "Add column extra integer"),
        ReviewTarget::Column("extra".to_string())
    );
    assert_eq!(
        target_of(&model, "Change note type integer → bigint"),
        ReviewTarget::Column("note".to_string())
    );
    assert_eq!(
        target_of(&model, "Drop foreign key fk_a"),
        ReviewTarget::Constraint(ConstraintClass::ForeignKey, Some("fk_a".to_string()))
    );
}

#[test]
fn a_note_that_several_tables_share_is_said_once_under_the_first() {
    let alpha = TableRef::with_schema("public", "alpha");
    let beta = TableRef::with_schema("public", "beta");
    let shared = "validated when execution begins".to_string();

    let notes = super::super::share_notes_once(vec![
        (
            alpha.clone(),
            vec!["alpha only".to_string(), shared.clone()],
        ),
        (beta.clone(), vec!["beta only".to_string(), shared.clone()]),
    ]);

    assert_eq!(
        notes,
        [
            (alpha, vec!["alpha only".to_string(), shared]),
            (beta, vec!["beta only".to_string()]),
        ]
    );
}

#[test]
fn each_rebuilt_table_shows_only_its_own_notes() {
    let before = vec![
        table("alpha", &["id", "name"], Vec::new()),
        table("beta", &["id", "name"], Vec::new()),
    ];
    let mut after = before.clone();
    for table in &mut after {
        table.columns.as_mut().unwrap()[1].type_name = "bigint".to_string();
    }
    let changes = diff_schema(&before, &after);
    let analysis = analyze_changeset_with(&driver(&Recording, true), &before, &changes, &[]);
    let alpha = TableRef::with_schema("public", "alpha");
    let beta = TableRef::with_schema("public", "beta");

    let model = ReviewModel::build(
        &changes,
        &analysis,
        &[
            rebuild(alpha.clone(), vec!["REBUILD alpha".to_string()]),
            rebuild(beta.clone(), vec!["REBUILD beta".to_string()]),
        ],
        None,
        &ReviewOptions {
            show_schema: true,
            plan_notes: Vec::new(),
            managed_notes: vec![
                (alpha, vec!["alpha note".to_string()]),
                (beta, vec!["beta note".to_string()]),
            ],
        },
    );

    let notes_of = |name: &str| {
        model
            .rows()
            .iter()
            .filter(|row| row.table.name == name)
            .flat_map(|row| row.notes.clone())
            .collect::<Vec<_>>()
    };
    let rebuilt = dbflux_i18n::t!("document.schema_viz.edit.review.driver_plan.rebuilt");
    assert_eq!(
        notes_of("alpha"),
        [rebuilt.clone(), "alpha note".to_string()]
    );
    assert_eq!(notes_of("beta"), [rebuilt, "beta note".to_string()]);
}

#[test]
fn a_rebuilt_table_reads_as_one_line_and_the_confirmation_keeps_only_what_runs() {
    use crate::schema_viz::edit::review::model::{confirm_preview, driver_plan_summary};

    let before = vec![
        table("parent", &["id", "name"], Vec::new()),
        table("child", &["id", "name"], Vec::new()),
    ];
    let mut after = before.clone();
    after[0].columns.as_mut().unwrap()[1].type_name = "bigint".to_string();
    after[1].columns.as_mut().unwrap().remove(1);
    let changes = diff_schema(&before, &after);
    let analysis = analyze_changeset_with(&driver(&Recording, true), &before, &changes, &[]);
    let parent = TableRef::with_schema("public", "parent");

    let plan: Vec<String> = (0..20)
        .map(|step| format!("INTENT: step {step} of the rebuild"))
        .collect();
    let model = ReviewModel::build(
        &changes,
        &analysis,
        &[rebuild(parent.clone(), plan)],
        None,
        &ReviewOptions {
            show_schema: false,
            managed_notes: Vec::new(),
            plan_notes: Vec::new(),
        },
    );

    assert_eq!(model.driver_plans(), [(parent, 20)]);
    assert_eq!(
        driver_plan_summary("parent", 20),
        "Rebuild table parent \u{b7} 20 steps"
    );
    assert_eq!(
        driver_plan_summary("parent", 1),
        "Rebuild table parent \u{b7} 1 step"
    );

    let preview = confirm_preview("ALTER TABLE child DROP COLUMN name;", &model);
    assert!(
        preview.starts_with("ALTER TABLE child DROP COLUMN name;"),
        "{preview}"
    );
    assert!(
        !preview.contains("INTENT"),
        "no planner line in the confirmation"
    );
    assert_eq!(
        preview
            .lines()
            .filter(|line| line.starts_with("--"))
            .count(),
        1,
        "one note for the rebuild: {preview}"
    );
    assert!(
        preview.contains("parent") && preview.contains("20"),
        "{preview}"
    );
}

fn first_row_notes(route: dbflux_core::TableAlterRoute, plan_note: &str) -> Vec<String> {
    let before = vec![table("parent", &["id", "name"], Vec::new())];
    let mut after = before.clone();
    after[0].columns.as_mut().unwrap()[1].type_name = "bigint".to_string();
    let changes = diff_schema(&before, &after);
    let analysis = analyze_changeset_with(&driver(&Recording, true), &before, &changes, &[]);
    let parent = TableRef::with_schema("public", "parent");
    let mut preview = rebuild(parent.clone(), vec!["STEP".to_string()]);
    preview.route = route;

    let model = ReviewModel::build(
        &changes,
        &analysis,
        &[preview],
        None,
        &ReviewOptions {
            show_schema: false,
            managed_notes: Vec::new(),
            plan_notes: vec![(parent, vec![plan_note.to_string()])],
        },
    );
    model
        .rows()
        .iter()
        .find(|row| row.table.name == "parent")
        .map(|row| row.notes.clone())
        .unwrap_or_default()
}

#[test]
fn the_rebuild_note_follows_the_plan_route_not_the_warning_text() {
    let rebuilt = dbflux_i18n::t!("document.schema_viz.edit.review.driver_plan.rebuilt");

    let rebuild_notes = first_row_notes(
        dbflux_core::TableAlterRoute::Rebuild,
        "the driver words this however it likes",
    );
    assert_eq!(
        rebuild_notes.first().map(String::as_str),
        Some(rebuilt.as_str()),
        "a rebuild route gets the note whatever its warnings say"
    );

    let native_notes = first_row_notes(
        dbflux_core::TableAlterRoute::Native,
        "NOT EXECUTABLE: driver-managed lifecycle intent",
    );
    assert!(
        !native_notes.contains(&rebuilt),
        "a native route never gets it, even with that wording: {native_notes:?}"
    );
}
