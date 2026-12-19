use dbflux_policy::ExecutionClassification;

use super::*;

fn row(key: RowKey, tool: &str, at: i64) -> MergedRow {
    MergedRow {
        key,
        tool_id: tool.to_string(),
        classification: "Write".to_string(),
        machine_name: None,
        connection: "shop".to_string(),
        environment: None,
        actor: "agent".to_string(),
        created_at_epoch_ms: at,
        fresh: false,
        stale: false,
    }
}

fn local(id: &str, at: i64) -> MergedRow {
    row(RowKey::Local(id.to_string()), "insert_records", at)
}

fn remote(machine: &str, id: &str, at: i64) -> MergedRow {
    row(
        RowKey::Machine {
            machine_id: machine.to_string(),
            pending_id: id.to_string(),
        },
        "update_records",
        at,
    )
}

fn ids(rows: &[MergedRow]) -> Vec<String> {
    rows.iter()
        .map(|row| match &row.key {
            RowKey::Local(id) => id.clone(),
            RowKey::Machine { pending_id, .. } => pending_id.clone(),
        })
        .collect()
}

fn machines<'a>(reachable: bool, rows: Vec<MergedRow>) -> Vec<MachineRows<'a>> {
    vec![MachineRows {
        id: "m1",
        name: "vps-agents",
        reachable,
        rows,
    }]
}

#[test]
fn rows_of_every_source_are_merged_oldest_first() {
    let merged = merge(
        vec![local("l1", 300), local("l2", 500)],
        machines(true, vec![remote("m1", "r1", 100), remote("m1", "r2", 400)]),
        &SourceFilter::All,
    );

    assert_eq!(ids(&merged), ["r1", "l1", "r2", "l2"]);
}

#[test]
fn a_machine_rows_name_and_reach_come_from_its_source() {
    let down = merge(
        Vec::new(),
        machines(false, vec![remote("m1", "r1", 1)]),
        &SourceFilter::All,
    );
    let up = merge(
        Vec::new(),
        machines(true, vec![remote("m1", "r1", 1)]),
        &SourceFilter::All,
    );

    assert_eq!(down[0].machine_name.as_deref(), Some("vps-agents"));
    assert!(down[0].stale);
    assert!(!up[0].stale);
}

#[test]
fn a_local_row_has_no_machine_tag() {
    let merged = merge(vec![local("l1", 1)], Vec::new(), &SourceFilter::All);

    assert_eq!(merged[0].machine_name, None);
    assert!(!merged[0].stale);
}

#[test]
fn the_filter_keeps_one_source() {
    let build = |filter: SourceFilter| {
        merge(
            vec![local("l1", 300)],
            machines(true, vec![remote("m1", "r1", 100)]),
            &filter,
        )
    };

    assert_eq!(
        ids(&build(SourceFilter::Only(Origin::ThisComputer))),
        ["l1"]
    );
    assert_eq!(
        ids(&build(SourceFilter::Only(Origin::Machine {
            id: "m1".to_string()
        }))),
        ["r1"]
    );
    assert!(
        build(SourceFilter::Only(Origin::Machine {
            id: "other".to_string()
        }))
        .is_empty()
    );
}

#[test]
fn rows_with_the_same_time_keep_their_sources_order() {
    let merged = merge(
        vec![local("a", 10), local("b", 10)],
        machines(true, vec![remote("m1", "c", 10)]),
        &SourceFilter::All,
    );

    assert_eq!(ids(&merged), ["a", "b", "c"]);
}

#[test]
fn a_wire_classification_reads_back_and_an_unknown_one_does_not() {
    assert_eq!(
        classification_of("Write"),
        Some(ExecutionClassification::Write)
    );
    assert_eq!(
        classification_of("AdminSafe"),
        Some(ExecutionClassification::AdminSafe)
    );
    assert_eq!(
        classification_of("AdminDestructive"),
        Some(ExecutionClassification::AdminDestructive)
    );
    assert_eq!(classification_of("Teleport"), None);
}

#[test]
fn stepping_moves_along_the_merged_order_and_clamps_at_the_ends() {
    let rows = vec![local("a", 1), remote("m1", "b", 2), local("c", 3)];
    let middle = rows[1].key.clone();

    assert_eq!(step_key(&rows, Some(&middle), 1), Some(rows[2].key.clone()));
    assert_eq!(
        step_key(&rows, Some(&middle), -1),
        Some(rows[0].key.clone())
    );
    assert_eq!(
        step_key(&rows, Some(&rows[2].key), 1),
        Some(rows[2].key.clone())
    );
    assert_eq!(
        step_key(&rows, Some(&middle), isize::MAX),
        Some(rows[2].key.clone())
    );
    assert_eq!(
        step_key(&rows, Some(&middle), isize::MIN),
        Some(rows[0].key.clone())
    );
}

#[test]
fn stepping_with_nothing_selected_starts_at_the_first_row() {
    let rows = vec![local("a", 1), local("b", 2)];

    assert_eq!(step_key(&rows, None, 1), Some(rows[0].key.clone()));
    assert_eq!(step_key(&[], None, 1), None);
}

#[test]
fn a_row_knows_where_it_waits() {
    assert_eq!(
        RowKey::Local("a".to_string()).origin(),
        Origin::ThisComputer
    );
    assert_eq!(
        RowKey::Machine {
            machine_id: "m1".to_string(),
            pending_id: "x".to_string()
        }
        .origin(),
        Origin::Machine {
            id: "m1".to_string()
        }
    );
}
