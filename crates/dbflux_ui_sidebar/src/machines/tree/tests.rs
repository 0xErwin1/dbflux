use dbflux_core::SchemaNodeId;
use dbflux_machine_link::{EnrollmentState, LinkState, MachineRecord, NewMachine};
use gpui_component::tree::TreeItem;

use super::{
    DETAIL_SLICES, detail_row_id, is_detail_row_id, machine_item_id, parse_detail_row_id,
    with_machines,
};
use crate::machines::model::MachineRow;

fn row(id: &str, name: &str, link: Option<LinkState>, pinned: bool) -> MachineRow {
    let record = MachineRecord::restore(
        id.to_string(),
        NewMachine {
            display_name: name.to_string(),
            host: "203.0.113.42".to_string(),
            port: 22,
            user: "dbflux-operator".to_string(),
            identity_file: None,
            remote_socket_path: "/run/dbflux/operator.sock".to_string(),
        },
        pinned.then(|| "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string()),
        if pinned {
            EnrollmentState::Pinned
        } else {
            EnrollmentState::Unenrolled
        },
    )
    .expect("a valid record");
    MachineRow::new(&record, link)
}

fn connected() -> LinkState {
    LinkState::Connected {
        server_version: "1.0.0".to_string(),
        capabilities: Vec::new(),
    }
}

fn ids(items: &[TreeItem]) -> Vec<String> {
    items.iter().map(|item| item.id.to_string()).collect()
}

fn local() -> Vec<TreeItem> {
    vec![TreeItem::new("local-connection", "shop-pg")]
}

#[test]
fn without_machines_the_tree_is_the_local_connections_alone() {
    let items = with_machines(local(), &[]);

    assert_eq!(ids(&items), ["local-connection"]);
}

#[test]
fn with_machines_the_local_connections_move_under_this_computer() {
    let items = with_machines(local(), &[row("m1", "vps-agents", Some(connected()), true)]);

    assert_eq!(
        ids(&items),
        [SchemaNodeId::LocalGroup.to_string(), machine_item_id("m1")]
    );
    assert_eq!(items[0].children.len(), 1);
    assert_eq!(items[0].children[0].id.as_ref(), "local-connection");
    assert!(items[0].is_expanded());
}

#[test]
fn a_machine_row_is_named_after_the_machine_and_a_connected_one_has_no_block() {
    let items = with_machines(local(), &[row("m1", "vps-agents", Some(connected()), true)]);

    assert_eq!(items[1].label.as_ref(), "vps-agents");
    assert_eq!(items.len(), 2, "a connected machine has nothing to add");
}

#[test]
fn a_machine_with_something_to_say_gets_a_block_of_disabled_rows() {
    let items = with_machines(local(), &[row("m1", "vps-agents", None, false)]);

    let mut expected = vec![SchemaNodeId::LocalGroup.to_string(), machine_item_id("m1")];
    expected.extend((0..DETAIL_SLICES).map(|slice| detail_row_id("m1", slice)));
    assert_eq!(ids(&items), expected);
    assert!(items[2..].iter().all(|item| item.is_disabled()));
}

#[test]
fn machines_keep_their_order_and_each_block_follows_its_machine() {
    let items = with_machines(
        local(),
        &[
            row("m1", "a", None, false),
            row("m2", "b", Some(connected()), true),
        ],
    );

    let machine_rows: Vec<_> = ids(&items)
        .into_iter()
        .filter(|id| id.starts_with("MC|"))
        .collect();
    assert_eq!(machine_rows, [machine_item_id("m1"), machine_item_id("m2")]);
    assert_eq!(items.len(), 1 + 1 + DETAIL_SLICES + 1);
}

#[test]
fn block_row_ids_round_trip_and_reject_other_ids() {
    for slice in 0..DETAIL_SLICES {
        let id = detail_row_id("m1", slice);
        assert_eq!(parse_detail_row_id(&id), Some(("m1".to_string(), slice)));
        assert!(is_detail_row_id(&id));
    }

    assert_eq!(
        parse_detail_row_id(&detail_row_id("m1", DETAIL_SLICES)),
        None
    );
    assert_eq!(parse_detail_row_id("machine-detail|a b|0"), None);
    assert!(!is_detail_row_id(&machine_item_id("m1")));
    assert!(!is_detail_row_id("connect-failure|x|0"));
}
