use dbflux_core::SchemaNodeId;
use dbflux_machine_link::{
    EnrollmentState, LinkState, MachineRecord, NewMachine, UnreachableReason,
};
use gpui_component::tree::TreeItem;

use std::collections::HashMap;

use super::{
    MAX_DETAIL_SLICES, action_slice, detail_row_id, detail_slices, is_detail_row_id,
    machine_item_id, parse_detail_row_id, with_machines, with_machines_and_profiles,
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
        server_id: None,
        egress_mode: None,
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
    let machine = row("m1", "vps-agents", None, false);
    let items = with_machines(local(), std::slice::from_ref(&machine));

    let mut expected = vec![SchemaNodeId::LocalGroup.to_string(), machine_item_id("m1")];
    let slices = detail_slices(&machine);
    expected.extend((0..slices).map(|slice| detail_row_id("m1", slice)));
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
    assert_eq!(
        items.len(),
        1 + 1 + detail_slices(&row("m1", "a", None, false)) + 1
    );
}

#[test]
fn block_row_ids_round_trip_and_reject_other_ids() {
    for slice in 0..MAX_DETAIL_SLICES {
        let id = detail_row_id("m1", slice);
        assert_eq!(parse_detail_row_id(&id), Some(("m1".to_string(), slice)));
        assert!(is_detail_row_id(&id));
    }

    assert_eq!(
        parse_detail_row_id(&detail_row_id("m1", MAX_DETAIL_SLICES)),
        None
    );
    assert_eq!(parse_detail_row_id("machine-detail|a b|0"), None);
    assert!(!is_detail_row_id(&machine_item_id("m1")));
    assert!(!is_detail_row_id("connect-failure|x|0"));
}

fn unreachable_with(detail: &str) -> MachineRow {
    row(
        "m1",
        "vps-agents",
        Some(LinkState::Unreachable {
            reason: UnreachableReason::Ssh {
                exit_code: Some(255),
                detail: detail.to_string(),
            },
            attempt: 3,
            retry_in: std::time::Duration::from_secs(4),
        }),
        true,
    )
}

#[test]
fn a_block_is_as_tall_as_its_message_so_the_whole_message_shows() {
    let short = unreachable_with("connection refused");
    let long = unreachable_with(
        "ssh: connect to host 198.51.100.9 port 22: Connection timed out after a very long wait on a slow link",
    );

    assert!(detail_slices(&long) > detail_slices(&short));
    // 90+ characters over a 30-character line are 4 lines, then the retry
    // line and the buttons: more than the 3 rows a short message needs.
    assert!(detail_slices(&long) >= 5);
    assert!(detail_slices(&long) <= MAX_DETAIL_SLICES);
}

#[test]
fn a_block_without_text_or_buttons_still_takes_one_entry_and_never_exceeds_the_maximum() {
    let connected = row("m1", "vps-agents", Some(connected()), true);
    let huge = unreachable_with(&"x".repeat(10_000));

    assert_eq!(detail_slices(&connected), 1);
    assert_eq!(detail_slices(&huge), MAX_DETAIL_SLICES);
}

#[test]
fn a_block_with_buttons_and_no_text_takes_one_entry() {
    let enrolling = row("m1", "vps-agents", None, false);

    assert_eq!(detail_slices(&enrolling), 1);
    assert_eq!(action_slice(&enrolling), Some(0));
}

#[test]
fn this_computer_wears_the_laptop_and_a_machine_the_server() {
    use dbflux_components::icons::AppIcon;
    use dbflux_core::SchemaNodeKind;

    let icon = |kind| crate::render_tree::icon_for_node_kind(kind, "", &None);

    assert_eq!(icon(SchemaNodeKind::LocalGroup), Some(AppIcon::Laptop));
    assert_eq!(icon(SchemaNodeKind::Machine), Some(AppIcon::Server));
}

#[test]
fn searching_for_a_machine_keeps_its_block_and_drops_the_others() {
    let items = with_machines(
        local(),
        &[
            row("m1", "vps-agents", None, false),
            row("m2", "backup-box", None, false),
        ],
    );

    let filtered = crate::Sidebar::apply_tree_filter(items, "agents");

    let kept = ids(&filtered);
    assert_eq!(kept[0], machine_item_id("m1"));
    assert!(kept[1..].iter().all(|id| is_detail_row_id(id)));
    assert!(
        kept[1..]
            .iter()
            .all(|id| parse_detail_row_id(id).is_some_and(|(machine, _)| machine == "m1"))
    );
    assert_eq!(
        kept.len(),
        1 + detail_slices(&row("m1", "vps-agents", None, false))
    );
    assert!(filtered[1..].iter().all(|item| item.is_disabled()));
}

fn profile_items(machine_id: &str, names: &[&str]) -> HashMap<String, Vec<TreeItem>> {
    HashMap::from([(
        machine_id.to_string(),
        names
            .iter()
            .map(|name| TreeItem::new(format!("profile-{name}"), name.to_string()))
            .collect(),
    )])
}

#[test]
fn a_connected_machine_nests_its_profiles_under_its_row_expanded() {
    let machine = row("m1", "vps-agents", Some(connected()), true);

    let items = with_machines_and_profiles(
        local(),
        std::slice::from_ref(&machine),
        &profile_items("m1", &["shop-eu", "orders-mongo"]),
    );

    let machine_item = &items[1];
    assert_eq!(
        ids(&machine_item.children),
        ["profile-shop-eu", "profile-orders-mongo"]
    );
    assert!(machine_item.is_expanded());
    assert_eq!(items.len(), 2, "the profiles are children, not siblings");
}

#[test]
fn a_machine_whose_link_is_down_shows_no_profiles() {
    let machine = row("m1", "vps-agents", None, true);

    let items = with_machines_and_profiles(
        local(),
        std::slice::from_ref(&machine),
        &profile_items("m1", &["shop-eu"]),
    );

    assert!(items[1].children.is_empty());
}

#[test]
fn a_connected_machine_with_no_profiles_has_no_chevron_to_open() {
    let machine = row("m1", "vps-agents", Some(connected()), true);

    let items =
        with_machines_and_profiles(local(), std::slice::from_ref(&machine), &HashMap::new());

    assert!(items[1].children.is_empty());
}

#[test]
fn a_machines_profiles_never_land_under_another_machine() {
    let machines = [
        row("m1", "a", Some(connected()), true),
        row("m2", "b", Some(connected()), true),
    ];

    let items = with_machines_and_profiles(local(), &machines, &profile_items("m2", &["shop-eu"]));

    assert!(items[1].children.is_empty());
    assert_eq!(ids(&items[2].children), ["profile-shop-eu"]);
}

#[test]
fn the_buttons_of_a_block_belong_to_its_last_entry_alone() {
    let enrolling = unreachable_with("connection refused");
    let slices = detail_slices(&enrolling);

    assert!(slices >= 2, "the text and the buttons are separate entries");
    assert_eq!(action_slice(&enrolling), Some(slices - 1));
    let owners = (0..slices)
        .filter(|slice| action_slice(&enrolling) == Some(*slice))
        .count();
    assert_eq!(owners, 1, "one entry draws the buttons");

    assert_eq!(action_slice(&row("m2", "b", Some(connected()), true)), None);
}
