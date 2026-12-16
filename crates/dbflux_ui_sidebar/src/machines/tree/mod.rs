//! Linked machines as rows of the connections tree (01).
//!
//! While any machine is linked, the local connections sit under a
//! "This computer" group and each machine follows as a row of its own, with a
//! block of disabled rows under it when it has something to say or a button
//! to offer. The tree is a uniform list, so the block is drawn the way the
//! failed-connection block is: [`DETAIL_SLICES`] entries, each drawing its
//! slice of one block. With no machine linked the tree is untouched.

use dbflux_core::SchemaNodeId;
use gpui_component::tree::TreeItem;

use super::model::MachineRow;

#[cfg(test)]
mod tests;

/// Tree entries that carry one machine's block.
pub(crate) const DETAIL_SLICES: usize = 3;

const DETAIL_PREFIX: &str = "machine-detail|";

/// The tree item id of a machine row.
pub(crate) fn machine_item_id(machine_id: &str) -> String {
    SchemaNodeId::Machine {
        machine_id: machine_id.to_string(),
    }
    .to_string()
}

/// The tree item id of slice `slice` of a machine's block.
pub(crate) fn detail_row_id(machine_id: &str, slice: usize) -> String {
    format!("{DETAIL_PREFIX}{machine_id}|{slice}")
}

/// The machine and slice of a block entry, or `None` for any other item.
pub(crate) fn parse_detail_row_id(id: &str) -> Option<(String, usize)> {
    let rest = id.strip_prefix(DETAIL_PREFIX)?;
    let (machine_id, slice) = rest.split_once('|')?;
    let slice = slice.parse::<usize>().ok()?;
    let machine = machine_item_id(machine_id).parse::<SchemaNodeId>().ok()?;

    (slice < DETAIL_SLICES && matches!(machine, SchemaNodeId::Machine { .. }))
        .then(|| (machine_id.to_string(), slice))
}

pub(crate) fn is_detail_row_id(id: &str) -> bool {
    parse_detail_row_id(id).is_some()
}

/// The tree with the machines in it: `local` are the connection tree's own
/// roots.
pub(crate) fn with_machines(local: Vec<TreeItem>, machines: &[MachineRow]) -> Vec<TreeItem> {
    if machines.is_empty() {
        return local;
    }

    let mut items = vec![
        TreeItem::new(
            SchemaNodeId::LocalGroup.to_string(),
            dbflux_i18n::t!("machines.group.local"),
        )
        .expanded(true)
        .children(local),
    ];

    for machine in machines {
        items.push(TreeItem::new(
            machine_item_id(&machine.id),
            machine.name.clone(),
        ));
        if machine.has_block() {
            items.extend(
                (0..DETAIL_SLICES).map(|slice| {
                    TreeItem::new(detail_row_id(&machine.id, slice), "").disabled(true)
                }),
            );
        }
    }

    items
}
