//! Linked machines as rows of the connections tree (01).
//!
//! While any machine is linked, the local connections sit under a
//! "This computer" group and each machine follows as a row of its own, with a
//! block of disabled rows under it when it has something to say or a button
//! to offer. The tree is a uniform list, so the block is drawn the way the
//! failed-connection block is: [`DETAIL_SLICES`] entries, each drawing its
//! slice of one block. With no machine linked the tree is untouched.

use std::collections::HashMap;

use dbflux_core::SchemaNodeId;
use gpui_component::tree::TreeItem;

use super::model::MachineRow;

#[cfg(test)]
mod tests;

/// The most tree entries one machine's block can carry.
pub(crate) const MAX_DETAIL_SLICES: usize = 16;

/// Mono characters that fit on one line of a block in a sidebar of ordinary
/// width. Deliberately low: a block that is too tall for its entries is cut
/// off, one that is too short only leaves an empty row.
const CHARS_PER_BLOCK_LINE: usize = 30;

/// What a block adds to the entries' height, in 1/100 of a row: the top
/// margin, the vertical padding, and each line of 17.25 px, over a 26 px row.
const BLOCK_FRAME_HUNDREDTHS: usize = 85;
const BLOCK_LINE_HUNDREDTHS: usize = 67;

/// The tree entries one machine's block takes: its message wraps over as
/// many lines as the text needs, so the block is as tall as the message, and
/// the buttons its state offers take one entry of their own.
pub(crate) fn detail_slices(machine: &MachineRow) -> usize {
    let lines: usize = machine
        .detail_text()
        .map(|text| {
            text.lines()
                .map(|line| line.chars().count().div_ceil(CHARS_PER_BLOCK_LINE).max(1))
                .sum()
        })
        .unwrap_or(0);
    let text_entries = if lines == 0 {
        0
    } else {
        (BLOCK_FRAME_HUNDREDTHS + lines * BLOCK_LINE_HUNDREDTHS).div_ceil(100)
    };
    let action_entries = usize::from(!machine.inline_actions().is_empty());

    (text_entries + action_entries).clamp(1, MAX_DETAIL_SLICES)
}

/// The one entry of a machine's block that draws its buttons: the last, so a
/// button is a single element with one place and one id instead of a copy in
/// every entry the block spans. `None` when the state offers none.
pub(crate) fn action_slice(machine: &MachineRow) -> Option<usize> {
    (!machine.inline_actions().is_empty()).then(|| detail_slices(machine) - 1)
}

const DETAIL_PREFIX: &str = "machine-detail|";

pub(crate) fn machine_item_id(machine_id: &str) -> String {
    SchemaNodeId::Machine {
        machine_id: machine_id.to_string(),
    }
    .to_string()
}

pub(crate) fn detail_row_id(machine_id: &str, slice: usize) -> String {
    format!("{DETAIL_PREFIX}{machine_id}|{slice}")
}

pub(crate) fn parse_detail_row_id(id: &str) -> Option<(String, usize)> {
    let rest = id.strip_prefix(DETAIL_PREFIX)?;
    let (machine_id, slice) = rest.split_once('|')?;
    let slice = slice.parse::<usize>().ok()?;
    let machine = machine_item_id(machine_id).parse::<SchemaNodeId>().ok()?;

    (slice < MAX_DETAIL_SLICES && matches!(machine, SchemaNodeId::Machine { .. }))
        .then(|| (machine_id.to_string(), slice))
}

pub(crate) fn is_detail_row_id(id: &str) -> bool {
    parse_detail_row_id(id).is_some()
}

/// The tree with the machines in it: `local` are the connection tree's own
/// roots.
#[cfg(test)]
pub(crate) fn with_machines(local: Vec<TreeItem>, machines: &[MachineRow]) -> Vec<TreeItem> {
    with_machines_and_profiles(local, machines, &HashMap::new())
}

/// [`with_machines`] with the profile items of each connected machine, nested
/// under its row. A machine with none keeps a row with no chevron.
pub(crate) fn with_machines_and_profiles(
    local: Vec<TreeItem>,
    machines: &[MachineRow],
    profile_items: &HashMap<String, Vec<TreeItem>>,
) -> Vec<TreeItem> {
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
        let children = profile_items
            .get(&machine.id)
            .filter(|_| machine.is_connected())
            .cloned()
            .unwrap_or_default();
        let item = TreeItem::new(machine_item_id(&machine.id), machine.name.clone());
        items.push(if children.is_empty() {
            item
        } else {
            item.expanded(true).children(children)
        });
        if machine.has_block() {
            items.extend(
                (0..detail_slices(machine)).map(|slice| {
                    TreeItem::new(detail_row_id(&machine.id, slice), "").disabled(true)
                }),
            );
        }
    }

    items
}
