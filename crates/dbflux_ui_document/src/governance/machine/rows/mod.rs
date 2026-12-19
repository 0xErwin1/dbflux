//! The merged approvals list (05): this computer's pending calls and each
//! linked machine's, oldest first, each tagged with where it waits. Pure, so
//! the merge, the filter and the keyboard order are testable without a
//! window.

use dbflux_mcp::PendingExecutionSummary;
use dbflux_policy::ExecutionClassification;

/// Where a pending call waits.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Origin {
    ThisComputer,
    Machine { id: String },
}

/// The identity of a row: stable across list reads, and what the selection
/// keeps.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum RowKey {
    Local(String),
    Machine {
        machine_id: String,
        pending_id: String,
    },
}

impl RowKey {
    #[cfg(test)]
    pub(crate) fn origin(&self) -> Origin {
        match self {
            Self::Local(_) => Origin::ThisComputer,
            Self::Machine { machine_id, .. } => Origin::Machine {
                id: machine_id.clone(),
            },
        }
    }
}

/// One row of the merged list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MergedRow {
    pub(crate) key: RowKey,
    pub(crate) tool_id: String,
    /// The classification as the wire names it; [`classification_of`] reads
    /// it.
    pub(crate) classification: String,
    /// The machine's name, `None` for this computer.
    pub(crate) machine_name: Option<String>,
    /// The connection the call targets, as far as it is known.
    pub(crate) connection: String,
    pub(crate) environment: Option<String>,
    pub(crate) actor: String,
    pub(crate) created_at_epoch_ms: i64,
    /// Arrived by push and not looked at yet.
    pub(crate) fresh: bool,
    /// The machine cannot be reached, so the row shows what it last knew.
    pub(crate) stale: bool,
}

/// One machine's pending calls, as the merge needs them.
pub(crate) struct MachineRows<'a> {
    pub(crate) id: &'a str,
    pub(crate) name: &'a str,
    pub(crate) reachable: bool,
    pub(crate) rows: Vec<MergedRow>,
}

/// Which source the list shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SourceFilter {
    All,
    Only(Origin),
}

pub(crate) fn local_row(summary: &PendingExecutionSummary, connection: String) -> MergedRow {
    MergedRow {
        key: RowKey::Local(summary.id.clone()),
        tool_id: summary.tool_id.clone(),
        classification: format!("{:?}", summary.classification),
        machine_name: None,
        connection,
        environment: None,
        actor: summary.actor_id.clone(),
        created_at_epoch_ms: summary.created_at_epoch_ms,
        fresh: false,
        stale: false,
    }
}

/// This computer's rows and each machine's, oldest first. A row of another
/// source never reorders the rows of its own: two calls from one source keep
/// the order that source gave them when they carry the same time.
pub(crate) fn merge(
    local: Vec<MergedRow>,
    machines: Vec<MachineRows<'_>>,
    filter: &SourceFilter,
) -> Vec<MergedRow> {
    let mut rows = Vec::new();
    if matches!(
        filter,
        SourceFilter::All | SourceFilter::Only(Origin::ThisComputer)
    ) {
        rows.extend(local);
    }
    for machine in machines {
        let wanted = match filter {
            SourceFilter::All => true,
            SourceFilter::Only(Origin::Machine { id }) => id == machine.id,
            SourceFilter::Only(Origin::ThisComputer) => false,
        };
        if !wanted {
            continue;
        }
        rows.extend(machine.rows.into_iter().map(|mut row| {
            row.machine_name = Some(machine.name.to_string());
            row.stale = !machine.reachable;
            row
        }));
    }
    rows.sort_by_key(|row| row.created_at_epoch_ms);
    rows
}

/// The classification a wire name stands for. A name this build does not
/// know reads as `None`, and the row shows it as the machine wrote it.
pub(crate) fn classification_of(name: &str) -> Option<ExecutionClassification> {
    match name {
        "Metadata" => Some(ExecutionClassification::Metadata),
        "Read" => Some(ExecutionClassification::Read),
        "Write" => Some(ExecutionClassification::Write),
        "Destructive" => Some(ExecutionClassification::Destructive),
        "Admin" => Some(ExecutionClassification::Admin),
        "AdminSafe" => Some(ExecutionClassification::AdminSafe),
        "AdminDestructive" => Some(ExecutionClassification::AdminDestructive),
        _ => None,
    }
}

/// The key after `current` in `rows` moved by `step`, clamped to the ends.
/// With no current row, the first.
pub(crate) fn step_key(
    rows: &[MergedRow],
    current: Option<&RowKey>,
    step: isize,
) -> Option<RowKey> {
    let last = rows.len().checked_sub(1)?;
    let index = match current.and_then(|key| rows.iter().position(|row| &row.key == key)) {
        Some(index) => index.saturating_add_signed(step).min(last),
        None => 0,
    };
    rows.get(index).map(|row| row.key.clone())
}

#[cfg(test)]
mod tests;
