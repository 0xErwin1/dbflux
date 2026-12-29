//! The approvals a linked machine holds, as the approvals view follows them
//! (05): the list a machine reported and the events it pushed since, and how
//! to read the machine's answer to a decision.
//!
//! Nothing polls. A machine reports its list when the link connects and
//! pushes each approval as it is parked and each decision as it lands, so the
//! book is the list plus those events, in the order the machine numbered them
//! ([`crate::EventIntake`] orders and de-duplicates the frames).

use std::collections::HashSet;

use dbflux_ipc::daemon_socket::{
    OperatorEvent, OperatorReply, PendingApprovalSummary, RowEstimate, error_code,
};

/// What an event did to the book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookChange {
    /// An approval arrived that the book did not have.
    Added(String),
    /// An approval left: it was decided or it expired.
    Removed(String),
    /// Nothing the book shows changed.
    None,
}

/// The pending approvals of one machine, oldest first.
#[derive(Debug, Default)]
pub struct ApprovalBook {
    items: Vec<PendingApprovalSummary>,
    /// The approvals that arrived by push and have not been looked at.
    fresh: HashSet<String>,
    /// How many list reads were started; only the latest one is applied.
    reads: u64,
    /// The events applied since the latest read started, while it is in
    /// flight: its list may be older than them.
    since_read: Option<Vec<OperatorEvent>>,
}

/// One read of a machine's list, from its request to its reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListRead(u64);

impl ApprovalBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn items(&self) -> &[PendingApprovalSummary] {
        &self.items
    }

    pub fn is_fresh(&self, pending_id: &str) -> bool {
        self.fresh.contains(pending_id)
    }

    /// Ends the new mark of an approval the user has looked at.
    pub fn seen(&mut self, pending_id: &str) {
        self.fresh.remove(pending_id);
    }

    /// Call before asking the machine for its list.
    pub fn begin_read(&mut self) -> ListRead {
        self.reads += 1;
        self.since_read = Some(Vec::new());
        ListRead(self.reads)
    }

    /// Takes the list `read` came back with, `None` when it failed, and
    /// applies the events that arrived meanwhile on top of it. Returns false,
    /// changing nothing, when a newer read superseded this one.
    pub fn finish_read(
        &mut self,
        read: ListRead,
        items: Option<Vec<PendingApprovalSummary>>,
    ) -> bool {
        if read.0 != self.reads {
            return false;
        }
        let since = self.since_read.take().unwrap_or_default();
        if let Some(items) = items {
            // Replaying a call the user has opened must not mark it new again.
            let fresh = self.fresh.clone();
            self.replace(items);
            for event in &since {
                self.apply(event);
            }
            self.fresh.retain(|id| fresh.contains(id));
        }
        true
    }

    /// An approval that was new stays new while it is still pending.
    fn replace(&mut self, mut items: Vec<PendingApprovalSummary>) {
        items.sort_by(|left, right| {
            left.created_at_epoch_ms
                .cmp(&right.created_at_epoch_ms)
                .then_with(|| left.pending_id.cmp(&right.pending_id))
        });
        self.fresh
            .retain(|id| items.iter().any(|item| &item.pending_id == id));
        self.items = items;
    }

    pub fn apply(&mut self, event: &OperatorEvent) -> BookChange {
        if let Some(since) = &mut self.since_read {
            since.push(event.clone());
        }
        match event {
            OperatorEvent::ApprovalPending { approval } => {
                if self
                    .items
                    .iter()
                    .any(|item| item.pending_id == approval.pending_id)
                {
                    return BookChange::None;
                }
                let position = self.items.partition_point(|item| {
                    item.created_at_epoch_ms <= approval.created_at_epoch_ms
                });
                self.items.insert(position, approval.clone());
                self.fresh.insert(approval.pending_id.clone());
                BookChange::Added(approval.pending_id.clone())
            }
            OperatorEvent::ApprovalDecided { approval }
            | OperatorEvent::ApprovalExpired { approval } => {
                let before = self.items.len();
                self.items
                    .retain(|item| item.pending_id != approval.pending_id);
                self.fresh.remove(&approval.pending_id);
                if self.items.len() == before {
                    BookChange::None
                } else {
                    BookChange::Removed(approval.pending_id.clone())
                }
            }
            OperatorEvent::StoreStatusChanged { .. }
            | OperatorEvent::ProfileRemoved { .. }
            | OperatorEvent::SecretReplaced { .. }
            | OperatorEvent::ProfileUpdated { .. }
            | OperatorEvent::SsoLoginFinished { .. }
            | OperatorEvent::Unknown => BookChange::None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Approve,
    Reject,
}

/// What a machine answered to a decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecisionOutcome {
    /// The decision was applied and audited.
    Applied(Decision),
    /// The decision stands, but the machine could not write its audit row:
    /// deciding again would find nothing pending.
    NotAudited {
        decision: Decision,
        message: String,
    },
    /// The approval was no longer pending: another desktop decided it, or it
    /// expired, before this decision arrived. The click changed nothing.
    AlreadyDecided,
    Failed {
        code: String,
        message: String,
    },
}

pub fn interpret_decision(reply: &OperatorReply, decision: Decision) -> DecisionOutcome {
    match reply {
        OperatorReply::ExecutionDecided { .. } => DecisionOutcome::Applied(decision),
        OperatorReply::Error { code, message, .. } => match code.as_str() {
            error_code::AUDIT_UNAVAILABLE => DecisionOutcome::NotAudited {
                decision,
                message: message.clone(),
            },
            error_code::PENDING_NOT_FOUND => DecisionOutcome::AlreadyDecided,
            other => DecisionOutcome::Failed {
                code: other.to_string(),
                message: message.clone(),
            },
        },
        _ => DecisionOutcome::Failed {
            code: error_code::INTERNAL.to_string(),
            message: "the machine answered with something that is not a decision".to_string(),
        },
    }
}

/// How many rows a call would touch, as the detail reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EstimateLine {
    Rows { rows: u64, exact: bool },
    Unavailable { reason: String },
}

pub fn estimate_line(estimate: &RowEstimate) -> EstimateLine {
    match estimate {
        RowEstimate::Available { rows, exact, .. } => EstimateLine::Rows {
            rows: *rows,
            exact: *exact,
        },
        RowEstimate::Unavailable { reason } => EstimateLine::Unavailable {
            reason: reason.clone(),
        },
    }
}

#[cfg(test)]
mod tests;
