//! Where the desktop hears that a linked machine ran an action and could not
//! write its audit row, for the answers that hold no result to carry the notice.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_driver_remote::{AuditNoticeSink, AuditUnavailable};
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};

pub struct AuditNotices {
    sender: UnboundedSender<AuditUnavailable>,
    receiver: Mutex<Option<UnboundedReceiver<AuditUnavailable>>>,
    showing: AtomicBool,
}

impl AuditNotices {
    pub fn new() -> Arc<Self> {
        let (sender, receiver) = unbounded();
        Arc::new(Self {
            sender,
            receiver: Mutex::new(Some(receiver)),
            showing: AtomicBool::new(false),
        })
    }

    /// The actions that ran on a machine without an audit row, for the one
    /// place that tells the operator. Until it is taken a notice is only
    /// logged, so nothing piles up for a window that does not exist.
    pub fn take(&self) -> Option<UnboundedReceiver<AuditUnavailable>> {
        let notices = self
            .receiver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if notices.is_some() {
            self.showing.store(true, Ordering::SeqCst);
        }
        notices
    }
}

impl AuditNoticeSink for AuditNotices {
    fn audit_unavailable(&self, notice: AuditUnavailable) {
        if self.showing.load(Ordering::SeqCst) && self.sender.unbounded_send(notice.clone()).is_ok()
        {
            return;
        }

        log::warn!(
            "{} ran an action on {} that is not in its audit log: {}",
            notice.machine,
            notice.profile_name,
            notice.detail
        );
    }
}

#[cfg(test)]
mod tests;
