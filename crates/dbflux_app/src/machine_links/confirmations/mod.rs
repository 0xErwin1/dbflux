//! The questions a linked machine asks the operator, on their way to the UI.
//!
//! A driver call runs on a background thread and, when the machine wants a
//! typed confirmation, blocks on [`RemoteConfirmations::confirm`] until the
//! operator answers. The queue hands each question to the foreground, which
//! shows the dialog and answers through [`PendingConfirmation::answer`]. A
//! question nobody can see, or that nobody answers before the machine's
//! challenge expires, is a refusal.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_driver_remote::{ConfirmationPrompter, ConfirmationRequest};
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};

/// One question waiting for the operator.
pub struct PendingConfirmation {
    pub request: ConfirmationRequest,
    answer: Sender<Option<String>>,
}

impl PendingConfirmation {
    /// Gives the thread that asked what the operator typed, or `None` when
    /// they declined.
    pub fn answer(self, typed: Option<String>) {
        // The asking thread may have stopped waiting when the challenge
        // expired; its receiver is gone and there is nobody left to tell.
        self.answer.send(typed).ok();
    }
}

pub struct RemoteConfirmations {
    sender: UnboundedSender<PendingConfirmation>,
    receiver: Mutex<Option<UnboundedReceiver<PendingConfirmation>>>,
    listening: AtomicBool,
}

impl RemoteConfirmations {
    pub fn new() -> Arc<Self> {
        let (sender, receiver) = unbounded();
        Arc::new(Self {
            sender,
            receiver: Mutex::new(Some(receiver)),
            listening: AtomicBool::new(false),
        })
    }

    /// The questions, for the one place that shows them. Taking it is what
    /// makes the desktop able to ask: until then every question is declined at
    /// once instead of waiting for nobody.
    pub fn take_questions(&self) -> Option<UnboundedReceiver<PendingConfirmation>> {
        let questions = self
            .receiver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if questions.is_some() {
            self.listening.store(true, Ordering::SeqCst);
        }
        questions
    }
}

impl ConfirmationPrompter for RemoteConfirmations {
    fn confirm(&self, request: ConfirmationRequest) -> Option<String> {
        if !self.listening.load(Ordering::SeqCst) {
            return None;
        }

        let wait = request.expires_in;
        let (answer, answered) = channel();
        self.sender
            .unbounded_send(PendingConfirmation { request, answer })
            .ok()?;

        answered.recv_timeout(wait).ok().flatten()
    }
}

#[cfg(test)]
mod tests;
