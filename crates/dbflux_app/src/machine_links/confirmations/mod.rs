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
use std::time::{Duration, Instant};

use dbflux_driver_remote::{ConfirmationPrompter, ConfirmationRequest};
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};

/// One question waiting for the operator.
pub struct PendingConfirmation {
    pub request: ConfirmationRequest,
    /// When the machine's challenge stops being valid. The thread that asked
    /// stops waiting at the same moment.
    deadline: Instant,
    answer: Sender<Option<String>>,
}

impl PendingConfirmation {
    /// A question whose challenge ends at `deadline`, and the end its answer
    /// arrives on. The asking thread owns the receiving end.
    pub fn new(
        request: ConfirmationRequest,
        deadline: Instant,
    ) -> (Self, std::sync::mpsc::Receiver<Option<String>>) {
        let (answer, answered) = channel();
        (
            Self {
                request,
                deadline,
                answer,
            },
            answered,
        )
    }

    /// Ends the challenge now, as the machine does when its time runs out.
    /// Lets a test cross the deadline without waiting for the wall clock.
    #[doc(hidden)]
    pub fn end_challenge(&mut self) {
        self.deadline = Instant::now();
    }

    /// How long the challenge stays valid; zero once it expired.
    pub fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    /// Gives the thread that asked what the operator typed, or `None` when
    /// they declined. Returns whether it was delivered: an answer after the
    /// challenge expired, or after the thread stopped waiting, is dropped
    /// rather than sent, because the machine would refuse its token.
    pub fn answer(self, typed: Option<String>) -> bool {
        if typed.is_some() && self.remaining().is_zero() {
            return false;
        }
        self.answer.send(typed).is_ok()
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

        let deadline = Instant::now() + request.expires_in;
        let (pending, answered) = PendingConfirmation::new(request, deadline);
        self.sender.unbounded_send(pending).ok()?;

        answered
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .ok()
            .flatten()
    }
}

#[cfg(test)]
mod tests;
