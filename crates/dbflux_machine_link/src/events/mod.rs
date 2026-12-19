//! What a consumer of a link's pushed events needs to stay correct: one
//! stream across reconnects, and the rule for when it must read the state
//! again instead of trusting the events it saw.
//!
//! The daemon numbers the events it queues for a connection from 1 and
//! counts the ones its bounded queue dropped (`lost`). A new connection
//! starts both again, so the link forwards a [`LinkEvent::Resync`] when it
//! connects, and an [`EventIntake`] resets on it.

use dbflux_ipc::daemon_socket::{OperatorEvent, OperatorEventFrame};

/// One thing a link tells whoever follows its events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkEvent {
    /// An event the machine pushed.
    Frame(OperatorEventFrame),
    /// What the consumer knows may be stale: the link connected, or the
    /// consumer fell behind the stream. It reads the lists again.
    Resync,
}

/// What one frame means for a consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Intake {
    /// The event to apply, or `None` for a frame already seen or one this
    /// build does not know.
    pub event: Option<OperatorEvent>,
    /// Events were lost before this one, so applying it is not enough: the
    /// consumer reads the lists again.
    pub resync: bool,
}

impl Intake {
    const NOTHING: Self = Self {
        event: None,
        resync: false,
    };
}

/// Orders and de-duplicates the frames of one connection.
#[derive(Debug, Default)]
pub struct EventIntake {
    last_sequence: u64,
    last_lost: u64,
}

impl EventIntake {
    pub fn new() -> Self {
        Self::default()
    }

    /// Forgets the numbering: the next connection counts from 1 again.
    pub fn reconnected(&mut self) {
        *self = Self::default();
    }

    pub fn take(&mut self, frame: OperatorEventFrame) -> Intake {
        if frame.sequence <= self.last_sequence {
            return Intake::NOTHING;
        }
        let gap = frame.sequence > self.last_sequence.saturating_add(1);
        let lost = frame.lost > self.last_lost;
        self.last_sequence = frame.sequence;
        self.last_lost = self.last_lost.max(frame.lost);

        let event = match frame.event {
            OperatorEvent::Unknown => None,
            known => Some(known),
        };
        Intake {
            event,
            resync: gap || lost,
        }
    }

    pub fn take_link_event(&mut self, event: LinkEvent) -> Intake {
        match event {
            LinkEvent::Frame(frame) => self.take(frame),
            LinkEvent::Resync => {
                self.reconnected();
                Intake {
                    event: None,
                    resync: true,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
