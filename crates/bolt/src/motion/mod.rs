//! Product-agnostic motion.
//!
//! Tokens live in [`crate::tokens::Motion`]. This module adds the easing
//! curves, the shared live clock that indicators read, the entrance
//! vocabulary, first-seen tracking for virtualized rows and an interruptible
//! slide. Everything honors `App::reduce_motion`.

mod clock;
mod easing;
mod entrance;
mod first_seen;
mod slide;

pub use clock::{
    live_elapsed, live_phase, pending_live_frames, phase_at, pulse, pulse_opacity,
    request_live_frame, step_at,
};
pub use easing::{ease_out_quint, overshoot};
pub use entrance::{Entrance, EntranceFrame};
pub use first_seen::FirstSeen;
pub use slide::Slide;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;
