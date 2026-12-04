use std::time::Instant;

use super::easing::ease_out_quint;
use crate::tokens::Motion;

/// An interruptible slide between closed (0.0) and open (1.0).
///
/// A pure value: retargeting mid-flight starts from the fraction reached, so
/// the slide reverses without a jump, and it needs no executor to test.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Slide {
    from: f32,
    to: f32,
    started: Option<Instant>,
}

impl Slide {
    pub fn settled(open: bool) -> Self {
        let target = if open { 1.0 } else { 0.0 };
        Self {
            from: target,
            to: target,
            started: None,
        }
    }

    /// Points the slide at `open`. Reduced motion settles at once; asking for
    /// the current target keeps the progress made.
    pub fn retarget(&mut self, open: bool, now: Instant, reduce_motion: bool) {
        if reduce_motion {
            *self = Self::settled(open);
            return;
        }
        if self.is_open() == open {
            return;
        }
        *self = Self {
            from: self.fraction(now),
            to: if open { 1.0 } else { 0.0 },
            started: Some(now),
        };
    }

    pub fn fraction(&self, now: Instant) -> f32 {
        let Some(started) = self.started else {
            return self.to;
        };
        let elapsed = now.saturating_duration_since(started);
        if elapsed >= Motion::SLIDE {
            return self.to;
        }
        let progress = elapsed.as_secs_f32() / Motion::SLIDE.as_secs_f32();
        self.from + (self.to - self.from) * ease_out_quint(progress)
    }

    pub fn is_running(&self, now: Instant) -> bool {
        self.started
            .is_some_and(|started| now.saturating_duration_since(started) < Motion::SLIDE)
    }

    /// The target the slide is heading to.
    pub fn is_open(&self) -> bool {
        self.to >= 1.0
    }
}
