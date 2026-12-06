use gpui::{
    Animation, AnimationElement, AnimationExt as _, ElementId, IntoElement, Pixels, Styled, px,
};

use super::easing::{ease_out_quint, overshoot};
use crate::tokens::Motion;

/// One frame of an entrance: how opaque the surface is and how far it still
/// sits below its resting place (negative once it passes it).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EntranceFrame {
    pub opacity: f32,
    pub rise: Pixels,
}

impl EntranceFrame {
    /// Fade in while rising [`Motion::RISE`] into place.
    pub fn appear(progress: f32) -> Self {
        let eased = ease_out_quint(progress);
        Self {
            opacity: eased,
            rise: Motion::RISE * (1.0 - eased),
        }
    }

    /// Fade in while rising [`Motion::POP_RISE`] with a spring that passes its
    /// place slightly. Opacity never exceeds 1.
    pub fn pop_in(progress: f32) -> Self {
        let spring = overshoot(progress);
        Self {
            opacity: spring.min(1.0),
            rise: Motion::POP_RISE * (1.0 - spring),
        }
    }

    /// Fade in without moving.
    pub fn fade(progress: f32) -> Self {
        Self {
            opacity: ease_out_quint(progress),
            rise: px(0.0),
        }
    }
}

/// Entrance animations for any styled element.
///
/// Entrances move with a relative offset, never with margins or sizes, so
/// siblings do not reflow. An entrance plays once per element id and replays
/// when the element is unmounted and mounted again. Under reduced motion gpui
/// renders the final frame.
pub trait Entrance: Styled + IntoElement + Sized + 'static {
    /// Fade in and rise [`Motion::RISE`] over [`Motion::ENTER`].
    fn appear(self, id: impl Into<ElementId>) -> AnimationElement<Self> {
        self.with_animation(id, Animation::new(Motion::ENTER), |element, progress| {
            moved(element, EntranceFrame::appear(progress))
        })
    }

    /// Spring in for dialogs and palettes over [`Motion::POP`].
    fn pop_in(self, id: impl Into<ElementId>) -> AnimationElement<Self> {
        self.with_animation(id, Animation::new(Motion::POP), |element, progress| {
            moved(element, EntranceFrame::pop_in(progress))
        })
    }

    /// Opacity only over [`Motion::POPOVER`], so a positioner never sees the
    /// surface move.
    fn popover_in(self, id: impl Into<ElementId>) -> AnimationElement<Self> {
        self.with_animation(id, Animation::new(Motion::POPOVER), |element, progress| {
            element.opacity(EntranceFrame::fade(progress).opacity)
        })
    }

    /// Fade a backdrop in over [`Motion::ENTER`].
    fn scrim_in(self, id: impl Into<ElementId>) -> AnimationElement<Self> {
        self.with_animation(id, Animation::new(Motion::ENTER), |element, progress| {
            element.opacity(EntranceFrame::fade(progress).opacity)
        })
    }
}

impl<E: Styled + IntoElement + 'static> Entrance for E {}

fn moved<E: Styled>(element: E, frame: EntranceFrame) -> E {
    element.opacity(frame.opacity).relative().top(frame.rise)
}
