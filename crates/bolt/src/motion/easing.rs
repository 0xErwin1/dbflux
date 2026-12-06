use crate::tokens::Motion;

/// Decelerating curve: `1 - (1 - p)^5`, with `progress` clamped to 0..=1.
pub fn ease_out_quint(progress: f32) -> f32 {
    let remaining = 1.0 - progress.clamp(0.0, 1.0);
    1.0 - remaining.powi(5)
}

/// Back-out curve that passes its target by a few percent and settles on it.
/// Unlike gpui easings its output leaves 0..1, so apply it inside an animator.
pub fn overshoot(progress: f32) -> f32 {
    let progress = progress.clamp(0.0, 1.0);
    // The polynomial misses its endpoints by float rounding.
    if progress <= 0.0 {
        return 0.0;
    }
    if progress >= 1.0 {
        return 1.0;
    }
    let strength = Motion::POP_OVERSHOOT;
    let offset = progress - 1.0;
    1.0 + (strength + 1.0) * offset.powi(3) + strength * offset.powi(2)
}
