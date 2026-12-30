use bolt::controls::FieldFrame;
use bolt::tokens::Fields;
use gpui::prelude::*;
use gpui::{App, Entity, Focusable as _, div};
use gpui_component::date_picker::{DatePicker, DatePickerState};

/// `picker`, the date picker of `state`, in the frame of a select field and
/// as tall as the selects beside it.
pub(crate) fn date_field(
    state: &Entity<DatePickerState>,
    picker: DatePicker,
    cx: &App,
) -> FieldFrame {
    FieldFrame::new()
        .select()
        .focus_within(&state.read(cx).focus_handle(cx))
        .flex()
        .items_center()
        .h(Fields::HEIGHT)
        .child(div().flex_1().min_w_0().child(picker.appearance(false)))
}
