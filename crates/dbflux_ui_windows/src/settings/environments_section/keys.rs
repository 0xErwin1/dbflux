use super::{EnvironmentsField, EnvironmentsSection};
use crate::settings::form_section::FormSection;
use crate::settings::section_trait::SectionFocusEvent;
use dbflux_app::keymap::{KeyChord, Modifiers};
use dbflux_ui_base::keymap::key_chord_from_gpui;
use gpui::*;

impl EnvironmentsSection {
    pub(super) fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.content_focused && !self.editing_field {
            return;
        }

        let pressed = key_chord_from_gpui(&event.keystroke);

        if self.handle_open_dropdown(&pressed, cx) {
            return;
        }

        if self.editing_field && pressed.modifiers == Modifiers::none() && pressed.key == "enter" {
            self.finish_editing(window, cx);
            return;
        }

        if self.handle_editing_keys(event, window, cx) {
            return;
        }

        self.handle_ring_key(&pressed, window, cx);
    }

    /// Enter in a name field stores the name and hands the keys back to the
    /// page.
    fn finish_editing(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.editing_field = false;

        if let EnvironmentsField::CustomName(index) = self.form_field
            && let Some(id) = self.rows.get(index).and_then(|row| row.custom_id())
        {
            self.rename_from_input(id, window, cx);
        }

        cx.emit(SectionFocusEvent::RequestFocusReturn);
        cx.notify();
    }

    fn handle_open_dropdown(&mut self, pressed: &KeyChord, cx: &mut Context<Self>) -> bool {
        let Some(dropdown) = self.open_dropdown(cx) else {
            return false;
        };

        match (pressed.key.as_str(), pressed.modifiers) {
            ("j", modifiers) | ("down", modifiers) if modifiers == Modifiers::none() => {
                dropdown.update(cx, |dropdown, cx| dropdown.select_next_item(cx));
            }
            ("k", modifiers) | ("up", modifiers) if modifiers == Modifiers::none() => {
                dropdown.update(cx, |dropdown, cx| dropdown.select_prev_item(cx));
            }
            ("enter", modifiers) if modifiers == Modifiers::none() => {
                dropdown.update(cx, |dropdown, cx| dropdown.accept_selection(cx));
            }
            ("escape", modifiers) if modifiers == Modifiers::none() => {
                dropdown.update(cx, |dropdown, cx| dropdown.close(cx));
            }
            _ => return false,
        }

        cx.notify();
        true
    }

    fn handle_ring_key(&mut self, pressed: &KeyChord, window: &mut Window, cx: &mut Context<Self>) {
        let plain = pressed.modifiers == Modifiers::none();
        let shifted = pressed.modifiers == Modifiers::shift();
        let on_new_tone = self.form_field == EnvironmentsField::NewTone;

        match pressed.key.as_str() {
            "escape" | "h" if plain && !on_new_tone && !self.on_custom_row_cell() => {
                cx.emit(SectionFocusEvent::RequestFocusReturn);
            }
            "escape" if plain => cx.emit(SectionFocusEvent::RequestFocusReturn),
            "j" | "down" if plain => self.move_down(),
            "k" | "up" if plain => self.move_up(),
            "left" | "h" if plain && on_new_tone => self.step_new_tone(false, cx),
            "right" | "l" if plain && on_new_tone => self.step_new_tone(true, cx),
            "left" | "h" if plain => self.move_left(),
            "right" | "l" if plain => self.move_right(),
            "enter" if plain => self.activate_current_field(window, cx),
            "d" if plain => {
                if let EnvironmentsField::CustomDelete(_) = self.form_field {
                    self.activate_current_field(window, cx);
                }
            }
            "tab" if plain => self.tab_next(),
            "tab" if shifted => self.tab_prev(),
            "g" if plain => self.move_first(),
            "g" if shifted => self.move_last(),
            _ => return,
        }

        cx.notify();
    }

    /// Whether the cursor is on a cell of a custom row that has another cell
    /// to its left, where H steps back instead of leaving the page.
    fn on_custom_row_cell(&self) -> bool {
        matches!(
            self.form_field,
            EnvironmentsField::CustomTone(_)
                | EnvironmentsField::CustomRule(_)
                | EnvironmentsField::CustomDelete(_)
        )
    }
}
