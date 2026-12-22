use super::SettingsSection;
use super::SettingsSectionId;
use super::section_trait::SectionFocusEvent;
use dbflux_app::keymap::{
    BindingSlot, ContextId, KeyChord, KeySequence, KeybindingRecorder, KeymapOverrides, Modifiers,
    RecordingOutcome, RecordingState, save_keymap_overrides,
};
use dbflux_components::controls::{
    Dropdown, DropdownItem, DropdownSelectionChanged, InputEvent, InputState,
};
use dbflux_components::icons::AppIcon;
use dbflux_core::LogErr;
use dbflux_core::{GeneralSettings, KeyHintOrderSetting, KeyHintScopeSetting, KeyHintStyleSetting};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keymap::{
    GpuiPredicateOverlap, PredicateError, apply_keymap_overrides, default_keymap,
    key_chord_from_gpui, keymap_overrides, validate_predicate, vim_leader,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::*;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

/// How long the recorder waits after the last key before it saves the
/// sequence, the same pause after which GPUI stops waiting for the next key
/// of a sequence.
const RECORDING_PAUSE: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Debug)]
pub(super) enum KeybindingsSelection {
    Context(usize),
    Binding(usize, usize),
}

impl KeybindingsSelection {
    pub(super) fn context_idx(&self) -> usize {
        match self {
            Self::Context(idx) | Self::Binding(idx, _) => *idx,
        }
    }
}

/// One row of a context group: a default binding with the keys and the
/// context predicate it has once the user's overrides apply.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct BindingEntry {
    pub(super) slot: BindingSlot,
    /// `None` when the user removed the binding's shortcut.
    pub(super) keys: Option<KeySequence>,
    /// The predicate the user gave the binding; `None` keeps the context's
    /// default predicate.
    pub(super) custom_predicate: Option<String>,
    /// The binding is declared by a parent context and reaches this one.
    pub(super) is_inherited: bool,
}

#[derive(Clone)]
pub(super) enum KeybindingsListItem {
    ContextHeader {
        context: ContextId,
        ctx_idx: usize,
        is_expanded: bool,
        is_selected: bool,
        binding_count: usize,
    },
    Binding {
        entry: BindingEntry,
        is_selected: bool,
        is_recording: bool,
        is_overridden: bool,
        /// Context of a binding the row collides with, for its badge.
        conflict_context: Option<ContextId>,
        /// Why the binding may not behave as its keys suggest.
        warning: Option<String>,
        ctx_idx: usize,
        binding_idx: usize,
    },
    /// Decision banner under the row whose new keys collide with other
    /// bindings: cancel, or replace them.
    PendingConflict {
        keys: KeySequence,
        target: BindingSlot,
        conflicts: Vec<BindingSlot>,
    },
    /// Context predicate editor under the row whose predicate is edited.
    PredicateEditor { slot: BindingSlot },
}

/// State of the context predicate editor open under one binding row.
pub(super) struct PredicateEditing {
    pub(super) slot: BindingSlot,
    pub(super) input: Entity<InputState>,
    /// Why the last attempt to save could not be accepted.
    pub(super) error: Option<PredicateError>,
}

pub(super) struct KeybindingsSection {
    pub(super) app_state: Entity<AppStateEntity>,
    pub(super) keybindings_filter: Entity<InputState>,
    pub(super) context_filter: Entity<Dropdown>,
    /// Context chosen in the context filter; `None` shows every context.
    pub(super) context_filter_value: Option<ContextId>,
    pub(super) keybindings_expanded: HashSet<ContextId>,
    pub(super) keybindings_selection: KeybindingsSelection,
    pub(super) keybindings_editing_filter: bool,
    /// The rows are a virtual list: a one-letter filter matches hundreds of
    /// them, and drawing every one made the first keystrokes lag.
    pub(super) keybindings_list: ListState,
    pub(super) keybindings_items: Vec<KeybindingsListItem>,
    /// The predicate editor just opened: scroll its row into view so the
    /// virtual list draws it and its input can take keys.
    pub(super) reveal_predicate_editor: bool,
    pub(super) keybindings_pending_scroll: Option<usize>,
    pub(super) content_focused: bool,
    /// The saved overrides; the effective keymap is built from these.
    pub(super) overrides: KeymapOverrides,
    /// Conflicts of the saved overrides, recomputed only when they change:
    /// finding them compares every binding with every other.
    pub(super) conflicts: HashMap<BindingSlot, Vec<BindingSlot>>,
    pub(super) recorder: KeybindingRecorder,
    /// Context group whose row started the recording. A binding inherited
    /// by several contexts shows the recording only in that group.
    pub(super) recording_group: Option<ContextId>,
    /// Ends the recorded sequence after a pause; replaced on every key.
    recording_pause: Option<Task<()>>,
    /// The context predicate editor, while one is open.
    pub(super) predicate_editing: Option<PredicateEditing>,
    /// Key hints group of the page: the immediate-apply which-key settings.
    pub(super) key_hints_style: Entity<Dropdown>,
    pub(super) key_hints_order: Entity<Dropdown>,
    pub(super) key_hints_scope: Entity<Dropdown>,
    pub(super) key_hints_delay: Entity<InputState>,
    /// Evaluates predicates for conflict detection; built once.
    pub(super) overlap: GpuiPredicateOverlap,
    _subscriptions: Vec<Subscription>,
}

impl KeybindingsSection {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn new(
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let keybindings_filter = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(dbflux_i18n::t!("settings.keybindings.filter_placeholder"))
        });

        let context_filter = cx.new(|_cx| {
            Dropdown::new("keybindings-context-filter")
                .items(context_filter_items())
                .selected_index(Some(0))
                .leading_icon(AppIcon::Layers)
        });

        let general_settings = app_state.read(cx).general_settings().clone();
        let key_hints_style = cx.new(|_cx| {
            Dropdown::new("key-hints-style")
                .items(key_hints_style_items())
                .selected_index(Some(key_hints_style_index(
                    general_settings.key_hints_style,
                )))
                .disabled(!general_settings.key_hints_enabled)
        });
        let key_hints_order = cx.new(|_cx| {
            Dropdown::new("key-hints-order")
                .items(key_hints_order_items())
                .selected_index(Some(key_hints_order_index(
                    general_settings.key_hints_order,
                )))
                .disabled(!general_settings.key_hints_enabled)
        });
        let key_hints_scope = cx.new(|_cx| {
            Dropdown::new("key-hints-scope")
                .items(key_hints_scope_items())
                .selected_index(Some(key_hints_scope_index(
                    general_settings.key_hints_scope,
                )))
                .disabled(!general_settings.key_hints_enabled)
        });
        let key_hints_delay = cx.new(|cx| {
            InputState::new(window, cx)
                .default_value(general_settings.key_hints_delay_ms.to_string())
        });

        let context_subscription = cx.subscribe(
            &context_filter,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.context_filter_value = context_for_filter_index(event.index);
                this.keybindings_selection =
                    KeybindingsSelection::Context(this.first_visible_context(cx));
                this.keybindings_pending_scroll = Some(0);
                cx.notify();
            },
        );

        // Clicking into the filter must count as typing too, or its letters
        // run the page's single-key commands (c, d, r, p, j, k).
        let filter_subscription = cx.subscribe(
            &keybindings_filter,
            |this, _, event: &InputEvent, cx| match event {
                InputEvent::Focus => {
                    this.keybindings_editing_filter = true;
                    cx.notify();
                }
                InputEvent::Blur => {
                    this.keybindings_editing_filter = false;
                    cx.notify();
                }
                // A new filter shows other rows, so it starts at the top.
                InputEvent::Change => {
                    this.keybindings_pending_scroll = Some(0);
                    cx.notify();
                }
                _ => {}
            },
        );

        let style_subscription = cx.subscribe(
            &key_hints_style,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.set_key_hints_style(key_hints_style_for_index(event.index), cx);
            },
        );
        let order_subscription = cx.subscribe(
            &key_hints_order,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.set_key_hints_order(key_hints_order_for_index(event.index), cx);
            },
        );
        let scope_subscription = cx.subscribe(
            &key_hints_scope,
            |this, _, event: &DropdownSelectionChanged, cx| {
                this.set_key_hints_scope(key_hints_scope_for_index(event.index), cx);
            },
        );
        let delay_subscription = cx.subscribe_in(
            &key_hints_delay,
            window,
            |this, _, event: &InputEvent, window, cx| match event {
                InputEvent::Blur | InputEvent::PressEnter { .. } => {
                    this.apply_key_hints_delay(window, cx)
                }
                _ => {}
            },
        );

        let recording_interceptor = Self::intercept_recording_keys(window, cx);

        let mut keybindings_expanded = HashSet::new();
        keybindings_expanded.insert(ContextId::Global);

        let mut section = Self {
            app_state,
            keybindings_filter,
            context_filter,
            context_filter_value: None,
            keybindings_expanded,
            keybindings_selection: KeybindingsSelection::Context(0),
            keybindings_editing_filter: false,
            keybindings_list: ListState::new(0, ListAlignment::Top, px(400.)),
            keybindings_items: Vec::new(),
            reveal_predicate_editor: false,
            keybindings_pending_scroll: None,
            content_focused: false,
            conflicts: HashMap::new(),
            overrides: keymap_overrides(),
            recorder: KeybindingRecorder::new(),
            recording_group: None,
            recording_pause: None,
            predicate_editing: None,
            key_hints_style,
            key_hints_order,
            key_hints_scope,
            key_hints_delay,
            overlap: GpuiPredicateOverlap::new(),
            _subscriptions: vec![
                context_subscription,
                filter_subscription,
                style_subscription,
                order_subscription,
                scope_subscription,
                delay_subscription,
                recording_interceptor,
            ],
        };

        section.refresh_conflicts();
        section
    }

    /// Recomputes the conflicts of the saved overrides.
    fn refresh_conflicts(&mut self) {
        self.conflicts = self
            .overrides
            .existing_conflicts(default_keymap(), &self.overlap)
            .into_iter()
            .collect();
    }

    /// Captures every key press of this window while a shortcut is being
    /// recorded, before key bindings and key listeners see it, so keys the
    /// settings window or the app already use (Ctrl+S, Ctrl+W, Tab) can be
    /// recorded too.
    fn intercept_recording_keys(window: &mut Window, cx: &mut Context<Self>) -> Subscription {
        let section = cx.entity().downgrade();
        let window_handle = window.window_handle();

        cx.intercept_keystrokes(move |event, window, cx| {
            if window.window_handle() != window_handle {
                return;
            }

            let Some(section) = section.upgrade() else {
                return;
            };

            if !section.read(cx).recorder.is_active() {
                return;
            }

            let chord = key_chord_from_gpui(&event.keystroke);
            section.update(cx, |this, cx| this.handle_recording_key(chord, cx));
            cx.stop_propagation();
        })
    }

    /// Starts recording new keys for `slot`, from its row in the `group`
    /// context group.
    pub(super) fn start_recording(
        &mut self,
        slot: BindingSlot,
        group: ContextId,
        cx: &mut Context<Self>,
    ) {
        self.keybindings_editing_filter = false;
        self.predicate_editing = None;
        self.recording_group = Some(group);

        let predicate = self.overrides.effective_predicate(&slot).into_owned();
        self.recorder.start(slot, predicate);
        cx.notify();
    }

    pub(super) fn cancel_recording(&mut self, cx: &mut Context<Self>) {
        self.recording_pause = None;

        if self.recorder.is_active() {
            self.recorder.cancel();
            cx.notify();
        }
    }

    fn handle_recording_key(&mut self, chord: KeyChord, cx: &mut Context<Self>) {
        let is_enter = chord.key == "enter" && chord.modifiers == Modifiers::none();

        if is_enter && matches!(self.recorder.state(), RecordingState::Conflict { .. }) {
            self.replace_conflicting(cx);
            return;
        }

        let chord = self.leader_relative(chord);
        let outcome = self.recorder.handle_chord(
            chord,
            dbflux_ui_base::keymap::default_keymap(),
            &self.overrides,
            &self.overlap,
        );

        self.apply_recording_outcome(outcome, cx);
    }

    /// `chord` as the recorder stores it: the leader placeholder when it is the
    /// leader key pressed first for a Vim leader binding, so the binding keeps
    /// following the leader when the leader changes; `chord` otherwise.
    fn leader_relative(&self, chord: KeyChord) -> KeyChord {
        let records_leader_binding = self
            .recorder
            .target()
            .is_some_and(|slot| slot.context == ContextId::VimNormal);

        if records_leader_binding && self.recorder.captured().is_empty() && chord == vim_leader() {
            KeyChord::leader()
        } else {
            chord
        }
    }

    /// Saves a finished sequence, or arms the pause that finishes it when
    /// the key just captured may be followed by another one.
    fn apply_recording_outcome(&mut self, outcome: RecordingOutcome, cx: &mut Context<Self>) {
        match outcome {
            RecordingOutcome::Captured => {
                self.recording_pause = Some(cx.spawn(async move |this, cx| {
                    cx.background_executor().timer(RECORDING_PAUSE).await;
                    this.update(cx, |this, cx| this.finish_recording(cx))
                        .log_err();
                }));
            }
            RecordingOutcome::Commit { slot, keys } => {
                self.recording_pause = None;
                let mut overrides = self.overrides.clone();
                overrides.set(slot, Some(keys));
                self.save_overrides(overrides, cx);
            }
            RecordingOutcome::ConflictFound | RecordingOutcome::Cancelled => {
                self.recording_pause = None;
            }
            RecordingOutcome::Ignored => {}
        }

        cx.notify();
    }

    /// Ends the sequence being recorded after the pause.
    fn finish_recording(&mut self, cx: &mut Context<Self>) {
        let outcome = self.recorder.finish(
            dbflux_ui_base::keymap::default_keymap(),
            &self.overrides,
            &self.overlap,
        );
        self.apply_recording_outcome(outcome, cx);
    }

    /// Gives the keys to the recorded binding and removes them from the
    /// bindings they collided with.
    pub(super) fn replace_conflicting(&mut self, cx: &mut Context<Self>) {
        if let Some(replacement) = self.recorder.confirm_replace() {
            let mut overrides = self.overrides.clone();
            overrides.rebind(replacement.slot, replacement.keys, &replacement.replaced);
            self.save_overrides(overrides, cx);
        }
        cx.notify();
    }

    /// Opens the context predicate editor under the row of `slot`, filled
    /// with the binding's current predicate.
    pub(super) fn start_predicate_editing(
        &mut self,
        slot: BindingSlot,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.cancel_recording(cx);

        let predicate = self.overrides.effective_predicate(&slot).into_owned();
        let input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(dbflux_i18n::t!(
                    "settings.keybindings.context_editor.placeholder"
                ))
                .default_value(predicate)
        });
        input.update(cx, |state, cx| state.focus(window, cx));

        self.predicate_editing = Some(PredicateEditing {
            slot,
            input,
            error: None,
        });
        self.reveal_predicate_editor = true;
        cx.notify();
    }

    pub(super) fn cancel_predicate_editing(&mut self, cx: &mut Context<Self>) {
        if self.predicate_editing.take().is_some() {
            cx.emit(SectionFocusEvent::RequestFocusReturn);
            cx.notify();
        }
    }

    /// Saves the predicate typed in the editor when it parses; otherwise
    /// keeps the editor open with the parse error.
    pub(super) fn save_predicate(&mut self, cx: &mut Context<Self>) {
        let Some(editing) = self.predicate_editing.as_mut() else {
            return;
        };

        let text = editing.input.read(cx).value().trim().to_string();

        if let Err(error) = validate_predicate(&text) {
            editing.error = Some(error);
            cx.notify();
            return;
        }

        let slot = editing.slot.clone();
        self.predicate_editing = None;

        let mut overrides = self.overrides.clone();
        overrides.set_predicate(slot, Some(text));
        self.save_overrides(overrides, cx);
        cx.emit(SectionFocusEvent::RequestFocusReturn);
    }

    /// Removes the shortcut of `slot`.
    pub(super) fn remove_shortcut(&mut self, slot: BindingSlot, cx: &mut Context<Self>) {
        self.recorder.cancel();

        let mut overrides = self.overrides.clone();
        overrides.set(slot, None);
        self.save_overrides(overrides, cx);
    }

    /// Restores the default keys and predicate of `slot`.
    pub(super) fn reset_binding(&mut self, slot: &BindingSlot, cx: &mut Context<Self>) {
        if !self.overrides.is_overridden(slot) {
            return;
        }

        self.recorder.cancel();

        let mut overrides = self.overrides.clone();
        overrides.reset(slot);
        self.save_overrides(overrides, cx);
    }

    /// Restores the default keymap.
    pub(super) fn reset_all(&mut self, cx: &mut Context<Self>) {
        self.recorder.cancel();

        if self.overrides.is_empty() {
            cx.notify();
            return;
        }

        self.save_overrides(KeymapOverrides::new(), cx);
    }

    /// Persists `overrides` and, only when the write succeeds, makes them the
    /// live keymap of every window.
    fn save_overrides(&mut self, overrides: KeymapOverrides, cx: &mut Context<Self>) {
        let result = save_keymap_overrides(self.app_state.read(cx).storage_runtime(), &overrides);

        if let Err(error) = result {
            report_error(
                UserFacingError::new(
                    ErrorKind::Storage,
                    dbflux_i18n::t!("settings.keybindings.save_error", error = error),
                ),
                cx,
            );
            cx.notify();
            return;
        }

        self.overrides = overrides.clone();
        self.refresh_conflicts();
        apply_keymap_overrides(overrides, cx);
        cx.notify();
    }

    /// The live general settings, which the Key hints group edits and saves
    /// at once.
    fn key_hints_settings(&self, cx: &App) -> GeneralSettings {
        self.app_state.read(cx).general_settings().clone()
    }

    /// Makes `settings` the live general settings of the running app and
    /// persists them, so the workspace applies the change without a save.
    fn commit_key_hints(&mut self, settings: GeneralSettings, cx: &mut Context<Self>) {
        super::general::apply_and_persist_general_settings(
            &self.app_state,
            settings,
            |_saved, _cx| {},
            cx,
        );
        cx.notify();
    }

    /// Toggles the key hints and enables or disables the group's other rows
    /// with them.
    pub(super) fn set_key_hints_enabled(&mut self, enabled: bool, cx: &mut Context<Self>) {
        let mut settings = self.key_hints_settings(cx);
        settings.key_hints_enabled = enabled;
        for dropdown in [
            &self.key_hints_style,
            &self.key_hints_order,
            &self.key_hints_scope,
        ] {
            dropdown.update(cx, |dropdown, cx| dropdown.set_disabled(!enabled, cx));
        }
        self.commit_key_hints(settings, cx);
    }

    pub(super) fn set_key_hints_style(
        &mut self,
        style: KeyHintStyleSetting,
        cx: &mut Context<Self>,
    ) {
        let mut settings = self.key_hints_settings(cx);
        settings.key_hints_style = style;
        self.commit_key_hints(settings, cx);
    }

    pub(super) fn set_key_hints_order(
        &mut self,
        order: KeyHintOrderSetting,
        cx: &mut Context<Self>,
    ) {
        let mut settings = self.key_hints_settings(cx);
        settings.key_hints_order = order;
        self.commit_key_hints(settings, cx);
    }

    pub(super) fn set_key_hints_scope(
        &mut self,
        scope: KeyHintScopeSetting,
        cx: &mut Context<Self>,
    ) {
        let mut settings = self.key_hints_settings(cx);
        settings.key_hints_scope = scope;
        self.commit_key_hints(settings, cx);
    }

    /// Reads the delay field and saves it when it parses; an invalid value
    /// changes nothing until corrected. A value out of range is saved
    /// clamped and the field shows the value that was saved.
    pub(super) fn apply_key_hints_delay(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let text = self.key_hints_delay.read(cx).value().trim().to_string();
        let Ok(delay) = text.parse::<u32>() else {
            return;
        };

        let clamped = GeneralSettings::clamp_key_hints_delay_ms(delay);
        if clamped.to_string() != text {
            self.key_hints_delay.update(cx, |input, cx| {
                input.set_value(clamped.to_string(), window, cx)
            });
        }

        let mut settings = self.key_hints_settings(cx);
        settings.key_hints_delay_ms = clamped;
        self.commit_key_hints(settings, cx);
    }

    /// The binding under the keyboard selection, if a binding row is selected.
    fn selected_entry(&self, cx: &Context<Self>) -> Option<BindingEntry> {
        let KeybindingsSelection::Binding(ctx_idx, binding_idx) = self.keybindings_selection else {
            return None;
        };

        let context = ContextId::all_variants().get(ctx_idx)?;
        let filter = self.keybindings_filter.read(cx).value().to_lowercase();

        self.filtered_entries(*context, &filter)
            .into_iter()
            .nth(binding_idx)
    }
}

impl EventEmitter<SectionFocusEvent> for KeybindingsSection {}

/// Items of the context filter: "All contexts", then every context.
fn context_filter_items() -> Vec<DropdownItem> {
    std::iter::once(DropdownItem::with_value(
        dbflux_i18n::t!("settings.keybindings.context_filter.all"),
        "all",
    ))
    .chain(ContextId::all_variants().iter().map(|context| {
        DropdownItem::with_value(
            crate::labels::keybinding_context_name(context),
            context.id(),
        )
    }))
    .collect()
}

/// The context picked at `index` of [`context_filter_items`].
fn context_for_filter_index(index: usize) -> Option<ContextId> {
    index
        .checked_sub(1)
        .and_then(|context_index| ContextId::all_variants().get(context_index).copied())
}

/// Items of the Key hints style dropdown.
fn key_hints_style_items() -> Vec<DropdownItem> {
    vec![
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.style.island"),
            "island",
        ),
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.style.bar"),
            "bar",
        ),
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.style.corner"),
            "corner",
        ),
    ]
}

/// The dropdown index of `style`, mirroring [`key_hints_style_items`].
fn key_hints_style_index(style: KeyHintStyleSetting) -> usize {
    match style {
        KeyHintStyleSetting::Island => 0,
        KeyHintStyleSetting::Bar => 1,
        KeyHintStyleSetting::Corner => 2,
    }
}

/// The style picked at `index` of [`key_hints_style_items`].
fn key_hints_style_for_index(index: usize) -> KeyHintStyleSetting {
    match index {
        1 => KeyHintStyleSetting::Bar,
        2 => KeyHintStyleSetting::Corner,
        _ => KeyHintStyleSetting::Island,
    }
}

/// Items of the Key hints order dropdown.
fn key_hints_order_items() -> Vec<DropdownItem> {
    vec![
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.order.keymap"),
            "keymap",
        ),
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.order.alphabetical"),
            "alphabetical",
        ),
    ]
}

/// The dropdown index of `order`, mirroring [`key_hints_order_items`].
fn key_hints_order_index(order: KeyHintOrderSetting) -> usize {
    match order {
        KeyHintOrderSetting::Keymap => 0,
        KeyHintOrderSetting::Alphabetical => 1,
    }
}

/// The order picked at `index` of [`key_hints_order_items`].
fn key_hints_order_for_index(index: usize) -> KeyHintOrderSetting {
    match index {
        1 => KeyHintOrderSetting::Alphabetical,
        _ => KeyHintOrderSetting::Keymap,
    }
}

/// Items of the Key hints scope dropdown.
fn key_hints_scope_items() -> Vec<DropdownItem> {
    vec![
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.scope.leader_only"),
            "leader_only",
        ),
        DropdownItem::with_value(
            dbflux_i18n::t!("settings.keybindings.key_hints.scope.any_pending"),
            "any_pending",
        ),
    ]
}

/// The dropdown index of `scope`, mirroring [`key_hints_scope_items`].
fn key_hints_scope_index(scope: KeyHintScopeSetting) -> usize {
    match scope {
        KeyHintScopeSetting::LeaderOnly => 0,
        KeyHintScopeSetting::AnyPending => 1,
    }
}

/// The scope picked at `index` of [`key_hints_scope_items`].
fn key_hints_scope_for_index(index: usize) -> KeyHintScopeSetting {
    match index {
        1 => KeyHintScopeSetting::AnyPending,
        _ => KeyHintScopeSetting::LeaderOnly,
    }
}

impl SettingsSection for KeybindingsSection {
    fn section_id(&self) -> SettingsSectionId {
        SettingsSectionId::Keybindings
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn handle_key_event(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.recorder.is_active() {
            return;
        }

        let chord = key_chord_from_gpui(&event.keystroke);

        if self.predicate_editing.is_some() {
            match (chord.key.as_str(), chord.modifiers) {
                ("enter", modifiers) if modifiers == Modifiers::none() => self.save_predicate(cx),
                ("escape", modifiers) if modifiers == Modifiers::none() => {
                    self.cancel_predicate_editing(cx)
                }
                _ => {}
            }
            return;
        }

        if self.keybindings_editing_filter {
            if chord.key == "escape" && chord.modifiers == Modifiers::none() {
                self.keybindings_editing_filter = false;
                cx.notify();
            }
            return;
        }

        if !self.content_focused {
            return;
        }

        match (chord.key.as_str(), chord.modifiers) {
            ("j", modifiers) | ("down", modifiers) if modifiers == Modifiers::none() => {
                self.keybindings_move_next(cx);
                self.keybindings_pending_scroll = Some(self.keybindings_flat_index(cx));
                cx.notify();
            }
            ("k", modifiers) | ("up", modifiers) if modifiers == Modifiers::none() => {
                self.keybindings_move_prev(cx);
                self.keybindings_pending_scroll = Some(self.keybindings_flat_index(cx));
                cx.notify();
            }
            ("g", modifiers) if modifiers == Modifiers::none() => {
                let first = self.first_visible_context(cx);
                self.keybindings_selection = KeybindingsSelection::Context(first);
                self.keybindings_pending_scroll = Some(0);
                cx.notify();
            }
            ("g", modifiers) if modifiers == Modifiers::shift() => {
                let last = self.last_visible_context(cx);
                let binding_count = self.get_visible_binding_count(last, cx);
                if binding_count > 0 {
                    self.keybindings_selection =
                        KeybindingsSelection::Binding(last, binding_count - 1);
                } else {
                    self.keybindings_selection = KeybindingsSelection::Context(last);
                }
                self.keybindings_pending_scroll = Some(self.keybindings_flat_index(cx));
                cx.notify();
            }
            ("enter", modifiers) | ("space", modifiers) if modifiers == Modifiers::none() => {
                match self.keybindings_selection {
                    KeybindingsSelection::Context(ctx_idx) => {
                        if let Some(context) = ContextId::all_variants().get(ctx_idx) {
                            if self.keybindings_expanded.contains(context) {
                                self.keybindings_expanded.remove(context);
                            } else {
                                self.keybindings_expanded.insert(*context);
                            }
                            cx.notify();
                        }
                    }
                    KeybindingsSelection::Binding(ctx_idx, _) => {
                        if let Some(entry) = self.selected_entry(cx)
                            && let Some(group) = ContextId::all_variants().get(ctx_idx)
                        {
                            self.start_recording(entry.slot, *group, cx);
                        }
                    }
                }
            }
            ("delete", modifiers) | ("backspace", modifiers) | ("d", modifiers)
                if modifiers == Modifiers::none() =>
            {
                if let Some(entry) = self.selected_entry(cx)
                    && entry.keys.is_some()
                {
                    self.remove_shortcut(entry.slot, cx);
                }
            }
            ("r", modifiers) if modifiers == Modifiers::none() => {
                if let Some(entry) = self.selected_entry(cx) {
                    self.reset_binding(&entry.slot, cx);
                }
            }
            ("r", modifiers) if modifiers == Modifiers::shift() => {
                self.reset_all(cx);
            }
            ("c", modifiers) if modifiers == Modifiers::none() => {
                self.context_filter
                    .update(cx, |dropdown, cx| dropdown.focus_and_open(window, cx));
            }
            ("p", modifiers) if modifiers == Modifiers::none() => {
                if let Some(entry) = self.selected_entry(cx) {
                    self.start_predicate_editing(entry.slot, window, cx);
                }
            }
            ("/", modifiers) | ("f", modifiers) if modifiers == Modifiers::none() => {
                self.keybindings_editing_filter = true;
                self.keybindings_filter.update(cx, |state, cx| {
                    state.focus(window, cx);
                });
                cx.notify();
            }
            _ => {}
        }
    }

    fn focus_in(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = true;
        cx.notify();
    }

    fn focus_out(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        self.content_focused = false;
        self.keybindings_editing_filter = false;
        self.predicate_editing = None;
        self.cancel_recording(cx);
        cx.notify();
    }

    fn render_footer_leading_actions(
        &self,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        self.render_footer_summary(cx)
    }

    fn render_footer_actions(
        &self,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        Some(self.render_reset_all_button(cx))
    }
}

impl Render for KeybindingsSection {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.render_keybindings_section(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        context_filter_items, context_for_filter_index, key_hints_order_for_index,
        key_hints_order_index, key_hints_scope_for_index, key_hints_scope_index,
        key_hints_style_for_index, key_hints_style_index,
    };
    use dbflux_app::keymap::ContextId;
    use dbflux_core::{KeyHintOrderSetting, KeyHintScopeSetting, KeyHintStyleSetting};

    #[test]
    fn context_filter_lists_all_then_every_context() {
        let items = context_filter_items();

        assert_eq!(items.len(), ContextId::all_variants().len() + 1);
        assert_eq!(items[0].value.as_ref(), "all");
        assert_eq!(items[1].value.as_ref(), ContextId::Global.id());
    }

    #[test]
    fn context_filter_index_maps_back_to_the_context() {
        assert_eq!(context_for_filter_index(0), None);
        assert_eq!(context_for_filter_index(1), Some(ContextId::Global));
        assert_eq!(
            context_for_filter_index(ContextId::all_variants().len()),
            ContextId::all_variants().last().copied()
        );
        assert_eq!(
            context_for_filter_index(ContextId::all_variants().len() + 1),
            None
        );
    }

    #[test]
    fn key_hints_dropdown_indices_round_trip_every_choice() {
        for (style, index) in [
            (KeyHintStyleSetting::Island, 0),
            (KeyHintStyleSetting::Bar, 1),
            (KeyHintStyleSetting::Corner, 2),
        ] {
            assert_eq!(key_hints_style_index(style), index);
            assert_eq!(key_hints_style_for_index(index), style);
        }

        for (order, index) in [
            (KeyHintOrderSetting::Keymap, 0),
            (KeyHintOrderSetting::Alphabetical, 1),
        ] {
            assert_eq!(key_hints_order_index(order), index);
            assert_eq!(key_hints_order_for_index(index), order);
        }

        for (scope, index) in [
            (KeyHintScopeSetting::LeaderOnly, 0),
            (KeyHintScopeSetting::AnyPending, 1),
        ] {
            assert_eq!(key_hints_scope_index(scope), index);
            assert_eq!(key_hints_scope_for_index(index), scope);
        }

        // An index the dropdown cannot produce falls back to the default.
        assert_eq!(key_hints_style_for_index(9), KeyHintStyleSetting::Island);
        assert_eq!(key_hints_order_for_index(9), KeyHintOrderSetting::Keymap);
        assert_eq!(
            key_hints_scope_for_index(9),
            KeyHintScopeSetting::LeaderOnly
        );
    }
}
