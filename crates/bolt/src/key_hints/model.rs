//! The pure model of the key-hint surface: the published settings, the rules
//! that turn the pending keystrokes and the live keymap into the hint's
//! entries, and the keycap text every style renders from.
//!
//! Nothing here touches a window or a theme: the model is built from the
//! pending keystrokes, the bindings gpui says can follow them, the published
//! settings and a label resolver, and is unit-tested without a window.

use std::time::Duration;

use gpui::{
    Action, AsKeystroke, KeyBinding, KeybindingKeystroke, Keystroke, OperatingSystem, SharedString,
};

use crate::tokens::KeyHintMetrics;

/// Where the hint appears. The three styles share the same model and rules
/// and differ only in placement and layout.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyHintStyle {
    /// A popup surface centered at the bottom of the document area, lifted
    /// above the host's footer; entries wrap into columns.
    #[default]
    Island,
    /// A flat full-width band above the status bar, in the host footer's
    /// style, with as many entry columns as fit.
    Bar,
    /// A narrow single-column popup anchored to the bottom-right of the
    /// document area.
    Corner,
}

/// The order of the hint's entries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyHintOrder {
    /// The keymap's precedence order: for one next keystroke, the first
    /// binding that yields an entry wins.
    #[default]
    Keymap,
    /// Sorted by the display text of the next keystroke.
    Alphabetical,
}

/// When the hint is allowed to appear.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyHintScope {
    /// Only while the first pending keystroke is the leader.
    #[default]
    LeaderOnly,
    /// Whenever a pending sequence has bindings that continue it.
    AnyPending,
}

/// The published key-hint settings. The product maps its own settings onto
/// this shape and publishes it with `key_hints::set_settings`.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyHintSettings {
    /// Whether the hint appears at all.
    pub enabled: bool,
    /// Where the hint appears.
    pub style: KeyHintStyle,
    /// How long a pending sequence must wait before the hint appears.
    pub delay: Duration,
    /// The order of the entries.
    pub order: KeyHintOrder,
    /// When the hint is allowed to appear.
    pub scope: KeyHintScope,
    /// The leader keystroke, for the `LeaderOnly` scope and the title's
    /// leader word.
    pub leader: Option<Keystroke>,
}

impl Default for KeyHintSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            style: KeyHintStyle::Island,
            delay: KeyHintMetrics::DEFAULT_DELAY,
            order: KeyHintOrder::Keymap,
            scope: KeyHintScope::LeaderOnly,
            leader: None,
        }
    }
}

/// One entry of the hint: the keycap labels of the binding's remaining
/// keystrokes, the resolved label, and the group size when the entry stands
/// for several bindings under the same next keystroke.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyHintEntry {
    /// One keycap per key of the continuation, joined when rendered.
    pub keycaps: Vec<SharedString>,
    /// The entry's label. A grouped entry leaves it empty here; the
    /// presenter fills it with the group text through the strings seam.
    pub label: SharedString,
    /// The number of bindings grouped under the next keystroke, when the
    /// keystroke opens a group rather than completing a binding.
    pub group_size: Option<usize>,
}

/// The resolved hint: the pending keystrokes as keycaps and the entries.
#[derive(Clone, Debug, PartialEq)]
pub struct KeyHintModel {
    /// The keycaps of each pending keystroke, one group per keystroke, in
    /// typed order.
    pub pending: Vec<Vec<SharedString>>,
    /// What the next keystroke can do, in the settings' order.
    pub entries: Vec<KeyHintEntry>,
}

/// Builds the hint for the pending keystrokes, or `None` when nothing should
/// show: the settings disable it, nothing is pending, the `LeaderOnly` scope
/// does not see its leader first, or no binding continues the sequence.
///
/// Bindings must be in keymap precedence order, the way gpui's
/// `possible_bindings_for_input` returns them. Each binding contributes the
/// part of its keystrokes after the pending prefix; bindings whose
/// continuation has more than one keystroke group under their next keystroke
/// as one entry with the group size, and one entry exists per next
/// keystroke, claimed by the first binding that yields one. A binding whose
/// action has no label is skipped, so the next binding for the same
/// keystroke can claim the entry.
pub fn build_hint(
    pending: &[Keystroke],
    bindings: &[KeyBinding],
    settings: &KeyHintSettings,
    label: &dyn Fn(&dyn Action) -> Option<SharedString>,
) -> Option<KeyHintModel> {
    if !settings.enabled || pending.is_empty() {
        return None;
    }

    if settings.scope == KeyHintScope::LeaderOnly {
        let leader = settings.leader.as_ref()?;
        let starts_with_leader = pending
            .first()
            .is_some_and(|keystroke| matches_leader(keystroke, leader));

        if !starts_with_leader {
            return None;
        }
    }

    let mut entries: Vec<KeyHintEntry> = Vec::new();
    let mut claimed: Vec<Keystroke> = Vec::new();

    for binding in bindings {
        let Some(continuation) = binding.keystrokes().get(pending.len()..) else {
            continue;
        };
        let Some(next) = continuation.first() else {
            continue;
        };
        let next_keystroke = next.as_keystroke();

        if claimed.contains(next_keystroke) {
            continue;
        }

        if continuation.len() > 1 {
            // Typing the next key opens a group rather than completing a
            // binding: every binding under the key counts, so the entry
            // names the group size, never an action label.
            let count = bindings
                .iter()
                .filter(|candidate| {
                    candidate
                        .keystrokes()
                        .get(pending.len()..)
                        .and_then(|continuation| continuation.first())
                        .is_some_and(|next| next.as_keystroke() == next_keystroke)
                })
                .count();

            claimed.push(next_keystroke.clone());
            entries.push(KeyHintEntry {
                keycaps: keystroke_caps(next_keystroke),
                label: SharedString::default(),
                group_size: Some(count),
            });
            continue;
        }

        let Some(entry_label) = label(binding.action()) else {
            continue;
        };

        claimed.push(next_keystroke.clone());
        entries.push(KeyHintEntry {
            keycaps: keystroke_caps(next_keystroke),
            label: entry_label,
            group_size: None,
        });
    }

    if entries.is_empty() {
        // A sequence with nothing to continue has nothing to show; the
        // pending input can still exist for a text input's timeout, which
        // must not draw an empty hint.
        return None;
    }

    match settings.order {
        // gpui lists bindings highest precedence first, which is the reverse
        // of the order the keymap defines them in.
        KeyHintOrder::Keymap => entries.reverse(),
        KeyHintOrder::Alphabetical => entries.sort_by(|left, right| {
            left.keycaps
                .join("")
                .to_lowercase()
                .cmp(&right.keycaps.join("").to_lowercase())
        }),
    }

    Some(KeyHintModel {
        pending: pending.iter().map(keystroke_caps).collect(),
        entries,
    })
}

/// Whether `keystroke` is the leader, compared the way gpui matches a
/// binding key, so a typed key that carried its produced character still
/// counts.
pub fn matches_leader(keystroke: &Keystroke, leader: &Keystroke) -> bool {
    keystroke.should_match(&KeybindingKeystroke::from_keystroke(leader.clone()))
}

/// The operating system whose modifier spellings (`super-`, `cmd-`, `win-`)
/// chord strings use: the one the application was compiled for, which is what
/// `Keystroke::unparse` resolved before it took the OS as an argument.
pub const fn host_operating_system() -> OperatingSystem {
    if cfg!(target_os = "macos") {
        OperatingSystem::Mac
    } else if cfg!(target_os = "windows") {
        OperatingSystem::Windows
    } else {
        OperatingSystem::Linux
    }
}

/// Parses a keystroke written for the host OS, resolving the `secondary-`
/// alias the way `Keystroke::parse` did before it required a `'static` source.
pub fn parse_keystroke(source: &str) -> Result<Keystroke, gpui::InvalidKeystrokeError> {
    Keystroke::parse_with_os(source, host_operating_system())
}

/// The keycap labels of one keystroke, one per key, through the palette's
/// shortcut splitter with the named keys the palette does not title.
pub fn keystroke_caps(keystroke: &Keystroke) -> Vec<SharedString> {
    let mut parts =
        crate::command_palette::palette_shortcut_parts(&keystroke.unparse(host_operating_system()));

    if let Some(last) = parts.last_mut() {
        *last = named_keycap(last);
    }

    parts
}

/// The printed name of a named key: `space` reads `Space`, the way the
/// keycaps print it. A key that is not named keeps the palette's casing.
fn named_keycap(name: &str) -> SharedString {
    match name.to_ascii_lowercase().as_str() {
        "space" => "Space".into(),
        "escape" => "Esc".into(),
        "enter" => "↵".into(),
        "backspace" => "⌫".into(),
        "tab" => "Tab".into(),
        other => other.to_string().into(),
    }
}
