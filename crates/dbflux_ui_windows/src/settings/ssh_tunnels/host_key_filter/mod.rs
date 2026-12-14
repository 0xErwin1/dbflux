//! The recorded-host-keys group at scale: the search query, the filtered
//! view over the store's keys, the count the header shows and the keys of the
//! list (search field, PgUp/PgDn, Esc).

use super::*;

/// The one case folding filtering and highlighting share: each character
/// lowercased on its own, so context-dependent mappings (Greek final sigma)
/// cannot make the two disagree.
fn fold_case(text: &str) -> String {
    text.chars().flat_map(char::to_lowercase).collect()
}

/// Whether `key` matches the folded `needle`: a plain substring match on
/// `host:port` (as typed) and on the fingerprint.
fn matches_lowercase(key: &RecordedHostKey, needle: &str) -> bool {
    fold_case(&format!("{}:{}", key.host, key.port)).contains(needle)
        || fold_case(&key.fingerprint).contains(needle)
}

/// Byte ranges of `text` the case-insensitive `query` matches, in order and
/// non-overlapping: what the list marks in a row.
pub(in crate::settings) fn highlight_ranges(
    text: &str,
    query: &str,
) -> Vec<std::ops::Range<usize>> {
    let needle = fold_case(query);
    if needle.is_empty() {
        return Vec::new();
    }

    // Lowercasing can change a character's length, so every byte of the
    // lowercase text remembers the original character it came from.
    let mut haystack = String::with_capacity(text.len());
    let mut origin: Vec<(usize, usize)> = Vec::with_capacity(text.len());
    for (start, character) in text.char_indices() {
        let end = start + character.len_utf8();
        for lower in character.to_lowercase() {
            haystack.push(lower);
            origin.extend(std::iter::repeat_n((start, end), lower.len_utf8()));
        }
    }

    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut previous_end = 0;
    for (start, found) in haystack.match_indices(&needle) {
        let (Some(first), Some(last)) = (
            origin.get(start),
            origin.get(start + found.len().saturating_sub(1)),
        ) else {
            continue;
        };
        let range = first.0.max(previous_end)..last.1;
        if range.start < range.end {
            previous_end = range.end;
            ranges.push(range);
        }
    }
    ranges
}

/// Indices of the keys `query` keeps, in the order of `keys`; the match is
/// case-insensitive.
pub(super) fn matching_host_keys(keys: &[RecordedHostKey], query: &str) -> Vec<usize> {
    let needle = fold_case(query);

    keys.iter()
        .enumerate()
        .filter(|(_, key)| matches_lowercase(key, &needle))
        .map(|(index, _)| index)
        .collect()
}

/// `1284` as `1,284`, with the locale's grouping separator.
pub(super) fn group_digits(count: usize, separator: &str) -> String {
    let digits = count.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3 * separator.len());

    for (position, digit) in digits.chars().enumerate() {
        if position > 0 && (digits.len() - position).is_multiple_of(3) {
            grouped.push_str(separator);
        }
        grouped.push(digit);
    }

    grouped
}

/// The header count — `· 1,284`, or `· 3 of 1,284` while a query filters —
/// resolved through `translate`, so a test can pick the locale.
pub(super) fn host_key_count_label(
    translate: impl Fn(&str) -> String,
    shown: usize,
    total: usize,
    filtered: bool,
) -> String {
    format_count(
        &translate,
        if filtered { "count_filtered" } else { "count" },
        shown,
        total,
    )
}

fn format_count(
    translate: &impl Fn(&str) -> String,
    key: &str,
    shown: usize,
    total: usize,
) -> String {
    let separator = translate("settings.ssh_tunnels.host_keys.thousands_separator");

    translate(&format!("settings.ssh_tunnels.host_keys.{key}"))
        .replace("%{shown}", &group_digits(shown, &separator))
        .replace("%{total}", &group_digits(total, &separator))
}

/// The accessible name of the count: `1,304 recorded host keys`, or
/// `3 of 1,304 recorded host keys` while a query filters.
pub(super) fn host_key_count_aria(
    translate: impl Fn(&str) -> String,
    shown: usize,
    total: usize,
    filtered: bool,
) -> String {
    format_count(
        &translate,
        if filtered {
            "count_filtered_aria"
        } else {
            "count_aria"
        },
        shown,
        total,
    )
}

impl SshTunnelsSection {
    /// How many keys the list shows: all of them, or the ones the query keeps.
    pub(in crate::settings) fn visible_host_key_count(&self) -> usize {
        if self.host_key_query.is_empty() {
            self.ssh_host_keys.len()
        } else {
            self.host_key_matches.len()
        }
    }

    /// The key at `index` of the list the user sees.
    pub(in crate::settings) fn visible_host_key(&self, index: usize) -> Option<&RecordedHostKey> {
        if self.host_key_query.is_empty() {
            self.ssh_host_keys.get(index)
        } else {
            self.host_key_matches
                .get(index)
                .and_then(|stored| self.ssh_host_keys.get(*stored))
        }
    }

    /// The header's count text for the current query.
    pub(in crate::settings) fn host_key_count_text(&self) -> String {
        host_key_count_label(
            dbflux_i18n::translate,
            self.visible_host_key_count(),
            self.ssh_host_keys.len(),
            !self.host_key_query.is_empty(),
        )
    }

    /// The accessible name of the header count for the current query.
    pub(in crate::settings) fn host_key_count_aria_text(&self) -> String {
        host_key_count_aria(
            dbflux_i18n::translate,
            self.visible_host_key_count(),
            self.ssh_host_keys.len(),
            !self.host_key_query.is_empty(),
        )
    }

    /// Recomputes which stored keys the query keeps; the list and the ring
    /// follow, with the cursor staying on its key when that key still shows.
    pub(super) fn refilter_host_keys(&mut self) {
        self.host_key_matches = if self.host_key_query.is_empty() {
            Vec::new()
        } else {
            matching_host_keys(&self.ssh_host_keys, &self.host_key_query)
        };
        self.reconcile_host_key_cursor();
    }

    /// Sets the filter from the page, not the keyboard: the search input
    /// follows on the next render. `arrival` marks a pre-set from Open
    /// Settings, which shows the arrival note.
    pub(in crate::settings) fn set_host_key_query(&mut self, query: String, arrival: bool) {
        self.host_key_query = query;
        self.host_key_filter_revision += 1;
        self.host_key_arrival = arrival && !self.host_key_query.is_empty();
        self.host_key_input_stale = true;
        self.refilter_host_keys();
        self.host_key_list_scroll
            .scroll_to_item(0, ScrollStrategy::Top);
    }

    /// The user typed in the search field.
    pub(in crate::settings) fn host_key_query_typed(
        &mut self,
        typed: String,
        cx: &mut Context<Self>,
    ) {
        if typed == self.host_key_query {
            return;
        }

        self.host_key_query = typed;
        self.host_key_filter_revision += 1;
        self.host_key_arrival = false;
        self.refilter_host_keys();
        self.host_key_list_scroll
            .scroll_to_item(0, ScrollStrategy::Top);
        cx.notify();
    }

    /// Whether the arrival note shows: the filter was pre-set by Open
    /// Settings and still holds.
    pub(in crate::settings) fn host_key_arrival_visible(&self) -> bool {
        self.host_key_arrival && !self.host_key_query.is_empty()
    }

    /// Empties the filter and the arrival note.
    pub(in crate::settings) fn clear_host_key_filter(&mut self, cx: &mut Context<Self>) {
        self.set_host_key_query(String::new(), false);
        cx.notify();
    }

    /// PgUp/PgDn: moves the ring one page of rows, stopping at the ends.
    pub(super) fn move_host_key_page(&mut self, forward: bool) {
        let count = self.visible_host_key_count();
        let Some(last) = count.checked_sub(1) else {
            return;
        };
        let page = self.host_key_page_rows.get().max(1);

        let target = match self.ssh_form_field {
            SshFormField::HostKeyRemove(index) if forward => index.saturating_add(page).min(last),
            SshFormField::HostKeyRemove(index) => index.saturating_sub(page),
            SshFormField::HostKeySearch if forward => 0,
            _ => return,
        };
        self.ssh_form_field = SshFormField::HostKeyRemove(target);
    }

    /// Keys of the focused search field: Esc clears a query first, Down
    /// enters the list. Anything else is the input's or the form's.
    pub(super) fn handle_host_key_search_key(
        &mut self,
        event: &KeyDownEvent,
        cx: &mut Context<Self>,
    ) -> bool {
        let in_search_field = self.ssh_focus == SshFocus::Form
            && self.ssh_editing_field
            && self.ssh_form_field == SshFormField::HostKeySearch;
        let chord = key_chord_from_gpui(&event.keystroke);
        if !in_search_field || chord.modifiers != Modifiers::none() {
            return false;
        }

        match chord.key.as_str() {
            "escape" if !self.host_key_query.is_empty() => {
                self.clear_host_key_filter(cx);
                true
            }
            "down" => {
                self.ssh_editing_field = false;
                self.move_down();
                self.sync_host_key_cursor_target();
                self.scroll_host_key_cursor_into_view();
                cx.emit(SectionFocusEvent::RequestFocusReturn);
                cx.notify();
                true
            }
            _ => false,
        }
    }

    /// Whether the ring is in the recorded-host-keys group.
    pub(super) fn ring_in_host_keys(&self) -> bool {
        matches!(
            self.ssh_form_field,
            SshFormField::HostKeySearch | SshFormField::HostKeyRemove(_)
        )
    }

    /// Scrolls the list so the row under the ring cursor is visible.
    pub(super) fn scroll_host_key_cursor_into_view(&self) {
        if let SshFormField::HostKeyRemove(index) = self.ssh_form_field {
            self.host_key_list_scroll
                .scroll_to_item(index, ScrollStrategy::Nearest);
        }
    }
}

#[cfg(test)]
mod tests;
