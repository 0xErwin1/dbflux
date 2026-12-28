//! What a round did to the items of the person, as one toast.

use dbflux_app::sync::worker::PreviewView;
use dbflux_sync::Notice;
use gpui::{App, Entity};

use crate::app_state_entity::AppStateEntity;
use crate::toast::{Toast, now_hms};

/// The counts of every kind of `view`, added here and added to the account,
/// and the conflicts: what is listed one by one.
pub fn first_sync_totals(view: &PreviewView) -> [usize; 3] {
    let [here, account] = view
        .kinds
        .iter()
        .fold([0; 2], |[here, account], (_, counts)| {
            [here + counts.added_here, account + counts.added_to_account]
        });

    [here, account, view.differences.len()]
}

/// What a first sync did, as far as its review promised.
pub(super) fn tell_first_sync([here, account, conflicts]: [usize; 3], cx: &mut App) {
    let mut parts = Vec::new();
    if here > 0 {
        parts.push(dbflux_i18n::t!("sync.dialog.done_here", count = here));
    }
    if account > 0 {
        parts.push(dbflux_i18n::t!("sync.dialog.done_account", count = account));
    }
    match conflicts {
        0 => {}
        1 => parts.push(dbflux_i18n::t!("sync.dialog.done_conflict")),
        count => parts.push(dbflux_i18n::t!("sync.dialog.done_conflicts", count = count)),
    }
    if parts.is_empty() {
        return;
    }

    Toast::success(dbflux_i18n::t!("sync.dialog.done_title"))
        .body(format!("{}.", parts.join(", ")))
        .meta_right(now_hms())
        .push(cx);
}

/// What one toast says.
enum Told {
    Conflict(String),
    Back(String),
    Kept(String),
    Renamed {
        id: String,
        from: String,
        to: String,
    },
}

/// At most one toast for a round: the first thing to tell and how many more
/// there are.
pub(super) fn tell_round(
    app_state: &Entity<AppStateEntity>,
    this_device: Option<&str>,
    notices: Vec<Notice>,
    cx: &mut App,
) {
    let mut told = notices.into_iter().filter_map(|notice| match notice {
        Notice::Conflict { copy_name, .. } => {
            Some(Told::Conflict(original_name(&copy_name, this_device)))
        }
        Notice::Restored { name, .. } => Some(Told::Back(name)),
        Notice::KeptOverDeletion { name, .. } => Some(Told::Kept(name)),
        Notice::PrefixRenamed { id, from, to } | Notice::BuiltInRenamed { id, from, to } => {
            Some(Told::Renamed { id, from, to })
        }
        Notice::Unread { .. } | Notice::NotUnderstood { .. } => None,
    });
    let Some(first) = told.next() else {
        return;
    };
    let more = told.count();

    match first {
        Told::Conflict(name) => {
            push(
                dbflux_i18n::t!("sync.toast.conflict", name = name),
                more,
                cx,
            );
        }
        Told::Back(name) => push(dbflux_i18n::t!("sync.toast.back", name = name), more, cx),
        Told::Kept(name) => push(dbflux_i18n::t!("sync.toast.kept", name = name), more, cx),
        Told::Renamed { id, from, to } => {
            // The list may not have the snippet yet: the database is asked.
            let repo = app_state.read(cx).snippets.repo();
            let name = cx.background_executor().spawn(async move {
                repo.list_all()
                    .inspect_err(|error| log::warn!("sync: the snippets were not read: {error}"))
                    .ok()?
                    .into_iter()
                    .find(|snippet| snippet.id == id)
                    .map(|snippet| snippet.name)
            });
            cx.spawn(async move |cx| {
                let title = match name.await {
                    Some(name) => {
                        dbflux_i18n::t!("sync.toast.prefix", from = from, name = name, to = to)
                    }
                    None => dbflux_i18n::t!("sync.toast.prefix_unnamed", from = from, to = to),
                };
                cx.update(|cx| push(title, more, cx));
            })
            .detach();
        }
    }
}

fn push(title: String, more: usize, cx: &mut App) {
    let title = match more {
        0 => title,
        count => dbflux_i18n::t!("sync.toast.more", toast = title, count = count),
    };

    Toast::info(title).meta_right(now_hms()).push(cx);
}

/// A conflict copy is named "name (device)", after the device that made it:
/// the whole name if this one is not known by that one.
fn original_name(copy: &str, this_device: Option<&str>) -> String {
    this_device
        .and_then(|device| copy.strip_suffix(&format!(" ({device})")))
        .unwrap_or(copy)
        .to_owned()
}
