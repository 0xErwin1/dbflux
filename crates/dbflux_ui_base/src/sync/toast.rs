//! What a round did to the items of the person, as one toast.

use dbflux_sync::Notice;
use gpui::{App, Entity};

use crate::app_state_entity::AppStateEntity;
use crate::toast::{Toast, now_hms};

/// What one toast says.
enum Told {
    Conflict(String),
    Renamed {
        id: String,
        from: String,
        to: String,
    },
}

/// At most one toast for a round: the first thing to tell and how many more
/// there are.
pub(super) fn tell_round(app_state: &Entity<AppStateEntity>, notices: Vec<Notice>, cx: &mut App) {
    let mut told = notices.into_iter().filter_map(|notice| match notice {
        Notice::Conflict { copy_name, .. } => Some(Told::Conflict(original_name(&copy_name))),
        Notice::PrefixRenamed { id, from, to } | Notice::BuiltInRenamed { id, from, to } => {
            Some(Told::Renamed { id, from, to })
        }
        Notice::Unread { .. }
        | Notice::NotUnderstood { .. }
        | Notice::KeptOverDeletion { .. }
        | Notice::Restored { .. } => None,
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

/// A conflict copy is named "name (device)", and a device may have
/// parentheses of its own.
fn original_name(copy: &str) -> String {
    let Some(inside) = copy.strip_suffix(')') else {
        return copy.to_owned();
    };

    let mut depth = 0_usize;
    let opening = inside
        .char_indices()
        .rev()
        .find(|(_, letter)| match letter {
            ')' => {
                depth += 1;
                false
            }
            '(' if depth > 0 => {
                depth -= 1;
                false
            }
            letter => *letter == '(',
        });

    opening
        .and_then(|(at, _)| inside.get(..at))
        .and_then(|name| name.strip_suffix(' '))
        .unwrap_or(copy)
        .to_owned()
}
