use std::path::Path;

use dbflux_app::sync::worker::PreviewView;
use dbflux_components::composites::help;
use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::{Badge, BadgeTone, Icon, Text};
use dbflux_components::tokens::{Spacing, ui};
use dbflux_storage::SyncCollection;
use dbflux_ui_base::sync::Difference;
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;

use super::super::FlowDialog;
use super::super::screen::ReviewForm;
use crate::settings::sync_section::SyncSection;
use dbflux_ui_base::sync::first_sync_totals;

const RESULT_COLUMNS: [f32; 1] = [96.0];
const CONFLICT_COLUMNS: [f32; 3] = [170.0, 170.0, 200.0];

/// The path as the artboard writes it, with the home directory as `~`.
fn shown_path(path: &Path) -> String {
    match dirs::home_dir().and_then(|home| path.strip_prefix(home).ok().map(Path::to_owned)) {
        Some(inside) => format!("~/{}", inside.display()),
        None => path.display().to_string(),
    }
}

fn warning_badge(text: String) -> AnyElement {
    div()
        .flex()
        .child(Badge::new(text, BadgeTone::Warning))
        .into_any_element()
}

/// The columns of one difference: what differs, the name on this device, the
/// one from the account and what happens.
fn difference_cells(difference: &Difference, cx: &App) -> Vec<AnyElement> {
    let subject = |kind: String, name: String, mono: bool| {
        div()
            .flex()
            .flex_col()
            .child(Text::caption(kind).muted_foreground())
            .child(if mono {
                Text::code(name).into_any_element()
            } else {
                Text::body(name).into_any_element()
            })
            .into_any_element()
    };
    let name = |name: &str| Text::body(name.to_owned()).into_any_element();

    let (first, here, account, happens) = match difference {
        Difference::Both {
            collection,
            here,
            account,
            here_becomes,
        } => {
            let kind = match collection {
                SyncCollection::SavedSqlQuery => dbflux_i18n::t!("sync.dialog.saved_query"),
                SyncCollection::Snippet => dbflux_i18n::t!("sync.dialog.your_snippet"),
                SyncCollection::SshTunnel => dbflux_i18n::t!("sync.dialog.ssh_tunnel"),
            };
            (
                subject(kind, here.clone(), false),
                name(here_becomes),
                name(account),
                dbflux_i18n::t!("sync.dialog.both_kept"),
            )
        }
        Difference::Prefix {
            kept,
            renamed,
            renamed_here,
            from,
            to,
        } => {
            let kept = kept.as_deref().unwrap_or_default();
            let (here, account, happens) = if *renamed_here {
                let happens = dbflux_i18n::t!("sync.dialog.renamed_here_to", prefix = to);
                (renamed.as_str(), kept, happens)
            } else {
                let happens = dbflux_i18n::t!("sync.dialog.renamed_to", prefix = to);
                (kept, renamed.as_str(), happens)
            };
            (
                subject(
                    dbflux_i18n::t!("sync.dialog.snippet_prefix"),
                    from.clone(),
                    true,
                ),
                name(here),
                name(account),
                happens,
            )
        }
        Difference::BuiltIn { from, to } => (
            subject(
                dbflux_i18n::t!("sync.dialog.builtin_prefix"),
                from.clone(),
                true,
            ),
            Text::body(String::new())
                .color(cx.theme().foreground)
                .into_any_element(),
            name(""),
            dbflux_i18n::t!("sync.dialog.builtin_renamed", prefix = to),
        ),
    };

    vec![first, here, account, warning_badge(happens)]
}

impl FlowDialog {
    fn result_table(&self, view: &PreviewView, cx: &App) -> Div {
        let [here, account, conflicts] = first_sync_totals(view);
        let equal: usize = view.kinds.iter().map(|(_, counts)| counts.equal).sum();
        let count = |value: usize| Text::body(value.to_string()).into_any_element();
        let row = |label: AnyElement, value: AnyElement| {
            SyncSection::table_row(vec![label, value], &RESULT_COLUMNS)
        };
        let label = |key: &str| Text::body(dbflux_i18n::t!(key)).into_any_element();
        let conflicts_help = help(
            "sync-conflicts-help",
            self.title_help.clone(),
            dbflux_i18n::t!("sync.dialog.conflicts_help_label"),
            dbflux_i18n::t!("sync.dialog.conflicts_help"),
        );
        let conflicts_label = div()
            .flex()
            .items_center()
            .gap(Spacing::SM)
            .child(label("sync.dialog.conflicts"))
            .child(conflicts_help)
            .into_any_element();
        let conflicts_value = if conflicts > 0 {
            warning_badge(conflicts.to_string())
        } else {
            count(0)
        };

        let mut rows = vec![
            row(label("sync.dialog.added_here"), count(here)),
            row(label("sync.dialog.added_account"), count(account)),
            row(label("sync.dialog.same"), count(equal)),
            row(conflicts_label, conflicts_value),
        ];
        // Only when there is something of the kind to say.
        if !view.stays_here.is_empty() {
            rows.push(row(
                label("sync.dialog.stays"),
                count(view.stays_here.len()),
            ));
        }
        if view.unreadable > 0 {
            rows.push(row(label("sync.dialog.unreadable"), count(view.unreadable)));
        }

        let columns = ["sync.dialog.result", "sync.kinds.items"]
            .map(|key| dbflux_i18n::t!(key))
            .to_vec();

        SyncSection::table("sync-result-table", columns, &RESULT_COLUMNS, rows, cx)
    }

    pub(in super::super) fn review_body(
        &self,
        form: &ReviewForm,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let Some(view) = &form.view else {
            return Vec::new();
        };
        let mut body = vec![self.result_table(view, cx).into_any_element()];

        if !view.differences.is_empty() {
            let rows = view
                .differences
                .iter()
                .map(|difference| {
                    SyncSection::table_row(difference_cells(difference, cx), &CONFLICT_COLUMNS)
                })
                .collect();
            let columns = [
                "sync.dialog.conflict_column",
                "sync.this_device.group",
                "sync.dialog.account_column",
                "sync.dialog.happens",
            ]
            .map(|key| dbflux_i18n::t!(key))
            .to_vec();
            body.push(
                SyncSection::table("sync-conflict-table", columns, &CONFLICT_COLUMNS, rows, cx)
                    .into_any_element(),
            );
        }

        let muted = cx.theme().muted_foreground;
        body.push(
            div()
                .flex()
                .items_center()
                .gap(Spacing::SM)
                .child(Icon::new(AppIcon::Save).size(ui(13.0)).color(muted))
                .child(Text::caption(dbflux_i18n::t!("sync.dialog.backup")).muted_foreground())
                .child(Text::code(shown_path(&view.backup)).text_color(muted))
                .into_any_element(),
        );

        body
    }
}
