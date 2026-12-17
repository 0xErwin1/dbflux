use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use dbflux_components::theme;
use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, Value};
use dbflux_driver_remote::{
    CURSOR_UNAVAILABLE_KEY, HARD_CAP_CAUSE_KEY, HARD_CAP_ROWS_KEY, MACHINE_KEY,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use gpui_component::Root;

use super::{RemoteResultNotice, group_thousands};
use crate::data_grid_panel::DataGridPanel;

fn result(rows: usize, notes: &[(&str, serde_json::Value)]) -> QueryResult {
    let columns = vec![ColumnMeta {
        name: "n".to_string(),
        type_name: "int8".to_string(),
        kind: ColumnKind::Integer,
        nullable: false,
        is_primary_key: false,
    }];
    let rows = (0..rows as i64).map(|n| vec![Value::Int(n)]).collect();
    let mut result = QueryResult::table(columns, rows, None, Duration::ZERO);
    if !notes.is_empty() {
        result.metadata_extra = Some(
            notes
                .iter()
                .map(|(key, value)| (key.to_string(), value.clone()))
                .collect(),
        );
    }
    result
}

fn machine() -> (&'static str, serde_json::Value) {
    (MACHINE_KEY, serde_json::json!("vps-agents"))
}

fn open(
    cx: &mut TestAppContext,
    result: QueryResult,
) -> (Entity<DataGridPanel>, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(theme::init);
    cx.update(|cx| {
        let host = cx.new(|_cx| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            AppStateEntity::new_with_storage_runtime(
                StorageRuntime::in_memory().expect("isolated storage runtime"),
            )
            .expect("test storage setup")
        })
    });
    let holder = Rc::new(RefCell::new(None));
    let handle = holder.clone();
    let (_, window) = cx.add_window_view(|window, cx| {
        let panel = cx.new(|cx| {
            DataGridPanel::new_for_result(
                Arc::new(result),
                "SELECT n FROM t".to_string(),
                None,
                app_state.clone(),
                window,
                cx,
            )
        });
        handle.replace(Some(panel.clone()));
        Root::new(panel, window, cx)
    });
    window.run_until_parked();
    let panel = holder.borrow().clone().expect("panel created");
    (panel, window)
}

#[test]
fn digits_are_grouped_by_thousands() {
    assert_eq!(group_thousands(7), "7");
    assert_eq!(group_thousands(500), "500");
    assert_eq!(group_thousands(1_000), "1,000");
    assert_eq!(group_thousands(10_000), "10,000");
    assert_eq!(group_thousands(1_234_567), "1,234,567");
}

#[test]
fn each_notice_reads_as_the_approved_text() {
    let machine = "vps-agents".to_string();

    assert_eq!(
        RemoteResultNotice::StoppedAtRows {
            machine: machine.clone(),
            rows: 10_000
        }
        .text(),
        "Stopped at 10,000 rows on vps-agents — refine the query to see the rest"
    );
    assert_eq!(
        RemoteResultNotice::StoppedAtBytes {
            machine: machine.clone()
        }
        .text(),
        "Stopped at 8 MiB on vps-agents — refine the query to see the rest"
    );
    assert_eq!(
        RemoteResultNotice::FirstPageOnly {
            machine,
            rows: 500,
            reason: "memory_budget".to_string()
        }
        .text(),
        "Only the first 500 rows are available — vps-agents could not keep more pages (memory budget). Rerun the query, or add LIMIT / OFFSET, to see more."
    );
}

#[gpui::test]
fn a_result_cut_at_the_row_cap_says_so_in_its_footer(cx: &mut TestAppContext) {
    let (panel, window) = open(
        cx,
        result(
            3,
            &[
                machine(),
                (HARD_CAP_ROWS_KEY, serde_json::json!(10_000)),
                (HARD_CAP_CAUSE_KEY, serde_json::json!("rows")),
            ],
        ),
    );

    window.update(|_, app| {
        assert_eq!(
            panel.read(app).remote_result_notice(),
            Some(RemoteResultNotice::StoppedAtRows {
                machine: "vps-agents".to_string(),
                rows: 10_000
            })
        );
    });
    assert!(window.debug_bounds("result-footer-hard-cap").is_some());
    assert!(
        window
            .debug_bounds("result-footer-first-page-only")
            .is_none()
    );
}

#[gpui::test]
fn a_result_the_machine_says_was_cut_at_the_byte_cap_says_bytes(cx: &mut TestAppContext) {
    let (panel, window) = open(
        cx,
        result(
            3,
            &[
                machine(),
                (HARD_CAP_ROWS_KEY, serde_json::json!(6_842)),
                (HARD_CAP_CAUSE_KEY, serde_json::json!("bytes")),
            ],
        ),
    );

    window.update(|_, app| {
        assert_eq!(
            panel.read(app).remote_result_notice(),
            Some(RemoteResultNotice::StoppedAtBytes {
                machine: "vps-agents".to_string()
            })
        );
    });
}

#[gpui::test]
fn a_cut_below_the_row_cap_is_not_called_a_byte_cut_unless_the_machine_says_so(
    cx: &mut TestAppContext,
) {
    for cause in [Some("driver"), None] {
        let mut notes = vec![machine(), (HARD_CAP_ROWS_KEY, serde_json::json!(700))];
        if let Some(cause) = cause {
            notes.push((HARD_CAP_CAUSE_KEY, serde_json::json!(cause)));
        }
        let (panel, window) = open(cx, result(3, &notes));

        window.update(|_, app| {
            assert_eq!(
                panel.read(app).remote_result_notice(),
                Some(RemoteResultNotice::StoppedAtRows {
                    machine: "vps-agents".to_string(),
                    rows: 700
                }),
                "cause {cause:?}"
            );
        });
    }
}

#[gpui::test]
fn a_result_with_only_its_first_page_says_why_in_its_footer(cx: &mut TestAppContext) {
    let (panel, window) = open(
        cx,
        result(
            3,
            &[
                machine(),
                (CURSOR_UNAVAILABLE_KEY, serde_json::json!("memory_budget")),
            ],
        ),
    );

    window.update(|_, app| {
        assert_eq!(
            panel.read(app).remote_result_notice(),
            Some(RemoteResultNotice::FirstPageOnly {
                machine: "vps-agents".to_string(),
                rows: 3,
                reason: "memory_budget".to_string()
            })
        );
    });
    assert!(
        window
            .debug_bounds("result-footer-first-page-only")
            .is_some()
    );
}

#[gpui::test]
fn a_local_result_with_the_same_markers_says_nothing_about_a_machine(cx: &mut TestAppContext) {
    let (panel, window) = open(
        cx,
        result(3, &[(HARD_CAP_ROWS_KEY, serde_json::json!(10_000))]),
    );

    window.update(|_, app| {
        assert_eq!(panel.read(app).remote_result_notice(), None);
        assert_eq!(panel.read(app).result_machine(), None);
    });
    assert!(window.debug_bounds("result-footer-hard-cap").is_none());
}

#[gpui::test]
fn a_machines_result_that_was_not_cut_has_no_notice(cx: &mut TestAppContext) {
    let (panel, window) = open(cx, result(3, &[machine()]));

    window.update(|_, app| {
        assert_eq!(panel.read(app).remote_result_notice(), None);
        assert_eq!(
            panel.read(app).result_machine().as_deref(),
            Some("vps-agents")
        );
    });
}

#[gpui::test]
fn while_the_next_page_loads_the_footer_names_the_rows_and_the_machine(cx: &mut TestAppContext) {
    let mut loaded = result(500, &[machine()]);
    loaded.set_rows_truncated(true);
    let (panel, window) = open(cx, loaded);

    window.update(|_, app| {
        panel.update(app, |panel, cx| {
            panel.limited_rows.loading_next = true;
            cx.notify();
        });
    });
    window.run_until_parked();

    window.update(|_, app| {
        let step = panel
            .read(app)
            .app_state
            .read(app)
            .general_settings()
            .editor_row_limit as u64;
        assert_eq!(
            panel.read(app).remote_next_rows_label(app),
            Some(format!(
                "Loading rows 501–{} from vps-agents…",
                group_thousands(500 + step)
            ))
        );
    });
    assert!(window.debug_bounds("result-footer-loading-rows").is_some());
    assert!(window.debug_bounds("result-loading-rows").is_some());
}

#[gpui::test]
fn a_local_result_loading_its_next_rows_keeps_its_own_label(cx: &mut TestAppContext) {
    let mut loaded = result(500, &[]);
    loaded.set_rows_truncated(true);
    let (panel, window) = open(cx, loaded);

    window.update(|_, app| {
        panel.update(app, |panel, cx| {
            panel.limited_rows.loading_next = true;
            cx.notify();
        });
    });
    window.run_until_parked();

    window.update(|_, app| {
        assert_eq!(panel.read(app).remote_next_rows_label(app), None);
    });
    assert!(window.debug_bounds("result-footer-loading-rows").is_none());
    assert!(window.debug_bounds("result-loading-rows").is_none());
}

#[gpui::test]
fn the_notes_of_the_rerun_replace_those_of_the_first_page_when_rows_are_appended(
    cx: &mut TestAppContext,
) {
    let mut first = result(3, &[machine()]);
    first.set_rows_truncated(true);
    let (panel, window) = open(cx, first);

    let mut rerun = result(
        6,
        &[machine(), (HARD_CAP_ROWS_KEY, serde_json::json!(10_000))],
    );
    rerun.set_rows_truncated(true);
    window.update(|_, app| {
        panel.update(app, |panel, cx| panel.append_next_rows(rerun, cx));
    });
    window.run_until_parked();

    window.update(|_, app| {
        assert_eq!(
            panel.read(app).remote_result_notice(),
            Some(RemoteResultNotice::StoppedAtRows {
                machine: "vps-agents".to_string(),
                rows: 10_000
            })
        );
    });
}
