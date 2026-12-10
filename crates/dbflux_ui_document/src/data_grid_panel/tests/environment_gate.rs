//! The environment safety rules on the visual mutation path: a refused
//! mutation opens no confirmation and reaches no connection.

use super::*;
use dbflux_components::modals::MutationConfirmOutcome;
use dbflux_core::DbKind;
use dbflux_core::{
    ConnectionEnvironment, EnvironmentCatalog, EnvironmentRef, EnvironmentRule, MutationKind,
};
use dbflux_test_support::FakeDriver;

type Executions = FakeDriver;

fn catalog_with(rule: EnvironmentRule) -> EnvironmentCatalog {
    let mut catalog = EnvironmentCatalog::default();
    catalog.set_rule(
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
        rule,
    );
    catalog
}

/// Opens a grid on a production connection whose environment carries `rule`
/// and runs `body` with it.
fn with_panel(
    cx: &mut TestAppContext,
    rule: EnvironmentRule,
    body: impl FnOnce(
        &mut VisualTestContext,
        &gpui::Entity<AppStateEntity>,
        &gpui::Entity<DataGridPanel>,
        &Executions,
    ),
) {
    let driver = FakeDriver::new(DbKind::SQLite);
    let profile = dbflux_core::ConnectionProfile::new(
        "fake",
        dbflux_core::DbConfig::SQLite {
            path: std::path::PathBuf::from(":memory:"),
            connection_id: None,
        },
    );
    let connection = driver.connect_arc(&profile).expect("fake connection");
    let (app_state, profile_id) = register_stub_connection(cx, connection);
    cx.update(|cx| {
        app_state.update(cx, |app, _| {
            app.set_environment_catalog(catalog_with(rule));
            app.connections_mut()
                .get_mut(&profile_id)
                .expect("connection")
                .profile
                .environment = Some(ConnectionEnvironment::Production);
        })
    });
    let panel_slot = Rc::new(RefCell::new(None));
    let slot = panel_slot.clone();
    let state = app_state.clone();
    let (_, window) = cx.add_window_view(|window, cx| {
        let panel = cx.new(|cx| {
            let source = DataSource::Table {
                profile_id,
                database: Some("test".to_string()),
                table: TableRef::with_schema("public", "users"),
                pagination: Pagination::default(),
                order_by: Vec::new(),
                total_rows: None,
            };
            DataGridPanel::new_internal(source, state.clone(), vec![], window, cx)
        });
        slot.replace(Some(panel.clone()));
        Root::new(panel, window, cx)
    });
    let panel = panel_slot.borrow().clone().expect("panel");
    body(window, &app_state, &panel, &driver);
}

fn request(window: &mut VisualTestContext, panel: &gpui::Entity<DataGridPanel>, delete: bool) {
    let kind = if delete {
        MutationKind::Delete
    } else {
        MutationKind::Update {
            assignments: vec![dbflux_core::Assignment {
                column: "name".to_string(),
                value: dbflux_core::AssignmentValue::Null,
            }],
        }
    };
    let spec = dbflux_core::VisualMutationSpec {
        from: TableRef::with_schema("public", "users"),
        filter: None,
        kind,
    };
    let opts = crate::data_grid_panel::mutation_executor::MutationExecOptions::single_transaction();
    window.update(|window, cx| {
        panel.update(cx, |panel, cx| {
            panel.on_mutation_run_requested(spec, opts, Some(0), window, cx)
        });
    });
    window.run_until_parked();
}

fn nothing_pending(window: &mut VisualTestContext, panel: &gpui::Entity<DataGridPanel>) -> bool {
    window.update(|_, cx| {
        let panel = panel.read(cx);
        panel.pending_mutation_exec.is_none() && panel.pending.mutation_modal.is_none()
    })
}

fn confirmation_is_pending(
    window: &mut VisualTestContext,
    panel: &gpui::Entity<DataGridPanel>,
) -> bool {
    window.update(|_, cx| panel.read(cx).pending_mutation_exec.is_some())
}

fn last_toast(window: &mut VisualTestContext) -> Option<String> {
    window.update(|_, cx| cx.global::<ToastGlobal>().host.read(cx).last_toast_title())
}

fn showed(window: &mut VisualTestContext, key: &str) -> bool {
    let title = match key {
        "environment_safety.queued" => dbflux_i18n::t!("environment_safety.queued_title"),
        "environment_safety.warning" => dbflux_i18n::t!(
            "environment_safety.warning_title",
            rule = dbflux_ui_base::environment_gate::rule_label(EnvironmentRule::WarnOnly)
        ),
        _ => dbflux_i18n::t!("environment_safety.not_run_title"),
    };
    last_toast(window) == Some(title.to_string())
}

#[gpui::test]
fn a_read_only_environment_refuses_a_visual_mutation(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::ReadOnly,
        |window, _, panel, executions| {
            request(window, panel, true);

            assert!(nothing_pending(window, panel), "no confirmation is asked");
            assert_eq!(
                executions.stats().executed_requests.len(),
                0,
                "nothing reaches the connection"
            );
            assert!(showed(window, "environment_safety.refused_read_only"));
        },
    );
}

#[gpui::test]
fn a_destructive_block_refuses_a_visual_delete(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::BlockDestructive,
        |window, _, panel, executions| {
            request(window, panel, true);

            assert!(nothing_pending(window, panel));
            assert_eq!(executions.stats().executed_requests.len(), 0);
            assert!(showed(window, "environment_safety.refused_destructive"));
        },
    );
}

#[gpui::test]
fn a_destructive_block_lets_a_visual_update_ask_for_confirmation(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::BlockDestructive,
        |window, _, panel, _| {
            request(window, panel, false);

            assert!(confirmation_is_pending(window, panel));
        },
    );
}

/// Lets the background run of a confirmed mutation reach the connection.
fn wait_for_mutation(window: &mut VisualTestContext, executions: &Executions) {
    for _ in 0..200 {
        window.run_until_parked();
        if mutations_run(executions) > 0 {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Statements that changed data: the confirmation's sample-row preview is a
/// SELECT and the transaction's BEGIN and COMMIT are not data changes.
fn mutations_run(executions: &Executions) -> usize {
    executions
        .stats()
        .executed_requests
        .iter()
        .filter(|request| {
            let sql = request.sql.trim_start().to_uppercase();
            sql.starts_with("DELETE") || sql.starts_with("UPDATE")
        })
        .count()
}

fn panel_connection_name(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
) -> String {
    window.update(|_, cx| {
        let app = app_state.read(cx);
        let id = *app.connections().keys().next().expect("connection");
        dbflux_ui_base::environment_gate::connection_name(app, id).expect("a saved name")
    })
}

fn confirm(window: &mut VisualTestContext, panel: &gpui::Entity<DataGridPanel>, confirmed: bool) {
    let outcome = if confirmed {
        MutationConfirmOutcome::Confirmed
    } else {
        MutationConfirmOutcome::Cancelled
    };
    window.update(|window, cx| {
        panel.update(cx, |panel, cx| {
            panel.handle_mutation_confirm_outcome(outcome, window, cx)
        });
    });
    window.run_until_parked();
}

#[gpui::test]
fn a_typed_confirmation_environment_asks_for_the_connection_name_on_a_visual_mutation(
    cx: &mut TestAppContext,
) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, app_state, panel, executions| {
            request(window, panel, false);

            assert!(confirmation_is_pending(window, panel));
            assert_eq!(mutations_run(executions), 0);
            let asked = window.update(|_, cx| {
                panel
                    .read(cx)
                    .pending_mutation_exec
                    .as_ref()
                    .and_then(|pending| pending.typed_connection_name.clone())
            });
            assert_eq!(asked, Some(panel_connection_name(window, app_state)));
        },
    );
}

#[gpui::test]
fn a_typed_visual_mutation_asks_for_the_name_even_for_a_delete(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, _, panel, _| {
            request(window, panel, true);

            assert!(confirmation_is_pending(window, panel));
        },
    );
}

#[gpui::test]
fn cancelling_the_typed_confirmation_runs_nothing(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, _, panel, executions| {
            request(window, panel, false);

            confirm(window, panel, false);

            assert!(nothing_pending(window, panel));
            assert_eq!(mutations_run(executions), 0);
        },
    );
}

/// Types `text` into the open typed dialog and confirms it, as a person does.
fn type_and_confirm(
    window: &mut VisualTestContext,
    panel: &gpui::Entity<DataGridPanel>,
    text: &str,
) {
    window.simulate_input(text);
    window.update(|_, cx| {
        let hard = panel
            .read(cx)
            .mutation_confirm
            .mutation_confirm_hard
            .clone();
        hard.update(cx, |modal, cx| modal.confirm(cx));
    });
    window.run_until_parked();
}

#[gpui::test]
fn the_typed_dialog_of_a_visual_mutation_shows_the_environment_tag_and_rule(
    cx: &mut TestAppContext,
) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, _, panel, _| {
            request(window, panel, false);
            window.update(|window, _| window.refresh());
            window.run_until_parked();

            assert!(
                window
                    .debug_bounds("mutation-hard-environment-tag")
                    .is_some(),
                "the tag is drawn in the dialog"
            );
            assert!(
                window
                    .debug_bounds("mutation-hard-environment-rule")
                    .is_some()
            );
            assert!(confirmation_is_pending(window, panel));
        },
    );
}

#[gpui::test]
fn a_plain_confirmation_of_a_typed_visual_mutation_is_refused(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, _, panel, executions| {
            request(window, panel, false);

            confirm(window, panel, true);

            assert_eq!(mutations_run(executions), 0, "nothing was typed");
            assert!(showed(window, "environment_safety.confirmation_missing"));
        },
    );
}

#[gpui::test]
fn a_confirmed_typed_visual_mutation_runs_without_asking_again(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, app_state, panel, executions| {
            request(window, panel, false);
            window.update(|window, _| window.refresh());
            window.run_until_parked();

            let name = panel_connection_name(window, app_state);
            type_and_confirm(window, panel, &name);
            wait_for_mutation(window, executions);

            assert!(nothing_pending(window, panel));
            assert_eq!(mutations_run(executions), 1, "the mutation ran once");
            assert!(
                !showed(window, "environment_safety.confirmation_missing"),
                "the last gate accepted the confirmation"
            );
        },
    );
}

#[gpui::test]
fn the_last_gate_refuses_a_typed_visual_mutation_that_was_never_confirmed(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::None,
        |window, app_state, panel, executions| {
            request(window, panel, false);
            assert!(confirmation_is_pending(window, panel));
            window.update(|_, cx| {
                app_state.update(cx, |app, _| {
                    app.set_environment_catalog(catalog_with(EnvironmentRule::TypedConfirmation));
                })
            });

            confirm(window, panel, true);

            assert_eq!(mutations_run(executions), 0, "the run never starts");
            assert!(showed(window, "environment_safety.confirmation_missing"));
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn an_approval_environment_queues_a_visual_mutation(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, executions| {
            request(window, panel, false);

            assert!(nothing_pending(window, panel));
            assert_eq!(executions.stats().executed_requests.len(), 0);
            let queued = window.update(|_, cx| {
                app_state
                    .read(cx)
                    .list_mcp_pending_executions()
                    .expect("pending executions")
            });
            assert_eq!(queued.len(), 1);
            assert!(showed(window, "environment_safety.queued"));
        },
    );
}

#[cfg(not(feature = "mcp"))]
#[gpui::test]
fn an_approval_environment_refuses_a_visual_mutation_without_mcp(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, _, panel, executions| {
            request(window, panel, false);

            assert!(nothing_pending(window, panel));
            assert_eq!(executions.stats().executed_requests.len(), 0);
            assert!(showed(window, "environment_safety.approval_requires_mcp"));
        },
    );
}

#[gpui::test]
fn a_warn_only_environment_warns_and_asks_for_confirmation(cx: &mut TestAppContext) {
    with_panel(cx, EnvironmentRule::WarnOnly, |window, _, panel, _| {
        request(window, panel, false);

        assert!(confirmation_is_pending(window, panel));
        assert!(showed(window, "environment_safety.warning"));
    });
}

#[gpui::test]
fn an_environment_without_a_rule_asks_for_confirmation_as_before(cx: &mut TestAppContext) {
    with_panel(cx, EnvironmentRule::None, |window, _, panel, _| {
        request(window, panel, true);

        assert!(confirmation_is_pending(window, panel));
        assert!(!showed(window, "environment_safety.refused_read_only"));
    });
}

#[gpui::test]
fn a_rule_saved_after_the_confirmation_opened_refuses_the_confirmed_run(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::None,
        |window, app_state, panel, executions| {
            request(window, panel, true);
            assert!(confirmation_is_pending(window, panel));
            let before = executions.stats().executed_requests.len();

            window.update(|_, cx| {
                app_state.update(cx, |app, _| {
                    app.set_environment_catalog(catalog_with(EnvironmentRule::ReadOnly));
                })
            });
            window.update(|window, cx| {
                panel.update(cx, |panel, cx| {
                    panel.handle_mutation_confirm_outcome(
                        MutationConfirmOutcome::Confirmed,
                        window,
                        cx,
                    )
                });
            });
            window.run_until_parked();

            assert_eq!(
                executions.stats().executed_requests.len(),
                before,
                "the run never starts"
            );
            assert!(showed(window, "environment_safety.refused_read_only"));
        },
    );
}

#[cfg(feature = "mcp")]
pub(super) fn approve_pending(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
) {
    window.update(|_, cx| {
        app_state.update(cx, |app, _| {
            for item in app.list_mcp_pending_executions().expect("pending") {
                app.approve_mcp_pending_execution(&item.id)
                    .expect("approve");
            }
        })
    });
}

#[cfg(feature = "mcp")]
fn pending_count(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
) -> usize {
    window.update(|_, cx| {
        app_state
            .read(cx)
            .list_mcp_pending_executions()
            .expect("pending")
            .iter()
            .filter(|item| item.status == "pending")
            .count()
    })
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn an_approved_visual_mutation_proceeds_once_then_queues_again(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, _| {
            request(window, panel, false);
            assert!(nothing_pending(window, panel));
            approve_pending(window, app_state);

            request(window, panel, false);
            assert!(
                confirmation_is_pending(window, panel),
                "the approved run goes on"
            );
            window.update(|window, cx| {
                panel.update(cx, |panel, cx| {
                    panel.handle_mutation_confirm_outcome(
                        MutationConfirmOutcome::Confirmed,
                        window,
                        cx,
                    )
                });
            });
            window.run_until_parked();
            assert_eq!(
                pending_count(window, app_state),
                0,
                "confirming the approved run does not queue it again"
            );

            request(window, panel, false);
            assert!(nothing_pending(window, panel), "the approval was consumed");
            assert_eq!(pending_count(window, app_state), 1);
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn an_approved_visual_mutation_is_refused_after_the_rule_tightens(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, executions| {
            request(window, panel, false);
            approve_pending(window, app_state);
            window.update(|_, cx| {
                app_state.update(cx, |app, _| {
                    app.set_environment_catalog(catalog_with(EnvironmentRule::ReadOnly));
                })
            });

            request(window, panel, false);

            assert!(nothing_pending(window, panel));
            assert_eq!(executions.stats().executed_requests.len(), 0);
            assert!(showed(window, "environment_safety.refused_read_only"));
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn a_read_only_environment_refuses_instead_of_queuing_on_an_approval_profile(
    cx: &mut TestAppContext,
) {
    with_panel(
        cx,
        EnvironmentRule::ReadOnly,
        |window, app_state, panel, _| {
            window.update(|_, cx| {
                app_state.update(cx, |app, _| {
                    let profile_id = *app.connections().keys().next().expect("connection");
                    app.connections_mut()
                        .get_mut(&profile_id)
                        .expect("connection")
                        .mutation_policy = dbflux_core::MutationPolicy::ApprovalRequired;
                })
            });

            request(window, panel, false);

            assert_eq!(pending_count(window, app_state), 0, "nothing is queued");
            assert!(showed(window, "environment_safety.refused_read_only"));
        },
    );
}

#[cfg(feature = "mcp")]
fn set_policy(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
    policy: dbflux_core::MutationPolicy,
) {
    window.update(|_, cx| {
        app_state.update(cx, |app, _| {
            let profile_id = *app.connections().keys().next().expect("connection");
            let connected = app
                .connections_mut()
                .get_mut(&profile_id)
                .expect("connection");
            connected.mutation_policy = policy;
            connected.read_only_reason = Some(dbflux_core::ReadOnlyReason::ProfileSetting);
        })
    });
}

#[cfg(feature = "mcp")]
pub(super) fn approved_count(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
) -> usize {
    window.update(|_, cx| app_state.read(cx).unused_environment_approvals())
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn read_only_profile_queues_nothing_under_an_approval_environment(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, _| {
            set_policy(window, app_state, dbflux_core::MutationPolicy::ReadOnly);

            request(window, panel, false);

            assert_eq!(pending_count(window, app_state), 0);
            assert_eq!(
                last_toast(window),
                Some(crate::labels::mutation_read_only_error(Some(
                    dbflux_core::ReadOnlyReason::ProfileSetting
                )))
            );
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn read_only_profile_after_approval_keeps_the_approval(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, _| {
            request(window, panel, false);
            approve_pending(window, app_state);
            set_policy(window, app_state, dbflux_core::MutationPolicy::ReadOnly);

            request(window, panel, false);

            assert_eq!(
                approved_count(window, app_state),
                1,
                "the approval is not burned"
            );
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn cancel_after_approved_request_keeps_the_approval(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, _| {
            request(window, panel, false);
            approve_pending(window, app_state);

            request(window, panel, false);
            assert!(confirmation_is_pending(window, panel));
            window.update(|window, cx| {
                panel.update(cx, |panel, cx| {
                    panel.handle_mutation_confirm_outcome(
                        MutationConfirmOutcome::Cancelled,
                        window,
                        cx,
                    )
                });
            });

            assert_eq!(
                approved_count(window, app_state),
                1,
                "cancelling keeps the approval"
            );
        },
    );
}

#[gpui::test]
fn a_refused_visual_mutation_is_audited_with_the_rule_and_the_refusal(cx: &mut TestAppContext) {
    with_panel(cx, EnvironmentRule::ReadOnly, |window, _, panel, _| {
        let ((), events) = dbflux_ui_base::user_error::capture::capture_user_error_events(|| {
            request(window, panel, true);
        });

        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].get("environment").map(String::as_str),
            Some("production")
        );
        assert_eq!(
            events[0].get("environment_rule").map(String::as_str),
            Some("read_only")
        );
        assert_eq!(
            events[0].get("environment_decision").map(String::as_str),
            Some("refuse")
        );
    });
}

// === Inline grid writes: the rule is enforced where the write executes ===

fn connection_id(window: &mut VisualTestContext, app_state: &gpui::Entity<AppStateEntity>) -> Uuid {
    window.update(|_, cx| {
        *app_state
            .read(cx)
            .connections()
            .keys()
            .next()
            .expect("connection")
    })
}

fn load_rows(window: &mut VisualTestContext, panel: &gpui::Entity<DataGridPanel>) {
    window.update(|_, cx| {
        panel.update(cx, |panel, cx| {
            panel.pk_columns = vec!["id".to_string()];
            panel.set_result(
                QueryResult::table(
                    vec![key_column("id", true)],
                    vec![vec![dbflux_core::Value::Int(1)]],
                    None,
                    Duration::ZERO,
                ),
                cx,
            );
        })
    });
}

/// Saves one inserted row: an inline write of class `Write`.
fn insert_row(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
    panel: &gpui::Entity<DataGridPanel>,
) {
    start_insert(window, app_state, panel);
    window.run_until_parked();
}

/// Starts the insert without letting its background write finish.
fn start_insert(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
    panel: &gpui::Entity<DataGridPanel>,
) {
    load_rows(window, panel);
    let profile_id = connection_id(window, app_state);
    window.update(|_, cx| {
        panel.update(cx, |panel, cx| {
            let table_state = panel.grid_table.table_state.clone().expect("a table");
            table_state.update(cx, |state, _| {
                state.edit_buffer_mut().add_pending_insert(vec![
                    dbflux_components::components::data_table::model::CellValue::text("7"),
                ]);
            });
            panel.commit_insert_table(
                profile_id,
                Some("test".to_string()),
                TableRef::with_schema("public", "users"),
                0,
                false,
                cx,
            );
        })
    });
}

/// Deletes the loaded row: an inline write of class `Destructive`.
fn delete_row(
    window: &mut VisualTestContext,
    app_state: &gpui::Entity<AppStateEntity>,
    panel: &gpui::Entity<DataGridPanel>,
) {
    load_rows(window, panel);
    let profile_id = connection_id(window, app_state);
    window.update(|_, cx| {
        panel.update(cx, |panel, cx| {
            let Some((identities, unidentified)) = panel.capture_delete_identities(&[0], cx) else {
                return;
            };
            panel.start_captured_deletes(
                profile_id,
                Some("test".to_string()),
                TableRef::with_schema("public", "users"),
                identities,
                unidentified,
                cx,
            );
        })
    });
    window.run_until_parked();
}

fn writes_reached(executions: &Executions) -> usize {
    executions.stats().crud_ops.len()
}

#[gpui::test]
fn a_read_only_environment_refuses_an_inline_insert(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::ReadOnly,
        |window, app_state, panel, executions| {
            insert_row(window, app_state, panel);

            assert_eq!(writes_reached(executions), 0, "the driver is not reached");
            assert!(showed(window, "environment_safety.refused_read_only"));
        },
    );
}

#[gpui::test]
fn a_destructive_block_refuses_an_inline_delete_but_not_an_insert(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::BlockDestructive,
        |window, app_state, panel, executions| {
            delete_row(window, app_state, panel);
            assert_eq!(writes_reached(executions), 0);
            assert!(showed(window, "environment_safety.refused_destructive"));

            insert_row(window, app_state, panel);
            assert_eq!(writes_reached(executions), 1, "a plain write still runs");
        },
    );
}

#[gpui::test]
fn a_typed_confirmation_environment_refuses_an_inline_delete_that_shows_no_dialog(
    cx: &mut TestAppContext,
) {
    with_panel(
        cx,
        EnvironmentRule::TypedConfirmation,
        |window, app_state, panel, executions| {
            delete_row(window, app_state, panel);

            assert_eq!(writes_reached(executions), 0);
            assert!(showed(window, "environment_safety.confirmation_missing"));
        },
    );
}

#[gpui::test]
fn a_warn_only_environment_warns_and_runs_an_inline_insert(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::WarnOnly,
        |window, app_state, panel, executions| {
            start_insert(window, app_state, panel);
            assert!(showed(window, "environment_safety.warning"));

            window.run_until_parked();
            assert_eq!(writes_reached(executions), 1);
        },
    );
}

#[gpui::test]
fn an_environment_without_a_rule_runs_inline_writes_as_before(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::None,
        |window, app_state, panel, executions| {
            insert_row(window, app_state, panel);
            delete_row(window, app_state, panel);

            assert_eq!(writes_reached(executions), 2);
            assert!(!showed(window, "environment_safety.refused_read_only"));
            assert!(!showed(window, "environment_safety.warning"));
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn an_approved_inline_write_queues_then_runs_once(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, executions| {
            insert_row(window, app_state, panel);
            assert_eq!(writes_reached(executions), 0, "queued, not run");
            assert_eq!(pending_count(window, app_state), 1);
            approve_pending(window, app_state);

            insert_row(window, app_state, panel);
            assert_eq!(writes_reached(executions), 1, "the approval is used");

            insert_row(window, app_state, panel);
            assert_eq!(writes_reached(executions), 1, "it authorizes one run only");
            assert_eq!(pending_count(window, app_state), 1);
        },
    );
}

#[cfg(feature = "mcp")]
#[gpui::test]
fn an_approval_binds_to_the_database_of_the_write(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::RequireApproval,
        |window, app_state, panel, executions| {
            insert_row(window, app_state, panel);
            assert_eq!(pending_count(window, app_state), 1);
            approve_pending(window, app_state);

            // The same insert on another database is a different write: the
            // approval for the first database must not authorize it.
            window.update(|_, cx| {
                panel.update(cx, |panel, _| {
                    if let DataSource::Table { database, .. } = &mut panel.source {
                        *database = Some("other".to_string());
                    }
                })
            });
            insert_row(window, app_state, panel);

            assert_eq!(
                writes_reached(executions),
                0,
                "the approval for one database does not run the write on another"
            );
            assert_eq!(
                pending_count(window, app_state),
                1,
                "the write on the other database queues its own approval"
            );
        },
    );
}

#[gpui::test]
fn a_confirmed_visual_mutation_audits_its_connection_and_environment(cx: &mut TestAppContext) {
    with_panel(
        cx,
        EnvironmentRule::WarnOnly,
        |window, app_state, panel, executions| {
            request(window, panel, true);
            confirm(window, panel, true);
            wait_for_mutation(window, executions);
            window.run_until_parked();

            let profile_id = connection_id(window, app_state);
            let events = window.update(|_, cx| {
                app_state
                    .read(cx)
                    .audit_service()
                    .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
                    .expect("audit query")
            });
            let runs: Vec<_> = events
                .iter()
                .filter(|event| event.action.as_deref() == Some("mutation.run"))
                .collect();

            assert!(!runs.is_empty(), "the mutation.run events persist");
            for event in runs {
                assert_eq!(event.connection_id, Some(profile_id.to_string()));
                assert!(event.driver_id.is_some());
                assert!(
                    event
                        .details_json
                        .as_deref()
                        .is_some_and(|details| details.contains("production")),
                    "the environment is recorded: {:?}",
                    event.details_json
                );
            }
        },
    );
}
