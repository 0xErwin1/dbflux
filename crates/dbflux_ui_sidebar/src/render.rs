use super::render_tree::{RowEntry, TreeRenderParams, render_tree_item};
use super::tree_rows::row_element;
use super::*;
use crate::connection_failure::ConnectionFailure;
use dbflux_components::controls::Button;
use dbflux_components::icons::DriverIconTone;
use dbflux_components::primitives::{Chamfer, ChamferRing, Icon, Kbd, Text};
use dbflux_components::tokens::{ChamferCut, ChromeColors, Fields, HeaderMetrics, ShellMetrics};

/// Section label of the sidebar header for `tab`, tinted while the sidebar
/// has keyboard focus.
fn sidebar_header_label(tab: SidebarTab, focused: bool, tint: Hsla) -> Text {
    let title = match tab {
        SidebarTab::Connections => dbflux_i18n::t!("sidebar.tabs.connections"),
        SidebarTab::Scripts => dbflux_i18n::t!("sidebar.tabs.scripts"),
        SidebarTab::Dashboards => dbflux_i18n::t!("sidebar.tabs.dashboards"),
    };

    let label = Text::label(title).font_size(ShellMetrics::SECTION_LABEL_FONT);

    if focused { label.color(tint) } else { label }
}

impl Sidebar {
    /// Everything the connections tree's rows draw from, read from the
    /// sidebar and app state. Rows take theme colors at render time, so a
    /// theme change does not invalidate these params.
    pub(super) fn connections_tree_params(
        &self,
        sidebar_entity: Entity<Self>,
        cx: &App,
    ) -> TreeRenderParams {
        let state = self.app_state.read(cx);
        let active_id = state.active_connection_id();
        let connections = state.connections().keys().copied().collect::<Vec<_>>();

        let remote_profiles = state.remote_display_profiles();
        let all_profiles = || state.profiles().iter().chain(remote_profiles.iter());

        let profile_icons: HashMap<Uuid, AppIcon> = all_profiles()
            .filter_map(|p| {
                state.drivers().get(&p.driver_id()).map(|driver| {
                    let metadata = driver.metadata();
                    (p.id, AppIcon::for_driver(metadata.icon, metadata.category))
                })
            })
            .collect();

        let profile_icon_tones: HashMap<Uuid, DriverIconTone> = all_profiles()
            .filter_map(|p| {
                state.drivers().get(&p.driver_id()).map(|driver| {
                    let metadata = driver.metadata();
                    (
                        p.id,
                        DriverIconTone::for_driver(metadata.icon, metadata.category),
                    )
                })
            })
            .collect();

        let connect_failures: HashMap<Uuid, SharedString> = all_profiles()
            .filter_map(|profile| {
                state.connect_failure(profile.id).map(|error| {
                    (
                        profile.id,
                        SharedString::from(crate::labels::connect_failed_tooltip_label(error)),
                    )
                })
            })
            .collect();

        let failure_details: HashMap<Uuid, ConnectionFailure> = all_profiles()
            .filter_map(|profile| {
                state.connect_failure(profile.id).map(|error| {
                    let mut failure = ConnectionFailure::from_error(error);
                    // A linked machine reached that host, not this desktop.
                    failure.host_key_review &=
                        !remote_profiles.iter().any(|remote| remote.id == profile.id);
                    (profile.id, failure)
                })
            })
            .collect();

        let connecting: HashSet<Uuid> = all_profiles()
            .map(|profile| profile.id)
            .filter(|profile_id| {
                state.is_task_target_claimed(&dbflux_core::TaskTarget::connection(*profile_id))
            })
            .collect();

        let code_gen_capabilities: HashMap<Uuid, CodeGenCapabilities> = state
            .connections()
            .iter()
            .map(|(profile_id, connected)| {
                (*profile_id, connected.connection.code_gen_capabilities())
            })
            .collect();

        let active_databases = self.active_databases.clone();
        let multi_selection = self.multi_selection.clone();
        let pending_delete = self.pending_delete_item.clone();

        TreeRenderParams {
            connections,
            connect_failures,
            failure_details,
            connecting,
            remote_busy: self.machines.read(cx).remote_busy(),
            code_gen_capabilities,
            active_id,
            profile_icons,
            profile_icon_tones,
            profile_environments: profile_environments(state),
            connection_latencies: measured_latencies(&self.connection_latencies),
            active_databases,
            sidebar_entity: sidebar_entity.clone(),
            multi_selection,
            pending_delete,
            drop_target: self.drop_target.clone(),
            scripts_drop_target: None,
            editing_id: self.editing_id,
            editing_script_path: None,
            rename_input: self.rename_input.clone(),
            gutter_metadata: self.gutter_metadata.clone(),
            key_counts: crate::tree_builder::keyspace_key_counts(state),
            machine_rows: self
                .machines
                .read(cx)
                .rows()
                .into_iter()
                .map(|row| (row.id.clone(), row))
                .collect(),
            hovered_item_id: self.hovered_item_id.clone(),
        }
    }
    /// Header of the active view (AppByzTable): its section label, then the
    /// add menu and the filter buttons.
    fn render_header(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let tint = ChromeColors::tint(cx.theme());
        let sidebar_for_add = cx.entity().clone();
        let add_label = if self.active_tab == SidebarTab::Dashboards {
            dbflux_i18n::t!("sidebar.header.new_dashboard")
        } else {
            dbflux_i18n::t!("sidebar.header.add")
        };
        let sidebar_for_filter = cx.entity().clone();
        let sidebar_for_link = cx.entity().clone();
        let shows_link = self.active_tab == SidebarTab::Connections;

        div()
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(HeaderMetrics::PANEL_GAP)
            .h(ShellMetrics::SIDEBAR_HEADER_HEIGHT)
            .pl(HeaderMetrics::PANEL_PADDING_LEFT)
            .pr(HeaderMetrics::PANEL_PADDING_RIGHT)
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .child(sidebar_header_label(
                        self.active_tab,
                        self.connections_focused,
                        tint,
                    )),
            )
            .child(
                Button::new("sidebar-add", add_label)
                    .icon(AppIcon::Plus)
                    .icon_size(ShellMetrics::SIDEBAR_FILTER_ICON)
                    .icon_only()
                    .tab_stop(false)
                    .on_click(move |_, _, cx| {
                        sidebar_for_add.update(cx, |this, cx| {
                            if this.active_tab == SidebarTab::Dashboards {
                                cx.emit(SidebarEvent::RequestNewDashboard);
                            } else {
                                this.toggle_add_menu(cx);
                            }
                        });
                    }),
            )
            .child(
                Button::new("sidebar-filter", dbflux_i18n::t!("sidebar.header.filter"))
                    .icon(AppIcon::ListFilter)
                    .icon_size(ShellMetrics::SIDEBAR_FILTER_ICON)
                    .icon_only()
                    .tab_stop(false)
                    .on_click(move |_, window, cx| {
                        sidebar_for_filter.update(cx, |this, cx| {
                            this.focus_active_search(window, cx);
                        });
                    }),
            )
            .when(shows_link, |header| {
                header.child(
                    Button::new(
                        "sidebar-link-machine",
                        dbflux_i18n::t!("machines.section.link"),
                    )
                    .icon(AppIcon::Link)
                    .icon_size(ShellMetrics::SIDEBAR_FILTER_ICON)
                    .icon_only()
                    .tab_stop(true)
                    .on_click(move |_, _, cx| {
                        sidebar_for_link.update(cx, |this, cx| {
                            this.machines
                                .update(cx, |_, cx| cx.emit(MachinesPanelEvent::LinkRequested));
                        });
                    }),
                )
            })
    }

    /// The filter field of the active view: a 30 px chamfered field with a
    /// search icon, the frameless input and the `/` keycap that focuses it.
    fn render_filter_field(
        &self,
        input: &Entity<InputState>,
        query_is_empty: bool,
        focused: bool,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let theme = cx.theme();

        let mut shape = Chamfer::new(ChamferCut::CONTROL)
            .fill(theme.background)
            .border(theme.border);

        if focused {
            shape = shape.ring(ChamferRing::focus(ChromeColors::tint(theme)));
        }

        div()
            .flex_shrink_0()
            .px(ShellMetrics::SIDEBAR_FILTER_PADDING_X)
            .pb(ShellMetrics::SIDEBAR_FILTER_PADDING_BOTTOM)
            .child(
                div()
                    .relative()
                    .flex()
                    .items_center()
                    .gap(Fields::GAP)
                    .h(Fields::HEIGHT)
                    .px(Fields::PADDING_X)
                    .text_size(Fields::TEXT)
                    .child(shape)
                    .child(
                        Icon::new(AppIcon::Search)
                            .size(ShellMetrics::SIDEBAR_FILTER_ICON)
                            .color(theme.muted_foreground),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .child(Input::new(input).xsmall().appearance(false).cleanable(true)),
                    )
                    .when(query_is_empty, |field| {
                        field.when_some(
                            dbflux_ui_base::keymap::shortcut_label(
                                dbflux_app::keymap::ContextId::Sidebar,
                                dbflux_app::keymap::Command::FocusSearch,
                            ),
                            |field, label| field.child(Kbd::new(label)),
                        )
                    }),
            )
    }

    fn render_action_bars(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();

        div()
            .flex_shrink_0()
            .when(self.pending_delete_item.is_some(), |el| {
                el.child(
                    div()
                        .px(Spacing::SM)
                        .py(Spacing::XS)
                        .border_b_1()
                        .border_color(theme.border)
                        .bg(theme.danger.opacity(0.15))
                        .flex()
                        .items_center()
                        .justify_center()
                        .child(
                            Text::body(dbflux_i18n::t!("sidebar.confirm.delete_hint"))
                                .font_size(FontSizes::SM),
                        ),
                )
            })
    }

    fn render_connections_content(
        &self,
        sidebar_entity: &Entity<Self>,
        filter_field: AnyElement,
    ) -> impl IntoElement {
        let has_entries = self.visible_entry_count > 0;
        let sidebar_for_root_drop = sidebar_entity.clone();
        let sidebar_for_clear_drop = sidebar_entity.clone();
        let sidebar_for_hover_clear = sidebar_entity.clone();
        let sidebar_for_rows = sidebar_entity.clone();

        div()
            .flex_1()
            .flex()
            .flex_col()
            .overflow_hidden()
            .child(
                div()
                    // Clear row hover when the pointer enters the search bar.
                    // Workaround for GPUI 0.2.2 lacking on_mouse_leave.
                    .on_mouse_move(move |_, _, cx| {
                        sidebar_for_hover_clear.update(cx, |this, cx| {
                            if this.hovered_item_id.is_some() {
                                this.hovered_item_id = None;
                                cx.notify();
                            }
                        });
                    })
                    .child(filter_field),
            )
            .when(has_entries, |el| {
                el.child(
                    div()
                        .flex_1()
                        .overflow_hidden()
                        .on_drop(move |state: &SidebarDragState, _, cx| {
                            sidebar_for_root_drop.update(cx, |this, cx| {
                                this.stop_auto_scroll(cx);
                                this.clear_drop_target(cx);
                                this.clear_drag_hover_folder(cx);
                                this.handle_drop(state, None, cx);
                            });
                        })
                        .on_drag_move::<SidebarDragState>(move |_, _, cx| {
                            sidebar_for_clear_drop.update(cx, |this, cx| {
                                this.stop_auto_scroll(cx);
                                this.clear_drop_target(cx);
                                this.clear_drag_hover_folder(cx);
                            });
                        })
                        .child(Tree::with_rows(
                            &self.tree_state,
                            move |ix, entry, state, _window, cx| {
                                row_element(&sidebar_for_rows, ix, entry, state, cx)
                            },
                        )),
                )
            })
            .when(!has_entries, |el| {
                el.child(
                    div()
                        .flex_1()
                        .flex()
                        .flex_col()
                        .items_center()
                        .justify_center()
                        .gap(Spacing::SM)
                        .px(Spacing::MD)
                        .child(
                            Text::body(dbflux_i18n::t!("sidebar.empty.connections_title"))
                                .muted_foreground(),
                        )
                        .child(
                            Text::body(dbflux_i18n::t!("sidebar.empty.connections_hint"))
                                .muted_foreground(),
                        ),
                )
            })
    }

    fn render_scripts_content(
        &mut self,
        filter_field: AnyElement,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let sidebar_entity = cx.entity().clone();
        let sidebar_for_root_drop = sidebar_entity.clone();
        let sidebar_for_clear_drop = sidebar_entity.clone();

        let has_entries = self
            .app_state
            .read(cx)
            .scripts_directory()
            .map(|d| !d.is_empty())
            .unwrap_or(false);

        let has_search = !self.scripts_search_query.is_empty();

        let tree_params = TreeRenderParams {
            connections: Vec::new(),
            connect_failures: HashMap::new(),
            failure_details: HashMap::new(),
            connecting: HashSet::new(),
            remote_busy: HashMap::new(),
            code_gen_capabilities: HashMap::new(),
            active_id: None,
            profile_icons: HashMap::new(),
            profile_icon_tones: HashMap::new(),
            profile_environments: HashMap::new(),
            connection_latencies: HashMap::new(),
            active_databases: HashMap::new(),
            sidebar_entity: sidebar_entity.clone(),
            multi_selection: self.scripts_multi_selection.clone(),
            pending_delete: self.pending_delete_item.clone(),
            drop_target: None,
            scripts_drop_target: self.scripts_drop_target.clone(),
            editing_id: None,
            editing_script_path: self.editing_script_path.clone(),
            rename_input: self.rename_input.clone(),
            gutter_metadata: self.scripts_gutter_metadata.clone(),
            key_counts: HashMap::new(),
            machine_rows: HashMap::new(),
            hovered_item_id: self.hovered_item_id.clone(),
        };

        div()
            .flex_1()
            .flex()
            .flex_col()
            .overflow_hidden()
            .child(filter_field)
            // Tree or empty state
            .when(has_entries || has_search, |el| {
                el.child(
                    div()
                        .flex_1()
                        .overflow_hidden()
                        .on_drop(move |state: &ScriptsDragState, _, cx| {
                            sidebar_for_root_drop.update(cx, |this, cx| {
                                this.scripts_drop_target = None;
                                this.handle_script_drop_to_root_with_position(state, cx);
                            });
                        })
                        .on_drag_move::<ScriptsDragState>(move |_, _, cx| {
                            sidebar_for_clear_drop.update(cx, |this, cx| {
                                this.scripts_drop_target = None;
                                cx.notify();
                            });
                        })
                        .child(tree(
                            &self.scripts_tree_state,
                            move |ix, entry, selected, _window, cx| {
                                render_tree_item(
                                    &tree_params,
                                    ix,
                                    &RowEntry::from_tree_entry(entry),
                                    selected,
                                    cx,
                                )
                            },
                        )),
                )
            })
            .when(!has_entries && !has_search, |el| {
                el.child(
                    div()
                        .flex_1()
                        .flex()
                        .flex_col()
                        .items_center()
                        .justify_center()
                        .gap(Spacing::SM)
                        .px(Spacing::MD)
                        .child(
                            Text::body(dbflux_i18n::t!("sidebar.empty.scripts_title"))
                                .muted_foreground(),
                        )
                        .child(
                            Text::body(dbflux_i18n::t!("sidebar.empty.scripts_hint"))
                                .muted_foreground(),
                        ),
                )
            })
    }
}

impl Render for Sidebar {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        dbflux_ui_base::toast::flush_pending_toast(self.pending_toast.take(), window, cx);

        if let Some(item_id) = self.pending_rename_item.take() {
            self.start_rename(&item_id, window, cx);
        }

        if let Some(item_id) = self.pending_child_picker_item.take() {
            self.open_child_picker_modal(&item_id, window, cx);
        }

        let (search_input, query_is_empty) = match self.active_tab {
            SidebarTab::Connections => (
                self.connections_search_input.clone(),
                self.connections_search_query.is_empty(),
            ),
            SidebarTab::Scripts => (
                self.scripts_search_input.clone(),
                self.scripts_search_query.is_empty(),
            ),
            SidebarTab::Dashboards => (
                self.dashboards_search_input.clone(),
                self.dashboards_search_query.is_empty(),
            ),
        };
        let search_focused = search_input.read(cx).focus_handle(cx).is_focused(window);
        let filter_field = self
            .render_filter_field(&search_input, query_is_empty, search_focused, cx)
            .into_any_element();

        let sidebar_entity = cx.entity().clone();
        let active_tab = self.active_tab;

        let sidebar_for_footer_hover = sidebar_entity.clone();
        let sidebar_for_header_hover = sidebar_entity.clone();

        let content = match active_tab {
            SidebarTab::Connections => self
                .render_connections_content(&sidebar_entity, filter_field)
                .into_any_element(),
            SidebarTab::Scripts => self
                .render_scripts_content(filter_field, cx)
                .into_any_element(),
            SidebarTab::Dashboards => div()
                .size_full()
                .key_context(dbflux_components::key_contexts::DASHBOARDS_PANEL)
                .child(self.render_dashboards_content(filter_field, cx))
                .into_any_element(),
        };

        // No right border here — the outer `SidebarDock` already paints
        // `border_r_1`. A second border on this inner container produced the
        // visible double-line between the sidebar and the workspace.
        let mut key_context = gpui::KeyContext::default();
        key_context.add(dbflux_components::key_contexts::SIDEBAR_PANEL);
        key_context.set(
            "tab",
            match active_tab {
                SidebarTab::Connections => "connections",
                SidebarTab::Scripts => "scripts",
                SidebarTab::Dashboards => "dashboards",
            },
        );

        div()
            .relative()
            .flex()
            .flex_col()
            .size_full()
            .key_context(key_context)
            .child(
                // Header: clear row hover when mouse enters this region.
                div()
                    .on_mouse_move(move |_, _, cx| {
                        sidebar_for_header_hover.update(cx, |this, cx| {
                            if this.hovered_item_id.is_some() {
                                this.hovered_item_id = None;
                                cx.notify();
                            }
                        });
                    })
                    .child(self.render_header(cx)),
            )
            .child(self.render_action_bars(cx))
            .child(content)
            .child(
                // Footer: clear row hover when mouse enters this region.
                div()
                    .on_mouse_move(move |_, _, cx| {
                        sidebar_for_footer_hover.update(cx, |this, cx| {
                            if this.hovered_item_id.is_some() {
                                this.hovered_item_id = None;
                                cx.notify();
                            }
                        });
                    })
                    .child(self.render_footer(cx)),
            )
            .when(self.add_menu_open, |el| el.child(self.render_add_menu(cx)))
    }
}

/// The latencies the tree shows: the probes that succeeded.
fn measured_latencies(
    latencies: &HashMap<Uuid, Option<std::time::Duration>>,
) -> HashMap<Uuid, std::time::Duration> {
    latencies
        .iter()
        .filter_map(|(profile_id, latency)| latency.map(|latency| (*profile_id, latency)))
        .collect()
}

/// The environment definition of each profile that has one the catalog knows.
pub(crate) fn profile_environments(
    state: &dbflux_app::AppState,
) -> HashMap<Uuid, dbflux_core::EnvironmentDefinition> {
    let remote_profiles = state.remote_display_profiles();
    state
        .profiles()
        .iter()
        .chain(remote_profiles.iter())
        .filter_map(|profile| {
            let definition = state
                .environment_catalog()
                .definition(profile.environment_ref()?)?;
            Some((profile.id, definition.clone()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{measured_latencies, sidebar_header_label};
    use crate::Sidebar;
    use crate::SidebarTab;
    use dbflux_components::primitives::TextVariant;
    use dbflux_components::tokens::ShellMetrics;
    use std::collections::HashMap;
    use uuid::Uuid;

    #[test]
    fn header_label_names_the_active_view_as_a_section_label() {
        let connections =
            sidebar_header_label(SidebarTab::Connections, false, gpui::red()).inspect();
        let scripts = sidebar_header_label(SidebarTab::Scripts, false, gpui::red()).inspect();
        let dashboards = sidebar_header_label(SidebarTab::Dashboards, false, gpui::red()).inspect();

        for inspection in [connections, scripts, dashboards] {
            assert_eq!(inspection.variant, TextVariant::Label);
            assert_eq!(
                inspection.size_override,
                Some(ShellMetrics::SECTION_LABEL_FONT.into())
            );
            assert!(inspection.uses_role_default_color);
        }
    }

    #[test]
    fn header_label_takes_the_tint_while_the_sidebar_has_focus() {
        let focused = sidebar_header_label(SidebarTab::Connections, true, gpui::red()).inspect();

        assert!(focused.has_custom_color_override);
    }

    const TREE_ROWS: usize = 500;

    /// Indexes of the tree rows the frame draws (`entries.<index>` nodes).
    ///
    /// A node's `id()` is its own element ID only while that ID is unique in the
    /// frame, so a row's `id()` is the bare index here and `entries.<index>` only
    /// when another element repeats it. The element path always ends in
    /// `entries.<index>` for the row itself.
    fn drawn_row_indexes(frame: &gpui::AccessibilityFrame) -> Vec<usize> {
        let mut indexes: Vec<usize> = frame
            .nodes()
            .filter_map(|(_, node)| node.path().rsplit_once(".entries.")?.1.parse().ok())
            .collect();
        indexes.sort_unstable();
        indexes.dedup();
        indexes
    }

    fn sidebar_with_many_rows(
        cx: &mut gpui::TestAppContext,
    ) -> (gpui::Entity<Sidebar>, &mut gpui::VisualTestContext) {
        use crate::table_loading::object_tree_adapter_tests::test_app_state;

        let state = test_app_state(cx);
        state.update(cx, |state, _| {
            for index in 0..TREE_ROWS {
                let profile = dbflux_core::ConnectionProfile::new(
                    format!("profile-{index:03}"),
                    dbflux_core::DbConfig::default_postgres(),
                );
                state.connection_tree_mut().add_node(
                    dbflux_core::ConnectionTreeNode::new_connection_ref(
                        profile.id,
                        None,
                        index as i32,
                    ),
                );
                state.profiles_mut().push(profile);
            }
        });

        cx.add_window_view(|window, cx| Sidebar::new(state.clone(), window, cx))
    }

    /// Guard for S10: the tree is a `uniform_list`, so a tall tree draws one
    /// window of rows, not all of them.
    #[gpui::test]
    async fn a_tall_tree_draws_only_a_windows_worth_of_rows(cx: &mut gpui::TestAppContext) {
        use dbflux_components::accessibility::FrameCapture;

        let (_sidebar, cx) = sidebar_with_many_rows(cx);
        let capture = FrameCapture::observe(cx);
        let drawn = drawn_row_indexes(&capture.frame(cx));

        assert!(!drawn.is_empty(), "the tree draws its first rows");
        assert_eq!(drawn.first(), Some(&0));
        assert!(
            drawn.len() < TREE_ROWS / 5,
            "drew {} of {TREE_ROWS} rows",
            drawn.len()
        );
    }

    #[gpui::test]
    async fn selecting_the_last_row_scrolls_it_into_view(cx: &mut gpui::TestAppContext) {
        use dbflux_components::accessibility::FrameCapture;

        let (sidebar, cx) = sidebar_with_many_rows(cx);
        let capture = FrameCapture::observe(cx);
        assert!(!drawn_row_indexes(&capture.frame(cx)).contains(&(TREE_ROWS - 1)));

        sidebar.update(cx, |sidebar, cx| sidebar.select_last(cx));
        let drawn = drawn_row_indexes(&capture.frame(cx));

        assert!(
            drawn.contains(&(TREE_ROWS - 1)),
            "the selected row is drawn after the scroll"
        );
        assert!(
            drawn.len() < TREE_ROWS / 5,
            "drew {} of {TREE_ROWS} rows",
            drawn.len()
        );
    }

    #[test]
    fn only_answered_latency_probes_reach_the_tree() {
        use std::time::Duration;

        let answered = Uuid::new_v4();
        let failed = Uuid::new_v4();

        let latencies = HashMap::from([(answered, Some(Duration::from_millis(4))), (failed, None)]);

        let shown = measured_latencies(&latencies);

        assert_eq!(shown.get(&answered), Some(&Duration::from_millis(4)));
        assert!(!shown.contains_key(&failed));
    }
}
