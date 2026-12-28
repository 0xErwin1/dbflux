mod about_section;
mod appearance_section;
mod audit_section;
mod auth_profiles_section;
mod drivers;
mod drivers_section;
mod environments_section;
mod form_nav;
mod form_section;
mod general;
mod general_section;
mod hooks;
mod hooks_section;
mod keybindings;
mod keybindings_section;
#[cfg(test)]
mod keyboard_tests;
pub(crate) mod layout;
mod lifecycle;
mod open_window;

#[cfg(feature = "mcp")]
mod mcp_section;

mod proxies;
mod proxies_section;
mod render;
mod rpc_services;
mod section_trait;
mod services_section;
mod sidebar_nav;
mod snippets_section;
mod ssh_tunnels;
mod ssh_tunnels_section;
mod sync_section;
mod updates_section;

use crate::connection_manager::{
    ExportBundleModal, ExportTarget, ImportConnectionsPanel, ImportConnectionsPanelEvent,
};
use about_section::AboutSection;
use audit_section::AuditSection;
use auth_profiles_section::AuthProfilesSection;
use dbflux_components::components::tree_nav::TreeNav;
use dbflux_components::modals::{ConfirmOutcome, ModalConfirm};
use dbflux_ui_base::AppStateEntity;
use drivers_section::DriversSection;
use environments_section::EnvironmentsSection;
use general_section::{GeneralPage, GeneralSection};
use gpui::prelude::*;
use gpui::*;
use hooks_section::HooksSection;
use keybindings_section::KeybindingsSection;

#[cfg(feature = "mcp")]
use mcp_section::{McpSection, McpSectionVariant};

use proxies_section::ProxiesSection;
use services_section::ServicesSection;
use snippets_section::SnippetsSection;
use ssh_tunnels_section::SshTunnelsSection;
use sync_section::SyncSection;
use updates_section::UpdatesSection;

pub use self::open_window::{
    open_or_focus_settings, open_settings_at_ssh_host_keys, open_settings_at_sync,
};
pub use self::section_trait::{SettingsSection, SettingsSectionId};

const SETTINGS_SIDEBAR_DEFAULT_WIDTH: Pixels = crate::tokens::SettingsMetrics::NAV_WIDTH;
const SETTINGS_SIDEBAR_MIN_WIDTH: Pixels = px(180.0);
const SETTINGS_SIDEBAR_MAX_WIDTH: Pixels = px(420.0);

/// The navigation's default width at the current interface size: its labels
/// and search field grow with the interface font, so the default width grows
/// with them.
fn scaled_default_sidebar_width(cx: &App) -> Pixels {
    (SETTINGS_SIDEBAR_DEFAULT_WIDTH * dbflux_components::fonts::ui_scale(cx))
        .clamp(SETTINGS_SIDEBAR_MIN_WIDTH, SETTINGS_SIDEBAR_MAX_WIDTH)
}
/// The desk gap between the navigation and content islands doubles as the
/// resize grip of the navigation.
const SETTINGS_SIDEBAR_GRIP_WIDTH: Pixels = dbflux_components::tokens::IslandMetrics::GAP;

#[derive(Clone, Copy, PartialEq, Eq)]
enum SettingsFocus {
    Sidebar,
    Content,
}

enum ActiveSettingsSection {
    About(Entity<AboutSection>),
    Audit(Entity<AuditSection>),
    AuthProfiles(Entity<AuthProfilesSection>),
    Drivers(Entity<DriversSection>),
    Environments(Entity<EnvironmentsSection>),
    General(Entity<GeneralSection>),
    /// The Appearance page shares the General page's entity type: both edit
    /// the same stored general settings, each showing its own fields.
    Appearance(Entity<GeneralSection>),
    Hooks(Entity<HooksSection>),
    Keybindings(Entity<KeybindingsSection>),
    #[cfg(feature = "mcp")]
    McpClients(Entity<McpSection>),
    #[cfg(feature = "mcp")]
    McpRoles(Entity<McpSection>),
    #[cfg(feature = "mcp")]
    McpPolicies(Entity<McpSection>),
    Proxies(Entity<ProxiesSection>),
    Services(Entity<ServicesSection>),
    Snippets(Entity<SnippetsSection>),
    Sync(Entity<SyncSection>),
    SshTunnels(Entity<SshTunnelsSection>),
    Updates(Entity<UpdatesSection>),
}

/// Keycap of the settings window's Save shortcut, from the keymap; `None`
/// when the user removed it.
pub(crate) fn save_shortcut() -> Option<SharedString> {
    dbflux_ui_base::keymap::shortcut_label(
        dbflux_app::keymap::ContextId::Settings,
        dbflux_app::keymap::Command::SaveQuery,
    )
}

/// Keycap of the settings window's Close shortcut, from the keymap.
pub(crate) fn close_shortcut() -> Option<SharedString> {
    dbflux_ui_base::keymap::shortcut_label(
        dbflux_app::keymap::ContextId::Settings,
        dbflux_app::keymap::Command::CloseWindow,
    )
}

impl ActiveSettingsSection {
    fn as_view(&self) -> AnyView {
        match self {
            Self::About(section) => AnyView::from(section.clone()),
            Self::Audit(section) => AnyView::from(section.clone()),
            Self::AuthProfiles(section) => AnyView::from(section.clone()),
            Self::Drivers(section) => AnyView::from(section.clone()),
            Self::General(section) | Self::Appearance(section) => AnyView::from(section.clone()),
            Self::Hooks(section) => AnyView::from(section.clone()),
            Self::Keybindings(section) => AnyView::from(section.clone()),
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                AnyView::from(section.clone())
            }
            Self::Proxies(section) => AnyView::from(section.clone()),
            Self::Services(section) => AnyView::from(section.clone()),
            Self::Snippets(section) => AnyView::from(section.clone()),
            Self::Sync(section) => AnyView::from(section.clone()),
            Self::Environments(section) => AnyView::from(section.clone()),
            Self::SshTunnels(section) => AnyView::from(section.clone()),
            Self::Updates(section) => AnyView::from(section.clone()),
        }
    }

    fn handle_key_event(
        &self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<SettingsCoordinator>,
    ) {
        match self {
            Self::About(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Audit(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::AuthProfiles(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Drivers(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::General(section) | Self::Appearance(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Hooks(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Keybindings(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Proxies(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Services(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Snippets(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Sync(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Environments(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::SshTunnels(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
            Self::Updates(section) => {
                section.update(cx, |section, cx| {
                    section.handle_key_event(event, window, cx)
                });
            }
        }
    }

    /// A dialog of the section that covers the whole window and takes its
    /// keys.
    fn overlay(&self, cx: &App) -> Option<AnyView> {
        match self {
            Self::Sync(section) => section.read(cx).overlay(cx),
            _ => None,
        }
    }

    fn focus_in(&self, window: &mut Window, cx: &mut Context<SettingsCoordinator>) {
        match self {
            Self::About(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Audit(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::AuthProfiles(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Drivers(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::General(section) | Self::Appearance(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Hooks(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Keybindings(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Proxies(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Services(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Snippets(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Sync(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Environments(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::SshTunnels(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
            Self::Updates(section) => {
                section.update(cx, |section, cx| section.focus_in(window, cx));
            }
        }
    }

    fn focus_out(&self, window: &mut Window, cx: &mut Context<SettingsCoordinator>) {
        match self {
            Self::About(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Audit(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::AuthProfiles(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Drivers(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::General(section) | Self::Appearance(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Hooks(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Keybindings(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Proxies(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Services(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Snippets(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Sync(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Environments(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::SshTunnels(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
            Self::Updates(section) => {
                section.update(cx, |section, cx| section.focus_out(window, cx));
            }
        }
    }

    fn is_dirty(&self, cx: &App) -> bool {
        match self {
            Self::About(section) => section.read(cx).is_dirty(cx),
            Self::Audit(section) => section.read(cx).is_dirty(cx),
            Self::AuthProfiles(section) => section.read(cx).is_dirty(cx),
            Self::Drivers(section) => section.read(cx).is_dirty(cx),
            Self::General(section) | Self::Appearance(section) => section.read(cx).is_dirty(cx),
            Self::Hooks(section) => section.read(cx).is_dirty(cx),
            Self::Keybindings(section) => section.read(cx).is_dirty(cx),
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.read(cx).is_dirty(cx)
            }
            Self::Proxies(section) => section.read(cx).is_dirty(cx),
            Self::Services(section) => section.read(cx).is_dirty(cx),
            Self::Snippets(section) => section.read(cx).is_dirty(cx),
            Self::Sync(section) => section.read(cx).is_dirty(cx),
            Self::Environments(section) => section.read(cx).is_dirty(cx),
            Self::SshTunnels(section) => section.read(cx).is_dirty(cx),
            Self::Updates(section) => section.read(cx).is_dirty(cx),
        }
    }

    fn render_footer_actions(
        &self,
        window: &mut Window,
        cx: &mut Context<SettingsCoordinator>,
    ) -> Option<AnyElement> {
        match self {
            Self::About(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Audit(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::AuthProfiles(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Drivers(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::General(section) | Self::Appearance(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Hooks(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Keybindings(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Proxies(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Services(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Snippets(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Sync(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Environments(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::SshTunnels(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
            Self::Updates(section) => {
                section.update(cx, |section, cx| section.render_footer_actions(window, cx))
            }
        }
    }

    fn unsaved_change_count(&self, cx: &App) -> usize {
        match self {
            Self::About(section) => section.read(cx).unsaved_change_count(cx),
            Self::Audit(section) => section.read(cx).unsaved_change_count(cx),
            Self::AuthProfiles(section) => section.read(cx).unsaved_change_count(cx),
            Self::Drivers(section) => section.read(cx).unsaved_change_count(cx),
            Self::General(section) | Self::Appearance(section) => {
                section.read(cx).unsaved_change_count(cx)
            }
            Self::Hooks(section) => section.read(cx).unsaved_change_count(cx),
            Self::Keybindings(section) => section.read(cx).unsaved_change_count(cx),
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.read(cx).unsaved_change_count(cx)
            }
            Self::Proxies(section) => section.read(cx).unsaved_change_count(cx),
            Self::Services(section) => section.read(cx).unsaved_change_count(cx),
            Self::Snippets(section) => section.read(cx).unsaved_change_count(cx),
            Self::Sync(section) => section.read(cx).unsaved_change_count(cx),
            Self::Environments(section) => section.read(cx).unsaved_change_count(cx),
            Self::SshTunnels(section) => section.read(cx).unsaved_change_count(cx),
            Self::Updates(section) => section.read(cx).unsaved_change_count(cx),
        }
    }

    fn render_footer_leading_actions(
        &self,
        window: &mut Window,
        cx: &mut Context<SettingsCoordinator>,
    ) -> Option<AnyElement> {
        match self {
            Self::About(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Audit(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::AuthProfiles(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Drivers(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::General(section) | Self::Appearance(section) => section
                .update(cx, |section, cx| {
                    section.render_footer_leading_actions(window, cx)
                }),
            Self::Hooks(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Keybindings(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.update(cx, |section, cx| {
                    section.render_footer_leading_actions(window, cx)
                })
            }
            Self::Proxies(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Services(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Snippets(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Sync(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Environments(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::SshTunnels(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
            Self::Updates(section) => section.update(cx, |section, cx| {
                section.render_footer_leading_actions(window, cx)
            }),
        }
    }

    fn save_from_shortcut(&self, window: &mut Window, cx: &mut Context<SettingsCoordinator>) {
        match self {
            Self::About(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Audit(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::AuthProfiles(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Drivers(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::General(section) | Self::Appearance(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Hooks(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Keybindings(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            #[cfg(feature = "mcp")]
            Self::McpClients(section) | Self::McpRoles(section) | Self::McpPolicies(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Proxies(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Services(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Snippets(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Sync(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Environments(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::SshTunnels(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
            Self::Updates(section) => {
                section.update(cx, |section, cx| section.save_from_shortcut(window, cx));
            }
        }
    }
}

#[cfg(test)]
impl SettingsCoordinator {
    /// The section the window shows, for tests outside this module.
    pub(crate) fn shown_section(&self) -> SettingsSectionId {
        self.active_section
    }

    /// The recorded host keys' search text and whether the arrival note
    /// shows, when the SSH tunnels page is the active one.
    pub(crate) fn ssh_host_key_filter(&self, cx: &App) -> Option<(String, bool)> {
        match &self.active_section_entity {
            ActiveSettingsSection::SshTunnels(section) => {
                let section = section.read(cx);
                Some((
                    section.host_key_query.clone(),
                    section.host_key_arrival_visible(),
                ))
            }
            _ => None,
        }
    }
}

pub struct SettingsCoordinator {
    app_state: Entity<AppStateEntity>,
    sidebar_tree: TreeNav,
    /// Search field above the navigation; its text filters the tree.
    nav_search: Entity<dbflux_components::controls::InputState>,
    focus_area: SettingsFocus,
    focus_handle: FocusHandle,
    active_section: SettingsSectionId,
    /// Sync is not published: its section is listed only where the application
    /// started it.
    with_sync: bool,
    active_section_entity: ActiveSettingsSection,
    active_section_view: AnyView,
    pending_section_confirm: Option<SettingsSectionId>,
    /// The next SSH tunnels page scrolls to its recorded host keys: set by
    /// the Open Settings action of the Connection Manager's changed-key
    /// banner, taken once that page is the active one.
    pending_reveal_ssh_host_keys: bool,
    /// The `host:port` the pending reveal pre-sets the recorded host keys'
    /// search field to; the keys of the changed-key warning's host.
    pending_ssh_host_key_filter: Option<String>,
    /// Shared confirmation modal; currently hosts the section-switch discard
    /// confirmation rendered by `render`.
    section_confirm: Entity<ModalConfirm>,
    /// Outcome of `section_confirm`, drained in `render` where a `Window` is
    /// available (the subscription that records it has none).
    pending_section_confirm_resolution: Option<ConfirmOutcome>,
    pending_focus_return: bool,
    sidebar_width: Pixels,
    /// Set once the user drags the navigation; until then its width follows
    /// the default width at the current interface size.
    sidebar_user_resized: bool,
    sidebar_is_resizing: bool,
    sidebar_resize_start_x: Option<Pixels>,
    sidebar_resize_start_width: Option<Pixels>,
    /// Shared export modal and import wizard overlays for standalone profile
    /// portability, opened from the SSH / proxy / auth profile sections.
    export_modal: Entity<ExportBundleModal>,
    import_panel: Entity<ImportConnectionsPanel>,
    import_visible: bool,
    /// Deferred opens drained in `render`, where a `Window` is available (the
    /// section-event subscriptions that set them have no window in scope).
    pending_export_target: Option<ExportTarget>,
    pending_import_open: bool,
    _subscriptions: Vec<Subscription>,
    _portability_subscriptions: Vec<Subscription>,
}

pub type SettingsWindow = SettingsCoordinator;

pub struct DismissEvent;

impl EventEmitter<DismissEvent> for SettingsCoordinator {}

#[derive(Clone, Debug)]
pub enum SettingsEvent {
    OpenScript {
        path: std::path::PathBuf,
    },
    /// An auth-provider login flow produced a URL to open in the login modal.
    ///
    /// Fields: `(provider_name, profile_name, url)`.
    OpenLoginModal {
        provider_name: String,
        profile_name: String,
        url: Option<String>,
    },
}

impl EventEmitter<SettingsEvent> for SettingsCoordinator {}
