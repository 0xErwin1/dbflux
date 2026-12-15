use super::SshFormNav;
use crate::settings::form_section::FormSection;
use crate::settings::ssh_tunnels_section::SshFocus;
use crate::settings::ssh_tunnels_section::SshFormField;
use crate::settings::ssh_tunnels_section::{SshTestStatus, SshTunnelsSection};
use crate::ssh_host_key_banner::HostKeyRefusal;
use crate::ssh_host_picker::load_ssh_hosts;
use crate::ssh_shared::SshAuthSelection;
use dbflux_core::{SshAuthMethod, SshTunnelConfig, SshTunnelProfile};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_ui_base::AppStateChanged;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use dbflux_ui_base::keymap::init_keymap;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use gpui::{
    AppContext as _, Bounds, Entity, KeyDownEvent, Keystroke, Pixels, TestAppContext,
    VisualTestContext, px,
};
use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use uuid::Uuid;

/// A throwaway SSH config directory. Never the real home (S7).
struct SshConfigFixture(PathBuf);

impl SshConfigFixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "dbflux-ssh-tunnels-{name}-{}-{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).expect("create fixture dir");
        Self(dir)
    }

    fn write_config(&self, text: &str) {
        std::fs::write(self.0.join("config"), text).expect("write fixture config");
    }

    /// The config directory and the home the resolver expands against:
    /// both inside the fixture, so `~` never reaches the real home (S7).
    fn paths(&self) -> (PathBuf, PathBuf) {
        (self.0.clone(), self.0.join("home"))
    }
}

impl Drop for SshConfigFixture {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("fixture cleanup failed: {error}");
        }
    }
}

/// A settings SSH section with its app state, in a real window. The
/// body receives the app state, the section and the window.
pub(super) fn with_ssh_section_harness<T>(
    cx: &mut TestAppContext,
    body: impl FnOnce(&Entity<AppStateEntity>, &Entity<SshTunnelsSection>, &mut VisualTestContext) -> T,
) -> T {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(init_keymap);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });

    let slot: Rc<RefCell<Option<Entity<SshTunnelsSection>>>> = Rc::default();
    let (_, window) = cx.add_window_view({
        let slot = slot.clone();
        let app_state = app_state.clone();
        move |window, cx| {
            let section = cx.new(|cx| SshTunnelsSection::new(app_state, window, cx));
            slot.replace(Some(section.clone()));
            gpui_component::Root::new(section, window, cx)
        }
    });
    window.run_until_parked();

    let section = slot.borrow().clone().expect("the SSH section is built");
    body(&app_state, &section, window)
}

/// Loads `fixture`'s hosts into the section's picker and selects the
/// first host the way the user does: open, highlight, accept — the
/// dropdown's own event path.
fn select_first_host_from_fixture(
    section: &Entity<SshTunnelsSection>,
    fixture: &SshConfigFixture,
    window: &mut VisualTestContext,
) {
    window.update(|_, cx| {
        section.update(cx, |section, cx| {
            let (config_dir, home) = fixture.paths();
            let snapshot = load_ssh_hosts(&config_dir, &home);
            assert!(snapshot.load_error.is_none());
            section
                .ssh_host_picker
                .update(cx, |picker, cx| picker.apply_snapshot(snapshot, cx));
        });
        let dropdown = section.read(cx).ssh_host_picker.read(cx).dropdown().clone();
        dropdown.update(cx, |dropdown, cx| {
            dropdown.open(cx);
            dropdown.select_next_item(cx);
            dropdown.accept_selection(cx);
        });
    });
    window.run_until_parked();

    // The render pass the user sees between actions, which drains the
    // dropdown selection into the form.
    window.update(|window, _| window.refresh());
    window.run_until_parked();
}

/// A state sync arrives after the user has picked an alias and must not
/// discard it: the config the form would save still references the alias
/// and stores no resolved manual values (the regression behind the empty
/// `ssh_config_host` row observed in the running app).
#[gpui::test]
fn selecting_an_alias_survives_a_state_sync(cx: &mut gpui::TestAppContext) {
    let fixture = SshConfigFixture::new("sync-survives");
    fixture.write_config(
        "Host alpha\n  HostName alpha.example.com\n  User deploy\n  Port 2222\n\nHost *\n  ServerAliveInterval 30\n",
    );
    let result = with_ssh_section_harness(cx, |app_state, section, window| {
        select_first_host_from_fixture(section, &fixture, window);

        window.update(|_, cx| {
            app_state.update(cx, |_, cx| cx.emit(AppStateChanged));
        });
        window.run_until_parked();
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                let host = section.input_ssh_host.read(cx).value().trim().to_string();
                let port_str = section.input_ssh_port.read(cx).value().trim().to_string();
                let user = section.input_ssh_user.read(cx).value().trim().to_string();
                let alias = section
                    .ssh_host_picker
                    .read(cx)
                    .selected_alias()
                    .map(str::to_string);
                crate::ssh_shared::build_ssh_config_with_alias(
                    &host,
                    &port_str,
                    &user,
                    section.ssh_auth_method,
                    "",
                    alias.as_deref(),
                )
            })
        })
    });

    let config = result;
    assert_eq!(config.ssh_config_host.as_deref(), Some("alpha"));
    assert_eq!(config.host, "");
    assert_eq!(config.user, "");
    assert_eq!(config.port, 22);
}

/// The same ordering with manual values typed first: the sync must not
/// put the manual host and user back while the unsaved alias is active.
#[gpui::test]
fn a_state_sync_does_not_restore_manual_fields_over_an_unsaved_alias(
    cx: &mut gpui::TestAppContext,
) {
    let fixture = SshConfigFixture::new("sync-keeps-manual-cleared");
    fixture.write_config(
        "Host alpha\n  HostName alpha.example.com\n  User deploy\n  Port 2222\n\nHost *\n  ServerAliveInterval 30\n",
    );
    let (alias, host, port, user) = with_ssh_section_harness(cx, |app_state, section, window| {
        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.input_ssh_host.update(cx, |state, cx| {
                    state.set_value("manual.example.com", window, cx)
                });
                section
                    .input_ssh_port
                    .update(cx, |state, cx| state.set_value("2200", window, cx));
                section
                    .input_ssh_user
                    .update(cx, |state, cx| state.set_value("manualuser", window, cx));
            });
        });

        select_first_host_from_fixture(section, &fixture, window);

        window.update(|_, cx| {
            app_state.update(cx, |_, cx| cx.emit(AppStateChanged));
        });
        window.run_until_parked();
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                (
                    section
                        .ssh_host_picker
                        .read(cx)
                        .selected_alias()
                        .map(str::to_string),
                    section.input_ssh_host.read(cx).value().to_string(),
                    section.input_ssh_port.read(cx).value().to_string(),
                    section.input_ssh_user.read(cx).value().to_string(),
                )
            })
        })
    });

    assert_eq!(alias.as_deref(), Some("alpha"));
    assert_eq!(host, "", "the manual host stays cleared under the alias");
    assert_eq!(port, "", "the manual port stays cleared under the alias");
    assert_eq!(user, "", "the manual user stays cleared under the alias");
}

/// Loading a saved tunnel that references an SSH config alias shows the
/// alias in the picker and is not dirty: the alias and the cleared
/// manual fields are exactly what the profile stores.
#[gpui::test]
fn loading_an_aliased_profile_reports_no_changes(cx: &mut gpui::TestAppContext) {
    with_ssh_section_harness(cx, |app_state, section, window| {
        let tunnel = SshTunnelProfile {
            id: Uuid::new_v4(),
            name: "aliased".to_string(),
            config: SshTunnelConfig {
                host: String::new(),
                port: 22,
                user: String::new(),
                auth_method: SshAuthMethod::PrivateKey { key_path: None },
                ssh_config_host: Some("alpha".to_string()),
            },
            save_secret: true,
        };

        let (alias_loaded, not_dirty) = window.update(|window, cx| {
            app_state.update(cx, |state, _| state.add_ssh_tunnel(tunnel.clone()));
            section.update(cx, |section, cx| {
                section.edit_tunnel(&tunnel, window, cx);
                (
                    section
                        .ssh_host_picker
                        .read(cx)
                        .selected_alias()
                        .map(str::to_string),
                    !section.has_unsaved_ssh_changes(cx),
                )
            })
        });

        assert_eq!(
            alias_loaded.as_deref(),
            Some("alpha"),
            "the form shows the loaded alias"
        );
        assert!(not_dirty, "a freshly loaded aliased profile is not dirty");
    });
}

fn nav_private_key_new() -> SshFormNav {
    SshFormNav::new(
        SshAuthSelection::PrivateKey,
        None,
        false,
        0,
        SshFormField::Name,
    )
}

fn nav_password_new() -> SshFormNav {
    SshFormNav::new(
        SshAuthSelection::Password,
        None,
        false,
        0,
        SshFormField::Name,
    )
}

fn nav_private_key_editing() -> SshFormNav {
    SshFormNav::new(
        SshAuthSelection::PrivateKey,
        Some(Uuid::new_v4()),
        false,
        0,
        SshFormField::Name,
    )
}

#[test]
fn form_rows_private_key_includes_key_fields() {
    let nav = nav_private_key_new();
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(all_fields.contains(&&SshFormField::KeyPath));
    assert!(all_fields.contains(&&SshFormField::KeyBrowse));
    assert!(all_fields.contains(&&SshFormField::Passphrase));
    assert!(!all_fields.contains(&&SshFormField::Password));
}

#[test]
fn form_rows_password_includes_password_field() {
    let nav = nav_password_new();
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(all_fields.contains(&&SshFormField::Password));
    assert!(!all_fields.contains(&&SshFormField::KeyPath));
    assert!(!all_fields.contains(&&SshFormField::Passphrase));
}

#[test]
fn form_rows_new_tunnel_no_delete_button() {
    let nav = nav_private_key_new();
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(!all_fields.contains(&&SshFormField::DeleteButton));
    assert!(all_fields.contains(&&SshFormField::TestButton));
    assert!(all_fields.contains(&&SshFormField::SaveButton));
}

#[test]
fn form_rows_editing_has_delete_button() {
    let nav = nav_private_key_editing();
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(all_fields.contains(&&SshFormField::DeleteButton));
    assert!(all_fields.contains(&&SshFormField::TestButton));
    assert!(all_fields.contains(&&SshFormField::SaveButton));
}

#[test]
fn form_rows_editing_has_export_button() {
    let nav = nav_private_key_editing();
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(all_fields.contains(&&SshFormField::ExportButton));
}

#[test]
fn form_rows_new_tunnel_no_export_button() {
    let nav = nav_private_key_new();
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(!all_fields.contains(&&SshFormField::ExportButton));
}

#[test]
fn move_down_from_name_to_config_host_and_to_host() {
    let mut nav = nav_private_key_new();
    nav.set_field(SshFormField::Name);
    nav.move_down();
    assert_eq!(nav.field(), SshFormField::SshConfigHost);
    nav.move_down();
    assert_eq!(nav.field(), SshFormField::Host);
}

#[test]
fn move_right_in_host_row() {
    let mut nav = nav_private_key_new();
    nav.set_field(SshFormField::Host);
    nav.move_right();
    assert_eq!(nav.field(), SshFormField::Port);
    nav.move_right();
    assert_eq!(nav.field(), SshFormField::Port);
}

#[test]
fn validate_resets_orphaned_private_key() {
    let mut nav = SshFormNav::new(
        SshAuthSelection::PrivateKey,
        None,
        false,
        0,
        SshFormField::Password,
    );
    nav.validate_field();
    assert_eq!(nav.field(), SshFormField::KeyPath);
}

#[test]
fn validate_resets_orphaned_password() {
    let mut nav = SshFormNav::new(
        SshAuthSelection::Password,
        None,
        false,
        0,
        SshFormField::KeyPath,
    );
    nav.validate_field();
    assert_eq!(nav.field(), SshFormField::Password);
}

#[test]
fn validate_keeps_valid_field() {
    let mut nav = nav_private_key_new();
    nav.set_field(SshFormField::Host);
    nav.validate_field();
    assert_eq!(nav.field(), SshFormField::Host);
}

#[test]
fn move_first_and_last() {
    let mut nav = nav_private_key_new();
    nav.set_field(SshFormField::User);
    nav.move_first();
    assert_eq!(nav.field(), SshFormField::Name);
    nav.move_last();
    assert_eq!(nav.field(), SshFormField::SaveButton);
}

#[test]
fn is_ssh_input_field_correctness() {
    assert!(SshFormNav::is_input_field(SshFormField::Name));
    assert!(SshFormNav::is_input_field(SshFormField::Host));
    assert!(SshFormNav::is_input_field(SshFormField::Port));
    assert!(SshFormNav::is_input_field(SshFormField::User));
    assert!(SshFormNav::is_input_field(SshFormField::KeyPath));
    assert!(SshFormNav::is_input_field(SshFormField::Passphrase));
    assert!(SshFormNav::is_input_field(SshFormField::Password));

    assert!(!SshFormNav::is_input_field(SshFormField::SshConfigHost));
    assert!(!SshFormNav::is_input_field(SshFormField::AuthPrivateKey));
    assert!(!SshFormNav::is_input_field(SshFormField::AuthPassword));
    assert!(!SshFormNav::is_input_field(SshFormField::KeyBrowse));
    assert!(!SshFormNav::is_input_field(SshFormField::SaveSecret));
    assert!(!SshFormNav::is_input_field(SshFormField::TestButton));
    assert!(!SshFormNav::is_input_field(SshFormField::SaveButton));
    assert!(!SshFormNav::is_input_field(SshFormField::DeleteButton));
    assert!(!SshFormNav::is_input_field(SshFormField::TrustButton));
    assert!(!SshFormNav::is_input_field(SshFormField::HostKeyRemove(0)));
}

// ---------------------------------------------------------------------------
// T5b tests: host-key states, the trust action, and the recorded-keys group
// ---------------------------------------------------------------------------

/// The unknown-host state renders the Trust this host action, and the
/// changed-key state renders none: a changed key is a hard stop, so it must
/// offer no one-click trust.
#[gpui::test]
fn the_unknown_host_state_offers_the_trust_action_and_the_changed_state_offers_none(
    cx: &mut gpui::TestAppContext,
) {
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    let result = with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        let has_trust_button = |window: &mut VisualTestContext| {
            let frame = capture.frame(window);
            frame
                .nodes()
                .any(|(_, node)| node.id() == "trust-ssh-host-key")
        };

        // The unknown-host refusal: the banner shows the fingerprint and
        // the trust action.
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_test_status = SshTestStatus::UnknownHostKey;
                section.ssh_host_key_refusal = Some(HostKeyRefusal {
                    host: "bastion-lab.example.com".to_string(),
                    port: 22,
                    recorded: None,
                    presented: "SHA256:nK5wR8tY3uJm7xQzP2vBc9dF1hG4eA6sL0oZiXwCqVb".to_string(),
                });
                cx.notify();
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();
        let unknown_has_trust = has_trust_button(window);

        // The changed-key refusal: both fingerprints and no trust action.
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_test_status = SshTestStatus::ChangedHostKey;
                section.ssh_host_key_refusal = Some(HostKeyRefusal {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    recorded: Some(
                        "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string(),
                    ),
                    presented: "SHA256:8Yb2sKd0pRzVn6mQf4tLx1uHj7cWgEi3aT9oNs5rBdPk".to_string(),
                });
                cx.notify();
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();
        let changed_has_trust = has_trust_button(window);

        (unknown_has_trust, changed_has_trust)
    });

    assert!(result.0, "the unknown-host banner offers Trust this host");
    assert!(
        !result.1,
        "the changed-key banner must offer no trust action"
    );
}

/// The fingerprint value, bounds and accessible label of one banner
/// node, read from the frame the harness draws.
fn host_key_banner_node(
    capture: &FrameCapture,
    window: &mut VisualTestContext,
    id: &str,
) -> (String, Bounds<Pixels>, Option<String>) {
    let frame = capture.frame(window);
    let label = dbflux_components::accessibility::accessible_name(&frame, id);
    frame
        .nodes()
        .find(|(_, node)| node.id() == id)
        .map(|(_, node)| (node.content_text().to_owned(), node.bounds(), label))
        .unwrap_or_else(|| panic!("the node {id} exists in the frame"))
}

/// Puts the section into a host-key refusal state the way a dial does.
fn set_host_key_refusal(
    section: &Entity<SshTunnelsSection>,
    window: &mut VisualTestContext,
    status: SshTestStatus,
    refusal: HostKeyRefusal,
) {
    window.update(|_, cx| {
        section.update(cx, |section, cx| {
            section.ssh_test_status = status;
            section.ssh_host_key_refusal = Some(refusal);
            cx.notify();
        })
    });
    window.update(|window, _| window.refresh());
    window.run_until_parked();
}

/// The changed-key banner renders both fingerprints as stacked
/// full-width rows — never two columns sharing the width, which clips
/// the value the comparison needs — and offers no trust action.
#[gpui::test]
fn the_changed_key_banner_stacks_full_width_fingerprints(cx: &mut gpui::TestAppContext) {
    let recorded = "SHA256:lnBig5qVdZUUI80PEj3eEpSChos8u/GfLDnSsv8ixI0";
    let presented = "SHA256:aPMq8vwaHqi5GvS0glVGVWnWUxJNZfu4NRKbKBfnAoM";

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        set_host_key_refusal(
            section,
            window,
            SshTestStatus::ChangedHostKey,
            HostKeyRefusal {
                host: "bastion.example.com".to_string(),
                port: 22,
                recorded: Some(recorded.to_string()),
                presented: presented.to_string(),
            },
        );

        let recorded_node = host_key_banner_node(&capture, window, "ssh-host-key-recorded");
        let presented_node = host_key_banner_node(&capture, window, "ssh-host-key-presented");
        let (recorded_text, recorded_bounds, recorded_label) = recorded_node;
        let (presented_text, presented_bounds, presented_label) = presented_node;

        assert_eq!(
            recorded_text, recorded,
            "the recorded fingerprint must render in full, never an ellipsis"
        );
        assert_eq!(
            presented_text, presented,
            "the presented fingerprint must render in full, never an ellipsis"
        );
        assert_eq!(
            recorded_label.as_deref(),
            Some(recorded),
            "the recorded block's accessible label must be the full fingerprint"
        );
        assert_eq!(
            presented_label.as_deref(),
            Some(presented),
            "the presented block's accessible label must be the full fingerprint"
        );

        assert_eq!(
            recorded_bounds.origin.x, presented_bounds.origin.x,
            "both fingerprint rows start at the banner's left edge"
        );
        assert!(
            presented_bounds.origin.y > recorded_bounds.origin.y,
            "the presented fingerprint renders below the recorded one"
        );
        assert_eq!(
            recorded_bounds.size.width, presented_bounds.size.width,
            "both fingerprint rows span the banner's full width"
        );
    });
}

/// The unknown-host banner's single fingerprint renders in full, with
/// its accessible label carrying the same value.
#[gpui::test]
fn the_unknown_host_banner_shows_its_fingerprint_in_full(cx: &mut gpui::TestAppContext) {
    let presented = "SHA256:aPMq8vwaHqi5GvS0glVGVWnWUxJNZfu4NRKbKBfnAoM";

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        set_host_key_refusal(
            section,
            window,
            SshTestStatus::UnknownHostKey,
            HostKeyRefusal {
                host: "bastion.example.com".to_string(),
                port: 22,
                recorded: None,
                presented: presented.to_string(),
            },
        );

        let (text, _bounds, label) =
            host_key_banner_node(&capture, window, "ssh-host-key-presented");
        assert_eq!(
            text, presented,
            "the unknown-host banner's fingerprint must render in full"
        );
        assert_eq!(
            label.as_deref(),
            Some(presented),
            "the unknown-host block's accessible label must be the full fingerprint"
        );
    });
}

/// A fingerprint longer than the banner can hold on one line (a future
/// hash format, or a hostile server) wraps onto more lines instead of
/// clipping: a value the user cannot read in full is useless for the
/// out-of-band comparison.
#[gpui::test]
fn an_over_long_fingerprint_wraps_instead_of_clipping(cx: &mut gpui::TestAppContext) {
    let presented = "SHA256:aPMq8vwaHqi5GvS0glVGVWnWUxJNZfu4NRKbKBfnAoM";
    // Long enough to exceed any window the harness can open, so the
    // block cannot fit it on a single line and must wrap.
    let over_long = format!("SHA256:{}", "a".repeat(600));

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let capture = FrameCapture::observe(window);
        set_host_key_refusal(
            section,
            window,
            SshTestStatus::ChangedHostKey,
            HostKeyRefusal {
                host: "bastion.example.com".to_string(),
                port: 22,
                recorded: Some(over_long.clone()),
                presented: presented.to_string(),
            },
        );

        let (text, bounds, label) = host_key_banner_node(&capture, window, "ssh-host-key-recorded");
        assert_eq!(
            text, over_long,
            "an over-long fingerprint must stay complete in the tree"
        );
        assert_eq!(
            label.as_deref(),
            Some(over_long.as_str()),
            "an over-long fingerprint must stay complete in its label"
        );

        set_host_key_refusal(
            section,
            window,
            SshTestStatus::ChangedHostKey,
            HostKeyRefusal {
                host: "bastion.example.com".to_string(),
                port: 22,
                recorded: Some(presented.to_string()),
                presented: presented.to_string(),
            },
        );
        let (_, one_line_bounds, _) =
            host_key_banner_node(&capture, window, "ssh-host-key-recorded");

        assert!(
            bounds.size.height > one_line_bounds.size.height + px(10.),
            "an over-long fingerprint must wrap onto more lines, not clip: \
             one line is {:?} tall, the wrapped block is {:?}",
            one_line_bounds.size.height,
            bounds.size.height
        );
    });
}

/// A scratch known-hosts file the section reads its recorded keys from, so
/// no test touches the user's data directory (S7).
pub(super) struct HostKeyStoreFixture(PathBuf);

impl HostKeyStoreFixture {
    pub(super) fn new(entries: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "dbflux-ssh-host-keys-ui-{}-{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).expect("create fixture dir");
        let store = dir.join("ssh_known_hosts");
        std::fs::write(&store, entries).expect("write fixture store");
        Self(dir)
    }

    pub(super) fn store(&self) -> PathBuf {
        self.0.join("ssh_known_hosts")
    }

    pub(super) fn content(&self) -> String {
        std::fs::read_to_string(self.store()).unwrap_or_default()
    }
}

impl Drop for HostKeyStoreFixture {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!("fixture cleanup failed: {error}");
        }
    }
}

/// The recorded-host-keys group lists the store's keys, and Remove deletes
/// exactly the named entry from the store the group reads.
#[gpui::test]
fn the_recorded_keys_group_removes_a_key_from_the_store(cx: &mut gpui::TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
     omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        window.run_until_parked();

        let listed =
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
        assert_eq!(
            listed
                .iter()
                .map(|key| key.host.as_str())
                .collect::<Vec<_>>(),
            ["alpha.internal", "omega.internal"],
            "the group lists the store's keys in order"
        );

        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.remove_ssh_host_key("alpha.internal", 22, cx);
            });
        });
        window.run_until_parked();
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let listed =
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
        assert_eq!(
            listed
                .iter()
                .map(|key| key.host.as_str())
                .collect::<Vec<_>>(),
            ["omega.internal"],
            "only the removed key is gone from the group"
        );

        let content = fixture.content();
        assert!(
            !content.contains("alpha.internal"),
            "the removal reached the store: {content}"
        );
        assert!(
            content.contains("omega.internal\t2222"),
            "the other entry stays: {content}"
        );
    });
}

/// Removing the recorded key a changed-key banner names clears that banner
/// and its status, so the user tests again; removing another host's key
/// leaves it.
#[gpui::test]
fn removing_the_key_the_changed_banner_names_clears_the_banner(cx: &mut gpui::TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "bastion.example.com\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
     other.internal\t22\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        window.run_until_parked();

        let capture = FrameCapture::observe(window);
        set_host_key_refusal(
            section,
            window,
            SshTestStatus::ChangedHostKey,
            HostKeyRefusal {
                host: "bastion.example.com".to_string(),
                port: 22,
                recorded: Some("SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()),
                presented: "SHA256:8Yb2sKd0pRzVn6mQf4tLx1uHj7cWgEi3aT9oNs5rBdPk".to_string(),
            },
        );

        let banner_shown = |window: &mut VisualTestContext| {
            let frame = capture.frame(window);
            frame
                .nodes()
                .any(|(_, node)| node.id() == "ssh-host-key-banner")
        };

        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.remove_ssh_host_key("other.internal", 22, cx);
            });
        });
        window.run_until_parked();
        window.update(|window, _| window.refresh());
        window.run_until_parked();
        assert!(
            banner_shown(window),
            "removing another host's key leaves the banner"
        );

        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.remove_ssh_host_key("bastion.example.com", 22, cx);
            });
        });
        window.run_until_parked();
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        assert!(
            !banner_shown(window),
            "removing the key the banner names clears the banner"
        );
        let (refusal, status) = window.update(|_, cx| {
            section.update(cx, |section, _| {
                (
                    section.ssh_host_key_refusal.clone(),
                    section.ssh_test_status,
                )
            })
        });
        assert_eq!(refusal, None, "the refusal is dropped");
        assert!(status == SshTestStatus::None, "the status is reset");
    });
}

/// Presses the form's Remove-host-key key the way the keyboard handler
/// receives it.
fn press_remove_key(window: &mut VisualTestContext, section: &Entity<SshTunnelsSection>) {
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section.handle_key_event(
                &KeyDownEvent {
                    keystroke: Keystroke::parse("d").expect("valid keystroke"),
                    is_held: false,
                    prefer_character_input: false,
                },
                window,
                cx,
            );
        })
    });
}

/// Gives the form the keyboard focus state the handlers expect.
pub(super) fn focus_form(section: &Entity<SshTunnelsSection>, window: &mut VisualTestContext) {
    window.update(|_, cx| {
        section.update(cx, |section, _| {
            section.ssh_focus = SshFocus::Form;
            section.content_focused = true;
        })
    });
}

/// A dead endpoint (connection refused before any handshake or store
/// write) for tests that need a failing dial.
fn set_dead_endpoint(section: &Entity<SshTunnelsSection>, window: &mut VisualTestContext) {
    focus_form(section, window);
    window.update(|window, cx| {
        section.update(cx, |section, cx| {
            section
                .input_ssh_host
                .update(cx, |s, cx| s.set_value("127.0.0.1", window, cx));
            section
                .input_ssh_port
                .update(cx, |s, cx| s.set_value("1", window, cx));
            section
                .input_ssh_user
                .update(cx, |s, cx| s.set_value("user", window, cx));
        })
    });
}

/// When trusting fails, the Trust row disappears with the banner. The
/// ring cursor must move to Test — the action that produces a fresh
/// fingerprint — because a cursor left on the removed row breaks arrow
/// navigation (up and down find no current row).
#[gpui::test]
fn a_failed_trust_moves_the_cursor_off_the_removed_trust_row(cx: &mut gpui::TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        set_dead_endpoint(section, window);
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_test_status = SshTestStatus::UnknownHostKey;
                section.ssh_host_key_refusal = Some(HostKeyRefusal {
                    host: "127.0.0.1".to_string(),
                    port: 1,
                    recorded: None,
                    presented: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                });
                section.ssh_form_field = SshFormField::TrustButton;
                section.ssh_tested_target = Some(section.form_ssh_config(cx).0);
                section.trust_ssh_host_key(cx);
            })
        });
        window.run_until_parked();

        let (status, field) = window.update(|_, cx| {
            section.update(cx, |section, _| {
                (section.ssh_test_status, section.ssh_form_field)
            })
        });
        assert!(
            matches!(status, SshTestStatus::TrustFailed),
            "the dead endpoint fails the trust"
        );
        assert_eq!(
            field,
            SshFormField::TestButton,
            "the cursor must move to Test when the Trust row disappears"
        );
    });
}

/// D on a recorded key, then D again without moving the cursor, must
/// target the same host key both times: the removal refresh re-orders
/// the rows, and a cursor still bound to the row index would delete the
/// key that shifted into its place.
#[gpui::test]
fn a_repeated_removal_targets_the_same_host_key_not_the_row_below(cx: &mut gpui::TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
     omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        window.run_until_parked();

        focus_form(section, window);
        window.update(|_, cx| {
            section.update(cx, |section, _| {
                section.ssh_form_field = SshFormField::HostKeyRemove(0);
            })
        });
        press_remove_key(window, section);
        window.run_until_parked();
        press_remove_key(window, section);
        window.run_until_parked();

        let field = window.update(|_, cx| section.update(cx, |section, _| section.ssh_form_field));
        let content = fixture.content();
        assert!(
            !content.contains("alpha.internal"),
            "the first D removes alpha: {content}"
        );
        assert!(
            content.contains("omega.internal\t2222"),
            "the second D must not remove the key that shifted into the row: {content}"
        );
        assert_eq!(
            field,
            SshFormField::TestButton,
            "the cursor leaves a remove row whose key disappeared"
        );
    });
}

/// A test result that completes after the user opened another profile
/// must not restore the old profile's banner on the new form.
#[gpui::test]
fn a_late_test_result_does_not_land_on_the_profile_opened_afterwards(
    cx: &mut gpui::TestAppContext,
) {
    let other = SshTunnelProfile {
        id: Uuid::new_v4(),
        name: "other".to_string(),
        config: SshTunnelConfig {
            host: String::new(),
            port: 22,
            user: String::new(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: true,
    };

    with_ssh_section_harness(cx, |app_state, section, window| {
        set_dead_endpoint(section, window);
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.test_ssh_tunnel(cx));
        });
        // Open another profile before the dial completes.
        window.update(|window, cx| {
            app_state.update(cx, |state, _| state.add_ssh_tunnel(other.clone()));
            section.update(cx, |section, cx| section.edit_tunnel(&other, window, cx));
        });
        window.run_until_parked();

        let (status, error) = window.update(|_, cx| {
            section.update(cx, |section, _| {
                (section.ssh_test_status, section.ssh_test_error.clone())
            })
        });
        assert!(
            matches!(status, SshTestStatus::None),
            "the stale result must not restore a banner on the newly opened profile"
        );
        assert!(error.is_none(), "the stale detail must not land either");
    });
}

/// A trust failure that completes after the user opened another profile
/// must not put the old profile's error banner on the new form.
#[gpui::test]
fn a_late_trust_failure_does_not_land_on_the_profile_opened_afterwards(
    cx: &mut gpui::TestAppContext,
) {
    let other = SshTunnelProfile {
        id: Uuid::new_v4(),
        name: "other".to_string(),
        config: SshTunnelConfig {
            host: String::new(),
            port: 22,
            user: String::new(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: true,
    };

    with_ssh_section_harness(cx, |app_state, section, window| {
        set_dead_endpoint(section, window);
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_test_status = SshTestStatus::UnknownHostKey;
                section.ssh_host_key_refusal = Some(HostKeyRefusal {
                    host: "127.0.0.1".to_string(),
                    port: 1,
                    recorded: None,
                    presented: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                });
                section.ssh_tested_target = Some(section.form_ssh_config(cx).0);
                section.trust_ssh_host_key(cx);
            })
        });
        // Open another profile before the trust dial completes.
        window.update(|window, cx| {
            app_state.update(cx, |state, _| state.add_ssh_tunnel(other.clone()));
            section.update(cx, |section, cx| section.edit_tunnel(&other, window, cx));
        });
        window.run_until_parked();

        let (status, error) = window.update(|_, cx| {
            section.update(cx, |section, _| {
                (section.ssh_test_status, section.ssh_test_error.clone())
            })
        });
        assert!(
            matches!(status, SshTestStatus::None),
            "the stale trust failure must not banner the newly opened profile"
        );
        assert!(error.is_none());
    });
}

/// Two recorded keys whose sanitized host names collide under a naive
/// dash replacement (`host.one:22` and `host-one:22`) must still get
/// distinct Remove-button ids, so automation and the coverage walk can
/// tell the two controls apart.
#[gpui::test]
fn recorded_host_keys_with_colliding_names_get_distinct_remove_ids(cx: &mut gpui::TestAppContext) {
    use dbflux_ssh::RecordedHostKey;
    use dbflux_ui_base::keyboard_coverage::FrameCapture;

    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_host_keys = vec![
                    RecordedHostKey {
                        host: "host.one".to_string(),
                        port: 22,
                        fingerprint: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                            .to_string(),
                    },
                    RecordedHostKey {
                        host: "host-one".to_string(),
                        port: 22,
                        fingerprint: "SHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                            .to_string(),
                    },
                ];
                cx.notify();
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let capture = FrameCapture::observe(window);
        let frame = capture.frame(window);
        for id in [
            "ssh-host-key-remove-host__2eone-22",
            "ssh-host-key-remove-host-one-22",
        ] {
            assert!(
                frame.nodes().any(|(_, node)| node.id() == id),
                "the Remove button id {id} must exist in the frame"
            );
        }
    });
}

/// A refresh that started before a removal must not overwrite the list a
/// later refresh already updated: only the newest request's completion
/// may apply.
#[gpui::test]
fn a_stale_host_key_refresh_cannot_overwrite_a_newer_list(cx: &mut gpui::TestAppContext) {
    use dbflux_ssh::RecordedHostKey;

    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        let store = fixture.store();
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        window.run_until_parked();

        // A newer store state and a second, newer refresh.
        std::fs::write(
            fixture.store(),
            "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
         omega.internal\t2222\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
        )
        .expect("write the newer fixture state");
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.refresh_host_keys(cx));
        });
        window.run_until_parked();

        // The first request now completes late with the stale list.
        window.update(|_, cx| {
            section.update(cx, |section, _| {
                section.apply_host_keys_result(
                    1,
                    Ok(vec![RecordedHostKey {
                        host: "alpha.internal".to_string(),
                        port: 22,
                        fingerprint: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                            .to_string(),
                    }]),
                );
            })
        });

        let listed =
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
        assert_eq!(
            listed
                .iter()
                .map(|key| key.host.as_str())
                .collect::<Vec<_>>(),
            ["alpha.internal", "omega.internal"],
            "the stale completion must be discarded"
        );
    });
}

/// A reveal that finds the keys already loaded scrolls once; a later reload
/// (after removing a key) must not scroll to the header again.
#[gpui::test]
fn a_reload_after_a_consumed_reveal_does_not_scroll(cx: &mut gpui::TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.update(|_, cx| {
            let store = fixture.store();
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        window.run_until_parked();

        window.update(|_, cx| {
            section.update(cx, |section, cx| section.reveal_host_keys(None, cx));
        });
        assert!(
            window.update(|_, cx| section.read(cx).pending_reveal_host_keys) > 0,
            "the reveal with the keys loaded scrolls"
        );
        for _ in 0..6 {
            window.update(|window, _| window.refresh());
            window.run_until_parked();
        }
        assert_eq!(
            window.update(|_, cx| section.read(cx).pending_reveal_host_keys),
            0,
            "the scroll ran and stopped"
        );

        std::fs::write(fixture.store(), "").expect("remove the recorded key");
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.refresh_host_keys(cx));
        });
        window.run_until_parked();

        assert_eq!(
            window.update(|_, cx| section.read(cx).pending_reveal_host_keys),
            0,
            "a reload after the consumed reveal does not scroll again"
        );
    });
}

#[test]
fn form_rows_add_the_trust_stop_only_for_the_unknown_host_state() {
    let mut nav = SshFormNav::new(
        SshAuthSelection::PrivateKey,
        None,
        false,
        0,
        SshFormField::Name,
    );
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(
        !all_fields.contains(&&SshFormField::TrustButton),
        "no trust stop without the unknown-host state"
    );

    nav.host_key_trust_visible = true;
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(all_fields.contains(&&SshFormField::TrustButton));
}

#[test]
fn form_rows_add_one_remove_stop_per_recorded_key_after_the_trust_stop() {
    let nav = SshFormNav::new(
        SshAuthSelection::PrivateKey,
        None,
        true,
        2,
        SshFormField::Name,
    );
    let rows = nav.form_rows();
    let all_fields: Vec<_> = rows.iter().flatten().collect();
    assert!(all_fields.contains(&&SshFormField::TrustButton));
    assert!(all_fields.contains(&&SshFormField::HostKeyRemove(0)));
    assert!(all_fields.contains(&&SshFormField::HostKeyRemove(1)));
    assert!(!all_fields.contains(&&SshFormField::HostKeyRemove(2)));

    let trust_index = all_fields
        .iter()
        .position(|field| **field == SshFormField::TrustButton)
        .expect("the trust stop exists");
    let first_remove_index = all_fields
        .iter()
        .position(|field| **field == SshFormField::HostKeyRemove(0))
        .expect("the first remove stop exists");
    assert!(
        trust_index < first_remove_index,
        "the trust stop comes before the recorded-key rows"
    );
}

/// The Remove button of a recorded key announces the host and the port: two
/// recorded keys of one host on different ports must not read the same.
#[gpui::test]
fn the_remove_button_names_the_host_and_the_port(cx: &mut gpui::TestAppContext) {
    use dbflux_components::accessibility::accessible_name;
    use dbflux_ssh::RecordedHostKey;

    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_host_keys = ["22", "2222"]
                    .iter()
                    .map(|port| RecordedHostKey {
                        host: "alpha.internal".to_string(),
                        port: port.parse().expect("a port"),
                        fingerprint: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                            .to_string(),
                    })
                    .collect();
                cx.notify();
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let capture = FrameCapture::observe(window);
        let frame = capture.frame(window);
        for (id, host_port) in [
            (
                "ssh-host-key-remove-alpha__2einternal-22",
                "alpha.internal:22",
            ),
            (
                "ssh-host-key-remove-alpha__2einternal-2222",
                "alpha.internal:2222",
            ),
        ] {
            let name = accessible_name(&frame, id)
                .unwrap_or_else(|| panic!("the Remove button {id} has an accessible name"));
            assert!(
                name.contains(host_port),
                "the Remove button {id} must name {host_port}, got {name:?}"
            );
            assert_eq!(
                name,
                dbflux_i18n::t!(
                    "settings.ssh_tunnels.host_keys.remove_aria",
                    host = host_port
                ),
                "the Remove button {id} uses the localized name"
            );
        }
    });
}

/// Picking an SSH config alias changes what the form dials, so it
/// invalidates the results of tasks the previous alias started — as editing a
/// field does. Choosing the alias already selected changes nothing.
#[gpui::test]
fn picking_an_ssh_config_alias_bumps_the_form_revision(cx: &mut gpui::TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let revision = |window: &mut VisualTestContext| {
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_form_revision))
        };
        let pick = |window: &mut VisualTestContext, alias: Option<&str>| {
            window.update(|window, cx| {
                section.update(cx, |section, cx| {
                    section.set_ssh_config_host(alias, window, cx)
                })
            })
        };

        let before = revision(window);
        pick(window, Some("alpha"));
        let after_pick = revision(window);
        assert!(after_pick > before, "picking an alias bumps the revision");

        pick(window, Some("alpha"));
        assert_eq!(
            revision(window),
            after_pick,
            "choosing the alias already selected is not a change"
        );

        pick(window, Some("beta"));
        let after_other = revision(window);
        assert!(after_other > after_pick, "another alias bumps again");

        pick(window, None);
        assert!(
            revision(window) > after_other,
            "returning to manual entry bumps too"
        );
    });
}

/// The authentication method changes the credentials a dial sends: both the
/// segmented control and the keyboard (Enter on the method) invalidate the
/// results of tasks the previous method started.
#[gpui::test]
fn changing_the_auth_method_bumps_the_form_revision(cx: &mut gpui::TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        let revision = |window: &mut VisualTestContext| {
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_form_revision))
        };

        let before = revision(window);
        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.ssh_form_field = SshFormField::AuthPassword;
                section.activate_current_field(window, cx);
            })
        });
        let after_password = revision(window);
        assert!(after_password > before, "Enter on Password bumps");
        assert!(matches!(
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_auth_method)),
            SshAuthSelection::Password
        ));

        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.ssh_form_field = SshFormField::AuthPassword;
                section.activate_current_field(window, cx);
            })
        });
        assert_eq!(
            revision(window),
            after_password,
            "selecting the method already selected is not a change"
        );

        window.update(|_, cx| {
            section.update(cx, |section, _| {
                section.set_ssh_auth_method(SshAuthSelection::PrivateKey)
            })
        });
        assert!(
            revision(window) > after_password,
            "switching back to Private key bumps"
        );
    });
}

/// An edit that invalidates a running test also ends its busy state: the
/// discarded completion would never do it, and the footer keeps Test disabled
/// while the form reads Testing.
#[gpui::test]
fn an_edit_during_a_test_leaves_the_form_ready_to_test_again(cx: &mut gpui::TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        set_dead_endpoint(section, window);
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.test_ssh_tunnel(cx));
        });
        assert_eq!(
            window.update(|_, cx| section.read(cx).ssh_test_status),
            SshTestStatus::Testing
        );

        window.update(|_, cx| {
            section.update(cx, |section, _| {
                section.set_ssh_auth_method(SshAuthSelection::Password)
            })
        });
        window.run_until_parked();

        assert_eq!(
            window.update(|_, cx| section.read(cx).ssh_test_status),
            SshTestStatus::None,
            "a method change that discards the test resets Testing"
        );

        window.update(|_, cx| {
            section.update(cx, |section, _| {
                section.ssh_test_status = SshTestStatus::Testing;
                section.set_ssh_auth_method(SshAuthSelection::Password)
            })
        });
        assert_eq!(
            window.update(|_, cx| section.read(cx).ssh_test_status),
            SshTestStatus::Testing,
            "selecting the method already selected is a no-op"
        );
    });
}

/// Open Settings on a page that is already loaded reloads the shared store,
/// so a key recorded since the last load is in the list it reveals.
#[gpui::test]
fn a_reveal_reloads_the_recorded_keys(cx: &mut gpui::TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.update(|_, cx| {
            let store = fixture.store();
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        window.run_until_parked();

        std::fs::write(
            fixture.store(),
            "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n\
             omega.internal\t22\tSHA256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
        )
        .expect("record a key after the first load");

        window.update(|_, cx| {
            section.update(cx, |section, cx| section.reveal_host_keys(None, cx));
        });
        window.run_until_parked();

        let listed =
            window.update(|_, cx| section.update(cx, |section, _| section.ssh_host_keys.clone()));
        assert_eq!(
            listed
                .iter()
                .map(|key| key.host.as_str())
                .collect::<Vec<_>>(),
            ["alpha.internal", "omega.internal"],
            "the reveal shows the key recorded since the last load"
        );
        assert!(
            window.update(|_, cx| section.read(cx).pending_reveal_host_keys) > 0,
            "the refreshed header is scrolled into view"
        );
    });
}

/// Open Settings on a page whose first load is still in flight starts a new
/// load: the read in flight may predate a key the Connection Manager has
/// recorded since, and the request number discards its result.
#[gpui::test]
fn a_reveal_during_the_first_load_supersedes_it(cx: &mut gpui::TestAppContext) {
    let fixture = HostKeyStoreFixture::new(
        "alpha.internal\t22\tSHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
    );

    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.update(|_, cx| {
            let store = fixture.store();
            section.update(cx, |section, cx| section.use_host_key_store(store, cx));
        });
        let before = window.update(|_, cx| section.read(cx).ssh_host_keys_request);
        assert!(
            !window.update(|_, cx| section.read(cx).ssh_host_keys_loaded),
            "the first load has not completed"
        );

        window.update(|_, cx| {
            section.update(cx, |section, cx| section.reveal_host_keys(None, cx));
        });

        assert_eq!(
            window.update(|_, cx| section.read(cx).ssh_host_keys_request),
            before + 1,
            "the reveal starts a newer load that supersedes the one in flight"
        );
        window.run_until_parked();
        assert!(
            window.update(|_, cx| section.read(cx).pending_reveal_host_keys) > 0,
            "the newest load ends in the scroll"
        );
    });
}

/// A test result that completes after the user picked another alias must not
/// land on the form that names a different target.
#[gpui::test]
fn a_late_test_result_does_not_land_after_the_alias_changed(cx: &mut gpui::TestAppContext) {
    with_ssh_section_harness(cx, |_app_state, section, window| {
        set_dead_endpoint(section, window);
        window.update(|_, cx| {
            section.update(cx, |section, cx| section.test_ssh_tunnel(cx));
        });
        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section.set_ssh_config_host(Some("alpha"), window, cx)
            })
        });
        window.run_until_parked();

        let (status, error) = window.update(|_, cx| {
            section.update(cx, |section, _| {
                (section.ssh_test_status, section.ssh_test_error.clone())
            })
        });
        assert_eq!(
            status,
            SshTestStatus::None,
            "the discarded test must not leave the form on Testing or Failed"
        );
        assert!(error.is_none(), "the stale detail must not land either");
    });
}

/// Every child of the banner lies inside the banner's rect, and the
/// fingerprint rows and the callout reach the banner's inner right edge, so
/// the tinted fill neither ends above its content nor leaves an empty strip
/// beside it — for both host-key states at a narrow and a wide pane.
#[gpui::test]
fn every_banner_child_lies_inside_the_banner_and_spans_its_inner_width(
    cx: &mut gpui::TestAppContext,
) {
    use dbflux_components::tokens::Feedback;

    let unknown = HostKeyRefusal {
        host: "bastion-lab.example.com".to_string(),
        port: 22,
        recorded: None,
        presented: "SHA256:nK5wR8tY3uJm7xQzP2vBc9dF1hG4eA6sL0oZiXwCqVb".to_string(),
    };
    let changed = HostKeyRefusal {
        host: "bastion.example.com".to_string(),
        port: 22,
        recorded: Some("SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string()),
        presented: "SHA256:8Yb2sKd0pRzVn6mQf4tLx1uHj7cWgEi3aT9oNs5rBdPk".to_string(),
    };

    for (width, height) in [(700.0_f32, 900.0_f32), (1320.0, 900.0), (1908.0, 900.0)] {
        for (status, refusal, spanning, others) in [
            (
                SshTestStatus::UnknownHostKey,
                unknown.clone(),
                vec!["ssh-host-key-presented"],
                vec![
                    "ssh-host-key-banner-head",
                    "ssh-host-key-chip",
                    "ssh-host-key-actions",
                    "trust-ssh-host-key",
                    "ssh-host-key-trust-hint",
                ],
            ),
            (
                SshTestStatus::ChangedHostKey,
                changed.clone(),
                vec![
                    "ssh-host-key-recorded",
                    "ssh-host-key-presented",
                    "ssh-host-key-callout",
                ],
                vec![
                    "ssh-host-key-fill",
                    "ssh-host-key-title",
                    "ssh-host-key-body",
                    "ssh-host-key-mismatch",
                    "ssh-host-key-presented-now",
                    "ssh-host-key-banner-head",
                    "ssh-host-key-chip",
                ],
            ),
        ] {
            with_ssh_section_harness(cx, |_app_state, section, window| {
                window.simulate_resize(gpui::size(px(width), px(height)));
                let capture = FrameCapture::observe(window);
                set_host_key_refusal(section, window, status, refusal);

                let rect = |window: &mut VisualTestContext, id: &str| {
                    host_key_banner_node(&capture, window, id).1
                };
                let banner = rect(window, "ssh-host-key-banner");
                let fill = rect(window, "ssh-host-key-fill");
                let inner_right = banner.right() - Feedback::BANNER_PADDING_X;

                assert!(
                    (fill.origin.x - banner.origin.x).abs() < px(1.)
                        && (fill.origin.y - banner.origin.y).abs() < px(1.)
                        && (fill.size.height - banner.size.height).abs() < px(1.)
                        && (fill.size.width - banner.size.width).abs() < px(1.),
                    "the fill {fill:?} must wrap the banner {banner:?} at {width}px"
                );
                for id in spanning.iter().chain(others.iter()) {
                    let child = rect(window, id);
                    assert!(
                        child.left() >= fill.left()
                            && child.right() <= fill.right()
                            && child.top() >= fill.top()
                            && child.bottom() <= fill.bottom(),
                        "{id} {child:?} must lie inside the fill {fill:?} at {width}px"
                    );
                }
                for id in &spanning {
                    let child = rect(window, id);
                    assert!(
                        (child.right() - inner_right).abs() < px(1.),
                        "{id} must reach the banner's inner right edge {inner_right:?}, \
                         got {:?} at {width}px",
                        child.right()
                    );
                }
            });
        }
    }
}

/// A banner belongs to the target it was produced for. After an unknown
/// refusal for :1, editing the port hides the banner and its Trust action,
/// and trusting does nothing: it must never enroll a host:port the banner
/// did not show.
#[gpui::test]
fn an_edited_port_hides_the_unknown_banner_and_trust_enrolls_nothing(
    cx: &mut gpui::TestAppContext,
) {
    let fixture = HostKeyStoreFixture::new("");
    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.use_host_key_store(fixture.store(), cx)
            })
        });
        set_dead_endpoint(section, window);
        let capture = FrameCapture::observe(window);
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.apply_test_outcome(
                    dbflux_ssh::SshTestOutcome::UnknownHostKey {
                        host: "127.0.0.1".to_string(),
                        port: 1,
                        presented: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                    },
                    cx,
                );
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();
        let ids = |window: &mut VisualTestContext| -> Vec<String> {
            capture
                .frame(window)
                .nodes()
                .map(|(_, node)| node.id().to_string())
                .collect()
        };
        assert!(ids(window).iter().any(|id| id == "trust-ssh-host-key"));

        window.update(|window, cx| {
            section.update(cx, |section, cx| {
                section
                    .input_ssh_port
                    .update(cx, |state, cx| state.set_value("2", window, cx));
            })
        });
        window.update(|window, _| window.refresh());
        window.run_until_parked();

        let shown = ids(window);
        assert!(
            !shown
                .iter()
                .any(|id| id == "trust-ssh-host-key" || id == "ssh-host-key-presented"),
            "the banner of the earlier target must not render for the edited port"
        );

        window.update(|_, cx| section.update(cx, |section, cx| section.trust_ssh_host_key(cx)));
        window.run_until_parked();
        let status = window.update(|_, cx| section.update(cx, |s, _| s.ssh_test_status));
        assert!(
            !matches!(status, SshTestStatus::Testing | SshTestStatus::TrustFailed),
            "trust must not start for a target the banner did not show"
        );
        assert_eq!(fixture.content(), "", "nothing was enrolled");
    });
}

/// Revealing the recorded host keys scrolls so the group header is in view
/// (at the top), however many keys the group lists.
#[gpui::test]
fn revealing_the_host_keys_brings_the_group_header_into_view(cx: &mut gpui::TestAppContext) {
    use dbflux_ssh::RecordedHostKey;

    with_ssh_section_harness(cx, |_app_state, section, window| {
        window.simulate_resize(gpui::size(px(1400.), px(900.)));
        window.update(|_, cx| {
            section.update(cx, |section, cx| {
                section.ssh_host_keys = (0..40)
                    .map(|index| RecordedHostKey {
                        host: format!("host{index}.internal"),
                        port: 22,
                        fingerprint: "SHA256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                            .to_string(),
                    })
                    .collect();
                section.reveal_host_keys(None, cx);
            })
        });
        let capture = FrameCapture::observe(window);
        for _ in 0..6 {
            window.update(|window, _| window.refresh());
            window.run_until_parked();
        }

        let (_, scroll, _) = host_key_banner_node(&capture, window, "settings-detail-scroll");
        let (_, header, _) = host_key_banner_node(&capture, window, "ssh-host-keys-header");
        assert!(
            header.top() >= scroll.top() - px(1.) && header.bottom() <= scroll.bottom(),
            "the group header {header:?} must lie inside the scroll area {scroll:?}"
        );
        assert!(
            header.top() - scroll.top() < px(80.),
            "the group header sits at the top of the view, got {header:?} in {scroll:?}"
        );
    });
}
