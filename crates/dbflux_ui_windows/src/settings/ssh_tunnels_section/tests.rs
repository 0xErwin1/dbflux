const SSH_TUNNELS_KEYS: &[&str] = &[
    "settings.ssh_tunnels.placeholder_name",
    "settings.ssh_tunnels.placeholder_password",
    "settings.ssh_tunnels.placeholder_passphrase",
    "settings.ssh_tunnels.section_title",
    "settings.ssh_tunnels.section_description",
    "settings.ssh_tunnels.empty",
    "settings.ssh_tunnels.new",
    "settings.ssh_tunnels.field.name",
    "settings.ssh_tunnels.delete_dialog_title",
    "settings.ssh_tunnels.delete_dialog.body",
    "settings.ssh_tunnels.action.import",
    "settings.ssh_tunnels.action.export",
    "settings.ssh_tunnels.action.delete",
    "settings.ssh_tunnels.error.host_and_user_required",
    "settings.ssh_tunnels.error.test_failed",
    "settings.ssh_tunnels.host_key.unknown_title",
    "settings.ssh_tunnels.host_key.unknown_body",
    "settings.ssh_tunnels.host_key.presented_fingerprint",
    "settings.ssh_tunnels.host_key.trust",
    "settings.ssh_tunnels.host_key.trust_hint",
    "settings.ssh_tunnels.host_key.changed_title",
    "settings.ssh_tunnels.host_key.changed_body",
    "settings.ssh_tunnels.host_key.recorded",
    "settings.ssh_tunnels.host_key.presented_now",
    "settings.ssh_tunnels.host_key.mismatch",
    "settings.ssh_tunnels.host_key.attack_title",
    "settings.ssh_tunnels.host_key.attack_body",
    "settings.ssh_tunnels.host_key.trust_failed_title",
    "settings.ssh_tunnels.host_key.trust_failed",
    "settings.ssh_tunnels.host_keys.title",
    "settings.ssh_tunnels.host_keys.hint",
    "settings.ssh_tunnels.host_keys.empty",
    "settings.ssh_tunnels.host_keys.remove",
    "settings.ssh_tunnels.host_keys.load_failed",
    "settings.ssh_tunnels.host_keys.remove_failed",
];

// Reused from the shared `ssh.*` vocabulary (slice S10, `access_tab.rs`).
const SSH_TUNNELS_REUSED_SSH_KEYS: &[&str] = &[
    "ssh.authentication",
    "ssh.private_key",
    "ssh.password",
    "ssh.private_key_path",
    "ssh.browse",
    "ssh.key_passphrase",
    "ssh.save",
    "ssh.passphrase_hint",
    "ssh.private_key_hint",
    "ssh.ssh_password",
    "ssh.host",
    "ssh.port",
    "ssh.username",
    "ssh.private_key_short",
    "ssh.update",
    "ssh.create",
    "ssh.test",
];

// Reused from the `access.*` namespace (slice S10, `access_tab.rs`) since
// the SSH test-status strings are identical to the Access tab's.
const SSH_TUNNELS_REUSED_ACCESS_KEYS: &[&str] = &[
    "access.testing_ssh",
    "access.ssh_success",
    "access.ssh_failed",
    "access.ssh_tunnel_label",
];

#[test]
fn ssh_tunnels_keys_resolve_in_both_locales() {
    for locale in ["en", "es"] {
        for key in SSH_TUNNELS_KEYS
            .iter()
            .chain(SSH_TUNNELS_REUSED_SSH_KEYS)
            .chain(SSH_TUNNELS_REUSED_ACCESS_KEYS)
        {
            let value = dbflux_i18n::t!(key, locale = locale);

            assert!(
                !value.is_empty(),
                "key {key} resolved empty for locale {locale}"
            );
            assert_ne!(value, *key, "key {key} did not resolve for locale {locale}");
            assert_ne!(
                value,
                format!("{locale}.{key}"),
                "key {key} fell back to the raw locale-qualified form for locale {locale}"
            );
        }
    }
}

#[test]
fn ssh_tunnels_section_title_differs_between_locales() {
    let english = dbflux_i18n::t!("settings.ssh_tunnels.section_title", locale = "en");
    let spanish = dbflux_i18n::t!("settings.ssh_tunnels.section_title", locale = "es");

    assert_eq!(english, "SSH tunnels");
    assert_eq!(spanish, "Túneles SSH");
    assert_ne!(english, spanish);
}

#[test]
fn ssh_tunnels_empty_state_differs_between_locales() {
    let english = dbflux_i18n::t!("settings.ssh_tunnels.empty", locale = "en");
    let spanish = dbflux_i18n::t!("settings.ssh_tunnels.empty", locale = "es");

    assert_eq!(english, "No saved SSH tunnels");
    assert_eq!(spanish, "No hay túneles SSH guardados");
    assert_ne!(english, spanish);
}
