use std::fs;

const UI_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/ui");
const UI_WINDOWS_SRC: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../dbflux_ui_windows/src");

fn read_ui_file(relative_path: &str) -> String {
    fs::read_to_string(format!("{UI_DIR}/{relative_path}"))
        .unwrap_or_else(|error| panic!("failed to read {relative_path}: {error}"))
}

fn read_ui_source(relative_path: &str) -> String {
    read_ui_file(relative_path)
        .split("#[cfg(test)]")
        .next()
        .unwrap_or_else(|| panic!("{relative_path} should contain production code before tests"))
        .to_string()
}

/// Reads a `dbflux_ui_windows` file with every `#[cfg(test)]` item removed
/// (a `mod tests;` declaration, a test-only `use`, a test-only method or an
/// inline `mod tests { .. }`), so production code after a mid-file test item is
/// still scanned.
fn read_windows_source(relative_path: &str) -> String {
    let source = fs::read_to_string(format!("{UI_WINDOWS_SRC}/{relative_path}"))
        .unwrap_or_else(|error| panic!("failed to read windows/{relative_path}: {error}"));

    strip_cfg_test_items(&source)
}

fn strip_cfg_test_items(source: &str) -> String {
    const MARKER: &str = "#[cfg(test)]";

    let mut production = String::new();
    let mut rest = source;

    while let Some(start) = rest.find(MARKER) {
        production.push_str(&rest[..start]);
        rest = skip_item(&rest[start + MARKER.len()..]);
    }

    production.push_str(rest);
    production
}

/// Returns the text after the item that begins at `text`: up to the first `;`
/// when it comes before any `{`, otherwise past the matching `}`.
fn skip_item(text: &str) -> &str {
    let mut depth = 0usize;

    for (index, character) in text.char_indices() {
        match character {
            ';' if depth == 0 => return &text[index + 1..],
            '{' => depth += 1,
            '}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return &text[index + 1..];
                }
            }
            _ => {}
        }
    }

    ""
}

#[test]
fn windows_source_reader_keeps_production_code_after_a_mid_file_test_item() {
    let source = "fn before() {}\n#[cfg(test)]\nmod tests;\n#[cfg(test)]\npub(super) fn helper(&mut self) {\n    if x { y }\n}\nfn after() {}\n#[cfg(test)]\nmod tests {\n    fn t() {}\n}\n";

    let stripped = strip_cfg_test_items(source);

    assert!(stripped.contains("fn before()") && stripped.contains("fn after()"));
    assert!(
        !stripped.contains("mod tests")
            && !stripped.contains("helper")
            && !stripped.contains("fn t()")
    );
}

#[test]
fn ui_mod_wires_the_central_design_system_guardrail_module() {
    let source = read_ui_file("mod.rs");

    assert!(source.contains("mod design_system_guardrails;"));
}

#[test]
fn representative_overlays_reject_raw_scrim_regressions() {
    let command_palette_source = read_ui_source("overlays/command_palette.rs");
    assert!(
        !command_palette_source.contains(".bg(gpui::black().opacity(0.5))"),
        "overlays/command_palette.rs reintroduced a raw overlay scrim"
    );
}

#[test]
fn settings_files_reject_the_removed_layout_section_header_helper() {
    for relative_path in [
        "settings/about_section.rs",
        "settings/audit_section.rs",
        "settings/auth_profiles_section/mod.rs",
        "settings/drivers.rs",
        "settings/general.rs",
        "settings/hooks.rs",
        "settings/keybindings.rs",
        "settings/layout.rs",
        "settings/mcp_section.rs",
        "settings/proxies_section/mod.rs",
        "settings/rpc_services.rs",
        "settings/ssh_tunnels/mod.rs",
        "settings/ssh_tunnels/keys.rs",
        "settings/ssh_tunnels/host_keys.rs",
        "settings/ssh_tunnels/host_key_filter/mod.rs",
        "settings/ssh_tunnels_section/mod.rs",
        "settings/ssh_tunnels_section/render.rs",
        "settings/ssh_tunnels_section/host_keys_render.rs",
    ] {
        let source = read_windows_source(relative_path);

        assert!(
            !source.contains("layout::section_header(") && !source.contains("fn section_header("),
            "{relative_path} reintroduced the removed settings section-header helper"
        );
    }
}

#[test]
fn ui_keeps_shared_contract_helpers_out_of_feature_modules() {
    let layout_source = read_windows_source("settings/layout.rs");
    for forbidden_pattern in ["pub(super) fn section_header(", "fn section_header("] {
        assert!(
            !layout_source.contains(forbidden_pattern),
            "settings/layout.rs reintroduced shared contract helper `{forbidden_pattern}` outside dbflux_components"
        );
    }

    let render_source = read_ui_source("views/workspace/render.rs");
    for forbidden_pattern in [
        "fn background_tasks_panel_header(",
        "fn render_panel_header(",
        "fn panel_header_title(",
    ] {
        assert!(
            !render_source.contains(forbidden_pattern),
            "views/workspace/render.rs reintroduced shared contract helper `{forbidden_pattern}` outside dbflux_components"
        );
    }
}
