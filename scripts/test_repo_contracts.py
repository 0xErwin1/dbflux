#!/usr/bin/env python3
"""Checks on scripts/repo_contracts.py, run against throwaway repository trees.

Each test writes the smallest tree that satisfies every contract, breaks one,
and runs the script through its command line with `--root`, so the exit code
and the printed message are what a contributor would see.
"""

import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "repo_contracts.py"

VALID_TREE = {
    "crates/dbflux_app/Cargo.toml": """
        [package]
        name = "dbflux_app"

        [features]
        default = ["sqlite"]
        sqlite = ["dbflux_driver_sqlite", "dbflux_mcp_server?/sqlite"]
        s3 = ["dep:dbflux_driver_s3"]
        aws = ["dbflux_driver_postgres?/aws", "dbflux_aws"]
        lua = ["dbflux_lua"]
    """,
    "crates/dbflux/Cargo.toml": """
        [package]
        name = "dbflux"

        [features]
        default = ["sqlite", "s3", "lua"]
        sqlite = ["dbflux_app/sqlite"]
        s3 = ["dbflux_app/s3"]
        lua = ["dbflux_app/lua"]
        aws = ["dbflux_app/aws"]
        ui-automation = ["dbflux_ui/ui-automation"]
    """,
    "crates/dbflux_ui/Cargo.toml": """
        [package]
        name = "dbflux_ui"

        [dependencies]
        dbflux_app.workspace = true
        dbflux_driver_remote.workspace = true

        [dev-dependencies]
        dbflux_driver_sqlite.workspace = true

        [features]
        default = ["lua"]
        lua = ["dbflux_app/lua"]
        ui-automation = []
    """,
    "crates/dbflux_components/Cargo.toml": """
        [package]
        name = "dbflux_components"
    """,
    "crates/dbflux_driver_sqlite/Cargo.toml": '[package]\nname = "dbflux_driver_sqlite"\n',
    "crates/dbflux_driver_sqlite/README.md": "# SQLite\n\n## Features\n\n- x\n\n## Limitations\n\n- y\n",
    "crates/dbflux_driver_sqlite/tests/live_integration.rs": "",
    "crates/dbflux_driver_sqlite/src/lib.rs": 'const FILE: &str = "dbflux.db";\n',
    "crates/dbflux_core/src/release_channel.rs": 'const ID: &str = "dbflux-nightly";\n',
    ".github/workflows/tests.yml": """
        jobs:
          live:
            steps:
              - name: Run SQLite live integration tests
                if: matrix.group == 'sqlite'
                run: cargo test -p dbflux_driver_sqlite --locked --test live_integration
    """,
    "docs/USAGE.md": "See [the source](https://github.com/0xErwin1/dbflux/blob/main/crates/dbflux_core/src/lib.rs).\n",
    "docs/images/usage/main-light.webp": "",
    "docs/images/usage/main-dark.webp": "",
}


def write_tree(root: Path, files: dict[str, str | None]) -> None:
    for relative, content in files.items():
        if content is None:
            continue
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(content).lstrip("\n"))


def run_contracts(overrides: dict[str, str | None] | None = None, *checks: str):
    files = dict(VALID_TREE)
    files.update(overrides or {})
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        write_tree(root, files)
        arguments = [sys.executable, str(SCRIPT), "--root", str(root)]
        for check in checks:
            arguments += ["--check", check]
        return subprocess.run(arguments, capture_output=True, text=True)


class RepoContractsTest(unittest.TestCase):
    def assert_fails_with(self, result, *fragments: str) -> None:
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for fragment in fragments:
            self.assertIn(fragment, result.stdout)

    def test_valid_tree_passes_every_check(self):
        result = run_contracts()

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("repo-contracts: all checks passed", result.stdout)
        self.assertEqual(result.stderr, "")

    def test_the_real_repository_passes(self):
        result = subprocess.run([sys.executable, str(SCRIPT)], capture_output=True, text=True)

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_unknown_check_name_is_rejected(self):
        result = run_contracts(None, "no-such-check")

        self.assertEqual(result.returncode, 2)
        self.assertIn("no-such-check", result.stderr)

    def test_driver_feature_missing_from_binary_default_fails(self):
        manifest = VALID_TREE["crates/dbflux/Cargo.toml"].replace('"sqlite", "s3", "lua"', '"sqlite", "lua"')

        result = run_contracts({"crates/dbflux/Cargo.toml": manifest}, "driver-features")

        self.assert_fails_with(result, "driver-features", "`s3`", "default")

    def test_driver_feature_without_binary_relay_fails(self):
        manifest = VALID_TREE["crates/dbflux/Cargo.toml"].replace('s3 = ["dbflux_app/s3"]\n', "")

        result = run_contracts({"crates/dbflux/Cargo.toml": manifest}, "driver-features")

        self.assert_fails_with(result, "driver-features", "`s3`", "dbflux_app/s3")

    def test_ui_automation_in_a_default_list_fails(self):
        manifest = VALID_TREE["crates/dbflux/Cargo.toml"].replace(
            '"sqlite", "s3", "lua"', '"sqlite", "s3", "lua", "ui-automation"'
        )

        result = run_contracts({"crates/dbflux/Cargo.toml": manifest}, "ui-automation-default")

        self.assert_fails_with(result, "ui-automation-default", "crates/dbflux/Cargo.toml")

    def test_ui_automation_reached_through_a_default_feature_fails(self):
        manifest = VALID_TREE["crates/dbflux_ui/Cargo.toml"].replace(
            'default = ["lua"]', 'default = ["lua", "dev"]\ndev = ["ui-automation"]'
        )

        result = run_contracts({"crates/dbflux_ui/Cargo.toml": manifest}, "ui-automation-default")

        self.assert_fails_with(result, "ui-automation-default", "crates/dbflux_ui/Cargo.toml")

    def test_ui_crate_with_a_driver_dependency_fails(self):
        manifest = VALID_TREE["crates/dbflux_ui/Cargo.toml"].replace(
            "dbflux_driver_remote.workspace = true", "dbflux_driver_remote.workspace = true\ndbflux_driver_postgres.workspace = true"
        )

        result = run_contracts({"crates/dbflux_ui/Cargo.toml": manifest}, "ui-driver-deps")

        self.assert_fails_with(result, "ui-driver-deps", "dbflux_ui", "dbflux_driver_postgres")

    def test_ui_crate_with_a_target_specific_driver_dependency_fails(self):
        manifest = VALID_TREE["crates/dbflux_components/Cargo.toml"] + (
            "\n[target.'cfg(unix)'.dependencies]\ndbflux_driver_mysql.workspace = true\n"
        )

        result = run_contracts({"crates/dbflux_components/Cargo.toml": manifest}, "ui-driver-deps")

        self.assert_fails_with(result, "ui-driver-deps", "dbflux_components", "dbflux_driver_mysql")

    def test_ui_crate_with_a_per_driver_feature_fails(self):
        manifest = VALID_TREE["crates/dbflux_ui/Cargo.toml"] + 'sqlite = ["dbflux_app/sqlite"]\n'

        result = run_contracts({"crates/dbflux_ui/Cargo.toml": manifest}, "ui-driver-deps")

        self.assert_fails_with(result, "ui-driver-deps", "dbflux_ui", "`sqlite`")

    def test_unregistered_live_integration_suite_fails(self):
        result = run_contracts(
            {"crates/dbflux_driver_mysql/tests/live_integration.rs": "",
             "crates/dbflux_driver_mysql/README.md": VALID_TREE["crates/dbflux_driver_sqlite/README.md"]},
            "live-integration",
        )

        self.assert_fails_with(result, "live-integration", "dbflux_driver_mysql", "tests.yml")

    def test_workflow_action_pinned_to_a_tag_fails(self):
        workflow = """
            jobs:
              build:
                uses: ./.github/workflows/build.yml
                steps:
                  - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
                  - name: Upload
                    uses: actions/upload-artifact@v4
        """
        result = run_contracts({".github/workflows/web.yml": workflow}, "workflow-actions")

        self.assert_fails_with(
            result, "web.yml:7: actions/upload-artifact@v4 is not pinned", "repo-contracts: 1 violation(s)"
        )

    def test_driver_without_readme_fails(self):
        result = run_contracts({"crates/dbflux_driver_mysql/Cargo.toml": '[package]\nname = "x"\n'}, "driver-readmes")

        self.assert_fails_with(result, "driver-readmes", "crates/dbflux_driver_mysql/README.md")

    def test_driver_readme_without_limitations_fails(self):
        result = run_contracts(
            {"crates/dbflux_driver_sqlite/README.md": "# SQLite\n\n## Features\n\n- x\n"}, "driver-readmes"
        )

        self.assert_fails_with(result, "driver-readmes", "## Limitations")

    def test_screenshot_without_its_dark_twin_fails(self):
        result = run_contracts({"docs/images/usage/grid-light.webp": ""}, "docs-images")

        self.assert_fails_with(result, "docs-images", "docs/images/usage/grid-light.webp", "grid-dark.webp")

    def test_screenshot_that_is_not_webp_fails(self):
        result = run_contracts({"docs/images/usage/grid-light.png": ""}, "docs-images")

        self.assert_fails_with(result, "docs-images", "docs/images/usage/grid-light.png")

    def test_repository_link_to_a_rendered_page_fails(self):
        page = "Read [usage](https://github.com/0xErwin1/dbflux/blob/main/docs/USAGE.md#grid).\n"

        result = run_contracts({"docs/SETTINGS.md": page}, "docs-repo-links")

        self.assert_fails_with(result, "docs-repo-links", "docs/SETTINGS.md:1", "USAGE.md")

    def test_repository_link_to_a_driver_readme_fails(self):
        page = "See https://github.com/0xErwin1/dbflux/tree/main/crates/dbflux_driver_sqlite/README.md\n"

        result = run_contracts({"crates/dbflux_driver_sqlite/README.md": VALID_TREE["crates/dbflux_driver_sqlite/README.md"] + page}, "docs-repo-links")

        self.assert_fails_with(result, "docs-repo-links", "crates/dbflux_driver_sqlite/README.md")

    def test_channel_literal_outside_release_channel_fails(self):
        result = run_contracts(
            {"crates/dbflux_ui/src/lib.rs": 'fn title() -> &\'static str { "DBFlux Nightly" }\n'}, "channel-literals"
        )

        self.assert_fails_with(result, "channel-literals", "crates/dbflux_ui/src/lib.rs:1", "ReleaseChannel")

    def test_channel_name_in_a_comment_passes(self):
        result = run_contracts(
            {"crates/dbflux_ui/src/lib.rs": "/// Nightly uses `dbflux-nightly.db`.\nfn x() {}\n"}, "channel-literals"
        )

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    CONFIG_CALL = (
        "fn event() {\n"
        "    let event = EventRecord::new(\n"
        "        now,\n"
        "        EventSeverity::Info,\n"
        "        EventCategory::Config,\n"
        "        EventOutcome::Success,\n"
        "    );\n"
        "}\n"
    )

    def test_config_event_built_with_new_fails(self):
        result = run_contracts({"crates/dbflux_app/src/state.rs": self.CONFIG_CALL}, "config-audit-events")

        self.assert_fails_with(
            result, "config-audit-events", "crates/dbflux_app/src/state.rs:2", "EventRecord::config("
        )

    def test_single_line_config_event_built_with_new_fails(self):
        source = "fn e() { EventRecord::new(1, s, EventCategory::Config, o); }\n"
        result = run_contracts({"crates/dbflux_app/src/state.rs": source}, "config-audit-events")

        self.assert_fails_with(result, "config-audit-events", "crates/dbflux_app/src/state.rs:1")

    def test_config_event_built_with_constructor_passes(self):
        source = 'fn e() { EventRecord::config(1, s, o, "x", "type", "id"); }\n'
        result = run_contracts({"crates/dbflux_app/src/state.rs": source}, "config-audit-events")

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_other_category_built_with_new_passes(self):
        source = "fn e() { EventRecord::new(1, s, EventCategory::Query, o); }\n"
        result = run_contracts({"crates/dbflux_app/src/state.rs": source}, "config-audit-events")

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_config_event_inside_cfg_test_module_passes(self):
        source = "fn real() {}\n\n#[cfg(test)]\nmod tests {\n" + self.CONFIG_CALL + "}\n"
        result = run_contracts({"crates/dbflux_app/src/state.rs": source}, "config-audit-events")

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_config_event_after_cfg_test_module_fails(self):
        source = "#[cfg(test)]\nmod tests {\n    fn t() {}\n}\n\n" + self.CONFIG_CALL
        result = run_contracts({"crates/dbflux_app/src/state.rs": source}, "config-audit-events")

        self.assert_fails_with(result, "config-audit-events", "crates/dbflux_app/src/state.rs:7")

    def test_config_event_in_test_files_passes(self):
        for path in (
            "crates/dbflux_audit/tests/audit_service_tests.rs",
            "crates/dbflux_app/src/state/tests.rs",
            "crates/dbflux_app/src/state/state_tests.rs",
        ):
            with self.subTest(path=path):
                result = run_contracts({path: self.CONFIG_CALL}, "config-audit-events")

                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_config_event_in_the_constructor_file_passes(self):
        result = run_contracts(
            {"crates/dbflux_core/src/observability/types.rs": self.CONFIG_CALL}, "config-audit-events"
        )

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_a_test_asking_for_the_system_keyring_fails(self):
        for call in (
            "create_secret_store()",
            "KeyringSecretStore::new()",
            "AppState::new()",
            "AppStateEntity::new()",
            "AppState::new_with_system_secret_store(runtime)",
            "open_app_state()",
            "ServerState::new(id, None)",
        ):
            with self.subTest(call=call):
                result = run_contracts(
                    {"crates/dbflux_ui/src/lib.rs": f"#[cfg(test)]\nmod tests {{\n    fn t() {{ {call}; }}\n}}\n"},
                    "system-keyring",
                )

                self.assert_fails_with(
                    result, "system-keyring", "crates/dbflux_ui/src/lib.rs:3", "new_with_storage_runtime"
                )

    def test_in_memory_state_and_imports_pass_the_keyring_check(self):
        source = (
            "use dbflux_core::create_secret_store;\n"
            "/// Production calls `AppState::new()`.\n"
            "fn t() { AppState::new_with_storage_runtime(runtime); }\n"
        )
        result = run_contracts({"crates/dbflux_app/src/lib.rs": source}, "system-keyring")

        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_a_production_entry_point_that_stops_asking_fails(self):
        source = "fn open() { AppState::new_with_storage_runtime(runtime); }\n"
        result = run_contracts({"crates/dbflux_app/src/headless/open.rs": source}, "system-keyring")

        self.assert_fails_with(
            result, "system-keyring", "headless/open.rs", "no longer calls `new_with_system_secret_store`"
        )


if __name__ == "__main__":
    unittest.main()
