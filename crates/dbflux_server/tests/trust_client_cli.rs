#![cfg(unix)]
//! `dbflux-server trust-client`: how a headless host registers an agent's client
//! id (C2').
//!
//! The daemon serves an agent only when its client id is a trusted client in
//! `dbflux.db`, and a host with no desktop has no settings window to add one
//! from. These tests run the real binary against an isolated `XDG_DATA_HOME`
//! and read what an operator could read afterwards: the exit code, stdout and
//! stderr, the trusted-client rows, and the audit rows the command wrote.

#![expect(
    clippy::expect_used,
    reason = "the harness aborts when a scratch directory or the database cannot be opened: \
              the test cannot run, and aborting is the intended signal"
)]

use std::path::PathBuf;
use std::process::{Command, Output};

use dbflux_audit::AuditEventDto;
use dbflux_storage::StorageRuntime;
use dbflux_storage::repositories::governance_settings::TrustedClientDto;

struct Host {
    data_home: tempfile::TempDir,
}

impl Host {
    fn new() -> Self {
        Self {
            data_home: tempfile::tempdir().expect("create the data home"),
        }
    }

    fn database_path(&self) -> PathBuf {
        self.data_home
            .path()
            .join("dbflux")
            .join(dbflux_core::ReleaseChannel::current().db_file_name())
    }

    fn run(&self, arguments: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_dbflux-server"))
            .arg("trust-client")
            .args(arguments)
            .env("XDG_DATA_HOME", self.data_home.path())
            .env("HOME", self.data_home.path())
            .output()
            .expect("run dbflux-server trust-client")
    }

    fn trusted_clients(&self) -> Vec<TrustedClientDto> {
        let runtime = StorageRuntime::for_path(self.database_path()).expect("open the database");
        runtime
            .governance_settings()
            .get_trusted_clients()
            .expect("read the trusted clients")
    }

    fn audit_rows(&self) -> Vec<AuditEventDto> {
        dbflux_audit::AuditService::new_sqlite(self.database_path())
            .expect("open the audit log")
            .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
            .expect("read the audit log")
            .into_iter()
            .filter(|row| row.object_type.as_deref() == Some("trusted_client"))
            .collect()
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn client_ids(clients: &[TrustedClientDto]) -> Vec<&str> {
    clients
        .iter()
        .map(|client| client.client_id.as_str())
        .collect()
}

#[test]
fn add_registers_an_active_trusted_client_and_audits_it() {
    let host = Host::new();

    let output = host.run(&["add", "claude", "--name", "Claude agent"]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(text(&output.stderr), "");
    let stdout = text(&output.stdout);
    assert!(stdout.contains("'claude'"), "{stdout}");
    assert!(
        stdout.contains(&host.database_path().display().to_string()),
        "the command names the database it wrote: {stdout}"
    );
    assert!(
        stdout.contains("restart"),
        "the daemon reads trusted clients at start: {stdout}"
    );

    let clients = host.trusted_clients();
    assert_eq!(client_ids(&clients), ["claude"]);
    let client = clients.first().expect("one client");
    assert_eq!(client.name, "Claude agent");
    assert_eq!(client.active, 1);
    assert_eq!(client.issuer, None);

    let rows = host.audit_rows();
    assert_eq!(rows.len(), 1, "one audit row: {rows:?}");
    let row = rows.first().expect("one audit row");
    assert_eq!(row.category.as_deref(), Some("config"));
    assert_eq!(row.action.as_deref(), Some("config_create"));
    assert_eq!(row.outcome.as_deref(), Some("success"));
    assert_eq!(row.object_type.as_deref(), Some("trusted_client"));
    assert_eq!(row.object_id.as_deref(), Some("claude"));
    assert!(
        row.summary.as_deref().is_some_and(|s| s.contains("claude")),
        "{:?}",
        row.summary
    );
}

#[test]
fn the_name_defaults_to_the_client_id() {
    let host = Host::new();

    let output = host.run(&["add", "claude"]);

    assert_eq!(output.status.code(), Some(0));
    let clients = host.trusted_clients();
    assert_eq!(clients.first().map(|c| c.name.as_str()), Some("claude"));
}

#[test]
fn adding_a_second_client_keeps_the_first() {
    let host = Host::new();
    assert_eq!(host.run(&["add", "claude"]).status.code(), Some(0));

    let output = host.run(&["add", "cursor"]);

    assert_eq!(output.status.code(), Some(0));
    let mut ids = client_ids(&host.trusted_clients())
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>();
    ids.sort();
    assert_eq!(ids, ["claude", "cursor"]);
}

#[test]
fn adding_a_client_that_is_already_trusted_changes_and_audits_nothing() {
    let host = Host::new();
    assert_eq!(
        host.run(&["add", "claude", "--name", "Claude"])
            .status
            .code(),
        Some(0)
    );

    let again = host.run(&["add", "claude", "--name", "Claude"]);

    assert_eq!(again.status.code(), Some(0), "{}", text(&again.stderr));
    assert!(
        text(&again.stdout).contains("already"),
        "{}",
        text(&again.stdout)
    );
    assert_eq!(host.trusted_clients().len(), 1);
    assert_eq!(host.audit_rows().len(), 1, "no second audit row");
}

#[test]
fn adding_with_another_name_renames_it_and_audits_the_update() {
    let host = Host::new();
    assert_eq!(host.run(&["add", "claude"]).status.code(), Some(0));

    let output = host.run(&["add", "claude", "--name", "Claude Code"]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let clients = host.trusted_clients();
    assert_eq!(clients.len(), 1);
    assert_eq!(
        clients.first().map(|c| c.name.as_str()),
        Some("Claude Code")
    );
    let actions: Vec<_> = host
        .audit_rows()
        .into_iter()
        .filter_map(|row| row.action)
        .collect();
    assert!(actions.iter().any(|a| a == "config_update"), "{actions:?}");
}

#[test]
fn a_client_id_with_whitespace_is_refused_and_nothing_is_stored() {
    let host = Host::new();

    let output = host.run(&["add", "two words"]);

    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stdout), "");
    let stderr = text(&output.stderr);
    assert!(stderr.contains("whitespace"), "{stderr}");
    assert!(
        !host.database_path().exists(),
        "a refused id does not even create the database"
    );
}

#[test]
fn list_prints_each_trusted_client_and_is_silent_when_there_are_none() {
    let host = Host::new();
    let empty = host.run(&["list"]);
    assert_eq!(empty.status.code(), Some(0), "{}", text(&empty.stderr));
    assert_eq!(text(&empty.stdout), "");

    assert_eq!(
        host.run(&["add", "claude", "--name", "Claude agent"])
            .status
            .code(),
        Some(0)
    );
    let listed = host.run(&["list"]);

    assert_eq!(listed.status.code(), Some(0));
    assert_eq!(text(&listed.stdout), "claude\tactive\tClaude agent\n");
    assert_eq!(text(&listed.stderr), "");
}

#[test]
fn remove_deletes_only_that_client_and_audits_it() {
    let host = Host::new();
    assert_eq!(host.run(&["add", "claude"]).status.code(), Some(0));
    assert_eq!(host.run(&["add", "cursor"]).status.code(), Some(0));

    let output = host.run(&["remove", "claude"]);

    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert_eq!(client_ids(&host.trusted_clients()), ["cursor"]);
    let removal = host
        .audit_rows()
        .into_iter()
        .find(|row| row.action.as_deref() == Some("config_delete"))
        .expect("a config_delete audit row");
    assert_eq!(removal.category.as_deref(), Some("config"));
    assert_eq!(removal.object_type.as_deref(), Some("trusted_client"));
    assert_eq!(removal.object_id.as_deref(), Some("claude"));
    assert!(removal.summary.is_some());
}

#[test]
fn removing_an_unknown_client_fails_and_changes_nothing() {
    let host = Host::new();
    assert_eq!(host.run(&["add", "claude"]).status.code(), Some(0));

    let output = host.run(&["remove", "ghost"]);

    assert_eq!(output.status.code(), Some(2));
    assert!(
        text(&output.stderr).contains("'ghost' is not a trusted client"),
        "{}",
        text(&output.stderr)
    );
    assert_eq!(client_ids(&host.trusted_clients()), ["claude"]);
    assert_eq!(host.audit_rows().len(), 1, "only the add was audited");
}

#[test]
fn removing_with_no_database_fails_without_creating_one() {
    let host = Host::new();

    let output = host.run(&["remove", "claude"]);

    assert_eq!(output.status.code(), Some(2));
    assert!(!host.database_path().exists());
}

#[test]
fn a_missing_client_id_is_a_usage_error() {
    let host = Host::new();

    let output = host.run(&["add"]);

    assert_eq!(output.status.code(), Some(2));
    assert!(
        text(&output.stderr).contains("Usage"),
        "{}",
        text(&output.stderr)
    );
}
