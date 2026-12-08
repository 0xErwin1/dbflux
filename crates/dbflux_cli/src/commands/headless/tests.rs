use std::path::PathBuf;

use clap::Parser;
use dbflux_app::AppState;
use dbflux_app::headless::{HeadlessConnectOptions, connect, open_app_state_with_runtime};
use dbflux_core::{ConnectionProfile, DbConfig, QueryRequest, Value};
use dbflux_storage::bootstrap::StorageRuntime;
use uuid::Uuid;

use super::job::Job;
use super::run::run_job;
use crate::Cli;
use crate::commands::Command;

struct Fixture {
    state: AppState,
    root: PathBuf,
    /// A connected, writable profile on the data file, used to count rows.
    data_id: Uuid,
}

struct Output {
    code: i32,
    stdout: String,
    stderr: String,
}

fn fixture(read_only: bool) -> Fixture {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
    let mut state = open_app_state_with_runtime(runtime).expect("headless app state");
    let root = state
        .storage_runtime()
        .temp_root()
        .expect("in-memory runtime owns a temp root")
        .to_path_buf();

    let mut profile = ConnectionProfile::new(
        "local",
        DbConfig::SQLite {
            path: root.join("cli.sqlite"),
            connection_id: None,
        },
    );
    profile.read_only_flag = read_only;
    let id = profile.id;
    state.add_profile_in_folder(profile, None);

    let data_id = if read_only {
        // A read-only profile cannot seed itself: seed through a writable
        // profile on the same file.
        let mut seed = ConnectionProfile::new(
            "seed",
            DbConfig::SQLite {
                path: root.join("cli.sqlite"),
                connection_id: None,
            },
        );
        seed.id = Uuid::new_v4();
        let seed_id = seed.id;
        state.add_profile_in_folder(seed, None);
        connect(&mut state, seed_id, &HeadlessConnectOptions::default()).expect("seed connects");
        seed_table(&state, seed_id);
        seed_id
    } else {
        connect(&mut state, id, &HeadlessConnectOptions::default()).expect("local connects");
        seed_table(&state, id);
        id
    };

    Fixture {
        state,
        root,
        data_id,
    }
}

fn seed_table(state: &AppState, id: Uuid) {
    for sql in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO t (name) VALUES ('a'), ('b'), ('c')",
    ] {
        state
            .connections()
            .get(&id)
            .expect("connected")
            .connection
            .execute(&QueryRequest::new(sql))
            .expect("seed statement runs");
    }
}

fn job(args: &[&str]) -> Job {
    let cli = Cli::try_parse_from(std::iter::once("dbflux").chain(args.iter().copied()))
        .expect("arguments parse");
    match cli.command {
        Some(Command::Query(args)) => args.into_job(),
        Some(Command::Run(args)) => args.into_job(),
        Some(Command::Export(args)) => args.into_job(),
        other => panic!("not a headless command: {other:?}"),
    }
}

impl Fixture {
    fn run(&mut self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let lookup = |name: &str| {
            env.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
        };
        let code = run_job(
            job(args),
            || Ok(&mut self.state),
            &lookup,
            &mut stdout,
            &mut stderr,
        );
        Output {
            code,
            stdout: String::from_utf8(stdout).expect("utf-8 stdout"),
            stderr: String::from_utf8(stderr).expect("utf-8 stderr"),
        }
    }

    fn count(&self) -> i64 {
        let result = self
            .state
            .connections()
            .get(&self.data_id)
            .expect("connected")
            .connection
            .execute(&QueryRequest::new("SELECT COUNT(*) FROM t"))
            .expect("count runs");
        match result.rows[0][0] {
            Value::Int(count) => count,
            ref other => panic!("unexpected count {other:?}"),
        }
    }
}

#[test]
fn query_prints_csv_rows_to_stdout_and_exits_zero() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT id, name FROM t ORDER BY id",
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "id,name\n1,a\n2,b\n3,c\n");
    assert_eq!(output.stderr, "");
}

#[test]
fn query_reads_the_statement_from_a_file() {
    let mut fixture = fixture(false);
    let file = fixture.root.join("q.sql");
    std::fs::write(&file, "SELECT name FROM t ORDER BY id LIMIT 1").expect("write query file");

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--file",
            &file.to_string_lossy(),
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "name\na\n");
}

#[test]
fn query_honours_the_format_flag() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT name FROM t WHERE id = 1",
            "--format",
            "json-compact",
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert!(output.stdout.contains("\"name\""), "{}", output.stdout);
    assert!(output.stdout.contains("\"a\""), "{}", output.stdout);
}

#[test]
fn a_format_the_result_shape_does_not_allow_is_a_configuration_error() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT name FROM t",
            "--format",
            "hex",
        ],
        &[],
    );

    assert_eq!(output.code, 2);
    assert_eq!(output.stdout, "");
    assert_eq!(
        output.stderr,
        "error: format 'hex' is not available for this result; allowed formats: csv, json, json-compact, markdown\n"
    );
}

#[test]
fn a_statement_without_rows_reports_affected_rows_on_stderr_only() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "UPDATE t SET name = 'z' WHERE id <= 2",
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "");
    assert_eq!(output.stderr, "2 rows affected\n");
}

#[test]
fn a_syntax_error_exits_one() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &["query", "--profile", "local", "--execute", "SELEC nothing"],
        &[],
    );

    assert_eq!(output.code, 1);
    assert_eq!(output.stdout, "");
    assert!(output.stderr.starts_with("error: "), "{}", output.stderr);
    assert_eq!(output.stderr.lines().count(), 1, "{}", output.stderr);
}

#[test]
fn an_unknown_profile_exits_two() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &["query", "--profile", "nope", "--execute", "SELECT 1"],
        &[],
    );

    assert_eq!(output.code, 2);
    assert_eq!(output.stdout, "");
    assert_eq!(
        output.stderr,
        "error: No saved connection profile matches 'nope'\n"
    );
}

#[test]
fn a_write_on_a_read_only_profile_exits_three_and_changes_nothing() {
    let mut fixture = fixture(true);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "DELETE FROM t WHERE id = 1",
        ],
        &[],
    );

    assert_eq!(output.code, 3, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "");
    assert!(output.stderr.starts_with("error: "), "{}", output.stderr);
    assert_eq!(fixture.count(), 3);
}

#[test]
fn delete_without_where_needs_confirm_dangerous() {
    let mut fixture = fixture(false);

    let refused = fixture.run(
        &["query", "--profile", "local", "--execute", "DELETE FROM t"],
        &[],
    );
    assert_eq!(refused.code, 3, "stderr: {}", refused.stderr);
    assert!(
        refused.stderr.contains("--confirm-dangerous"),
        "{}",
        refused.stderr
    );
    assert_eq!(fixture.count(), 3);

    let confirmed = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "DELETE FROM t",
            "--confirm-dangerous",
        ],
        &[],
    );
    assert_eq!(confirmed.code, 0, "stderr: {}", confirmed.stderr);
    assert_eq!(confirmed.stderr, "3 rows affected\n");
    assert_eq!(fixture.count(), 0);
}

#[test]
fn run_prints_each_statement_result_in_order() {
    let mut fixture = fixture(false);
    let file = fixture.root.join("script.sql");
    std::fs::write(
        &file,
        "SELECT name FROM t WHERE id = 1;\nSELECT name FROM t WHERE id = 2;\nSELECT name FROM t WHERE id = 3;\n",
    )
    .expect("write script");

    let output = fixture.run(&["run", "--profile", "local", &file.to_string_lossy()], &[]);

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "name\na\n\nname\nb\n\nname\nc\n");
}

#[test]
fn run_prints_completed_results_then_exits_one_on_the_first_failure() {
    let mut fixture = fixture(false);
    let file = fixture.root.join("script.sql");
    std::fs::write(
        &file,
        "SELECT name FROM t WHERE id = 1;\nSELECT * FROM missing_table;\nSELECT name FROM t WHERE id = 3;\n",
    )
    .expect("write script");

    let output = fixture.run(&["run", "--profile", "local", &file.to_string_lossy()], &[]);

    assert_eq!(output.code, 1);
    assert_eq!(output.stdout, "name\na\n");
    assert!(
        output.stderr.starts_with("error: statement 2 failed"),
        "{}",
        output.stderr
    );
}

#[test]
fn an_unreadable_file_exits_two() {
    let mut fixture = fixture(false);
    let missing = fixture.root.join("missing.sql");

    let output = fixture.run(
        &["run", "--profile", "local", &missing.to_string_lossy()],
        &[],
    );

    assert_eq!(output.code, 2);
    assert_eq!(output.stdout, "");
    assert!(
        output.stderr.starts_with("error: could not read"),
        "{}",
        output.stderr
    );
}

#[test]
fn export_writes_a_file_in_the_format_of_its_extension() {
    let mut fixture = fixture(false);
    let target = fixture.root.join("out.csv");

    let output = fixture.run(
        &[
            "export",
            "--profile",
            "local",
            "--execute",
            "SELECT id, name FROM t ORDER BY id",
            "--output",
            &target.to_string_lossy(),
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "");
    assert_eq!(
        std::fs::read_to_string(&target).expect("export file"),
        "id,name\n1,a\n2,b\n3,c\n"
    );
}

#[test]
fn export_format_flag_overrides_the_extension() {
    let mut fixture = fixture(false);
    let target = fixture.root.join("out.data");

    let output = fixture.run(
        &[
            "export",
            "--profile",
            "local",
            "--execute",
            "SELECT name FROM t WHERE id = 1",
            "--output",
            &target.to_string_lossy(),
            "--format",
            "markdown",
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    let content = std::fs::read_to_string(&target).expect("export file");
    assert!(content.contains("| name |"), "{content}");
}

#[test]
fn export_without_a_known_extension_or_format_exits_two_and_writes_nothing() {
    let mut fixture = fixture(false);
    let target = fixture.root.join("out.data");

    let output = fixture.run(
        &[
            "export",
            "--profile",
            "local",
            "--execute",
            "SELECT 1",
            "--output",
            &target.to_string_lossy(),
        ],
        &[],
    );

    assert_eq!(output.code, 2);
    assert!(output.stderr.starts_with("error: "), "{}", output.stderr);
    assert!(output.stderr.contains("--format"), "{}", output.stderr);
    assert!(!target.exists());
}

#[test]
fn an_unset_password_variable_exits_two() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT 1",
            "--password-env",
            "DBFLUX_TEST_PASSWORD",
        ],
        &[],
    );

    assert_eq!(output.code, 2);
    assert_eq!(output.stdout, "");
    assert_eq!(
        output.stderr,
        "error: environment variable DBFLUX_TEST_PASSWORD is not set or is empty\n"
    );
}

#[test]
fn an_empty_password_variable_exits_two() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT 1",
            "--password-env",
            "DBFLUX_TEST_PASSWORD",
        ],
        &[("DBFLUX_TEST_PASSWORD", "")],
    );

    assert_eq!(output.code, 2);
}

#[test]
fn a_password_echoed_in_an_error_is_printed_redacted() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT * FROM hunter2secret",
            "--password-env",
            "DBFLUX_TEST_PASSWORD",
        ],
        &[("DBFLUX_TEST_PASSWORD", "hunter2secret")],
    );

    assert_eq!(output.code, 1);
    assert!(
        !output.stderr.contains("hunter2secret"),
        "{}",
        output.stderr
    );
    assert!(output.stderr.contains("[redacted]"), "{}", output.stderr);
}

#[test]
fn result_cell_values_are_printed_as_they_are() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT 'hunter2secret' AS value",
            "--password-env",
            "DBFLUX_TEST_PASSWORD",
        ],
        &[("DBFLUX_TEST_PASSWORD", "hunter2secret")],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "value\nhunter2secret\n");
}
