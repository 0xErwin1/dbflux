use std::path::PathBuf;

use clap::Parser;
use dbflux_app::AppState;
use dbflux_app::headless::{HeadlessConnectOptions, connect, open_app_state_with_runtime};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{ConnectionProfile, DbConfig, DbError, QueryRequest, SecretStore, Value};
use dbflux_storage::bootstrap::StorageRuntime;
use uuid::Uuid;

use super::job::Job;
use super::run::{StopOnDrop, run_job};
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

    /// Runs with `stdout` supplied by the caller; returns the exit code and
    /// what reached stderr.
    fn run_into(&mut self, args: &[&str], stdout: &mut dyn std::io::Write) -> (i32, String) {
        let mut stderr = Vec::new();
        let code = run_job(
            job(args),
            || Ok(&mut self.state),
            &|_: &str| None,
            stdout,
            &mut stderr,
        );
        (code, String::from_utf8(stderr).expect("utf-8 stderr"))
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

#[cfg(unix)]
fn write_secret_file(path: &std::path::Path, content: &str) {
    use std::os::unix::fs::PermissionsExt;

    std::fs::write(path, content).expect("write secret file");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .expect("restrict secret file");
}

#[cfg(unix)]
#[test]
fn a_value_ref_password_echoed_in_a_query_error_is_printed_redacted() {
    let mut fixture = fixture(false);
    let secret_file = fixture.root.join("secret.txt");
    write_secret_file(&secret_file, "vrefpw4242\n");
    let mut profile = ConnectionProfile::new(
        "valued",
        DbConfig::SQLite {
            path: fixture.root.join("cli.sqlite"),
            connection_id: None,
        },
    );
    profile.value_refs.insert(
        "password".to_string(),
        dbflux_core::values::ValueRef::file(secret_file.to_string_lossy(), None),
    );
    fixture.state.add_profile_in_folder(profile, None);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "valued",
            "--execute",
            "SELECT * FROM vrefpw4242",
        ],
        &[],
    );

    assert_eq!(output.code, 1, "stderr: {}", output.stderr);
    assert!(!output.stderr.contains("vrefpw4242"), "{}", output.stderr);
    assert!(output.stderr.contains("[redacted]"), "{}", output.stderr);
}

struct FixedKeyring(&'static str);

impl SecretStore for FixedKeyring {
    fn is_available(&self) -> bool {
        true
    }

    fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        Ok(Some(SecretString::from(self.0.to_string())))
    }

    fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
        Ok(())
    }

    fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
        Ok(())
    }
}

#[test]
fn a_connect_failure_echoing_the_keyring_password_is_printed_redacted() {
    let mut fixture = fixture(false);
    *fixture.state.secret_store().write().expect("secret store") =
        Box::new(FixedKeyring("keyringpw31"));
    // SQLite never reads the keyring, so the profile is a PostgreSQL one that
    // saves its password; its host repeats the password so the failed connect
    // echoes it.
    let mut profile = ConnectionProfile::new("keyed", DbConfig::default_postgres());
    profile.save_password = true;
    if let DbConfig::Postgres { host, .. } = &mut profile.config {
        *host = "keyringpw31.invalid".to_string();
    }
    fixture.state.add_profile_in_folder(profile, None);

    let output = fixture.run(
        &["query", "--profile", "keyed", "--execute", "SELECT 1"],
        &[],
    );

    assert_eq!(output.code, 1, "stderr: {}", output.stderr);
    assert!(!output.stderr.contains("keyringpw31"), "{}", output.stderr);
    assert!(output.stderr.contains("error: "), "{}", output.stderr);
}

#[test]
fn credentials_in_a_uri_echoed_in_an_error_are_printed_redacted() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT * FROM \"postgres://bob:uripw77@db.example/app\"",
        ],
        &[],
    );

    assert_eq!(output.code, 1, "stderr: {}", output.stderr);
    assert!(!output.stderr.contains("uripw77"), "{}", output.stderr);
}

#[test]
fn a_one_letter_password_never_mangles_the_error_prefix() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELEC nothing",
            "--password-env",
            "DBFLUX_TEST_PASSWORD",
        ],
        &[("DBFLUX_TEST_PASSWORD", "e")],
    );

    assert_eq!(output.code, 1);
    assert!(output.stderr.starts_with("error: "), "{}", output.stderr);
}

struct BrokenPipe;

impl std::io::Write for BrokenPipe {
    fn write(&mut self, _buffer: &[u8]) -> std::io::Result<usize> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::ErrorKind::BrokenPipe.into())
    }
}

#[test]
fn a_closed_stdout_ends_the_command_quietly_with_exit_zero() {
    let mut fixture = fixture(false);

    let (code, stderr) = fixture.run_into(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT name FROM t",
        ],
        &mut BrokenPipe,
    );

    assert_eq!(code, 0, "stderr: {stderr}");
    assert_eq!(stderr, "");
}

#[test]
fn a_script_with_a_dangerous_later_statement_runs_nothing_and_exits_three() {
    let mut fixture = fixture(false);
    let file = fixture.root.join("script.sql");
    std::fs::write(
        &file,
        "UPDATE t SET name = 'z' WHERE id = 1;\nDELETE FROM t;\n",
    )
    .expect("write script");

    let output = fixture.run(&["run", "--profile", "local", &file.to_string_lossy()], &[]);

    assert_eq!(output.code, 3, "stderr: {}", output.stderr);
    assert_eq!(output.stdout, "");
    assert_eq!(fixture.count(), 3);
    let renamed = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT COUNT(*) FROM t WHERE name = 'z'",
        ],
        &[],
    );
    assert_eq!(renamed.stdout, "COUNT(*)\n0\n", "{}", renamed.stderr);
}

#[test]
fn an_empty_statement_is_a_configuration_error() {
    let mut fixture = fixture(false);

    let output = fixture.run(&["query", "--profile", "local", "--execute", "   "], &[]);

    assert_eq!(output.code, 2);
    assert_eq!(output.stdout, "");
    assert_eq!(output.stderr, "error: there is no statement to run\n");

    let file = fixture.root.join("empty.sql");
    std::fs::write(&file, "  ;  \n").expect("write script");
    let script = fixture.run(&["run", "--profile", "local", &file.to_string_lossy()], &[]);
    assert_eq!(script.code, 2);
    assert_eq!(script.stderr, "error: there is no statement to run\n");
}

fn confirm_scripts_as_a_whole(fixture: &mut Fixture) {
    let mut settings = fixture.state.general_settings().clone();
    settings.confirm_dangerous_queries = true;
    settings.dangerous_requires_where = false;
    settings.dangerous_requires_preview = false;
    fixture.state.update_general_settings(settings);
}

#[test]
fn a_script_dangerous_only_as_a_whole_needs_confirm_dangerous() {
    let mut fixture = fixture(false);
    confirm_scripts_as_a_whole(&mut fixture);
    let file = fixture.root.join("script.sql");
    std::fs::write(&file, "DELETE FROM t; SELECT 1").expect("write script");
    let path = file.to_string_lossy().to_string();

    let refused = fixture.run(&["run", "--profile", "local", &path], &[]);
    assert_eq!(refused.code, 3, "stderr: {}", refused.stderr);
    assert_eq!(fixture.count(), 3);

    let confirmed = fixture.run(
        &["run", "--profile", "local", &path, "--confirm-dangerous"],
        &[],
    );
    assert_eq!(confirmed.code, 0, "stderr: {}", confirmed.stderr);
    assert_eq!(fixture.count(), 0);
}

#[test]
fn managed_hosts_are_stopped_on_a_normal_exit_and_on_a_panic() {
    let stops = std::cell::Cell::new(0);
    drop(StopOnDrop(|| stops.set(stops.get() + 1)));
    assert_eq!(stops.get(), 1);

    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = StopOnDrop(|| stops.set(stops.get() + 1));
        panic!("a command panicked");
    }));
    assert!(unwound.is_err());
    assert_eq!(stops.get(), 2);
}

/// Accepts every write and fails the flush with an error other than a closed
/// pipe, like a destination that rejects the last buffered bytes.
struct FailingFlush;

impl std::io::Write for FailingFlush {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::Error::other("disk full"))
    }
}

#[test]
fn a_failed_flush_of_the_result_is_reported_and_exits_one() {
    let mut fixture = fixture(false);

    let (code, stderr) = fixture.run_into(
        &[
            "query",
            "--profile",
            "local",
            "--execute",
            "SELECT name FROM t",
        ],
        &mut FailingFlush,
    );

    assert_eq!(code, 1, "stderr: {stderr}");
    assert!(stderr.starts_with("error: "), "{stderr}");
    assert!(stderr.contains("disk full"), "{stderr}");
}

#[test]
fn a_registered_value_equal_to_a_uri_scheme_does_not_hide_the_uri_password() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--password-env",
            "PW",
            "--execute",
            "SELECT * FROM \"postgres://bob:uripw88@db.example/app\"",
        ],
        &[("PW", "postgres")],
    );

    assert_eq!(output.code, 1, "stderr: {}", output.stderr);
    assert!(!output.stderr.contains("uripw88"), "{}", output.stderr);
}

#[test]
fn a_registered_password_with_a_space_inside_a_uri_is_redacted_whole() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--password-env",
            "PW",
            "--execute",
            "SELECT * FROM \"postgres://bob:p@ss word@db.example/app\"",
        ],
        &[("PW", "p@ss word")],
    );

    assert_eq!(output.code, 1, "stderr: {}", output.stderr);
    assert!(!output.stderr.contains("ss word"), "{}", output.stderr);
    assert!(output.stderr.contains("[redacted]"), "{}", output.stderr);
}

#[test]
fn json_result_sets_are_separated_by_a_blank_line() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--format",
            "json",
            "--execute",
            "SELECT 1 AS a; SELECT 2 AS b",
        ],
        &[],
    );

    assert_eq!(output.code, 0, "stderr: {}", output.stderr);
    assert!(output.stdout.contains("]\n\n["), "{:?}", output.stdout);
    assert!(output.stdout.ends_with('\n'), "{:?}", output.stdout);
}

#[test]
fn a_broken_pipe_inside_a_json_error_is_a_closed_reader() {
    let json_error = serde_json::Error::io(std::io::ErrorKind::BrokenPipe.into());
    let export_error = dbflux_export::ExportError::Json(json_error);

    assert!(super::run::is_broken_pipe(&export_error));
}

#[test]
fn a_registered_value_that_overlaps_itself_is_redacted_whole() {
    let mut fixture = fixture(false);

    let output = fixture.run(
        &[
            "query",
            "--profile",
            "local",
            "--password-env",
            "PW",
            "--execute",
            "SELECT * FROM apasswordapassworda",
        ],
        &[("PW", "apassworda")],
    );

    assert_eq!(output.code, 1, "stderr: {}", output.stderr);
    assert!(!output.stderr.contains("password"), "{}", output.stderr);
}
