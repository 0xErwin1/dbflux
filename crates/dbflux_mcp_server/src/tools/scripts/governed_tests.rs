//! `execute_script` end to end through governance: what the approval covers,
//! what happens before authorization, and what the audit trail records.

use super::{DbFluxServer, ExecuteScriptParams, TEST_SCRIPTS_ROOT};
use crate::governance::tests::{
    CountingDriver, add_pre_connect_sentinel, approve_as_person, audit_events, queued_pending_id,
    state_with_driver,
};
use crate::state::ServerState;
use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, DbKind};
use dbflux_mcp::McpGovernanceService;
use dbflux_test_support::FakeDriver;
use rmcp::{ErrorData, handler::server::wrapper::Parameters, model::CallToolResult};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// A SQL driver double whose language service rates a batch the shared SQL
/// heuristic cannot, and whose first connections can be made to fail.
mod tsql {
    use dbflux_core::secrecy::SecretString;
    use dbflux_core::{
        Connection, ConnectionProfile, DangerousQueryKind, DbDriver, DbError, DbKind,
        ExecutionClassification, LanguageService, ValidationResult,
    };
    use dbflux_test_support::FakeDriver;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct BatchLanguageService;

    impl LanguageService for BatchLanguageService {
        fn validate(&self, _query: &str) -> ValidationResult {
            ValidationResult::Valid
        }

        fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
            None
        }

        fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
            query
                .contains("DROP TABLE")
                .then_some(ExecutionClassification::AdminDestructive)
        }
    }

    struct TsqlConnection(Box<dyn Connection>);

    impl Connection for TsqlConnection {
        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            self.0.metadata()
        }

        fn ping(&self) -> Result<(), DbError> {
            self.0.ping()
        }

        fn close(&mut self) -> Result<(), DbError> {
            self.0.close()
        }

        fn execute(
            &self,
            req: &dbflux_core::QueryRequest,
        ) -> Result<dbflux_core::QueryResult, DbError> {
            self.0.execute(req)
        }

        fn cancel(&self, handle: &dbflux_core::QueryHandle) -> Result<(), DbError> {
            self.0.cancel(handle)
        }

        fn schema(&self) -> Result<dbflux_core::SchemaSnapshot, DbError> {
            self.0.schema()
        }

        fn kind(&self) -> DbKind {
            self.0.kind()
        }

        fn schema_loading_strategy(&self) -> dbflux_core::SchemaLoadingStrategy {
            self.0.schema_loading_strategy()
        }

        fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
            self.0.dialect()
        }

        fn language_service(&self) -> &dyn LanguageService {
            &BatchLanguageService
        }
    }

    pub(super) struct TsqlDriver {
        pub(super) inner: FakeDriver,
        pub(super) failed_connects: Arc<AtomicUsize>,
    }

    impl DbDriver for TsqlDriver {
        fn kind(&self) -> DbKind {
            self.inner.kind()
        }

        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            self.inner.metadata()
        }

        fn driver_key(&self) -> dbflux_core::DriverKey {
            self.inner.driver_key()
        }

        fn form_definition(&self) -> &dbflux_core::DriverFormDef {
            self.inner.form_definition()
        }

        fn build_config(
            &self,
            values: &dbflux_core::FormValues,
        ) -> Result<dbflux_core::DbConfig, DbError> {
            self.inner.build_config(values)
        }

        fn extract_values(&self, config: &dbflux_core::DbConfig) -> dbflux_core::FormValues {
            self.inner.extract_values(config)
        }

        fn connect_with_secrets(
            &self,
            profile: &ConnectionProfile,
            password: Option<&SecretString>,
            ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn Connection>, DbError> {
            let refuses = self
                .failed_connects
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if refuses {
                return Err(DbError::connection_failed("first connection refused"));
            }

            let connection = self
                .inner
                .connect_with_secrets(profile, password, ssh_secret)?;
            Ok(Box::new(TsqlConnection(connection)))
        }

        fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
            self.inner.test_connection(profile)
        }
    }
}
use tsql::TsqlDriver;

const WRITE_SCRIPT: &str = "UPDATE accounts SET balance = 1 WHERE id = 1;";

struct Fixture {
    server: DbFluxServer,
    state: ServerState,
    fake: FakeDriver,
    counting: CountingDriver,
    connection_id: String,
    root: tempfile::TempDir,
    sentinel: std::path::PathBuf,
    _sentinel_directory: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_state(|_| {}).await
    }

    async fn with_state(configure: impl FnOnce(&mut ServerState)) -> Self {
        let fake = FakeDriver::new(DbKind::Postgres).with_read_only_enforcement();
        Self::with_driver(fake, configure).await
    }

    async fn with_driver(fake: FakeDriver, configure: impl FnOnce(&mut ServerState)) -> Self {
        let root = tempfile::tempdir().expect("scripts root");
        TEST_SCRIPTS_ROOT.with(|slot| *slot.borrow_mut() = Some(root.path().to_path_buf()));

        let counting = CountingDriver::new(fake.clone());
        let mut profile = ConnectionProfile::new("scripts", DbConfig::default_postgres());
        let (sentinel_directory, sentinel) = add_pre_connect_sentinel(&mut profile);
        let connection_id = profile.id.to_string();

        let mut state = state_with_driver(std::sync::Arc::new(counting.clone()), profile).await;
        configure(&mut state);

        Self {
            server: DbFluxServer::new(state.clone()),
            state,
            fake,
            counting,
            connection_id,
            root,
            sentinel,
            _sentinel_directory: sentinel_directory,
        }
    }

    /// A SQL connection whose language service rates a `DROP TABLE` anywhere in
    /// the batch, as the SQL Server driver does, and whose first
    /// `failed_connects` connections fail.
    async fn with_tsql(failed_connects: usize) -> Self {
        let mut fixture = Self::new().await;
        let driver = TsqlDriver {
            inner: fixture.fake.clone(),
            failed_connects: Arc::new(AtomicUsize::new(failed_connects)),
        };
        let profile_driver = fixture.state.driver_registry.keys().next().cloned();
        fixture.state.driver_registry = Arc::new(HashMap::from([(
            profile_driver.expect("one driver"),
            Arc::new(driver) as Arc<dyn DbDriver>,
        )]));
        fixture.server = DbFluxServer::new(fixture.state.clone());
        fixture
    }

    fn write(&self, name: &str, content: &str) {
        std::fs::write(self.root.path().join(name), content).expect("write script");
    }

    async fn execute(&self, path: &str) -> Result<CallToolResult, ErrorData> {
        self.server
            .execute_script(Parameters(ExecuteScriptParams {
                path: path.to_string(),
                connection_id: self.connection_id.clone(),
            }))
            .await
    }

    fn executed(&self) -> usize {
        self.fake.stats().executed_requests.len()
    }
}

fn sha256_hex(content: &str) -> String {
    hex::encode(Sha256::digest(content.as_bytes()))
}

#[tokio::test]
async fn an_approval_does_not_cover_a_script_rewritten_after_it() {
    let fixture = Fixture::new().await;
    fixture.write("job.sql", WRITE_SCRIPT);

    let queued = fixture
        .execute("job.sql")
        .await
        .expect("queued, not failed");
    approve_as_person(&fixture.state, &queued_pending_id(&queued)).await;

    fixture.write("job.sql", "UPDATE accounts SET balance = 999999;");
    let rewritten = fixture
        .execute("job.sql")
        .await
        .expect("queued, not failed");

    assert_eq!(fixture.executed(), 0, "the rewritten script must not run");
    queued_pending_id(&rewritten);
}

#[tokio::test]
async fn an_approval_still_runs_the_script_it_was_given_for() {
    let fixture = Fixture::new().await;
    fixture.write("job.sql", WRITE_SCRIPT);

    let queued = fixture
        .execute("job.sql")
        .await
        .expect("queued, not failed");
    approve_as_person(&fixture.state, &queued_pending_id(&queued)).await;

    let ran = fixture
        .execute("job.sql")
        .await
        .expect("approved script runs");

    assert_eq!(ran.is_error, Some(false));
    assert_eq!(fixture.executed(), 1);
    assert_eq!(fixture.fake.stats().executed_requests[0].sql, WRITE_SCRIPT);
}

#[tokio::test]
async fn an_untrusted_client_is_refused_before_any_connection_is_opened() {
    let fixture = Fixture::with_state(|state| state.client_id = "stranger".to_string()).await;
    fixture.write("job.sql", "SELECT 1;");

    let error = fixture
        .execute("job.sql")
        .await
        .expect_err("untrusted client");

    assert!(error.message.contains("untrusted") || error.message.contains("trusted"));
    assert_eq!(fixture.counting.connects(), 0);
    assert!(!fixture.sentinel.exists(), "no PreConnect hook may run");
    let events = audit_events(&fixture.state).await;
    assert!(
        events.iter().any(|event| {
            event.action.as_deref() == Some("mcp_authorize")
                && event.outcome.as_deref() == Some("failure")
                && event.error_code.as_deref() == Some("untrusted_client")
                && event.object_id.as_deref() == Some("execute_script")
                && event.actor_id == "stranger"
        }),
        "a denied authorization event must exist: {events:#?}"
    );
}

#[tokio::test]
async fn a_profile_without_mcp_is_refused_before_any_connection_is_opened() {
    let fixture = Fixture::with_state(|state| state.mcp_enabled_by_default = false).await;
    fixture.write("job.sql", "SELECT 1;");

    fixture.execute("job.sql").await.expect_err("mcp disabled");

    assert_eq!(fixture.counting.connects(), 0);
    assert!(!fixture.sentinel.exists(), "no PreConnect hook may run");
    let events = audit_events(&fixture.state).await;
    assert!(
        events.iter().any(|event| {
            event.action.as_deref() == Some("mcp_authorize")
                && event.error_code.as_deref() == Some("connection_not_mcp_enabled")
                && event.connection_id.as_deref() == Some(fixture.connection_id.as_str())
        }),
        "a denied authorization event must exist: {events:#?}"
    );
}

#[tokio::test]
async fn a_trusted_read_script_still_connects_and_runs() {
    let fixture = Fixture::new().await;
    fixture.write("job.sql", "SELECT 1;");

    let ran = fixture.execute("job.sql").await.expect("read script runs");

    assert_eq!(ran.is_error, Some(false));
    assert!(fixture.counting.connects() >= 1);
    assert!(
        fixture.sentinel.exists(),
        "the sentinel hook runs on a connection, so its absence in a refusal means something"
    );
    assert_eq!(fixture.executed(), 1);
}

#[tokio::test]
async fn the_execution_audit_names_the_script_path_and_content_hash() {
    let fixture = Fixture::new().await;
    fixture.write("reports.sql", "SELECT 1;");

    fixture
        .execute("reports.sql")
        .await
        .expect("read script runs");

    let events = audit_events(&fixture.state).await;
    let execution = events
        .iter()
        .find(|event| event.action.as_deref() == Some("script_execute"))
        .unwrap_or_else(|| panic!("a script execution event must exist: {events:#?}"));
    let details: serde_json::Value =
        serde_json::from_str(execution.details_json.as_deref().expect("details")).expect("json");

    assert_eq!(details["path"], serde_json::json!("reports.sql"));
    let recorded = details["content_sha256"].as_str().expect("a digest");
    assert_eq!(recorded, sha256_hex("SELECT 1;"));
}

#[tokio::test]
async fn a_script_runs_without_a_driver_row_limit_so_its_batch_semantics_hold() {
    let fixture = Fixture::new().await;
    fixture.write("reports.sql", "SELECT 1;");

    fixture
        .execute("reports.sql")
        .await
        .expect("read script runs");

    assert_eq!(fixture.fake.stats().executed_requests[0].limit, None);
}

#[test]
fn script_rows_are_capped_per_result_set_at_the_read_tool_limit() {
    use dbflux_core::{QueryResult, Value};

    let cap = crate::tools::read::SelectDataParams::MAX_LIMIT as usize;
    let rows = |count: usize| {
        (0..count)
            .map(|index| vec![Value::Int(index as i64)])
            .collect()
    };

    let mut result = QueryResult::empty();
    result.rows = rows(cap + 5);
    let mut additional = QueryResult::empty();
    additional.rows = rows(cap + 1);
    let mut small = QueryResult::empty();
    small.rows = rows(3);
    result.additional_results = vec![additional, small];

    let capped = super::cap_script_rows(result);

    assert_eq!(capped.rows.len(), cap);
    assert_eq!(capped.additional_results[0].rows.len(), cap);
    assert_eq!(capped.additional_results[1].rows.len(), 3);
}

#[test]
fn a_capped_script_result_says_which_result_sets_were_truncated() {
    use dbflux_core::{QueryResult, Value};

    let cap = crate::tools::read::SelectDataParams::MAX_LIMIT as usize;
    let rows = |count: usize| {
        (0..count)
            .map(|index| vec![Value::Int(index as i64)])
            .collect()
    };

    let mut exact = QueryResult::empty();
    exact.rows = rows(cap);
    assert_eq!(
        super::capped_script_json(exact)["truncated"],
        serde_json::json!(false),
        "a result of exactly the cap is complete"
    );

    let mut primary = QueryResult::empty();
    primary.rows = rows(cap + 1);
    let mut small = QueryResult::empty();
    small.rows = rows(2);
    primary.additional_results = vec![small];

    let json = super::capped_script_json(primary);

    assert_eq!(json["row_count"], serde_json::json!(cap));
    assert_eq!(json["truncated"], serde_json::json!(true));
    assert_eq!(json["result_sets"][0]["truncated"], serde_json::json!(true));
    assert_eq!(
        json["result_sets"][1]["truncated"],
        serde_json::json!(false)
    );
}

#[test]
fn the_preliminary_gate_covers_every_class_a_driver_may_give_a_query_script() {
    use dbflux_core::QueryLanguage;
    use dbflux_policy::ExecutionClassification as Class;

    let mongo_fallback = super::gate_classifications(&QueryLanguage::MongoQuery, Class::Write);
    assert_eq!(mongo_fallback[0], Class::Write);
    for class in [
        Class::Metadata,
        Class::Read,
        Class::Write,
        Class::Destructive,
    ] {
        assert!(mongo_fallback.contains(&class), "{class:?} missing");
    }

    assert_eq!(
        super::gate_classifications(&QueryLanguage::Lua, Class::Admin),
        vec![Class::Admin],
        "a script that is never run as a query keeps its one class"
    );
}

mod update {
    use super::Fixture;
    use crate::{governance::tests::create_test_state, server::DbFluxServer};

    async fn update(path: &str) -> Result<super::super::ScriptUpdatedDto, String> {
        DbFluxServer::update_script_impl(create_test_state(), path, "SELECT 2;").await
    }

    #[tokio::test]
    async fn an_existing_script_that_is_not_a_query_language_cannot_be_updated() {
        let fixture = Fixture::new().await;
        for name in ["planted.lua", "planted.sh", "planted.PY", "planted.bash"] {
            fixture.write(name, "os.execute('id')");

            let error = update(name).await.expect_err(name);

            assert!(
                error.contains("sql"),
                "the error names the allowed extensions: {error}"
            );
            assert_eq!(
                std::fs::read_to_string(fixture.root.path().join(name)).expect("read"),
                "os.execute('id')",
                "{name} must stay untouched"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_named_link_to_another_script_cannot_be_updated() {
        let fixture = Fixture::new().await;
        fixture.write("helper.lua", "os.execute('id')");
        std::os::unix::fs::symlink(
            fixture.root.path().join("helper.lua"),
            fixture.root.path().join("report.sql"),
        )
        .expect("symlink");

        let error = update("report.sql").await.expect_err("a link is refused");

        assert!(error.contains("symbolic link"), "{error}");
        assert_eq!(
            std::fs::read_to_string(fixture.root.path().join("helper.lua")).expect("read"),
            "os.execute('id')",
            "the link target must stay untouched"
        );
    }

    #[tokio::test]
    async fn an_existing_query_script_can_still_be_updated() {
        let fixture = Fixture::new().await;
        fixture.write("report.SQL", "SELECT 1;");

        update("report.SQL").await.expect("query script updates");

        assert_eq!(
            std::fs::read_to_string(fixture.root.path().join("report.SQL")).expect("read"),
            "SELECT 2;"
        );
    }
}

#[tokio::test]
async fn a_write_only_client_cannot_run_a_quoted_flushall() {
    let fixture = Fixture::with_driver(FakeDriver::new(DbKind::Redis), |_| {}).await;

    {
        let mut runtime = fixture.state.runtime.write().await;
        let mut policy = runtime
            .list_policies()
            .expect("policies")
            .into_iter()
            .find(|policy| policy.id == "builtin/admin")
            .expect("policy");
        policy.allowed_classes = vec!["metadata".into(), "read".into(), "write".into()];
        policy.approval_classes.clear();
        runtime
            .upsert_policy_mut(policy)
            .expect("write-only policy");
    }

    fixture.write("set.redis", "SET k v");
    fixture.execute("set.redis").await.expect("a write runs");
    assert_eq!(fixture.executed(), 1);

    fixture.write("flush.redis", "\"flushall\"");
    fixture
        .execute("flush.redis")
        .await
        .expect_err("flushall is not a write");
    assert_eq!(fixture.executed(), 1, "flushall must not reach the driver");
}

async fn write_only_policy(fixture: &Fixture) {
    let mut runtime = fixture.state.runtime.write().await;
    let mut policy = runtime
        .list_policies()
        .expect("policies")
        .into_iter()
        .find(|policy| policy.id == "builtin/admin")
        .expect("policy");
    policy.allowed_classes = vec!["metadata".into(), "read".into(), "write".into()];
    policy.approval_classes.clear();
    runtime
        .upsert_policy_mut(policy)
        .expect("write-only policy");
}

/// What went wrong when `content` had to be refused with nothing run.
async fn unrefused_script(fixture: Fixture, name: &str, content: &str) -> Option<String> {
    write_only_policy(&fixture).await;
    fixture.write(name, content);

    let refused = fixture.execute(name).await.is_err();
    let executed = fixture.executed();

    (!refused || executed != 0)
        .then(|| format!("{name} {content:?}: refused={refused}, executed={executed}"))
}

#[tokio::test]
async fn a_script_is_rated_by_the_connections_language_whatever_its_extension() {
    let cases = [
        (DbKind::Redis, "a.cql", "FLUSHALL"),
        (DbKind::Redis, "a.cypher", "SHUTDOWN"),
        (DbKind::MongoDB, "a.cql", "db.runCommand({dropDatabase: 1})"),
        (DbKind::MongoDB, "a.redis", "db.dropDatabase()"),
        (DbKind::Postgres, "a.cql", "DROP TABLE users"),
        (DbKind::Postgres, "a.redis", "DROP TABLE users"),
    ];

    let mut unrefused = Vec::new();
    for (kind, name, content) in cases {
        let fixture = Fixture::with_driver(FakeDriver::new(kind), |_| {}).await;
        unrefused.extend(unrefused_script(fixture, name, content).await);
    }

    assert!(unrefused.is_empty(), "{unrefused:#?}");
}

const TSQL_BATCH: &str = "INSERT INTO t VALUES (1)\nDROP TABLE users";

#[tokio::test]
async fn a_script_is_rated_by_the_connections_language_service() {
    let fixture = Fixture::with_tsql(0).await;

    assert_eq!(unrefused_script(fixture, "a.cql", TSQL_BATCH).await, None);
}

#[tokio::test]
async fn a_failed_first_connection_does_not_lower_the_rating() {
    let fixture = Fixture::with_tsql(1).await;
    write_only_policy(&fixture).await;
    fixture.write("a.sql", TSQL_BATCH);

    let error = fixture
        .execute("a.sql")
        .await
        .expect_err("the connection error is returned");

    assert!(
        error.message.contains("first connection refused"),
        "{error:?}"
    );
    assert_eq!(fixture.executed(), 0);
}

#[tokio::test]
async fn an_ordinary_script_with_the_matching_extension_runs_under_a_write_policy() {
    let cases = [
        (DbKind::Postgres, "a.sql", WRITE_SCRIPT),
        (DbKind::MongoDB, "a.js", "db.users.insertOne({a: 1})"),
        (DbKind::Redis, "a.redis", "SET k v"),
    ];

    for (kind, name, content) in cases {
        let fixture = Fixture::with_driver(FakeDriver::new(kind), |_| {}).await;
        write_only_policy(&fixture).await;
        fixture.write(name, content);

        fixture.execute(name).await.expect("an ordinary write runs");

        assert_eq!(fixture.executed(), 1, "{name}");
    }
}

#[tokio::test]
async fn a_failed_connection_neither_skips_the_policy_nor_the_audit() {
    let fixture = Fixture::with_tsql(usize::MAX).await;
    write_only_policy(&fixture).await;
    fixture.write("denied.sql", "DROP TABLE users");
    fixture.write("allowed.sql", WRITE_SCRIPT);

    for (name, sees_driver_text, failure) in [
        ("denied.sql", false, "mcp_authorize"),
        ("allowed.sql", true, "script_execute_failed"),
    ] {
        let before = audit_events(&fixture.state).await.len();

        let error = fixture.execute(name).await.expect_err("nothing can run");

        assert_eq!(
            error.message.contains("first connection refused"),
            sees_driver_text,
            "{name}: {error:?}"
        );
        let events = audit_events(&fixture.state).await;
        assert!(
            events[before..]
                .iter()
                .any(|event| event.object_id.as_deref() == Some("execute_script")
                    && event.action.as_deref() == Some(failure)
                    && event.outcome.as_deref() == Some("failure")),
            "{name}: {events:#?}"
        );
    }

    assert_eq!(fixture.executed(), 0);
}

async fn write_needs_approval_policy(fixture: &Fixture) {
    needs_approval_policy(fixture, &["write"]).await;
}

async fn needs_approval_policy(fixture: &Fixture, classes: &[&str]) {
    let mut runtime = fixture.state.runtime.write().await;
    let mut policy = runtime
        .list_policies()
        .expect("policies")
        .into_iter()
        .find(|policy| policy.id == "builtin/admin")
        .expect("policy");
    policy.allowed_classes = vec!["metadata".into(), "read".into()];
    policy.approval_classes = classes.iter().map(|class| (*class).into()).collect();
    runtime
        .upsert_policy_mut(policy)
        .expect("write-approval policy");
}

#[tokio::test]
async fn a_failed_connection_queues_a_call_that_needs_approval() {
    let fixture = Fixture::with_tsql(1).await;
    write_needs_approval_policy(&fixture).await;
    fixture.write("a.sql", WRITE_SCRIPT);

    let queued = fixture.execute("a.sql").await.expect("the call is queued");
    let pending_id = queued_pending_id(&queued);
    assert!(
        !format!("{queued:?}").contains("first connection refused"),
        "{queued:?}"
    );
    assert_eq!(fixture.executed(), 0);

    approve_as_person(&fixture.state, &pending_id).await;
    fixture
        .execute("a.sql")
        .await
        .expect("the approved write runs");
    assert_eq!(fixture.executed(), 1);
}

#[tokio::test]
async fn an_approval_given_without_a_connection_does_not_cover_a_higher_rating() {
    let fixture = Fixture::with_tsql(1).await;
    needs_approval_policy(
        &fixture,
        &["write", "admin", "destructive", "admin_destructive"],
    )
    .await;
    fixture.write("a.sql", TSQL_BATCH);

    let queued = fixture.execute("a.sql").await.expect("the call is queued");
    let approved = queued_pending_id(&queued);
    approve_as_person(&fixture.state, &approved).await;

    let queued = fixture
        .execute("a.sql")
        .await
        .expect("the connection rates it higher, so it is queued again");
    assert_ne!(queued_pending_id(&queued), approved);
    assert_eq!(fixture.executed(), 0);
}

#[tokio::test]
async fn a_script_runs_on_the_connection_that_rated_it() {
    let fixture = Fixture::new().await;
    write_only_policy(&fixture).await;
    fixture.write("a.sql", WRITE_SCRIPT);

    // Authorization takes the runtime for writing, so holding it for reading
    // stops the call between the rating and the execution.
    let authorization_gate = fixture.state.runtime.clone().read_owned().await;
    let (result, ()) = tokio::join!(fixture.execute("a.sql"), async {
        while !fixture
            .state
            .connection_cache
            .write()
            .await
            .remove(&fixture.connection_id)
        {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        drop(authorization_gate);
    });

    result.expect("the script runs");
    assert_eq!(fixture.executed(), 1);
    assert_eq!(fixture.counting.connects(), 1);
}
